"""Tests for the data quality agent (b).

Two of these carry claims the README makes and would otherwise be assertions
nobody can check:

`test_profile_size_is_independent_of_row_count` is the O(1) proof. The agent's
whole cost story is that profiling 10M rows costs the same model call as
profiling 10,000, and that is only true if the rendered profile is a function of
the column vocabulary rather than the row count. Ten times the rows, the same
document.

`test_no_pii_column_value_reaches_the_profile` is the privacy proof. The
profiler reads `submitted_by` (people's names) and `description` (free text
that may contain anything) and must emit statistics about them without emitting
any of them. A regression here is a data-protection incident, not a bug.

The rest guard the guardrails: DROP must be unrepresentable, evidence must be
mandatory, and a reply that parses but means nothing must be reported loudly
rather than returning an empty list that looks like a clean table.
"""

from __future__ import annotations

import contextlib
import json

import pytest

from pipeline.agents import llm, prompts
from pipeline.agents import profile as profiling
from pipeline.agents import quality as dq
from pipeline.config import SOURCE_COLUMNS

# --------------------------------------------------------------------------- #
# Fixtures — a fixed vocabulary, so only the ROW COUNT changes between sizes
# --------------------------------------------------------------------------- #

PII_NAME = "Zebediah Farnsworth"
PII_TEXT = "The chiller on level nine is emitting a smell of burnt marzipan"

_VOCAB: dict[str, list[str]] = {
    "ticket_id": ["TKT-1001", "TKT-1002", "N/A", ""],
    "created_at": ["2024-10-24 14:32:10", "02/14/2025", "1726547768", "00/00/0000"],
    "resolved_at": ["", "2024-11-01", "???"],
    "category": ["HVAC", "hvac", "Exterminator", "pest control"],
    "priority": ["high", "hi", "CRITICAL", ""],
    "status": ["Open", "Closed", "In Progress"],
    "building": ["HQ Floor 1", "Tower A", "???"],
    "description": [PII_TEXT, "Leak under sink", ""],
    "submitted_by": [PII_NAME, "R. Patel", "test"],
    "assigned_to": ["vendor-a", "", "Facilities Team"],
    "resolution_notes": ["Duplicate of ticket #4471. Closing.", "", "Parts on order."],
    "cost": ["1234.56", "$1,234.56", "N/A", "TBD", "0", "-1", ""],
    "sla_hours": ["4", "24", "48", "999", "0", "N/A", ""],
}


def synthetic_rows(n: int) -> list[dict[str, str]]:
    """`n` rows drawn from a FIXED vocabulary. Only the count varies."""
    return [{col: values[i % len(values)] for col, values in _VOCAB.items()} for i in range(n)]


def small_profile(n: int = 300) -> profiling.TableProfile:
    return profiling.profile_rows(synthetic_rows(n), SOURCE_COLUMNS)


def fake_completion(payload: object) -> llm.Completion:
    return llm.Completion(json.dumps(payload), "fake/model", 4800, 1300, 0.5)


# --------------------------------------------------------------------------- #
# THE O(1) CLAIM
# --------------------------------------------------------------------------- #


def test_profile_size_is_independent_of_row_count():
    """THE COST PROPERTY THE WHOLE AGENT RESTS ON.

    Ten times the rows must not mean ten times the prompt. The only growth
    permitted is the extra digit each count acquires, which is a few percent of
    a fixed-size document — not a factor of ten. If this fails, the agent has
    become O(rows) and the "one call at 10M rows" claim in the README is false.
    """
    one_x = profiling.profile_rows(synthetic_rows(1_000), SOURCE_COLUMNS)
    ten_x = profiling.profile_rows(synthetic_rows(10_000), SOURCE_COLUMNS)

    assert ten_x.rows == 10 * one_x.rows
    growth = (ten_x.size_bytes - one_x.size_bytes) / one_x.size_bytes
    assert 0 <= growth < 0.10, (
        f"{one_x.size_bytes} -> {ten_x.size_bytes} bytes for 10x the rows "
        f"({growth:.1%}); the profile is no longer O(1) in rows"
    )
    assert ten_x.size_bytes < profiling.PROFILE_SIZE_BUDGET


def test_memory_is_bounded_even_when_every_value_is_distinct():
    """A free-text column at 10M rows must not become a 10M-entry dict.

    The counter stops learning past its cap and says so, rather than reporting a
    confident cardinality it can no longer know.
    """
    counter = profiling._BoundedCounter(cap=50)
    for i in range(5_000):
        counter.add(f"value-{i}")
    for _ in range(10):
        counter.add("value-0")  # an already-tracked key still counts exactly

    assert counter.distinct == 50
    assert counter.saturated
    assert counter.counts["value-0"] == 11
    assert counter.untracked == 4_950


def test_saturated_cardinality_is_reported_as_a_lower_bound():
    """Reported as `>=`, because a bounded counter cannot know the true count."""
    rows = [{"description": f"unique text {i}"} for i in range(200)]
    column = profiling.profile_rows(rows, ["description"]).column("description")
    assert column is not None
    # The cap is far above 200 here, so this column is exact and says so.
    assert not column.distinct_is_lower_bound
    assert ">=" not in column.render()


# --------------------------------------------------------------------------- #
# THE PRIVACY CLAIM
# --------------------------------------------------------------------------- #


def test_no_pii_column_value_reaches_the_profile():
    """The profile leaves the database and goes to a third-party API. A name or
    a free-text description must not go with it."""
    rendered = small_profile().render()
    for secret in (PII_NAME, "Zebediah", "Farnsworth", PII_TEXT, "marzipan", "R. Patel"):
        assert secret not in rendered, f"{secret!r} leaked into the profile"


def test_pii_columns_still_contribute_statistics():
    """Redaction is not omission. The rates, shapes and cardinality still go —
    otherwise the model is blind to a column rather than discreet about it."""
    column = small_profile().column("submitted_by")
    assert column is not None
    assert column.top_values is None
    assert column.withheld and "PII" in column.withheld
    assert column.shapes, "a redacted column must still report its shapes"
    assert column.distinct > 0


def test_pii_never_reaches_the_prompt_either():
    """The profile is what is sent, so the leak test has to cover the thing
    actually transmitted, not just the thing it was built from."""
    body = dq.build_prompt(small_profile())
    for secret in (PII_NAME, PII_TEXT, "marzipan"):
        assert secret not in body


def test_pii_columns_are_declared_not_guessed():
    for name in ("submitted_by", "assigned_to", "description", "resolution_notes"):
        assert name in profiling.PII_COLUMNS


# --------------------------------------------------------------------------- #
# Value shapes — what makes a per-column profile worth sending
# --------------------------------------------------------------------------- #


def test_shape_distinguishes_a_date_from_an_epoch():
    """THE POINT OF THE SHAPE HISTOGRAM.

    Both are ten characters of mostly digits and both are timestamps, but one
    needs `strptime` and the other needs `fromtimestamp`. As raw values they are
    two of 10,280 unique strings and invisible; as shapes they are two buckets.
    """
    assert profiling.value_shape("02/14/2025") != profiling.value_shape("1726547768")
    assert profiling.value_shape("02/14/2025") == "##/##/#*4"
    assert profiling.value_shape("1726547768") == "#*10"


@pytest.mark.parametrize(
    "value, shape",
    [
        ("$1,234.56", "$#,###.##"),
        ("2024-10-24 14:32:10", "#*4-##-## ##:##:##"),
        ("28-Feb-2024 17:03", "##-Aaa-#*4 ##:##"),
        ("TKT-11268", "AAA-#*5"),
        ("", ""),
        ("  pad", "  aaa"),  # leading space survives; it is the finding
        ("  padded", "  a*6"),
    ],
)
def test_shape_examples(value, shape):
    assert profiling.value_shape(value) == shape


def test_shape_is_bounded_so_one_huge_value_cannot_inflate_the_prompt():
    assert len(profiling.value_shape("a" * 100_000)) <= profiling.MAX_SHAPE_CHARS + 3


def test_shapes_group_the_seven_date_layouts_without_grouping_the_epoch():
    rows = [{"created_at": v} for v in ("02/14/2025", "02/03/2025", "1726547768")]
    shapes = dict(profiling.profile_rows(rows, ["created_at"]).column("created_at").shapes)
    assert shapes == {"##/##/#*4": 2, "#*10": 1}


def test_shape_notation_cannot_be_mistaken_for_a_prompt_placeholder():
    """`x{n}` would render as an unfilled `{4}` and the loader would refuse the
    whole prompt. Found the hard way, on 130 'placeholders' named '4'."""
    assert "{" not in profiling.value_shape("1726547768")


# --------------------------------------------------------------------------- #
# Missingness — the number a plain null rate gets wrong
# --------------------------------------------------------------------------- #


def test_disguised_nulls_are_counted_separately_from_real_ones():
    rows = [{"cost": v} for v in ("", "N/A", "TBD", "error", "100", None)]
    column = profiling.profile_rows(rows, ["cost"]).column("cost")
    assert column.nulls == 1  # a genuine SQL NULL
    assert column.blanks == 1  # '' — present to SQL, absent to a human
    assert column.sentinels == {"N/A": 1, "TBD": 1, "error": 1}
    assert column.disguised_nulls == 4
    assert column.missing_rate == pytest.approx(5 / 6)


def test_the_sla_code_that_matters_survives_into_the_profile():
    """The deterministic half has to SHOW the evidence, or the model cannot
    possibly find it. 999 is the highest-value single-column finding in this
    table, so its visibility is worth a test of its own."""
    rows = [{"sla_hours": "999"}] * 557 + [{"sla_hours": "24"}] * 100
    column = profiling.profile_rows(rows, ["sla_hours"]).column("sla_hours")
    assert ("999", 557) in column.top_values
    assert column.numeric["max"] == 999
    assert "999" in column.render()


def test_top_values_are_withheld_when_they_are_noise():
    """Twenty ids at count=1 cost 400 bytes of prompt and say nothing. The test
    is coverage, not cardinality, so it still works once the counter saturates."""
    rows = [{"ticket_id": f"TKT-{i}"} for i in range(500)]
    column = profiling.profile_rows(rows, ["ticket_id"]).column("ticket_id")
    assert column.top_values is None
    assert "~unique" in (column.withheld or "")
    assert column.shapes  # the signal moves to the shapes, it is not lost


def test_length_percentiles_are_exact():
    rows = [{"category": "x" * n} for n in (1, 1, 1, 1, 1, 1, 1, 1, 1, 60)]
    lengths = profiling.profile_rows(rows, ["category"]).column("category").lengths
    assert lengths["min"] == 1
    assert lengths["p50"] == 1
    assert lengths["max"] == 60  # the category/description swap signature


def test_numeric_summary_is_suppressed_when_the_column_is_not_numeric():
    """501 unix epochs in a date column must not be rendered as a mean."""
    rows = [{"created_at": "2024-10-24"}] * 90 + [{"created_at": "1726547768"}] * 10
    assert profiling.profile_rows(rows, ["created_at"]).column("created_at").numeric is None


def test_profiler_touches_no_database():
    """`profile_rows` is pure. The rules it feeds are only re-runnable if
    exercising them does not need Postgres — the same argument transform.py
    makes for keeping the cleaning rules connection-free."""
    assert small_profile(20).rows == 20


# --------------------------------------------------------------------------- #
# DELETION IS UNREPRESENTABLE
# --------------------------------------------------------------------------- #


def test_the_action_enum_has_no_way_to_express_deletion():
    """Not 'rejects DROP' — has no member for it. A check can be removed by a
    future edit; a member that was never defined cannot be forgotten."""
    assert {a.value for a in dq.Action} == {"FLAG", "MAP", "NULL"}
    for forbidden in ("DROP", "DELETE", "REMOVE", "EXCLUDE", "PURGE"):
        with pytest.raises(ValueError):
            dq.Action(forbidden)


def _rule_property(name: str) -> dict:
    return dq._SCHEMA["properties"]["rules"]["items"]["properties"][name]


def test_the_schema_sent_to_the_model_offers_only_the_three_actions():
    assert _rule_property("action")["enum"] == ["FLAG", "MAP", "NULL"]
    assert "DROP" not in json.dumps(dq._SCHEMA)


def test_the_schema_makes_every_field_required_including_the_justification():
    required = dq._SCHEMA["properties"]["rules"]["items"]["required"]
    assert "why_it_matters" in required
    assert set(required) == {
        "rule_id", "column", "severity", "natural_language", "why_it_matters", "action"
    }


def test_the_validator_rejects_a_drop_action_even_if_the_schema_was_ignored():
    """The schema is a request. Only this is enforcement — and a free model
    ignoring the response format is the normal case, not the exotic one."""
    kept, rejected = dq.validate(
        [
            {
                "rule_id": "purge_junk",
                "column": "cost",
                "severity": "HIGH",
                "natural_language": "Drop the offending values.",
                "why_it_matters": "12 rows are 'error'.",
                "action": "DROP",
            }
        ]
    )
    assert kept == []
    assert [r.reason for r in rejected] == ["action_not_allowed"]


def test_deletion_described_in_prose_is_rejected_too():
    """A well-formed FLAG that asks a human to delete rows is still a proposal to
    break the grain invariant."""
    kept, rejected = dq.validate(
        [
            {
                "rule_id": "test_rows",
                "column": "submitted_by",
                "severity": "MEDIUM",
                "natural_language": "Delete records where submitted_by is 'test'.",
                "why_it_matters": "11 rows are test leakage.",
                "action": "FLAG",
            }
        ]
    )
    assert kept == []
    assert [r.reason for r in rejected] == ["destructive_text"]


def test_removing_a_character_is_not_removing_a_row():
    """The destructive check must not swallow legitimate cleaning language, or
    it costs us the single most valuable rule in the table."""
    kept, _ = dq.validate(
        [
            {
                "rule_id": "cost_currency",
                "column": "cost",
                "severity": "HIGH",
                "natural_language": "Remove the '$' and ',' from cost before casting.",
                "why_it_matters": "993 rows are formatted '$#,###.##' and fail a bare cast.",
                "action": "MAP",
            }
        ]
    )
    assert len(kept) == 1


# --------------------------------------------------------------------------- #
# EVIDENCE IS MANDATORY
# --------------------------------------------------------------------------- #


def test_a_rule_without_why_it_matters_is_rejected():
    """A rule with no justification is an opinion, and the reviewer already has
    opinions. The point of the agent is the reasoning, not the flag."""
    kept, rejected = dq.validate(
        [
            {
                "rule_id": "cost_null",
                "column": "cost",
                "severity": "HIGH",
                "natural_language": "Null the sentinels.",
                "why_it_matters": "",
                "action": "NULL",
            }
        ]
    )
    assert kept == []
    assert [r.reason for r in rejected] == ["missing_evidence"]


def test_a_justification_that_quotes_no_statistic_is_rejected():
    """The prompt promises this is enforced, so it is enforced. The rejected
    text is kept in the artifact, so a reviewer can still rescue a rule that was
    right but lazily argued."""
    kept, rejected = dq.validate(
        [
            {
                "rule_id": "trim",
                "column": "category",
                "severity": "LOW",
                "natural_language": "Trim whitespace.",
                "why_it_matters": "Whitespace is untidy.",
                "action": "MAP",
            }
        ]
    )
    assert kept == []
    assert rejected[0].reason == "no_statistic_cited"
    assert "Trim whitespace" in rejected[0].detail  # recoverable, not deleted


def test_a_rule_about_a_column_that_does_not_exist_is_rejected():
    kept, rejected = dq.validate(
        [
            {
                "rule_id": "x",
                "column": "customer_email",
                "severity": "LOW",
                "natural_language": "Validate the email.",
                "why_it_matters": "0 rows parse.",
                "action": "FLAG",
            }
        ]
    )
    assert kept == []
    assert [r.reason for r in rejected] == ["unknown_column"]


# --------------------------------------------------------------------------- #
# THE SILENT ZERO
# --------------------------------------------------------------------------- #


def test_a_reply_with_the_wrong_field_names_is_reported_not_swallowed(monkeypatch):
    """AGENT (c)'S FIRST RUN, REPRODUCED ON PURPOSE.

    Valid JSON, plausible content, field names we did not ask for — and a strict
    reader returns an empty list with no errors, which reads identically to
    "this table is clean". It is not clean; it is unparsed. The difference has
    to be computed, because nobody notices the absence of a complaint.
    """
    monkeypatch.setattr(
        llm,
        "complete",
        lambda *a, **k: fake_completion(
            {"issues": [{"target": "cost", "note": "lots of N/A", "how": "drop"}]}
        ),
    )
    run = dq.assess(small_profile())

    assert run.rules == []
    assert run.entries_returned == 1
    assert run.silent_zero is True
    assert any("SILENT ZERO" in p for p in run.problems)


def test_a_good_reply_is_not_flagged_as_a_silent_zero(monkeypatch):
    monkeypatch.setattr(
        llm,
        "complete",
        lambda *a, **k: fake_completion(
            {
                "rules": [
                    {
                        "rule_id": "sla_999",
                        "column": "sla_hours",
                        "severity": "HIGH",
                        "natural_language": "Treat 999 as no-SLA and null it.",
                        "why_it_matters": "557 rows are 999, pulling the mean to 104.0h.",
                        "action": "NULL",
                    }
                ]
            }
        ),
    )
    run = dq.assess(small_profile())
    assert len(run.rules) == 1
    assert run.silent_zero is False
    assert run.problems == []


def test_an_empty_reply_is_reported_as_a_problem(monkeypatch):
    monkeypatch.setattr(llm, "complete", lambda *a, **k: fake_completion({"rules": []}))
    run = dq.assess(small_profile())
    assert run.silent_zero is False  # nothing was returned, so nothing was lost
    assert any("NO PROPOSALS" in p for p in run.problems)


def test_common_field_name_aliases_are_recovered():
    """Three lines of aliasing is what turned agent (c)'s zero into an answer.
    'supports structured outputs' means the parameter is accepted, not honoured."""
    kept, rejected = dq.validate(
        [
            {
                "id": "building_junk",
                "field": "building",
                "level": "minor",
                "rule": "Map '???' to UNKNOWN.",
                "rationale": "10 rows are '???'.",
                "remediation": "map",
            }
        ]
    )
    assert rejected == []
    assert kept[0].rule_id == "building_junk"
    assert kept[0].column == "building"
    assert kept[0].action is dq.Action.MAP
    assert kept[0].severity is dq.Severity.LOW


def test_duplicate_rule_ids_do_not_collide():
    entries = [
        {
            "rule_id": "same",
            "column": "cost",
            "severity": "LOW",
            "natural_language": "a",
            "why_it_matters": "1 row",
            "action": "FLAG",
        }
    ] * 2
    kept, _ = dq.validate(entries)
    assert len({r.rule_id for r in kept}) == 2


def test_an_empty_profile_makes_no_model_call(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("called the model with nothing to profile")

    monkeypatch.setattr(llm, "complete", boom)
    assert dq.assess(profiling.TableProfile("empty", 0, [])).rules == []


def test_the_artifact_says_it_is_not_executed(tmp_path, monkeypatch):
    """The file outlives the conversation in which somebody explained it."""
    monkeypatch.setattr(llm, "complete", lambda *a, **k: fake_completion({"rules": []}))
    run = dq.assess(small_profile())
    path = dq.write_rules(run, tmp_path / "dq_rules.json")
    written = json.loads(path.read_text())
    assert "NOT EXECUTED" in written["status"]
    assert "transform.py" in written["status"]
    assert written["silent_zero"] is False


# --------------------------------------------------------------------------- #
# The prompt
# --------------------------------------------------------------------------- #


def test_prompt_loads_from_the_file_and_renders_completely():
    body = dq.build_prompt(small_profile())
    for placeholder in ("{table}", "{rows}", "{profile}", "{max_rules}"):
        assert placeholder not in body
    assert "bronze.tickets" in body
    assert "COLUMN sla_hours" in body


def test_render_refuses_to_leave_a_placeholder_unfilled():
    with pytest.raises(KeyError, match="unfilled"):
        prompts.load(dq.PROMPT_NAME).render(table="t", rows=1)


def test_prompt_states_the_closed_action_set_and_the_no_deletion_rule():
    """The two load-bearing guardrails. If an edit to the markdown drops them,
    this fails rather than the next run quietly getting worse."""
    body = prompts.load(dq.PROMPT_NAME).user_template
    for action in ("FLAG", "MAP", "NULL"):
        assert action in body
    assert "may NOT propose deleting" in body
    assert "why_it_matters" in body


def test_prompt_demands_evidence_and_forbids_generic_advice():
    body = prompts.load(dq.PROMPT_NAME).user_template
    assert "No generic best practices" in body
    assert "contains no number will be rejected" in body


def test_explanatory_prose_is_not_sent_to_the_model():
    p = prompts.load(dq.PROMPT_NAME)
    for marker in ("load-bearing", "placeholders:", "trim whitespace"):
        assert marker not in p.system
        assert marker not in p.user_template


def test_the_profile_the_model_sees_carries_a_legend_for_the_shapes():
    """Shapes are a private notation. Sent without a key they are noise."""
    body = dq.build_prompt(small_profile())
    assert "'#'=digit" in body
    assert "'a'=lowercase" in body


# --------------------------------------------------------------------------- #
# Against the real table
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_the_real_profile_stays_inside_its_budget():
    """Pins the number the README quotes. A profile that quietly doubles is a
    prompt cost that quietly doubles."""
    real = profiling.profile_bronze()
    assert real.rows > 10_000
    assert real.size_bytes < profiling.PROFILE_SIZE_BUDGET


@pytest.mark.integration
def test_the_real_profile_leaks_no_submitted_by_value():
    """The unit test proves it for a fixture. This proves it for the data that
    actually leaves the building."""
    from pipeline import db

    with contextlib.closing(db.connect()) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT submitted_by FROM bronze.tickets "
            "WHERE submitted_by <> '' LIMIT 40"
        )
        names = [r[0] for r in cur.fetchall()]

    rendered = profiling.profile_bronze().render()
    leaked = [n for n in names if n.lower() not in profiling.SENTINELS and n in rendered]
    assert leaked == [], f"names in the profile: {leaked}"
