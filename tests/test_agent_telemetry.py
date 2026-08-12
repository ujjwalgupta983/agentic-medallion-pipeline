"""Tests for the agent cost-accounting loader.

The thing under test is a projection, so the tests are mostly about the two ways
a projection lies:

  - it double-counts. Loading twice must add nothing, and the one artefact that
    REPLAYS another's numbers must not be added to a spend total. Both failures
    are silent: the table still looks like a table and every row in it is real.
  - it fabricates. A field the artefact never recorded must arrive as SQL NULL,
    never as 0, because 0 sums and NULL does not. `agent_output/classification_run.json`
    is the live case — it has no `prompt_version` key at all, having been written
    before categories.py started recording one — so this is measured against a
    committed file rather than a constructed one.

The rest is the refusal path: an artefact whose shape nobody recognises must
abort the whole batch by name, not load the two files before it and stop.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from pipeline.agents import evaluate, telemetry
from pipeline.config import ROOT

CLASSIFICATION = ROOT / "agent_output" / "classification_run.json"
DQ_RULES = ROOT / "agent_output" / "dq_rules.json"
EVAL_OFFLINE = ROOT / "agent_output" / "eval_offline.json"


# --------------------------------------------------------------------------- #
# Fixtures
# --------------------------------------------------------------------------- #


@pytest.fixture(scope="module")
def schema(conn):
    """Apply sql/agent_runs.sql once. It commits, so the connection is left idle."""
    telemetry.apply_schema(conn)
    return conn


@pytest.fixture
def clean(schema):
    """An empty agent_runs, inside the caller's transaction.

    DELETE and not TRUNCATE: TRUNCATE cannot be rolled back cheaply on some
    engines and takes ACCESS EXCLUSIVE, and this table has single-digit rows. The
    autouse `end_transaction` fixture rolls the DELETE back, so the rows the CLI
    committed earlier survive the test run.
    """
    with schema.cursor() as cur:
        cur.execute("DELETE FROM public.agent_runs")
    return schema


def rows(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def scalar(conn, sql, params=None):
    return rows(conn, sql, params)[0][0]


def write(path: Path, doc: dict) -> Path:
    path.write_text(json.dumps(doc, indent=2))
    return path


def a_classification_run(**overrides) -> dict:
    """The shape of agent_output/classification_run.json, with knobs."""
    doc = {
        "model": "google/gemma-4-26b-a4b-it:free",
        "labels_total": 70,
        "decided_by_code": 39,
        "decided_by_model": 31,
        "agent_share": 0.443,
        "prompt_tokens": 100,
        "completion_tokens": 50,
        "seconds": 1.5,
        "off_enum": [],
        "missing": [],
    }
    doc.update(overrides)
    return doc


def an_eval_report(*, source: str, variants: list[dict]) -> dict:
    return {
        "harness": "regression, not accuracy — see the module docstring",
        "source": source,
        "golden": "tests/fixtures/category_golden.csv",
        "variants": variants,
    }


def a_variant(name: str, repeats: list[dict], **overrides) -> dict:
    block = {
        "variant": name,
        "prompt_version": 2,
        "model": "google/gemma-4-26b-a4b-it:free",
        "runs": len(repeats),
        "repeats": repeats,
    }
    block.update(overrides)
    return block


# --------------------------------------------------------------------------- #
# Idempotency
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_loading_every_committed_artefact_twice_inserts_nothing_the_second_time(clean):
    first = telemetry.load(clean)
    second = telemetry.load(clean)

    assert first.inserted == first.records > 0
    assert second.records == first.records
    assert second.inserted == 0, (
        "the second pass inserted rows, so `make agents` twice a day would report a "
        "doubling spend that never happened"
    )
    assert second.already_present == first.records
    assert scalar(clean, "SELECT count(*) FROM public.agent_runs") == first.records


@pytest.mark.integration
def test_regenerating_an_artefact_with_new_numbers_adds_a_row_and_keeps_the_old_one(
    clean, tmp_path
):
    """The other half of idempotency, and the reason the hash is IN the key.

    With (path, locator) alone as the natural key this second load would conflict
    with the first and be discarded, and the table would silently hold only the
    very first run of each artefact — a cost history frozen on day one.
    """
    artefact = write(tmp_path / "classification_run.json", a_classification_run())
    telemetry.load(clean, [artefact])
    write(tmp_path / "classification_run.json", a_classification_run(prompt_tokens=999))
    second = telemetry.load(clean, [artefact])

    assert second.inserted == 1
    assert sorted(r[0] for r in rows(clean, "SELECT prompt_tokens FROM public.agent_runs")) == [
        100,
        999,
    ]


@pytest.mark.integration
def test_reformatting_an_artefact_without_changing_a_number_mints_no_new_run(clean, tmp_path):
    """The hash is over the extracted record, not over the file's bytes."""
    doc = a_classification_run()
    artefact = tmp_path / "classification_run.json"
    artefact.write_text(json.dumps(doc, indent=2))
    telemetry.load(clean, [artefact])

    # Same numbers, different serialisation: reordered keys, no indentation, and
    # an extra field this loader does not read.
    artefact.write_text(json.dumps({"note": "hand-edited", **dict(reversed(list(doc.items())))}))
    second = telemetry.load(clean, [artefact])

    assert second.inserted == 0
    assert scalar(clean, "SELECT count(*) FROM public.agent_runs") == 1


# --------------------------------------------------------------------------- #
# The committed artefacts, exactly as they read
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_the_committed_classification_artefact_lands_with_the_numbers_the_file_states(clean):
    """Read from the file, compared against the row. No literals in between."""
    doc = json.loads(CLASSIFICATION.read_text())
    telemetry.load(clean, [CLASSIFICATION])

    agent, model, prompt_tokens, completion_tokens, total, seconds, kind, billable = rows(
        clean,
        "SELECT agent, model, prompt_tokens, completion_tokens, total_tokens, seconds, "
        "run_kind, billable FROM public.agent_runs",
    )[0]

    assert agent == telemetry.CLASSIFY_AGENT
    assert model == doc["model"]
    assert prompt_tokens == doc["prompt_tokens"] == 921
    assert completion_tokens == doc["completion_tokens"] == 770
    assert total == doc["prompt_tokens"] + doc["completion_tokens"]
    assert float(seconds) == doc["seconds"] == 42.8
    assert (kind, billable) == (telemetry.PRODUCTION, True)


@pytest.mark.integration
def test_the_committed_quality_artefact_lands_with_the_numbers_the_file_states(clean):
    doc = json.loads(DQ_RULES.read_text())
    telemetry.load(clean, [DQ_RULES])

    agent, version, prompt_tokens, completion_tokens, seconds, detail = rows(
        clean,
        "SELECT agent, prompt_version, prompt_tokens, completion_tokens, seconds, detail "
        "FROM public.agent_runs",
    )[0]

    assert agent == telemetry.QUALITY_AGENT
    assert version == doc["prompt_version"] == 1
    assert prompt_tokens == doc["prompt_tokens"] == 4857
    assert completion_tokens == doc["completion_tokens"] == 1348
    assert float(seconds) == doc["seconds"] == 61.01
    # The curated leftovers, not the 4.5 KB of proposed rules the file also holds.
    assert detail["accepted"] == doc["accepted"] == 12
    assert "rules" not in detail


# --------------------------------------------------------------------------- #
# Absent is not zero
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_a_prompt_version_the_artefact_never_recorded_lands_as_null_and_not_as_zero(clean):
    """The live case, not a constructed one.

    categories.py writes `prompt_version` today, but the committed artefact
    predates that and has no such key. `doc.get("prompt_version", 0)` would put
    "prompt v0 ran" in the table and nothing downstream could ever tell it from a
    real v0.
    """
    doc = json.loads(CLASSIFICATION.read_text())
    assert "prompt_version" not in doc, (
        "this test's premise has expired: regenerate it against a field the "
        "committed artefact genuinely lacks"
    )

    telemetry.load(clean, [CLASSIFICATION])
    assert scalar(clean, "SELECT prompt_version FROM public.agent_runs") is None
    assert scalar(clean, "SELECT count(*) FROM public.agent_runs WHERE prompt_version = 0") == 0
    assert scalar(clean, "SELECT count(*) FROM public.agent_runs WHERE prompt_version IS NULL") == 1


@pytest.mark.integration
def test_a_missing_token_count_leaves_the_total_unknown_rather_than_half_counted(clean, tmp_path):
    """total_tokens is generated, so the NULL propagates instead of being absorbed."""
    doc = a_classification_run()
    del doc["completion_tokens"]
    artefact = write(tmp_path / "classification_run.json", doc)
    telemetry.load(clean, [artefact])

    prompt_tokens, completion_tokens, total = rows(
        clean, "SELECT prompt_tokens, completion_tokens, total_tokens FROM public.agent_runs"
    )[0]
    assert prompt_tokens == 100
    assert completion_tokens is None
    assert total is None, "a total equal to the prompt half would read as a complete measurement"


def test_an_absent_key_and_an_explicit_null_are_both_absent_but_a_zero_is_a_zero():
    """The one-character mistake this module exists to avoid, tested directly."""
    where = "unit test"
    assert telemetry._absent_or(int, {}, "prompt_tokens", where) is None
    assert telemetry._absent_or(int, {"prompt_tokens": None}, "prompt_tokens", where) is None
    assert telemetry._absent_or(int, {"prompt_tokens": 0}, "prompt_tokens", where) == 0


def test_a_token_count_that_is_not_a_number_is_refused_rather_than_coerced():
    with pytest.raises(telemetry.TelemetryError) as caught:
        telemetry._absent_or(int, {"prompt_tokens": "lots"}, "prompt_tokens", "some/file.json")
    assert "prompt_tokens='lots'" in str(caught.value)
    assert "some/file.json" in str(caught.value)


# --------------------------------------------------------------------------- #
# The evaluation artefact
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_a_replayed_evaluation_is_recorded_but_excluded_from_every_spend_total(clean):
    """The double-count this table is most likely to commit.

    eval_offline.json reports 921 in / 770 out — the SAME call as
    classification_run.json, replayed off a cassette. Loading both and summing
    naively bills one 921-token call twice.
    """
    telemetry.load(clean, [CLASSIFICATION, EVAL_OFFLINE])

    kinds = dict(rows(clean, "SELECT run_kind, billable FROM public.agent_runs"))
    assert kinds == {telemetry.PRODUCTION: True, telemetry.EVALUATION: False}

    (row,) = telemetry.cost_by_month(clean)
    assert row.runs == 2
    assert row.billable_runs == 1
    assert row.replayed_runs == 1
    assert (row.prompt_tokens, row.completion_tokens) == (921, 770), (
        "the replay's tokens were added to the spend total; 1842 in-tokens would be a "
        "second payment for a call that was made once"
    )


@pytest.mark.integration
def test_each_repeat_of_an_evaluation_is_its_own_row_so_a_mean_is_never_summed(clean, tmp_path):
    """A three-repeat live run costs the sum of its repeats, not three means."""
    report = an_eval_report(
        source="live model",
        variants=[
            a_variant(
                "baseline",
                [
                    {"prompt_tokens": 900, "completion_tokens": 700, "seconds": 40.0},
                    {"prompt_tokens": 910, "completion_tokens": 600, "seconds": 41.0},
                ],
                prompt_tokens_mean=905.0,
                completion_tokens_mean=650.0,
            )
        ],
    )
    result = telemetry.load(clean, [write(tmp_path / "eval_live.json", report)])

    assert result.inserted == 2
    assert sorted(
        rows(
            clean,
            "SELECT record_locator, prompt_tokens, completion_tokens FROM public.agent_runs",
        )
    ) == [
        ("$.variants[baseline].repeats[0]", 900, 700),
        ("$.variants[baseline].repeats[1]", 910, 600),
    ]
    (row,) = telemetry.cost_by_month(clean)
    assert (row.billable_runs, row.prompt_tokens) == (2, 1810)


def test_an_unscored_variant_contributes_no_row_and_is_reported_as_a_note(tmp_path):
    """`make eval` offline reports the two ablations as errors — nobody has paid
    for those replies. A zero-token row would claim they ran and cost nothing."""
    report = an_eval_report(
        source="replayed cassette (reconstructed)",
        variants=[
            a_variant("baseline", [{"prompt_tokens": 1, "completion_tokens": 2, "seconds": 3.0}]),
            {"variant": "no_confidence", "error": "no recorded reply on the tape"},
        ],
    )
    runs, notes = telemetry.read_artefact(write(tmp_path / "eval_offline.json", report))

    assert [r.variant for r in runs] == ["baseline"]
    assert len(notes) == 1
    assert "no_confidence" in notes[0] and "not scored" in notes[0]


def test_an_evaluation_of_unknown_provenance_is_refused_rather_than_assumed_billable(tmp_path):
    report = an_eval_report(source="somebody's laptop", variants=[])
    with pytest.raises(telemetry.TelemetryError) as caught:
        telemetry.read_artefact(write(tmp_path / "eval_offline.json", report))
    assert "somebody's laptop" in str(caught.value)
    assert "replayed" in str(caught.value)


def test_the_variant_to_agent_mapping_is_evaluates_own_so_the_two_cannot_drift(tmp_path):
    """A copied dict here would let a renamed variant file its tokens under the
    wrong agent, silently and forever."""
    report = an_eval_report(
        source="live model",
        variants=[a_variant("baseline", [{"prompt_tokens": 1, "completion_tokens": 1}])],
    )
    (run,), _ = telemetry.read_artefact(write(tmp_path / "eval_live.json", report))
    assert run.agent == evaluate.VARIANTS["baseline"] == telemetry.CLASSIFY_AGENT


def test_a_variant_this_repo_no_longer_defines_is_refused_rather_than_guessed_at(tmp_path):
    report = an_eval_report(
        source="live model",
        variants=[a_variant("no_such_variant", [{"prompt_tokens": 1, "completion_tokens": 1}])],
    )
    with pytest.raises(telemetry.TelemetryError) as caught:
        telemetry.read_artefact(write(tmp_path / "eval_live.json", report))
    assert "no_such_variant" in str(caught.value)
    assert "evaluate.VARIANTS" in str(caught.value)


# --------------------------------------------------------------------------- #
# Refusal
# --------------------------------------------------------------------------- #


def test_an_artefact_of_an_unknown_shape_is_named_along_with_the_shapes_that_exist(tmp_path):
    artefact = write(tmp_path / "mystery.json", {"tokens": 5, "cost": 0.01})
    with pytest.raises(telemetry.TelemetryError) as caught:
        telemetry.read_artefact(artefact)

    message = str(caught.value)
    assert "mystery.json" in message
    assert "['cost', 'tokens']" in message, "the file's own keys belong in the error"
    for shape in telemetry.SHAPES:
        assert shape.name in message


def test_a_truncated_artefact_is_refused_as_invalid_json_rather_than_read_in_part(tmp_path):
    artefact = tmp_path / "classification_run.json"
    artefact.write_text('{"model": "x", "labels_total": 70, "agent_share":')
    with pytest.raises(telemetry.TelemetryError) as caught:
        telemetry.read_artefact(artefact)
    assert "not valid JSON" in str(caught.value)
    assert "classification_run.json" in str(caught.value)


def test_a_json_document_that_is_not_an_object_is_refused_by_its_actual_type(tmp_path):
    artefact = tmp_path / "list.json"
    artefact.write_text(json.dumps([{"labels_total": 1, "agent_share": 1}]))
    with pytest.raises(telemetry.TelemetryError) as caught:
        telemetry.read_artefact(artefact)
    assert "top level is a list" in str(caught.value)


@pytest.mark.integration
def test_one_bad_artefact_in_a_batch_leaves_the_whole_batch_unloaded(clean, tmp_path):
    """Parse-then-write, not parse-and-write. The good artefact is first in the
    list precisely so a per-file loop would have committed it before failing."""
    good = write(tmp_path / "classification_run.json", a_classification_run())
    bad = write(tmp_path / "mystery.json", {"unrecognised": True})

    with pytest.raises(telemetry.TelemetryError):
        telemetry.load(clean, [good, bad])

    assert scalar(clean, "SELECT count(*) FROM public.agent_runs") == 0, (
        "the artefact before the bad one was written, so a failed load leaves the "
        "table in a state nobody chose"
    )


# --------------------------------------------------------------------------- #
# When it ran
# --------------------------------------------------------------------------- #


def test_a_committed_artefact_is_dated_by_git_and_says_so_on_the_row():
    ran_at, source = telemetry.committed_at(CLASSIFICATION)
    assert source == "git-commit"
    assert ran_at is not None and ran_at.tzinfo is not None


def test_an_artefact_git_cannot_vouch_for_has_no_run_time_at_all(tmp_path):
    """Not the date of the previous commit, which would be plausible and wrong."""
    artefact = write(tmp_path / "classification_run.json", a_classification_run())
    assert telemetry.committed_at(artefact) == (None, None)

    (run,), _ = telemetry.read_artefact(artefact)
    assert (run.ran_at, run.ran_at_source) == (None, None)


# --------------------------------------------------------------------------- #
# The aggregate — the review's actual question
# --------------------------------------------------------------------------- #

# A hand-built population with every case the view has to survive: two months,
# two agents, a run that recorded no tokens, and a replay. Written as rows rather
# than as artefacts because the point under test is the arithmetic in
# sql/agent_runs.sql, and hand-built rows are the only way to pin a month.
_JULY = datetime(2026, 7, 4, tzinfo=UTC)
_LATER_IN_JULY = datetime(2026, 7, 9, tzinfo=UTC)
_AUGUST = datetime(2026, 8, 2, tzinfo=UTC)

_KNOWN_ROWS = (
    # agent, kind, variant, billable, in, out, seconds, ran_at
    ("agent_a", "production", None, True, 1000, 500, 10.0, _JULY),
    ("agent_a", "production", None, True, None, None, 3.0, _LATER_IN_JULY),
    ("agent_a", "evaluation", "baseline", False, 1000, 500, 10.0, _LATER_IN_JULY),
    ("agent_b", "production", None, True, 7, 3, 1.0, _AUGUST),
    ("agent_b", "production", None, True, 11, 13, 2.0, None),
)


def _insert_known(conn):
    with conn.cursor() as cur:
        for i, (agent, kind, variant, billable, tin, tout, secs, ran_at) in enumerate(_KNOWN_ROWS):
            cur.execute(
                "INSERT INTO public.agent_runs (agent, run_kind, variant, billable, "
                "prompt_tokens, completion_tokens, seconds, ran_at, ran_at_source, "
                "source_artefact, record_locator, record_sha256) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (agent, kind, variant, billable, tin, tout, secs, ran_at,
                 None if ran_at is None else "git-commit",
                 "tests/known.json", f"$[{i}]", f"sha{i}"),
            )


@pytest.mark.integration
def test_the_monthly_aggregate_answers_the_question_over_a_known_set_of_rows(clean):
    _insert_known(clean)
    by_key = {(r.month, r.agent): r for r in telemetry.cost_by_month(clean)}

    july = by_key[(date(2026, 7, 1), "agent_a")]
    assert july.runs == 3
    assert july.billable_runs == 2
    assert july.replayed_runs == 1
    # The coverage pair: two billable runs, one of which recorded its tokens. The
    # sums below are over that one, and this column is how a reader knows.
    assert july.billable_runs_counted == 1
    assert (july.prompt_tokens, july.completion_tokens, july.total_tokens) == (1000, 500, 1500)
    assert july.seconds == 13.0, "seconds is summed over both billable runs, tokens over one"

    august = by_key[(date(2026, 8, 1), "agent_b")]
    assert (august.runs, august.billable_runs, august.total_tokens) == (1, 1, 10)

    undated = by_key[(None, "agent_b")]
    assert undated.runs == 1, "a run with no establishable date is bucketed, never dropped"
    assert undated.total_tokens == 24

    assert sum(r.runs for r in by_key.values()) == len(_KNOWN_ROWS)


@pytest.mark.integration
def test_the_rendered_summary_states_the_denominator_of_every_total_it_prints(clean):
    _insert_known(clean)
    report = telemetry.render_summary(telemetry.cost_by_month(clean), today=date(2026, 8, 12))

    assert "THIS MONTH (2026-08): 7 in + 3 out = 10 tokens over 1 billable run(s)" in report
    assert "3 of 4 billable run(s) recorded both token counts" in report
    assert "1 run(s) are cassette REPLAYS and are excluded from every sum" in report
    assert "1 run(s) sit in the (unknown) month bucket" in report
    assert "never committed do not appear here at all" in report


@pytest.mark.integration
def test_a_month_with_no_agent_run_says_so_instead_of_reporting_zero_tokens(clean):
    _insert_known(clean)
    report = telemetry.render_summary(telemetry.cost_by_month(clean), today=date(2026, 12, 1))
    assert "THIS MONTH (2026-12): no agent run is dated to this month." in report


def test_no_currency_figure_is_printed_until_a_rate_arrives_with_its_source():
    row = telemetry.MonthRow(
        month=date(2026, 8, 1),
        agent="agent_a",
        runs=1,
        billable_runs=1,
        replayed_runs=0,
        billable_runs_counted=1,
        prompt_tokens=1_000_000,
        completion_tokens=2_000_000,
        total_tokens=3_000_000,
        seconds=1.0,
    )

    unpriced = telemetry.render_summary([row], today=date(2026, 8, 12))
    assert "NO CURRENCY FIGURE" in unpriced
    assert "USD" not in unpriced

    # The rate below is INVENTED for this test and its source string says so.
    # Quoting a plausible-looking "openrouter.ai/models, read <date>" here would
    # commit a price nobody read to the repository, which is the exact thing
    # sql/agent_runs.sql refuses to store.
    source = "a rate made up by this test; the point is that the source travels with it"
    price = telemetry.Price(0.15, 0.60, source)
    priced = telemetry.render_summary([row], today=date(2026, 8, 12), price=price)
    assert source in priced
    # 1M in at 0.15 + 2M out at 0.60 = 1.35 of whatever currency the source names,
    # applied at render time and never stored on the row.
    assert price.usd(row.prompt_tokens, row.completion_tokens) == pytest.approx(1.35)
    assert "1.3500" in priced
