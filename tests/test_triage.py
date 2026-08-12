"""The triage agent: tool choice, the loop, the memory, and the boundary it holds.

Driven by a STUB `complete` rather than a cassette. A cassette replays one recorded
exchange; this loop's prompt changes every step because it contains the previous
tool's output, so a stub that returns a scripted sequence is what actually exercises
the control flow. The consequence is that these tests need no key and no network —
a multi-turn agent whose only test needs a live key is a multi-turn agent nobody
runs the tests for.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from pipeline.agents import llm
from pipeline.agents import triage as tg

integration = pytest.mark.integration


def reply(payload: dict) -> llm.Completion:
    return llm.Completion(
        text=json.dumps(payload), model="stub", prompt_tokens=10, completion_tokens=5, seconds=0.1
    )


def scripted(*moves: dict):
    """A `complete` that returns each move in turn, recording the prompts it saw."""
    seen: list[str] = []
    queue = list(moves)

    def complete(prompt, **_kwargs):
        seen.append(prompt)
        if not queue:
            raise AssertionError("the loop asked for more steps than the script provides")
        return reply(queue.pop(0))

    complete.seen = seen  # type: ignore[attr-defined]
    return complete


DRIFT = tg.Drift(
    run_id=1, flag="cost_invalid", previous_rows=100, current_rows=340,
    previous_share=0.01, current_share=0.034,
)


# --------------------------------------------------------------------------- #
# The loop
# --------------------------------------------------------------------------- #


def test_it_can_conclude_without_calling_a_tool_at_all(conn):
    """Not every alarm needs evidence gathering, and burning a step to look busy
    would be the wrong incentive to build in."""
    v = tg.investigate(
        conn, DRIFT,
        complete=scripted({"action": "conclude", "outcome": "explained",
                           "cause": "a new sentinel arrived", "evidence": "e",
                           "proposed_patch": "+ 'PENDING',"}),
    )
    assert (v.outcome, v.steps, v.tools_used) == ("explained", 1, [])
    assert v.cause == "a new sentinel arrived"
    assert v.proposed_patch == "+ 'PENDING',"


@integration
def test_a_tool_result_is_fed_back_into_the_next_prompt(conn):
    """THE PROPERTY THAT MAKES THIS A LOOP rather than two calls.

    Step 2's prompt must contain what step 1's tool returned; without that the
    model is answering the same question twice with extra latency.
    """
    complete = scripted(
        {"action": "use_tool", "tool": "raw_values", "column": "cost"},
        {"action": "conclude", "outcome": "explained", "cause": "c", "evidence": "e"},
    )
    v = tg.investigate(conn, DRIFT, complete=complete)
    assert v.tools_used == ["raw_values"]
    assert v.steps == 2
    first, second = complete.seen
    assert "TOOL raw_values(cost) returned" in second
    assert "returned:" not in first, "the first prompt cannot contain a tool result yet"


@integration
def test_running_out_of_steps_reports_unexplained_rather_than_a_guess(conn):
    """The budget is a real stop. An agent that must produce a cause invents one."""
    v = tg.investigate(
        conn, DRIFT,
        complete=scripted(*[{"action": "use_tool", "tool": "flag_history"}] * tg.MAX_STEPS),
    )
    assert v.outcome == "unexplained"
    assert v.steps == tg.MAX_STEPS
    assert len(v.tools_used) == tg.MAX_STEPS, "the tools it did consult are recorded"


def test_it_accumulates_the_cost_of_every_step_not_just_the_last(conn):
    v = tg.investigate(
        conn, DRIFT,
        complete=scripted({"action": "use_tool", "tool": "flag_history"},
                          {"action": "conclude", "outcome": "unexplained"}),
    )
    assert (v.prompt_tokens, v.completion_tokens) == (20, 10)
    assert v.seconds == pytest.approx(0.2)


# --------------------------------------------------------------------------- #
# Replies it must refuse
# --------------------------------------------------------------------------- #


def test_explained_with_no_cause_is_refused(conn):
    """An empty explanation would enter the memory every later run reads."""
    with pytest.raises(tg.TriageError, match="no cause"):
        tg.investigate(conn, DRIFT,
                       complete=scripted({"action": "conclude", "outcome": "explained"}))


def test_an_outcome_outside_the_enum_is_refused(conn):
    with pytest.raises(tg.TriageError, match="not one of"):
        tg.investigate(conn, DRIFT,
                       complete=scripted({"action": "conclude", "outcome": "probably fine"}))


def test_a_reply_that_is_not_an_object_is_refused_by_its_type(conn):
    def complete(prompt, **_kwargs):
        return llm.Completion(text="[1, 2, 3]", model="stub", prompt_tokens=1,
                              completion_tokens=1, seconds=0.0)

    with pytest.raises(tg.TriageError, match="not an object"):
        tg.investigate(conn, DRIFT, complete=complete)


def test_unusable_json_names_the_step_it_failed_on(conn):
    def complete(prompt, **_kwargs):
        return llm.Completion(text="I think the cost column changed", model="stub",
                              prompt_tokens=1, completion_tokens=1, seconds=0.0)

    with pytest.raises(tg.TriageError, match="step 1"):
        tg.investigate(conn, DRIFT, complete=complete)


@integration
def test_an_unknown_tool_is_answered_rather_than_raised(conn):
    """A wrong tool name is a recoverable mistake: tell it what exists and let it
    try again. Raising would spend the whole investigation on one typo."""
    out = tg.run_tool(conn, "not_a_tool", "", "cost_invalid")
    assert "no such tool" in out
    assert "flag_history" in out, "the message has to say what it could have called"


# --------------------------------------------------------------------------- #
# The tools
# --------------------------------------------------------------------------- #


@integration
@pytest.mark.parametrize("tool", [t.name for t in tg.TOOLS])
def test_every_tool_returns_text_and_caps_its_rows(conn, tool):
    tg.apply_schema(conn)  # prior_verdicts reads the agent's own table
    out = tg.run_tool(conn, tool, "cost", "cost_invalid")
    assert isinstance(out, str) and out
    assert len(out.splitlines()) <= tg.ROW_CAP + 1, "a tool exceeded its row cap"


@integration
def test_a_column_the_model_invented_is_refused_not_interpolated(conn):
    """The one place a model-supplied string reaches an identifier position.

    SOURCE_COLUMNS is the allowlist and there is no fallback, because the
    alternative is an f-string injection with a friendly name.
    """
    assert "not one of the" in tg.run_tool(conn, "raw_values", "cost; DROP TABLE x", "f")
    assert "not one of the" in tg.run_tool(conn, "raw_values", "nonexistent", "f")
    assert "cost |" in tg.run_tool(conn, "raw_values", "cost", "f")


# --------------------------------------------------------------------------- #
# The boundary — this is the invariant, not a nicety
# --------------------------------------------------------------------------- #


def test_the_module_never_writes_to_bronze_silver_or_gold():
    """Asserted by reading the source, because the whole design rests on it.

    The README records that 2 of the 12 rules the quality agent proposed were
    wrong, one of which would have left -1 live in a SUMmed column. A 17% harmful
    rate is fine for a proposal and unacceptable for a mutation, so this agent
    writes exactly one table and a test says so rather than a docstring.
    """
    source = Path(tg.__file__).read_text()
    # `DO UPDATE SET` is part of an upsert onto the table already named by the
    # INSERT, so SET is excluded rather than the whole statement skipped -- an
    # UPDATE of some other table must still be caught.
    writes = re.findall(
        r"(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM|TRUNCATE|ALTER\s+TABLE|DROP\s+TABLE)"
        r"\s+(?!SET\b)([\w.]+)",
        source, re.IGNORECASE,
    )
    assert writes, "the write-detecting regex matched nothing; it has stopped working"
    for target in writes:
        assert target.lower().startswith("public.triage_verdicts"), (
            f"triage writes to {target}, which is outside its own table"
        )


def test_it_is_not_reachable_from_the_pipeline():
    """The same guarantee tests/test_run.py asserts, restated from this side."""
    import pipeline.run as run_module

    assert "triage" not in str(vars(run_module).keys())


# --------------------------------------------------------------------------- #
# Memory
# --------------------------------------------------------------------------- #


@integration
def test_a_verdict_is_persisted_and_read_back_as_memory(conn):
    tg.apply_schema(conn)
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO public.pipeline_runs (stage, status) VALUES ('triage-probe','ok') "
            "RETURNING run_id"
        )
        run_id = cur.fetchone()[0]
    conn.commit()
    try:
        v = tg.Verdict(run_id=run_id, flag="probe_flag", outcome="explained",
                       cause="a new sentinel", evidence="e", proposed_patch="p",
                       steps=2, tools_used=["raw_values"], model="stub",
                       prompt_tokens=1, completion_tokens=2, seconds=0.5)
        tg.record(conn, v)
        assert "a new sentinel" in tg.run_tool(conn, "prior_verdicts", "", "probe_flag")

        # A second look REPLACES the first: two opinions on one drift with no way
        # to choose between them is worse than one.
        tg.record(conn, tg.Verdict(run_id=run_id, flag="probe_flag", outcome="unexplained",
                                   steps=4))
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*), max(outcome) FROM public.triage_verdicts "
                "WHERE run_id=%s AND flag='probe_flag'", (run_id,)
            )
            count, outcome = cur.fetchone()
        assert (count, outcome) == (1, "unexplained")
    finally:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM public.pipeline_runs WHERE run_id=%s", (run_id,))
        conn.commit()


@integration
def test_find_drift_reads_the_run_log_rather_than_parsing_the_detail_string(conn):
    """It must return Drift objects or nothing, never crash on a normal database."""
    drifts = tg.find_drift(conn)
    assert isinstance(drifts, list)
    assert all(isinstance(d, tg.Drift) for d in drifts)
    for d in drifts:
        assert d.flag and d.run_id > 0
        assert "threshold" in d.render()


def test_the_step_schema_only_permits_tools_that_exist():
    """The enum is the guardrail: an invented tool name cannot be sent at all."""
    assert set(tg._STEP_SCHEMA["properties"]["tool"]["enum"]) == set(tg.TOOLS_BY_NAME)
    assert tg._STEP_SCHEMA["additionalProperties"] is False


def test_every_flag_names_the_column_it_is_about():
    """The bug that made this map exist, restated as a test.

    The first live run of this agent was asked to explain `category_unmapped` and
    was handed cost, sla_hours, priority, building and the note -- every column
    except `category`. It blamed priority casing, marked the outcome `explained`,
    and proposed normalising the wrong column. The reasoning over that evidence was
    sound; the evidence was answering a different question.

    So a flag with no mapping is a latent repeat of the same bug, and the tool's
    fallback text is checked too -- silently showing a blind projection is how this
    got shipped the first time.
    """
    from pipeline.transform import FLAG_VOCABULARY

    missing = sorted(set(FLAG_VOCABULARY) - set(tg._FLAG_COLUMN))
    assert not missing, (
        f"{missing} would be investigated without ever showing the column in question"
    )


def test_the_mapped_columns_all_exist_in_the_source():
    """A typo here degrades silently into the fallback, which reads like a limitation."""
    from pipeline.config import SOURCE_COLUMNS

    for flag, column in tg._FLAG_COLUMN.items():
        assert column in SOURCE_COLUMNS, f"{flag} points at '{column}', not a source column"


@integration
def test_the_subject_column_is_shown_and_labelled(conn):
    """Both halves matter: present in the projection, and named as the subject.

    Named, because the failing run proves the model will reason about whichever
    column looks interesting if nothing tells it which one is on trial.
    """
    out = tg.run_tool(conn, "flagged_examples", "", "category_unmapped")
    assert "category (THE COLUMN category_unmapped IS ABOUT)" in out


@integration
def test_a_flag_with_no_mapping_says_so_instead_of_showing_the_wrong_columns(conn):
    out = tg.run_tool(conn, "flagged_examples", "", "invented_flag")
    assert "no column mapping" in out
    assert "raw_values" in out, "the dead end has to name the tool that would work"
