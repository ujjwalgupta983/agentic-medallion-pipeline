"""Triage agent — explains a flag-drift warning instead of leaving it a number.

    make triage            # investigate the last run's drift (needs OPENROUTER_API_KEY)
    make triage-dry        # the drift report and the tools' answers, no model

WHAT PROBLEM THIS SOLVES. silver's drift alarm says `cost_invalid: +25%` and stops.
That is the honest limit of a threshold: it can tell you a share moved, and it
cannot tell you that 340 new rows arrived carrying `cost='PENDING'`, a sentinel
absent from `_COST_SENTINELS`. Somebody has to open psql and go looking. This does
that first pass and writes down what it found.

WHY THIS ONE IS ACTUALLY AGENTIC, where the other two are not. `categories` and
`quality` each make exactly one call with one prompt and no ability to look
anything up — they are single augmented LLM calls, and calling them agents was
always the brief's word rather than an earned one. This has the three properties
that distinguish an agent from a prompt:

  TOOLS      it is given a catalogue of diagnostic queries and CHOOSES which to
             run. Nothing decides for it.
  A LOOP     it observes, asks for a tool, reads the answer, and decides whether
             it can conclude or needs another — up to MAX_STEPS.
  MEMORY     public.triage_verdicts persists what it concluded before, so it can
             recognise a recurrence. This is the part no prompt rewrite can buy.

WHAT IT MAY NOT DO, and why the boundary is where it is.

It PROPOSES. It never mutates bronze, silver or gold. The repo has the measurement
that settles this: of the twelve rules the data-quality agent proposed, two were
wrong, and `cost_negative_values` would have left -1 live in a column that gets
SUMmed — "a regression dressed as a rule". A 17% harmful rate is acceptable for a
proposal a human reads and unacceptable for an automatic correction, so the output
is a patch somebody applies, the same seam agent_output/dq_rules.json already uses.

It also runs OUTSIDE `make run`. pipeline.run makes zero network calls by
construction and tests/test_run.py asserts the import graph; an LLM call inside the
nightly load would make every run non-deterministic and turn a vendor outage into a
warehouse outage. Triage happens after the load, on demand, reading what the load
already recorded.

TOOL RESULTS ARE TRUNCATED. Every tool caps its own output, because an agent that
can ask for 10,280 rows can spend the whole context on one question and a reply cut
off at max_tokens surfaces as a parse error blaming the prompt (see llm.py).
"""

from __future__ import annotations

import argparse
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

from psycopg2.extensions import connection as Connection

from pipeline.agents import llm
from pipeline.config import ROOT
from pipeline.silver import FLAG_DRIFT_THRESHOLD

log = logging.getLogger(__name__)

TRIAGE_SCHEMA_FILE = ROOT / "sql" / "triage.sql"

# The loop's budget. Four is not arbitrary: the tool catalogue has four members, so
# four steps is exactly enough to consult every one of them once and no more. An
# agent that has asked everything and still cannot name a cause has learned that it
# cannot, which is the answer `unexplained` exists to carry.
MAX_STEPS = 4

# Every tool caps its rows. 20 is enough to see a new sentinel dominate a column
# and small enough that four tool calls cannot crowd out the reply.
ROW_CAP = 20

AGENT_NAME = "triage"


class TriageError(RuntimeError):
    """The reply did not conform, and guessing what it meant is not on offer."""


# --------------------------------------------------------------------------- #
# What drifted — the question, taken from what the load already recorded
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class Drift:
    """One flag whose share moved, as the run log recorded it."""

    run_id: int
    flag: str
    previous_rows: int
    current_rows: int
    previous_share: float
    current_share: float

    @property
    def move(self) -> str:
        if self.previous_share == 0:
            return "up from exactly zero"
        return f"{(self.current_share - self.previous_share) / self.previous_share:+.1%}"

    def render(self) -> str:
        return (
            f"{self.flag}: {self.previous_rows} -> {self.current_rows} rows, "
            f"{self.previous_share:.2%} -> {self.current_share:.2%} of the load, "
            f"{self.move} relative (threshold +/-{FLAG_DRIFT_THRESHOLD:.0%})"
        )


_DRIFT = """
WITH runs AS (
    SELECT DISTINCT run_id FROM public.pipeline_run_flags ORDER BY run_id DESC LIMIT 2
),
bounds AS (SELECT max(run_id) AS curr, min(run_id) AS prev FROM runs)
SELECT b.curr, c.flag, p.rows_flagged, c.rows_flagged, p.rows_total, c.rows_total
  FROM bounds b
  JOIN public.pipeline_run_flags c ON c.run_id = b.curr
  LEFT JOIN public.pipeline_run_flags p ON p.run_id = b.prev AND p.flag = c.flag
 WHERE b.curr <> b.prev
"""


def find_drift(conn: Connection, threshold: float = FLAG_DRIFT_THRESHOLD) -> list[Drift]:
    """The flags whose share moved between the last two runs that recorded any.

    Recomputed here rather than parsed out of pipeline_runs.detail: the detail
    string is for a human reading a summary, and rebuilding structured facts by
    parsing prose somebody may reword is how a tool breaks silently.
    """
    with conn.cursor() as cur:
        cur.execute(_DRIFT)
        rows = cur.fetchall()

    out: list[Drift] = []
    for run_id, flag, prev_rows, curr_rows, prev_total, curr_total in rows:
        if prev_rows is None or not prev_total or not curr_total:
            continue
        prev_share = prev_rows / prev_total
        curr_share = curr_rows / curr_total
        if prev_share == 0 and curr_share == 0:
            continue
        moved = curr_share > 0 if prev_share == 0 else abs(
            (curr_share - prev_share) / prev_share
        ) > threshold
        if moved:
            out.append(
                Drift(run_id, flag, prev_rows, curr_rows, prev_share, curr_share)
            )
    return sorted(out, key=lambda d: d.flag)


# --------------------------------------------------------------------------- #
# The tools. Read-only, capped, and chosen BY THE MODEL.
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class Tool:
    name: str
    takes_column: bool
    describe: str
    run: Callable[[Connection, str], str]


def _rows_to_text(rows: Sequence[tuple], header: str) -> str:
    if not rows:
        return f"{header}\n  (no rows)"
    body = "\n".join("  " + " | ".join("" if v is None else str(v) for v in r) for r in rows)
    return f"{header}\n{body}"


def _flag_history(conn: Connection, _: str) -> str:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT run_id, flag, rows_flagged, rows_total,"
            "       round(100.0 * rows_flagged / NULLIF(rows_total, 0), 2) AS pct"
            "  FROM public.pipeline_run_flags"
            " WHERE flag = %s ORDER BY run_id DESC LIMIT %s",
            (_, ROW_CAP),
        )
        return _rows_to_text(cur.fetchall(), "run_id | flag | flagged | total | pct")


def _raw_values(conn: Connection, column: str) -> str:
    """Top raw values for one source column, straight out of bronze.

    The column name is checked against SOURCE_COLUMNS before it reaches SQL. It is
    a model-supplied string going into an identifier position, which is the one
    place in this repo where an f-string into SQL would be an injection, so the
    allowlist is the control and there is no fallback.
    """
    from pipeline.config import SOURCE_COLUMNS

    if column not in SOURCE_COLUMNS:
        return f"'{column}' is not one of the {len(SOURCE_COLUMNS)} source columns"
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT {column}, count(*) FROM bronze.tickets "  # noqa: S608 - allowlisted above
            f"GROUP BY 1 ORDER BY 2 DESC LIMIT %s",
            (ROW_CAP,),
        )
        return _rows_to_text(cur.fetchall(), f"{column} | rows")


# WHICH COLUMN EACH FLAG IS ABOUT. The tool below leads with it, and this map exists
# because the first live run of this agent failed exactly here. Asked to explain
# category_unmapped, `flagged_examples` returned cost, sla_hours, priority, building
# and the note -- every column except `category`. The model reasoned correctly over
# the evidence it was handed and confidently blamed priority casing, then proposed a
# patch normalising the priority column. The diagnosis was wrong and the tool was
# wronger: a fixed projection cannot answer a question about a column it omits.
#
# Every member of transform.FLAG_VOCABULARY must appear here, asserted by
# test_every_flag_names_the_column_it_is_about -- a new flag falling back to a blind
# projection is the same bug wearing a different name.
_FLAG_COLUMN: dict[str, str] = {
    "category_unmapped": "category",
    "category_swap_repaired": "category",
    "cost_invalid": "cost",
    "sla_invalid": "sla_hours",
    "priority_unmapped": "priority",
    "building_unknown": "building",
    "created_at_unparsed": "created_at",
    "resolved_at_unparsed": "resolved_at",
    "ambiguous_date": "created_at",
    "negative_duration": "created_at",
    "unverified_dup_claim": "resolution_notes",
    "resolution_note_unrecognised": "resolution_notes",
}


def _flagged_examples(conn: Connection, flag: str) -> str:
    """The distinct values of the flag's own column, among flagged rows, by count.

    Two things make this the decisive tool rather than a sample, and both were
    learned from the same failing run:

    GROUPED, not sampled. The old version was `LIMIT 20` with no ORDER BY over the
    whole table, so it returned twenty arbitrary rows -- in practice the oldest,
    which pre-dated the drift entirely. The values that CAUSED the alarm need not
    appear in an arbitrary sample of the rows carrying it.

    FILTERED BY THE FLAG, which inverts the ranking the right way. `raw_values`
    ranks by frequency across all of bronze, so a newly-arrived rare value -- the
    usual cause of a drift -- is the one thing certain to fall below the cap. Here
    the flag is the filter, so the offending values are the TOP rows, not the
    missing ones.

    The subject column comes from _FLAG_COLUMN and is re-checked against
    SOURCE_COLUMNS, so nothing model-supplied reaches an identifier position.
    """
    from pipeline.config import SOURCE_COLUMNS

    subject = _FLAG_COLUMN.get(flag)
    if subject is None or subject not in SOURCE_COLUMNS:
        return (
            f"'{flag}' has no column mapping, so there is no subject to show. "
            f"Use raw_values on a column you suspect instead."
        )
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT coalesce(nullif(btrim(b.{subject}::text), ''), '(blank)'),"  # noqa: S608
            "        count(*), min(s.source_row)"
            "  FROM silver.tickets s"
            "  JOIN bronze.tickets b USING (source_file, source_row)"
            " WHERE s.quality_flags LIKE %s"
            " GROUP BY 1 ORDER BY 2 DESC LIMIT %s",
            (f"%{flag}%", ROW_CAP),
        )
        return _rows_to_text(
            cur.fetchall(),
            f"{subject} (THE COLUMN {flag} IS ABOUT) | flagged rows | example source_row",
        )


def _prior_verdicts(conn: Connection, flag: str) -> str:
    """THE MEMORY. What this agent concluded about this flag before."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT run_id, outcome, cause FROM public.triage_verdicts"
            " WHERE flag = %s ORDER BY run_id DESC LIMIT %s",
            (flag, ROW_CAP),
        )
        return _rows_to_text(cur.fetchall(), "run_id | outcome | cause")


TOOLS: tuple[Tool, ...] = (
    Tool("flag_history", False, "this flag's share over the last runs", _flag_history),
    Tool("raw_values", True,
         "top values of one source column across ALL of bronze -- shows what is NORMAL. "
         "Common values dominate the cap, so a new rare value may not appear here at all",
         _raw_values),
    Tool("flagged_examples", False,
         "the distinct values of THIS FLAG'S OWN column among flagged rows, by count "
         "-- shows what is BROKEN. Start here: it names its subject column in the header",
         _flagged_examples),
    Tool("prior_verdicts", False, "what triage concluded about this flag before", _prior_verdicts),
)
TOOLS_BY_NAME = {t.name: t for t in TOOLS}


def run_tool(conn: Connection, name: str, argument: str, flag: str) -> str:
    tool = TOOLS_BY_NAME.get(name)
    if tool is None:
        return f"no such tool {name!r}. Available: {', '.join(TOOLS_BY_NAME)}"
    return tool.run(conn, argument if tool.takes_column else flag)


# --------------------------------------------------------------------------- #
# The loop
# --------------------------------------------------------------------------- #

_SYSTEM = (
    "You are triaging a data-quality alarm in a support-ticket pipeline. "
    "You may call ONE tool per turn to gather evidence, then conclude. "
    "You never modify data: your conclusion is a proposal a human will read. "
    "Answering 'unexplained' is correct when the evidence does not support a cause "
    "— inventing one is worse than admitting you cannot say."
)

_STEP_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["action"],
    "properties": {
        "action": {"type": "string", "enum": ["use_tool", "conclude"]},
        "tool": {"type": "string", "enum": [t.name for t in TOOLS]},
        "column": {"type": "string"},
        "outcome": {"type": "string", "enum": ["explained", "unexplained"]},
        "cause": {"type": "string"},
        "evidence": {"type": "string"},
        "proposed_patch": {"type": "string"},
    },
}


@dataclass
class Verdict:
    """What the loop concluded, plus what it cost to get there."""

    run_id: int
    flag: str
    outcome: str
    cause: str | None = None
    evidence: str | None = None
    proposed_patch: str | None = None
    steps: int = 0
    tools_used: list[str] = field(default_factory=list)
    model: str | None = None
    prompt_tokens: int = 0
    completion_tokens: int = 0
    seconds: float = 0.0


def _catalogue() -> str:
    return "\n".join(
        f"  {t.name}"
        + (" (needs \"column\")" if t.takes_column else "")
        + f" — {t.describe}"
        for t in TOOLS
    )


def investigate(conn: Connection, drift: Drift, *, model: str | None = None,
                complete: Callable[..., llm.Completion] = llm.complete) -> Verdict:
    """Observe, choose a tool, read the answer, decide. Up to MAX_STEPS.

    `complete` is injected so the loop can be driven by a stub in tests: a
    multi-turn agent whose only test needs a live key is a multi-turn agent
    nobody tests.
    """
    verdict = Verdict(run_id=drift.run_id, flag=drift.flag, outcome="unexplained")
    transcript: list[str] = [
        f"ALARM: {drift.render()}",
        f"TOOLS you may call, one per turn:\n{_catalogue()}",
    ]

    for step in range(MAX_STEPS):
        prompt = (
            "\n\n".join(transcript)
            + "\n\nReply with JSON. To gather evidence: "
            '{"action":"use_tool","tool":"...","column":"..."}. '
            'To finish: {"action":"conclude","outcome":"explained|unexplained",'
            '"cause":"one sentence","evidence":"the tool output it rests on",'
            '"proposed_patch":"a diff a human could apply, or an empty string"}.'
        )
        reply = complete(prompt, system=_SYSTEM, schema=_STEP_SCHEMA, model=model)
        verdict.model = reply.model
        verdict.prompt_tokens += reply.prompt_tokens
        verdict.completion_tokens += reply.completion_tokens
        verdict.seconds += reply.seconds
        verdict.steps = step + 1

        # extract_json already parses, and tolerates the ```json fences small
        # models add regardless of instruction. A non-object reply is refused
        # rather than coerced: `.get` on a list raises somewhere less obvious.
        try:
            move = llm.extract_json(reply.text)
        except (ValueError, llm.LLMUnavailable) as exc:
            raise TriageError(f"step {step + 1} was not usable JSON: {exc}") from exc
        if not isinstance(move, dict):
            raise TriageError(f"step {step + 1} returned {type(move).__name__}, not an object")

        if move.get("action") == "conclude":
            outcome = move.get("outcome")
            if outcome not in ("explained", "unexplained"):
                raise TriageError(f"outcome {outcome!r} is not one of explained/unexplained")
            verdict.outcome = outcome
            verdict.cause = (move.get("cause") or "").strip() or None
            verdict.evidence = (move.get("evidence") or "").strip() or None
            verdict.proposed_patch = (move.get("proposed_patch") or "").strip() or None
            # 'explained' with no cause is a contradiction, and letting it through
            # would put an empty explanation in the memory every later run reads.
            if verdict.outcome == "explained" and verdict.cause is None:
                raise TriageError("outcome 'explained' with no cause")
            return verdict

        name = move.get("tool", "")
        column = move.get("column", "")
        result = run_tool(conn, name, column, drift.flag)
        verdict.tools_used.append(name)
        transcript.append(f"TOOL {name}({column or drift.flag}) returned:\n{result}")

    # Out of steps. `unexplained` stands, and the tools it did consult are recorded
    # so a reader can see whether it ran out of budget or out of ideas.
    log.warning("triage: %s — no conclusion in %d steps", drift.flag, MAX_STEPS)
    return verdict


# --------------------------------------------------------------------------- #
# Persistence — the only table this module writes
# --------------------------------------------------------------------------- #


def apply_schema(conn: Connection) -> None:
    with conn.cursor() as cur:
        cur.execute(TRIAGE_SCHEMA_FILE.read_text())
    conn.commit()


_UPSERT = """
INSERT INTO public.triage_verdicts
    (run_id, flag, outcome, cause, evidence, proposed_patch, steps, tools_used,
     model, prompt_tokens, completion_tokens, seconds)
VALUES (%(run_id)s, %(flag)s, %(outcome)s, %(cause)s, %(evidence)s, %(proposed_patch)s,
        %(steps)s, %(tools_used)s, %(model)s, %(prompt_tokens)s, %(completion_tokens)s,
        %(seconds)s)
ON CONFLICT (run_id, flag) DO UPDATE SET
    outcome = excluded.outcome, cause = excluded.cause, evidence = excluded.evidence,
    proposed_patch = excluded.proposed_patch, steps = excluded.steps,
    tools_used = excluded.tools_used, model = excluded.model,
    prompt_tokens = excluded.prompt_tokens, completion_tokens = excluded.completion_tokens,
    seconds = excluded.seconds, ran_at = now()
"""


def record(conn: Connection, verdict: Verdict) -> None:
    with conn.cursor() as cur:
        cur.execute(_UPSERT, vars(verdict))
    conn.commit()


def render(verdicts: Sequence[Verdict]) -> str:
    if not verdicts:
        return "\n  No flag moved past the threshold between the last two runs.\n"
    out = ["", "  TRIAGE", ""]
    for v in verdicts:
        out.append(f"  {v.flag}  [{v.outcome}]  {v.steps} step(s), tools: "
                   f"{', '.join(v.tools_used) or 'none'}")
        if v.cause:
            out.append(f"      cause    : {v.cause}")
        if v.evidence:
            out.append(f"      evidence : {v.evidence[:200]}")
        if v.proposed_patch:
            out.append("      PROPOSED PATCH — read it, do not apply it blind:")
            for line in v.proposed_patch.splitlines()[:12]:
                out.append(f"        {line}")
        out.append("")
    total = sum(v.prompt_tokens + v.completion_tokens for v in verdicts)
    explained = sum(1 for v in verdicts if v.outcome == "explained")
    out.append(f"  {explained} of {len(verdicts)} explained, {total:,} tokens.")
    out.append("  Nothing was changed. Every patch above is a proposal.")
    out.append("")
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:  # pragma: no cover - entry point
    from pipeline import db

    parser = argparse.ArgumentParser(description="Explain the last run's flag drift.")
    parser.add_argument("--dry-run", action="store_true",
                        help="show the drift and every tool's answer; call no model")
    parser.add_argument("--model", default=None)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    conn = db.connect()
    try:
        apply_schema(conn)
        drifts = find_drift(conn)
        if not drifts:
            print(render([]))
            return 0
        if args.dry_run:
            for d in drifts:
                print(f"\n  ALARM: {d.render()}")
                for tool in TOOLS:
                    arg = "cost" if tool.takes_column else d.flag
                    print(f"\n  {tool.name}({arg}):\n{run_tool(conn, tool.name, arg, d.flag)}")
            return 0
        verdicts = []
        for d in drifts:
            try:
                v = investigate(conn, d, model=args.model)
            except (TriageError, llm.LLMUnavailable) as exc:
                print(f"\n  {d.flag}: REFUSED — {exc}\n")
                record(conn, Verdict(d.run_id, d.flag, "refused", steps=0))
                continue
            record(conn, v)
            verdicts.append(v)
        print(render(verdicts))
    finally:
        conn.close()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
