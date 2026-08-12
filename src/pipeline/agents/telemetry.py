"""Agent cost accounting — the numbers out of agent_output/ and into a table.

Both agents already measure what they cost. They write it to JSON files under
`agent_output/`, one file per run, overwritten by the next run, where nothing can
aggregate them and nothing keeps yesterday's figure. This module moves those
numbers into `public.agent_runs` so the question the review asks — "what have the
agents cost this month" — has an answer that is a query rather than an
archaeology exercise across three files with three different shapes.

WHY A LOADER OVER COMMITTED ARTEFACTS, AND NOT AN INSERT INSIDE EACH AGENT.

The alternative is one line in categories.py and one in quality.py, writing a row
at the moment the completion returns. It is the obvious design and it is worse
here, for three reasons that are about this repository and not about taste:

  1. The numbers already exist on disk, committed, reviewed and cited in the
     README. A loader can be written, run and verified today against real data.
     An instrumented agent can only be verified by spending an API key, and
     `make agents` is the one entry point in this project that needs one — so the
     instrumentation would be the least-tested code in the tree.
  2. It keeps the database out of the agent path entirely. `make agents` works
     with no Postgres at all today, and a run that classified 70 labels
     successfully should not be reported as failed because a container was down.
  3. The agents' output files are the artefact a human reviews. Making the table
     a projection of the reviewed artefact means the table cannot disagree with
     the document the reviewer signed off — which is exactly the relationship
     silver has with bronze.

WHAT THAT SEAM COSTS, stated plainly because it is a real hole: an agent run
whose artefact was never committed is invisible to this table. Overwrite
`classification_run.json` twice before committing and the middle run never
existed. `make eval-live` writes `eval_offline.json`'s sibling `eval_live.json`
and this loader will read it, but only once someone commits it. That is a
tolerable gap while runs are hand-driven and rare — three artefacts exist in
total — and it stops being tolerable the moment anything runs an agent on a
schedule. At that point the right fix is not to abandon this loader but to have
the agents append a JSON line per run to an `agent_output/runs.jsonl` that is
never overwritten, and point the loader at that.

The other consequence: `ran_at` is the git commit date of the artefact, because
none of the three files records a time of its own. See sql/agent_runs.sql.

Run it:

    uv run python -m pipeline.agents.telemetry           # load, then report
    uv run python -m pipeline.agents.telemetry --report  # report only
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import subprocess
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

from psycopg2.extensions import connection as Connection
from psycopg2.extras import Json, execute_values

from pipeline.agents import evaluate
from pipeline.config import ROOT

log = logging.getLogger(__name__)

# Derived from this file's location the way SILVER_SCHEMA_FILE and
# GOLD_SCHEMA_FILE are, so it resolves identically regardless of the working
# directory. Not added to config.py, which is owned elsewhere.
AGENT_RUNS_SCHEMA_FILE = ROOT / "sql" / "agent_runs.sql"

ARTEFACT_DIR = ROOT / "agent_output"

PRODUCTION = "production"
EVALUATION = "evaluation"

CLASSIFY_AGENT = "classify_categories"
QUALITY_AGENT = "propose_quality_rules"

# The artefacts this loader knows how to read, named rather than globbed.
# `ARTEFACT_DIR.glob("*.json")` would be shorter and would turn any stray file a
# developer drops in that directory into a hard failure of the whole load — the
# unknown-shape guard below is meant to catch a CHANGED artefact, not to police
# the directory. Missing files are skipped: eval_live.json only exists after
# somebody has paid for `make eval-live`.
KNOWN_ARTEFACTS: tuple[Path, ...] = (
    ARTEFACT_DIR / "classification_run.json",
    ARTEFACT_DIR / "dq_rules.json",
    ARTEFACT_DIR / "eval_offline.json",
    ARTEFACT_DIR / "eval_live.json",
)

# The eval report's own `source` field, mapped to whether those tokens were spent
# on that run. Read from the artefact rather than inferred from the filename: a
# `--out` flag can put a live report in any file it likes, and `evaluate.py`
# writes this key on every run precisely so the provenance travels with the
# numbers. An unrecognised value is an error, not a default — see _eval_report.
EVAL_SOURCE_IS_BILLABLE: dict[str, bool] = {
    "live model": True,
    "replayed cassette (reconstructed)": False,
}

# The fields that constitute the identity of a record, hashed to form the natural
# key. Everything the table REPORTS is in here; everything about where it was
# found or when it was loaded is not. See the natural-key comment in
# sql/agent_runs.sql for why the hash is over this and not over the file's bytes.
_IDENTITY_FIELDS: tuple[str, ...] = (
    "agent",
    "model",
    "prompt_version",
    "run_kind",
    "variant",
    "billable",
    "prompt_tokens",
    "completion_tokens",
    "seconds",
    "detail",
)


class TelemetryError(RuntimeError):
    """An artefact cannot be turned into rows this table would be willing to hold.

    Raised before anything is written, never during. Every caller of
    `read_artefact` parses the whole batch first and inserts second, so a
    malformed third file leaves the first two unloaded rather than half-loaded.
    """


# --------------------------------------------------------------------------- #
# One row
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class AgentRun:
    """One agent call, as public.agent_runs holds it.

    Every optional field defaults to None rather than to 0 or ''. That is the
    same rule bronze states for its JSONB payload: an absent key must read back
    as SQL NULL, because "the artefact did not record this" and "the artefact
    recorded zero" are different facts and only one of them is safe to sum.
    """

    agent: str
    run_kind: str
    billable: bool
    source_artefact: str
    record_locator: str
    model: str | None = None
    prompt_version: int | None = None
    variant: str | None = None
    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    seconds: float | None = None
    ran_at: datetime | None = None
    ran_at_source: str | None = None
    detail: dict[str, Any] = field(default_factory=dict)

    @property
    def record_sha256(self) -> str:
        """The natural key's content half.

        `sort_keys` and the tight separators make this a canonical form, so two
        loads of the same numbers hash the same however the source file happened
        to be formatted. `default` is deliberately not passed to json.dumps: a
        value that will not serialise is a bug in a reader, and stringifying it
        would hide the bug behind a stable-looking hash.
        """
        payload = {name: getattr(self, name) for name in _IDENTITY_FIELDS}
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()


# --------------------------------------------------------------------------- #
# Reading the artefacts
# --------------------------------------------------------------------------- #


def _absent_or(kind: Callable[[Any], Any], doc: dict[str, Any], key: str, where: str) -> Any:
    """`doc[key]` coerced, or None when the key is ABSENT or explicitly null.

    Written out rather than using `doc.get(key, 0)`, which is the one-character
    mistake this whole module is about: it turns "the artefact never recorded
    prompt_version" into "prompt v0 ran", and the difference survives all the way
    into a sum that nothing will ever flag.
    """
    if key not in doc or doc[key] is None:
        return None
    try:
        return kind(doc[key])
    except (TypeError, ValueError) as exc:
        raise TelemetryError(f"{where}: {key}={doc[key]!r} is not a {kind.__name__}") from exc


def _subset(doc: dict[str, Any], keys: Sequence[str]) -> dict[str, Any]:
    """The keys that are present, in the order given. Absent keys stay absent."""
    return {k: doc[k] for k in keys if k in doc}


def _classification_run(
    doc: dict[str, Any], source: str, when: tuple[datetime | None, str | None]
) -> tuple[list[AgentRun], list[str]]:
    """agent_output/classification_run.json — one production run of the classifier."""
    ran_at, ran_at_source = when
    row = AgentRun(
        agent=CLASSIFY_AGENT,
        run_kind=PRODUCTION,
        # A production run always reached the model: categories.py has no replay
        # path of its own, so if this file exists the tokens in it were spent.
        billable=True,
        source_artefact=source,
        record_locator="$",
        model=_absent_or(str, doc, "model", source),
        # Absent in the committed artefact: categories.py records prompt_version
        # today, but the file on disk was written before it did. This is the live
        # example of why the column is nullable, not a hypothetical.
        prompt_version=_absent_or(int, doc, "prompt_version", source),
        prompt_tokens=_absent_or(int, doc, "prompt_tokens", source),
        completion_tokens=_absent_or(int, doc, "completion_tokens", source),
        seconds=_absent_or(float, doc, "seconds", source),
        ran_at=ran_at,
        ran_at_source=ran_at_source,
        detail=_subset(doc, ("labels_total", "decided_by_code", "decided_by_model",
                             "agent_share")),
    )
    return [row], []


def _quality_rules(
    doc: dict[str, Any], source: str, when: tuple[datetime | None, str | None]
) -> tuple[list[AgentRun], list[str]]:
    """agent_output/dq_rules.json — one production run of the quality agent."""
    ran_at, ran_at_source = when
    row = AgentRun(
        agent=QUALITY_AGENT,
        run_kind=PRODUCTION,
        billable=True,
        source_artefact=source,
        record_locator="$",
        model=_absent_or(str, doc, "model", source),
        prompt_version=_absent_or(int, doc, "prompt_version", source),
        prompt_tokens=_absent_or(int, doc, "prompt_tokens", source),
        completion_tokens=_absent_or(int, doc, "completion_tokens", source),
        seconds=_absent_or(float, doc, "seconds", source),
        ran_at=ran_at,
        ran_at_source=ran_at_source,
        detail=_subset(doc, ("profile_bytes", "entries_returned", "accepted", "silent_zero")),
    )
    return [row], []


def _eval_report(
    doc: dict[str, Any], source: str, when: tuple[datetime | None, str | None]
) -> tuple[list[AgentRun], list[str]]:
    """agent_output/eval_*.json — one row per REPEAT, not per variant.

    Per repeat because a repeat is one call to the model and therefore one thing
    that cost something. The variant block's `prompt_tokens_mean` is a MEAN over
    its repeats: loading that as a token count would report a three-repeat live
    run at a third of what it spent, and the error scales with --repeats.

    A variant that carries an `error` instead of repeats contributes no rows and
    is returned as a note. `make eval` offline reports the two ablations that way
    — nobody has ever paid for those replies — and a zero-token row for them would
    say "this variant ran and cost nothing", which is a different and false claim
    from "this variant has never run".
    """
    ran_at, ran_at_source = when
    provenance = doc.get("source")
    if provenance not in EVAL_SOURCE_IS_BILLABLE:
        raise TelemetryError(
            f"{source}: source={provenance!r} — cannot tell whether these tokens were "
            f"spent on this run or replayed from a tape, and guessing either way "
            f"corrupts every spend total. Known: "
            f"{', '.join(repr(k) for k in EVAL_SOURCE_IS_BILLABLE)}"
        )
    billable = EVAL_SOURCE_IS_BILLABLE[provenance]

    variants = doc.get("variants")
    if not isinstance(variants, list):
        raise TelemetryError(f"{source}: 'variants' is {type(variants).__name__}, not a list")

    rows: list[AgentRun] = []
    notes: list[str] = []
    for block in variants:
        if not isinstance(block, dict):
            raise TelemetryError(f"{source}: a member of 'variants' is not an object")
        name = block.get("variant")
        if not isinstance(name, str):
            raise TelemetryError(
                f"{source}: a member of 'variants' has no string 'variant' name "
                f"(got {name!r}), so nothing in it can be attributed"
            )
        if block.get("error") is not None:
            notes.append(f"{source}: variant {name!r} was not scored ({block['error']})")
            continue
        # The variant -> prompt mapping is evaluate's, read from it rather than
        # copied here so the two cannot drift. An unknown variant is refused: the
        # alternative is to attribute its tokens to a guessed agent, and a
        # fabricated attribution under a real agent's name is worse than a
        # failed load somebody has to look at.
        agent = evaluate.VARIANTS.get(name)
        if agent is None:
            raise TelemetryError(
                f"{source}: variant {name!r} is not one of evaluate.VARIANTS "
                f"({', '.join(sorted(evaluate.VARIANTS))}), so its tokens cannot be "
                f"attributed to an agent"
            )
        for index, repeat in enumerate(block.get("repeats", [])):
            if not isinstance(repeat, dict):
                raise TelemetryError(f"{source}: variant {name!r} repeat {index} is not an object")
            here = f"{source} $.variants[{name}].repeats[{index}]"
            rows.append(
                AgentRun(
                    agent=agent,
                    run_kind=EVALUATION,
                    billable=billable,
                    source_artefact=source,
                    # Keyed by variant NAME rather than by array index, so adding
                    # a variant to the report does not renumber the rows already
                    # loaded and mint duplicates of all of them.
                    record_locator=f"$.variants[{name}].repeats[{index}]",
                    model=_absent_or(str, block, "model", here),
                    prompt_version=_absent_or(int, block, "prompt_version", here),
                    variant=name,
                    prompt_tokens=_absent_or(int, repeat, "prompt_tokens", here),
                    completion_tokens=_absent_or(int, repeat, "completion_tokens", here),
                    seconds=_absent_or(float, repeat, "seconds", here),
                    ran_at=ran_at,
                    ran_at_source=ran_at_source,
                    detail=_subset(repeat, ("asked", "answered", "correct", "accuracy",
                                            "coverage", "format_compliance",
                                            "enum_violations")),
                )
            )
    return rows, notes


@dataclass(frozen=True)
class Shape:
    """One artefact shape: how to recognise it, and how to read it."""

    name: str
    marker: frozenset[str]
    read: Callable[
        [dict[str, Any], str, tuple[datetime | None, str | None]],
        tuple[list[AgentRun], list[str]],
    ]


# Recognised by CONTENT, not by filename. `--out` lets evaluate.py write its
# report anywhere, and a shape check that trusts the name would happily load an
# eval report as a classification run and record its `variants` list as a token
# count. Each marker is the smallest set of keys that only that shape has.
SHAPES: tuple[Shape, ...] = (
    Shape("classification_run", frozenset({"labels_total", "agent_share"}), _classification_run),
    Shape("quality_rules", frozenset({"rules", "entries_returned"}), _quality_rules),
    Shape("eval_report", frozenset({"harness", "variants"}), _eval_report),
)


def _git(*args: str) -> str | None:
    """One read-only git command from the repo root, or None if git cannot answer.

    subprocess rather than a library because there is no git dependency in this
    project and adding one to read two fields would not survive the "a dependency
    has to earn its place" test llm.py applies to an HTTP client. Failure of any
    kind — no git binary, not a repository, a non-zero exit — returns None and the
    caller records an unknown timestamp, which is a state the schema supports.
    """
    try:
        done = subprocess.run(
            ("git", *args), cwd=ROOT, capture_output=True, text=True, timeout=10, check=False
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return done.stdout if done.returncode == 0 else None


def committed_at(path: Path) -> tuple[datetime | None, str | None]:
    """When git last committed these exact bytes, and how we know.

    Returns (None, None) when the file differs from HEAD or is untracked. That
    check is the point rather than a nicety: `git log -1` on a modified file
    returns the date of the LAST COMMITTED version, which would date a brand-new
    run to whenever the previous one was committed — a wrong timestamp that looks
    entirely plausible in a monthly report. Unknown is the better answer, and the
    view has a bucket for it.
    """
    dirty = _git("status", "--porcelain", "--", str(path))
    if dirty is None or dirty.strip():
        return (None, None)
    stamp = _git("log", "-1", "--format=%cI", "--", str(path))
    if stamp is None or not stamp.strip():
        return (None, None)
    return (datetime.fromisoformat(stamp.strip()), "git-commit")


def _relative(path: Path) -> str:
    """Repo-relative where possible. A path outside the tree is stored absolute —
    it is still the honest answer to "where did this come from", and a test's
    tmp_path artefact has to be recordable."""
    return str(path.relative_to(ROOT)) if path.is_relative_to(ROOT) else str(path)


def read_artefact(path: Path) -> tuple[list[AgentRun], list[str]]:
    """Parse one artefact into rows. Raises TelemetryError; never writes anything."""
    source = _relative(path)
    try:
        doc = json.loads(path.read_text())
    except json.JSONDecodeError as exc:
        raise TelemetryError(f"{source}: not valid JSON — {exc}") from exc
    if not isinstance(doc, dict):
        raise TelemetryError(f"{source}: top level is a {type(doc).__name__}, expected an object")

    matched = [shape for shape in SHAPES if shape.marker <= doc.keys()]
    if len(matched) != 1:
        # One message for both "nothing matched" and "two shapes matched",
        # because the fix is the same in both cases: look at the keys, then at
        # SHAPES. Listing the file's own keys means the reader does not have to
        # open it to see what went wrong.
        known = "; ".join(f"{s.name} needs {sorted(s.marker)}" for s in SHAPES)
        raise TelemetryError(
            f"{source}: {len(matched)} artefact shapes match its top-level keys "
            f"{sorted(doc)}. Known shapes: {known}. Nothing was loaded from this file "
            f"or from any other in this batch."
        )
    return matched[0].read(doc, source, committed_at(path))


# --------------------------------------------------------------------------- #
# Writing
# --------------------------------------------------------------------------- #

_COLUMNS: tuple[str, ...] = (
    "agent",
    "model",
    "prompt_version",
    "run_kind",
    "variant",
    "billable",
    "prompt_tokens",
    "completion_tokens",
    "seconds",
    "ran_at",
    "ran_at_source",
    "source_artefact",
    "record_locator",
    "record_sha256",
    "detail",
)

# ON CONFLICT names the constraint instead of listing its columns, so a future
# unique index on something else still raises here rather than being swallowed by
# an untargeted DO NOTHING. RETURNING gives the exact number of rows that were
# new — cur.rowcount after execute_values reports only the last page.
_INSERT = f"""
INSERT INTO public.agent_runs ({", ".join(_COLUMNS)})
VALUES %s
ON CONFLICT ON CONSTRAINT agent_runs_natural_key DO NOTHING
RETURNING agent_run_id
"""


@dataclass
class LoadResult:
    artefacts: list[str] = field(default_factory=list)
    records: int = 0
    inserted: int = 0
    already_present: int = 0
    notes: list[str] = field(default_factory=list)

    @property
    def detail(self) -> str:
        return (
            f"artefacts={len(self.artefacts)} records={self.records} "
            f"inserted={self.inserted} already_present={self.already_present}"
        )


def apply_schema(conn: Connection) -> None:
    """Apply sql/agent_runs.sql. Idempotent — IF NOT EXISTS and CREATE OR REPLACE."""
    with conn.cursor() as cur:
        cur.execute(AGENT_RUNS_SCHEMA_FILE.read_text())
    conn.commit()
    log.info("agent_runs schema applied")


def load(conn: Connection, paths: Sequence[Path] | None = None) -> LoadResult:
    """Load every artefact into public.agent_runs. Safe to run repeatedly.

    Does NOT commit — `main` does, the way db.connect's docstring says callers own
    the transaction. That is what lets a test load, assert and roll back, and it
    is what makes the batch atomic: the parse loop below finishes before the
    INSERT starts, so one unreadable artefact aborts the whole load with nothing
    written rather than leaving the first two files in and the third out.

    Not wrapped in `db.run_stage`. public.pipeline_runs counts medallion stages
    with rows_in/rows_out in TICKETS; a telemetry load moves no tickets, and
    recording it there would put loader invocations in the same log as bronze,
    silver and gold and make "how many pipeline runs were there" wrong.
    """
    candidates = list(paths) if paths is not None else list(KNOWN_ARTEFACTS)
    present = [p for p in candidates if p.exists()]
    if not present:
        raise TelemetryError(
            f"none of the {len(candidates)} artefact paths exist — run `make agents` "
            f"or `make eval` first. Looked for: "
            f"{', '.join(p.name for p in candidates)}"
        )

    result = LoadResult()
    runs: list[AgentRun] = []
    for path in present:
        rows, notes = read_artefact(path)
        runs.extend(rows)
        result.notes.extend(notes)
        result.artefacts.append(_relative(path))
    result.records = len(runs)

    values = [
        (
            run.agent,
            run.model,
            run.prompt_version,
            run.run_kind,
            run.variant,
            run.billable,
            run.prompt_tokens,
            run.completion_tokens,
            run.seconds,
            run.ran_at,
            run.ran_at_source,
            run.source_artefact,
            run.record_locator,
            run.record_sha256,
            Json(run.detail),
        )
        for run in runs
    ]
    with conn.cursor() as cur:
        returned = execute_values(cur, _INSERT, values, page_size=len(values) or 1, fetch=True)
    result.inserted = len(returned)
    result.already_present = result.records - result.inserted
    log.info("agent telemetry: %s", result.detail)
    return result


# --------------------------------------------------------------------------- #
# Answering the question
# --------------------------------------------------------------------------- #

_BY_MONTH = """
SELECT month, agent, runs, billable_runs, replayed_runs, billable_runs_counted,
       coalesce(prompt_tokens, 0), coalesce(completion_tokens, 0),
       coalesce(total_tokens, 0), coalesce(seconds, 0)
FROM public.agent_cost_by_month
ORDER BY month DESC NULLS LAST, agent
"""


@dataclass(frozen=True)
class MonthRow:
    """One (month, agent) line of public.agent_cost_by_month.

    The four sums are coalesced to 0 IN THE QUERY, not in the table: a month with
    no billable runs sums to SQL NULL, and 0 is the right thing to PRINT for it
    precisely because `billable_runs` is printed beside it and says why. The
    distinction the storage layer protects is not the one a report needs to make.
    """

    month: date | None
    agent: str
    runs: int
    billable_runs: int
    replayed_runs: int
    billable_runs_counted: int
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    seconds: float


@dataclass(frozen=True)
class Price:
    """A model rate, with where it came from. All three or none — see below."""

    usd_per_mtok_in: float
    usd_per_mtok_out: float
    source: str

    def usd(self, prompt_tokens: int, completion_tokens: int) -> float:
        return (
            prompt_tokens * self.usd_per_mtok_in + completion_tokens * self.usd_per_mtok_out
        ) / 1_000_000


def cost_by_month(conn: Connection) -> list[MonthRow]:
    with conn.cursor() as cur:
        cur.execute(_BY_MONTH)
        return [MonthRow(*row) for row in cur.fetchall()]


def render_summary(rows: Sequence[MonthRow], *, today: date, price: Price | None = None) -> str:
    """The review's question, rendered. Never a number without its denominator."""
    out: list[str] = []
    out.append("")
    out.append("  AGENT COST BY MONTH   (public.agent_cost_by_month)")
    out.append("")
    if not rows:
        out.append("  No agent runs recorded yet. Load some:")
        out.append("    uv run python -m pipeline.agents.telemetry")
        out.append("")
        return "\n".join(out)

    head = (
        f"  {'month':<9} {'agent':<22} {'runs':>5} {'bill':>5} {'replay':>7} "
        f"{'in':>8} {'out':>8} {'total':>8} {'secs':>8}"
    )
    if price is not None:
        head += f" {'USD':>10}"
    out.append(head)
    out.append("  " + "-" * (len(head) - 2))

    for row in rows:
        month = row.month.strftime("%Y-%m") if row.month else "(unknown)"
        line = (
            f"  {month:<9} {row.agent:<22} {row.runs:>5} {row.billable_runs:>5} "
            f"{row.replayed_runs:>7} {row.prompt_tokens:>8,} {row.completion_tokens:>8,} "
            f"{row.total_tokens:>8,} {row.seconds:>8.1f}"
        )
        if price is not None:
            line += f" {price.usd(row.prompt_tokens, row.completion_tokens):>10.4f}"
        out.append(line)

    runs = sum(r.runs for r in rows)
    billable = sum(r.billable_runs for r in rows)
    replayed = sum(r.replayed_runs for r in rows)
    counted = sum(r.billable_runs_counted for r in rows)
    undated = sum(r.runs for r in rows if r.month is None)
    tokens_in = sum(r.prompt_tokens for r in rows)
    tokens_out = sum(r.completion_tokens for r in rows)

    out.append("  " + "-" * (len(head) - 2))
    total_line = (
        f"  {'TOTAL':<9} {'':<22} {runs:>5} {billable:>5} {replayed:>7} "
        f"{tokens_in:>8,} {tokens_out:>8,} "
        f"{sum(r.total_tokens for r in rows):>8,} {sum(r.seconds for r in rows):>8.1f}"
    )
    if price is not None:
        total_line += f" {price.usd(tokens_in, tokens_out):>10.4f}"
    out.append(total_line)
    out.append("")

    # THIS MONTH — the literal question the review asks. Reported over the same
    # denominators as everything else, and reported as "nothing recorded" rather
    # than as 0 tokens when the month is genuinely empty, because those are
    # different answers.
    this_month = date(today.year, today.month, 1)
    current = [r for r in rows if r.month == this_month]
    label = this_month.strftime("%Y-%m")
    if current:
        out.append(
            f"  THIS MONTH ({label}): "
            f"{sum(r.prompt_tokens for r in current):,} in + "
            f"{sum(r.completion_tokens for r in current):,} out = "
            f"{sum(r.total_tokens for r in current):,} tokens over "
            f"{sum(r.billable_runs for r in current)} billable run(s), "
            f"{sum(r.seconds for r in current):.1f}s."
        )
    else:
        out.append(f"  THIS MONTH ({label}): no agent run is dated to this month.")

    # COVERAGE. Every number above is a sum over a population, and this is that
    # population — the house rule gold.verify enforces for business metrics,
    # applied to the metrics about ourselves.
    out.append("")
    out.append("  COVERAGE — read this before quoting a total.")
    out.append(
        f"    {counted} of {billable} billable run(s) recorded both token counts; the sums "
        f"above cover only those."
    )
    if replayed:
        out.append(
            f"    {replayed} run(s) are cassette REPLAYS and are excluded from every sum. "
            f"Their tokens are a"
        )
        out.append(
            "    copy of the call being replayed, not a second expenditure; counting "
            "them bills one call twice."
        )
    if undated:
        out.append(
            f"    {undated} run(s) sit in the (unknown) month bucket: their artefact carries "
            f"no timestamp and"
        )
        out.append(
            "    its bytes differ from HEAD, so not even the git commit date describes them."
        )
    out.append(
        "    Runs whose artefact was never committed do not appear here at all — see the "
        "module docstring."
    )

    out.append("")
    if price is None:
        out.append(
            "  NO CURRENCY FIGURE. No model price is committed in this repository and the "
            "model every"
        )
        out.append(
            "  artefact names is a `:free` tier, so the only defensible dollar figure today "
            "is $0.00 —"
        )
        out.append(
            "  which is indistinguishable from 'we do not know the rate'. Pass --price-in, "
            "--price-out"
        )
        out.append("  and --price-source to render one; tokens are what is stored.")
    else:
        out.append(f"  PRICE APPLIED AT RENDER TIME, not stored: {price.source}")
        out.append(
            f"  ${price.usd_per_mtok_in:g}/Mtok in, ${price.usd_per_mtok_out:g}/Mtok out. "
            f"Restate history by re-running with a different rate."
        )
    out.append("")
    return "\n".join(out)


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #


def main(argv: list[str] | None = None) -> int:  # pragma: no cover - entry point
    from pipeline import db

    parser = argparse.ArgumentParser(
        description="Load agent token/latency artefacts into public.agent_runs and report."
    )
    parser.add_argument("artefacts", nargs="*", type=Path, help="artefacts to load (default: all)")
    parser.add_argument("--report", action="store_true", help="report only, load nothing")
    parser.add_argument("--price-in", type=float, default=None, help="USD per million in-tokens")
    parser.add_argument("--price-out", type=float, default=None, help="USD per million out-tokens")
    parser.add_argument(
        "--price-source",
        default=None,
        help="where the rate came from and when, e.g. 'openrouter.ai/models, read 2026-08-12'",
    )
    args = parser.parse_args(argv)

    supplied = [a is not None for a in (args.price_in, args.price_out, args.price_source)]
    # All three or none. A rate with no stated origin is exactly the fabricated
    # number sql/agent_runs.sql refuses to store, and it would be no better for
    # arriving on the command line.
    if any(supplied) and not all(supplied):
        parser.error("--price-in, --price-out and --price-source must be given together")
    price = (
        Price(args.price_in, args.price_out, args.price_source) if all(supplied) else None
    )

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    conn = db.connect()
    try:
        apply_schema(conn)
        if not args.report:
            try:
                result = load(conn, args.artefacts or None)
            except TelemetryError as exc:
                conn.rollback()
                print(f"\n  REFUSED: {exc}\n")
                return 2
            conn.commit()
            print(
                f"\n  loaded {len(result.artefacts)} artefact(s): {result.records} record(s), "
                f"{result.inserted} new, {result.already_present} already present"
            )
            for note in result.notes:
                print(f"    note: {note}")
        print(render_summary(cost_by_month(conn), today=date.today(), price=price))
    finally:
        conn.close()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
