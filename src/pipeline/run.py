"""The entrypoint: `python -m pipeline.run` — bronze -> silver -> gold.

    make run                                            the pipeline
    uv run python -m pipeline.run --stage silver        one stage on its own
    uv run python -m pipeline.run --stage column_tags  the opt-in stage (make tags)

`run_pipeline` below is the pipeline. It is meant to be read top to bottom in one
screen, and every line in it is either a stage or a gate. Anything that needed
more explanation than a sentence lives in the module it belongs to.

column_tags is a stage but NOT a default one, and the reason is a measurement.
It describes what arrived — one tag per column per delivery, inferred from value
shapes with no model and no network — and it costs 0.47s of what would otherwise
be a 1.4s run, roughly a quarter of the pipeline. Nothing downstream reads the
tags: no query in src/, sql/ or analysis/ touches bronze.column_tags. Paying a
quarter of every load for data with no consumer is the definition of speculative,
so it runs on request (`make tags`, or --stage column_tags) and its place between
landing and silver is preserved for the day something consumes it. Flip
condition: the first reader. Then it goes back into DEFAULT_STAGES and the cost
buys something.

NO NETWORK. NO API KEY. NOT EVER.
This module imports pipeline.bronze, pipeline.column_tags, pipeline.silver and
pipeline.gold, and nothing else from the package — in particular it never imports
pipeline.agents. The classification agent is a separate program (`make agents`)
whose output is a committed CSV, seeds/category_map.csv, which the silver
transform reads off disk like any other seed. That separation is the reason this
pipeline runs on a laptop with no credentials, in CI, and on a plane. An LLM call
inside the nightly load would make every run non-deterministic, un-replayable and
rate-limitable, and would make an outage at a vendor an outage in the warehouse.
tests/test_run.py asserts the import graph, because a docstring is not a
constraint.

THE HARD GATE
Between silver and gold sits one check: bronze row count == silver row count.
Silver is one row per bronze row by definition, so any difference means the
transform dropped or duplicated rows — the single failure mode that raises
nothing, changes no test's expectations, and makes every downstream aggregate
wrong by an amount nobody can reconstruct afterwards. When it trips, gold is NOT
rebuilt and the process exits non-zero.

Not rebuilding gold is the whole point, and on this design it costs nothing:
silver's load is one transaction that rolls back on failure, so the previous good
silver is still there, and gold's plain views keep returning the previous good
answer. Stale-but-correct beats fresh-but-wrong, and here stale is not even a
compromise — it is the last state that was true.
"""

from __future__ import annotations

import argparse
import logging
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field

from psycopg2.extensions import connection as Connection

from pipeline import bronze, column_tags, db, gold, silver

log = logging.getLogger("pipeline.run")

# Every stage that can be asked for, in the order they must run and print.
STAGES: tuple[str, ...] = ("bronze", "column_tags", "silver", "gold")

# What `make run` runs. column_tags is absent deliberately — see the module
# docstring. Keeping it in STAGES means `--stage column_tags` still works and the
# summary table still knows where it belongs.
DEFAULT_STAGES: tuple[str, ...] = ("bronze", "silver", "gold")


class GrainViolation(RuntimeError):
    """bronze and silver disagree on how many rows exist."""


# --------------------------------------------------------------------------- #
# Reporting
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class StageReport:
    """One stage's outcome, in the three numbers the brief asks each stage for."""

    name: str
    status: str  # ok | failed | skipped
    rows_in: int | None
    rows_out: int | None
    seconds: float
    detail: str = ""


@dataclass
class PipelineReport:
    requested: tuple[str, ...]
    stages: list[StageReport] = field(default_factory=list)
    gate: str = ""
    error: BaseException | None = None

    @property
    def ok(self) -> bool:
        return self.error is None

    def add(self, stage: StageReport) -> None:
        self.stages.append(stage)

    def finish(self, error: BaseException | None = None) -> PipelineReport:
        """Close the report out, marking anything that never ran as skipped."""
        self.error = error
        ran = {s.name for s in self.stages}
        for name in self.requested:
            if name not in ran:
                self.add(StageReport(name, "skipped", None, None, 0.0, "not reached"))
        return self

    def render(self) -> str:
        """The summary table. Printed to stdout, so it survives log redirection."""
        rule = "=" * 78
        lines = [rule, "  PIPELINE SUMMARY", rule]
        # 13, not 8: 'column_tags' is 11 characters and a name that overflows its
        # column pushes every number on that row out of alignment with the header.
        lines.append(f"  {'stage':<13}{'status':<10}{'rows in':>10}{'rows out':>11}{'seconds':>9}")
        lines.append("  " + "-" * 76)
        for s in sorted(self.stages, key=lambda s: STAGES.index(s.name)):
            lines.append(
                f"  {s.name:<13}{s.status:<10}"
                f"{_n(s.rows_in):>10}{_n(s.rows_out):>11}{s.seconds:>9.2f}"
            )
            if s.detail:
                lines.append(f"      {s.detail}")
        lines.append("  " + "-" * 76)
        if self.gate:
            lines.append(f"  grain gate: {self.gate}")
        lines.append(f"  total:      {sum(s.seconds for s in self.stages):.2f}s")
        if self.error is not None:
            lines.append(f"  FAILED:     {type(self.error).__name__}: {self.error}")
        lines.append(rule)
        return "\n".join(lines)


def _n(value: int | None) -> str:
    return "-" if value is None else f"{value:,}"


# --------------------------------------------------------------------------- #
# Stages — each returns (rows_in, rows_out, detail)
# --------------------------------------------------------------------------- #


def _bronze(conn: Connection) -> tuple[int, int, str]:
    """Ingest the CSV. Re-running inserts nothing: the natural key conflicts."""
    result = bronze.ingest(conn)
    # content_changed is printed even when it is 0, like malformed: on the run
    # that matters it is the only number on this line that moved, and a counter
    # that appears only when it fires is a counter nobody knows to look for.
    return (
        result.rows_read,
        result.rows_inserted,
        f"inserted={result.rows_inserted} already_present={result.rows_skipped} "
        f"malformed={result.malformed} content_changed={result.content_changed} "
        f"table_total={bronze.count(conn)}",
    )


def _column_tags(conn: Connection) -> tuple[int, int, str]:
    """Describe what landed. Re-running rewrites only the tags that changed."""
    result = column_tags.tag(conn)
    return result.rows_scanned, result.rows_out, result.detail


def _silver(conn: Connection) -> tuple[int, int, str]:
    """Rebuild silver from bronze. TRUNCATE + INSERT in one transaction."""
    result = silver.load(conn)
    # The drift verdict rides on the summary line, not only in the log. It is the
    # one number here that describes a CHANGE rather than a state, so it is the
    # one a reader of a single run has no other way to see — and the log is a
    # stream somebody has to have been watching.
    return (
        result.rows_in,
        result.rows_out,
        f"flagged={result.flagged_rows} clean={result.clean_rows} {result.drift_verdict}",
    )


def _gold(conn: Connection) -> tuple[int, int, str]:
    """Apply the four view definitions and verify the three business ones cover.

    Four views, three denominators: `gold.pipeline_health` reads
    `public.pipeline_runs` rather than the tickets, so it has no coverage against
    the silver population and is deliberately absent from `gold.GOLD_VIEWS`.
    """
    result = gold.build(conn)
    return result.rows_in, result.rows_out, result.detail


def check_grain(conn: Connection) -> str:
    """THE HARD GATE. Returns a one-line verdict, or raises GrainViolation.

    Deliberately duplicated with the identical check inside `silver.load`. That
    one runs pre-commit and rolls the load back; this one is the orchestrator
    satisfying itself, independently, that what is on disk right now is sound
    before it lets gold read it. They can be reached separately — `--stage gold`
    against a database somebody hand-edited runs this and not the other — and a
    gate that only fires on the happy path is not a gate.
    """
    bronze_rows = silver.bronze_count(conn)
    silver_rows = silver.count(conn)
    if bronze_rows != silver_rows:
        raise GrainViolation(
            f"bronze has {bronze_rows:,} rows, silver has {silver_rows:,}. Silver is "
            f"one row per bronze row by definition, so the transform dropped or "
            f"duplicated rows. GOLD WAS NOT REBUILT — it still reflects the last "
            f"silver load that was known good."
        )
    return f"bronze {bronze_rows:,} == silver {silver_rows:,}  OK"


# --------------------------------------------------------------------------- #
# The pipeline
# --------------------------------------------------------------------------- #


def run_pipeline(conn: Connection, stages: Sequence[str] = DEFAULT_STAGES) -> PipelineReport:
    """bronze -> silver -> gold. This IS the pipeline; read it as one."""
    wanted = tuple(s for s in STAGES if s in set(stages))
    report = PipelineReport(requested=wanted)

    db.apply_schema(conn)
    try:
        if "bronze" in wanted:
            _timed(report, "bronze", _bronze, conn)

        if "column_tags" in wanted:
            _timed(report, "column_tags", _column_tags, conn)

        if "silver" in wanted:
            _timed(report, "silver", _silver, conn)

        # The gate guards the boundary, so it runs whenever either side of that
        # boundary is in play — after a silver load, and before gold reads it.
        if {"silver", "gold"} & set(wanted):
            report.gate = check_grain(conn)

        if "gold" in wanted:
            _timed(report, "gold", _gold, conn)

    except Exception as exc:
        log.error("pipeline FAILED: %s", exc)
        return report.finish(exc)

    return report.finish()


def _timed(
    report: PipelineReport,
    name: str,
    fn: Callable[[Connection], tuple[int, int, str]],
    conn: Connection,
) -> None:
    """Run one stage, timing it and recording it whether it succeeds or not."""
    log.info("stage %s: starting", name)
    start = time.perf_counter()
    try:
        rows_in, rows_out, detail = fn(conn)
    except Exception as exc:
        elapsed = time.perf_counter() - start
        report.add(
            StageReport(name, "failed", None, None, elapsed, f"{type(exc).__name__}: {exc}")
        )
        raise
    elapsed = time.perf_counter() - start
    log.info(
        "stage %s: ok — %s rows in, %s rows out, %.2fs", name, rows_in, rows_out, elapsed
    )
    report.add(StageReport(name, "ok", rows_in, rows_out, elapsed, detail))


# --------------------------------------------------------------------------- #
# Entry point
# --------------------------------------------------------------------------- #


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m pipeline.run",
        description="Run the medallion pipeline: bronze -> silver -> gold.",
    )
    parser.add_argument(
        "--stage",
        choices=STAGES,
        help="run exactly one stage instead of the whole pipeline",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
    )
    return parser.parse_args(list(argv) if argv is not None else None)


def main(argv: Iterable[str] | None = None) -> int:
    """Exit 0 on success, 1 on any failure. Never raises past this frame."""
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(levelname)-7s %(name)s: %(message)s",
    )

    stages = (args.stage,) if args.stage else DEFAULT_STAGES
    conn = db.connect()
    try:
        report = run_pipeline(conn, stages)
    finally:
        conn.close()

    print(report.render())
    return 0 if report.ok else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
