"""Gold — what to do about it.

Deliberately the thinnest module in the pipeline, and the thinness is the design.
Gold is three plain business views over silver plus gold.pipeline_health over the
run log (see sql/gold.sql for why plain and not materialised), so there is no
data to move: applying the DDL *is* the build. What is left for Python is the
part SQL cannot do for itself — verifying that the business views cover the
population they claim to, and writing that fact to the run log.

THE VERIFICATION IS NOT DECORATION. Every gold view buckets silver by keys that
can be NULL — category on 5 rows, created_at on 30, priority on 1,090. A GROUP BY
keeps NULL keys, but one COALESCE removed from the wrong place, one inner join
added later, or one extra predicate in a WHERE clause and rows start vanishing
into a bucket that does not exist. Nothing raises. Row counts in silver stay
correct. Every aggregate downstream is simply wrong by an amount nobody can
recover after the fact.

So `verify` re-derives the coverage denominator from each view and asserts it
equals the non-test silver population, at build time, on every run. It is the
ops_scorecard-shaped restatement of the grain invariant silver enforces across
its own boundary.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from decimal import Decimal

from psycopg2.extensions import connection as Connection

from pipeline.config import ROOT
from pipeline.db import run_stage

log = logging.getLogger(__name__)

# Derived from this file's location the same way SCHEMA_FILE is, so it resolves
# identically regardless of the working directory. Not added to config.py, which
# is owned elsewhere.
GOLD_SCHEMA_FILE = ROOT / "sql" / "gold.sql"

# BUSINESS view name -> the column carrying that view's base denominator.
#
# The names differ on purpose rather than being unified to `ticket_count`: in
# ops_scorecard the count is tickets CREATED in a month, which is a different
# statement from cost_by_building's count of tickets that exist. A shared name
# would imply they are the same measure sliced differently, and at month grain
# they are not.
#
# THIS IS NOT A LIST OF THE VIEWS IN THE GOLD SCHEMA. It is the register of views
# whose population is the non-test silver ticket set, and `verify` below asserts
# exactly that of each entry. sql/gold.sql also defines gold.pipeline_health,
# which is deliberately absent: its population is pipeline RUNS, it never reads
# silver.tickets, and it has no column that could sum to 10,259. Adding it here
# would make `verify` demand a ticket count from a table of run durations, which
# fails on the first build and every build after it. If you are adding a view,
# ask whether every non-test silver row lands in exactly one of its buckets —
# only then does it belong in this dict. tests/test_gold.py pins both halves:
# that pipeline_health exists, and that verify() still passes with it there.
GOLD_VIEWS: dict[str, str] = {
    "ops_scorecard": "tickets_created",
    "sla_performance": "tickets",
    "cost_by_building": "ticket_count",
}

# The population every gold view is built over: silver minus the 21 QA rows.
# Written once here and once in sql/gold.sql, and `verify` is what keeps the two
# statements honest about each other.
_BUSINESS_ROWS = "SELECT count(*) FROM silver.tickets WHERE NOT is_test_row"


@dataclass(frozen=True)
class GoldResult:
    """What the gold build produced, in the terms the run log records."""

    rows_in: int  # non-test silver rows the views read
    view_rows: dict[str, int]  # view name -> rows the view returns
    coverage: dict[str, int]  # view name -> tickets accounted for by that view

    @property
    def rows_out(self) -> int:
        """Aggregate rows published across the three business views.

        pipeline_health is not counted. Its rows are stages, not aggregated
        tickets, and adding them to this number would put a run count into a
        column the run summary prints as the gold stage's output.
        """
        return sum(self.view_rows.values())

    @property
    def detail(self) -> str:
        return " ".join(f"{name}={n}" for name, n in self.view_rows.items())


def apply_schema(conn: Connection) -> None:
    """Apply sql/gold.sql. Idempotent — it drops and recreates every gold view.

    That is the three business views in GOLD_VIEWS plus gold.pipeline_health;
    only the former are verified, for the reason written above GOLD_VIEWS.
    """
    with conn.cursor() as cur:
        cur.execute(GOLD_SCHEMA_FILE.read_text())
    conn.commit()
    log.info("gold schema applied")


def business_row_count(conn: Connection) -> int:
    """Silver rows gold is built over — everything except the test rows."""
    with conn.cursor() as cur:
        cur.execute(_BUSINESS_ROWS)
        return cur.fetchone()[0]


def view_row_count(conn: Connection, view: str) -> int:
    """Rows a gold view returns. `view` comes from GOLD_VIEWS, never a caller."""
    if view not in GOLD_VIEWS:
        raise KeyError(f"unknown gold view {view!r}")
    with conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM gold.{view}")
        return cur.fetchone()[0]


def coverage(conn: Connection, view: str) -> int:
    """Tickets this view accounts for, summed over its own denominator column."""
    column = GOLD_VIEWS[view]
    with conn.cursor() as cur:
        cur.execute(f"SELECT coalesce(sum({column}), 0) FROM gold.{view}")
        return int(cur.fetchone()[0])


def verify(conn: Connection) -> tuple[dict[str, int], dict[str, int]]:
    """Check every BUSINESS view returns rows and accounts for every business ticket.

    Iterates GOLD_VIEWS, not the gold schema. gold.pipeline_health is skipped by
    construction rather than by an exclusion list, which is the point of keeping
    the register separate from the schema — see the note above GOLD_VIEWS.

    Raises AssertionError on either failure. Both are silent in production
    otherwise: an empty view looks like a quiet week, and a view that loses rows
    to a NULL grouping key looks like a smaller business.
    """
    expected = business_row_count(conn)
    view_rows: dict[str, int] = {}
    covered: dict[str, int] = {}

    for view in GOLD_VIEWS:
        rows = view_row_count(conn, view)
        # `expected > 0` matters. An empty view over a NON-empty population is the
        # failure this guard exists for — a lost join, a filter that swallowed
        # everything — and it looks exactly like a quiet week. But an empty view
        # over an EMPTY population is arithmetic: a delivery of only test rows, or a
        # header with no data, legitimately produces nothing to group. Without this
        # clause the pipeline could not process an empty delivery at all; it aborted
        # claiming the views were broken while its own message reported 0 non-test
        # rows, which is the guard contradicting itself in the same sentence.
        if rows == 0 and expected > 0:
            raise AssertionError(
                f"gold.{view} returned 0 rows. A gold view with no rows is not an "
                f"empty business, it is a broken view — silver holds {expected} "
                f"non-test rows."
            )
        accounted = coverage(conn, view)
        if accounted != expected:
            raise AssertionError(
                f"COVERAGE VIOLATION: gold.{view} accounts for {accounted} tickets "
                f"but silver holds {expected} non-test rows. Every business row "
                f"must land in exactly one bucket of every view; a difference means "
                f"a grouping key or a filter is dropping rows silently."
            )
        view_rows[view] = rows
        covered[view] = accounted

    return view_rows, covered


def build(conn: Connection) -> GoldResult:
    """Apply the gold DDL and verify it. Safe to re-run.

    Idempotent by construction and not by effort: the views hold no data, so a
    second run recreates the same definitions over the same silver rows and every
    query returns byte-identical results. The one exception is by design —
    gold.pipeline_health reads the run log, which this very run is appending to,
    so it MOVES between builds. That is the difference between a dashboard and a
    business view, and it is why it is not in GOLD_VIEWS.

    Unlike silver, the schema is applied INSIDE `run_stage` — for gold the DDL is
    the entire build, so a DROP that fails against a dependent view is a failed
    gold stage and belongs in the run log as one.
    """
    with run_stage(conn, "gold") as stats:
        try:
            apply_schema(conn)
            rows_in = business_row_count(conn)
            view_rows, covered = verify(conn)
        except Exception:
            conn.rollback()
            raise

        result = GoldResult(rows_in=rows_in, view_rows=view_rows, coverage=covered)
        stats["rows_in"] = rows_in
        stats["rows_out"] = result.rows_out
        stats["detail"] = result.detail

    log.info(
        "gold: %d views over %d business rows, %d aggregate rows published",
        len(view_rows),
        rows_in,
        result.rows_out,
    )
    return result


# --------------------------------------------------------------------------- #
# The dashboard
# --------------------------------------------------------------------------- #

_HEALTH = """
SELECT stage, last_status, runs_in_window, runs_measured, failures_in_window,
       failure_rate, last_rows_out, rows_out_delta, p50_duration_seconds,
       p90_duration_seconds, reliability
FROM gold.pipeline_health
ORDER BY stage
"""


def _cell(value: Decimal | float | None, places: int = 0, signed: bool = False) -> str:
    """A number for the health table, or '-' when there is nothing to say.

    NULL prints as a gap and never as 0. rows_out_delta is NULL on a stage's
    first run, and a 0 there would read as "the pipeline is stable" rather than
    as "there is nothing to compare against yet" — the same distinction the view
    itself is careful about.
    """
    if value is None:
        return "-"
    number = float(value)  # psycopg2 hands NUMERIC back as Decimal, not float
    return f"{number:+,.{places}f}" if signed else f"{number:,.{places}f}"


def render_health(conn: Connection) -> str:
    """gold.pipeline_health as a fixed-width table, for a terminal.

    The point of the view is that the run log stops being a table somebody might
    query and becomes something they actually read, and a view nobody has a
    command for is still a table somebody might query. Deliberately read-only and
    deliberately not part of `build`: printing the dashboard must never be a
    reason to write a row to the thing it is reporting on.

    Shaped like run.PipelineReport.render for the obvious reason — anyone looking
    at both in one terminal should not have to re-learn where the columns are.
    """
    rule = "=" * 78
    lines = [rule, "  PIPELINE HEALTH — gold.pipeline_health", rule]
    lines.append(
        f"  {'stage':<12}{'last':<9}{'runs':>6}{'fail':>6}{'rate':>8}"
        f"{'rows out':>11}{'delta':>9}{'p50 s':>8}{'p90 s':>8}"
    )
    lines.append("  " + "-" * 76)
    with conn.cursor() as cur:
        cur.execute(_HEALTH)
        rows = cur.fetchall()
    for stage, status, runs, measured, fails, rate, out, delta, p50, p90, why in rows:
        lines.append(
            f"  {stage:<12}{status:<9}{runs:>6}{fails:>6}{_cell(rate, 4):>8}"
            f"{_cell(out):>11}{_cell(delta, signed=True):>9}"
            f"{_cell(p50, 2):>8}{_cell(p90, 2):>8}"
        )
        lines.append(f"      {measured} measured — {why}")
    lines.append("  " + "-" * 76)
    lines.append(rule)
    return "\n".join(lines)


def main() -> None:  # pragma: no cover - entry point
    from pipeline import db

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    conn = db.connect()
    try:
        db.apply_schema(conn)
        result = build(conn)
        print(f"gold: {result.rows_out} aggregate rows over {result.rows_in} business rows")
        for view, rows in result.view_rows.items():
            print(f"  {rows:6d}  gold.{view}  (covers {result.coverage[view]} tickets)")
        print(render_health(conn))
    finally:
        conn.close()


if __name__ == "__main__":  # pragma: no cover
    main()
