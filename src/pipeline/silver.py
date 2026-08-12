"""Silver loader — bronze in, silver.tickets out.

This module is deliberately thin. It reads, it calls `transform`, it writes, and
it checks the row count. Every cleaning decision lives in transform.py, which
has no database at all; keeping the two apart is what lets the rules be tested
in milliseconds without Postgres.

The one thing it does beyond that is remember. `transform` counts every quality
flag on every load; this module persists those counts to
public.pipeline_run_flags and compares them against the previous successful run,
because the failure this pipeline exists to catch — a column quietly getting
emptier — is invisible in the row counts that run_stage already records. See
FLAG_DRIFT_THRESHOLD below for what "moved" means and why it warns rather than
fails.

The load is TRUNCATE + INSERT inside ONE transaction, which is the right shape
for a full-refresh derived table:

  - It is idempotent by construction. Silver is a pure function of bronze, so
    recomputing it from scratch is always correct, and there is no merge logic
    to get subtly wrong.
  - TRUNCATE, not DROP. The table's identity survives, so grants, indexes,
    constraints and anything depending on it stay valid. A DROP/CREATE cycle
    would silently invalidate dependent views.
  - One transaction means readers never see a half-loaded table, and a failure
    leaves the previous good load in place rather than an empty table.

At 10M rows this becomes the wrong shape — the rewrite cost and the long-held
lock stop being free — and it would move to a partitioned load with a partition
swap, or to incremental upserts keyed on (source_file, source_row).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from psycopg2.extensions import connection as Connection
from psycopg2.extras import execute_values

from pipeline import transform as tf
from pipeline.config import ROOT, SOURCE_COLUMNS
from pipeline.db import run_stage

log = logging.getLogger(__name__)

# Not in config.py, which is owned elsewhere; derived the same way SCHEMA_FILE
# is, so it resolves identically regardless of the working directory.
SILVER_SCHEMA_FILE = ROOT / "sql" / "silver.sql"

# Read the VIEW, never the table. bronze.raw_tickets lands rows as two JSONB
# columns keyed by column NAME; bronze.tickets projects the thirteen columns
# silver requires and is the stated contract between the layers. Reading the
# view means a column that drifts away arrives here as SQL NULL — a value this
# transform already handles — instead of a failed load or a KeyError.
_BRONZE_SOURCE = "bronze.tickets"

_BRONZE_SELECT = f"""
SELECT source_file, source_row, {", ".join(SOURCE_COLUMNS)}
FROM {_BRONZE_SOURCE}
ORDER BY source_file, source_row
"""

# run_id is appended HERE rather than added to tf.SILVER_COLUMNS, because the
# transform is a pure function of bronze and knows nothing about runs — giving
# it a column it cannot compute would make it depend on the orchestration it is
# deliberately independent of. Lineage is a property of the write, so it is
# attached at the write.
_INSERT = f"""
INSERT INTO silver.tickets ({", ".join((*tf.SILVER_COLUMNS, "run_id"))})
VALUES %s
"""


# --------------------------------------------------------------------------- #
# Quality-flag telemetry and the drift alarm
# --------------------------------------------------------------------------- #

# THE ALERTING BOUNDARY. A flag whose share of the load moves by more than this,
# relative to the previous successful run, produces a warning.
#
# WHY A SHARE AND NOT A RAW COUNT. The counts are what gets persisted — they are
# the durable fact — but the comparison is between rates, because bronze is
# append-only across files (its natural key is (source_file, source_row) for
# exactly that reason). The day a second file lands, every flag count rises with
# the row count, and an alarm on counts would fire eleven times to tell you that
# more data arrived. The rate is the quantity the alarm is actually about: "a
# column quietly getting emptier" is a change in the share of rows that fail to
# parse, whether or not the file grew.
#
# WHY 0.20, AND WHAT IT IS ABSORBING. Not measurement noise — there is none.
# Silver is a full refresh of a deterministic transform, so two consecutive runs
# over the same source produce byte-identical counts. Measured on this repo:
#
#     uv run python -m pipeline.run && uv run python -m pipeline.run
#     SELECT count(*) FILTER (WHERE a.rows_flagged <> b.rows_flagged) AS differing,
#            count(*)                                                 AS compared
#       FROM public.pipeline_run_flags a
#       JOIN public.pipeline_run_flags b USING (flag)
#      WHERE a.run_id = (SELECT min(run_id) FROM public.pipeline_run_flags)
#        AND b.run_id = (SELECT max(run_id) FROM public.pipeline_run_flags);
#     -- differing = 0, compared = 11
#
# The run-over-run noise floor is exactly zero, so this threshold is not a
# tolerance for jitter; it is a statement about how much the INPUT is allowed to
# change before somebody should look.
#
# The compromise it makes, stated with the numbers that force it. Measured on
# the current file (`SELECT flag, rows_flagged FROM public.pipeline_run_flags`),
# the eleven flags span 5 rows (category_unmapped) to 4,136 (sla_invalid). At
# 20%, sla_invalid needs 827 rows to move before it warns — far outside anything
# a similar file would produce by chance, and safely inside "something changed".
# category_unmapped needs 2. That end is deliberately trigger-happy and it is the
# right side to err on for that flag specifically: category_unmapped is the one
# that says the classification agent's map has stopped covering a value, and two
# newly-uncovered values is precisely the event worth a line in the run log.
#
# Rejected, with what would flip each:
#
#   * A per-flag threshold table. Right in principle, indefensible today —
#     eleven numbers fitted to no history are eleven guesses wearing more
#     precision than one. Flip: once ~30 runs exist to fit them to.
#   * An absolute floor ("ignore moves under N rows") to quiet the small flags.
#     On this vocabulary that would silence exactly the flags whose small counts
#     make them informative. Flip: the first time a small flag warns twice and
#     nobody acts on it.
#   * A proper test — Poisson or chi-square per flag — instead of a flat
#     percentage. That is the correct answer and it needs a variance estimated
#     from history. Flip: same ~30 runs.
#
# IT WARNS. IT DOES NOT FAIL. The grain gate is the thing that fails the build,
# and it fails on a fact with no legitimate reading: bronze and silver disagreeing
# on how many rows exist is always a bug. Flag drift is evidence, not a verdict —
# a 25% move in cost_invalid looks identical whether the source changed its
# sentinel, the business changed, or the transform regressed, and this alarm
# cannot tell them apart. The costs are wildly asymmetric: a false failure blocks
# the only writer silver has, so gold serves yesterday's numbers because a
# legitimately noisier file arrived, while a false warning costs one line in the
# log and one in pipeline_runs.detail, where it stays queryable forever. The
# model for promoting a specific case to fail-hard already exists —
# transform.MIN_CREATED_AT_PARSED is a single flag whose collapse can only mean a
# parser broke, and it raises. A generic alarm warns; a specific invariant fails.
FLAG_DRIFT_THRESHOLD = 0.20


@dataclass(frozen=True)
class FlagSnapshot:
    """One run's quality-flag counts, with the population they were counted over."""

    run_id: int
    rows_total: int
    counts: dict[str, int]


@dataclass(frozen=True)
class FlagDrift:
    """One flag whose share of the load moved past FLAG_DRIFT_THRESHOLD.

    `previous` / `current` are None when that run did not record the flag at all,
    which — because every load writes the WHOLE vocabulary including its zeros —
    can only mean transform.FLAG_VOCABULARY changed between the two runs. `move`
    is None when the previous share was exactly zero and there is nothing to
    divide by.
    """

    flag: str
    previous: int | None
    current: int | None
    previous_rate: float | None
    current_rate: float | None
    move: float | None

    @property
    def summary(self) -> str:
        """The compact form, for pipeline_runs.detail. One clause per flag."""
        if self.previous is None:
            return f"{self.flag}=NEW({self.current})"
        if self.current is None:
            return f"{self.flag}=RETIRED(was {self.previous})"
        if self.move is None:
            return f"{self.flag}=0->{self.current}"
        return f"{self.flag}={self.move:+.0%}"

    def __str__(self) -> str:
        """The long form, for the log, where there is room to say what happened."""
        if self.previous is None:
            return (
                f"{self.flag}: NEW — the previous run recorded no such flag, so the "
                f"vocabulary grew rather than the data moving; {self.current} rows "
                f"({_share(self.current_rate)}) carry it now"
            )
        if self.current is None:
            return (
                f"{self.flag}: RETIRED — this run recorded no such flag, so a rule was "
                f"removed; the previous run had {self.previous} rows "
                f"({_share(self.previous_rate)})"
            )
        if self.move is None:
            return (
                f"{self.flag}: {self.previous} -> {self.current} rows, up from exactly "
                f"zero — a rule that had never fired now fires on "
                f"{_share(self.current_rate)} of the load"
            )
        return (
            f"{self.flag}: {self.previous} -> {self.current} rows, "
            f"{_share(self.previous_rate)} -> {_share(self.current_rate)} of the load, "
            f"{self.move:+.1%} relative (threshold +/-{FLAG_DRIFT_THRESHOLD:.0%})"
        )


def _share(rate: float | None) -> str:
    return "n/a" if rate is None else f"{rate:.2%}"


def _rate(rows_flagged: int | None, rows_total: int) -> float | None:
    """Share of a load carrying one flag, or None when there is no share.

    None rather than 0.0 for an empty load: 0/0 is "we cannot say", and a 0.0
    would compare as a real observation, making an empty load indistinguishable
    from a load in which nothing was flagged.
    """
    if rows_flagged is None or rows_total == 0:
        return None
    return rows_flagged / rows_total


def detect_flag_drift(previous: FlagSnapshot | None, current: FlagSnapshot) -> list[FlagDrift]:
    """Flags whose share of the load moved past the threshold. Pure — no database.

    THE FIRST RUN MUST NOT WARN, and that is the first line of this function.
    There is nothing to compare against, so the honest output is silence. The
    alternative — warning on every flag because none of them has a predecessor —
    would fire on every fresh database, every CI job against an empty Postgres
    and every developer's first `make run`, which is how an alarm teaches the
    people who see it to stop reading alarms. An alarm that fires when nothing is
    wrong is worse than no alarm, because it destroys the value of the ones that
    matter.
    """
    if previous is None:
        return []

    # DIVIDE-BY-ZERO, GUARD 1 OF 2: an empty load has no shares at all. Nothing
    # here can say anything useful about a run that wrote no rows, and the thing
    # that actually moved — rows_out going to zero — is already screaming from
    # pipeline_runs and from the grain gate. Silence beats eleven undefined
    # ratios rendered as 0%.
    if previous.rows_total == 0 or current.rows_total == 0:
        return []

    drift: list[FlagDrift] = []
    for flag in sorted(set(previous.counts) | set(current.counts)):
        was = previous.counts.get(flag)
        now = current.counts.get(flag)
        was_rate = _rate(was, previous.rows_total)
        now_rate = _rate(now, current.rows_total)

        # A flag one side does not carry at all. Because every load writes the
        # whole vocabulary including zeros, this is unambiguous: the vocabulary
        # changed, i.e. somebody shipped or deleted a rule. It WARNS — a code
        # change is exactly when a flag is most likely to have moved something,
        # so going quiet on that run would blind the alarm on its best day — but
        # the message says "new rule" rather than "the data changed", which a
        # bare move-from-zero could not distinguish.
        if was_rate is None or now_rate is None:
            drift.append(FlagDrift(flag, was, now, was_rate, now_rate, None))
            continue

        # DIVIDE-BY-ZERO, GUARD 2 OF 2: the flag existed and never fired.
        # A move from zero is an infinite relative move, so there is no ratio to
        # compare against the threshold — it warns unconditionally, which is the
        # honest reading: a rule that has never fired and now fires is the most
        # interesting thing this alarm can see. The mirror case (a rate falling
        # TO zero) needs no special handling: it is a move of -100%, which clears
        # any threshold below 1.0 on its own.
        if was_rate == 0.0:
            if now_rate == 0.0:
                continue
            drift.append(FlagDrift(flag, was, now, was_rate, now_rate, None))
            continue

        move = (now_rate - was_rate) / was_rate
        if abs(move) > FLAG_DRIFT_THRESHOLD:
            drift.append(FlagDrift(flag, was, now, was_rate, now_rate, move))

    return drift


def drift_detail(previous_run_id: int | None, drift: list[FlagDrift]) -> str:
    """The one-line verdict recorded in pipeline_runs.detail.

    "no predecessor" and "nothing moved" are rendered differently on purpose: a
    run log that says nothing in both cases cannot tell "the alarm looked and was
    satisfied" from "the alarm has never run", and only one of those is a reason
    to trust the silence.
    """
    if previous_run_id is None:
        return "drift=n/a (no earlier successful run recorded flag counts)"
    if not drift:
        return f"drift=none vs run {previous_run_id}"
    return f"DRIFT={len(drift)} vs run {previous_run_id}: " + ", ".join(d.summary for d in drift)


@dataclass
class LoadResult:
    rows_in: int
    rows_out: int
    flag_counts: dict[str, int]
    flagged_rows: int
    run_id: int | None = None
    previous_run_id: int | None = None
    flag_drift: list[FlagDrift] = field(default_factory=list)

    @property
    def clean_rows(self) -> int:
        return self.rows_out - self.flagged_rows

    @property
    def drift_verdict(self) -> str:
        """The same one-liner that went into pipeline_runs.detail."""
        return drift_detail(self.previous_run_id, self.flag_drift)


def apply_schema(conn: Connection) -> None:
    """Apply sql/silver.sql. Idempotent — every statement is IF NOT EXISTS."""
    with conn.cursor() as cur:
        cur.execute(SILVER_SCHEMA_FILE.read_text())
    conn.commit()
    log.info("silver schema applied")


def read_bronze(conn: Connection):
    """Pull bronze into a DataFrame of strings.

    Imported lazily so `transform` stays importable — and testable — in an
    environment with no psycopg2 driver configured.
    """
    import pandas as pd

    with conn.cursor() as cur:
        cur.execute(_BRONZE_SELECT)
        rows = cur.fetchall()

    frame = pd.DataFrame(rows, columns=list(tf.bronze_frame_columns()))

    # NULL and '' are NOT the same thing and are not collapsed here. Through the
    # bronze view an empty cell reads back as '' and an ABSENT column reads back
    # as SQL NULL — i.e. "the source stopped sending this field". No column is
    # ever absent in this file, so nothing is exercised today, but filling NULLs
    # with '' would erase exactly the signal that tells you a column vanished.
    # Every parser in transform.py accepts None, so the distinction survives.
    return frame.astype(object).where(pd.notna(frame), None)


def _to_sql_value(value):
    """Turn pandas' missing-value markers into a real SQL NULL.

    This is not defensive tidying, it is a correctness fix. psycopg2 adapts a
    float NaN to the literal `NaN`, and Postgres NUMERIC *accepts* NaN — worse,
    NaN sorts above every number, so `CHECK (cost_usd >= 0)` passes it. Left
    alone, every missing cost would land in the table as NaN, satisfy the
    constraint, and poison every AVG() downstream. NaT would fail more loudly
    but just as wrongly.
    """
    import pandas as pd

    if value is None:
        return None
    # `pd.isna` returns an array for list-likes; every value here is a scalar,
    # but guard anyway so a future column type cannot turn this into a crash.
    try:
        missing = bool(pd.isna(value))
    except (TypeError, ValueError):  # pragma: no cover - non-scalar
        return value
    return None if missing else value


def _records(frame, run_id: int | None) -> list[tuple]:
    """Frame -> list of tuples in SILVER_COLUMNS order, NULLs properly NULL.

    run_id rides along on the end, matching _INSERT's column list.
    """
    return [
        (*(_to_sql_value(row[col]) for col in tf.SILVER_COLUMNS), run_id)
        for row in frame.to_dict("records")
    ]


def count(conn: Connection) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM silver.tickets")
        return cur.fetchone()[0]


def bronze_count(conn: Connection) -> int:
    """Counted through the same view the transform reads, on purpose.

    Counting the underlying table instead would compare silver against a
    different population than the one it was built from, which is precisely the
    kind of mismatch this check exists to catch.
    """
    with conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {_BRONZE_SOURCE}")
        return cur.fetchone()[0]


_FLAG_INSERT = """
INSERT INTO public.pipeline_run_flags (run_id, flag, rows_flagged, rows_total)
VALUES %s
"""

# The predecessor: the most recent EARLIER successful run of this stage that
# actually recorded flag counts.
#
# The EXISTS clause is not belt and braces, it is a migration guard with teeth.
# Every silver run that succeeded before this table shipped is status='ok' and
# has no flag rows; picking one as the predecessor would produce an empty
# previous snapshot, and every one of the eleven flags would then report as NEW
# on the first run after the upgrade — an eleven-line alarm caused entirely by
# the alarm being installed. Skipping runs with no counts makes the first real
# comparison happen on the second run after the upgrade, silently and correctly.
#
# `run_id < %s` rather than `status <> 'running'` to exclude the caller's own
# run: run_stage does not mark a row 'ok' until the stage ends, so the current
# run is 'running' here and would be excluded either way — but only by accident
# of ordering, and a filter that depends on when it happens to be called is a
# filter that breaks the day somebody moves the call.
#
# ONE statement, not "find the run" followed by "read its counts". Under READ
# COMMITTED each statement takes its own snapshot, so the two-query version could
# in principle resolve a run and then find no rows for it — and the resulting
# IndexError would roll back a perfectly good load. Resolving the run in a
# subquery makes the empty result the ONLY way to say "no predecessor", which is
# the answer the caller already has to handle.
_PREVIOUS_FLAGS = """
SELECT f.run_id, f.flag, f.rows_flagged, f.rows_total
FROM public.pipeline_run_flags f
WHERE f.run_id = (
    SELECT max(r.run_id)
    FROM public.pipeline_runs r
    WHERE r.stage = %s
      AND r.status = 'ok'
      AND r.run_id < %s
      AND EXISTS (SELECT 1 FROM public.pipeline_run_flags p WHERE p.run_id = r.run_id)
)
"""


def write_flag_counts(conn: Connection, snapshot: FlagSnapshot) -> None:
    """Persist one run's flag counts. Does NOT commit — the caller owns the txn.

    No ON CONFLICT clause, deliberately. A run_id is minted fresh by run_stage on
    every load, so a conflict on (run_id, flag) is not a re-run to absorb, it is
    two writers claiming the same run — which should raise here rather than
    quietly overwrite telemetry with a second opinion.
    """
    rows = [
        (snapshot.run_id, flag, rows_flagged, snapshot.rows_total)
        for flag, rows_flagged in sorted(snapshot.counts.items())
    ]
    if not rows:  # pragma: no cover - FLAG_VOCABULARY is never empty
        return
    with conn.cursor() as cur:
        execute_values(cur, _FLAG_INSERT, rows)


def previous_flag_snapshot(
    conn: Connection, stage: str, before_run_id: int
) -> FlagSnapshot | None:
    """The counts the drift alarm compares against, or None if there is no such run."""
    with conn.cursor() as cur:
        cur.execute(_PREVIOUS_FLAGS, (stage, before_run_id))
        rows = cur.fetchall()

    if not rows:
        return None

    # rows_total is repeated on every row of the run, so any of them will do; they
    # are written from one value in one statement and the primary key makes a
    # second writer for the same run impossible.
    return FlagSnapshot(
        run_id=int(rows[0][0]),
        rows_total=int(rows[0][3]),
        counts={flag: int(rows_flagged) for _, flag, rows_flagged, _ in rows},
    )


def recorded_flag_counts(conn: Connection, run_id: int) -> dict[str, int]:
    """One run's persisted flag counts, keyed by flag. Read path for tests and psql."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT flag, rows_flagged FROM public.pipeline_run_flags WHERE run_id = %s",
            (run_id,),
        )
        return {flag: int(n) for flag, n in cur.fetchall()}


def load(conn: Connection, batch_size: int = 2_000) -> LoadResult:
    """Rebuild silver.tickets from bronze. Safe to re-run."""
    apply_schema(conn)

    with run_stage(conn, "silver") as stats:
        # run_stage's failure handler commits (to record the failure), so any
        # exception escaping this block would commit a half-written table with
        # it. Roll back here, before it propagates, so the failure path can
        # only ever persist the pipeline_runs row.
        try:
            frame = read_bronze(conn)
            result = tf.transform(frame)

            with conn.cursor() as cur:
                # TRUNCATE and INSERT in the same transaction: readers see the
                # old table until commit, and never an empty one.
                cur.execute("TRUNCATE silver.tickets")
                execute_values(
                    cur,
                    _INSERT,
                    _records(result.frame, stats["run_id"]),
                    page_size=batch_size,
                )

            # THE HIGHEST-VALUE CHECK IN THE BUILD, and it runs before commit.
            # A join fan-out or a dropped row changes no test's expectations and
            # raises nothing — it just makes every downstream aggregate wrong by
            # an amount nobody can compute after the fact. Comparing the two
            # counts inside the transaction turns that into a rollback.
            bronze_rows = bronze_count(conn)
            silver_rows = count(conn)
            if silver_rows != bronze_rows:
                raise AssertionError(
                    f"GRAIN VIOLATION: bronze has {bronze_rows} rows, silver has "
                    f"{silver_rows}. Silver is one row per bronze row by definition; "
                    f"a difference means the transform dropped or duplicated rows."
                )

            # The flag telemetry rides INSIDE the load's transaction, both the
            # read and the write. Three things follow, all of them wanted:
            # counts that describe rows which were rolled back never exist, so a
            # failed load cannot become somebody's baseline; the comparison sees
            # exactly the committed history, because the predecessor's rows were
            # committed by an earlier transaction; and a bug in the alarm itself
            # rolls the load back through the `except` below rather than half
            # committing. Doing it after the commit would have inverted that last
            # one into the shape db.run_stage warns about — data on disk, run
            # marked failed.
            current = FlagSnapshot(int(stats["run_id"]), silver_rows, result.flag_counts)
            previous = previous_flag_snapshot(conn, "silver", current.run_id)
            drift = detect_flag_drift(previous, current)
            write_flag_counts(conn, current)

            conn.commit()
        except Exception:
            conn.rollback()
            raise

        flagged = int((result.frame["quality_flags"] != "").sum())
        stats["rows_in"] = result.rows_in
        stats["rows_out"] = silver_rows
        # The verdict goes in `detail` and not only in the log, because the log
        # is a stream somebody has to have been watching and pipeline_runs is a
        # table anyone can query next Tuesday. gold.pipeline_health surfaces it
        # as last_detail.
        stats["detail"] = (
            f"{result.detail} | {drift_detail(previous.run_id if previous else None, drift)}"
        )

    log.info(
        "silver: %d rows, %d carry quality flags, %d clean",
        silver_rows,
        flagged,
        silver_rows - flagged,
    )
    for moved in drift:
        log.warning("FLAG DRIFT — %s", moved)

    return LoadResult(
        rows_in=result.rows_in,
        rows_out=silver_rows,
        flag_counts=result.flag_counts,
        flagged_rows=flagged,
        run_id=stats["run_id"],
        previous_run_id=previous.run_id if previous else None,
        flag_drift=drift,
    )


def main() -> None:  # pragma: no cover - entry point
    from pipeline import db

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    conn = db.connect()
    try:
        db.apply_schema(conn)
        result = load(conn)
        print(f"silver.tickets: {result.rows_out} rows ({result.flagged_rows} flagged)")
        for flag, n in sorted(result.flag_counts.items(), key=lambda kv: -kv[1]):
            if n:
                print(f"  {n:6d}  {flag}")
        print(f"  {result.drift_verdict}")
        for moved in result.flag_drift:
            print(f"  !! {moved}")
    finally:
        conn.close()


if __name__ == "__main__":  # pragma: no cover
    main()
