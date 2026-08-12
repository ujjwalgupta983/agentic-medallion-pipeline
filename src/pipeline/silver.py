"""Silver loader — bronze in, silver.tickets out.

This module is deliberately thin. It reads, it calls `transform`, it writes, and
it checks the row count. Every cleaning decision lives in transform.py, which
has no database at all; keeping the two apart is what lets the rules be tested
in milliseconds without Postgres.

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
from dataclasses import dataclass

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


@dataclass
class LoadResult:
    rows_in: int
    rows_out: int
    flag_counts: dict[str, int]
    flagged_rows: int
    run_id: int | None = None

    @property
    def clean_rows(self) -> int:
        return self.rows_out - self.flagged_rows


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

            conn.commit()
        except Exception:
            conn.rollback()
            raise

        flagged = int((result.frame["quality_flags"] != "").sum())
        stats["rows_in"] = result.rows_in
        stats["rows_out"] = silver_rows
        stats["detail"] = result.detail

    log.info(
        "silver: %d rows, %d carry quality flags, %d clean",
        silver_rows,
        flagged,
        silver_rows - flagged,
    )
    return LoadResult(
        rows_in=result.rows_in,
        rows_out=silver_rows,
        flag_counts=result.flag_counts,
        flagged_rows=flagged,
        run_id=stats["run_id"],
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
    finally:
        conn.close()


if __name__ == "__main__":  # pragma: no cover
    main()
