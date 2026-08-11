"""Bronze — what arrived.

The whole job of this layer is fidelity. It reads the CSV, stamps four lineage
columns, and stores every value as the exact string that was in the file.

Two implementation choices carry that guarantee, and both are tested:

1. The stdlib `csv` reader, not `pandas.read_csv`. pandas coerces before you can
   look at the value: `sla_hours` becomes float64 (so 999 becomes 999.0), and
   '', 'N/A' and 'NULL' collapse into one indistinguishable NaN. Those three are
   separate cleaning policies downstream. `csv` cannot coerce — there is no
   dtype inference to disable and therefore no flag anyone can forget to pass.

2. Every column is TEXT in the schema, so nothing is cast on the way in either.

Bronze is append-only. Re-running inserts nothing rather than duplicating,
because the primary key is the natural key (source_file, source_row).
"""

from __future__ import annotations

import csv
import hashlib
import logging
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from psycopg2.extensions import connection as Connection
from psycopg2.extras import execute_values

from pipeline.config import DATA_FILE, SOURCE_COLUMNS
from pipeline.db import run_stage

log = logging.getLogger(__name__)

# Separator for the row hash. \x1f (ASCII unit separator) cannot appear in this
# CSV's values, so joining on it can't manufacture a collision between two
# different rows whose values happen to concatenate to the same string.
_HASH_SEP = "\x1f"


@dataclass(frozen=True)
class BronzeRow:
    """One source line, with its lineage. Values are untouched strings."""

    source_row: int
    values: tuple[str, ...]
    row_hash: str


@dataclass
class IngestResult:
    rows_read: int
    rows_inserted: int
    rows_skipped: int  # already present — the idempotency path
    malformed: int  # wrong field count; expected 0, measured not assumed
    distinct_hashes: int

    @property
    def duplicate_rows(self) -> int:
        """Byte-identical rows in the source file.

        Expected to be 0 on this dataset. The brief asks for a row hash for
        dedup tracking; reporting the zero honestly is the point, rather than
        letting a reader assume it caught something.
        """
        return self.rows_read - self.malformed - self.distinct_hashes


def compute_row_hash(values: tuple[str, ...] | list[str]) -> str:
    """sha256 over the raw values, in SOURCE_COLUMNS order.

    Order is load-bearing — reordering the columns changes every hash.
    """
    return hashlib.sha256(_HASH_SEP.join(values).encode("utf-8")).hexdigest()


def read_rows(path: Path | None = None) -> Iterator[BronzeRow]:
    """Stream the CSV, yielding one BronzeRow per data line.

    Pure: no database, no global state. That is what makes the fidelity
    guarantees above testable without standing up Postgres.

    Lines whose field count doesn't match the header are skipped and logged
    rather than silently padded — a truncated row must not become a row of
    NULLs that looks like real data.
    """
    path = path or DATA_FILE
    n_cols = len(SOURCE_COLUMNS)

    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        if tuple(h.strip() for h in header) != SOURCE_COLUMNS:
            raise ValueError(
                f"unexpected header in {path.name}\n"
                f"  expected: {SOURCE_COLUMNS}\n"
                f"  found:    {tuple(header)}"
            )

        for line_no, raw in enumerate(reader, start=1):
            if len(raw) != n_cols:
                log.warning(
                    "line %d: expected %d fields, found %d — skipped",
                    line_no,
                    n_cols,
                    len(raw),
                )
                yield BronzeRow(source_row=line_no, values=(), row_hash="")
                continue
            values = tuple(raw)
            yield BronzeRow(line_no, values, compute_row_hash(values))


_INSERT = f"""
INSERT INTO bronze.raw_tickets
    (source_file, source_row, row_hash, {", ".join(SOURCE_COLUMNS)})
VALUES %s
ON CONFLICT (source_file, source_row) DO NOTHING
"""


def ingest(conn: Connection, path: Path | None = None, batch_size: int = 2_000) -> IngestResult:
    """Load the CSV into bronze.raw_tickets. Safe to re-run.

    `ON CONFLICT DO NOTHING` on the natural key is what makes a second run a
    no-op: the rows are read again but nothing is written, so the table never
    needs truncating and stays genuinely append-only.
    """
    path = path or DATA_FILE
    source_file = path.name

    with run_stage(conn, "bronze") as stats:
        rows_read = malformed = 0
        hashes: set[str] = set()
        batch: list[tuple] = []
        inserted = 0

        def flush() -> int:
            if not batch:
                return 0
            with conn.cursor() as cur:
                execute_values(cur, _INSERT, batch, page_size=len(batch))
                n = cur.rowcount
            batch.clear()
            return n

        for row in read_rows(path):
            rows_read += 1
            if not row.values:
                malformed += 1
                continue
            hashes.add(row.row_hash)
            batch.append((source_file, row.source_row, row.row_hash, *row.values))
            if len(batch) >= batch_size:
                inserted += flush()

        inserted += flush()
        conn.commit()

        result = IngestResult(
            rows_read=rows_read,
            rows_inserted=inserted,
            rows_skipped=rows_read - malformed - inserted,
            malformed=malformed,
            distinct_hashes=len(hashes),
        )
        stats["rows_in"] = rows_read
        stats["rows_out"] = inserted
        stats["detail"] = (
            f"skipped={result.rows_skipped} malformed={malformed} "
            f"duplicate_rows={result.duplicate_rows}"
        )

    return result


def count(conn: Connection) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM bronze.raw_tickets")
        return cur.fetchone()[0]
