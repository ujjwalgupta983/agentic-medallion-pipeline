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
from collections import Counter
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


class HeaderDriftError(ValueError):
    """The file's shape changed. Raised before a single data line is read.

    Subclasses ValueError so existing `except ValueError` handling still works,
    but carries the structured diagnosis so a caller — or a future drift monitor —
    can branch on `.drift.kind` rather than parsing a message.
    """

    def __init__(self, filename: str, drift: HeaderDrift) -> None:
        self.drift = drift
        super().__init__(
            f"header drift in {filename} — refusing to load.\n"
            f"  {drift}\n"
            f"  nothing was written; the file is unchanged on disk."
        )


@dataclass(frozen=True)
class BronzeRow:
    """One source line, with its lineage. Values are untouched strings."""

    source_row: int
    values: tuple[str, ...]
    row_hash: str


@dataclass(frozen=True)
class HeaderDrift:
    """A diagnosed difference between the file's header and the contract."""

    kind: str  # duplicate | appended | inserted | removed | reordered | renamed | mixed
    detail: str
    remedy: str

    def __str__(self) -> str:
        return f"{self.kind}: {self.detail}\n  fix: {self.remedy}"


def classify_header_drift(header: tuple[str, ...]) -> HeaderDrift | None:
    """Name what changed about the header, or None if it matches the contract.

    Pure set arithmetic — no I/O, so it is cheap to test against fixtures for
    drift we have never actually received.

    Every outcome except None is fatal. That is deliberate, and the reasoning is
    worth stating because it looks harsh on the benign case:

    The INSERT is positional and every column is TEXT, so a reordered header
    writes `cost` into `sla_hours` for all 10,280 rows and Postgres raises on
    none of them. Refusing the file loses nothing — the CSV is untouched on disk
    and the fix is two lines. Accepting a file we cannot interpret can lose data
    *permanently*: ingest is ON CONFLICT DO NOTHING, so a wrong value written at
    line 4,111 is never corrected by a re-run.

    So the asymmetry is not "stop vs continue", it is "delayed vs immortal".
    """
    expected = SOURCE_COLUMNS

    # Checked FIRST, and the ordering matters. A header carrying the 13 known
    # names plus a second column also called 'cost' has an identical *set*, so
    # every set-based test below would call it "reordered" — naming the wrong
    # drift and prescribing the wrong fix.
    dupes = sorted(n for n, count in Counter(header).items() if count > 1)
    if dupes:
        return HeaderDrift(
            "duplicate",
            f"the header contains {dupes} more than once ({len(header)} fields total)",
            "the source is emitting a repeated column name; a positional load "
            "cannot tell the copies apart — fix it upstream",
        )

    if header == expected:
        return None

    missing = [c for c in expected if c not in header]
    extra = [c for c in header if c not in expected]

    if not missing and not extra:
        return HeaderDrift(
            "reordered",
            f"the same {len(expected)} columns, in a different order\n"
            f"  expected: {list(expected)}\n  found:    {list(header)}",
            "reorder the file back, or change SOURCE_COLUMNS to the new order "
            "(note: that changes every row_hash, so it is a new baseline)",
        )

    if extra and not missing:
        if header[: len(expected)] == expected:
            return HeaderDrift(
                "appended",
                f"{extra} added after the known columns; existing positions unchanged",
                f"add {extra} to SOURCE_COLUMNS, then:\n"
                f"       ALTER TABLE bronze.raw_tickets\n"
                f"         {', '.join(f'ADD COLUMN {c} TEXT' for c in extra)};",
            )
        return HeaderDrift(
            "inserted",
            f"{extra} inserted before the end — every column after the first "
            f"insertion point has shifted position",
            "the shift means positional loading would misfile values; align "
            "SOURCE_COLUMNS to the new order and ALTER the table to match",
        )

    if missing and not extra:
        return HeaderDrift(
            "removed",
            f"{missing} no longer present",
            "remove from SOURCE_COLUMNS and drop the column, or restore it "
            "upstream. It is NOT padded with NULLs: 10,280 rows saying 'not "
            "recorded' when the truth is 'not delivered' would be fabrication",
        )

    if len(missing) == 1 and len(extra) == 1:
        return HeaderDrift(
            "renamed?",
            f"{missing[0]!r} is gone and {extra[0]!r} is new — possibly a rename, "
            f"but a rename is byte-identical to a removal plus an append, so only "
            f"a human knows whether they are the same measure",
            f"if they are the same field, rename {missing[0]} -> {extra[0]} in "
            f"SOURCE_COLUMNS and ALTER TABLE ... RENAME COLUMN. If not, treat as "
            f"a removal plus an append",
        )

    return HeaderDrift(
        "mixed",
        f"missing {missing} and unexpected {extra}",
        "the file shape has changed substantially; reconcile SOURCE_COLUMNS "
        "against the source system before loading",
    )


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

    # utf-8-sig, not utf-8: a BOM would otherwise ride along on the first header
    # name, turning 'ticket_id' into '﻿ticket_id' and reporting a rename
    # that never happened. Costs nothing when there is no BOM.
    with path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.reader(fh)
        header = tuple(h.strip() for h in next(reader))

        drift = classify_header_drift(header)
        if drift is not None:
            raise HeaderDriftError(path.name, drift)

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
