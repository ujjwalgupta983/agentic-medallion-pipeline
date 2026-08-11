"""Bronze — what arrived.

Every row lands as two JSONB documents, following the landing shape the Snowflake
Kafka connector uses:

    record_metadata   where this row came from — file, line, load time, hashes,
                      the ORDERED header, and any drift observed
    record_content    the row itself, column name -> raw string

The layer's only job is fidelity, and three choices carry that:

1. **Keyed by name, not position.** A source that reorders its header cannot
   corrupt anything here, because nothing is written positionally. That makes
   the failure *unrepresentable* rather than *guarded against* — a property that
   can't be violated beats one that's checked. It also makes a new column a
   non-event: a new key, no DDL, no migration, no failed load.

2. **The stdlib `csv` reader, not `pandas.read_csv`.** pandas coerces before you
   can look at the value: `sla_hours` becomes float64 (999 -> 999.0) and '',
   'N/A' and 'NULL' collapse into one indistinguishable NaN. Those are three
   separate cleaning policies downstream. `csv` has no dtype inference to
   disable, and therefore no flag anyone can forget to pass.

3. **Values stay strings inside the JSON.** jsonb returns SQL NULL only for an
   *absent* key, so '' reads back as '' and stays distinct from a missing column.

Bronze never refuses a file. Drift is recorded, not fatal — the rows land, and
anything that depends on a column being present fails downstream where it can be
diagnosed, rather than at the door where refusing would lose the whole delivery.
Re-running inserts nothing, because the primary key is the natural key.
"""

from __future__ import annotations

import csv
import hashlib
import json
import logging
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from psycopg2.extensions import connection as Connection
from psycopg2.extras import Json, execute_values

from pipeline.config import DATA_FILE, SOURCE_COLUMNS
from pipeline.db import run_stage

log = logging.getLogger(__name__)

# Separator for the row hash. \x1f (ASCII unit separator) cannot appear in this
# CSV's values, so joining on it can't manufacture a collision between two
# different rows whose values happen to concatenate to the same string.
_HASH_SEP = "\x1f"


# --------------------------------------------------------------------------- #
# Header drift
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class HeaderDrift:
    """A diagnosed difference between the file's header and the known columns."""

    kind: str  # duplicate | appended | inserted | removed | reordered | renamed | mixed
    detail: str
    severity: str  # "info" — harmless here | "warn" — silver will see NULLs

    def __str__(self) -> str:
        return f"{self.kind} ({self.severity}): {self.detail}"


def classify_header_drift(header: tuple[str, ...]) -> HeaderDrift | None:
    """Name what changed about the header, or None if it matches the known set.

    Pure set arithmetic, no I/O — cheap to test against fixtures for drift we
    have never actually received, which is the only way to test it with exactly
    one delivery.

    NOTE THE SEVERITIES. Because rows are keyed by name, *reordering is now
    harmless* — it is `info`, not an error. That is the whole point of the
    design: the drift class that would silently corrupt a positional load is a
    non-event here. Only a column going MISSING is a warning, because silver's
    projection will start returning NULLs for it.
    """
    expected = SOURCE_COLUMNS

    # Checked first, and the ordering is load-bearing. A header carrying the 13
    # known names plus a second column also called 'cost' has an identical column
    # SET, so every set-based test below would call it "reordered" — naming the
    # wrong drift entirely. Verified by running it before writing this guard.
    dupes = sorted(n for n, c in Counter(header).items() if c > 1)
    if dupes:
        return HeaderDrift(
            "duplicate",
            f"{dupes} appears more than once in the header. jsonb keeps only the "
            f"last value for a repeated key, so the earlier copies are suffixed "
            f"(cost, cost__2, ...) rather than silently dropped",
            "warn",
        )

    if header == expected:
        return None

    missing = [c for c in expected if c not in header]
    extra = [c for c in header if c not in expected]

    if not missing and not extra:
        return HeaderDrift(
            "reordered",
            "the same columns in a different order — harmless, because rows are "
            "keyed by name rather than by position",
            "info",
        )
    if extra and not missing:
        where = "appended" if header[: len(expected)] == expected else "inserted"
        return HeaderDrift(
            where,
            f"new columns {extra} — stored in record_content, no migration needed",
            "info",
        )
    if missing and not extra:
        return HeaderDrift(
            "removed",
            f"{missing} no longer present — bronze.tickets will return NULL for "
            f"them. NOT padded with a default: 10,280 rows saying 'not recorded' "
            f"when the truth is 'not delivered' would be fabrication",
            "warn",
        )
    if len(missing) == 1 and len(extra) == 1:
        return HeaderDrift(
            "renamed?",
            f"{missing[0]!r} gone, {extra[0]!r} new — possibly a rename, but a "
            f"rename is byte-identical to a removal plus an append, so only a "
            f"human knows whether they are the same measure. Both are stored",
            "warn",
        )
    return HeaderDrift("mixed", f"missing {missing}, unexpected {extra}", "warn")


def dedupe_column_names(header: tuple[str, ...]) -> tuple[str, ...]:
    """Suffix repeated header names so no value is lost to jsonb's last-key-wins.

    ('cost', 'note', 'cost') -> ('cost', 'note', 'cost__2')

    Without this, a duplicated column silently destroys the earlier value — real
    data loss in the one layer whose entire promise is losing nothing. The
    original ordered header is kept verbatim in record_metadata.columns, so the
    duplication stays visible rather than being papered over by the rename.
    """
    seen: Counter[str] = Counter()
    out: list[str] = []
    for name in header:
        seen[name] += 1
        out.append(name if seen[name] == 1 else f"{name}__{seen[name]}")
    return tuple(out)


# --------------------------------------------------------------------------- #
# Reading
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class BronzeRow:
    """One source line: its content keyed by column name, plus its lineage."""

    source_row: int
    content: dict[str, str]
    row_hash: str  # over the KNOWN columns only — comparable across deliveries
    content_hash: str  # over everything that arrived — exact
    malformed: bool = False
    # Populated ONLY for malformed lines. A row whose field count doesn't match
    # the header can't be keyed by name, but its values must not be thrown away:
    # discarding them would mean the no-data-loss layer loses data on exactly the
    # rows most likely to matter. Kept as a positional list, which is all the
    # structure a malformed line actually has.
    raw_fields: tuple[str, ...] = ()


@dataclass
class IngestResult:
    rows_read: int
    rows_inserted: int
    rows_skipped: int  # already present — the idempotency path
    malformed: int  # field count != header count; expected 0, measured not assumed
    distinct_hashes: int
    drift: HeaderDrift | None = None
    columns_seen: tuple[str, ...] = field(default_factory=tuple)

    @property
    def duplicate_rows(self) -> int:
        """Byte-identical rows in the source file.

        Expected to be 0 here. The brief asks for a row hash "for dedup
        tracking"; reporting that zero honestly is the point, rather than
        letting a reader assume the hash caught something.
        """
        return self.rows_read - self.malformed - self.distinct_hashes


def compute_row_hash(content: dict[str, str]) -> str:
    """sha256 over the KNOWN columns only, in contract order.

    Deliberately scoped to SOURCE_COLUMNS rather than to whatever arrived, so
    hashes stay comparable across deliveries of different widths. If it covered
    every key, the first file with a new column would report *every existing row
    as changed* — destroying content-drift detection at exactly the moment it is
    needed. A missing column contributes an empty string.

    `content_hash` (below) covers everything, for when exactness matters.
    """
    vals = [content.get(c, "") for c in SOURCE_COLUMNS]
    return hashlib.sha256(_HASH_SEP.join(vals).encode("utf-8")).hexdigest()


def compute_content_hash(content: dict[str, str]) -> str:
    """sha256 over every key that arrived, sorted for determinism."""
    payload = _HASH_SEP.join(f"{k}={content[k]}" for k in sorted(content))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def read_rows(path: Path | None = None) -> Iterator[BronzeRow]:
    """Stream the CSV, yielding one BronzeRow per data line.

    Pure: no database, no global state. That is what makes the fidelity
    guarantees testable without standing up Postgres.

    A line whose field count doesn't match the header is flagged `malformed` and
    carries no content — a truncated row must not become a row of NULLs that
    looks like real data.
    """
    path = path or DATA_FILE

    # utf-8-sig, not utf-8: a BOM would otherwise ride along on the first header
    # name, turning 'ticket_id' into '﻿ticket_id' and looking like a rename
    # that never happened. Costs nothing when there is no BOM.
    with path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.reader(fh)
        header = tuple(h.strip() for h in next(reader))
        keys = dedupe_column_names(header)

        for line_no, raw in enumerate(reader, start=1):
            if len(raw) != len(keys):
                log.warning(
                    "line %d: expected %d fields, found %d — kept verbatim as malformed",
                    line_no,
                    len(keys),
                    len(raw),
                )
                # Content stays empty — the line can't be keyed by name — but the
                # values are preserved positionally so nothing is lost.
                yield BronzeRow(
                    line_no, {}, "", "", malformed=True, raw_fields=tuple(raw)
                )
                continue
            content = dict(zip(keys, raw))
            yield BronzeRow(
                line_no,
                content,
                compute_row_hash(content),
                compute_content_hash(content),
            )


def read_header(path: Path | None = None) -> tuple[str, ...]:
    """The file's header, stripped. Separate so drift can be checked cheaply."""
    path = path or DATA_FILE
    with path.open(newline="", encoding="utf-8-sig") as fh:
        return tuple(h.strip() for h in next(csv.reader(fh)))


# --------------------------------------------------------------------------- #
# Loading
# --------------------------------------------------------------------------- #

_INSERT = """
INSERT INTO bronze.raw_tickets (record_metadata, record_content)
VALUES %s
ON CONFLICT (source_file, source_row) DO NOTHING
"""


def ingest(conn: Connection, path: Path | None = None, batch_size: int = 2_000) -> IngestResult:
    """Load the CSV into bronze.raw_tickets. Safe to re-run.

    `ON CONFLICT DO NOTHING` on the natural key is what makes a second run a
    no-op: rows are read again but nothing is written, so the table never needs
    truncating and stays genuinely append-only.

    Drift is recorded, never fatal. Refusing a file would lose the whole
    delivery to protect against a corruption this design has already made
    impossible.
    """
    path = path or DATA_FILE
    source_file = path.name
    ingested_at = datetime.now(timezone.utc).isoformat()

    header = read_header(path)
    drift = classify_header_drift(header)
    if drift is not None:
        log.warning("header drift in %s — %s", source_file, drift)

    with run_stage(conn, "bronze") as stats:
        rows_read = malformed = inserted = 0
        hashes: set[str] = set()
        batch: list[tuple] = []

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
            meta: dict[str, object] = {
                "source_file": source_file,
                "source_row": row.source_row,
                "ingested_at": ingested_at,
                "row_hash": row.row_hash,
                "content_hash": row.content_hash,
            }
            # The header is a property of the FILE, not of the row. Writing it on
            # every row cost 1.8 MB to record one distinct value 10,280 times —
            # more than record_content itself. Record the DEVIATION instead: the
            # contract lives in version-controlled code, so what's worth storing
            # is where a delivery departed from it.
            if drift is not None:
                meta["drift"] = {"kind": drift.kind, "severity": drift.severity}
                meta["columns"] = list(header)  # ordered, duplicates preserved
            if row.malformed:
                malformed += 1
                meta["malformed"] = True
                meta["raw_fields"] = list(row.raw_fields)
                meta["field_count"] = len(row.raw_fields)
            else:
                hashes.add(row.row_hash)

            batch.append((Json(meta), Json(row.content)))
            if len(batch) >= batch_size:
                inserted += flush()

        inserted += flush()
        conn.commit()

        result = IngestResult(
            rows_read=rows_read,
            rows_inserted=inserted,
            rows_skipped=rows_read - inserted,
            malformed=malformed,
            distinct_hashes=len(hashes),
            drift=drift,
            columns_seen=header,
        )
        stats["rows_in"] = rows_read
        stats["rows_out"] = inserted
        stats["detail"] = (
            f"skipped={result.rows_skipped} malformed={malformed} "
            f"duplicate_rows={result.duplicate_rows}"
            + (f" drift={drift.kind}/{drift.severity}" if drift else "")
        )

    return result


def count(conn: Connection) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM bronze.raw_tickets")
        return cur.fetchone()[0]
