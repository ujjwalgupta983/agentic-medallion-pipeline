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

A redelivery that CHANGED a line is not overwritten either, but it is not
ignored: the incoming row hash is compared against the stored one and every
differing line number is counted, named in a warning and reported on the stage.
A source that changed its mind about a row is news, and news that only a human
can act on — bronze holds what arrived, so publishing the correction means
loading it as a new source_file version, which is a decision, not a default.
"""

from __future__ import annotations

import csv
import hashlib
import logging
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from psycopg2.extensions import connection as Connection
from psycopg2.extensions import cursor as Cursor
from psycopg2.extras import Json, execute_values

from pipeline.config import DATA_FILE, SOURCE_COLUMNS
from pipeline.db import run_stage

log = logging.getLogger(__name__)

# Separator for the row hash. \x1f (ASCII unit separator) cannot appear in this
# CSV's values, so joining on it can't manufacture a collision between two
# different rows whose values happen to concatenate to the same string.
_HASH_SEP = "\x1f"

# How many changed line numbers to name. A redelivery of a regenerated export
# can differ on every row, and 10,280 integers in one log line is not a message,
# it is a denial of service on the reader. The count is always exact.
_CHANGED_LOG_CAP = 20

# csv.field_size_limit defaults to 131,072 characters — a Python default nobody
# here chose. One oversized field raises `_csv.Error: field larger than field
# limit` from inside the reader and aborts the WHOLE delivery, taking every good
# row with it. The longest field in the real file is 107 characters, so the default
# is nowhere near binding today; "nowhere near binding today" is how a limit
# becomes an outage the first time somebody pastes a stack trace into a ticket.
#
# 1 MB is chosen rather than inherited: four orders of magnitude of headroom over
# the real data, and still bounded, because a flush holds page_size rows in memory
# at once and an unbounded field would let one row set that budget. Above the cap
# the load still fails — it just fails naming the cap instead of a magic number.
MAX_FIELD_CHARS = 1_000_000
csv.field_size_limit(MAX_FIELD_CHARS)


class EmptyDelivery(RuntimeError):
    """The file has no header line, so there is nothing to key rows by."""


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
    # Rows that arrived with DIFFERENT content at a line number already loaded —
    # a corrected redelivery. A subset of rows_skipped: nothing was written for
    # them, which is the point. The count is exact; changed_rows is the first
    # _CHANGED_LOG_CAP line numbers, enough to go and look at the file.
    content_changed: int = 0
    changed_rows: tuple[int, ...] = field(default_factory=tuple)
    run_id: int | None = None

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
        header = read_header(path)
        keys = dedupe_column_names(header)
        next(reader)  # the header line, already parsed above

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
    """The file's header, stripped. Separate so drift can be checked cheaply.

    A file with no header at all is an EmptyDelivery rather than a bare
    `StopIteration`. `next()` on an exhausted reader raises with no message, so
    the pipeline summary printed `FAILED: StopIteration:` and named neither the
    file nor the reason — the one failure mode this module is written to avoid.
    An empty file is also the likeliest accident in this whole path: a truncated
    download, an unmounted volume, a `head -0` in a script.
    """
    path = path or DATA_FILE
    with path.open(newline="", encoding="utf-8-sig") as fh:
        row = next(csv.reader(fh), None)
    if row is None:
        raise EmptyDelivery(
            f"{path} has no header line — the file is empty. Nothing was loaded. "
            f"An empty delivery is not the same as a delivery of zero rows: a file "
            f"with a header and no data lands cleanly as 0 rows."
        )
    return tuple(h.strip() for h in row)


# --------------------------------------------------------------------------- #
# Loading
# --------------------------------------------------------------------------- #

_INSERT = """
INSERT INTO bronze.raw_tickets (record_metadata, record_content)
VALUES %s
ON CONFLICT (source_file, source_row) DO NOTHING
"""
_INSERT_TEMPLATE = "(%(meta)s, %(content)s)"

# The consumer of row_hash, and the reason it is computed on all 10,280 rows.
# A file redelivered with a CORRECTED value at the same line number conflicts on
# the natural key and is dropped by DO NOTHING above. Bronze must not overwrite
# it — the layer holds what arrived — but dropping it in silence is the one way
# this pipeline can lose a fact, so the conflict is read and reported instead.
#
# A READ, deliberately, rather than the `DO UPDATE SET record_metadata =
# raw_tickets.record_metadata WHERE hash IS DISTINCT FROM excluded.hash
# RETURNING` that would produce the same count in one statement:
#
#   1. DO UPDATE writes. A no-op SET still takes a row lock and still writes a
#      new heap tuple, so the append-only table would be physically rewritten by
#      the very event it is only supposed to observe — and the rewrite happens on
#      exactly the rows somebody is about to investigate.
#   2. Its RETURNING mixes inserted rows with conflicting ones, and rowcount
#      becomes inserted + changed. The insert count — the number the idempotency
#      claim rests on — would then need the `xmax <> 0` idiom to recover.
#
# Compared on row_hash, not content_hash: row_hash covers the 13 contract
# columns only, so a delivery that merely gained a column does not report every
# existing row as corrected.
#
# Measured cost of adding it, on the steady-state re-ingest where every row
# conflicts: median 0.47s -> 0.58s over 7 paired runs of 10,280 rows, six
# PK-indexed probes of 2,000 rows each. 0.1s to stop losing corrections.
_CHANGED_PROBE = """
SELECT incoming.source_row
FROM (VALUES %s) AS incoming (source_file, source_row, row_hash)
JOIN bronze.raw_tickets t
  ON t.source_file = incoming.source_file::text
 AND t.source_row  = incoming.source_row::int
WHERE t.record_metadata ->> 'row_hash' IS DISTINCT FROM incoming.row_hash::text
ORDER BY incoming.source_row
"""
_PROBE_TEMPLATE = "(%(source_file)s, %(source_row)s, %(row_hash)s)"


def _insert_batch(cur: Cursor, batch: list[dict[str, object]], page_size: int) -> int:
    """Insert one batch and return how many rows were actually written.

    The count is `cur.rowcount`, and `cur.rowcount` is the batch's insert count
    only while the batch travels as ONE page. `execute_values` sends a separate
    statement per page and leaves the cursor holding the last of them — psycopg2's
    own docstring warns that afterwards "the cursor.rowcount property will not
    contain a total result". Measured through this exact INSERT: 5 rows at
    `page_size=2` land 5 and report 1.

    That was a comment until now, and a comment only warns whoever reads it. It is
    a check because of what the number feeds: `rows_skipped` is `rows_read -
    inserted`, so an undercount never surfaces as an error — it surfaces as a run
    that looks pleasantly like a no-op, on the very count the idempotency claim
    rests on. `>=` and not `==`, because a page larger than the batch is still one
    statement: the invariant is "one page", not "equal numbers".

    The alternative the review offered was `RETURNING 1` with `fetch=True`, and it
    is genuinely available here. P1 rejected RETURNING in the `DO UPDATE` form,
    whose result set mixes inserted rows with conflicting ones — measured on a
    3-row redelivery carrying 1 new row and 1 correction, `DO UPDATE ... RETURNING`
    hands back 2 rows where `DO NOTHING ... RETURNING` hands back 1, the one
    actually written. That objection does not transfer. Nor does cost: 7 paired
    runs of the full 10,280-row load median 0.289s with RETURNING against 0.319s
    with rowcount, so RETURNING is if anything the faster of the two and the
    throughput argument decides nothing.

    What decides it is where the guarantee would live. Under RETURNING the insert
    count rests on psycopg2 concatenating `result.extend(cur.fetchall())` across
    pages (`extras.py:1290-1301` in 2.9.12) — behaviour its docstring implies but
    never states, and a release that stopped doing so would make the count wrong
    in exactly the silent way being fixed here, with nothing left to catch it. The
    invariant rests instead on a condition this file states, enforces and tests,
    and holding it costs nothing. Flip the decision the day a batch genuinely
    cannot travel as one statement — one page of 2,000 rows is already 1.2 MB of
    SQL, measured at 1,281,417 bytes through this template — because at that point
    paging stops being a tuning choice and `rowcount` stops being usable at all.

    `agents/telemetry.py` reaches for RETURNING against this same hazard and says
    so at its own INSERT, which is not a contradiction: it passes
    `page_size=len(values)` too, so it holds this invariant as well and merely
    declines to depend on it. That is the better trade for tens of telemetry rows
    whose returned ids cost nothing. Here the number being produced is the
    pipeline's row accounting — `rows_out` on the stage row, `rows_skipped`, the
    bronze side of the grain gate — and for that one the preference is the count
    Postgres reports for the statement itself, with the condition that makes it
    the batch's count enforced here rather than inherited from a client library.
    """
    if page_size < len(batch):
        raise AssertionError(
            f"page_size={page_size} would split this batch of {len(batch)} rows "
            f"across several INSERTs, and cur.rowcount reports only the last of "
            f"them: rows_inserted would be a fraction of the rows actually written, "
            f"and rows_skipped (rows_read - inserted) would invent the difference "
            f"as rows that were already present — a wrong count that reads as a "
            f"quiet re-run. Keep page_size >= the batch, or move the insert to "
            f"'RETURNING 1' with fetch=True, which counts correctly at any page "
            f"size (see _insert_batch's docstring for why it is not the default)."
        )
    execute_values(cur, _INSERT, batch, template=_INSERT_TEMPLATE, page_size=page_size)
    return cur.rowcount


def _record(
    row: BronzeRow,
    *,
    source_file: str,
    ingested_at: str,
    run_id: int | None,
    drift: HeaderDrift | None,
    header: tuple[str, ...],
) -> dict[str, object]:
    """One row as the INSERT sees it: natural key, hash, and both JSONB payloads."""
    meta: dict[str, object] = {
        "source_file": source_file,
        "source_row": row.source_row,
        "ingested_at": ingested_at,
        # The run that LANDED this row. Never rewritten, because a re-run's
        # ON CONFLICT DO NOTHING leaves the metadata alone — so it keeps naming
        # the run that actually wrote the row rather than the most recent one to
        # have read the file.
        "run_id": run_id,
        "row_hash": row.row_hash,
        "content_hash": row.content_hash,
    }
    # The header is a property of the FILE, not of the row. Writing it on every
    # row cost 1.8 MB to record one distinct value 10,280 times — more than
    # record_content itself. Record the DEVIATION instead: the contract lives in
    # version-controlled code, so what is worth storing is where a delivery
    # departed from it.
    if drift is not None:
        meta["drift"] = {"kind": drift.kind, "severity": drift.severity}
        meta["columns"] = list(header)  # ordered, duplicates preserved
    if row.malformed:
        meta["malformed"] = True
        meta["raw_fields"] = list(row.raw_fields)
        meta["field_count"] = len(row.raw_fields)
    return {
        "source_file": source_file,
        "source_row": row.source_row,
        "row_hash": row.row_hash,
        "meta": Json(meta),
        "content": Json(row.content),
    }


def _warn_content_changed(source_file: str, changed: list[int], named: list[int]) -> None:
    """Name the lines whose content moved under an existing key, capped."""
    log.warning(
        "%s: %d row(s) arrived with DIFFERENT content at a line number already "
        "loaded. NOTHING WAS OVERWRITTEN — bronze holds what arrived first. "
        "source_row %s%s. If the correction should be published, load it as a new "
        "source_file version",
        source_file,
        len(changed),
        named,
        f" (+{len(changed) - len(named)} more)" if len(changed) > len(named) else "",
    )


def ingest(conn: Connection, path: Path | None = None, batch_size: int = 2_000) -> IngestResult:
    """Load the CSV into bronze.raw_tickets. Safe to re-run.

    `ON CONFLICT DO NOTHING` on the natural key is what makes a second run a
    no-op: rows are read again but nothing is written, so the table never needs
    truncating and stays genuinely append-only. A conflicting row whose CONTENT
    differs from the stored one is still not written — but it is counted, named
    in a warning and reported on the result, because "the source changed its mind
    about N rows" is the one thing a silent no-op must not hide.

    Drift is recorded, never fatal. Refusing a file would lose the whole
    delivery to protect against a corruption this design has already made
    impossible.
    """
    path = path or DATA_FILE
    source_file = path.name
    ingested_at = datetime.now(UTC).isoformat()

    header = read_header(path)
    drift = classify_header_drift(header)
    if drift is not None:
        log.warning("header drift in %s — %s", source_file, drift)

    with run_stage(conn, "bronze") as stats:
        rows_read = malformed = inserted = 0
        hashes: set[str] = set()
        changed: list[int] = []
        batch: list[dict[str, object]] = []

        def flush() -> tuple[int, list[int]]:
            """Probe for content drift, then insert. Returns (inserted, changed)."""
            if not batch:
                return 0, []
            with conn.cursor() as cur:
                # Probed BEFORE the insert, so the comparison is against what the
                # table already held. After it, every row just inserted would join
                # to itself and compare equal — 10,280 pointless lookups on a
                # first load, and a subtler thing to reason about for no gain.
                #
                # This one's page_size is a throughput knob and nothing more: with
                # fetch=True, execute_values concatenates the pages, so a smaller
                # page changes how many statements are sent, not what comes back.
                # The insert below does not have that property. Two calls, the same
                # argument, one of them load-bearing — exactly the shape that
                # invites someone to tune both, which is why the insert now refuses
                # a page it cannot count rather than quietly undercounting it.
                drifted = execute_values(
                    cur,
                    _CHANGED_PROBE,
                    batch,
                    template=_PROBE_TEMPLATE,
                    page_size=len(batch),
                    fetch=True,
                )
                n = _insert_batch(cur, batch, page_size=len(batch))
            batch.clear()
            return n, [r[0] for r in drifted]

        for row in read_rows(path):
            rows_read += 1
            if row.malformed:
                malformed += 1
            else:
                hashes.add(row.row_hash)

            batch.append(
                _record(
                    row,
                    source_file=source_file,
                    ingested_at=ingested_at,
                    run_id=stats["run_id"],
                    drift=drift,
                    header=header,
                )
            )
            if len(batch) >= batch_size:
                n, drifted = flush()
                inserted += n
                changed.extend(drifted)

        n, drifted = flush()
        inserted += n
        changed.extend(drifted)
        conn.commit()

        named = changed[:_CHANGED_LOG_CAP]
        if changed:
            _warn_content_changed(source_file, changed, named)

        result = IngestResult(
            rows_read=rows_read,
            rows_inserted=inserted,
            rows_skipped=rows_read - inserted,
            malformed=malformed,
            distinct_hashes=len(hashes),
            drift=drift,
            columns_seen=header,
            content_changed=len(changed),
            changed_rows=tuple(named),
            run_id=stats["run_id"],
        )
        stats["rows_in"] = rows_read
        stats["rows_out"] = inserted
        stats["detail"] = (
            f"skipped={result.rows_skipped} malformed={malformed} "
            f"duplicate_rows={result.duplicate_rows} "
            f"content_changed={result.content_changed}"
            + (f" drift={drift.kind}/{drift.severity}" if drift else "")
        )

    return result


def count(conn: Connection) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM bronze.raw_tickets")
        return cur.fetchone()[0]
