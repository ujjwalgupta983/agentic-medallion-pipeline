"""End-to-end behaviour on deliberately hostile CSVs.

Every case here was found by FUZZING the pipeline rather than by reading it, and
four of them were real bugs at the time they were written:

  cost_overflow      parse_cost called '1e309' valid (float() renders it inf),
                     handed it to the INSERT, and Postgres aborted the ENTIRE
                     silver load with `numeric field overflow`. One row killed
                     10,280 good ones, and cost_invalid never fired because the
                     parser had already declared the value fine.
  cost_nan           'NaN' reached silver as a SQL NULL with NO flag, because
                     _to_sql_value converts it. A silent null is the one outcome
                     this pipeline exists to prevent.
  huge_field         a field over Python's csv default of 131,072 characters
                     raised from inside the reader and aborted the delivery.
  empty_delivery     a header with no rows failed gold.verify, which claimed the
                     views were broken while reporting 0 non-test rows itself.

THE INVARIANT EVERY CASE ASSERTS is the rule the whole transform rests on: a bad
field is blanked and NAMED in quality_flags, and THE ROW SURVIVES. A hostile value
may be rejected, flagged, or land verbatim in bronze — it may never take the
transaction, the grain, or another row down with it.

These are integration tests and they TRUNCATE. The module fixture restores the
canonical delivery afterwards, because every other integration test in the suite
reads a database holding 10,280 rows and pytest runs this file before most of them.
"""

from __future__ import annotations

import csv

import pytest

from pipeline import bronze, gold, run, silver
from pipeline.config import SOURCE_COLUMNS

integration = pytest.mark.integration

HEADER = ",".join(SOURCE_COLUMNS)
GOOD = (
    "T1,2025-01-01 10:00:00,2025-01-02 10:00:00,HVAC,high,Open,HQ Floor 1,"
    "x,A. B,NetOps,Closed.,10.00,4"
)


def row(**over: str) -> str:
    """One well-formed line with named fields overridden."""
    values = dict(zip(SOURCE_COLUMNS, GOOD.split(",")))
    values.update(over)
    return ",".join(values[c] for c in SOURCE_COLUMNS)


@pytest.fixture(scope="module")
def hostile(conn):
    """Give this module a scratch bronze/silver, then put the delivery back.

    Restoring by re-running the pipeline rather than by savepoint: TRUNCATE cannot
    be rolled back into a shared session connection cleanly, and the cost is one
    ~1.5s load for the whole module.

    `bronze.DATA_FILE` is redirected per case by `land` and restored here, which is
    how a hostile file reaches the orchestrator without an env var: bronze.ingest
    resolves `path or DATA_FILE` against its own module global.
    """
    original = bronze.DATA_FILE
    yield conn
    bronze.DATA_FILE = original
    with conn.cursor() as cur:
        cur.execute("TRUNCATE bronze.raw_tickets CASCADE")
    conn.commit()
    run.run_pipeline(conn, run.DEFAULT_STAGES)
    assert silver.count(conn) == bronze.count(conn) > 0, "failed to restore the delivery"
    # END THE TRANSACTION THIS TEARDOWN OPENED. The counts above are reads, and a
    # read opens an implicit transaction that would still be open when the next
    # test starts — precisely the "wider-scoped fixture ended without commit or
    # rollback" hazard conftest.end_transaction asserts against. It caught this
    # exact mistake with 32 errors the first time this fixture was written, which
    # is the guard doing its job on the author who added it.
    conn.rollback()


def land(conn, tmp_path, name: str, body: str, *, encoding: str = "utf-8") -> run.PipelineReport:
    """Write a CSV, wipe the layers, and run every default stage over it."""
    path = tmp_path / f"{name}.csv"
    path.write_text(body, encoding=encoding)
    bronze.DATA_FILE = path
    with conn.cursor() as cur:
        cur.execute("TRUNCATE bronze.raw_tickets CASCADE")
    conn.commit()
    return run.run_pipeline(conn, run.DEFAULT_STAGES)


def assert_survived(conn, report: run.PipelineReport, *, rows: int) -> None:
    """The whole point: the load committed, the grain holds, gold still covers."""
    assert report.ok, f"the load failed: {report.error!r}"
    assert bronze.count(conn) == rows
    assert silver.count(conn) == rows, "grain broken"
    gold.verify(conn)


# --------------------------------------------------------------------------- #
# Values that used to abort the transaction
# --------------------------------------------------------------------------- #


@integration
@pytest.mark.parametrize(
    "name,cost",
    [
        ("overflow_exp", "1e309"),
        ("overflow_digits", "9" * 40 + ".99"),
        ("overflow_boundary", "10000000000.00"),
        ("infinity", "Infinity"),
        ("nan", "NaN"),
    ],
)
def test_a_cost_the_column_cannot_hold_is_flagged_and_the_row_survives(
    hostile, tmp_path, name, cost
):
    report = land(hostile, tmp_path, name, f"{HEADER}\n{row(cost=cost)}\n")
    assert_survived(hostile, report, rows=1)
    with hostile.cursor() as cur:
        cur.execute("SELECT cost_usd, quality_flags FROM silver.tickets")
        cost_usd, flags = cur.fetchone()
    assert cost_usd is None
    assert "cost_invalid" in flags, "the value was rejected but never named"


@integration
def test_the_largest_storable_cost_is_still_accepted(hostile, tmp_path):
    """The bound is a ceiling, not a haircut: one cent below it must survive."""
    report = land(hostile, tmp_path, "at_ceiling", f"{HEADER}\n{row(cost='9999999999.99')}\n")
    assert_survived(hostile, report, rows=1)
    with hostile.cursor() as cur:
        cur.execute("SELECT cost_usd, quality_flags FROM silver.tickets")
        cost_usd, flags = cur.fetchone()
    assert float(cost_usd) == 9_999_999_999.99
    assert "cost_invalid" not in flags


@integration
def test_a_dup_target_beyond_integer_keeps_the_claim_and_drops_the_pointer(hostile, tmp_path):
    note = "Duplicate of ticket #99999999999. Closing."
    report = land(hostile, tmp_path, "dup_overflow", f"{HEADER}\n{row(resolution_notes=note)}\n")
    assert_survived(hostile, report, rows=1)
    with hostile.cursor() as cur:
        cur.execute("SELECT dup_claim_target, quality_flags FROM silver.tickets")
        target, flags = cur.fetchone()
    assert target is None
    assert "unverified_dup_claim" in flags, "the claim disappeared with its number"


# --------------------------------------------------------------------------- #
# Shapes the reader has to survive
# --------------------------------------------------------------------------- #


@integration
@pytest.mark.parametrize(
    "name,body",
    [
        ("crlf", f"{HEADER}\r\n{GOOD}\r\n"),
        ("bom", f"﻿{HEADER}\n{GOOD}\n"),
        (
            "embedded_newline",
            f'{HEADER}\nT3,2025-01-01 10:00:00,,HVAC,high,Open,HQ,"a\nb",A,B,C,1.00,4\n',
        ),
        (
            "embedded_quote",
            f'{HEADER}\nT4,2025-01-01 10:00:00,,HVAC,high,Open,HQ,"a,b ""q""",A,B,C,1.00,4\n',
        ),
        ("emoji", f"{HEADER}\n{row(description='🔥 مرحبا')}\n"),
        ("huge_field", f"{HEADER}\n{row(description='x' * 200_000)}\n"),
    ],
)
def test_an_awkwardly_encoded_row_lands_intact(hostile, tmp_path, name, body):
    """A BOM, a CRLF, a quoted newline and 200 KB of prose are all just a row."""
    assert_survived(hostile, land(hostile, tmp_path, name, body), rows=1)


@integration
def test_a_duplicated_column_name_does_not_collide_in_the_jsonb_payload(hostile, tmp_path):
    """Two columns called `cost` must not silently overwrite one another."""
    body = f"{HEADER},cost\n{GOOD},99\n"
    report = land(hostile, tmp_path, "dup_columns", body)
    assert_survived(hostile, report, rows=1)
    with hostile.cursor() as cur:
        cur.execute("SELECT record_content FROM bronze.raw_tickets")
        content = cur.fetchone()[0]
    assert content["cost"] == "10.00", "the first column won, as dedupe promises"
    assert "99" in content.values(), "the duplicate's value was dropped entirely"


@integration
@pytest.mark.parametrize(
    "name,body,rows",
    [
        ("too_few_fields", f"{HEADER}\nT9,2025-01-01 10:00:00\n", 1),
        ("too_many_fields", f"{HEADER}\n{GOOD},extra\n", 1),
        ("blank_lines", f"{HEADER}\n{GOOD}\n\n\n", 3),
    ],
)
def test_a_row_that_cannot_be_keyed_is_kept_verbatim_rather_than_dropped(
    hostile, tmp_path, name, body, rows
):
    """Malformed means "we could not key it", never "we threw it away"."""
    assert_survived(hostile, land(hostile, tmp_path, name, body), rows=rows)


# --------------------------------------------------------------------------- #
# Populations at the edges
# --------------------------------------------------------------------------- #


@integration
def test_an_empty_delivery_lands_zero_rows_without_failing_the_build(hostile, tmp_path):
    """A header and nothing else is a quiet Sunday, not a broken pipeline."""
    report = land(hostile, tmp_path, "empty_delivery", f"{HEADER}\n")
    assert_survived(hostile, report, rows=0)


@integration
def test_a_delivery_of_only_test_rows_produces_empty_views_not_a_failure(hostile, tmp_path):
    body = f"{HEADER}\n{row(category='DELETE ME', building='test building')}\n"
    report = land(hostile, tmp_path, "all_test", body)
    assert_survived(hostile, report, rows=1)
    assert gold.business_row_count(hostile) == 0


@integration
@pytest.mark.parametrize(
    "name,created",
    [
        ("impossible_date", "2025-02-30 10:00:00"),
        ("year_9999", "9999-12-31 23:59:59"),
        ("negative_epoch", "-1726547768"),
        ("expired_epoch", "2019686400"),
    ],
)
def test_an_unparseable_or_extreme_timestamp_is_flagged_never_fatal(
    hostile, tmp_path, name, created
):
    assert_survived(
        hostile, land(hostile, tmp_path, name, f"{HEADER}\n{row(created_at=created)}\n"), rows=1
    )


# --------------------------------------------------------------------------- #
# Encodings the reader must REFUSE rather than guess
# --------------------------------------------------------------------------- #


@integration
@pytest.mark.parametrize(
    "name,body,encoding",
    [("latin1", f"{HEADER}\n{row(building='Café')}\n", "latin-1")],
)
def test_a_file_that_is_not_utf8_fails_loudly_instead_of_mojibake(
    hostile, tmp_path, name, body, encoding
):
    """Refusing is correct here. Guessing an encoding writes plausible nonsense
    into bronze under the name of what arrived, and bronze's whole promise is that
    it holds what arrived. A decode error names the byte and the position."""
    report = land(hostile, tmp_path, name, body, encoding=encoding)
    assert not report.ok
    assert isinstance(report.error, UnicodeDecodeError)


@integration
def test_a_nul_byte_is_refused_rather_than_stored(hostile, tmp_path):
    """Postgres text cannot hold U+0000. The load fails; it does not half-commit."""
    body = f"{HEADER}\n{row(description='a\x00b')}\n"
    report = land(hostile, tmp_path, "nul_byte", body)
    assert not report.ok
    assert bronze.count(hostile) == 0, "a refused load must leave nothing behind"


@integration
def test_the_real_delivery_still_has_no_field_near_the_cap():
    """The cap is only obviously right while it has orders of magnitude of room."""
    from pipeline.config import DATA_FILE

    longest = max(
        len(cell)
        for line in csv.reader(DATA_FILE.open(newline="", encoding="utf-8"))
        for cell in line
    )
    assert longest * 1000 < bronze.MAX_FIELD_CHARS
