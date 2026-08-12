"""Tests for the bronze layer.

Bronze has one job — fidelity — so most of these assert that a value survives
the trip unchanged.

Two groups are doing something less usual. `test_pandas_would_have_*` don't test
our code at all: they demonstrate the failure the stdlib-csv choice avoids, so
that decision is verifiable rather than a comment someone can delete. And the
drift group asserts that reordering a header is *harmless* — which is the whole
point of keying rows by name, and the property a positional schema cannot have.
"""

from __future__ import annotations

import csv
import textwrap

import pytest
from psycopg2.extras import Json, execute_values

from pipeline import bronze
from pipeline.config import DATA_FILE, EXPECTED_ROWS, SOURCE_COLUMNS

E = SOURCE_COLUMNS


# --------------------------------------------------------------------------- #
# Reading — no database needed
# --------------------------------------------------------------------------- #


@pytest.fixture(scope="module")
def rows() -> list[bronze.BronzeRow]:
    return list(bronze.read_rows(DATA_FILE))


def test_reads_every_row(rows):
    assert len(rows) == EXPECTED_ROWS


def test_no_malformed_lines(rows):
    """Expected to be zero — but measured, not assumed."""
    assert [r.source_row for r in rows if r.malformed] == []


def test_source_row_is_dense_and_one_based(rows):
    assert rows[0].source_row == 1
    assert rows[-1].source_row == EXPECTED_ROWS


def test_every_row_carries_all_known_columns(rows):
    assert set(rows[0].content) == set(E)


def test_wrong_field_count_is_flagged_not_padded(tmp_path):
    """A truncated line must not become a row of NULLs that looks like data."""
    short = tmp_path / "short.csv"
    short.write_text(",".join(E) + "\nTKT-1,2024-01-01\n")
    out = list(bronze.read_rows(short))
    assert len(out) == 1 and out[0].malformed and out[0].content == {}


def test_malformed_line_keeps_its_values(tmp_path):
    """A malformed line cannot be keyed by name — but its values must survive.

    The first version of this layer flagged the line and discarded the fields,
    which meant the no-data-loss layer lost data on exactly the rows most likely
    to need investigating. They are kept positionally, which is all the structure
    a malformed line actually has.
    """
    f = tmp_path / "ragged.csv"
    f.write_text(",".join(E) + "\nTKT-1,2024-01-01,extra,bits\n")
    row = next(bronze.read_rows(f))
    assert row.malformed
    assert row.raw_fields == ("TKT-1", "2024-01-01", "extra", "bits")


def test_wellformed_rows_carry_no_raw_fields(tmp_path):
    """raw_fields is the malformed-only escape hatch, not a second copy of
    every row — duplicating content would double the table for nothing."""
    rows = list(bronze.read_rows(DATA_FILE))
    assert all(r.raw_fields == () for r in rows[:200])


def test_bom_does_not_look_like_a_rename(tmp_path):
    """A UTF-8 BOM would otherwise attach to the first column name and be
    reported as a rename of `ticket_id`. utf-8-sig strips it."""
    f = tmp_path / "bom.csv"
    f.write_bytes(b"\xef\xbb\xbf" + (",".join(E) + "\n").encode())
    assert bronze.read_header(f) == E
    assert bronze.classify_header_drift(bronze.read_header(f)) is None


# --------------------------------------------------------------------------- #
# Fidelity — the reason this layer exists
# --------------------------------------------------------------------------- #


def _column(rows, name):
    return [r.content[name] for r in rows if not r.malformed]


def test_empty_na_and_null_stay_three_distinct_values(rows):
    """The single most important fidelity guarantee.

    Three separate cleaning policies downstream depend on telling '' (never
    entered), 'N/A' (explicitly not applicable) and 'NULL' (a broken export)
    apart. Any reader that collapses them destroys that before anyone can look.
    """
    cost = set(_column(rows, "cost"))
    assert {"", "N/A", "NULL"} <= cost


def test_sentinel_numbers_stay_strings(rows):
    """999 must not arrive as 999.0 — it is a code, not a measurement."""
    sla = _column(rows, "sla_hours")
    assert "999" in sla
    assert not any(v.endswith(".0") for v in sla if v)


def test_non_numeric_cost_survives(rows):
    cost = set(_column(rows, "cost"))
    assert {"TBD", "error"} <= cost
    assert any(v.startswith("$") for v in cost)


def test_unix_epoch_timestamps_survive_as_text(rows):
    created = _column(rows, "created_at")
    epochs = [v for v in created if v.isdigit() and len(v) == 10]
    assert epochs, "expected raw unix epochs in created_at"
    assert all(isinstance(v, str) for v in epochs)


def test_whitespace_and_case_are_not_normalised(rows):
    """Bronze does not tidy. Case variants must all still be present."""
    assert {"high", "HIGH", "High"} <= set(_column(rows, "priority"))


# --------------------------------------------------------------------------- #
# Demonstrating the failure the design avoids
# --------------------------------------------------------------------------- #


def test_pandas_would_have_destroyed_the_sentinels(tmp_path):
    """Not a test of our code — a demonstration of why it doesn't use pandas here.

    With default settings `read_csv` collapses '', 'N/A' and 'NULL' into one NaN.
    `dtype=str, keep_default_na=False` fixes it, which is exactly the point: it is
    a flag someone can forget. The stdlib reader has no coercion to disable.
    """
    pd = pytest.importorskip("pandas")
    sample = tmp_path / "sample.csv"
    sample.write_text(
        textwrap.dedent(
            """\
            ticket_id,cost
            TKT-1,
            TKT-2,N/A
            TKT-3,NULL
            TKT-4,123.45
            """
        )
    )
    assert pd.read_csv(sample)["cost"].isna().sum() == 3
    careful = pd.read_csv(sample, dtype=str, keep_default_na=False)
    assert set(careful["cost"]) == {"", "N/A", "NULL", "123.45"}
    ours = list(csv.reader(sample.open(newline="")))[1:]
    assert [r[1] for r in ours] == ["", "N/A", "NULL", "123.45"]


def test_pandas_would_have_floated_the_sla_sentinel(tmp_path):
    """999 arriving as 999.0 is how a 'no SLA' code turns into a duration."""
    pd = pytest.importorskip("pandas")
    sample = tmp_path / "sla.csv"
    sample.write_text("ticket_id,sla_hours\nTKT-1,999\nTKT-2,24\n")
    assert pd.read_csv(sample)["sla_hours"].dtype.kind in "if"
    ours = list(csv.reader(sample.open(newline="")))[1:]
    assert [r[1] for r in ours] == ["999", "24"]


# --------------------------------------------------------------------------- #
# Header drift
#
# Rows are keyed by NAME, so most drift is a non-event. These tests assert that
# — especially the reordering case, which is the one that would silently corrupt
# every row of a positional load and is simply harmless here.
#
# There is exactly one delivery, so every case below is a synthetic fixture.
# --------------------------------------------------------------------------- #


def test_unchanged_header_is_not_drift():
    assert bronze.classify_header_drift(E) is None


@pytest.mark.parametrize(
    "kind, severity, header",
    [
        ("reordered", "info", (E[1], E[0]) + E[2:]),
        ("appended", "info", E + ("tenant_id",)),
        ("inserted", "info", E[:4] + ("region",) + E[4:]),
        ("removed", "warn", tuple(c for c in E if c != "sla_hours")),
        ("renamed?", "warn", tuple("cost_usd" if c == "cost" else c for c in E)),
        ("duplicate", "warn", E + ("cost",)),
        ("mixed", "warn", ("a", "b", "c")),
    ],
)
def test_each_drift_class_is_named_and_graded(kind, severity, header):
    drift = bronze.classify_header_drift(header)
    assert drift is not None, f"{kind} not detected"
    assert (drift.kind, drift.severity) == (kind, severity)


def test_reordering_is_harmless_and_says_so():
    """The headline property of keying by name.

    On a positional schema this is the most dangerous drift there is — the column
    set is identical so any set-based check waves it through, and every value
    lands one column off with no error. Here it is graded `info`.
    """
    drift = bronze.classify_header_drift((E[1], E[0]) + E[2:])
    assert drift.severity == "info"


def test_reordered_file_loads_correctly(tmp_path):
    """Not just graded harmless — actually harmless. Same values, same keys."""
    f = tmp_path / "swapped.csv"
    swapped = (E[1], E[0]) + E[2:]
    with f.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(swapped)
        w.writerow(["2024-01-01", "TKT-1"] + [f"v{i}" for i in range(11)])
    row = next(bronze.read_rows(f))
    assert row.content["ticket_id"] == "TKT-1"
    assert row.content["created_at"] == "2024-01-01"


def test_appended_column_lands_without_migration(tmp_path):
    f = tmp_path / "wide.csv"
    with f.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(E + ("tenant_id",))
        w.writerow([f"v{i}" for i in range(13)] + ["acme"])
    row = next(bronze.read_rows(f))
    assert row.content["tenant_id"] == "acme"
    assert row.content["ticket_id"] == "v0"


def test_duplicate_column_is_checked_before_anything_else():
    """The case a set-based classifier gets wrong.

    `SOURCE_COLUMNS + ('cost',)` has an identical column *set*, so any
    set-equality test calls it 'reordered'. It is actually a 14th column reusing
    a name — a different problem with a different fix.
    """
    assert bronze.classify_header_drift(E + ("cost",)).kind == "duplicate"


def test_duplicate_column_values_are_not_lost():
    """jsonb keeps only the last value for a repeated key — verified against
    Postgres. Suffixing is what stops that being real data loss in the one layer
    whose whole promise is losing nothing."""
    assert bronze.dedupe_column_names(("cost", "note", "cost")) == (
        "cost",
        "note",
        "cost__2",
    )


def test_duplicate_column_round_trips_both_values(tmp_path):
    f = tmp_path / "dupe.csv"
    f.write_text("ticket_id,cost,cost\nTKT-1,100,999\n")
    row = next(bronze.read_rows(f))
    assert row.content["cost"] == "100"
    assert row.content["cost__2"] == "999"


def test_removed_column_is_not_padded():
    """Padding a missing column would manufacture 10,280 rows saying 'not
    recorded' when the truth is 'not delivered'."""
    drift = bronze.classify_header_drift(tuple(c for c in E if c != "sla_hours"))
    assert drift.severity == "warn"
    assert "NOT padded" in drift.detail


# --------------------------------------------------------------------------- #
# Hashes
# --------------------------------------------------------------------------- #


def _content(**over):
    base = {c: f"v_{c}" for c in E}
    base.update(over)
    return base


def test_row_hash_is_deterministic():
    assert bronze.compute_row_hash(_content()) == bronze.compute_row_hash(_content())
    assert len(bronze.compute_row_hash(_content())) == 64


def test_row_hash_ignores_columns_outside_the_contract():
    """Scoped to the known columns on purpose, so hashes stay comparable across
    deliveries of different widths. If it covered every key, the first file with
    a new column would report EVERY existing row as changed — destroying
    content-drift detection exactly when it is needed."""
    narrow, wide = _content(), _content()
    wide["tenant_id"] = "acme"
    assert bronze.compute_row_hash(narrow) == bronze.compute_row_hash(wide)


def test_content_hash_does_not_ignore_them():
    """The exact counterpart, for when the appended column does matter."""
    narrow, wide = _content(), _content()
    wide["tenant_id"] = "acme"
    assert bronze.compute_content_hash(narrow) != bronze.compute_content_hash(wide)


def test_row_hash_changes_when_a_known_value_changes():
    assert bronze.compute_row_hash(_content()) != bronze.compute_row_hash(
        _content(cost="999")
    )


def test_row_hash_finds_zero_duplicates(rows):
    """The brief asks for a row hash 'for dedup tracking'. On this file it finds
    nothing — there are no byte-identical rows. Asserting the zero keeps that an
    audited fact rather than an assumption."""
    hashes = [r.row_hash for r in rows if not r.malformed]
    assert len(set(hashes)) == len(hashes) == EXPECTED_ROWS


# --------------------------------------------------------------------------- #
# Integration — needs Postgres
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_ingest_loads_every_row(conn):
    with conn.cursor() as cur:
        cur.execute("TRUNCATE bronze.raw_tickets")
    conn.commit()

    result = bronze.ingest(conn)
    assert result.rows_read == EXPECTED_ROWS
    assert result.rows_inserted == EXPECTED_ROWS
    assert result.malformed == 0
    assert result.duplicate_rows == 0
    assert result.drift is None
    assert bronze.count(conn) == EXPECTED_ROWS


@pytest.mark.integration
def test_ingest_is_idempotent(conn):
    """The whole point of the natural key. A second run writes nothing.

    And has nothing to report: the same file re-read must not look like a
    corrected redelivery, or the drift counter below would cry wolf on 10,280
    rows every night.
    """
    result = bronze.ingest(conn)
    assert result.rows_inserted == 0
    assert result.rows_skipped == EXPECTED_ROWS
    assert result.content_changed == 0
    assert bronze.count(conn) == EXPECTED_ROWS


@pytest.mark.integration
def test_view_projects_the_known_columns(conn):
    """bronze.tickets is the contract silver reads. It must look exactly like a
    13-column table, so the JSONB storage is invisible downstream."""
    with conn.cursor() as cur:
        cur.execute("SELECT * FROM bronze.tickets LIMIT 1")
        names = [d.name for d in cur.description]
    for c in E:
        assert c in names
    assert {"source_file", "source_row", "ingested_at", "row_hash"} <= set(names)


@pytest.mark.integration
def test_empty_string_is_distinguishable_from_an_absent_column(conn):
    """The fidelity property JSONB could have broken, and doesn't: jsonb returns
    SQL NULL only for an ABSENT key, so '' reads back as ''."""
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM bronze.tickets WHERE cost = ''")
        empties = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM bronze.tickets WHERE cost IS NULL")
        absent = cur.fetchone()[0]
    assert empties > 0, "expected empty-string costs"
    assert absent == 0, "no column is absent in this file"


@pytest.mark.integration
def test_stored_values_are_byte_identical_to_the_file(conn):
    """Round-trip: what came out of Postgres is what went into it."""
    source = {r.source_row: r.content for r in bronze.read_rows(DATA_FILE)}
    cols = ", ".join(E)
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT source_row, {cols} FROM bronze.tickets ORDER BY source_row LIMIT 500"
        )
        for row in cur.fetchall():
            assert dict(zip(E, row[1:])) == source[row[0]]


@pytest.mark.integration
def test_metadata_is_populated(conn):
    with conn.cursor() as cur:
        cur.execute(
            """SELECT count(*) FROM bronze.raw_tickets
               WHERE record_metadata ->> 'source_file' IS NULL
                  OR record_metadata ->> 'ingested_at' IS NULL
                  OR length(record_metadata ->> 'row_hash') <> 64
                  OR length(record_metadata ->> 'content_hash') <> 64"""
        )
        assert cur.fetchone()[0] == 0


@pytest.mark.integration
def test_header_is_recorded_only_when_it_deviates(conn):
    """The header is a property of the FILE. Writing it on every row cost 1.8 MB
    to store one distinct value 10,280 times — more than record_content itself.
    The contract lives in version-controlled code, so only the deviation is
    worth persisting."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM bronze.raw_tickets WHERE record_metadata ? 'columns'"
        )
        assert cur.fetchone()[0] == 0, "no drift in this file, so no header stored"
        cur.execute(
            "SELECT count(*) FROM bronze.raw_tickets WHERE record_metadata ? 'drift'"
        )
        assert cur.fetchone()[0] == 0


@pytest.mark.integration
def test_only_the_primary_key_is_indexed(conn):
    """Two secondary indexes were dropped after pg_stat_user_indexes reported
    idx_scan = 0 for both, against 143,942 scans on the PK. They were 8.1 MB of
    an 18 MB table. Asserting their absence stops them creeping back on a plausible
    argument rather than a measured need."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT indexname FROM pg_indexes "
            "WHERE schemaname='bronze' AND tablename='raw_tickets'"
        )
        names = {r[0] for r in cur.fetchall()}
    assert names == {"raw_tickets_pkey"}, f"unexpected indexes: {names}"


@pytest.mark.integration
def test_run_was_logged(conn):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT status, rows_in FROM public.pipeline_runs "
            "WHERE stage='bronze' ORDER BY run_id DESC LIMIT 1"
        )
        status, rows_in = cur.fetchone()
    assert status == "ok"
    assert rows_in == EXPECTED_ROWS


# --------------------------------------------------------------------------- #
# A corrected redelivery — detected, not swallowed, not applied
#
# `ON CONFLICT DO NOTHING` makes a re-run free, and that is also how it can lose
# a fact: a file redelivered with a CORRECTED value at the same line number
# conflicts and is dropped without a word. Bronze still refuses to overwrite it
# — the layer holds what arrived — so the only acceptable behaviour is to say so.
# --------------------------------------------------------------------------- #


def _delivery(path, costs):
    """Write a small well-formed file: one row per cost, everything else fixed."""
    with path.open("w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(E)
        for i, cost in enumerate(costs, start=1):
            row = {c: f"v_{c}" for c in E}
            row.update(ticket_id=f"TKT-{i}", cost=cost)
            writer.writerow([row[c] for c in E])
    return path


@pytest.fixture
def delivery(conn, tmp_path):
    """A file of our own to land and redeliver, whose rows leave again.

    The cleanup is not tidiness: bronze.raw_tickets is one side of the grain
    gate, so rows left behind here would fail every later bronze == silver check
    in the session for a reason that has nothing to do with the code under test.
    """
    path = tmp_path / "redelivery_probe.csv"
    try:
        yield path
    finally:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM bronze.raw_tickets WHERE source_file = %s", (path.name,)
            )
        conn.commit()


@pytest.mark.integration
def test_a_corrected_redelivery_is_detected_and_not_overwritten(conn, delivery):
    """The correctness hole this counter exists to close.

    Before it, this second ingest reported `inserted=0 already_present=N`, status
    ok, and no log line — the correction simply did not exist anywhere.
    """
    _delivery(delivery, ["10.00", "20.00", "30.00"])
    first = bronze.ingest(conn, delivery)
    assert (first.rows_inserted, first.content_changed) == (3, 0)

    _delivery(delivery, ["10.00", "99999.99", "30.00"])
    second = bronze.ingest(conn, delivery)

    assert second.content_changed == 1
    assert second.changed_rows == (2,), "the affected line must be named"

    # Still append-only. Detecting the correction must not become applying it:
    # what bronze holds is what arrived first, and publishing the new value is a
    # human's decision to load a new source_file version.
    assert second.rows_inserted == 0
    with conn.cursor() as cur:
        cur.execute(
            "SELECT cost FROM bronze.tickets WHERE source_file = %s ORDER BY source_row",
            (delivery.name,),
        )
        assert [r[0] for r in cur.fetchall()] == ["10.00", "20.00", "30.00"]


@pytest.mark.integration
def test_an_unchanged_redelivery_reports_nothing(conn, delivery):
    """The other half of the claim. A counter that fires on every re-run is
    noise, and noise is how a real correction goes unread."""
    _delivery(delivery, ["10.00", "20.00", "30.00"])
    bronze.ingest(conn, delivery)
    assert bronze.ingest(conn, delivery).content_changed == 0


@pytest.mark.integration
def test_the_named_lines_are_capped_but_the_count_is_exact(conn, delivery):
    """A regenerated export can differ on every row. 10,280 integers in one log
    line is not a message; the count is what has to stay exact."""
    n = bronze._CHANGED_LOG_CAP + 5
    _delivery(delivery, [f"{i}.00" for i in range(n)])
    bronze.ingest(conn, delivery)

    _delivery(delivery, [f"{i}.99" for i in range(n)])
    result = bronze.ingest(conn, delivery)

    assert result.content_changed == n
    assert len(result.changed_rows) == bronze._CHANGED_LOG_CAP
    assert result.changed_rows[0] == 1  # in file order, so the list is a place to start


@pytest.mark.integration
def test_a_malformed_line_is_not_reported_as_a_correction(conn, delivery):
    """A malformed line carries no content and an empty hash on both sides. It
    is already reported as malformed; reporting it again as changed content
    would be a second alarm for one fact."""
    _delivery(delivery, ["10.00"])
    with delivery.open("a", newline="") as fh:
        fh.write("TKT-2,2024-01-01\n")
    first = bronze.ingest(conn, delivery)
    assert first.malformed == 1

    assert bronze.ingest(conn, delivery).content_changed == 0


# --------------------------------------------------------------------------- #
# Run lineage — which run landed this row
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_a_bronze_row_names_the_run_that_landed_it(conn, delivery):
    """`ingested_at` says when, `run_id` says which run — and the second is the
    one that joins to what the pipeline recorded about itself."""
    _delivery(delivery, ["10.00"])
    result = bronze.ingest(conn, delivery)

    with conn.cursor() as cur:
        cur.execute(
            "SELECT run_id FROM bronze.tickets WHERE source_file = %s", (delivery.name,)
        )
        assert [r[0] for r in cur.fetchall()] == [result.run_id]
        cur.execute(
            "SELECT stage, status FROM public.pipeline_runs WHERE run_id = %s",
            (result.run_id,),
        )
        assert cur.fetchone() == ("bronze", "ok")


@pytest.mark.integration
def test_a_re_run_does_not_restamp_the_rows_it_did_not_write(conn, delivery):
    """Append-only applies to the lineage too. ON CONFLICT DO NOTHING leaves the
    metadata alone, so the id keeps naming the run that actually wrote the row
    rather than the last one to have read the file."""
    _delivery(delivery, ["10.00"])
    landed = bronze.ingest(conn, delivery)
    again = bronze.ingest(conn, delivery)
    assert again.run_id != landed.run_id

    with conn.cursor() as cur:
        cur.execute(
            "SELECT run_id FROM bronze.tickets WHERE source_file = %s", (delivery.name,)
        )
        assert cur.fetchone()[0] == landed.run_id


# --------------------------------------------------------------------------- #
# The insert count — the one condition under which rowcount is it
#
# `bronze._insert_batch` takes its count from `cur.rowcount`, which is the
# batch's insert count only while the batch travels as a single page. That was a
# comment, and a comment only reaches whoever reads it; these tests are what make
# it a promise. The first produces the wrong answer against Postgres and then
# watches bronze refuse to produce it, because a guard is worth having only if
# the hazard is real. The last two keep the rejected alternative honest, in the
# spirit of the pandas demonstrations above: `RETURNING` was a genuine option and
# the reasons it lost should stay checkable rather than taken on trust.
#
# Nothing here commits. bronze.raw_tickets is one side of the grain gate, so a
# stray probe row would fail every later bronze == silver check in the session.
# --------------------------------------------------------------------------- #

_PAGE_PROBE_FILE = "page_size_probe.csv"

# The review's own sketch of the alternative, kept verbatim so the objection to
# it is tested against the thing that was actually proposed.
_DO_UPDATE_SKETCH = """
INSERT INTO bronze.raw_tickets (record_metadata, record_content) VALUES %s
ON CONFLICT (source_file, source_row) DO UPDATE
   SET record_metadata = bronze.raw_tickets.record_metadata
 WHERE bronze.raw_tickets.record_metadata ->> 'row_hash'
       IS DISTINCT FROM excluded.record_metadata ->> 'row_hash'
RETURNING 1
"""


def _page_probe_batch(costs) -> list[dict[str, object]]:
    """A batch in exactly the shape `flush()` builds, for pushing through
    bronze's own INSERT: one dict per row, `meta` and `content` as Json."""
    return [
        {
            "meta": Json(
                {
                    "source_file": _PAGE_PROBE_FILE,
                    "source_row": i,
                    "row_hash": bronze.compute_row_hash(_content(cost=cost)),
                }
            ),
            "content": Json(_content(cost=cost)),
        }
        for i, cost in enumerate(costs, start=1)
    ]


def _probe_rows_present(conn) -> int:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM bronze.raw_tickets WHERE source_file = %s",
            (_PAGE_PROBE_FILE,),
        )
        return cur.fetchone()[0]


@pytest.mark.integration
def test_a_tuned_page_size_is_refused_because_rowcount_reports_only_the_last_page(conn):
    """The wrong answer first, then the refusal.

    Act one sends five rows through bronze's own INSERT at `page_size=2`.
    `execute_values` splits that into pages of 2, 2 and 1 and leaves the cursor
    holding the last, so five rows land and `cur.rowcount` says 1. Asserting that
    all five landed is the load-bearing half: it shows the count understating a
    fully successful insert rather than reporting a partial failure, which is
    exactly why the number is dangerous — nothing else anywhere looks wrong.

    Act two hands that same page size to `_insert_batch`, the only route from an
    insert to a count in bronze. Delete the invariant from it and this test fails:
    the call returns 1 for a batch of 5, and the stage goes on to report four rows
    already present that it had in fact just written.
    """
    rows = _page_probe_batch(["10.00", "20.00", "30.00", "40.00", "50.00"])

    with conn.cursor() as cur:
        execute_values(
            cur, bronze._INSERT, rows, template=bronze._INSERT_TEMPLATE, page_size=2
        )
        reported = cur.rowcount
    landed = _probe_rows_present(conn)
    conn.rollback()

    assert landed == 5, "all five rows were written"
    assert reported == 1, (
        "rowcount reported the final page (5 rows in pages of 2, 2, 1) rather than "
        "the batch — the silently wrong insert count the invariant exists to stop"
    )

    with conn.cursor() as cur, pytest.raises(AssertionError) as refused:
        bronze._insert_batch(cur, rows, page_size=2)

    message = str(refused.value)
    assert "rows_inserted" in message, "the failure has to name what it corrupts"
    assert "RETURNING" in message, "and the remedy, for whoever genuinely needs paging"

    # Refused before anything is sent: the guard costs one comparison, and a batch
    # it rejects leaves nothing behind to roll back.
    assert _probe_rows_present(conn) == 0


@pytest.mark.integration
def test_a_page_larger_than_the_batch_is_still_one_statement_and_still_counted(conn):
    """`>=`, not `==`.

    A page with room to spare is still one page, so `page_size=10_000` for a batch
    of three is safe and must not be rejected. Writing the check as an equality
    would pass this file's own call site and still teach the next reader the wrong
    rule about why rowcount can be trusted.
    """
    rows = _page_probe_batch(["10.00", "20.00", "30.00"])
    with conn.cursor() as cur:
        assert bronze._insert_batch(cur, rows, page_size=10_000) == 3
    conn.rollback()


@pytest.mark.integration
def test_the_rejected_returning_alternative_counts_correctly_at_any_page_size(conn):
    """Why `RETURNING` was a real option and not a straw man.

    `fetch=True` concatenates the pages' results, so the returned list is the
    whole batch even when `rowcount` is one page of it. Both numbers come off the
    same cursor here, which is the clearest statement of the difference: 5 and 1.
    `_insert_batch` keeps the cheaper number and asserts the condition that makes
    it true; if that condition ever has to go, this test is the evidence that the
    replacement works.
    """
    rows = _page_probe_batch(["10.00", "20.00", "30.00", "40.00", "50.00"])
    with conn.cursor() as cur:
        returned = execute_values(
            cur,
            bronze._INSERT + " RETURNING 1",
            rows,
            template=bronze._INSERT_TEMPLATE,
            page_size=2,
            fetch=True,
        )
        reported = cur.rowcount
    conn.rollback()

    assert len(returned) == 5, "fetch=True concatenates every page"
    assert reported == 1, "while rowcount, on the same cursor, holds only the last"


@pytest.mark.integration
def test_only_the_do_update_form_of_returning_mixes_inserts_with_corrections(conn):
    """P1's objection to `RETURNING`, and the fact that it does not transfer.

    The review's sketch used `DO UPDATE ... RETURNING`, whose result set carries
    both the rows it inserted and the rows it found changed — 2 for a redelivery
    holding one new row and one correction, which is why P1 called it destructive
    to the insert count. `DO NOTHING ... RETURNING` returns only the row it wrote.
    So the objection is to that form, not to RETURNING; `_insert_batch`'s docstring
    has to argue the choice on other grounds, and this is what keeps it honest.
    """
    first = _page_probe_batch(["10.00", "20.00", "30.00"])
    # Row 2 corrected, row 4 genuinely new. Rows 1 and 3 arrive unchanged.
    again = _page_probe_batch(["10.00", "99999.99", "30.00", "40.00"])

    with conn.cursor() as cur:
        execute_values(
            cur, bronze._INSERT, first, template=bronze._INSERT_TEMPLATE, page_size=3
        )
        do_nothing = execute_values(
            cur,
            bronze._INSERT + " RETURNING 1",
            again,
            template=bronze._INSERT_TEMPLATE,
            page_size=len(again),
            fetch=True,
        )
    conn.rollback()

    with conn.cursor() as cur:
        execute_values(
            cur, bronze._INSERT, first, template=bronze._INSERT_TEMPLATE, page_size=3
        )
        do_update = execute_values(
            cur,
            _DO_UPDATE_SKETCH,
            again,
            template=bronze._INSERT_TEMPLATE,
            page_size=len(again),
            fetch=True,
        )
    conn.rollback()

    assert len(do_nothing) == 1, "only the row actually written"
    assert len(do_update) == 2, "the new row and the corrected one, indistinguishable"


# --------------------------------------------------------------------------- #
# run_stage failure semantics
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_run_stage_hands_the_run_id_to_the_caller(conn):
    """The id has to leave `run_stage` or no row can carry it, and a run log
    nothing points at answers 'when did the pipeline run', never 'which rows'."""
    from pipeline import db as dbmod

    with dbmod.run_stage(conn, "probe") as stats:
        run_id = stats["run_id"]

    with conn.cursor() as cur:
        cur.execute(
            "SELECT stage, status FROM public.pipeline_runs WHERE run_id = %s", (run_id,)
        )
        assert cur.fetchone() == ("probe", "ok")


@pytest.mark.integration
def test_failed_stage_does_not_commit_partial_work(conn):
    """A stage that dies halfway must leave NOTHING behind.

    The original implementation committed inside the failure handler, which also
    committed whatever the failing stage had already written — a half-built table
    plus a run row saying 'failed'. That is the worst of both: the log says it
    failed while the data claims otherwise.
    """
    from pipeline import db as dbmod

    with conn.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS probe_partial (v INT)")
        cur.execute("TRUNCATE probe_partial")
    conn.commit()

    with pytest.raises(RuntimeError), dbmod.run_stage(conn, "probe"):
        with conn.cursor() as cur:
            cur.execute("INSERT INTO probe_partial VALUES (1), (2), (3)")
        raise RuntimeError("halfway")

    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM probe_partial")
        rows = cur.fetchone()[0]
        cur.execute(
            "SELECT status FROM public.pipeline_runs WHERE stage='probe' "
            "ORDER BY run_id DESC LIMIT 1"
        )
        status = cur.fetchone()[0]
        cur.execute("DROP TABLE probe_partial")
    conn.commit()

    assert rows == 0, "partial work was committed by the failure handler"
    assert status == "failed", "the failure itself must still be recorded"


def test_an_empty_file_is_named_as_empty_rather_than_raising_stopiteration(tmp_path):
    """The one failure mode this module exists to prevent, found in this module.

    `next(csv.reader(fh))` on a zero-byte file raises StopIteration with no
    message, so `pipeline.run` printed `FAILED: StopIteration:` — naming neither
    the file, nor the reason, nor what to do. Every other failure here names its
    cause; this one named nothing, which made an empty file look like a bug in
    the pipeline rather than a problem with the delivery.

    An empty file is also the likeliest accident in this path: a truncated
    download, an unmounted volume, a `head -0` in a script.
    """
    empty = tmp_path / "empty.csv"
    empty.write_text("")
    with pytest.raises(bronze.EmptyDelivery, match="no header line"):
        bronze.read_header(empty)
    with pytest.raises(bronze.EmptyDelivery, match="no header line"):
        list(bronze.read_rows(empty))


def test_a_header_with_no_data_rows_is_zero_rows_and_not_an_error(tmp_path):
    """The distinction the error message above draws, asserted rather than claimed.

    "The file is empty" and "the file delivered no rows" are different facts
    about the world -- the first is an accident, the second can be a quiet
    Sunday -- so only one of them raises.
    """
    header_only = tmp_path / "header_only.csv"
    header_only.write_text(",".join(SOURCE_COLUMNS) + "\n")
    assert bronze.read_header(header_only) == SOURCE_COLUMNS
    assert list(bronze.read_rows(header_only)) == []


def test_a_field_larger_than_pythons_csv_default_still_lands(tmp_path):
    """csv.field_size_limit is a Python default, and it used to be ours by accident.

    A field over 131,072 characters raised `_csv.Error: field larger than field
    limit` from inside the reader, aborting the WHOLE delivery -- every good row in
    the file lost to one pasted stack trace. The cap is now chosen, not inherited.
    Found by fuzzing, not by reading.
    """
    big = "x" * 200_000
    path = tmp_path / "big_field.csv"
    path.write_text(
        ",".join(SOURCE_COLUMNS) + "\n"
        + f"T1,2025-01-01 10:00:00,,HVAC,high,Open,HQ Floor 1,{big},A,B,C,1.00,4\n",
        encoding="utf-8",
    )
    rows = list(bronze.read_rows(path))
    assert len(rows) == 1
    assert not rows[0].malformed
    assert len(rows[0].content["description"]) == 200_000


def test_the_field_cap_is_far_above_the_real_delivery_but_still_bounded(tmp_path):
    """Both halves matter: generous enough not to bind, bounded enough to bound.

    The longest field in data/raw_tickets.csv is 107 characters, so the cap has
    four orders of magnitude of headroom. It is finite because a flush holds
    page_size rows at once, and an unbounded field would let one row decide that
    budget.
    """
    import csv as _csv

    assert bronze.MAX_FIELD_CHARS == 1_000_000
    assert _csv.field_size_limit() >= bronze.MAX_FIELD_CHARS
    longest = max(
        len(cell)
        for row in _csv.reader(DATA_FILE.open(newline="", encoding="utf-8"))
        for cell in row
    )
    assert longest * 1000 < bronze.MAX_FIELD_CHARS, (
        f"the real delivery's longest field is {longest} chars; the cap should stay "
        f"orders of magnitude above it"
    )
