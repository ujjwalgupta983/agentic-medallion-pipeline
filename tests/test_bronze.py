"""Tests for the bronze layer.

Bronze has exactly one job — fidelity — so most of these assert that a value
survives the trip unchanged. The interesting ones are `test_pandas_would_have_*`,
which don't test our code at all: they demonstrate the failure the design avoids,
so the "why stdlib csv and not pandas" decision is verifiable rather than a
comment someone can delete.
"""

from __future__ import annotations

import csv
import textwrap

import pytest

from pipeline import bronze
from pipeline.config import DATA_FILE, EXPECTED_ROWS, SOURCE_COLUMNS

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
    assert [r.source_row for r in rows if not r.values] == []


def test_source_row_is_dense_and_one_based(rows):
    assert rows[0].source_row == 1
    assert rows[-1].source_row == EXPECTED_ROWS


def test_header_mismatch_is_loud(tmp_path):
    """A changed header must fail fast, not silently shift every column."""
    bad = tmp_path / "bad.csv"
    bad.write_text("ticket_id,created_at\nTKT-1,2024-01-01\n")
    with pytest.raises(bronze.HeaderDriftError, match="header drift"):
        list(bronze.read_rows(bad))


def test_bom_does_not_look_like_a_rename(tmp_path):
    """A UTF-8 BOM would otherwise attach to the first column name and be
    reported as `ticket_id` renamed — a confusing diagnosis for an encoding
    detail. utf-8-sig strips it."""
    f = tmp_path / "bom.csv"
    f.write_bytes(b"\xef\xbb\xbf" + (",".join(SOURCE_COLUMNS) + "\n").encode())
    assert list(bronze.read_rows(f)) == []  # header accepted, no data lines


def test_wrong_field_count_is_skipped_not_padded(tmp_path):
    """A truncated line must not become a row of NULLs that looks like data."""
    short = tmp_path / "short.csv"
    short.write_text(",".join(SOURCE_COLUMNS) + "\n" + "TKT-1,2024-01-01\n")
    out = list(bronze.read_rows(short))
    assert len(out) == 1 and out[0].values == ()


# --------------------------------------------------------------------------- #
# Fidelity — the reason this layer exists
# --------------------------------------------------------------------------- #


def _column(rows, name):
    i = SOURCE_COLUMNS.index(name)
    return [r.values[i] for r in rows if r.values]


def test_empty_na_and_null_stay_three_distinct_values(rows):
    """The single most important fidelity guarantee.

    Three separate cleaning policies downstream depend on telling '' (never
    entered), 'N/A' (explicitly not applicable) and 'NULL' (a broken export)
    apart. Any reader that collapses them destroys that before anyone can look.
    """
    cost = set(_column(rows, "cost"))
    assert "" in cost
    assert "N/A" in cost
    assert "NULL" in cost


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
    """Raw epochs like 1726547768 must not be coerced to int on the way in."""
    created = _column(rows, "created_at")
    epochs = [v for v in created if v.isdigit() and len(v) == 10]
    assert epochs, "expected raw unix epochs in created_at"
    assert all(isinstance(v, str) for v in epochs)


def test_whitespace_and_case_are_not_normalised(rows):
    """Bronze does not tidy. Case variants must all still be present."""
    priority = set(_column(rows, "priority"))
    assert {"high", "HIGH", "High"} <= priority


# --------------------------------------------------------------------------- #
# Demonstrating the failure the design avoids
# --------------------------------------------------------------------------- #


def test_pandas_would_have_destroyed_the_sentinels(tmp_path):
    """Not a test of our code — a demonstration of why it doesn't use pandas here.

    With default settings `read_csv` collapses '', 'N/A' and 'NULL' into one
    NaN, so the three cases become indistinguishable before any cleaning rule
    can see them. Passing dtype=str + keep_default_na=False fixes it, which is
    exactly the point: it is a flag someone can forget. The stdlib reader has
    no such flag because it has no coercion to disable.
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

    naive = pd.read_csv(sample)
    assert naive["cost"].isna().sum() == 3, "all three sentinels became one NaN"

    careful = pd.read_csv(sample, dtype=str, keep_default_na=False)
    assert set(careful["cost"]) == {"", "N/A", "NULL", "123.45"}

    ours = list(csv.reader(sample.open(newline="")))[1:]
    assert [r[1] for r in ours] == ["", "N/A", "NULL", "123.45"]


def test_pandas_would_have_floated_the_sla_sentinel(tmp_path):
    """999 arriving as 999.0 is how a 'no SLA' code turns into a duration."""
    pd = pytest.importorskip("pandas")
    sample = tmp_path / "sla.csv"
    sample.write_text("ticket_id,sla_hours\nTKT-1,999\nTKT-2,24\n")

    naive = pd.read_csv(sample)
    assert naive["sla_hours"].dtype.kind in "if", "pandas inferred a numeric dtype"

    ours = list(csv.reader(sample.open(newline="")))[1:]
    assert [r[1] for r in ours] == ["999", "24"]


# --------------------------------------------------------------------------- #
# Header drift
#
# The policy is: refuse every header change, and say precisely which one it was.
# Refusing loses nothing — the CSV is untouched on disk and the fix is two lines.
# Accepting a file we can't interpret can lose data permanently, because ingest
# is ON CONFLICT DO NOTHING: a wrong value written at line 4,111 is never
# corrected by a re-run. Delayed beats immortal.
#
# None of this can be tested against real data — there is one delivery — so
# every case below is a synthetic fixture.
# --------------------------------------------------------------------------- #

E = SOURCE_COLUMNS


def test_unchanged_header_is_not_drift():
    assert bronze.classify_header_drift(E) is None


@pytest.mark.parametrize(
    "kind, header",
    [
        ("appended", E + ("tenant_id",)),
        ("inserted", E[:4] + ("region",) + E[4:]),
        ("removed", tuple(c for c in E if c != "sla_hours")),
        ("reordered", (E[1], E[0]) + E[2:]),
        ("renamed?", tuple("cost_usd" if c == "cost" else c for c in E)),
        ("mixed", ("a", "b", "c")),
        ("duplicate", E + ("cost",)),
    ],
)
def test_each_drift_class_is_named_correctly(kind, header):
    drift = bronze.classify_header_drift(header)
    assert drift is not None, f"{kind} was not detected"
    assert drift.kind == kind


def test_duplicate_column_is_checked_before_anything_else():
    """The case a set-based classifier gets wrong, and the reason the duplicate
    check runs first.

    `SOURCE_COLUMNS + ('cost',)` has an identical column *set* to the contract,
    so any set-equality test calls it 'reordered' — naming the wrong drift and
    prescribing the wrong fix. It is actually a 14th column reusing a name.
    """
    drift = bronze.classify_header_drift(E + ("cost",))
    assert drift.kind == "duplicate"
    assert "cost" in drift.detail
    assert drift.kind != "reordered"


def test_reorder_is_refused_even_though_the_column_set_is_identical():
    """The most dangerous drift, because it looks the most innocent. Same 13
    names, so nothing is missing — but a positional load would write `created_at`
    values into `ticket_id` for all 10,280 rows, and Postgres would accept every
    one without an error."""
    drift = bronze.classify_header_drift((E[1], E[0]) + E[2:])
    assert drift.kind == "reordered"


def test_removed_column_is_not_padded():
    """Padding a missing column with NULLs would manufacture 10,280 rows saying
    'not recorded' when the truth is 'not delivered' — the exact conflation this
    project refuses everywhere else."""
    drift = bronze.classify_header_drift(tuple(c for c in E if c != "sla_hours"))
    assert drift.kind == "removed"
    assert "NOT padded" in drift.remedy


def test_every_drift_carries_an_actionable_remedy():
    """A diagnosis nobody can act on is just a nicer error message."""
    for header in [
        E + ("x",),
        E[:4] + ("x",) + E[4:],
        tuple(c for c in E if c != "cost"),
        (E[1], E[0]) + E[2:],
        E + ("cost",),
    ]:
        drift = bronze.classify_header_drift(header)
        assert drift.remedy.strip(), f"{drift.kind} has no remedy"
        assert len(drift.detail) > 20


def test_drift_error_names_the_file_and_says_nothing_was_written(tmp_path):
    f = tmp_path / "widened.csv"
    f.write_text(",".join(E + ("tenant_id",)) + "\n")
    with pytest.raises(bronze.HeaderDriftError) as exc:
        list(bronze.read_rows(f))
    msg = str(exc.value)
    assert "widened.csv" in msg
    assert "nothing was written" in msg
    assert exc.value.drift.kind == "appended"


# --------------------------------------------------------------------------- #
# Row hash
# --------------------------------------------------------------------------- #


def test_hash_is_deterministic():
    v = ("TKT-1", "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l")
    assert bronze.compute_row_hash(v) == bronze.compute_row_hash(v)
    assert len(bronze.compute_row_hash(v)) == 64


def test_hash_is_order_sensitive():
    a = ("1", "2") + ("x",) * 11
    b = ("2", "1") + ("x",) * 11
    assert bronze.compute_row_hash(a) != bronze.compute_row_hash(b)


def test_hash_separator_prevents_field_boundary_collisions():
    """('ab','c') and ('a','bc') must not hash alike."""
    assert bronze.compute_row_hash(("ab", "c")) != bronze.compute_row_hash(("a", "bc"))


def test_row_hash_finds_zero_duplicates(rows):
    """The brief asks for a row hash 'for dedup tracking'. On this file it
    finds nothing — there are no byte-identical rows. Asserting the zero keeps
    that an audited fact rather than an assumption, and it is what the README
    reports instead of implying the hash caught something."""
    hashes = [r.row_hash for r in rows if r.values]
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
    assert bronze.count(conn) == EXPECTED_ROWS


@pytest.mark.integration
def test_ingest_is_idempotent(conn):
    """The whole point of the natural key. A second run writes nothing."""
    before = bronze.count(conn)
    result = bronze.ingest(conn)
    assert result.rows_inserted == 0
    assert result.rows_skipped == EXPECTED_ROWS
    assert bronze.count(conn) == before == EXPECTED_ROWS


@pytest.mark.integration
def test_stored_values_are_byte_identical_to_the_file(conn):
    """Round-trip check: what came out of Postgres is what went into it."""
    source = {r.source_row: r.values for r in bronze.read_rows(DATA_FILE) if r.values}
    cols = ", ".join(SOURCE_COLUMNS)
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT source_row, {cols} FROM bronze.raw_tickets "
            "ORDER BY source_row LIMIT 500"
        )
        for row in cur.fetchall():
            assert tuple(row[1:]) == source[row[0]]


@pytest.mark.integration
def test_lineage_is_populated(conn):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM bronze.raw_tickets "
            "WHERE source_file IS NULL OR ingested_at IS NULL "
            "   OR row_hash IS NULL OR length(row_hash) <> 64"
        )
        assert cur.fetchone()[0] == 0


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
