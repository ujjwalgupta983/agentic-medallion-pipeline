"""Integration tests for the silver load. These need Postgres.

The cleaning rules themselves are covered in tests/test_transform.py without a
database. What is left for this file is everything that only exists once the
data is actually in Postgres:

  - the grain check across the layer boundary (bronze count == silver count),
  - that the CHECK constraints genuinely refuse bad data rather than merely
    documenting an intention,
  - idempotency of a re-run,
  - that NULL survives the round trip as NULL.

That last one is not a formality. psycopg2 adapts a float NaN to the literal
`NaN`, Postgres NUMERIC accepts it, and NaN compares greater than every number —
so `CHECK (cost_usd >= 0)` passes it. Without the conversion in silver._records,
3,828 missing costs would sit in the table as NaN, satisfy every constraint, and
poison every AVG() downstream. `test_no_nan_leaked_into_numerics` is the guard.
"""

from __future__ import annotations

import psycopg2
import pytest

from pipeline import silver
from pipeline import transform as tf
from pipeline.config import EXPECTED_ROWS

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def loaded(conn):
    """Load silver once for the whole module."""
    silver.apply_schema(conn)
    return silver.load(conn)


# --------------------------------------------------------------------------- #
# The grain invariant, across the layer boundary
# --------------------------------------------------------------------------- #


def test_silver_count_equals_bronze_count(conn, loaded):
    """THE highest-value check in the build.

    A join fan-out or a dropped row raises nothing and changes no test's
    expectations — it just makes every downstream aggregate wrong by an amount
    nobody can recover after the fact.
    """
    assert silver.bronze_count(conn) == EXPECTED_ROWS
    assert silver.count(conn) == EXPECTED_ROWS
    assert silver.count(conn) == silver.bronze_count(conn)


def test_load_result_reports_the_grain(loaded):
    assert loaded.rows_in == EXPECTED_ROWS
    assert loaded.rows_out == EXPECTED_ROWS


def test_every_bronze_row_has_exactly_one_silver_row(conn, loaded):
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT count(*) FROM bronze.tickets b
            FULL OUTER JOIN silver.tickets s USING (source_file, source_row)
            WHERE b.source_row IS NULL OR s.source_row IS NULL
            """
        )
        assert cur.fetchone()[0] == 0


def test_the_natural_key_is_unique(conn, loaded):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM (SELECT source_file, source_row FROM silver.tickets "
            "GROUP BY 1, 2 HAVING count(*) > 1) d"
        )
        assert cur.fetchone()[0] == 0


def test_reload_is_idempotent(conn, loaded):
    """Silver is a pure function of bronze, so a second run must be identical."""
    before = silver.count(conn)
    again = silver.load(conn)
    assert again.rows_out == before == EXPECTED_ROWS
    assert again.flag_counts == loaded.flag_counts


# --------------------------------------------------------------------------- #
# The CHECK constraints actually refuse bad data
# --------------------------------------------------------------------------- #


def _insert(conn, **overrides):
    """Try to insert one row, rolling back whatever happens."""
    row = {
        "source_file": "constraint_probe.csv",
        "source_row": 999_999,
        "building": "HQ Floor 1",
        "is_test_row": False,
        "quality_flags": "",
    }
    row.update(overrides)
    cols = ", ".join(row)
    params = ", ".join(["%s"] * len(row))
    with conn.cursor() as cur:
        cur.execute(f"INSERT INTO silver.tickets ({cols}) VALUES ({params})", list(row.values()))


@pytest.fixture
def probe(conn):
    """Give each constraint test a savepoint it can dirty and discard."""
    with conn.cursor() as cur:
        cur.execute("SAVEPOINT probe")
    yield
    with conn.cursor() as cur:
        cur.execute("ROLLBACK TO SAVEPOINT probe")


@pytest.mark.parametrize("bad_sla", [999, 0, -1, 5, 100])
def test_sla_outside_the_domain_is_refused(conn, loaded, probe, bad_sla):
    """999 is the value that matters: it is why the mean is 104 and not 31."""
    with pytest.raises(psycopg2.errors.CheckViolation):
        _insert(conn, sla_hours=bad_sla)


@pytest.mark.parametrize("good_sla", [4, 8, 24, 48, 72])
def test_the_real_sla_domain_is_accepted(conn, loaded, probe, good_sla):
    _insert(conn, sla_hours=good_sla)


def test_null_sla_is_accepted(conn, loaded, probe):
    """NULL means 'we could not establish this' and must remain representable."""
    _insert(conn, sla_hours=None)


@pytest.mark.parametrize("bad_cost", [-1, -999, "-0.01"])
def test_negative_cost_is_refused(conn, loaded, probe, bad_cost):
    with pytest.raises(psycopg2.errors.CheckViolation):
        _insert(conn, cost_usd=bad_cost)


def test_zero_cost_is_accepted(conn, loaded, probe):
    """The asymmetry, enforced in the database: zero is surprising, not impossible."""
    _insert(conn, cost_usd=0)


@pytest.mark.parametrize("bad_priority", ["high", "HI", "urgent!!!", "Normal ", "P1"])
def test_uncanonical_priority_is_refused(conn, loaded, probe, bad_priority):
    with pytest.raises(psycopg2.errors.CheckViolation):
        _insert(conn, priority=bad_priority)


@pytest.mark.parametrize("good_priority", ["CRITICAL", "HIGH", "MEDIUM", "NORMAL", "LOW"])
def test_canonical_priority_is_accepted(conn, loaded, probe, good_priority):
    _insert(conn, priority=good_priority)


def test_negative_resolution_hours_is_refused(conn, loaded, probe):
    """A ticket cannot be resolved before it existed — made unrepresentable."""
    with pytest.raises(psycopg2.errors.CheckViolation):
        _insert(conn, resolution_hours=-5)


def test_duplicate_natural_key_is_refused(conn, loaded, probe):
    """The grain, enforced by the database rather than by hope."""
    with conn.cursor() as cur:
        cur.execute("SELECT source_file, source_row FROM silver.tickets LIMIT 1")
        source_file, source_row = cur.fetchone()
    with pytest.raises(psycopg2.errors.UniqueViolation):
        _insert(conn, source_file=source_file, source_row=source_row)


def test_null_building_is_refused(conn, loaded, probe):
    with pytest.raises(psycopg2.errors.NotNullViolation):
        _insert(conn, building=None)


def test_a_run_id_with_no_run_behind_it_is_refused(conn, loaded, probe):
    """The foreign key is what makes run_id a key rather than a number: lineage
    that points at a run nobody recorded is worse than no lineage, because it
    reads as an answer."""
    with pytest.raises(psycopg2.errors.ForeignKeyViolation):
        _insert(conn, run_id=-1)


# --------------------------------------------------------------------------- #
# NULL survives the round trip as NULL
# --------------------------------------------------------------------------- #


def test_no_nan_leaked_into_numerics(conn, loaded):
    """NaN passes `>= 0`, so a leak would be invisible to every constraint."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM silver.tickets "
            "WHERE cost_usd = 'NaN'::numeric OR resolution_hours = 'NaN'::numeric"
        )
        assert cur.fetchone()[0] == 0


def test_missing_values_are_sql_null(conn, loaded):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FILTER (WHERE cost_usd IS NULL), "
            "       count(*) FILTER (WHERE sla_hours IS NULL), "
            "       count(*) FILTER (WHERE created_at IS NULL), "
            "       count(*) FILTER (WHERE priority IS NULL) "
            "FROM silver.tickets"
        )
        cost_null, sla_null, created_null, priority_null = cur.fetchone()
    assert cost_null == 3_828
    assert sla_null == 4_136
    assert created_null == 30
    assert priority_null == 1_090


def test_averages_are_computed_over_real_values_only(conn, loaded):
    """The payoff for all of the above, in the numbers a dashboard would show."""
    with conn.cursor() as cur:
        cur.execute("SELECT round(avg(sla_hours), 1) FROM silver.tickets")
        assert float(cur.fetchone()[0]) == 31.2


# --------------------------------------------------------------------------- #
# The loaded data matches what the pure transform produced
# --------------------------------------------------------------------------- #


def test_zero_costs_survived_the_load(conn, loaded):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM silver.tickets WHERE cost_usd = 0")
        assert cur.fetchone()[0] == 295


def test_sla_domain_in_the_table(conn, loaded):
    with conn.cursor() as cur:
        cur.execute("SELECT DISTINCT sla_hours FROM silver.tickets WHERE sla_hours IS NOT NULL")
        assert {r[0] for r in cur.fetchall()} == {4, 8, 24, 48, 72}


def test_priority_domain_in_the_table(conn, loaded):
    with conn.cursor() as cur:
        cur.execute("SELECT DISTINCT priority FROM silver.tickets WHERE priority IS NOT NULL")
        assert {r[0] for r in cur.fetchall()} == tf.PRIORITY_CANONICAL


def test_negative_durations_kept_both_timestamps(conn, loaded):
    """1,866 rows. Flagged, nulled, and emphatically not swapped."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*), count(*) FILTER (WHERE created_at IS NOT NULL "
            "  AND resolved_at IS NOT NULL AND resolution_hours IS NULL), "
            "  count(*) FILTER (WHERE resolved_at < created_at) "
            "FROM silver.tickets WHERE quality_flags LIKE '%%negative_duration%%'"
        )
        total, kept_both, still_inverted = cur.fetchone()
    assert total == 1_866
    assert kept_both == 1_866
    assert still_inverted == 1_866


def test_test_rows_are_present_and_marked(conn, loaded):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM silver.tickets WHERE is_test_row")
        assert cur.fetchone()[0] == 21


def test_the_headline_disagreement_is_reproducible_in_sql(conn, loaded):
    """43.8%. Gold publishes this; silver has to make it computable."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM silver.tickets "
            "WHERE is_resolved IS NOT NULL "
            "  AND is_resolved <> (status IN ('Resolved', 'Closed'))"
        )
        assert cur.fetchone()[0] == 4_505


def test_duplicate_claims_are_recorded_not_merged(conn, loaded):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM silver.tickets WHERE dup_claim_target IS NOT NULL")
        assert cur.fetchone()[0] == 823
    assert silver.count(conn) == EXPECTED_ROWS


def test_quality_flags_are_never_null(conn, loaded):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM silver.tickets WHERE quality_flags IS NULL")
        assert cur.fetchone()[0] == 0


def test_only_declared_flags_reached_the_table(conn, loaded):
    """The closed vocabulary, verified on the other side of the wire."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT unnest(string_to_array(quality_flags, ',')) "
            "FROM silver.tickets WHERE quality_flags <> ''"
        )
        emitted = {r[0] for r in cur.fetchall()}
    assert emitted <= tf.FLAG_VOCABULARY


# --------------------------------------------------------------------------- #
# Lineage and run logging
# --------------------------------------------------------------------------- #


def test_lineage_points_back_to_bronze(conn, loaded):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM silver.tickets "
            "WHERE source_file IS NULL OR source_row IS NULL OR transformed_at IS NULL"
        )
        assert cur.fetchone()[0] == 0


def test_every_row_names_the_run_that_wrote_it(conn, loaded):
    """`transformed_at` cannot answer this and never could: silver is a full
    refresh, so `DEFAULT now()` gives all 10,280 rows one timestamp. That
    identifies a time, not a run — two loads a second apart are indistinguishable
    and a re-load of the same data is indistinguishable from a bad deploy."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FILTER (WHERE run_id IS NULL), count(DISTINCT run_id) "
            "FROM silver.tickets"
        )
        missing, runs = cur.fetchone()
    assert missing == 0
    assert runs == 1, "a full refresh is exactly one run"
    assert loaded.run_id is not None


def test_the_run_id_joins_to_a_real_pipeline_run(conn, loaded):
    """The join the whole feature is for. Anything else is a number in a column."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT r.stage, r.status FROM silver.tickets s "
            "JOIN public.pipeline_runs r ON r.run_id = s.run_id"
        )
        assert cur.fetchall() == [("silver", "ok")]


def test_lineage_reads_end_to_end(conn, loaded):
    """silver row -> run_id -> pipeline_runs -> bronze row -> source file + line.

    Asserted as a count over the whole table rather than on one row: a chain that
    holds for 10,279 of 10,280 rows is a broken chain, and the one it drops is
    the row somebody is chasing.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT count(*)
            FROM silver.tickets s
            JOIN public.pipeline_runs r ON r.run_id = s.run_id AND r.stage = 'silver'
            JOIN bronze.tickets b USING (source_file, source_row)
            WHERE b.source_file IS NOT NULL AND b.source_row IS NOT NULL
            """
        )
        assert cur.fetchone()[0] == EXPECTED_ROWS


def test_the_column_reaches_a_database_that_already_existed(conn, loaded):
    """The migration hazard, made to bite.

    `CREATE TABLE IF NOT EXISTS` skips the WHOLE statement when the table is
    there, so a column added to that definition lands on a fresh database and
    silently nowhere else — tests green, reviewer's database missing the column.
    Simulated by dropping it from a table that exists and re-applying the file.
    """
    with conn.cursor() as cur:
        cur.execute("ALTER TABLE silver.tickets DROP COLUMN run_id")
    conn.commit()

    silver.apply_schema(conn)

    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM information_schema.columns WHERE table_schema='silver' "
            "AND table_name='tickets' AND column_name='run_id'"
        )
        assert cur.fetchone()[0] == 1, "IF NOT EXISTS DDL did not reach an existing table"
        # The foreign key has to come back with it, or the column is a number again.
        cur.execute(
            "SELECT count(*) FROM information_schema.table_constraints "
            "WHERE table_schema='silver' AND table_name='tickets' "
            "AND constraint_type='FOREIGN KEY'"
        )
        assert cur.fetchone()[0] == 1

    # The dropped column took its values with it; a reload puts them back.
    assert silver.load(conn).rows_out == EXPECTED_ROWS


def test_run_was_logged(conn, loaded):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT status, rows_in, rows_out FROM public.pipeline_runs "
            "WHERE stage='silver' ORDER BY run_id DESC LIMIT 1"
        )
        status, rows_in, rows_out = cur.fetchone()
    assert status == "ok"
    assert rows_in == EXPECTED_ROWS
    assert rows_out == EXPECTED_ROWS


def test_a_grain_violation_rolls_the_whole_load_back(conn, loaded, monkeypatch):
    """The failure path that actually matters, exercised end to end.

    The TRUNCATE and every INSERT really happen here; the grain check then fails
    and must roll all of it back. Faked by making bronze report a different
    count — indistinguishable, from silver's side, from the transform having
    dropped or duplicated rows.

    This also pins a subtle hazard: `db.run_stage` COMMITS when it records a
    failure. Without the explicit rollback in `silver.load`, that commit would
    persist the truncated-and-reloaded table alongside the 'failed' status —
    the failure handler itself would publish the bad load.
    """
    before = silver.count(conn)
    assert before == EXPECTED_ROWS

    # Drop rows from the transform's output so the table genuinely ends up with
    # a different count. Faking bronze_count instead would leave silver holding
    # the same 10,280 rows either way, and the test could not tell a rollback
    # from a commit — it would pass with the rollback deleted.
    original = tf.transform

    def losing_rows(*args, **kwargs):
        result = original(*args, **kwargs)
        return tf.TransformResult(
            frame=result.frame.head(100),
            rows_in=result.rows_in,
            flag_counts=result.flag_counts,
        )

    monkeypatch.setattr(tf, "transform", losing_rows)

    with pytest.raises(AssertionError, match="GRAIN VIOLATION"):
        silver.load(conn)

    monkeypatch.undo()

    # The table still holds the previous good load: not empty, not the 100 rows
    # the broken transform produced, not a partial write.
    assert silver.count(conn) == before

    with conn.cursor() as cur:
        cur.execute(
            "SELECT status FROM public.pipeline_runs WHERE stage='silver' "
            "ORDER BY run_id DESC LIMIT 1"
        )
        assert cur.fetchone()[0] == "failed"


def test_a_transform_failure_leaves_the_previous_data_intact(conn, loaded, monkeypatch):
    """The same guarantee for a failure raised before anything was written."""
    before = silver.count(conn)

    def exploding(*args, **kwargs):
        raise RuntimeError("simulated transform failure")

    monkeypatch.setattr(tf, "transform", exploding)
    with pytest.raises(RuntimeError, match="simulated"):
        silver.load(conn)
    monkeypatch.undo()

    assert silver.count(conn) == before


def test_the_table_is_left_clean_for_later_runs(conn):
    """Restore a good load, since the two tests above deliberately fail one."""
    result = silver.load(conn)
    assert result.rows_out == EXPECTED_ROWS
    assert silver.count(conn) == EXPECTED_ROWS
