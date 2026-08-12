"""Integration tests for the silver load. These need Postgres.

The cleaning rules themselves are covered in tests/test_transform.py without a
database. What is left for this file is everything that only exists once the
data is actually in Postgres:

  - the grain check across the layer boundary (bronze count == silver count),
  - that the CHECK constraints genuinely refuse bad data rather than merely
    documenting an intention,
  - idempotency of a re-run,
  - the per-flag telemetry and the run-over-run drift alarm, which cannot exist
    until there is a previous run to compare against,
  - that NULL survives the round trip as NULL.

That last one is not a formality. psycopg2 adapts a float NaN to the literal
`NaN`, Postgres NUMERIC accepts it, and NaN compares greater than every number —
so `CHECK (cost_usd >= 0)` passes it. Without the conversion in silver._records,
3,828 missing costs would sit in the table as NaN, satisfy every constraint, and
poison every AVG() downstream. `test_no_nan_leaked_into_numerics` is the guard.
"""

from __future__ import annotations

import logging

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
# Per-flag telemetry: public.pipeline_run_flags
# --------------------------------------------------------------------------- #


def _snapshot(run_id, rows_total, **counts):
    """A FlagSnapshot with made-up numbers, for the pure comparator tests below.

    The comparator is a pure function, so the interesting cases — a move from
    zero, a vocabulary change, an empty load — are constructed here rather than
    manufactured in Postgres. The tests that need the SQL to be right (which run
    is chosen as the predecessor, what a failed load leaves behind) use the
    database.
    """
    return silver.FlagSnapshot(run_id=run_id, rows_total=rows_total, counts=dict(counts))


def test_flag_counts_are_persisted_against_the_run_that_wrote_the_rows(conn, loaded):
    """The whole point of the table: counts keyed to a run, not to a timestamp.

    Loads fresh rather than reusing the module fixture, so the assertion covers
    the pair together — the run_id stamped on 10,280 silver rows and the run_id
    the flag counts were filed under must be the same number. A load that wrote
    its telemetry against the previous run would satisfy either half alone.
    """
    result = silver.load(conn)
    assert silver.recorded_flag_counts(conn, result.run_id) == result.flag_counts

    with conn.cursor() as cur:
        cur.execute("SELECT DISTINCT run_id FROM silver.tickets")
        assert [r[0] for r in cur.fetchall()] == [result.run_id]
        cur.execute(
            "SELECT count(*) FROM public.pipeline_run_flags f "
            "JOIN public.pipeline_runs r USING (run_id) WHERE f.run_id = %s "
            "AND r.stage = 'silver'",
            (result.run_id,),
        )
        assert cur.fetchone()[0] == len(tf.FLAG_VOCABULARY)


def test_the_whole_vocabulary_is_recorded_including_flags_that_did_not_fire(conn, loaded):
    """Zeros are WRITTEN, not omitted, and the alarm's precision depends on it.

    With only non-zero flags stored, a flag going 0 -> 500 would be
    indistinguishable from a flag the vocabulary had just gained, and a flag going
    500 -> 0 would vanish as a missing row instead of registering as the largest
    move there is. Storing all eleven every run makes an ABSENT row mean exactly
    one thing: the vocabulary did not contain that flag at that time.
    """
    assert set(silver.recorded_flag_counts(conn, loaded.run_id)) == tf.FLAG_VOCABULARY


def test_every_flag_row_carries_the_population_it_was_counted_over(conn, loaded):
    """The house rule from sql/gold.sql, applied to telemetry: no count ships
    without its denominator on the same row. The alarm compares SHARES, so the
    denominator has to be a stored fact rather than a join to pipeline_runs —
    whose rows_out is still NULL at the moment these rows are written."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT rows_total FROM public.pipeline_run_flags WHERE run_id = %s",
            (loaded.run_id,),
        )
        assert [r[0] for r in cur.fetchall()] == [EXPECTED_ROWS]


def test_flag_counts_cannot_exceed_the_load_they_were_counted_over(conn, loaded, probe):
    """A count larger than its own population is the grain bug one layer over,
    and the database refuses it rather than storing an impossible ratio."""
    with conn.cursor() as cur:
        cur.execute("SELECT run_id FROM public.pipeline_runs WHERE stage='silver' LIMIT 1")
        run_id = cur.fetchone()[0]
    with pytest.raises(psycopg2.errors.CheckViolation):
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO public.pipeline_run_flags (run_id, flag, rows_flagged, rows_total) "
                "VALUES (%s, 'probe_flag', 11, 10)",
                (run_id,),
            )


def test_flag_counts_for_a_run_nobody_recorded_are_refused(conn, loaded, probe):
    """Same argument as silver.tickets.run_id: telemetry pointing at a run that
    does not exist is worse than no telemetry, because it reads as an answer."""
    with pytest.raises(psycopg2.errors.ForeignKeyViolation):
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO public.pipeline_run_flags (run_id, flag, rows_flagged, rows_total) "
                "VALUES (-1, 'probe_flag', 1, 10)"
            )


# --------------------------------------------------------------------------- #
# The drift alarm
# --------------------------------------------------------------------------- #


def test_a_second_identical_load_records_identical_counts_and_reports_no_drift(conn, loaded):
    """The baseline the alarm's whole value rests on.

    Silver is a full refresh of a deterministic transform, so two consecutive
    loads over the same bronze must produce byte-identical counts. That is why
    the threshold is not absorbing noise: the run-over-run noise floor is exactly
    zero, and any movement at all is a change in the input or in the code.
    """
    first = silver.load(conn)
    second = silver.load(conn)

    assert silver.recorded_flag_counts(conn, second.run_id) == silver.recorded_flag_counts(
        conn, first.run_id
    )
    assert second.previous_run_id == first.run_id
    assert second.flag_drift == []
    assert second.drift_verdict == f"drift=none vs run {first.run_id}"

    # "nothing moved" and "there was nothing to compare" are recorded
    # differently, because only one of them is a reason to trust the silence.
    with conn.cursor() as cur:
        cur.execute(
            "SELECT detail FROM public.pipeline_runs WHERE run_id = %s", (second.run_id,)
        )
        assert f"drift=none vs run {first.run_id}" in cur.fetchone()[0]


def test_the_first_run_of_a_stage_has_no_predecessor_and_must_not_warn(conn, loaded):
    """A first run MUST be silent, and this is the decision, not an accident.

    Warning on every flag because none has a predecessor would fire on every
    fresh database, every CI job against an empty Postgres and every developer's
    first `make run` — which is how an alarm teaches the people who see it to stop
    reading alarms.
    """
    with conn.cursor() as cur:
        cur.execute("SAVEPOINT first_run")
        cur.execute(
            "INSERT INTO public.pipeline_runs (stage, status, rows_out, finished_at) "
            "VALUES ('drift_probe_stage', 'ok', 10, now()) RETURNING run_id"
        )
        run_id = cur.fetchone()[0]

    previous = silver.previous_flag_snapshot(conn, "drift_probe_stage", run_id + 1)
    current = _snapshot(run_id + 1, 10, probe_flag=10)
    drift = silver.detect_flag_drift(previous, current)

    with conn.cursor() as cur:
        cur.execute("ROLLBACK TO SAVEPOINT first_run")

    assert previous is None
    assert drift == []
    assert silver.drift_detail(None, drift).startswith("drift=n/a")


def test_a_successful_run_that_recorded_no_flags_is_not_used_as_a_baseline(conn, loaded):
    """The migration guard, and it has teeth on this very database.

    Every silver run that succeeded before public.pipeline_run_flags existed is
    status='ok' with no flag rows. Choosing one as the predecessor would produce
    an empty previous snapshot and report all eleven flags as NEW — an
    eleven-line alarm caused entirely by the alarm being installed. The EXISTS
    clause in _PREVIOUS_FLAGS skips such runs, so the first real comparison
    happens on the second run after the upgrade.
    """
    with conn.cursor() as cur:
        cur.execute("SAVEPOINT flagless")
        cur.execute(
            "INSERT INTO public.pipeline_runs (stage, status, rows_out, finished_at) "
            "VALUES ('silver', 'ok', %s, now()) RETURNING run_id",
            (EXPECTED_ROWS,),
        )
        flagless_run_id = cur.fetchone()[0]

    previous = silver.previous_flag_snapshot(conn, "silver", flagless_run_id + 1)

    with conn.cursor() as cur:
        cur.execute("ROLLBACK TO SAVEPOINT flagless")

    assert previous is not None
    assert previous.run_id < flagless_run_id, "a run with no flag counts was chosen as baseline"
    assert set(previous.counts) == tf.FLAG_VOCABULARY


def test_a_synthetic_swing_past_the_threshold_produces_exactly_one_warning(conn, loaded):
    """The alarm firing, arranged in the database so the predecessor SQL is in it.

    A fabricated previous run is written with cost_invalid inflated by half and
    every other flag left alone. The share therefore falls by a third, which
    clears the +/-20% boundary, and nothing else moves at all — so the alarm must
    name one flag and only one.
    """
    swung = dict(loaded.flag_counts)
    swung["cost_invalid"] = swung["cost_invalid"] * 3 // 2

    with conn.cursor() as cur:
        cur.execute("SAVEPOINT swing")
        cur.execute(
            "INSERT INTO public.pipeline_runs (stage, status, rows_in, rows_out, finished_at) "
            "VALUES ('silver', 'ok', %s, %s, now()) RETURNING run_id",
            (EXPECTED_ROWS, EXPECTED_ROWS),
        )
        fake_run_id = cur.fetchone()[0]
    silver.write_flag_counts(conn, _snapshot(fake_run_id, EXPECTED_ROWS, **swung))

    previous = silver.previous_flag_snapshot(conn, "silver", fake_run_id + 1)
    current = _snapshot(fake_run_id + 1, EXPECTED_ROWS, **loaded.flag_counts)
    drift = silver.detect_flag_drift(previous, current)

    with conn.cursor() as cur:
        cur.execute("ROLLBACK TO SAVEPOINT swing")

    assert previous is not None and previous.run_id == fake_run_id
    assert [d.flag for d in drift] == ["cost_invalid"]
    assert drift[0].move == pytest.approx(-1 / 3, abs=0.01)
    assert "cost_invalid" in silver.drift_detail(fake_run_id, drift)
    assert silver.drift_detail(fake_run_id, drift).startswith("DRIFT=1")


def test_a_load_whose_flags_swing_warns_in_the_log_and_still_succeeds(
    conn, loaded, monkeypatch, caplog
):
    """WARN, NOT FAIL, exercised end to end on a real load.

    The grain gate is the thing that fails the build, because bronze and silver
    disagreeing on how many rows exist has no legitimate reading. Flag drift is
    evidence: a 25% move looks the same whether the source changed, the business
    changed, or the transform regressed. Failing on it would block the only
    writer silver has and leave gold serving yesterday's numbers over a change
    that was correct, so it warns — into the log AND into pipeline_runs.detail,
    which is the half that is still there next Tuesday.
    """
    doctored = dict(loaded.flag_counts)
    doctored["cost_invalid"] = 100

    def fake_predecessor(_conn, _stage, _before_run_id):
        return _snapshot(loaded.run_id, EXPECTED_ROWS, **doctored)

    monkeypatch.setattr(silver, "previous_flag_snapshot", fake_predecessor)
    with caplog.at_level(logging.WARNING, logger="pipeline.silver"):
        result = silver.load(conn)
    monkeypatch.undo()

    # The load SUCCEEDED. This is the assertion the whole decision rests on.
    assert result.rows_out == EXPECTED_ROWS
    assert silver.count(conn) == EXPECTED_ROWS
    assert [d.flag for d in result.flag_drift] == ["cost_invalid"]
    assert "FLAG DRIFT" in caplog.text
    assert "cost_invalid" in caplog.text

    with conn.cursor() as cur:
        cur.execute(
            "SELECT status, detail FROM public.pipeline_runs WHERE run_id = %s", (result.run_id,)
        )
        status, detail = cur.fetchone()
    assert status == "ok", "a drift warning must not mark the stage failed"
    assert detail.startswith("sla_invalid=")  # the flag counts are still there
    assert "DRIFT=1" in detail and "cost_invalid" in detail


def test_the_alerting_boundary_is_a_declared_constant_and_the_comparison_is_strict(conn, loaded):
    """The review's complaint was that no number anywhere is declared as an
    alerting boundary. Pinning the value here makes changing it a deliberate act
    with a diff, and pins the direction of the inequality: a move of exactly the
    threshold is INSIDE tolerance, so the alarm errs toward silence at the edge.
    """
    assert silver.FLAG_DRIFT_THRESHOLD == 0.20

    at_the_boundary = silver.detect_flag_drift(
        _snapshot(1, 1_000, probe_flag=100), _snapshot(2, 1_000, probe_flag=120)
    )
    past_it = silver.detect_flag_drift(
        _snapshot(1, 1_000, probe_flag=100), _snapshot(2, 1_000, probe_flag=130)
    )
    assert at_the_boundary == []
    assert [d.flag for d in past_it] == ["probe_flag"]
    assert past_it[0].move == pytest.approx(0.30)


def test_the_alarm_compares_shares_so_a_bigger_file_alone_does_not_warn(conn, loaded):
    """WHY RATES AND NOT RAW COUNTS. bronze is append-only across files — its
    natural key is (source_file, source_row) for exactly that reason — so the day
    a second file lands, every flag count rises with the row count. An alarm on
    counts would fire eleven times to announce that more data arrived."""
    doubled = silver.detect_flag_drift(
        _snapshot(1, 1_000, probe_flag=100), _snapshot(2, 2_000, probe_flag=200)
    )
    assert doubled == []


def test_a_flag_getting_rarer_while_its_count_grows_still_warns(conn, loaded):
    """The other half of the same decision, and the case that makes it worth the
    complexity: the count rose 40% while the share fell 30%. An alarm on counts
    would have reported a rise; the honest reading is that the flag became rarer,
    which is exactly the "a column quietly getting emptier" shape in reverse."""
    drift = silver.detect_flag_drift(
        _snapshot(1, 1_000, probe_flag=100), _snapshot(2, 2_000, probe_flag=140)
    )
    assert [d.flag for d in drift] == ["probe_flag"]
    assert drift[0].previous == 100 and drift[0].current == 140
    assert drift[0].move == pytest.approx(-0.30)


def test_a_flag_that_had_never_fired_and_now_fires_warns_without_dividing_by_zero(conn, loaded):
    """DIVIDE-BY-ZERO, CASE 1. A move from a share of exactly zero is an infinite
    relative move, so there is no ratio to compare against the threshold. It warns
    unconditionally, which is the honest reading — a rule that has never fired and
    now fires is the most interesting thing this alarm can see."""
    drift = silver.detect_flag_drift(
        _snapshot(1, 1_000, probe_flag=0), _snapshot(2, 1_000, probe_flag=7)
    )
    assert [d.flag for d in drift] == ["probe_flag"]
    assert drift[0].move is None
    assert "up from exactly zero" in str(drift[0])

    # And the mirror case needs no special handling: a fall TO zero is -100%.
    falling = silver.detect_flag_drift(
        _snapshot(1, 1_000, probe_flag=7), _snapshot(2, 1_000, probe_flag=0)
    )
    assert [d.flag for d in falling] == ["probe_flag"]
    assert falling[0].move == pytest.approx(-1.0)

    # A flag that has never fired and still has not is not news.
    assert silver.detect_flag_drift(
        _snapshot(1, 1_000, probe_flag=0), _snapshot(2, 1_000, probe_flag=0)
    ) == []


def test_an_empty_load_is_not_compared_at_all_rather_than_compared_as_zero(conn, loaded):
    """DIVIDE-BY-ZERO, CASE 2. An empty load has no shares, so every ratio is 0/0.
    Eleven undefined ratios rendered as 0% would be worse than silence, and the
    thing that actually moved — rows_out going to zero — is already screaming from
    pipeline_runs and from the grain gate."""
    assert silver.detect_flag_drift(
        _snapshot(1, 0, probe_flag=0), _snapshot(2, 1_000, probe_flag=100)
    ) == []
    assert silver.detect_flag_drift(
        _snapshot(1, 1_000, probe_flag=100), _snapshot(2, 0, probe_flag=0)
    ) == []


def test_a_flag_the_previous_run_never_recorded_is_reported_as_a_vocabulary_change(conn, loaded):
    """NEW FLAG vs MOVE FROM ZERO, told apart — the payoff for storing the zeros.

    Because every load writes the whole vocabulary, an absent row can only mean
    the vocabulary changed, i.e. somebody shipped or deleted a rule. It still
    warns: a code change is exactly when a flag is most likely to have moved
    something, so going quiet on that run would blind the alarm on its best day.
    But the message says "a rule shipped" rather than "the data moved", which a
    bare move-from-zero could not distinguish.
    """
    added = silver.detect_flag_drift(
        _snapshot(1, 1_000, old_flag=10), _snapshot(2, 1_000, old_flag=10, new_flag=3)
    )
    assert [d.flag for d in added] == ["new_flag"]
    assert added[0].previous is None and added[0].current == 3
    assert "NEW" in str(added[0]) and "vocabulary grew" in str(added[0])
    assert added[0].summary == "new_flag=NEW(3)"

    removed = silver.detect_flag_drift(
        _snapshot(1, 1_000, old_flag=10, gone_flag=3), _snapshot(2, 1_000, old_flag=10)
    )
    assert [d.flag for d in removed] == ["gone_flag"]
    assert removed[0].current is None
    assert "RETIRED" in str(removed[0]) and "a rule was removed" in str(removed[0])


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


def test_a_failed_load_leaves_no_flag_counts_behind_to_become_a_baseline(conn, loaded, monkeypatch):
    """The telemetry is written INSIDE the load's transaction, and this is why.

    Counts that describe rows which were rolled back must not exist: the next
    run's alarm would compare against a load that never landed and report the
    difference between a real file and a truncated one as drift. The same
    rollback that protects silver.tickets protects the numbers about it, for
    free, because they share a transaction.
    """
    good_run_id = silver.load(conn).run_id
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

    with conn.cursor() as cur:
        cur.execute(
            "SELECT run_id FROM public.pipeline_runs WHERE stage='silver' "
            "ORDER BY run_id DESC LIMIT 1"
        )
        failed_run_id = cur.fetchone()[0]
    assert silver.recorded_flag_counts(conn, failed_run_id) == {}

    # And the alarm still points at the last load that actually landed.
    previous = silver.previous_flag_snapshot(conn, "silver", failed_run_id)
    assert previous is not None
    assert previous.run_id == good_run_id


def test_the_table_is_left_clean_for_later_runs(conn):
    """Restore a good load, since the two tests above deliberately fail one."""
    result = silver.load(conn)
    assert result.rows_out == EXPECTED_ROWS
    assert silver.count(conn) == EXPECTED_ROWS
