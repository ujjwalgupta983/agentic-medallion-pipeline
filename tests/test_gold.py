"""Integration tests for the gold layer. These need Postgres.

Gold holds no data of its own — it is three plain business views over silver plus
gold.pipeline_health over the run log — so there is nothing here about loading or
types. What is left is everything that can go wrong when arithmetic is published
as a business answer:

  - a bucket key that is NULL swallowing rows that then never appear anywhere,
  - a metric shipped without the population it was computed over,
  - the 21 QA rows leaking into a business number,
  - a rate that says 0 when the truthful answer is "we cannot say",
  - the two resolution readings quietly collapsing into one.

THE HOUSE RULE HAS ITS OWN TEST. `test_every_rate_has_a_real_denominator` does
not merely assert that a denominator column exists — it recomputes every rate
from its declared numerator and denominator and requires the published value to
match exactly. A column named `tickets` sitting next to a rate it does not
actually divide by would satisfy a column-existence check and mislead every
reader; only the arithmetic proves the pairing is real.

gold.pipeline_health has its own section at the foot of this file. It is NOT a
business view — its population is runs, not tickets — and the single most
important thing tested about it is that `verify()` still passes with it present,
i.e. that it was not added to GOLD_VIEWS.
"""

from __future__ import annotations

import contextlib

import pytest

from pipeline import gold, silver

pytestmark = pytest.mark.integration

# Non-test rows in silver: 10,280 - 21 QA rows. Every gold view must account for
# exactly this many tickets, no more and no fewer.
BUSINESS_ROWS = 10_259
ALL_SILVER_ROWS = 10_280

# The repo-wide headline, quoted in sql/silver.sql and tests/test_silver.py.
HEADLINE_DISAGREEMENTS = 4_505


@pytest.fixture(scope="module")
def built(conn):
    """Build gold once for the whole module.

    Silver is NOT rebuilt here. Gold is a pure function of silver, so a rebuild
    would prove nothing this file cares about and would take an ACCESS EXCLUSIVE
    lock on a table other test modules read. It is loaded only if empty, so this
    file still passes on a database where nothing has run yet.
    """
    if silver.count(conn) == 0:
        silver.load(conn)
    return gold.build(conn)


def fetch(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def scalar(conn, sql, params=None):
    return fetch(conn, sql, params)[0][0]


def _ints(conn, sql, params=None):
    """One row of aggregates as Python ints.

    psycopg2 returns SUM(bigint) as a Decimal, and Decimal arithmetic silently
    refuses to compare against pytest.approx. Converting once at the boundary
    keeps every assertion below about the data rather than about types.
    """
    return [int(v) for v in fetch(conn, sql, params)[0]]


@contextlib.contextmanager
def synthetic_runs(conn, name):
    """Let a test write rows into public.pipeline_runs and throw them away again.

    The health view reads a table the whole suite is appending to, so the only
    honest way to test "what happens when a run failed" is to put a failed run in
    front of it and then take it back out. Same savepoint-and-discard shape the
    liveness test above uses.
    """
    with conn.cursor() as cur:
        cur.execute(f"SAVEPOINT {name}")
    try:
        yield
    finally:
        with conn.cursor() as cur:
            cur.execute(f"ROLLBACK TO SAVEPOINT {name}")
        conn.rollback()


def record_run(conn, stage, status="ok", rows_in=None, rows_out=None, seconds=1.0):
    """Insert one pipeline_runs row and return its id. Rolled back by the caller."""
    finished = None if status == "running" else f"now() + interval '{seconds} seconds'"
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO public.pipeline_runs (stage, status, rows_in, rows_out, "
            f"started_at, finished_at) VALUES (%s, %s, %s, %s, now(), {finished or 'NULL'}) "
            "RETURNING run_id",
            (stage, status, rows_in, rows_out),
        )
        return cur.fetchone()[0]


def columns_of(conn, view):
    return {
        r[0]
        for r in fetch(
            conn,
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='gold' AND table_name=%s",
            (view,),
        )
    }


# --------------------------------------------------------------------------- #
# The views exist, are plain, and return rows
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("view", sorted(gold.GOLD_VIEWS))
def test_every_view_returns_rows(conn, built, view):
    """An empty gold view reads as a quiet week. It is a broken view."""
    assert gold.view_row_count(conn, view) > 0


def test_the_views_are_plain_views_not_materialized(conn, built):
    """Pins the decision argued at the top of sql/gold.sql.

    relkind 'v' is a view, 'm' is a materialized view. A silent promotion to
    matviews would introduce a refresh step, an ordering dependency and a
    staleness concept, and every test in this file would still pass — right up
    until somebody forgot to refresh.
    """
    kinds = dict(
        fetch(
            conn,
            "SELECT relname, relkind FROM pg_class WHERE relnamespace = 'gold'::regnamespace",
        )
    )
    # The gold SCHEMA holds one more relation than GOLD_VIEWS names, and that gap
    # is deliberate rather than an oversight — see the pipeline_health section at
    # the foot of this file. Asserting the union pins both facts at once: nothing
    # unexpected has appeared in the schema, and the health view has not quietly
    # been promoted into the business register.
    assert set(kinds) == {*gold.GOLD_VIEWS, "pipeline_health"}
    assert set(kinds.values()) == {"v"}


def test_gold_sees_silver_immediately_with_no_refresh_step(conn, built):
    """The property plain views buy, demonstrated rather than asserted.

    A row inserted into silver appears in gold on the very next query. This is
    what makes gold unable to disagree with silver, and it is why nothing in the
    orchestrator has to remember to refresh anything.
    """
    with conn.cursor() as cur:
        cur.execute("SAVEPOINT gold_liveness")
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO silver.tickets (source_file, source_row, building, "
                "category, cost_usd, is_test_row, quality_flags) "
                "VALUES ('gold_probe.csv', 999999, 'PROBE BUILDING', 'PROBE_CAT', "
                "123.45, FALSE, '')"
            )
        row = fetch(
            conn,
            "SELECT ticket_count, total_cost FROM gold.cost_by_building "
            "WHERE building = 'PROBE BUILDING'",
        )
        assert len(row) == 1
        assert (row[0][0], float(row[0][1])) == (1, 123.45)
    finally:
        with conn.cursor() as cur:
            cur.execute("ROLLBACK TO SAVEPOINT gold_liveness")
        conn.rollback()

    assert fetch(conn, "SELECT 1 FROM gold.cost_by_building WHERE building='PROBE BUILDING'") == []


# --------------------------------------------------------------------------- #
# Test rows are excluded, and nothing else is
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("view,denominator", sorted(gold.GOLD_VIEWS.items()))
def test_every_view_accounts_for_every_business_row(conn, built, view, denominator):
    """No row is lost to a NULL grouping key, and the 21 QA rows are gone.

    The two halves matter together: equal to 10,259 proves nothing vanished into
    a bucket that does not exist, and NOT equal to 10,280 proves the test rows
    were actually excluded rather than merely intended to be.
    """
    covered = scalar(conn, f"SELECT sum({denominator}) FROM gold.{view}")
    assert covered == BUSINESS_ROWS
    assert covered != ALL_SILVER_ROWS


def test_the_test_rows_are_specifically_absent(conn, built):
    """All 21 QA rows have an unparseable created_at, which makes them countable.

    Silver holds 30 rows with a NULL created_at; 21 are test rows. If gold's
    exclusion were missing, the NULL-month bucket would hold 30 instead of 9 —
    so this pins the exclusion to a number rather than to a WHERE clause.
    """
    assert scalar(conn, "SELECT count(*) FROM silver.tickets WHERE created_at IS NULL") == 30
    assert scalar(conn, "SELECT count(*) FROM silver.tickets WHERE is_test_row") == 21
    null_month = scalar(
        conn, "SELECT sum(tickets_created) FROM gold.ops_scorecard WHERE month IS NULL"
    )
    assert null_month == 9


def test_null_created_at_is_a_bucket_and_not_a_deletion(conn, built):
    """A GROUP BY on a NULL key must not silently drop rows. Decision: keep the
    NULL month as its own bucket rather than coalescing to an invented date."""
    assert scalar(conn, "SELECT count(*) FROM gold.ops_scorecard WHERE month IS NULL") > 0


def test_null_category_gets_its_own_labelled_bucket(conn, built):
    """5 rows have an empty source category. Decision: label them 'MISSING',
    kept DISTINCT from the canonical 'UNKNOWN' (the source wrote '???')."""
    for view in ("ops_scorecard", "sla_performance", "cost_by_building"):
        labels = {r[0] for r in fetch(conn, f"SELECT DISTINCT category FROM gold.{view}")}
        assert "MISSING" in labels
        assert "UNKNOWN" in labels
        assert None not in labels
    assert scalar(conn, "SELECT sum(tickets_created) FROM gold.ops_scorecard "
                        "WHERE category = 'MISSING'") == 2


def test_null_priority_gets_its_own_labelled_bucket(conn, built):
    """1,090 rows carry an unmappable priority spelling; 1,081 survive the test
    -row exclusion. They are labelled, not dropped and not folded into MEDIUM."""
    priorities = {r[0] for r in fetch(conn, "SELECT DISTINCT priority FROM gold.sla_performance")}
    assert "UNMAPPED" in priorities
    assert None not in priorities
    assert scalar(
        conn, "SELECT sum(tickets) FROM gold.sla_performance WHERE priority = 'UNMAPPED'"
    ) == 1_081


def test_test_and_unknown_categories_are_kept_and_visible(conn, built):
    """Documented decision: gold applies exactly ONE exclusion rule, is_test_row.

    A category *value* spelled 'TEST' is a claim in a text column, not evidence
    a ticket is fake. The 2 such rows that are not flagged is_test_row stay,
    filterable, rather than disappearing into a second undocumented rule.
    """
    assert scalar(
        conn, "SELECT sum(tickets_created) FROM gold.ops_scorecard WHERE category = 'TEST'"
    ) == 2
    assert scalar(
        conn, "SELECT sum(tickets_created) FROM gold.ops_scorecard WHERE category = 'UNKNOWN'"
    ) == 6


# --------------------------------------------------------------------------- #
# THE HOUSE RULE: no metric ships without its denominator on the same row
# --------------------------------------------------------------------------- #

# view -> the columns that MUST be present for the view's numbers to be readable.
REQUIRED_DENOMINATORS = {
    "ops_scorecard": {
        "tickets_created",  # base population
        "status_known",  # denominator for resolved_by_status
        "evidence_available",  # denominator for resolved_by_evidence
        "comparable_tickets",  # denominator for disagreement_rate
    },
    "sla_performance": {
        "tickets",  # base population
        "tickets_with_active_sla",  # denominator for measurable_pct
        "measurable_tickets",  # denominator for breach_rate
        "measurable_pct",  # required by name in the brief
    },
    "cost_by_building": {
        "ticket_count",  # base population
        "tickets_with_cost",  # denominator for cost_coverage_pct
        "cost_coverage_pct",
    },
}

# (view, published rate, numerator, denominator, scale). Scale 1 for a *_rate in
# 0..1, 100 for a *_pct, and the rounding matches sql/gold.sql.
RATE_ARITHMETIC = [
    ("ops_scorecard", "disagreement_rate", "disagreements", "comparable_tickets", 1, 4),
    ("ops_scorecard", "disagreement_rate_of_created", "disagreements", "tickets_created", 1, 4),
    ("sla_performance", "sla_coverage_pct", "tickets_with_active_sla", "tickets", 100, 1),
    ("sla_performance", "measurable_pct", "measurable_tickets", "tickets_with_active_sla", 100, 1),
    ("sla_performance", "breach_rate", "breach_count", "measurable_tickets", 1, 4),
    ("cost_by_building", "cost_coverage_pct", "tickets_with_cost", "ticket_count", 100, 1),
]


@pytest.mark.parametrize("view,required", sorted(REQUIRED_DENOMINATORS.items()))
def test_every_view_exposes_its_denominator_columns(conn, built, view, required):
    """THE HOUSE RULE, checked structurally."""
    assert required <= columns_of(conn, view)


@pytest.mark.parametrize(
    "view,rate,numerator,denominator,scale,places",
    RATE_ARITHMETIC,
    ids=[f"{v}.{r}" for v, r, *_ in RATE_ARITHMETIC],
)
def test_every_rate_has_a_real_denominator(
    conn, built, view, rate, numerator, denominator, scale, places
):
    """THE HOUSE RULE, checked arithmetically — the half that actually bites.

    A column named plausibly and sitting in the right place satisfies a column
    check. Only recomputing the rate from it proves it is the population the
    number was actually divided by.
    """
    mismatched = scalar(
        conn,
        f"SELECT count(*) FROM gold.{view} WHERE {denominator} > 0 "
        f"AND {rate} <> round({scale} * {numerator}::numeric / {denominator}, {places})",
    )
    assert mismatched == 0


@pytest.mark.parametrize(
    "view,rate,denominator",
    [(v, r, d) for v, r, _, d, _, _ in RATE_ARITHMETIC],
    ids=[f"{v}.{r}" for v, r, *_ in RATE_ARITHMETIC],
)
def test_an_empty_population_yields_null_not_zero(conn, built, view, rate, denominator):
    """0/0 must read as "we cannot say", never as a compliant-looking zero."""
    wrong = scalar(
        conn, f"SELECT count(*) FROM gold.{view} WHERE {denominator} = 0 AND {rate} IS NOT NULL"
    )
    assert wrong == 0


# --------------------------------------------------------------------------- #
# ops_scorecard — the two readings, published side by side
# --------------------------------------------------------------------------- #


def test_both_resolution_readings_are_published_and_differ(conn, built):
    """The most valuable output in the project: 3,292 against 4,678.

    If a future change collapses these into one number, the pipeline stops
    saying the one thing it exists to say.
    """
    by_status, by_evidence = _ints(
        conn, "SELECT sum(resolved_by_status), sum(resolved_by_evidence) FROM gold.ops_scorecard"
    )
    assert by_status == 3_292
    assert by_evidence == 4_678
    # Roughly a third apart, and the evidence reading is the larger one.
    assert by_evidence > by_status
    assert (by_evidence - by_status) / by_status > 0.30


def test_disagreement_rate_is_non_zero_and_reproduces_the_headline(conn, built):
    """43.8% is quoted in sql/silver.sql and tests/test_silver.py. Both rates the
    view publishes are checked here so neither can drift away from the repo.

      disagreement_rate            of the tickets where BOTH readings exist
      disagreement_rate_of_created of every ticket — the repo's 43.8% headline
    """
    disagreements, comparable, created = _ints(
        conn,
        "SELECT sum(disagreements), sum(comparable_tickets), sum(tickets_created) "
        "FROM gold.ops_scorecard",
    )

    assert disagreements == HEADLINE_DISAGREEMENTS
    assert disagreements > 0

    # The repo headline, recomputed from the view's own columns.
    assert disagreements / created == pytest.approx(0.438, abs=0.005)
    # The honest rate over the comparable population is materially higher, which
    # is exactly why both are published.
    assert disagreements / comparable == pytest.approx(0.518, abs=0.005)

    # And no cell publishes a rate of zero while carrying disagreements.
    assert scalar(
        conn,
        "SELECT count(*) FROM gold.ops_scorecard WHERE disagreements > 0 AND disagreement_rate = 0",
    ) == 0


def test_backlog_ships_with_its_unknown_count(conn, built):
    """open_backlog is a floor, not a number: 1,554 tickets have no note at all,
    so the true backlog lies in [open_backlog, open_backlog + backlog_unknown]."""
    backlog, unknown, created = _ints(
        conn,
        "SELECT sum(open_backlog), sum(backlog_unknown), sum(tickets_created) "
        "FROM gold.ops_scorecard",
    )
    assert backlog == 4_027
    assert unknown == 1_554
    assert backlog + unknown < created  # the rest are resolved by evidence


def test_the_month_grain_exists_and_is_a_date(conn, built):
    """Designed in for the 100x partition story, unused today. It still has to
    be correct now, or it will not be correct when something depends on it."""
    months = scalar(conn, "SELECT count(DISTINCT month) FROM gold.ops_scorecard")
    assert months == 19
    kind = scalar(
        conn,
        "SELECT data_type FROM information_schema.columns "
        "WHERE table_schema='gold' AND table_name='ops_scorecard' AND column_name='month'",
    )
    assert kind == "date"


# --------------------------------------------------------------------------- #
# sla_performance — honest about how little is measurable
# --------------------------------------------------------------------------- #


def test_measurable_pct_is_honest_about_how_few_rows_are_measurable(conn, built):
    """Only 2,056 of 10,259 tickets can be scored against an SLA at all.

    6,144 carry a target and 2,056 of those also have a usable duration, so
    measurable_pct is ~33% of the SLA population and ~20% of all tickets. A
    compliance number published without this is a number about 20% of the
    business wearing the costume of a number about all of it.
    """
    tickets, with_sla, measurable = _ints(
        conn,
        "SELECT sum(tickets), sum(tickets_with_active_sla), sum(measurable_tickets) "
        "FROM gold.sla_performance",
    )
    assert tickets == BUSINESS_ROWS
    assert with_sla == 6_144
    assert measurable == 2_056

    assert measurable / with_sla == pytest.approx(0.335, abs=0.005)
    assert measurable / tickets == pytest.approx(0.200, abs=0.005)

    # Every row carries it, and no row overstates coverage.
    assert scalar(
        conn,
        "SELECT count(*) FROM gold.sla_performance "
        "WHERE tickets_with_active_sla > 0 AND measurable_pct IS NULL",
    ) == 0
    assert scalar(conn, "SELECT max(measurable_pct) FROM gold.sla_performance") <= 100


def test_compliance_is_published_with_the_absolute_counts(conn, built):
    """8 met, 2,048 breached. The absolutes are on the row so nobody has to take
    a 99.6% breach rate on trust — the sample size is right there."""
    met, breached, measurable = _ints(
        conn,
        "SELECT sum(met_count), sum(breach_count), sum(measurable_tickets) "
        "FROM gold.sla_performance",
    )
    assert met == 8
    assert breached == 2_048
    # The identity that makes breach_rate's denominator provably correct.
    assert met + breached == measurable


def test_the_breach_rate_is_labelled_unreliable_where_it_is_unreliable(conn, built):
    """The self-documenting bit, and the reason the metric can be published.

    Median resolution is ~4,604 hours against a median 24-hour target — 192x
    over. That is not an operations finding, it is a finding about created_at
    and resolved_at, and the verdict travels with the row into any CSV export.
    """
    rows = fetch(
        conn,
        "SELECT count(*), count(*) FILTER (WHERE reliability LIKE 'UNRELIABLE%%'), "
        "       count(*) FILTER (WHERE reliability LIKE 'no measurable%%') "
        "FROM gold.sla_performance",
    )[0]
    total, unreliable, unmeasurable = rows
    assert total == 72
    # Every cell is either flagged unreliable or has nothing to measure. Not one
    # cell in this dataset carries an operationally meaningful breach rate.
    assert unreliable + unmeasurable == total
    assert unreliable == 66

    # No cell may be silent about it.
    assert scalar(
        conn, "SELECT count(*) FROM gold.sla_performance WHERE coalesce(reliability, '') = ''"
    ) == 0


def test_the_distribution_is_published_beside_the_target(conn, built):
    """median/p90 resolution next to median_sla_hours: side by side they explain
    the breach rate, which a bare '0.4% compliance' does not."""
    assert {"median_resolution_hours", "p90_resolution_hours", "median_sla_hours",
            "resolution_vs_target"} <= columns_of(conn, "sla_performance")

    worst = scalar(
        conn,
        "SELECT max(resolution_vs_target) FROM gold.sla_performance "
        "WHERE measurable_tickets > 0",
    )
    assert worst > 10  # the threshold the reliability verdict trips on

    # p90 is never below the median — a sanity check on the FILTER placement in
    # the ordered-set aggregates, which is easy to get subtly wrong.
    assert scalar(
        conn,
        "SELECT count(*) FROM gold.sla_performance "
        "WHERE p90_resolution_hours < median_resolution_hours",
    ) == 0


# --------------------------------------------------------------------------- #
# cost_by_building
# --------------------------------------------------------------------------- #


def test_cost_coverage_is_published_on_every_row(conn, built):
    """~63%. total_cost is the spend on the tickets that HAVE a cost, and the
    view has to say so on every row or it will be read as the site's budget."""
    tickets, with_cost, total = fetch(
        conn,
        "SELECT sum(ticket_count), sum(tickets_with_cost), sum(total_cost) "
        "FROM gold.cost_by_building",
    )[0]
    tickets, with_cost, total = int(tickets), int(with_cost), float(total)
    assert tickets == BUSINESS_ROWS
    assert with_cost == 6_452
    assert with_cost / tickets == pytest.approx(0.629, abs=0.005)
    assert total == pytest.approx(38_365_957.76, abs=0.01)

    assert scalar(
        conn, "SELECT count(*) FROM gold.cost_by_building WHERE cost_coverage_pct IS NULL"
    ) == 0


def test_missing_cost_is_not_counted_as_zero(conn, built):
    """3,828 sentinel costs are NULL, not 0. Only the 295 genuine zeros silver
    deliberately kept are counted as zero, and they are surfaced separately."""
    assert scalar(conn, "SELECT sum(zero_cost_tickets) FROM gold.cost_by_building") == 295
    # If NULLs were being read as zeros, tickets_with_cost would equal ticket_count.
    assert scalar(
        conn, "SELECT count(*) FROM gold.cost_by_building WHERE tickets_with_cost > ticket_count"
    ) == 0


def test_median_cost_is_null_where_no_cost_is_known(conn, built):
    """NULL, not 0. A building whose costs were never recorded has an unknown
    median, and printing 0 would put it at the top of a cheapest-sites chart."""
    wrong = scalar(
        conn,
        "SELECT count(*) FROM gold.cost_by_building "
        "WHERE tickets_with_cost = 0 AND median_cost IS NOT NULL",
    )
    assert wrong == 0


# --------------------------------------------------------------------------- #
# Idempotency and run logging
# --------------------------------------------------------------------------- #


def snapshot(conn):
    """Every row of every gold view, deterministically ordered."""
    out = {}
    for view in sorted(gold.GOLD_VIEWS):
        out[view] = fetch(conn, f"SELECT * FROM gold.{view} ORDER BY 1, 2, 3")
    return out


def test_rebuilding_gold_produces_identical_output(conn, built):
    """Gold is a pure function of silver, so a second build must change nothing.

    Compares every value of every row, not just the counts: a re-applied view
    definition that silently changed a rounding or a filter would keep the row
    count identical and the numbers wrong.
    """
    before = snapshot(conn)
    again = gold.build(conn)
    after = snapshot(conn)

    assert after == before
    assert again.view_rows == built.view_rows
    assert again.rows_in == built.rows_in == BUSINESS_ROWS


def test_the_coverage_check_actually_fails_when_coverage_breaks(conn, built, monkeypatch):
    """The verification has teeth, proved by breaking it.

    A guard nobody has watched fail is a guard nobody knows is wired up.
    """
    monkeypatch.setattr(gold, "business_row_count", lambda _conn: BUSINESS_ROWS + 1)
    with pytest.raises(AssertionError, match="COVERAGE VIOLATION"):
        gold.verify(conn)


def test_the_empty_view_check_actually_fails_when_a_view_is_empty(conn, built, monkeypatch):
    monkeypatch.setattr(gold, "view_row_count", lambda _conn, _view: 0)
    with pytest.raises(AssertionError, match="returned 0 rows"):
        gold.verify(conn)


def test_the_gold_run_was_logged(conn, built):
    status, rows_in, rows_out = fetch(
        conn,
        "SELECT status, rows_in, rows_out FROM public.pipeline_runs "
        "WHERE stage='gold' ORDER BY run_id DESC LIMIT 1",
    )[0]
    assert status == "ok"
    assert rows_in == BUSINESS_ROWS
    assert rows_out == sum(built.view_rows.values())


# --------------------------------------------------------------------------- #
# gold.pipeline_health — the run log as a dashboard
# --------------------------------------------------------------------------- #

# The coverage analogue for a view whose population is runs rather than tickets:
# a duration percentile's denominator is how many runs it was computed over, and
# a failure rate's is how many runs were in the window at all. Both must be on
# the row, ahead of the numbers that divide by them.
HEALTH_DENOMINATORS = {
    "window_runs",  # the declared window, so "recently" has a definition
    "runs_in_window",  # denominator for failure_rate
    "runs_measured",  # denominator for p50 / p90 / max
    "measured_coverage_pct",  # the gap between the two, made a number
}


def test_the_health_view_is_not_a_business_view_and_verify_still_passes(conn, built):
    """THE TRAP THIS VIEW EXISTS TO WALK INTO, pinned so the next person cannot.

    `GOLD_VIEWS` drives `gold.verify`, which asserts each named view accounts for
    exactly the non-test silver population. pipeline_health has no such
    denominator — its population is runs — so adding it there would demand a
    ticket count from a table of run durations and fail every build. This test
    fails the moment somebody does it, and says why in its own name.
    """
    assert "pipeline_health" not in gold.GOLD_VIEWS

    # The view really is there...
    assert scalar(conn, "SELECT count(*) FROM gold.pipeline_health") > 0
    # ...and verify() is untroubled by it, which is the whole assertion.
    view_rows, covered = gold.verify(conn)
    assert set(view_rows) == set(gold.GOLD_VIEWS)
    assert set(covered.values()) == {BUSINESS_ROWS}

    # The guard in view_row_count refuses it by name, so no generic loop can
    # wander into it by accident either.
    with pytest.raises(KeyError, match="pipeline_health"):
        gold.view_row_count(conn, "pipeline_health")


def test_pipeline_health_returns_one_row_per_stage_the_run_log_knows_about(conn, built):
    """A row per stage, derived from the table rather than from a hardcoded list.

    Compared against `SELECT DISTINCT stage` and NOT against run.STAGES on
    purpose: the stage list grows, and a health view that had to be edited to
    notice a new stage would be silently blind on exactly the run where a new
    stage first appeared.
    """
    stages_in_log = {r[0] for r in fetch(conn, "SELECT DISTINCT stage FROM public.pipeline_runs")}
    stages_in_view = {r[0] for r in fetch(conn, "SELECT stage FROM gold.pipeline_health")}
    assert stages_in_view == stages_in_log
    assert {"bronze", "silver", "gold"} <= stages_in_view
    # One row per stage, not one per run.
    assert scalar(conn, "SELECT count(*) FROM gold.pipeline_health") == len(stages_in_log)


def test_a_stage_nobody_has_named_appears_on_its_own(conn, built):
    """The fourth-stage case, made concrete. Nothing in the view names a stage,
    so a stage that first writes to pipeline_runs tomorrow shows up tomorrow,
    with no DDL and no edit to this file."""
    with synthetic_runs(conn, "new_stage"):
        record_run(conn, "a_stage_that_did_not_exist", rows_in=7, rows_out=7)
        row = fetch(
            conn,
            "SELECT runs_in_window, last_rows_out, rows_out_delta, previous_ok_rows_out "
            "FROM gold.pipeline_health WHERE stage = 'a_stage_that_did_not_exist'",
        )
    assert len(row) == 1
    runs, rows_out, delta, previous = row[0]
    assert (runs, rows_out) == (1, 7)
    # NULL, not 0. A first run has not "changed by zero rows" — there is nothing
    # for it to have changed from, and a 0 here would read as a stable pipeline
    # on a database where nothing has ever run twice.
    assert delta is None
    assert previous is None


def test_the_health_view_carries_the_run_counts_its_numbers_were_computed_over(conn, built):
    """THE HOUSE RULE, translated for a view whose population is runs.

    A p90 over three runs is not a p90, and this view has to say so on the row
    rather than in a README. runs_measured is the percentile denominator,
    runs_in_window is the failure rate's, and measured_coverage_pct is the gap
    between them so nobody has to subtract.
    """
    assert columns_of(conn, "pipeline_health") >= HEALTH_DENOMINATORS

    bad = scalar(
        conn,
        "SELECT count(*) FROM gold.pipeline_health "
        "WHERE runs_measured > runs_in_window "
        "   OR runs_in_window > window_runs "
        "   OR measured_coverage_pct <> round(100.0 * runs_measured / runs_in_window, 1)",
    )
    assert bad == 0

    # No stage may publish a duration without saying how many runs produced it.
    assert scalar(
        conn,
        "SELECT count(*) FROM gold.pipeline_health "
        "WHERE p90_duration_seconds IS NOT NULL AND runs_measured = 0",
    ) == 0

    # And the caveat travels with the row, as it does in sla_performance.
    assert scalar(
        conn, "SELECT count(*) FROM gold.pipeline_health WHERE coalesce(reliability, '') = ''"
    ) == 0
    assert scalar(
        conn,
        "SELECT count(*) FROM gold.pipeline_health "
        "WHERE runs_measured BETWEEN 1 AND 11 AND reliability NOT LIKE 'p90 over%%'",
    ) == 0


def test_the_failure_rate_divides_by_the_runs_in_the_window(conn, built):
    """Checked arithmetically, like every other rate in this file: a denominator
    column that sits next to a rate it does not actually divide by satisfies a
    column check and misleads every reader."""
    mismatched = scalar(
        conn,
        "SELECT count(*) FROM gold.pipeline_health WHERE runs_in_window > 0 "
        "AND failure_rate <> round(failures_in_window::numeric / runs_in_window, 4)",
    )
    assert mismatched == 0


def test_pipeline_health_survives_a_failed_run_and_reports_it(conn, built):
    """A health view whose first job is to say "the last attempt failed" must not
    itself break when one has.

    Three things are asserted together because each alone would pass while the
    view was wrong: the row still exists, last_status shows the failure rather
    than skipping back to the last good run, and rows_out_delta is still computed
    between the last two SUCCESSFUL runs — a delta taken against the failure
    would read as "rows_out fell to NULL", which is a fact about the failure and
    not about the data.
    """
    window, before_runs, before_failures, before_delta = fetch(
        conn,
        "SELECT window_runs, runs_in_window, failures_in_window, rows_out_delta "
        "FROM gold.pipeline_health WHERE stage = 'silver'",
    )[0]

    with synthetic_runs(conn, "failed_run"):
        record_run(conn, "silver", status="failed")
        row = fetch(
            conn,
            "SELECT last_status, last_rows_out, runs_in_window, failures_in_window, "
            "       failure_rate, rows_out_delta, runs_measured, in_flight_in_window "
            "FROM gold.pipeline_health WHERE stage = 'silver'",
        )
        every_stage = scalar(conn, "SELECT count(*) FROM gold.pipeline_health")
        # What the run log itself says, over the same window the view declares.
        expected_failures = scalar(
            conn,
            "SELECT count(*) FILTER (WHERE status = 'failed') FROM ("
            "  SELECT status FROM public.pipeline_runs WHERE stage = 'silver'"
            f"  ORDER BY run_id DESC LIMIT {window}"
            ") recent",
        )

    assert len(row) == 1
    status, rows_out, runs, failures, rate, delta, measured, in_flight = row[0]
    assert every_stage >= 3, "the view must still return a row for every stage"
    assert status == "failed"
    assert rows_out is None  # a failed run wrote no rows and does not pretend to

    # NOT `before_failures + 1`. That held while the window had room and became
    # flaky the moment two new test modules started running silver often enough to
    # saturate it: at 20 runs, adding a failure EVICTS the oldest, and if that was
    # also a failure the count is unchanged. The view was right and the assertion
    # was wrong. Comparing against the run log directly is both robust and
    # stronger — it checks the view agrees with its own source rather than with a
    # guess about arithmetic.
    assert failures == expected_failures, (
        f"the view counts {failures} failures in the window; the run log has "
        f"{expected_failures} among the last {window} silver runs"
    )
    assert float(rate) > 0
    # min(), because the window is a window: once `window_runs` runs have been
    # recorded, a new one evicts the oldest rather than widening the denominator.
    # That is the property that keeps failure_rate a rate about "recently".
    assert runs == min(before_runs + 1, window)
    # The delta still describes the data, not the failure.
    assert delta == before_delta
    # The failed run is in the failure rate's denominator and out of the
    # percentiles': "how long does this stage take" is about runs that did work.
    assert measured == runs - failures - in_flight


def test_an_in_flight_run_is_counted_but_not_measured(conn, built):
    """The other half of the two denominators, and the direction they must round.

    A running row has no duration yet. It counts toward runs_in_window — leaving
    it out would quietly make the failure rate look better than it is, which is
    the one direction a health metric must never round — and it stays out of
    runs_measured, because a duration that grows every time you SELECT is not an
    observation.
    """
    window, before_runs, before_measured = fetch(
        conn,
        "SELECT window_runs, runs_in_window, runs_measured "
        "FROM gold.pipeline_health WHERE stage = 'gold'",
    )[0]

    with synthetic_runs(conn, "in_flight"):
        record_run(conn, "gold", status="running")
        row = fetch(
            conn,
            "SELECT runs_in_window, runs_measured, in_flight_in_window, last_status, "
            "       last_duration_seconds, measured_coverage_pct "
            "FROM gold.pipeline_health WHERE stage = 'gold'",
        )[0]

    runs, measured, in_flight, status, duration, coverage_pct = row
    assert runs == min(before_runs + 1, window)
    # The in-flight run displaced a measured one if the window was already full,
    # so this is <=, never >: what matters is that the running row itself was
    # never counted as measured.
    assert measured <= before_measured
    assert in_flight == 1
    assert status == "running"
    assert duration is None
    assert float(coverage_pct) < 100.0


def test_the_rows_out_delta_moves_when_a_successful_run_writes_a_different_count(conn, built):
    """The column the review asked for, proved to be a delta and not a constant."""
    with synthetic_runs(conn, "delta"):
        record_run(conn, "silver", rows_in=ALL_SILVER_ROWS, rows_out=ALL_SILVER_ROWS)
        record_run(conn, "silver", rows_in=ALL_SILVER_ROWS, rows_out=ALL_SILVER_ROWS - 40)
        delta, previous, last = fetch(
            conn,
            "SELECT rows_out_delta, previous_ok_rows_out, last_rows_out "
            "FROM gold.pipeline_health WHERE stage = 'silver'",
        )[0]

    assert (previous, last) == (ALL_SILVER_ROWS, ALL_SILVER_ROWS - 40)
    assert delta == -40


def test_the_health_view_reads_the_run_log_and_never_the_tickets(conn, built):
    """Why it is allowed to live in `gold` at all.

    sql/schema.sql keeps run telemetry in `public` "so nobody accidentally joins
    run telemetry into a business query". The boundary that protects is the JOIN —
    a query mixing ticket counts with run durations produces a number meaning
    neither. This view depends on pipeline_runs and on nothing else, which is what
    makes it safe to hand an analyst alongside the business views.
    """
    dependencies = {
        r[0]
        for r in fetch(
            conn,
            """
            SELECT DISTINCT source.relname
            FROM pg_depend d
            JOIN pg_rewrite rw ON rw.oid = d.objid
            JOIN pg_class v    ON v.oid = rw.ev_class
            JOIN pg_class source ON source.oid = d.refobjid
            WHERE v.relname = 'pipeline_health'
              AND v.relnamespace = 'gold'::regnamespace
              AND d.classid = 'pg_rewrite'::regclass
              AND source.oid <> v.oid
            """,
        )
    }
    assert dependencies == {"pipeline_runs"}


def test_the_health_view_surfaces_silvers_drift_verdict(conn, built):
    """The tie between the two halves of this feature: silver writes its
    flag-drift verdict into pipeline_runs.detail precisely so that it survives
    the log stream, and last_detail is where somebody reads it back."""
    assert "last_detail" in columns_of(conn, "pipeline_health")

    # last_detail is the LAST run's detail, whatever happened to it — which on a
    # database where a failure test ran most recently is the failure message, and
    # that is the correct answer rather than a broken one.
    assert scalar(
        conn, "SELECT last_detail FROM gold.pipeline_health WHERE stage = 'silver'"
    ) == scalar(
        conn,
        "SELECT detail FROM public.pipeline_runs WHERE stage='silver' "
        "ORDER BY run_id DESC LIMIT 1",
    )

    # And the verdict really is in the run log, on the last load that landed.
    loaded_detail = scalar(
        conn,
        "SELECT detail FROM public.pipeline_runs WHERE stage='silver' AND status='ok' "
        "ORDER BY run_id DESC LIMIT 1",
    )
    assert "drift=" in loaded_detail or "DRIFT=" in loaded_detail


def test_the_health_view_renders_as_a_table_and_shows_absent_numbers_as_gaps(conn, built):
    """A view nobody has a command for is still a table somebody might query.

    The gap matters more than the layout: rows_out_delta is NULL on a stage's
    first run, and printing 0 there would read as "the pipeline is stable" rather
    than "there is nothing to compare against yet" — the one thing this whole
    feature is careful about, carried all the way to the terminal.
    """
    text = gold.render_health(conn)
    assert "PIPELINE HEALTH" in text
    for stage in ("bronze", "silver", "gold"):
        assert stage in text

    # The stage name must be one NOTHING ELSE IN THE SUITE EVER WRITES, and that is
    # a real constraint rather than tidiness. `record_run` below is rolled back with
    # the savepoint, but `db.run_stage` COMMITS — that is the behaviour it exists to
    # provide — so any test using it leaves permanent rows in public.pipeline_runs.
    # tests/test_bronze.py runs two such stages under the name 'probe', and they
    # accumulate across every suite run on a persistent database. This assertion
    # was written against 'probe' and passed only while test_gold.py was run on its
    # own: under the full suite the window had silently filled with a dozen
    # committed neighbours and `runs` read 20 — the window cap — instead of 1.
    # Also <= 11 characters, so it still fits the renderer's 12-wide stage column
    # and leaves a space before `last`. The real stages are all shorter than that
    # (`column_tags`, the longest, is exactly 11), so this is a constraint on the
    # test's choice of name and not a defect in the renderer.
    stage = "healthprobe"
    with synthetic_runs(conn, "render"):
        record_run(conn, stage, rows_in=1, rows_out=1)
        fresh = gold.render_health(conn)

    line = next(row for row in fresh.splitlines() if row.startswith(f"  {stage}"))
    # stage, last, runs, fail, rate, rows out, delta, p50, p90
    assert line.split() == [stage, "ok", "1", "0", "0.0000", "1", "-", "1.00", "1.00"]


@pytest.mark.integration
def test_an_empty_population_produces_empty_views_rather_than_a_failed_verify(conn):
    """A delivery of only test rows is arithmetic, not a broken view.

    verify() raises when a view returns 0 rows, because an empty view over a real
    population is a lost join and looks exactly like a quiet week. But over an
    EMPTY population it is correct: nothing to group. Without the `expected > 0`
    clause the pipeline could not process an empty delivery at all -- it aborted
    claiming the views were broken while its own message reported 0 non-test rows,
    the guard contradicting itself in one sentence. Found by fuzzing.
    """
    with synthetic_runs(conn, "empty_pop"):
        with conn.cursor() as cur:
            cur.execute("UPDATE silver.tickets SET is_test_row = TRUE")
        assert gold.business_row_count(conn) == 0

        view_rows, covered = gold.verify(conn)
        assert set(view_rows) == set(gold.GOLD_VIEWS)
        assert all(n == 0 for n in view_rows.values()), view_rows
        assert all(n == 0 for n in covered.values()), covered
