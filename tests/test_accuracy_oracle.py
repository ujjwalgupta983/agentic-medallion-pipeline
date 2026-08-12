"""Accuracy, not regression: a delivery whose correct answer is known by construction.

WHY THIS FILE EXISTS. Almost every other number this suite asserts came OUT of the
pipeline — 4,678 resolved, 8,161 flagged, 4,505 disagreements. Those are regression
tests: they prove the pipeline still does what it did, and they would have gone
green forever over a rule that was wrong from the first commit, because the pinned
number already contained the mistake. It is the same circularity docs/REVIEW.md
admits about the eval harness, whose golden set is the agent's own output.

So this delivery is GENERATED, and the expected values below are arithmetic done
here rather than by calling transform.py. Computing an expectation from the code
under test makes a test agree with itself.

IT PAID FOR ITSELF IMMEDIATELY. classify_resolution used to return True for any
note it did not recognise, so a technician writing "Pending vendor" had the ticket
counted as RESOLVED — silently inflating the one number this pipeline exists to
publish honestly. No regression test could have found it: the bug predated every
pinned figure. Only asking "what SHOULD this be?" from outside the code exposed it.

Each row carries exactly ONE injected defect so every count is unambiguous.
"""

from __future__ import annotations

import csv

import pytest

from pipeline import bronze, gold, run, silver
from pipeline.config import SOURCE_COLUMNS

integration = pytest.mark.integration

# Taken from the committed seed, so the MAPPING is exercised rather than bypassed:
# these must arrive in silver as the canonical, not as themselves.
CATEGORY_RAW, CATEGORY_CANON = "A/C", "HVAC"
BUILDING = "HQ Floor 1"

# Cohort sizes. Distinct primes so a mismatch names the cohort by arithmetic:
# a wrong total can only be assembled one way out of these.
CLEAN = 100
ZERO_COST = 5
PRIORITY_BAD = 11
BUILDING_BAD = 13
INVERTED = 17
SLA_SENTINEL = 19
DUP_CLAIM = 23
UNKNOWN_NOTE = 29
TEST_ROWS = 31
COST_SENTINELS = ("N/A", "TBD", "error", "NULL", "", "-1", "-999")


class Truth:
    """What the file contains, counted as it is written — never read back."""

    def __init__(self) -> None:
        self.rows: list[dict[str, str]] = []
        self.n = 0
        self.flags: dict[str, int] = {}
        self.test_rows = 0
        self.cost_sum = 0.0
        self.cost_rows = 0
        self.zero_cost = 0
        self.resolved = 0
        self.sla_met = 0

    def add(
        self,
        *,
        flag: str | None = None,
        is_test: bool = False,
        amount: float | None = None,
        zero_cost: bool = False,
        resolved: bool = False,
        sla_ok: bool = False,
        **over: str,
    ) -> None:
        self.n += 1
        if flag:
            self.flags[flag] = self.flags.get(flag, 0) + 1
        if is_test:
            self.test_rows += 1
        else:
            if amount is not None:
                self.cost_sum += amount
                self.cost_rows += 1
            if zero_cost:
                self.zero_cost += 1
            if resolved:
                self.resolved += 1
            if sla_ok:
                self.sla_met += 1
        row = {
            "ticket_id": f"T{self.n:05d}",
            "created_at": "2025-01-01 10:00:00",
            "resolved_at": "2025-01-01 12:00:00",  # 2h, inside a 4h SLA
            "category": CATEGORY_RAW,
            "priority": "high",
            "status": "Resolved",
            "building": BUILDING,
            "description": "a description",
            "submitted_by": "A. Person",
            "assigned_to": "NetOps",
            "resolution_notes": "Resolved. Root cause: normal wear.",
            "cost": "100.00",
            "sla_hours": "4",
        }
        row.update(over)
        self.rows.append(row)

    @property
    def business(self) -> int:
        return self.n - self.test_rows


def _cohorts() -> list[tuple[int, dict[str, object]]]:
    """Every cohort, with what the DOCUMENTED behaviour says must happen to it.

    A table rather than a sequence of loops because the complexity gate this repo
    now enforces caught the loop version at 11 > 10 -- and the table is the better
    shape anyway: a reader sees all ten cohorts and their expectations at once.
    """
    clean: dict[str, object] = {"amount": 100.00, "resolved": True, "sla_ok": True}
    return [
        (CLEAN, clean),
        # Disguised nulls: flagged, cost NULL, and THE ROW SURVIVES in ticket_count.
        *[
            (1, {**clean, "amount": None, "flag": "cost_invalid", "cost": text})
            for text in COST_SENTINELS
        ],
        # Zero survives: a job that cost nothing is surprising, not impossible.
        (ZERO_COST, {**clean, "amount": 0.0, "zero_cost": True, "cost": "0"}),
        (PRIORITY_BAD, {**clean, "flag": "priority_unmapped", "priority": "zzz"}),
        (BUILDING_BAD, {**clean, "flag": "building_unknown", "building": "???"}),
        # Resolved BEFORE created: duration nulled, both timestamps kept, never
        # swapped -- so sla_met cannot be True for these.
        (
            INVERTED,
            {
                "amount": 100.00,
                "resolved": True,
                "flag": "negative_duration",
                "created_at": "2025-01-02 10:00:00",
                "resolved_at": "2025-01-01 10:00:00",
            },
        ),
        # 999 means "no SLA applies": NULL + flag, so sla_met is NULL, not False.
        (
            SLA_SENTINEL,
            {"amount": 100.00, "resolved": True, "flag": "sla_invalid", "sla_hours": "999"},
        ),
        # A duplicate claim is NOT a resolution -- but it still met its SLA, because
        # sla_met asks only whether the duration beat the target.
        *[
            (
                1,
                {
                    "amount": 100.00,
                    "sla_ok": True,
                    "flag": "unverified_dup_claim",
                    "resolution_notes": f"Duplicate of ticket #{i + 1}. Closing.",
                },
            )
            for i in range(DUP_CLAIM)
        ],
        # The cohort that found the bug: a note saying the work is unfinished, in
        # words neither vocabulary knows. is_resolved must be NULL and the row flagged.
        (
            UNKNOWN_NOTE,
            {
                "amount": 100.00,
                "sla_ok": True,
                "flag": "resolution_note_unrecognised",
                "resolution_notes": "Escalated to vendor. Awaiting parts.",
            },
        ),
        (TEST_ROWS, {"is_test": True, "category": "DELETE ME"}),
    ]


def build() -> Truth:
    t = Truth()
    for count, spec in _cohorts():
        for _ in range(count):
            t.add(**spec)  # type: ignore[arg-type]
    return t


@pytest.fixture(scope="module")
def oracle(conn, tmp_path_factory):
    """Land the generated delivery, then put the canonical one back.

    Same shape as tests/test_hostile_inputs.py, including the closing rollback:
    the restore's own counts are reads, and leaving that transaction open fails
    every later test through conftest.end_transaction.
    """
    truth = build()
    path = tmp_path_factory.mktemp("oracle") / "oracle.csv"
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(SOURCE_COLUMNS))
        writer.writeheader()
        writer.writerows(truth.rows)

    original = bronze.DATA_FILE
    bronze.DATA_FILE = path
    with conn.cursor() as cur:
        cur.execute("TRUNCATE bronze.raw_tickets CASCADE")
    conn.commit()
    report = run.run_pipeline(conn, run.DEFAULT_STAGES)
    assert report.ok, report.error

    yield conn, truth

    bronze.DATA_FILE = original
    with conn.cursor() as cur:
        cur.execute("TRUNCATE bronze.raw_tickets CASCADE")
    conn.commit()
    run.run_pipeline(conn, run.DEFAULT_STAGES)
    assert silver.count(conn) == bronze.count(conn) > 0, "failed to restore the delivery"
    conn.rollback()


def scalar(conn, sql: str):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()[0]


# --------------------------------------------------------------------------- #
# Population
# --------------------------------------------------------------------------- #


@integration
def test_every_row_lands_and_the_grain_holds(oracle):
    conn, t = oracle
    assert bronze.count(conn) == t.n
    assert silver.count(conn) == t.n


@integration
def test_gold_excludes_exactly_the_test_rows_and_nothing_else(oracle):
    conn, t = oracle
    assert scalar(conn, "SELECT count(*) FROM silver.tickets WHERE is_test_row") == t.test_rows
    assert gold.business_row_count(conn) == t.business


# --------------------------------------------------------------------------- #
# Flags — each cohort's size, exactly
# --------------------------------------------------------------------------- #


@integration
def test_each_flag_fires_on_exactly_the_cohort_it_was_injected_into(oracle):
    conn, t = oracle
    with conn.cursor() as cur:
        cur.execute(
            "SELECT flag, rows_flagged FROM public.pipeline_run_flags "
            "WHERE run_id = (SELECT max(run_id) FROM public.pipeline_run_flags)"
        )
        recorded = dict(cur.fetchall())
    for flag, expected in sorted(t.flags.items()):
        assert recorded.get(flag, 0) == expected, f"{flag}: {recorded.get(flag, 0)} != {expected}"


@integration
def test_no_flag_fires_on_a_cohort_that_was_not_given_that_defect(oracle):
    """The other half of the previous test: over-flagging is as wrong as under."""
    conn, t = oracle
    with conn.cursor() as cur:
        cur.execute(
            "SELECT flag, rows_flagged FROM public.pipeline_run_flags "
            "WHERE run_id = (SELECT max(run_id) FROM public.pipeline_run_flags)"
        )
        recorded = dict(cur.fetchall())
    # Every row carries a mappable category and a parseable date, so these must be 0.
    for quiet in ("category_unmapped", "created_at_unparsed", "resolved_at_unparsed",
                  "ambiguous_date", "category_swap_repaired"):
        assert recorded.get(quiet, 0) == 0, f"{quiet} fired on {recorded[quiet]} rows"
    assert sum(recorded.values()) == sum(t.flags.values()), "a flag fired that was not injected"


# --------------------------------------------------------------------------- #
# The mappings actually happened
# --------------------------------------------------------------------------- #


@integration
def test_the_category_seed_is_applied_rather_than_passed_through(oracle):
    conn, t = oracle
    assert scalar(
        conn, f"SELECT count(*) FROM silver.tickets WHERE category = '{CATEGORY_CANON}'"
    ) == t.business
    assert scalar(
        conn, f"SELECT count(*) FROM silver.tickets WHERE category = '{CATEGORY_RAW}'"
    ) == 0


@integration
def test_priority_and_building_normalise_to_their_canonical_forms(oracle):
    conn, t = oracle
    assert scalar(conn, "SELECT count(*) FROM silver.tickets WHERE priority = 'HIGH'") == (
        t.n - t.flags["priority_unmapped"]
    )
    assert scalar(conn, "SELECT count(*) FROM silver.tickets WHERE building = 'UNKNOWN'") == (
        t.flags["building_unknown"]
    )


# --------------------------------------------------------------------------- #
# Derived fields
# --------------------------------------------------------------------------- #


@integration
def test_an_unrecognised_note_is_not_counted_as_resolved(oracle):
    """THE BUG THIS FILE FOUND. It used to be counted as resolved."""
    conn, t = oracle
    assert scalar(
        conn, "SELECT count(*) FROM silver.tickets WHERE is_resolved AND NOT is_test_row"
    ) == t.resolved
    assert scalar(
        conn,
        "SELECT count(*) FROM silver.tickets WHERE is_resolved IS NULL "
        "AND quality_flags LIKE '%resolution_note_unrecognised%'",
    ) == t.flags["resolution_note_unrecognised"]


@integration
def test_an_inverted_pair_nulls_the_duration_and_keeps_both_timestamps(oracle):
    conn, t = oracle
    assert scalar(
        conn,
        "SELECT count(*) FROM silver.tickets "
        "WHERE resolution_hours IS NULL AND NOT is_test_row",
    ) == t.flags["negative_duration"]
    assert scalar(
        conn,
        "SELECT count(*) FROM silver.tickets WHERE created_at IS NOT NULL "
        "AND resolved_at IS NOT NULL AND resolution_hours IS NULL",
    ) == t.flags["negative_duration"], "a timestamp was dropped instead of the duration"


@integration
def test_sla_met_is_true_only_where_a_real_duration_beat_a_real_target(oracle):
    conn, t = oracle
    assert scalar(
        conn, "SELECT count(*) FROM silver.tickets WHERE sla_met AND NOT is_test_row"
    ) == t.sla_met
    # 999 is "no SLA applies", so the answer is NULL — neither met nor breached.
    assert scalar(
        conn, "SELECT count(*) FROM silver.tickets WHERE sla_hours IS NULL AND NOT is_test_row"
    ) == t.flags["sla_invalid"]


# --------------------------------------------------------------------------- #
# Gold arithmetic, against sums computed here
# --------------------------------------------------------------------------- #


@integration
def test_gold_sums_the_costs_this_file_actually_contains(oracle):
    conn, t = oracle
    total, with_cost, zero, tickets = (
        scalar(conn, f"SELECT COALESCE(sum({col}), 0) FROM gold.cost_by_building")
        for col in ("total_cost", "tickets_with_cost", "zero_cost_tickets", "ticket_count")
    )
    assert float(total) == round(t.cost_sum, 2)
    assert with_cost == t.cost_rows
    assert zero == t.zero_cost
    assert tickets == t.business


@integration
def test_every_view_still_accounts_for_the_whole_population(oracle):
    conn, t = oracle
    _, covered = gold.verify(conn)
    assert set(covered) == set(gold.GOLD_VIEWS)
    for view, accounted in covered.items():
        assert accounted == t.business, f"gold.{view} covers {accounted}, not {t.business}"
