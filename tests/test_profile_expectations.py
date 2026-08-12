"""The numbers our comments quote, asserted against the data they describe.

Roughly forty comments in this repo cite an exact count, percentage or threshold
measured from one delivery of `data/raw_tickets.csv` — "4,505 rows", "43.8%",
"1,866 invert", "the longest legitimate category is 19 characters". Every one of
them is load-bearing prose: they are the evidence for a constant, a rule order,
or a decision not to use an agent. They are also the part of the codebase with
no test behind it. The moment a second file lands, or a rule quietly changes
which rows it selects, those sentences stop being true and *nothing fails*. A
comment that is confidently wrong is worse than no comment, because a reader
spends their afternoon reconciling code against a number that was retired six
months ago.

The repo already solved this once, in one place. `transform.MIN_CREATED_AT_PARSED
= 10_200` is a measurement that lives in code and fails loudly when it stops
holding: the parse rate is the number that collapses silently when a dependency
changes how it reads a string, so it was given a floor instead of a sentence.
This file is that idea generalised — the load-bearing measurements moved out of
prose and into assertions, so a stale comment becomes a red test rather than a
plausible lie.

WHAT TO DO WHEN ONE OF THESE GOES RED. Not "update the test". The test and the
comment are one artefact split across two files, and changing only the assertion
restores green while leaving the lie in place, which is the exact failure this
file exists to prevent. Read the message — every assertion below names the file
and the phrase it is protecting — open that comment, decide whether the *reason*
it gives still holds now that the number has moved, and change both together. If
the reason no longer holds, the fix is usually in the source, not here.

WHAT IS NOT HERE, AND WHY. Three kinds of cited number are deliberately left
alone. Numbers already asserted elsewhere against the live table — silver's
3,828 NULL costs, gold's 4,505 disagreements and 2,056 measurable tickets, the
501 unix epochs, the eval harness's 4/4 and 26/27 confidence split — are pinned
in tests/test_silver.py, tests/test_gold.py, tests/test_transform.py and
tests/test_evaluate.py; duplicating them here would create two places to update
and a second chance to get it wrong. Wall-clock measurements — bronze's "median
0.47s -> 0.58s", the Makefile's ruff/mypy timings — describe one machine on one
afternoon and would only ever measure CI's noise. And self-referential counts —
conftest's "127 of the 133 integration tests", the README's "423 unit tests" —
move every time anyone adds a test, so a pin on them is a chore, not a guard.

Sixteen of the eighteen tests carry their own `integration` mark rather than the
module-level `pytestmark` that tests/test_silver.py and tests/test_gold.py use,
because the other two read only committed artefacts under `agent_output/` and
`seeds/` and have no database in them at all. A module-level mark would deselect
those two from `make test`, the suite most likely to run, for a dependency they
do not have. Collapse to `pytestmark` the day every test in the file needs
Postgres.
"""

from __future__ import annotations

import csv
import json
from collections import Counter

import pytest

from analysis.duplicates import NEAR_GAP
from pipeline import transform as tf
from pipeline.agents import llm
from pipeline.agents import profile as dq
from pipeline.config import DATA_FILE, EXPECTED_ROWS, ROOT, SOURCE_COLUMNS

AGENT_OUTPUT = ROOT / "agent_output"
SEED_FILE = ROOT / "seeds" / "category_map.csv"


def swap_repaired_category(alias=""):
    """The `category` value silver actually classifies, i.e. after the swap repair.

    Built from the constants rather than from a literal 28 and 19 so that moving a
    threshold moves this SQL with it — a hand-copied number here would be the same
    failure mode the file exists to catch, one directory further in. `alias` is
    the table qualifier, needed in the joins where both bronze and silver expose a
    `category`.
    """
    at = f"{alias}." if alias else ""
    return (
        f"CASE WHEN length({at}category) > {tf._MAX_CATEGORY_LEN} "
        f"AND length({at}description) <= {tf._MAX_SWAPPED_DESCRIPTION_LEN} "
        f"THEN {at}description ELSE {at}category END"
    )


def scalar(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchone()[0]


def one_row(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchone()


def artefact(name):
    """One of the committed agent artefacts, as a dict.

    Read from disk rather than re-run: these files ARE the measurement the
    comments cite — llm.py names `agent_output/dq_rules.json` by path — and a
    re-run against a free-tier model would produce a different number every
    time, which is not a fact about the pipeline.
    """
    with (AGENT_OUTPUT / name).open(encoding="utf-8") as handle:
        return json.load(handle)


def seed_rows():
    with SEED_FILE.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


@pytest.fixture(scope="module")
def bronze_profile(conn):
    """The real profile of the real table, built once.

    Requests `conn` only so the module skips with the rest of the integration
    suite when Postgres is down — `profile_bronze` opens its own read-only
    connection and this fixture never queries the shared one, which is what the
    `end_transaction` guard in conftest.py asks of any wider-scoped fixture.
    """
    return dq.profile_bronze()


# --------------------------------------------------------------------------- #
# Thresholds whose value is argued from a measured gap
#
# These are the highest-value pins in the file: each one is a constant chosen
# because a measurement said the choice was free. If the measurement moves, the
# constant is no longer free and somebody has to choose again — but the constant
# keeps working, so only a test can say so.
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_the_column_swap_thresholds_still_sit_in_a_gap_containing_no_rows(conn):
    """Protects the block above `_MAX_CATEGORY_LEN` in src/pipeline/transform.py.

    The comment's claim is not "28 works" — it is that 28 is *arbitrary within a
    gap*: the longest legitimate category is 19 characters, the shortest
    transposed one is 30, so every cut in between selects the same 46 rows and
    the exact constant cannot matter. That is the whole argument for not tuning
    it, and it stops being true the moment a real category grows past the cut or
    a transposed description shrinks below it. Then the constant IS a tuning
    parameter, chosen by nobody, and 28 has no defence.

    Asserted as the gap rather than as `count == 46`, because a run where 46 rows
    still match but the boundaries have closed in around 28 is exactly the state
    the comment stops describing while the pipeline keeps working.
    """
    longest_legitimate = scalar(
        conn,
        "SELECT max(length(category)) FROM bronze.tickets "
        f"WHERE length(category) <= {tf._MAX_CATEGORY_LEN}",
    )
    shortest_transposed = scalar(
        conn,
        "SELECT min(length(category)) FROM bronze.tickets "
        f"WHERE length(category) > {tf._MAX_CATEGORY_LEN}",
    )
    assert longest_legitimate == 19, (
        "src/pipeline/transform.py, above _MAX_CATEGORY_LEN: 'the longest legitimate "
        f"category is 19 characters' — it is now {longest_legitimate}"
    )
    assert shortest_transposed == 30, (
        "src/pipeline/transform.py, above _MAX_CATEGORY_LEN: 'the shortest transposed "
        f"one is 30' — it is now {shortest_transposed}"
    )

    selected = {
        cut: scalar(conn, "SELECT count(*) FROM bronze.tickets WHERE length(category) > %s", (cut,))
        for cut in range(19, 30)
    }
    assert set(selected.values()) == {46}, (
        "src/pipeline/transform.py, above _MAX_CATEGORY_LEN: 'any cut in 20..29 selects "
        f"the same 46 rows' — the cuts now disagree: {selected}"
    )
    assert tf._MAX_CATEGORY_LEN in selected, (
        f"_MAX_CATEGORY_LEN = {tf._MAX_CATEGORY_LEN} has left the gap the comment above it "
        "uses to argue the value does not matter"
    )


@pytest.mark.integration
def test_the_description_half_of_the_swap_test_is_still_redundant_here(conn):
    """Protects 'the `description` half of the test is redundant on this file'.

    The comment keeps a condition it admits does nothing today, on the argument
    that a future file with genuinely verbose categories must not get silently
    scrambled. That is a defensible reason to keep dead code and a terrible one
    to keep unexamined: if the two halves ever start disagreeing, the guard has
    begun changing the answer and the comment is describing the wrong file.
    """
    disagreements = scalar(
        conn,
        "SELECT count(*) FROM silver.tickets s JOIN bronze.tickets b USING (source_file, "
        "source_row) WHERE (s.quality_flags LIKE '%%category_swap_repaired%%') "
        f"<> (length(b.category) > {tf._MAX_CATEGORY_LEN})",
    )
    assert disagreements == 0, (
        "src/pipeline/transform.py, above _MAX_CATEGORY_LEN: 'all 46 rows with a long "
        f"category also have a short description' — {disagreements} rows now differ on "
        "the two halves of the test, so the description guard has started selecting"
    )


@pytest.mark.integration
def test_the_sla_sentinels_are_still_what_moves_the_mean_target_to_104_hours(conn):
    """Protects the SLA_DOMAIN block in src/pipeline/transform.py, repeated in
    sql/silver.sql (~line 105) and sql/gold.sql (~line 268).

    Three separate files justify refusing 999, 0 and -1 by quoting the same
    figures: 557, 484 and 9 rows, and a mean that moves from 31.2 hours to 104.0
    if you keep them. The 31.2 half is already pinned in tests/test_silver.py;
    what is unprotected is the counterfactual — the 104.0 that makes refusing
    them worth a CHECK constraint. Without it the comment argues for a cost
    nobody can still see.
    """
    sentinels = {
        str(value): scalar(
            conn,
            "SELECT count(*) FROM bronze.tickets WHERE trim(sla_hours) = %s",
            (str(value),),
        )
        for value in (999, 0, -1)
    }
    assert sentinels == {"999": 557, "0": 484, "-1": 9}, (
        "src/pipeline/transform.py, above SLA_DOMAIN: '999 (557 rows) ... 0 (484 rows) "
        f"... -1 (9 rows)' — measured {sentinels}. sql/silver.sql and sql/gold.sql quote "
        "the same three counts."
    )

    naive_mean = float(
        scalar(
            conn,
            "SELECT round(avg(sla_hours::numeric), 1) FROM bronze.tickets "
            "WHERE sla_hours ~ '^-?[0-9]+(\\.[0-9]+)?$'",
        )
    )
    clean_mean = float(scalar(conn, "SELECT round(avg(sla_hours), 1) FROM silver.tickets"))
    assert (naive_mean, clean_mean) == (104.0, 31.2), (
        "src/pipeline/transform.py, above SLA_DOMAIN: 'the mean over everything numeric "
        f"is 104.0 hours against a clean-domain 31.2' — measured {naive_mean} and "
        f"{clean_mean}. sql/silver.sql line ~107 quotes the same pair."
    )


# --------------------------------------------------------------------------- #
# The closed-vocabulary arguments — the repo's "where AI does not help" case
#
# Three comments decline an agent on the grounds that the input space is closed
# and enumerable, and one accepts an agent on the grounds that it is not. Those
# are the same argument in both directions and it rests entirely on cardinality,
# so cardinality is the thing to assert.
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_priority_is_still_a_closed_set_of_twenty_two_spellings(conn):
    """Protects 'There are 22 spellings and they are closed' above PRIORITY_MAP,
    the same count in sql/silver.sql (~line 118), and the 1,090-row breakdown in
    sql/gold.sql (~line 79).

    This is the project's flagship case for writing a dict instead of calling a
    model, and the entire case is "22, and closed". At 22 the dict is faster to
    write than the prompt; at 300 it is a maintenance burden and the argument
    inverts. Nothing about the code notices the difference.
    """
    spellings = scalar(conn, "SELECT count(DISTINCT priority) FROM bronze.tickets")
    assert spellings == 22, (
        "src/pipeline/transform.py, above PRIORITY_MAP: 'There are 22 spellings and they "
        f"are closed' — the column now holds {spellings}. sql/silver.sql line ~118 says "
        "'Five canonical levels from 22 source spellings'."
    )
    canonical = scalar(
        conn, "SELECT count(DISTINCT priority) FROM silver.tickets WHERE priority IS NOT NULL"
    )
    assert canonical == 5, f"22 spellings should still collapse to 5 levels, not {canonical}"

    prose = scalar(
        conn,
        "SELECT count(*) FROM bronze.tickets WHERE lower(trim(priority)) IN ('urgent!!!', 'asap')",
    )
    assert prose == 18, (
        "src/pipeline/transform.py, inside PRIORITY_MAP: 'Mapped rather than dropped: 18 "
        f"rows whose reporter typed the severity in prose' — measured {prose}"
    )

    with conn.cursor() as cur:
        cur.execute(
            "SELECT trim(b.priority), count(*) FROM bronze.tickets b "
            "JOIN silver.tickets s USING (source_file, source_row) "
            "WHERE s.priority IS NULL GROUP BY 1"
        )
        breakdown = dict(cur.fetchall())
    assert breakdown == {"": 1_080, "???": 6, "null": 4}, (
        "sql/gold.sql, above the priority bucket: \"priority NULL -> 'UNMAPPED' (1,090 "
        f"rows: 1,080 blank, 6 '???', 4 'null')\" — measured {breakdown}"
    )


@pytest.mark.integration
def test_category_is_still_the_open_column_with_seventy_one_values_after_repair(conn):
    """Protects two comments that have to agree with each other and currently do:
    'see `category`, 71 distinct free-text values after repair' in
    src/pipeline/transform.py, and 'the deterministic half decides 39 of the 70
    labels' in src/pipeline/agents/categories.py.

    71 and 70 look like a typo and are not: the 71st value is the empty string,
    which cannot be a label and becomes the 5 `category_unmapped` rows. Pinned
    together because the day they stop differing by exactly one blank is the day
    one of the two files is wrong, and neither of them will say which.

    The 115 in the README's "115 labels to 70" is the same measurement before the
    swap repair — asserted here so the repair's 39% reduction stays checkable.
    """
    raw = scalar(conn, "SELECT count(DISTINCT category) FROM bronze.tickets")
    repaired = scalar(
        conn, f"SELECT count(DISTINCT {swap_repaired_category()}) FROM bronze.tickets"
    )
    non_blank = scalar(
        conn,
        f"SELECT count(DISTINCT {swap_repaired_category()}) FROM bronze.tickets "
        f"WHERE trim({swap_repaired_category()}) <> ''",
    )
    assert raw == 115, (
        "README.md §2: 'the agent's input from 115 labels to 70' — the raw column now "
        f"holds {raw} distinct values"
    )
    assert repaired == 71, (
        "src/pipeline/transform.py, above PRIORITY_MAP: 'see `category`, 71 distinct "
        f"free-text values after repair' — measured {repaired}"
    )
    assert non_blank == 70, (
        "src/pipeline/agents/categories.py, above DRY_RUN_FILE: 'the deterministic half "
        f"decides 39 of the 70 labels' — the column now offers {non_blank} labels, so the "
        "70 in categories.py and the 71 in transform.py no longer differ by one blank"
    )
    assert scalar(conn, "SELECT count(*) FROM silver.tickets WHERE category IS NULL") == 5, (
        "sql/gold.sql, above the category bucket: 'The 5 rows are NULL because the "
        "source's value was blank'"
    )


@pytest.mark.integration
def test_building_is_still_seventeen_real_sites_and_four_junk_spellings(conn):
    """Protects '17 real sites plus four junk spellings' in src/pipeline/transform.py.

    The count is the reason junk collapses to one `UNKNOWN` token instead of
    getting a parallel `building_raw` column: at four spellings the flag plus
    bronze's byte-exact original carries everything, and a second column would be
    ceremony. `_BUILDING_SENTINELS` lists six spellings and only four occur, which
    is the right way round — the vocabulary may be wider than the file — but it
    means the '17 plus four' sentence is about the data, not about the frozenset,
    and only a query can tell them apart.
    """
    real_sites = scalar(
        conn, "SELECT count(DISTINCT building) FROM silver.tickets WHERE building <> 'UNKNOWN'"
    )
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT trim(b.building) FROM bronze.tickets b "
            "JOIN silver.tickets s USING (source_file, source_row) WHERE s.building = 'UNKNOWN'"
        )
        junk = sorted(r[0] for r in cur.fetchall())
    assert real_sites == 17, (
        "src/pipeline/transform.py, above _BUILDING_SENTINELS: '17 real sites plus four "
        f"junk spellings' — there are now {real_sites} real sites"
    )
    assert len(junk) == 4, (
        "src/pipeline/transform.py, above _BUILDING_SENTINELS: '17 real sites plus four "
        f"junk spellings' — the file now carries {len(junk)}: {junk}"
    )


# --------------------------------------------------------------------------- #
# The resolution-note argument, which is where the rule order is load-bearing
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_the_notes_are_still_thirty_seven_templates_rather_than_free_text(conn):
    """Protects 'normalising digits and weekday names collapses all 8,705
    non-blank notes to 37 templates' in src/pipeline/transform.py.

    That sentence is the licence for classifying resolution state with four
    regexes instead of the second agent this repo could plausibly have written.
    Four regexes are exact over 37 templates and a guess over free text, so if
    the template count climbs the rules quietly go from complete to partial and
    every unmatched note falls into the `return True` catch-all as 'resolved'.

    The normalisation is reproduced here rather than imported because the comment
    describes it in prose and nothing in the pipeline performs it — the 41 you
    get from digits alone is the check that the weekday half is doing work.
    """
    non_blank = scalar(
        conn,
        "SELECT count(*) FROM bronze.tickets WHERE coalesce(trim(resolution_notes), '') <> ''",
    )
    templates = scalar(
        conn,
        r"SELECT count(DISTINCT regexp_replace(regexp_replace(resolution_notes, "
        r"'(Mon|Tue|Wed|Thu|Fri|Sat|Sun)[a-z]*', 'D', 'gi'), '\d+', 'N', 'g')) "
        "FROM bronze.tickets WHERE coalesce(trim(resolution_notes), '') <> ''",
    )
    assert non_blank == 8_705, (
        "src/pipeline/transform.py, above _DUPLICATE_RE: 'all 8,705 non-blank notes' — "
        f"measured {non_blank}"
    )
    assert templates == 37, (
        "src/pipeline/transform.py, above _DUPLICATE_RE: 'collapses all 8,705 non-blank "
        f"notes to 37 templates, which is few enough to classify exactly' — measured "
        f"{templates}. Four regexes stop being exhaustive when this grows."
    )
    blank = EXPECTED_ROWS - non_blank
    assert blank == 1_575, (
        "src/pipeline/transform.py, classify_resolution docstring: '1,575 rows have no "
        f"note' — measured {blank}. sql/gold.sql line ~159 quotes the same figure."
    )


@pytest.mark.integration
def test_the_rule_order_still_diverts_823_duplicates_from_the_catch_all(conn):
    """Protects 'THE ORDER OF THESE RULES IS LOAD-BEARING' and the three inline
    counts on the returns of `classify_resolution` (823 / 3,204 / 4,678).

    tests/test_transform.py already reorders the rules and asserts the damage, so
    the mechanism is covered. What is not is the SIZE of the damage, which is the
    whole reason the warning is written in capitals: it is 823 rows today. The
    comment also makes a checkable claim about why they are dangerous — that
    every one of them ends in the word 'Closing', so they read as finished — and
    that claim is what would fail first if the notes were regenerated.
    """
    duplicates, unresolved, catch_all = one_row(
        conn,
        "SELECT count(*) FILTER (WHERE resolution_notes ~* 'duplicate of'), "
        "       count(*) FILTER (WHERE resolution_notes !~* 'duplicate of' "
        "            AND resolution_notes ~* 'temporary fix|scheduled for|parts on order"
        "|could not be reproduced'), "
        "       count(*) FILTER (WHERE coalesce(trim(resolution_notes), '') <> '' "
        "            AND resolution_notes !~* 'duplicate of' "
        "            AND resolution_notes !~* 'temporary fix|scheduled for|parts on order"
        "|could not be reproduced') "
        "FROM bronze.tickets",
    )
    assert (duplicates, unresolved, catch_all) == (823, 3_204, 4_678), (
        "src/pipeline/transform.py, the inline counts on classify_resolution's three "
        f"returns: '823', '3,204', '4,678' — measured {(duplicates, unresolved, catch_all)}"
    )

    closing = scalar(
        conn,
        r"SELECT count(*) FROM bronze.tickets "
        r"WHERE resolution_notes ~* '^duplicate of ticket #[0-9]+\. closing\.$'",
    )
    assert closing == duplicates, (
        "src/pipeline/transform.py, above _DUPLICATE_RE: 'Every one of the 823 duplicate "
        f"notes reads \"Duplicate of ticket #N. Closing.\"' — only {closing} of "
        f"{duplicates} do now, so the rest are a template nobody has read"
    )


@pytest.mark.integration
def test_the_duplicate_claims_still_split_801_near_and_22_far(conn):
    """Protects the comment above `far_gap_claims` in analysis/duplicates.py:
    '"801 of 823 fit the rule" is the honest sentence, not "all of them do"'.

    The report's §4 argument is that the claims arrive in two batches with two
    different id-gap rules, and the honesty of the write-up depends on the split
    being 801/22 rather than 823/0. If the far batch ever empties, the caveat is
    describing a subtlety that no longer exists and should be deleted, not left
    to make the report look more careful than it is.

    Recomputed from silver rather than by running the report: analysis/ takes
    minutes over 50,000 sampled pairs, and the split is a property of the ticket
    numbers, which silver holds.
    """
    near, far = one_row(
        conn,
        "SELECT count(*) FILTER (WHERE (substring(ticket_id FROM 5))::int - dup_claim_target "
        f"            BETWEEN 1 AND {NEAR_GAP}), "
        "       count(*) FILTER (WHERE (substring(ticket_id FROM 5))::int - dup_claim_target "
        f"            > {NEAR_GAP}) "
        "FROM silver.tickets "
        "WHERE dup_claim_target IS NOT NULL AND ticket_id ~ '^TKT-[0-9]+$'",
    )
    assert (near, far) == (801, 22), (
        "analysis/duplicates.py, above far_gap_claims: '801 of 823 fit the rule' — "
        f"measured {near} near and {far} far"
    )


# --------------------------------------------------------------------------- #
# Test-data leakage: the rows deliberately NOT deleted
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_admin_and_system_are_still_seven_and_five_rows(conn):
    """Protects "NOT test markers, deliberately: 'admin' (7 rows) and 'system'
    (5 rows)" in src/pipeline/transform.py.

    The comment is an argument against a rule somebody will propose again —
    "treat suspicious usernames as test data" — and its force comes from the
    twelve real tickets that rule would delete. Worth knowing before you reopen
    that argument: six of the twelve are already `is_test_row` on other evidence
    (a test building, a `DELETE ME` category), so the blanket rule would newly
    lose six, not twelve. Both numbers are asserted, because the comment quotes
    the first and a reader will assume the second.
    """
    admin, system, survive = one_row(
        conn,
        "SELECT count(*) FILTER (WHERE lower(trim(b.submitted_by)) = 'admin'), "
        "       count(*) FILTER (WHERE lower(trim(b.submitted_by)) = 'system'), "
        "       count(*) FILTER (WHERE lower(trim(b.submitted_by)) IN ('admin', 'system') "
        "            AND NOT s.is_test_row) "
        "FROM bronze.tickets b JOIN silver.tickets s USING (source_file, source_row)",
    )
    assert (admin, system) == (7, 5), (
        "src/pipeline/transform.py, above _NON_TEST_AUTOMATION: \"'admin' (7 rows) and "
        f"'system' (5 rows)\" — measured {(admin, system)}"
    )
    assert survive == 6, (
        "src/pipeline/transform.py, above _NON_TEST_AUTOMATION: 'those 12 tickets have "
        f"real costs and real SLAs attached' — {survive} of the 12 reach gold as business "
        "rows today, the rest are already excluded as test rows on other evidence"
    )


@pytest.mark.integration
def test_the_broken_ticket_ids_are_still_twenty_two_rows_in_three_spellings(conn):
    """Protects the same count quoted in three files: 'the 22 rows whose ticket_id
    is N/A/NULL/' in src/pipeline/transform.py, 'NULLable: 22 rows carry a
    sentinel id' in sql/silver.sql (~line 45), and 'the 22 tickets whose id is
    N/A' in src/pipeline/agents/profile.py (~line 76).

    The count is the evidence for two decisions — that `ticket_id` must be
    NULLable, and that a missing identifier is a data-entry failure rather than
    evidence of fabrication — so it is worth more than the one assertion it gets
    per file. The breakdown is asserted too because profile.py's phrasing names
    only 'N/A', and only nine of the 22 actually say that; a reader chasing the
    other thirteen deserves to find them in a test rather than by SELECT.

    Read transform.py's 'real tickets with a broken key, not test rows' as a
    statement about the RULE, not about the outcome, because measured against the
    table it is neither: 15 of the 22 are `is_test_row` anyway, on the independent
    evidence of a `DELETE ME` category or a `test building`, and only 7 reach gold
    as business rows. The rule is still right — a blank id is not by itself
    evidence of fabrication — but a reader who takes the sentence at face value
    will go looking for 22 broken-key tickets in the marts and find seven.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT trim(b.ticket_id), count(*) FROM bronze.tickets b "
            "JOIN silver.tickets s USING (source_file, source_row) "
            "WHERE s.ticket_id IS NULL GROUP BY 1"
        )
        spellings = dict(cur.fetchall())
    assert sum(spellings.values()) == 22, (
        "sql/silver.sql line ~45: '22 rows carry a sentinel id' — measured "
        f"{sum(spellings.values())}"
    )
    assert spellings == {"N/A": 9, "": 8, "NULL": 5}, (
        "src/pipeline/agents/profile.py, above TOP_VALUE_COVERAGE_MIN: 'the 22 tickets "
        f"whose id is N/A' — the 22 are three spellings, measured {spellings}"
    )
    still_business = scalar(
        conn, "SELECT count(*) FROM silver.tickets WHERE ticket_id IS NULL AND NOT is_test_row"
    )
    assert still_business == 7, (
        "src/pipeline/transform.py, above _NON_TEST_AUTOMATION: 'the 22 rows whose "
        f"ticket_id is N/A/NULL/ are real tickets with a broken key, not test rows' — "
        f"{still_business} of the 22 reach gold as business rows today, and the sentence "
        "is about the rule rather than the outcome"
    )


# --------------------------------------------------------------------------- #
# The profiler's knobs, which are the ones most likely to have drifted
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_the_bounded_counter_cap_is_not_above_every_column_three_saturate_it(bronze_profile):
    """Protects — and contradicts — the comment above `MAX_TRACKED_DISTINCT` in
    src/pipeline/agents/profile.py.

    The comment reads "5,000 is far above every column in this file (the widest
    is `description` at ~9,700)". Both halves are wrong, and they are wrong in
    opposite directions, which is how the sentence survived review: 9,700 is not
    far below 5,000, and `description` is not the widest column.

    Measured now: three columns — `ticket_id`, `created_at` and `cost` — saturate
    the counter and report `distinct` as a lower bound of exactly 5,000, while
    `description`, the one the comment names, tracks 1,733 and never saturates.

    This is not a bug. Saturation is a designed behaviour, `_BoundedCounter`
    reports it honestly as `>= 5000`, and the top-20 lists it feeds are correct
    for every value seen in the first 5,000 distinct. It is a documentation
    failure, and precisely the kind this file exists to convert into a red test:
    a reader who believed the comment would conclude that no column in this
    profile is approximate, and would then trust three `distinct` figures that
    are floors.
    """
    saturated = sorted(
        name
        for name in SOURCE_COLUMNS
        if (column := bronze_profile.column(name)) and column.distinct_is_lower_bound
    )
    assert saturated == ["cost", "created_at", "ticket_id"], (
        "src/pipeline/agents/profile.py, above MAX_TRACKED_DISTINCT: '5,000 is far above "
        f"every column in this file' — the columns that saturate the cap are now "
        f"{saturated}. Rewrite the comment; do not raise the cap without a reason."
    )
    for name in saturated:
        column = bronze_profile.column(name)
        assert column.distinct == dq.MAX_TRACKED_DISTINCT, (
            f"{name} reports distinct={column.distinct} while saturated; the render's "
            "'>= 5000' is what keeps that honest"
        )

    description = bronze_profile.column("description")
    assert description.distinct == 1_733, (
        "src/pipeline/agents/profile.py, above MAX_TRACKED_DISTINCT: 'the widest is "
        f"`description` at ~9,700' — description tracks {description.distinct} distinct "
        "truncated values and is not the widest column in the table"
    )


@pytest.mark.integration
def test_the_top_value_coverage_floor_still_separates_ticket_id_from_cost(bronze_profile):
    """Protects the comment above `TOP_VALUE_COVERAGE_MIN` in profile.py.

    The floor at 0.05 is defended by two measurements a hundredfold apart: the
    top twenty `ticket_id` values cover 0.4% of rows and are twenty rows of
    count=1, the top twenty `cost` values cover 40% and are the entire finding.
    A floor is only obviously right when the two cases it separates are that far
    apart; at 4% and 6% it would be a tuned parameter and would need an argument
    this comment does not make.

    The coverages are asserted with a tolerance of half a percentage point rather
    than exactly, because the comment quotes them to one significant figure and a
    single row moving between buckets is not news. The SEPARATION is asserted
    exactly — withheld on one side of the floor, published on the other — because
    that is the claim, and no tolerance applies to it.
    """
    ticket_id = bronze_profile.column("ticket_id")
    cost = bronze_profile.column("cost")

    assert ticket_id.top_values is None and ticket_id.withheld, (
        "src/pipeline/agents/profile.py, above TOP_VALUE_COVERAGE_MIN: 'On `ticket_id` "
        "they cover 0.4% of rows' — ticket_id's top values are no longer withheld, so the "
        "coverage test has stopped selecting the case it was written for"
    )
    assert "0.4%" in ticket_id.withheld, (
        "src/pipeline/agents/profile.py, above TOP_VALUE_COVERAGE_MIN: 'On `ticket_id` "
        f"they cover 0.4% of rows' — the profile now reports {ticket_id.withheld!r}"
    )

    assert cost.top_values is not None, (
        "src/pipeline/agents/profile.py, above TOP_VALUE_COVERAGE_MIN: 'on `cost` they "
        "cover 40% and are the entire finding' — cost's top values are now withheld"
    )
    cost_coverage = sum(n for _, n in cost.top_values) / cost.rows
    assert cost_coverage == pytest.approx(0.40, abs=0.005), (
        "src/pipeline/agents/profile.py, above TOP_VALUE_COVERAGE_MIN: 'on `cost` they "
        f"cover 40%' — measured {cost_coverage:.1%}"
    )
    assert cost_coverage > dq.TOP_VALUE_COVERAGE_MIN * 5, (
        f"the floor {dq.TOP_VALUE_COVERAGE_MIN} no longer sits an order of magnitude below "
        "the case it is meant to admit; it has become a tuned parameter"
    )


@pytest.mark.integration
def test_cost_still_has_no_sql_nulls_and_is_still_a_third_missing(bronze_profile):
    """Protects "`cost` is 0% NULL and 36.2% missing" above SENTINELS in profile.py.

    The number is stale. The profiler measures 35.3% missing today (3,633 of
    10,280: 2,637 blank plus 494 'N/A', 484 'TBD', 12 'error' and 6 'NULL'), not
    36.2%. Nothing in the pipeline reads the figure, so nothing failed; it is a
    plain example of the decay this file exists to catch, and the comment should
    be corrected to 35.3% rather than the assertion loosened to admit it.

    The 0% half is exact and load-bearing and is asserted exactly: it is the
    entire point of the sentence — a column SQL reports as fully populated and a
    human reads as a third empty — and one real NULL appearing would mean the
    ingest had started converting sentinels, which is bronze's cardinal sin.

    Note that silver's stricter reading of the same column gives 3,828 NULLs
    (37.2%), because silver also refuses the 192 rows of -1 and 3 of -999 that
    the profiler classes as present-but-negative. Both are right; they answer
    different questions, which is why neither number can be quoted without
    saying whose definition it uses.
    """
    cost = bronze_profile.column("cost")
    assert cost.nulls == 0, (
        "src/pipeline/agents/profile.py, above SENTINELS: '`cost` is 0% NULL' — the "
        f"column now holds {cost.nulls} real SQL NULLs, so bronze has stopped preserving "
        "the source bytes verbatim"
    )
    assert cost.disguised_nulls == 3_633, (
        "src/pipeline/agents/profile.py, above SENTINELS: 'and 36.2% missing' — the "
        f"profiler measures {cost.disguised_nulls} disguised nulls "
        f"({cost.missing_rate:.1%}), and the comment's 36.2% was already wrong when this "
        "test was written"
    )
    assert cost.missing_rate == pytest.approx(0.353, abs=0.001)


# --------------------------------------------------------------------------- #
# The agent artefacts — no database, because the artefact IS the measurement
# --------------------------------------------------------------------------- #


def test_the_token_ceiling_is_still_three_times_the_longest_reply_on_record():
    """Protects the comment above `DEFAULT_MAX_TOKENS` in src/pipeline/agents/llm.py.

    4096 is not a round number someone liked: it is 3x the longest reply either
    agent has ever produced, and the comment cites the artefact that reply is
    recorded in. That makes the constant defensible and makes the comment falsifiable
    — if a prompt grows and the quality agent starts returning 2,000 tokens, the
    headroom the comment claims is gone and the failure mode it describes (a reply
    truncated into a JSON parse error naming the wrong cause) comes back.
    """
    rules = artefact("dq_rules.json")
    labels = artefact("classification_run.json")

    assert (len(rules["rules"]), rules["completion_tokens"]) == (12, 1348), (
        "src/pipeline/agents/llm.py, above DEFAULT_MAX_TOKENS: 'the quality agent's 12 "
        "rules x 5 prose fields, measured at 1348 completion tokens in "
        f"agent_output/dq_rules.json' — the artefact now records "
        f"{len(rules['rules'])} rules and {rules['completion_tokens']} tokens"
    )
    assert (labels["labels_total"], labels["completion_tokens"]) == (70, 770), (
        "src/pipeline/agents/llm.py, above DEFAULT_MAX_TOKENS: 'the classification "
        f"agent's 70 labels cost 770' — the artefact now records "
        f"{labels['labels_total']} labels and {labels['completion_tokens']} tokens"
    )
    longest = max(rules["completion_tokens"], labels["completion_tokens"])
    assert llm.DEFAULT_MAX_TOKENS >= 3 * longest, (
        "src/pipeline/agents/llm.py, above DEFAULT_MAX_TOKENS: '4096 is 3x the larger of "
        f"the two' — {llm.DEFAULT_MAX_TOKENS} is now only "
        f"{llm.DEFAULT_MAX_TOKENS / longest:.1f}x the longest recorded reply ({longest})"
    )


def test_the_agent_still_decided_thirty_one_of_the_seventy_category_labels():
    """Protects 'the deterministic half decides 39 of the 70 labels ... 30 reviewed
    model rows and the 1 human override' in src/pipeline/agents/categories.py, and
    the same split reported in README §2.

    This is the repo's headline claim about what the agent actually contributed,
    and the honest version of it is a ratio, not a yes. It is asserted against the
    committed seed AND against agent_output/classification_run.json because the two
    have to agree: the run log counts the human override as model-decided (31 sent,
    31 answered), the seed records it as `human` after review. A seed edited without
    a re-run, or a re-run not reflected in the seed, breaks that identity and every
    'measured saving' sentence in the README rests on it.
    """
    provenance = dict(Counter(row["decided_by"] for row in seed_rows()))
    assert provenance == {"code": 39, "model": 30, "human": 1}, (
        "src/pipeline/agents/categories.py, above DRY_RUN_FILE: 'the deterministic half "
        "decides 39 of the 70 labels ... 30 reviewed model rows and the 1 human "
        f"override' — seeds/category_map.csv now splits {provenance}"
    )

    run = artefact("classification_run.json")
    assert (run["labels_total"], run["decided_by_code"], run["decided_by_model"]) == (70, 39, 31), (
        "agent_output/classification_run.json no longer agrees with the 39/30/1 split "
        "quoted in src/pipeline/agents/categories.py and README §2"
    )
    assert run["decided_by_model"] == provenance["model"] + provenance["human"], (
        "README §2: '31 of 31 answered ... 30 kept, 1 overridden' — the run log's "
        f"{run['decided_by_model']} model answers no longer account for the seed's "
        f"{provenance['model']} model rows plus {provenance['human']} human override"
    )


@pytest.mark.integration
def test_overwriting_the_seed_with_a_dry_run_would_still_move_flagged_to_8877(conn):
    """Protects the counterfactual above `DRY_RUN_FILE` in categories.py: 'flagged
    goes 8161 -> 8877 as 700+ tickets fall into category_unmapped'.

    A counterfactual is the most perishable kind of comment — it describes a run
    nobody performs, so no amount of use will ever contradict it — and this one is
    the entire justification for the dry run having its own output path instead of
    writing back to the seed. It is also the rare counterfactual that is cheap to
    check: the damage is exactly the currently-clean rows whose category is decided
    by a seed row the deterministic half could not reproduce.

    Asserted as the arithmetic rather than as '700+', so the delta stays legible:
    2,119 clean rows today, 716 of them mapped only by a model or human decision,
    which is 8,161 + 716 = 8,877 flagged after an overwrite. Both endpoints are
    pinned because a comment that quotes a before and an after is wrong if either
    moves.
    """
    non_code = [r["raw_value"].strip().lower() for r in seed_rows() if r["decided_by"] != "code"]
    flagged, clean = one_row(
        conn,
        "SELECT count(*) FILTER (WHERE quality_flags <> ''), "
        "       count(*) FILTER (WHERE quality_flags = '') FROM silver.tickets",
    )
    assert (flagged, clean) == (8_161, 2_119), (
        "src/pipeline/agents/categories.py, above DRY_RUN_FILE: 'flagged goes 8161 -> "
        f"8877' — the pipeline reports {flagged} flagged and {clean} clean today"
    )

    would_break = scalar(
        conn,
        "SELECT count(*) FROM bronze.tickets b JOIN silver.tickets s "
        "USING (source_file, source_row) "
        f"WHERE s.quality_flags = '' AND lower(trim({swap_repaired_category('b')})) = ANY(%s)",
        (non_code,),
    )
    assert flagged + would_break == 8_877, (
        "src/pipeline/agents/categories.py, above DRY_RUN_FILE: 'flagged goes 8161 -> "
        f"8877 as 700+ tickets fall into category_unmapped' — overwriting the seed would "
        f"now flag {would_break} further clean rows, for a total of {flagged + would_break}"
    )
    assert would_break > 700, (
        "src/pipeline/agents/categories.py, above DRY_RUN_FILE: '700+ tickets fall into "
        f"category_unmapped' — measured {would_break}"
    )


# --------------------------------------------------------------------------- #
# The published caveat, which is the one number a reader is meant to act on
# --------------------------------------------------------------------------- #


@pytest.mark.integration
def test_the_sla_caveat_is_still_4604_hours_against_a_24_hour_target(conn):
    """Protects 'median resolution time is 4,604 hours — 192 days — against a
    median target of 24 hours' in sql/gold.sql, repeated in README §1.

    This is the sentence that stops `gold.sla_performance` being read as an
    operations finding. The 99.6% breach rate is already pinned in
    tests/test_gold.py (8 met of 2,056 measurable); what is not pinned is the
    evidence that the rate is a timestamp artefact rather than a maintenance
    failure, and that evidence is the ratio between these two medians. If the
    distance ever closes, the caveat is overstating the problem and the view's
    header has to be rewritten before somebody deletes it as alarmism.
    """
    median_hours, median_target = one_row(
        conn,
        "SELECT round(percentile_cont(0.5) WITHIN GROUP (ORDER BY resolution_hours)::numeric), "
        "       percentile_cont(0.5) WITHIN GROUP (ORDER BY sla_hours) "
        "FROM silver.tickets "
        "WHERE NOT is_test_row AND resolution_hours IS NOT NULL AND sla_hours IS NOT NULL",
    )
    assert int(median_hours) == 4_604, (
        "sql/gold.sql, above gold.sla_performance: 'median resolution time is 4,604 "
        f"hours' — measured {int(median_hours)}"
    )
    assert float(median_target) == 24.0, (
        "sql/gold.sql, above gold.sla_performance: 'against a median target of 24 hours' "
        f"— measured {float(median_target)}"
    )
    assert round(int(median_hours) / 24) == 192, (
        "sql/gold.sql, above gold.sla_performance: '4,604 hours — 192 days' — "
        f"{int(median_hours)} hours is now {int(median_hours) / 24:.0f} days"
    )
    assert int(median_hours) / float(median_target) == pytest.approx(192, abs=1), (
        "sql/gold.sql, point 4 above gold.sla_performance: 'resolution_vs_target makes it "
        f"one number: ~192x over' — measured {int(median_hours) / float(median_target):.0f}x"
    )


def test_the_vocabulary_growth_curve_the_readme_extrapolates_from_still_holds():
    """README section 3 rests its whole agent-cost argument on this curve.

    "100x the rows gave 2.1x the categories" is the sentence that licenses
    "agent cost is effectively flat at 100x", and from there the extrapolation
    to ~180-200 categories at 1M rows. It is the only claim in that section
    that is a measurement rather than a projection, so it is the one worth
    pinning; everything downstream of it is arithmetic.

    Counted over the FIRST n rows of the file rather than a random sample,
    because that is what the README's table says and because a sample would
    make the number move between runs. Non-blank, also as stated there: the
    empty string is not a label anyone would send to a model. That definition
    went unwritten until it was checked, and the counts including the blank
    (115 and 4,616) differ by exactly one at the full file -- which is how a
    correct number becomes a wrong one when somebody re-measures it later
    under the other reading.

    Reads the CSV rather than the table: this is a property of the delivery as
    it arrived, and silver has already repaired 46 swapped categories by the
    time it reaches the database.
    """
    rows = list(csv.DictReader(DATA_FILE.open(newline="", encoding="utf-8")))
    assert len(rows) == EXPECTED_ROWS

    def distinct_non_blank(column: str, upto: int) -> int:
        return len({r[column].strip() for r in rows[:upto] if r[column].strip()})

    expected = {102: (54, 90), 1_028: (76, 786), EXPECTED_ROWS: (114, 4_615)}
    for upto, (categories, descriptions) in expected.items():
        assert distinct_non_blank("category", upto) == categories, (
            f"README section 3, vocabulary growth table: {categories} distinct non-blank "
            f"categories in the first {upto:,} rows — measured "
            f"{distinct_non_blank('category', upto)}"
        )
        assert distinct_non_blank("description", upto) == descriptions, (
            f"README section 3, vocabulary growth table: {descriptions} distinct non-blank "
            f"descriptions in the first {upto:,} rows — measured "
            f"{distinct_non_blank('description', upto)}"
        )

    # The claim the table exists to support, restated as the ratio the README
    # quotes. Asserted separately because the table could stay correct while
    # somebody rounds this sentence wrong.
    ratio = distinct_non_blank("category", EXPECTED_ROWS) / distinct_non_blank("category", 102)
    assert ratio == pytest.approx(2.1, abs=0.05), (
        f"README section 3: '100x the rows gave 2.1x the categories' — measured {ratio:.2f}x"
    )
