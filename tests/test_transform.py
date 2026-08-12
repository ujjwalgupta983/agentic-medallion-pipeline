"""Tests for the silver cleaning rules.

Not one of these needs Postgres, which is the whole reason transform.py refuses
to open a connection. Every rule below is a pure function called with a real
string lifted from data/raw_tickets.csv, so the full suite runs in about a
second and stays worth re-running on every edit.

Three of these tests are load-bearing in a way ordinary assertions are not:

  `test_note_classifier_order_*`  reorders the classifier and asserts the
      damage, so the ordering constraint is enforced rather than commented.
  `test_grain_*`                  asserts 10,280 in / 10,280 out.
  `test_pandas_*`                 demonstrates the parse failures the explicit
      format list exists to avoid, so the design decision stays verifiable.
"""

from __future__ import annotations

import csv
import logging
import re
from datetime import UTC, date, datetime

import pandas as pd
import pytest

from pipeline import transform as tf
from pipeline.config import DATA_FILE, EXPECTED_ROWS, ROOT

# --------------------------------------------------------------------------- #
# Fixtures — the real file, transformed once
# --------------------------------------------------------------------------- #


@pytest.fixture(scope="module")
def raw_rows() -> list[dict[str, str]]:
    with DATA_FILE.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    for i, row in enumerate(rows, start=1):
        row["source_file"] = DATA_FILE.name
        row["source_row"] = i
    return rows


@pytest.fixture(scope="module")
def bronze_frame(raw_rows) -> pd.DataFrame:
    return pd.DataFrame(raw_rows)


@pytest.fixture(scope="module")
def result(bronze_frame) -> tf.TransformResult:
    # category_map={} pins the test to the "agent has not run yet" state, so
    # these numbers do not move when someone drops a seed file in.
    return tf.transform(bronze_frame, category_map={})


@pytest.fixture(scope="module")
def silver(result) -> pd.DataFrame:
    return result.frame


# --------------------------------------------------------------------------- #
# The grain invariant — the one property nothing downstream can reconstruct
# --------------------------------------------------------------------------- #


def test_grain_is_preserved(result):
    """10,280 rows in, 10,280 rows out. Non-negotiable."""
    assert result.rows_in == EXPECTED_ROWS
    assert result.rows_out == EXPECTED_ROWS


def test_grain_survives_every_bad_row(silver):
    """No cleaning rule may delete a row, however broken it is."""
    assert len(silver) == EXPECTED_ROWS
    assert silver["source_row"].nunique() == EXPECTED_ROWS


def test_grain_survives_a_duplicated_seed_key():
    """A duplicate raw_value in the seed must not fan the row count out.

    This is why the category map is a dict lookup and not a DataFrame merge.
    A merge against a seed with two rows for 'HVAC' would emit two silver rows
    for every 'HVAC' ticket, breaking the grain in the layer that guarantees
    it — and every downstream count would be quietly wrong.
    """
    frame = pd.DataFrame(
        [
            {"source_file": "f.csv", "source_row": i, "category": "HVAC",
             "created_at": "2024-01-01"}
            for i in range(1, 6)
        ]
    )
    out = tf.transform(frame, category_map={"hvac": "HVAC"})
    assert out.rows_out == 5


def test_duplicate_seed_rows_do_not_multiply_the_map(tmp_path):
    seed = tmp_path / "category_map.csv"
    seed.write_text("raw_value,canonical\nHVAC,Climate\nHVAC,Cooling\nPest,Pest Control\n")
    mapping = tf.load_category_map(seed)
    assert mapping == {"hvac": "Climate", "pest": "Pest Control"}


# --------------------------------------------------------------------------- #
# Timestamps
# --------------------------------------------------------------------------- #

# One real value per format, lifted from the file.
FORMAT_SAMPLES = [
    ("2024-10-24 14:32:10", datetime(2024, 10, 24, 14, 32, 10)),
    ("2024-07-25T18:27:44", datetime(2024, 7, 25, 18, 27, 44)),
    ("2024-04-15", datetime(2024, 4, 15)),
    ("28-Feb-2024 17:03", datetime(2024, 2, 28, 17, 3)),
    ("02/14/2025 08:16 AM", datetime(2025, 2, 14, 8, 16)),
    ("02/03/2025", datetime(2025, 2, 3)),
    ("03-20-2024 20:39:48", datetime(2024, 3, 20, 20, 39, 48)),
    ("1726547768", datetime(2024, 9, 17, 4, 36, 8)),  # epoch, read as UTC
]


@pytest.mark.parametrize("text,expected", FORMAT_SAMPLES)
def test_every_source_format_parses(text, expected):
    assert tf.parse_timestamp(text) == expected


@pytest.mark.parametrize("junk", ["???", "00/00/0000", "asap", "TBD", "not a date", "", "   "])
def test_sentinels_do_not_parse(junk):
    assert tf.parse_timestamp(junk) is None


def test_epoch_branch_is_narrow():
    """The epoch rule must not swallow things that merely look like integers."""
    assert tf.parse_timestamp("1726547768") is not None  # 10 digits, leads with 1
    assert tf.parse_timestamp("3960") is None  # a ticket number
    assert tf.parse_timestamp("972547768") is None  # 9 digits
    assert tf.parse_timestamp("21726547768") is None  # 11 digits


# --------------------------------------------------------------------------- #
# The epoch window is an EXPIRY DATE, and these pin it from both sides
#
# `_EPOCH_RE = ^1\d{9}$` was documented with its range and tested only in the
# middle, which makes the expiry latent: on 2033-05-18 the rule stops matching,
# nothing raises, and created_at just gets emptier. The four tests below turn
# that into a statement someone can read, and — on the day it matters — a test
# that fails. The seconds are measured, not copied from the comment:
#   python -c "from datetime import datetime,UTC; print(datetime.fromtimestamp(
#     1999999999, tz=UTC))"  ->  2033-05-18 03:33:19+00:00
# --------------------------------------------------------------------------- #

EPOCH_FIRST_ACCEPTED = "1000000000"  # 2001-09-09 01:46:40 UTC
EPOCH_LAST_ACCEPTED = "1999999999"  # 2033-05-18 03:33:19 UTC
EPOCH_ONE_SECOND_PAST = "2000000000"  # 2033-05-18 03:33:20 UTC — one second later
EPOCH_IN_2034 = "2019686400"  # 2034-01-01 00:00:00 UTC


def test_the_epoch_window_is_exactly_the_range_the_comment_claims():
    """Both ends, so the documented range is enforced rather than asserted.

    The comment above `_EPOCH_RE` says 2001-09-09 through 2033-05-18. Checked
    against the clock rather than believed: these are the first and last seconds
    a 10-digit integer beginning with 1 can express, and they parse to exactly
    those two dates.
    """
    assert tf.parse_timestamp(EPOCH_FIRST_ACCEPTED) == datetime(2001, 9, 9, 1, 46, 40)
    assert tf.parse_timestamp(EPOCH_LAST_ACCEPTED) == datetime(2033, 5, 18, 3, 33, 19)


def test_the_epoch_rule_lapses_mid_morning_on_2033_05_18_not_at_a_tidy_boundary():
    """The shape of the expiry, which the stated range alone hides.

    A reader who sees 'through 2033-05-18' will assume the whole of that day
    works and that a year boundary is the thing to watch. Neither is true: the
    very next second — same date, 03:33:20 — is already outside the pattern and
    is not parsed at all. Whoever is on call that morning gets a column that
    empties from one row to the next, with no version change to blame.
    """
    assert tf.parse_timestamp(EPOCH_ONE_SECOND_PAST) is None
    lapsed_on = datetime.fromtimestamp(int(EPOCH_ONE_SECOND_PAST), tz=UTC).date()
    assert lapsed_on == date(2033, 5, 18)
    last_good = tf.parse_timestamp(EPOCH_LAST_ACCEPTED)
    assert last_good is not None and last_good.date() == lapsed_on


def test_a_2034_epoch_is_not_recognised_by_any_rule_in_this_module():
    """Not merely missed by the epoch branch — missed by the format loop too.

    An 11-digit or 2-leading epoch falls through `_EPOCH_RE` and then through all
    seven strptime formats, so there is no second line of defence. If this file
    is still reading epochs in 2034 the pattern has to widen to `^[12]\\d{9}$`
    (good to 2033 -> 2065) and this test is where that change gets proven.
    """
    assert tf.parse_timestamp(EPOCH_IN_2034) is None
    assert not tf._EPOCH_RE.match(EPOCH_IN_2034)
    for fmt in tf.TIMESTAMP_FORMATS:
        with pytest.raises(ValueError):
            datetime.strptime(EPOCH_IN_2034, fmt)


def test_an_expired_epoch_degrades_silently_which_is_the_reason_to_test_it_now():
    """The failure is a flag, not an exception — so it is invisible per-row.

    The row survives (the grain is sacred), created_at is NULL, and the only
    trace is `created_at_unparsed`. Nothing about that reads as 'a parsing rule
    reached its end date'. On a full load MIN_CREATED_AT_PARSED would catch the
    collapse; on a partial batch nothing would.
    """
    row = tf.transform_row({"created_at": EPOCH_IN_2034}, {})
    assert row["created_at"] is None
    assert "created_at_unparsed" in str(row["quality_flags"])


def test_created_at_parse_rate(silver):
    """10,250 of 10,280. The 30 failures are the documented sentinels."""
    assert int(silver["created_at"].notna().sum()) == 10_250


def test_resolved_at_parse_rate(silver):
    """5,319 parse; 4,961 (48.3%) are blank or a sentinel."""
    assert int(silver["resolved_at"].notna().sum()) == 5_319


def test_epochs_are_all_recovered(raw_rows):
    """501 raw epochs in created_at. This is the set pandas silently drops."""
    epochs = [r["created_at"] for r in raw_rows if tf._EPOCH_RE.match(r["created_at"].strip())]
    assert len(epochs) == 501
    assert all(tf.parse_timestamp(e) is not None for e in epochs)


def test_parse_rate_floor_fails_loudly(bronze_frame, monkeypatch):
    """A dependency that breaks a format must fail the build, not empty a column.

    Simulated by disabling every format except ISO-space, which is exactly what
    a bare `pd.to_datetime` does to this column.
    """
    monkeypatch.setattr(tf, "TIMESTAMP_FORMATS", ("%Y-%m-%d %H:%M:%S",))
    with pytest.raises(AssertionError, match="parse rate collapsed"):
        tf.transform(bronze_frame, category_map={})


# --------------------------------------------------------------------------- #
# Ambiguous dates — parsed month-first, and flagged as a decision
# --------------------------------------------------------------------------- #


def test_ambiguous_dates_are_detected():
    assert tf.is_ambiguous_date("02/03/2025") is True  # could be 2 Mar or 3 Feb
    assert tf.is_ambiguous_date("02-02-2025 18:00:26") is True
    assert tf.is_ambiguous_date("02/14/2025 08:16 AM") is False  # 14 cannot be a month
    assert tf.is_ambiguous_date("2024-10-24 14:32:10") is False  # ISO, unambiguous
    assert tf.is_ambiguous_date("28-Feb-2024 17:03") is False  # named month


def test_slash_dates_are_read_month_first():
    """The evidence is one-sided, and this pins the reading."""
    assert tf.parse_timestamp("02/14/2025 08:16 AM") == datetime(2025, 2, 14, 8, 16)
    assert tf.parse_timestamp("03-20-2024 20:39:48") == datetime(2024, 3, 20, 20, 39, 48)


def test_month_first_evidence_is_one_sided(raw_rows):
    """1,450 slash dates are provably month-first; ZERO are provably day-first.

    Asserted rather than asserted-in-a-comment: if a future file reverses this,
    the month-first choice stops being justified and this test says so.
    """
    provably_month = provably_day = ambiguous = 0
    for row in raw_rows:
        match = tf._NUMERIC_DATE_RE.match(row["created_at"].strip())
        if not match:
            continue
        first, second = int(match.group(1)), int(match.group(2))
        if first > 12:
            provably_day += 1
        elif second > 12:
            provably_month += 1
        else:
            ambiguous += 1
    assert provably_day == 0
    assert provably_month == 1_450 + 413  # slash form + dash form
    assert ambiguous == 957 + 285


def test_ambiguous_dates_are_flagged(silver):
    """1,797, not the 1,805 this originally pinned.

    The earlier number included 8 rows of '00/00/0000'. That value matches the
    numeric-date shape and satisfies both `<= 12` checks, so it was flagged
    `ambiguous_date` — asserting a reading had been chosen when in fact nothing
    parsed at all. A value that is not a date cannot be an ambiguous one.

    Found by the data-quality agent's profiler, which surfaced '00/00/0000' as
    its own shape bucket. The agent's own proposed *rules* were all either
    already implemented or wrong; the deterministic profiler feeding it is what
    caught this.
    """
    flagged = silver["quality_flags"].str.contains("ambiguous_date").sum()
    assert int(flagged) == 1_797


def test_a_non_date_is_never_called_ambiguous(silver):
    """The regression guard for the above: '00/00/0000' must not parse AND must
    not be flagged ambiguous. It should carry created_at_unparsed instead."""
    from pipeline.transform import is_ambiguous_date, parse_timestamp

    assert parse_timestamp("00/00/0000") is None
    assert is_ambiguous_date("00/00/0000") is False
    # ...while a genuinely undecidable value still is flagged
    assert is_ambiguous_date("02/03/2025") is True


# --------------------------------------------------------------------------- #
# Negative durations — flagged, NEVER swapped
# --------------------------------------------------------------------------- #


def test_negative_duration_nulls_the_span_and_keeps_both_timestamps(silver):
    inverted = silver[silver["quality_flags"].str.contains("negative_duration")]
    assert len(inverted) == 1_866
    assert inverted["created_at"].notna().all()
    assert inverted["resolved_at"].notna().all()
    assert inverted["resolution_hours"].isna().all()


def test_timestamps_are_not_swapped(silver):
    """The repair that must NOT happen.

    Swapping would make resolution_hours positive and the row look clean. Some
    of these inversions are our own artifacts from the ambiguous month-first
    reading, so swapping would launder a parse bug into fabricated data — data
    that is indistinguishable from real and impossible to audit afterwards.
    """
    inverted = silver[silver["quality_flags"].str.contains("negative_duration")]
    assert (inverted["resolved_at"] < inverted["created_at"]).all()


def test_inversion_rate(silver):
    """1,866 of the 5,319 rows where both timestamps parse — 35.1%."""
    both = silver["created_at"].notna() & silver["resolved_at"].notna()
    assert int(both.sum()) == 5_319
    inverted = int((silver.loc[both, "resolved_at"] < silver.loc[both, "created_at"]).sum())
    assert inverted == 1_866
    assert round(inverted / int(both.sum()) * 100, 1) == 35.1


def test_resolution_hours_is_never_negative(silver):
    assert (silver["resolution_hours"].dropna() >= 0).all()


# --------------------------------------------------------------------------- #
# The note classifier — ORDER IS LOAD-BEARING
# --------------------------------------------------------------------------- #


def test_note_classifier_partitions_with_zero_fallthrough(silver, raw_rows):
    """823 duplicates / 3,204 still-open / 4,678 resolved / 1,575 unknown."""
    counts = silver["is_resolved"].value_counts(dropna=False).to_dict()
    resolved = counts.get(True, 0)
    unresolved = counts.get(False, 0)
    unknown = int(silver["is_resolved"].isna().sum())

    duplicates = sum(
        1
        for r in raw_rows
        if r["resolution_notes"].strip() and tf._DUPLICATE_RE.search(r["resolution_notes"])
    )
    assert duplicates == 823
    assert unresolved == 823 + 3_204
    assert resolved == 4_678
    assert unknown == 1_575
    assert resolved + unresolved + unknown == EXPECTED_ROWS


def test_note_classifier_order_the_catch_all_must_be_last(raw_rows):
    """THE REGRESSION TEST. Move the catch-all up and 823 rows silently flip.

    Every duplicate note reads "Duplicate of ticket #N. Closing." Rule 3 is an
    unconditional `return True`, so if it is evaluated before the duplicate
    rule, all 823 closed-as-duplicate tickets are reported as resolved. Nothing
    raises, no count changes, and the resolved rate moves by 8 points.
    """

    def broken(note: str | None) -> bool | None:
        # The catch-all hoisted above the duplicate rule — the exact mistake.
        if note is None or not note.strip():
            return None
        return not tf._UNRESOLVED_RE.search(note)

    notes = [r["resolution_notes"] for r in raw_rows]
    correct = sum(1 for n in notes if tf.classify_resolution(n) is True)
    damaged = sum(1 for n in notes if broken(n) is True)

    assert correct == 4_678
    assert damaged == 4_678 + 823, "the catch-all stole every duplicate"
    assert damaged - correct == 823


def test_every_duplicate_note_ends_in_closing(raw_rows):
    """Why the ordering bug is invisible: the notes look finished."""
    dups = [
        r["resolution_notes"]
        for r in raw_rows
        if r["resolution_notes"].strip() and tf._DUPLICATE_RE.search(r["resolution_notes"])
    ]
    assert len(dups) == 823
    assert all(n.strip().endswith("Closing.") for n in dups)


def test_duplicate_rung_and_unresolved_rung_do_not_overlap(raw_rows):
    """Measured, not assumed.

    On THIS file the two non-default rules are disjoint, so swapping rules 1 and
    2 happens to be harmless. The dangerous ordering is the catch-all, tested
    above. Asserting the disjointness keeps that scoping honest — if a future
    file makes them overlap, the rule order between them starts to matter and
    this test fails first.
    """
    overlap = sum(
        1
        for r in raw_rows
        if tf._DUPLICATE_RE.search(r["resolution_notes"])
        and tf._UNRESOLVED_RE.search(r["resolution_notes"])
    )
    assert overlap == 0


@pytest.mark.parametrize(
    "note,expected",
    [
        ("Duplicate of ticket #3098. Closing.", False),
        ("Temporary fix applied. Permanent repair scheduled.", False),
        ("Vendor called. Scheduled for Thursday.", False),
        ("Parts on order. ETA 2 business days.", False),
        ("Issue could not be reproduced. Monitoring.", False),
        ("fixed", True),
        ("done", True),
        ("Completed. Took 2.7 hours on site.", True),
        ("Resolved by Joe (in-house).", True),
        ("Resolved. Root cause: faulty wiring.", True),
        ("Dispatched technician. Fixed on site. Replaced motor.", True),
        ("", None),
        ("   ", None),
        (None, None),
    ],
)
def test_note_classification_by_example(note, expected):
    assert tf.classify_resolution(note) is expected


def test_blank_notes_are_unknown_not_unresolved(silver):
    """1,575 rows. 'We were not told' is not 'it is not fixed'."""
    assert int(silver["is_resolved"].isna().sum()) == 1_575


def test_notes_collapse_to_a_small_template_set(raw_rows):
    """The premise of classifying with three regexes instead of an LLM.

    resolution_notes is not free text: normalising digits collapses all 8,705
    non-blank notes to a few dozen templates. Small and closed means a regex is
    exact, auditable and free, where a model would be approximate and metered.
    """
    import re

    templates = {
        re.sub(r"\d+", "N", r["resolution_notes"])
        for r in raw_rows
        if r["resolution_notes"].strip()
    }
    assert len(templates) <= 60


def test_status_and_notes_disagree_on_4505_rows(silver, raw_rows):
    """The headline finding. Silver keeps both readings rather than picking."""
    status_says_done = silver["status"].isin(["Resolved", "Closed"])
    notes = silver["is_resolved"]
    comparable = notes.notna()
    disagreements = int((notes[comparable] != status_says_done[comparable]).sum())
    assert disagreements == 4_505
    assert round(disagreements / EXPECTED_ROWS * 100, 1) == 43.8


def test_raw_status_is_preserved(silver, raw_rows):
    """Half the finding. Deriving is_resolved must not overwrite the source."""
    assert set(silver["status"].dropna()) >= {
        "Open",
        "In Progress",
        "Resolved",
        "Closed",
        "Escalated",
        "Pending Vendor",
    }


# --------------------------------------------------------------------------- #
# Duplicate claims — parsed and flagged, never merged
# --------------------------------------------------------------------------- #


def test_dup_target_is_parsed():
    assert tf.parse_dup_target("Duplicate of ticket #3098. Closing.") == 3098
    assert tf.parse_dup_target("Duplicate of ticket #10623. Closing.") == 10623
    assert tf.parse_dup_target("fixed") is None
    assert tf.parse_dup_target("") is None


def test_all_823_duplicate_claims_yield_a_target(silver):
    assert int(silver["dup_claim_target"].notna().sum()) == 823
    flagged = silver["quality_flags"].str.contains("unverified_dup_claim").sum()
    assert int(flagged) == 823


def test_duplicate_claims_merge_nothing(silver):
    """823 claims, 823 rows still present. Every one keeps its own row."""
    claimed = silver[silver["dup_claim_target"].notna()]
    assert len(claimed) == 823
    assert len(silver) == EXPECTED_ROWS


# --------------------------------------------------------------------------- #
# Cost
# --------------------------------------------------------------------------- #


def test_currency_prefix_is_stripped_before_the_sentinel_test():
    """993 rows are '$'-prefixed. Testing for numeric first would drop them all."""
    assert tf.parse_cost("$3065.86") == (3065.86, True)
    assert tf.parse_cost("$150.95") == (150.95, True)
    assert tf.parse_cost("1234.56") == (1234.56, True)
    # Thousands separators do not occur in this file, but stripping them is
    # free and one delivery away from being needed.
    assert tf.parse_cost("$1,234.56") == (1234.56, True)


def test_dollar_rows_are_recovered(raw_rows, silver):
    dollar_rows = [i for i, r in enumerate(raw_rows) if r["cost"].startswith("$")]
    assert len(dollar_rows) == 993
    assert silver.iloc[dollar_rows]["cost_usd"].notna().all()


@pytest.mark.parametrize("sentinel", ["", "N/A", "TBD", "error", "NULL"])
def test_cost_sentinels_become_null(sentinel):
    assert tf.parse_cost(sentinel) == (None, False)


def test_negative_cost_is_impossible_so_it_is_nulled():
    """No refund column exists, so a negative has no physical reading."""
    assert tf.parse_cost("-1") == (None, False)
    assert tf.parse_cost("-999") == (None, False)


def test_zero_cost_is_kept():
    """THE ASYMMETRY. Demotion requires impossibility, not unusualness.

    A job that cost nothing is surprising; an in-house fix plausibly costs
    zero. Nulling it to be safe would discard 295 true observations and bias
    every average upward.
    """
    assert tf.parse_cost("0") == (0.0, True)
    assert tf.parse_cost("0.00") == (0.0, True)


def test_zero_costs_survive_the_full_transform(silver):
    assert int((silver["cost_usd"] == 0).sum()) == 295


def test_cost_null_and_flag_counts(silver):
    """3,633 sentinels + 192 (-1) + 3 (-999) = 3,828."""
    assert int(silver["cost_usd"].isna().sum()) == 3_828
    assert int(silver["quality_flags"].str.contains("cost_invalid").sum()) == 3_828


def test_cost_is_never_negative(silver):
    assert (silver["cost_usd"].dropna() >= 0).all()


# --------------------------------------------------------------------------- #
# SLA
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("good", [4, 8, 24, 48, 72])
def test_real_sla_values_survive(good):
    assert tf.parse_sla(str(good)) == (good, True)


@pytest.mark.parametrize("code", ["999", "0", "-1", "N/A", "NULL", ""])
def test_sla_codes_become_null(code):
    """999 = 'no SLA applies', 0 = unset, -1 = error. None is a duration."""
    assert tf.parse_sla(code) == (None, False)


def test_sla_domain_after_transform(silver):
    assert set(silver["sla_hours"].dropna().unique()) == {4, 8, 24, 48, 72}
    assert int(silver["sla_hours"].isna().sum()) == 4_136


def test_the_sla_mean_is_31_not_104(raw_rows, silver):
    """The highest-impact numeric call in the layer.

    Averaging everything that parses as a number gives 104.0 hours, because 557
    rows carry the 999 no-SLA code. The clean-domain mean is 31.2. A dashboard
    built on the first number is wrong by a factor of three.
    """
    naive = []
    for row in raw_rows:
        try:
            naive.append(float(row["sla_hours"].strip()))
        except ValueError:
            continue
    assert len(naive) == 7_194
    assert round(sum(naive) / len(naive), 1) == 104.0

    clean = silver["sla_hours"].dropna()
    assert len(clean) == 6_144
    assert round(float(clean.mean()), 1) == 31.2


def test_no_sla_tickets_are_not_trivially_compliant(raw_rows, silver):
    """All 557 would 'meet' a 999-hour target. They score NULL instead."""
    no_sla = [i for i, r in enumerate(raw_rows) if r["sla_hours"].strip() == "999"]
    assert len(no_sla) == 557
    assert silver.iloc[no_sla]["sla_hours"].isna().all()
    assert silver.iloc[no_sla]["sla_met"].isna().all()


def test_sla_met_is_tri_state():
    """Unknown is NOT breached, and it is not met either."""
    assert tf.sla_met(3.0, 4) is True
    assert tf.sla_met(9.0, 4) is False
    assert tf.sla_met(None, 4) is None  # never resolved
    assert tf.sla_met(3.0, None) is None  # no SLA set
    assert tf.sla_met(None, None) is None
    assert tf.sla_met(4.0, 4) is True  # the boundary is inclusive


def test_sla_met_is_null_wherever_it_cannot_be_known(silver):
    known = silver["resolution_hours"].notna() & silver["sla_hours"].notna()
    assert silver.loc[~known, "sla_met"].isna().all()
    assert silver.loc[known, "sla_met"].notna().all()


# --------------------------------------------------------------------------- #
# Priority — 22 spellings, 5 concepts, one dict
# --------------------------------------------------------------------------- #

ALL_22_SPELLINGS = [
    "hi", "high", "HIGH", "High",
    "crit", "critical", "CRITICAL", "Critical",
    "lo", "low", "LOW", "Low",
    "med", "MED", "Medium", "medium",
    "Normal",
    "urgent!!!", "ASAP",
    "???", "null", "",
]


def test_every_source_spelling_is_accounted_for(raw_rows):
    """Exactly 22 distinct spellings, and this list is all of them."""
    seen = {r["priority"] for r in raw_rows}
    assert len(seen) == 22
    assert seen == set(ALL_22_SPELLINGS)


def test_the_22_spellings_collapse_to_5_levels():
    mapped = {tf.normalise_priority(p) for p in ALL_22_SPELLINGS}
    assert mapped == {"CRITICAL", "HIGH", "MEDIUM", "LOW", "NORMAL", None}
    assert len(mapped - {None}) == 5


@pytest.mark.parametrize(
    "spelling,expected",
    [
        ("hi", "HIGH"), ("high", "HIGH"), ("HIGH", "HIGH"), ("High", "HIGH"),
        ("crit", "CRITICAL"), ("CRITICAL", "CRITICAL"), ("Critical", "CRITICAL"),
        ("lo", "LOW"), ("LOW", "LOW"), ("Low", "LOW"),
        ("med", "MEDIUM"), ("MED", "MEDIUM"), ("Medium", "MEDIUM"),
        ("Normal", "NORMAL"),
        ("urgent!!!", "CRITICAL"), ("ASAP", "CRITICAL"),
    ],
)
def test_priority_mapping_by_example(spelling, expected):
    assert tf.normalise_priority(spelling) == expected


@pytest.mark.parametrize("junk", ["???", "null", "", "   "])
def test_unmappable_priority_is_null_not_guessed(junk):
    assert tf.normalise_priority(junk) is None


def test_priority_is_a_dict_not_a_model():
    """Documentation of a deliberate choice, kept as an executable assertion.

    22 closed, enumerable values. A dict is deterministic, diffable in review,
    free, and correct by construction. An LLM here would be slower, metered,
    non-reproducible across runs, and would still need this exact table as its
    evaluation set. Knowing where NOT to use the model is the skill.
    """
    assert isinstance(tf.PRIORITY_MAP, dict)
    assert {"CRITICAL", "HIGH", "MEDIUM", "LOW", "NORMAL"} == tf.PRIORITY_CANONICAL


def test_priority_counts_after_transform(silver):
    assert int(silver["priority"].isna().sum()) == 1_090  # 1080 blank + 6 '???' + 4 'null'
    assert set(silver["priority"].dropna().unique()) == tf.PRIORITY_CANONICAL


# --------------------------------------------------------------------------- #
# Building
# --------------------------------------------------------------------------- #


def test_building_junk_is_canonicalised():
    assert tf.normalise_building("???") == ("UNKNOWN", False)
    assert tf.normalise_building("unknown") == ("UNKNOWN", False)
    assert tf.normalise_building("") == ("UNKNOWN", False)
    assert tf.normalise_building("test building") == ("UNKNOWN", False)
    assert tf.normalise_building("HQ Floor 2") == ("HQ Floor 2", True)


def test_building_has_17_real_values_plus_unknown(silver):
    values = set(silver["building"].unique())
    assert "UNKNOWN" in values
    assert len(values - {"UNKNOWN"}) == 17
    assert int(silver["quality_flags"].str.contains("building_unknown").sum()) == 30
    assert silver["building"].notna().all()  # NOT NULL in the DDL


# --------------------------------------------------------------------------- #
# Column-swap repair
# --------------------------------------------------------------------------- #


def test_swap_detection_fires_on_exactly_46(raw_rows):
    hits = [r for r in raw_rows if tf.needs_category_swap(r["category"], r["description"])]
    assert len(hits) == 46


def test_swap_repair_is_flagged(silver):
    assert int(silver["quality_flags"].str.contains("category_swap_repaired").sum()) == 46


def test_swap_thresholds_sit_in_a_clean_gap(raw_rows):
    """The cut is not a guess: nothing legitimate is anywhere near it.

    The longest genuine category is 19 characters; the shortest transposed one
    is 30. Any threshold in 20..29 selects the same 46 rows, so the rule has a
    10-character margin rather than sitting on a boundary.
    """
    swapped = [r for r in raw_rows if tf.needs_category_swap(r["category"], r["description"])]
    normal = [r for r in raw_rows if not tf.needs_category_swap(r["category"], r["description"])]
    assert max(len(r["category"]) for r in normal) == 19
    assert min(len(r["category"]) for r in swapped) == 30


def test_swap_actually_exchanges_the_values(silver, raw_rows):
    idx = [
        i for i, r in enumerate(raw_rows)
        if tf.needs_category_swap(r["category"], r["description"])
    ]
    for i in idx[:10]:
        assert silver.iloc[i]["category"] == raw_rows[i]["description"]
        assert silver.iloc[i]["description"] == raw_rows[i]["category"]


def test_swap_repair_shrinks_the_agent_workload(raw_rows):
    """A deterministic repair worth running BEFORE any model sees the column.

    115 distinct raw categories, but 46 of them are transposed descriptions.
    Repairing first leaves 71 real values — a 38% smaller mapping job, and 46
    fewer chances for a model to invent a category from a sentence.
    """
    before = len({r["category"] for r in raw_rows})
    after = len(
        {
            (r["description"] if tf.needs_category_swap(r["category"], r["description"])
             else r["category"])
            for r in raw_rows
        }
    )
    assert before == 115
    assert after == 71


def test_swap_runs_before_test_row_detection(silver, raw_rows):
    """Ordering: downstream rules must see the corrected columns."""
    idx = [
        i for i, r in enumerate(raw_rows)
        if tf.needs_category_swap(r["category"], r["description"])
    ]
    assert not silver.iloc[idx]["is_test_row"].any()


# --------------------------------------------------------------------------- #
# Test-data leakage
# --------------------------------------------------------------------------- #


def test_test_rows_are_marked(silver):
    assert int(silver["is_test_row"].sum()) == 21


def test_test_rows_are_kept_not_dropped(silver):
    """They stay in silver, fully typed. Only gold excludes them."""
    tests = silver[silver["is_test_row"]]
    assert len(tests) == 21
    assert len(silver) == EXPECTED_ROWS


@pytest.mark.parametrize(
    "category,building,submitted_by,description",
    [
        ("DELETE ME", "HQ Floor 1", "J. Smith", "broken"),
        ("HVAC", "test building", "J. Smith", "broken"),
        ("HVAC", "HQ Floor 1", "test", "broken"),
        ("HVAC", "HQ Floor 1", "J. Smith", "IGNORE THIS ROW"),
        ("HVAC", "HQ Floor 1", "J. Smith", "."),
    ],
)
def test_test_row_markers(category, building, submitted_by, description):
    assert tf.is_test_row(category, building, submitted_by, description) is True


def test_admin_and_system_are_not_test_rows():
    """12 real tickets a blanket 'suspicious username' rule would discard.

    Automated ticket creation is a real business event — those tickets have
    real costs and real SLAs. 'admin' and 'system' name a process, not a test.
    """
    assert tf.is_test_row("HVAC", "HQ Floor 1", "admin", "AC unit down") is False
    assert tf.is_test_row("HVAC", "HQ Floor 1", "system", "AC unit down") is False


def test_the_username_never_decides_the_verdict(raw_rows):
    """The precise property, and it is narrower than 'admin rows are real'.

    MEASURED, and it corrects a tempting overstatement: 6 of these 12 rows ARE
    test rows — but on independent evidence (category 'DELETE ME', description
    '.' or 'IGNORE THIS ROW'), never because of the username. Substituting a
    neutral name must not flip a single verdict. That is what 'admin is not a
    test marker' actually means; asserting the 12 rows are all genuine would be
    false on this data.
    """
    idx = [i for i, r in enumerate(raw_rows) if r["submitted_by"] in ("admin", "system")]
    assert len(idx) == 12
    for i in idx:
        row = raw_rows[i]
        with_username = tf.is_test_row(
            row["category"], row["building"], row["submitted_by"], row["description"]
        )
        with_neutral_name = tf.is_test_row(
            row["category"], row["building"], "J. Smith", row["description"]
        )
        assert with_username == with_neutral_name


def test_a_blanket_username_rule_would_discard_six_real_tickets(raw_rows):
    """What the rule we did NOT write would have cost."""
    idx = [i for i, r in enumerate(raw_rows) if r["submitted_by"] in ("admin", "system")]
    genuine = [
        i
        for i in idx
        if not tf.is_test_row(
            raw_rows[i]["category"],
            raw_rows[i]["building"],
            raw_rows[i]["submitted_by"],
            raw_rows[i]["description"],
        )
    ]
    assert len(genuine) == 6


def test_a_broken_ticket_id_is_not_evidence_of_a_test_row(raw_rows, silver):
    """22 rows carry a sentinel id. The id is nulled; the row is kept and typed.

    Again narrower than it looks: 15 of the 22 ARE test rows on other evidence.
    The property that holds is structural — ticket_id is not an input to the
    test-row rule at all, so a broken key can never by itself condemn a row.
    """
    import inspect

    idx = [i for i, r in enumerate(raw_rows) if r["ticket_id"].strip() in ("", "N/A", "NULL")]
    assert len(idx) == 22
    assert silver.iloc[idx]["ticket_id"].isna().all()
    assert len(silver) == EXPECTED_ROWS  # all 22 kept

    # ticket_id is not a parameter of the rule, so it cannot influence it.
    assert "ticket_id" not in inspect.signature(tf.is_test_row).parameters

    genuine = [i for i in idx if not silver.iloc[i]["is_test_row"]]
    assert len(genuine) == 7


# --------------------------------------------------------------------------- #
# Category mapping
# --------------------------------------------------------------------------- #


def test_missing_seed_leaves_raw_values_and_flags_them(silver):
    """The agent has not been built. The pipeline still runs end to end."""
    assert int(silver["quality_flags"].str.contains("category_unmapped").sum()) == EXPECTED_ROWS


def test_absent_seed_file_is_not_an_error(tmp_path):
    assert tf.load_category_map(tmp_path / "nope.csv") == {}


def test_seed_file_is_applied_when_present(bronze_frame):
    """Dropping the seed in later must need no code change.

    The canonical name deliberately does NOT collide with any raw value, so the
    count measures rows the map actually touched rather than rows that happened
    to already read that way.
    """
    mapping = {"hvac": "CLIMATE", "a/c": "CLIMATE", "ac": "CLIMATE"}
    out = tf.transform(bronze_frame, category_map=mapping).frame
    # 'hvac' 122 + 'HVAC' 108 + 'AC' 117 + 'A/C' 109
    assert int((out["category"] == "CLIMATE").sum()) == 456
    assert int(out["quality_flags"].str.contains("category_unmapped").sum()) == EXPECTED_ROWS - 456


def test_category_lookup_is_case_insensitive(tmp_path):
    seed = tmp_path / "m.csv"
    seed.write_text("raw_value,canonical\nHVAC,Climate\n")
    assert tf.load_category_map(seed) == {"hvac": "Climate"}


# --------------------------------------------------------------------------- #
# The approval gate — enforcement, and the measurement that argues with it
#
# `load_category_map` refuses a model-decided row below CONFIDENCE_FLOOR unless a
# human countersigned it. The awkward part, and the reason these tests exist in
# this shape: `make eval` measured that confidence does NOT predict correctness
# on this set (sub-0.9 4/4 correct, 0.9-and-above 26/27, the one error at 1.00).
# So the tests below assert two things at once — the gate really withholds, and
# the committed seed's output is unchanged because a human signed the four rows
# the floor would otherwise have taken. Either half alone would be a half-truth.
# --------------------------------------------------------------------------- #

_GATED_HEADER = "raw_value,canonical,decided_by,tickets,confidence,countersigned_by\n"


def _gated_seed(tmp_path, *rows: str, header: str = _GATED_HEADER):
    seed = tmp_path / "category_map.csv"
    seed.write_text(header + "".join(row + "\n" for row in rows))
    return seed


def test_an_uncountersigned_model_row_below_the_floor_never_reaches_the_mapping(tmp_path):
    """The gate is the point. A convention nothing enforces is a note."""
    seed = _gated_seed(
        tmp_path,
        "Misc,GENERAL,model,176,0.80,",
        "Exterminator,PEST,model,276,1.00,",
    )
    assert tf.load_category_map(seed) == {"exterminator": "PEST"}


def test_a_countersigned_model_row_below_the_floor_is_admitted(tmp_path):
    """A human's name is a better signal than the model's opinion of itself.

    Same row, same 0.80, opposite outcome — so what admits it is the review, not
    the number, which is exactly the claim the eval measurement supports.
    """
    seed = _gated_seed(tmp_path, "Misc,GENERAL,model,176,0.80,ujjwal.gupta")
    assert tf.load_category_map(seed) == {"misc": "GENERAL"}


def test_a_code_decided_row_is_never_subject_to_the_confidence_floor(tmp_path):
    """'hvac' -> HVAC is an identity match, not a judgement.

    Sending it to review would train a reviewer to wave rows through, which is
    how a gate becomes a rubber stamp. The 0.10 here is deliberately absurd: even
    then the floor must not apply, because `decided_by` says no model was asked.
    """
    seed = _gated_seed(tmp_path, "hvac,HVAC,code,122,0.10,")
    assert tf.load_category_map(seed) == {"hvac": "HVAC"}


def test_a_human_decided_row_is_never_subject_to_the_confidence_floor(tmp_path):
    """`decided_by = human` IS the review — 'DELETE ME' -> TEST in the real seed.

    Gating it would demand a countersignature on a row a human wrote by hand,
    which is a checkpoint asking someone to approve their own decision.
    """
    seed = _gated_seed(tmp_path, "DELETE ME,TEST,human,5,0.00,")
    assert tf.load_category_map(seed) == {"delete me": "TEST"}


def test_the_floor_is_inclusive_so_a_row_exactly_at_it_is_admitted(tmp_path):
    """Not academic: 'Vertical Transport' (163 tickets) and 'cold' sit on 0.90.

    The prompt asks the model to go *below* 0.9 when it wants a human, so 0.90
    is the model declining to ask. Reading the floor as `<=` would withhold two
    rows the instruction says are fine.
    """
    seed = _gated_seed(tmp_path, "Vertical Transport,ELEVATOR,model,163,0.90,")
    assert tf.load_category_map(seed) == {"vertical transport": "ELEVATOR"}
    assert tf.CONFIDENCE_FLOOR == 0.9


def test_a_model_row_with_no_recorded_confidence_fails_closed(tmp_path):
    """'We do not know how sure it was' is not 'it was sure'.

    The alternative — admit when the column is blank — makes the entire gate
    removable by deleting one header field, which is the same as not having one.
    """
    seed = _gated_seed(
        tmp_path,
        "Misc,GENERAL,model,176,,",
        "Other,GENERAL,model,166,not-a-number,",
        "Exterminator,PEST,model,276,1.00,",
    )
    assert tf.load_category_map(seed) == {"exterminator": "PEST"}


def test_a_seed_written_before_the_countersign_column_existed_still_loads(tmp_path):
    """Every column the gate reads is optional, and this is the proof.

    The first version of this file had two columns. A seed like that has no
    `decided_by`, so nothing is model-decided, so nothing is withheld — the gate
    cannot retroactively condemn rows that predate it.
    """
    seed = _gated_seed(
        tmp_path,
        "HVAC,Climate",
        "Misc,General",
        header="raw_value,canonical\n",
    )
    assert tf.load_category_map(seed) == {"hvac": "Climate", "misc": "General"}


def test_every_withheld_row_is_named_in_the_log_with_its_confidence(tmp_path, caplog):
    """A gate that withholds silently is the failure this repo is built to avoid.

    Same shape as a mistyped quality flag: rows disappear, nothing raises, and
    the dashboard reads as healthy. The warning has to carry the raw value, the
    mapping it refused and the number it refused it on, or the next person sees
    517 tickets go unmapped and no reason anywhere.
    """
    seed = _gated_seed(
        tmp_path,
        "Misc,GENERAL,model,176,0.80,",
        "Other,GENERAL,model,166,0.50,",
        "Exterminator,PEST,model,276,1.00,",
    )
    with caplog.at_level(logging.WARNING, logger="pipeline.transform"):
        tf.load_category_map(seed)

    logged = caplog.text
    assert "'Misc' -> GENERAL" in logged
    assert "0.80" in logged and "'Other' -> GENERAL" in logged and "0.50" in logged
    assert "Exterminator" not in logged  # admitted rows are not noise in a warning
    assert "countersigned_by" in logged  # and the message says how to admit them


def test_the_committed_seed_maps_exactly_what_it_mapped_before_the_gate_existed():
    """THE 'OUTPUT UNCHANGED' CLAIM, ASSERTED RATHER THAN WRITTEN DOWN.

    tests/fixtures/category_golden.csv is a frozen byte copy of this seed from
    before the gate was added, and it has no countersign columns at all. Reading
    it the way `load_category_map` read the seed *then* — raw_value -> canonical,
    lowercased, no gate — must give the same 54 entries the gated reader gives
    now. If a future edit removes a countersignature, or moves the floor, this
    fails and names the difference instead of 517 tickets quietly unmapping.
    """
    golden = ROOT / "tests" / "fixtures" / "category_golden.csv"
    with golden.open(newline="", encoding="utf-8") as fh:
        before = {
            row["raw_value"].strip().lower(): row["canonical"].strip()
            for row in csv.DictReader(fh)
        }

    assert tf.load_category_map() == before
    assert len(before) == 54  # 70 seed rows, 54 distinct lowercased keys


def test_the_four_sub_floor_rows_in_the_committed_seed_are_all_countersigned():
    """Names them, so the set the gate depends on cannot grow unnoticed.

    Four rows, 517 tickets. A fifth sub-floor row arriving from a re-run without
    a signature is a real change in what silver publishes, and it should have to
    walk past this assertion rather than past a log line nobody read.
    """
    with tf.CATEGORY_MAP_FILE.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))

    sub_floor = [
        r
        for r in rows
        if r["decided_by"] == "model" and float(r["confidence"]) < tf.CONFIDENCE_FLOOR
    ]
    assert {r["raw_value"] for r in sub_floor} == {"???", "Maintenance", "Misc", "Other"}
    assert sum(int(r["tickets"]) for r in sub_floor) == 517
    for row in sub_floor:
        assert row["countersigned_by"], f"{row['raw_value']} is sub-floor and unsigned"
        # The signature has to carry its evidence, not just a name. The reason
        # cites the calibration split because that is why a human overrode a
        # threshold rather than deferring to it.
        assert "4/4" in row["countersign_reason"] and "26/27" in row["countersign_reason"]


def test_withholding_the_four_sub_floor_rows_would_cost_517_tickets(bronze_frame):
    """What a naive confidence gate would actually do, measured on the real file.

    This is the number that makes the countersignatures worth writing rather
    than a formality: `category_unmapped` goes 5 -> 522 and 89 rows that were
    otherwise clean become flagged — and the eval says all four mappings are
    correct. A gate that fires on this signal alone destroys information to
    enforce a rule its own measurement does not support.
    """
    admitted = tf.load_category_map()
    naive = {k: v for k, v in admitted.items() if k not in {"???", "maintenance", "misc", "other"}}
    assert len(admitted) - len(naive) == 4

    with_signatures = tf.transform(bronze_frame, category_map=admitted)
    without = tf.transform(bronze_frame, category_map=naive)
    assert with_signatures.flag_counts["category_unmapped"] == 5
    assert without.flag_counts["category_unmapped"] == 5 + 517
    assert int((without.frame["quality_flags"] != "").sum()) - int(
        (with_signatures.frame["quality_flags"] != "").sum()
    ) == 89


def test_a_withheld_mapping_is_flagged_downstream_rather_than_lost(tmp_path):
    """End to end: the gate's refusal has to be visible in the data too.

    Withholding is not deleting. The ticket keeps its raw category and picks up
    `category_unmapped`, so a withheld row is countable in silver rather than
    indistinguishable from a value the agent never saw.
    """
    seed = _gated_seed(tmp_path, "Misc,GENERAL,model,176,0.80,")
    frame = pd.DataFrame(
        [{"source_file": "f.csv", "source_row": 1, "category": "Misc", "created_at": "2024-01-01"}]
    )
    out = tf.transform(frame, category_map=tf.load_category_map(seed)).frame
    assert out.iloc[0]["category"] == "Misc"
    assert "category_unmapped" in out.iloc[0]["quality_flags"]


# --------------------------------------------------------------------------- #
# Quality flags — the vocabulary is CLOSED
# --------------------------------------------------------------------------- #


def test_flag_vocabulary_is_closed(silver):
    """Every flag actually emitted is a declared member.

    An unconstrained flag string is a silent-forever bug: `quality_flags LIKE
    '%negatve_duration%'` matches nothing, raises nothing, and reads as
    'no problems found'.
    """
    emitted: set[str] = set()
    for value in silver["quality_flags"]:
        if value:
            emitted.update(value.split(tf.FLAG_SEP))
    assert emitted <= tf.FLAG_VOCABULARY

    # Every flag but ONE fires on this delivery, and the exception is named rather
    # than the assertion relaxed to `<=`: a flag that quietly stops firing must
    # still fail this test. resolution_note_unrecognised is 0 here BY DESIGN --
    # it exists to catch a note vocabulary this file does not contain, and the
    # drift alarm reported it as NEW(0) on the run that shipped it.
    assert tf.FLAG_VOCABULARY - emitted == {"resolution_note_unrecognised"}


def test_undeclared_flag_raises_immediately():
    flags = tf._Flags()
    with pytest.raises(AssertionError, match="not in FLAG_VOCABULARY"):
        flags.add("negatve_duration")  # deliberate typo


def test_flags_are_deduplicated():
    flags = tf._Flags()
    flags.add("cost_invalid")
    flags.add("cost_invalid")
    assert flags.render() == "cost_invalid"


def test_clean_rows_have_an_empty_flag_string(silver):
    assert silver["quality_flags"].notna().all()
    assert silver["quality_flags"].map(lambda s: isinstance(s, str)).all()


def test_flag_counts_are_reported(result):
    assert result.flag_counts["negative_duration"] == 1_866
    assert result.flag_counts["category_swap_repaired"] == 46
    assert result.flag_counts["unverified_dup_claim"] == 823
    assert set(result.flag_counts) == set(tf.FLAG_VOCABULARY)


# --------------------------------------------------------------------------- #
# Shape and purity
# --------------------------------------------------------------------------- #


def test_output_has_the_expected_columns(silver):
    assert tuple(silver.columns) == tf.SILVER_COLUMNS


def test_lineage_key_is_intact(silver, raw_rows):
    assert silver["source_row"].tolist() == [r["source_row"] for r in raw_rows]
    assert (silver["source_file"] == DATA_FILE.name).all()


def test_every_parser_accepts_none(bronze_frame):
    """A NULL from bronze is not an empty string, and must not crash.

    Reading through bronze.tickets, '' means "the cell was empty" and SQL NULL
    means "the source stopped sending this column". No column is absent in this
    file, so nothing here is exercised by the real load — which is exactly why
    it is worth a test: the first time a column drifts away must not be the
    first time this path runs.
    """
    assert tf.parse_timestamp(None) is None
    assert tf.parse_cost(None) == (None, False)
    assert tf.parse_sla(None) == (None, False)
    assert tf.normalise_priority(None) is None
    assert tf.normalise_building(None) == ("UNKNOWN", False)
    assert tf.classify_resolution(None) is None
    assert tf.parse_dup_target(None) is None
    assert tf.is_test_row(None, None, None, None) is False
    assert tf.needs_category_swap(None, None) is False


def test_a_fully_absent_column_still_produces_a_row():
    """Grain survives even a column vanishing from the source entirely."""
    frame = pd.DataFrame(
        [
            {
                "source_file": "f.csv",
                "source_row": 1,
                "created_at": "2024-01-01",
                "category": None,
                "priority": None,
                "cost": None,
                "sla_hours": None,
                "building": None,
                "description": None,
                "resolution_notes": None,
            }
        ]
    )
    out = tf.transform(frame, category_map={}).frame
    assert len(out) == 1
    assert out.iloc[0]["building"] == "UNKNOWN"
    assert out.iloc[0]["priority"] is None
    assert bool(out.iloc[0]["is_test_row"]) is False


def test_empty_string_and_none_agree_on_the_outcome():
    """Both are missing; they differ in provenance, not in the cleaned value."""
    assert tf.parse_cost("") == tf.parse_cost(None)
    assert tf.parse_sla("") == tf.parse_sla(None)
    assert tf.normalise_building("") == tf.normalise_building(None)


def test_transform_module_never_touches_a_database():
    """The structural property this whole file depends on.

    If transform.py grows a psycopg2 import, every rule above becomes
    untestable without Postgres and this suite stops being run.
    """
    import inspect

    source = inspect.getsource(tf)
    assert "psycopg2" not in source
    assert "connect(" not in source


# --------------------------------------------------------------------------- #
# Demonstrating the parse failures the explicit format list avoids
# --------------------------------------------------------------------------- #


def test_pandas_bare_to_datetime_silently_empties_the_column(raw_rows):
    """Not a test of our code — a demonstration of why it is not used.

    A bare `pd.to_datetime(col, errors='coerce')` locks onto one format and
    coerces the rest to NaT. It raises nothing; the column just gets emptier.
    """
    series = pd.Series([r["created_at"] for r in raw_rows])
    bare = pd.to_datetime(series, errors="coerce")
    assert int(bare.notna().sum()) < 3_000, "pandas parsed far fewer than our 10,250"

    ours = series.map(tf.parse_timestamp)
    assert int(ours.notna().sum()) == 10_250


def test_pandas_format_mixed_silently_drops_every_epoch(raw_rows):
    """`format='mixed'` does better but still loses all 501 raw epochs.

    An epoch is a valid integer, not a valid date string, so it is coerced to
    NaT without complaint. That is 501 tickets whose creation date vanishes.
    """
    series = pd.Series([r["created_at"] for r in raw_rows])
    mixed = pd.to_datetime(series, format="mixed", errors="coerce")

    epochs = series[series.str.match(r"^1\d{9}$")]
    assert len(epochs) == 501
    assert mixed[epochs.index].isna().all(), "format='mixed' dropped every epoch"
    assert epochs.map(tf.parse_timestamp).notna().all()


# --------------------------------------------------------------------------- #
# Storage bounds — a parser's `ok=True` must mean "silver can store this"
#
# Found by fuzzing the pipeline with hostile CSVs rather than by reading the code.
# Before these, parse_cost called '1e309' (which float() renders as inf) and forty
# nines valid, handed them to the INSERT, and Postgres aborted the ENTIRE silver
# load with `numeric field overflow`. One row killed 10,280 good ones, and
# cost_invalid -- the flag that exists for exactly this -- never fired, because the
# parser had already declared the value fine.
# --------------------------------------------------------------------------- #


def _numeric_precision_scale(column: str) -> tuple[int, int]:
    """Read NUMERIC(p, s) for a column straight out of sql/silver.sql."""
    ddl = (ROOT / "sql" / "silver.sql").read_text()
    match = re.search(rf"^\s*{column}\s+NUMERIC\((\d+),\s*(\d+)\)", ddl, re.MULTILINE)
    assert match, f"{column} is not a NUMERIC(p, s) column in sql/silver.sql any more"
    return int(match.group(1)), int(match.group(2))


def test_the_cost_ceiling_matches_the_column_that_stores_it():
    """MAX_COST_USD is derived from the DDL, not remembered alongside it.

    Reads NUMERIC(p, s) out of sql/silver.sql and recomputes the largest storable
    value. If somebody widens the column, this fails and points at the constant;
    if somebody narrows it, this fails before a load does.
    """
    precision, scale = _numeric_precision_scale("cost_usd")
    largest = float(10 ** (precision - scale)) - float(10**-scale)
    assert largest == tf.MAX_COST_USD, (
        f"cost_usd is NUMERIC({precision}, {scale}), so the ceiling is {largest}, "
        f"but MAX_COST_USD is {tf.MAX_COST_USD}"
    )


def test_a_cost_too_large_for_the_column_is_flagged_rather_than_fatal():
    """The exact ceiling is valid; one cent past it is cost_invalid, not a crash."""
    assert tf.parse_cost("9999999999.99") == (9_999_999_999.99, True)
    assert tf.parse_cost("10000000000.00") == (None, False)
    assert tf.parse_cost("1e10") == (None, False)
    assert tf.parse_cost("9" * 40 + ".99") == (None, False)


@pytest.mark.parametrize("text", ["inf", "-inf", "Infinity", "1e309", "nan", "NaN", "-nan"])
def test_infinity_and_nan_are_never_a_valid_cost(text):
    """float() parses all of these. Two of them then defeat every bound.

    `nan < 0` is False and `nan > MAX` is False, so a NaN satisfies any range check
    written without isfinite. It used to reach silver as a SQL NULL with NO flag,
    because silver._to_sql_value converts it -- a silent null, which is the single
    outcome this pipeline is written to prevent.
    """
    assert tf.parse_cost(text) == (None, False)


def test_the_dup_target_ceiling_is_what_integer_can_hold():
    """dup_claim_target is INTEGER in sql/silver.sql; 2^31-1 is the ceiling."""
    ddl = (ROOT / "sql" / "silver.sql").read_text()
    assert re.search(r"^\s*dup_claim_target\s+INTEGER", ddl, re.MULTILINE), (
        "dup_claim_target is no longer INTEGER — MAX_DUP_CLAIM_TARGET must follow it"
    )
    assert tf.MAX_DUP_CLAIM_TARGET == 2**31 - 1


def test_an_unstorable_dup_target_drops_the_number_and_keeps_the_claim():
    """The right loss: the claim is the finding, the pointer is only its subject.

    A note citing a ticket number INTEGER cannot hold is still a duplicate claim,
    and unverified_dup_claim must still fire on it. Only the unusable number goes.
    """
    huge = "Duplicate of ticket #99999999999. Closing."
    assert tf.parse_dup_target(huge) is None
    assert tf.parse_dup_target("Duplicate of ticket #3098. Closing.") == 3098

    row = tf.transform_row(
        {"resolution_notes": huge, "created_at": "2025-01-01 10:00:00"}, {}
    )
    assert row["dup_claim_target"] is None
    assert "unverified_dup_claim" in row["quality_flags"]


# --------------------------------------------------------------------------- #
# Resolution state: matched, not defaulted
#
# classify_resolution's rule 3 used to be `return not _UNRESOLVED_RE.search(note)`
# -- anything that was not a duplicate and did not match four literal phrases was
# RESOLVED. On this file that is the right answer, because the 4,678 rows it covers
# collapse to 32 templates and every one says so. But it was right by DEFAULT, and
# the default flatters: found by generating a delivery whose technicians write
# "Pending vendor" and watching every one of those tickets counted as resolved.
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "note",
    ["fixed", "done", "Completed. Took 2.5 hours on site.", "Resolved by Joe (in-house).",
     "Resolved. Root cause: faulty wiring.", "Replaced valve.", "Dispatched technician."],
)
def test_a_note_that_says_the_work_is_finished_reads_as_resolved(note):
    assert tf.classify_resolution(note) is True


@pytest.mark.parametrize(
    "note",
    ["Temporary fix applied.", "Scheduled for next week.", "Parts on order.",
     "Could not be reproduced.", "Duplicate of ticket #3098. Closing."],
)
def test_a_note_that_says_the_work_is_not_finished_reads_as_unresolved(note):
    assert tf.classify_resolution(note) is False


@pytest.mark.parametrize(
    "note", ["Pending vendor.", "Awaiting parts.", "Still investigating", "Escalated.", "???"]
)
def test_a_note_neither_vocabulary_knows_is_unknown_rather_than_resolved(note):
    """The fix. NULL, not True: "we cannot read this" and "it is fixed" are
    different facts, and only one belongs in a resolution rate."""
    assert tf.classify_resolution(note) is None


def test_an_unreadable_note_is_flagged_so_a_new_source_arrives_as_a_count(tmp_path):
    row = tf.transform_row(
        {"resolution_notes": "Pending vendor.", "created_at": "2025-01-01 10:00:00"}, {}
    )
    assert row["is_resolved"] is None
    assert "resolution_note_unrecognised" in row["quality_flags"]


def test_a_blank_note_is_unknown_but_NOT_flagged():
    """"We were not told" is an open ticket, not a data-quality problem. 1,575 rows."""
    row = tf.transform_row({"resolution_notes": "", "created_at": "2025-01-01 10:00:00"}, {})
    assert row["is_resolved"] is None
    assert "resolution_note_unrecognised" not in row["quality_flags"]


@pytest.mark.integration
def test_the_two_vocabularies_are_disjoint_and_complete_on_this_delivery(conn):
    """The measurement that made the change safe, re-checked against the file.

    The positive vocabulary must cover every row the old catch-all covered (so no
    published figure moves) and must not claim any row the negative one owns (so
    the rule order stays meaningful). Measured when the change was made: 4,678 of
    4,678, and 0 of 3,204.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT resolution_notes FROM bronze.tickets WHERE resolution_notes <> ''")
        notes = [r[0] for r in cur.fetchall()]

    dup = [n for n in notes if tf._DUPLICATE_RE.search(n)]
    unresolved = [n for n in notes if n not in dup and tf._UNRESOLVED_RE.search(n)]
    resolved = [
        n for n in notes
        if not tf._DUPLICATE_RE.search(n) and not tf._UNRESOLVED_RE.search(n)
    ]
    assert len(dup) == 823
    assert len(unresolved) == 3_204
    assert len(resolved) == 4_678

    unrecognised = [n for n in resolved if not tf._RESOLVED_RE.search(n)]
    assert unrecognised == [], f"{len(unrecognised)} rows would lose their resolved status"
    clash = [n for n in unresolved if tf._RESOLVED_RE.search(n)]
    assert clash == [], f"{len(clash)} unresolved rows also match the resolved vocabulary"
