"""Silver — what it means.

Every cleaning rule the pipeline applies lives in this module, and this module
never opens a database connection. That is the single most important structural
property here: a rule you can only exercise by standing up Postgres and loading
10,280 rows is a rule nobody re-runs while changing it. A DataFrame goes in, a
DataFrame comes out, so `pytest tests/test_transform.py` covers every decision
below in under a second.

Two policies run through the whole file and are worth stating once:

1. THE GRAIN IS SACRED. 10,280 rows in, 10,280 rows out, always. A bad value
   nulls its own column and appends to `quality_flags`; it never deletes a row
   and never touches a neighbouring column. Row counts are the one thing a
   downstream consumer cannot reconstruct if we get it wrong.

2. DEMOTION REQUIRES IMPOSSIBILITY, NOT UNUSUALNESS. A negative cost is
   impossible (there is no refund column in this dataset) so it is a code and
   becomes NULL. A zero cost is merely surprising — an in-house fix plausibly
   costs nothing — so it survives as a real zero. Applying "looks weird" as a
   deletion rule is how you lose 295 true observations to save 195 bad ones.
"""

from __future__ import annotations

import csv
import logging
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from pipeline.config import ROOT, SOURCE_COLUMNS

log = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# Quality flags — a CLOSED vocabulary
# --------------------------------------------------------------------------- #

# Every flag a row can carry. Closed on purpose and asserted on every emit:
# `quality_flags` is queried with LIKE '%negative_duration%', so a typo in a
# flag name does not fail anywhere — it silently returns zero rows forever, and
# the dashboard built on it reads as "no problems found". The frozenset turns
# that silent-forever bug into an immediate AssertionError.
FLAG_VOCABULARY: frozenset[str] = frozenset(
    {
        "created_at_unparsed",  # created_at present or blank, but not a date
        "resolved_at_unparsed",  # resolved_at non-blank and not a date
        "ambiguous_date",  # numeric d/m date whose components are both <= 12
        "negative_duration",  # resolved_at < created_at
        "cost_invalid",  # cost sentinel, or an impossible negative
        "sla_invalid",  # sla outside the real domain {4,8,24,48,72}
        "priority_unmapped",  # priority spelling not in PRIORITY_MAP
        "building_unknown",  # building junk, canonicalised to UNKNOWN
        "category_unmapped",  # no canonical mapping available for this raw value
        "category_swap_repaired",  # category/description were transposed at source
        "unverified_dup_claim",  # note claims a duplicate; nothing has checked it
        "resolution_note_unrecognised",  # note matches neither resolution vocabulary
    }
)

FLAG_SEP = ","


@dataclass
class _Flags:
    """Accumulator for one row's flags, validated against the closed vocabulary."""

    seen: list[str] = field(default_factory=list)

    def add(self, flag: str) -> None:
        # Fail at the point of the typo, not three dashboards later.
        assert flag in FLAG_VOCABULARY, f"flag {flag!r} is not in FLAG_VOCABULARY"
        if flag not in self.seen:
            self.seen.append(flag)

    def render(self) -> str:
        return FLAG_SEP.join(self.seen)


# --------------------------------------------------------------------------- #
# Timestamps
# --------------------------------------------------------------------------- #

# The seven formats actually present, most frequent first. This list is
# explicit rather than delegated to `pd.to_datetime` for a measured reason:
# on the pandas in this lockfile a bare `pd.to_datetime(col, errors="coerce")`
# parses 2,020 of 10,280 — it locks onto the first format it sees and coerces
# the other six to NaT without raising. `format="mixed"` does better (9,749)
# but still silently drops all 501 raw unix epochs, because an epoch is a valid
# integer, not a valid date string. Both failures are silent, which is the
# problem: the column just quietly gets emptier. See tests/test_transform.py.
TIMESTAMP_FORMATS: tuple[str, ...] = (
    "%Y-%m-%d %H:%M:%S",  # 2024-10-24 14:32:10
    "%Y-%m-%dT%H:%M:%S",  # 2024-07-25T18:27:44
    "%Y-%m-%d",  # 2024-04-15
    "%d-%b-%Y %H:%M",  # 28-Feb-2024 17:03
    "%m/%d/%Y %I:%M %p",  # 02/14/2025 08:16 AM
    "%m/%d/%Y",  # 02/03/2025
    "%m-%d-%Y %H:%M:%S",  # 03-20-2024 20:39:48
)

# A 10-digit integer beginning with 1 — i.e. 2001-09-09 through 2033-05-18.
# Narrow on purpose: it must not swallow a ticket number or a zip code.
#
# THE RANGE IS AN EXPIRY DATE, so it is pinned from both sides in
# tests/test_transform.py rather than only stated here. Measured: the first
# second it accepts is 1000000000 = 2001-09-09 01:46:40 UTC and the last is
# 1999999999 = 2033-05-18 03:33:19 UTC. Note where that lands — 2000000000 is
# 03:33:20 on the SAME DAY, so the rule does not lapse tidily at a year
# boundary, it lapses mid-morning on 2033-05-18 and takes every later epoch with
# it. Nothing raises when it does: an unmatched epoch falls through the format
# loop and returns None, so the column just gets emptier, which is the exact
# failure mode this module is built to make loud. The floor at
# MIN_CREATED_AT_PARSED catches it on a full load; the boundary tests state it
# now, while there is still time to widen the pattern.
_EPOCH_RE = re.compile(r"^1\d{9}$")

# The two numeric day/month layouts, for the ambiguity check below.
_NUMERIC_DATE_RE = re.compile(r"^(\d{1,2})[/-](\d{1,2})[/-]\d{4}")


def parse_timestamp(value: str | None) -> datetime | None:
    """Parse one timestamp, or return None. Never raises.

    Unix epochs are read as UTC. There is no timezone information anywhere in
    the source file and the hour-of-day distribution is flat (this data is
    synthetic), so no evidence favours any particular zone — UTC is chosen
    because it is the only choice that does not silently invent a locale.
    """
    if value is None:
        return None
    text = value.strip()
    if not text:
        return None

    if _EPOCH_RE.match(text):
        return datetime.fromtimestamp(int(text), tz=UTC).replace(tzinfo=None)

    for fmt in TIMESTAMP_FORMATS:
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def is_ambiguous_date(value: str | None) -> bool:
    """True when a numeric date could be read day-first or month-first.

    Everything numeric here is parsed MONTH-FIRST. The evidence is one-sided:
    1,450 slash dates in created_at are provably month-first (the second
    component exceeds 12, so it cannot be a month) and ZERO are provably
    day-first. The file also carries `08:16 AM` stamps, a US convention. But
    957 slash dates have both components <= 12 and are genuinely undecidable,
    so they are parsed month-first AND flagged — the reading is recorded as a
    decision rather than presented as a fact.
    """
    if not value:
        return False
    match = _NUMERIC_DATE_RE.match(value.strip())
    if not match:
        return False
    first, second = int(match.group(1)), int(match.group(2))
    # A value that is not a date cannot be an ambiguous one. `00/00/0000` matches
    # the numeric shape and satisfies both <= 12 checks, so it was being flagged
    # `ambiguous_date` on 8 rows — implying a reading had been chosen when in
    # fact nothing parsed at all. Found by the data-quality agent's profiler,
    # which surfaced '00/00/0000' as its own shape bucket.
    if first == 0 or second == 0:
        return False
    return first <= 12 and second <= 12


def resolution_hours(created: datetime | None, resolved: datetime | None) -> float | None:
    """Elapsed hours, or None when either end is missing or the span is negative."""
    if created is None or resolved is None:
        return None
    delta = (resolved - created).total_seconds() / 3600.0
    return None if delta < 0 else delta


# --------------------------------------------------------------------------- #
# Money
# --------------------------------------------------------------------------- #

_COST_SENTINELS = frozenset({"", "N/A", "TBD", "error", "NULL"})

# WHAT SILVER CAN ACTUALLY STORE. `cost_usd` is NUMERIC(12, 2) in sql/silver.sql:
# twelve significant digits, two after the point, so 9,999,999,999.99 is the
# ceiling. This constant exists because `ok=True` from a parser here has to mean
# "silver can store this", and until it did, it did not: `float()` happily returns
# `inf` for '1e309' and 1e40 for forty nines, parse_cost called both valid, and
# Postgres then aborted the ENTIRE load on one row with `numeric field overflow`.
#
# That is the worst failure this module can have. The rule the whole transform is
# built on is that a bad field is blanked and NAMED in quality_flags while the row
# survives; a value that kills the transaction instead takes 10,280 good rows with
# it, and the flag that exists to catch exactly this — cost_invalid — never fired
# because the parser had already declared the value fine.
#
# Kept in sync with the DDL by test_the_cost_ceiling_matches_the_column_that_stores_it,
# which reads NUMERIC(12, 2) out of sql/silver.sql rather than trusting this line.
MAX_COST_USD = 9_999_999_999.99

# Same argument, different column: `dup_claim_target` is INTEGER, so a claim
# citing a ticket number above 2,147,483,647 is unstorable. The note is still
# real, so the CLAIM is still flagged — only the unusable number is dropped.
MAX_DUP_CLAIM_TARGET = 2_147_483_647


def parse_cost(value: str | None) -> tuple[float | None, bool]:
    """Return (cost, ok). `ok` is False when the value was unusable.

    Currency formatting is stripped BEFORE the sentinel test, not after: 993
    rows are written `$1,234.56`, and testing first would discard all of them
    as non-numeric. Two characters of stripping recovers ~10% of the column.

    Zero survives (295 rows) — a job that cost nothing is surprising, not
    impossible. Negatives do not (192 are -1, 3 are -999): with no refund or
    credit column in this dataset a negative cost has no physical reading, so
    it is a sentinel wearing a number's clothes.
    """
    if value is None:
        return None, False
    text = value.strip()
    if text in _COST_SENTINELS:
        return None, False

    cleaned = text.replace("$", "").replace(",", "").strip()
    try:
        amount = float(cleaned)
    except ValueError:
        return None, False
    # isfinite before the comparisons, because inf and nan make them lie: `nan < 0`
    # is False and `nan > MAX` is False, so a NaN would slip through every bound
    # and reach the INSERT. It also used to reach silver as a SQL NULL with no
    # flag at all, because _to_sql_value converts it — a silent null, which is the
    # one outcome this pipeline is written to prevent.
    if not math.isfinite(amount) or amount < 0 or amount > MAX_COST_USD:
        return None, False
    return amount, True


# --------------------------------------------------------------------------- #
# SLA
# --------------------------------------------------------------------------- #

# The real domain, established by frequency: 4/8/24/48/72 account for every
# plausible value in the column. 999 (557 rows) is the "no SLA applies" code,
# 0 (484 rows) means unset, -1 (9 rows) is an error marker. None of the three
# is a duration, and the cost of pretending otherwise is large: the mean over
# everything numeric is 104.0 hours against a clean-domain 31.2, and all 557
# no-SLA tickets score as trivially compliant against a 999-hour target. The
# three counts and both means are asserted in tests/test_profile_expectations.py
# — sql/silver.sql and sql/gold.sql quote the same figures, so they move together
# or one of the three is lying.
SLA_DOMAIN: frozenset[int] = frozenset({4, 8, 24, 48, 72})


def parse_sla(value: str | None) -> tuple[int | None, bool]:
    """Return (sla_hours, ok). Anything outside SLA_DOMAIN is not a duration."""
    if value is None:
        return None, False
    text = value.strip()
    if not text:
        return None, False
    try:
        hours = int(float(text))
    except ValueError:
        return None, False
    return (hours, True) if hours in SLA_DOMAIN else (None, False)


def sla_met(hours: float | None, sla: int | None) -> bool | None:
    """Tri-state on purpose: unknown is not the same as breached.

    A NULL here means "we cannot say" — no SLA was set, or the ticket has not
    been resolved. Collapsing that to False would report 557 no-SLA tickets as
    breaches; collapsing it to True would report them as successes. Both are
    fabrications, and a NULLable boolean is the only honest third answer.
    """
    if hours is None or sla is None:
        return None
    return hours <= sla


# --------------------------------------------------------------------------- #
# Priority
# --------------------------------------------------------------------------- #

# A PLAIN PYTHON DICT, and deliberately so.
#
# This is the project's flagship "where AI does not help" example. There are 22
# spellings and they are closed, enumerable, and visible in a `SELECT DISTINCT`
# that takes one second. An LLM mapping them would cost a network round trip per
# batch, would be non-deterministic across runs, could not be diffed in review,
# and would still need this exact table written down as its evaluation set. The
# dict is faster to write than the prompt, and it is correct by construction.
#
# Use an agent where the input space is open and unbounded (see `category`, 71
# distinct free-text values after repair — 70 labels plus the blank). Use a dict
# where it is closed. The skill is telling the two apart, and the whole argument
# is the cardinality: tests/test_profile_expectations.py pins 22 against 71, so
# the day the closed set stops being closed this reads as a failure rather than
# as prose.
PRIORITY_MAP: dict[str, str] = {
    "crit": "CRITICAL",
    "critical": "CRITICAL",
    # Unambiguous urgency expressions, not spellings of anything else. Mapped
    # rather than dropped: 18 rows whose reporter typed the severity in prose.
    "urgent!!!": "CRITICAL",
    "asap": "CRITICAL",
    "hi": "HIGH",
    "high": "HIGH",
    "med": "MEDIUM",
    "medium": "MEDIUM",
    # 'Normal' is kept SEPARATE from 'Medium' rather than folded into it.
    # Medium/med are casings of one word; Normal is a different word, and
    # whether the two name the same severity band is a business question, not a
    # spelling question. Silver preserves the distinction so gold can collapse
    # it deliberately; a merge here would be irreversible.
    "normal": "NORMAL",
    "lo": "LOW",
    "low": "LOW",
}

PRIORITY_CANONICAL: frozenset[str] = frozenset(PRIORITY_MAP.values())


def normalise_priority(value: str | None) -> str | None:
    """Map a spelling to one of five canonical levels, or None (+flag)."""
    if value is None:
        return None
    return PRIORITY_MAP.get(value.strip().lower())


# --------------------------------------------------------------------------- #
# Building
# --------------------------------------------------------------------------- #

UNKNOWN_BUILDING = "UNKNOWN"

# 17 real sites plus four junk spellings — a fact about this file, not about the
# frozenset below, which lists six and is allowed to be wider; both counts are
# asserted in tests/test_profile_expectations.py. Junk is canonicalised to one token
# rather than kept in a parallel `building_raw` column: one column plus a flag
# carries the same information, and bronze still holds the byte-exact original
# for anyone who needs to audit it.
_BUILDING_SENTINELS = frozenset({"", "???", "unknown", "test building", "null", "n/a"})


def normalise_building(value: str | None) -> tuple[str, bool]:
    """Return (building, ok). Junk becomes UNKNOWN and is flagged."""
    if value is None:
        return UNKNOWN_BUILDING, False
    text = value.strip()
    if text.lower() in _BUILDING_SENTINELS:
        return UNKNOWN_BUILDING, False
    return text, True


# --------------------------------------------------------------------------- #
# Resolution state — the most important derived field
# --------------------------------------------------------------------------- #

# `status` and `resolution_notes` disagree on 4,505 rows (43.8%), so the
# pipeline cannot just believe `status`. The notes turned out not to be free
# text at all: normalising digits and weekday names collapses all 8,705
# non-blank notes to 37 templates, which is few enough to classify exactly.
#
# THE ORDER OF THESE RULES IS LOAD-BEARING. Every one of the 823 duplicate
# notes reads "Duplicate of ticket #N. Closing." — the word "Closing" makes
# them look finished, and rule 3 is an unconditional catch-all that returns
# True. Move the catch-all above rule 1 and all 823 unresolved duplicates are
# reported as resolved, with nothing failing. There is a regression test that
# reorders the rules and asserts the damage, because a comment saying "do not
# reorder" is not enforcement. That test proves the mechanism;
# tests/test_profile_expectations.py pins the SIZE of the damage — 823 / 3,204 /
# 4,678, and that all 8,705 non-blank notes still collapse to 37 templates, which
# is the licence for classifying with four regexes instead of a second agent.
_DUPLICATE_RE = re.compile(r"duplicate of", re.IGNORECASE)
_UNRESOLVED_RE = re.compile(
    r"temporary fix|scheduled for|parts on order|could not be reproduced",
    re.IGNORECASE,
)

# THE POSITIVE HALF, and the reason it exists rather than a catch-all returning True.
#
# Rule 3 used to be `return not _UNRESOLVED_RE.search(note)`: anything that was not
# a duplicate and did not match those four phrases was RESOLVED. On this file that
# is correct — the 4,678 rows it covers collapse to 32 templates and every one of
# them says so ('fixed', 'done', 'Completed. Took #.# hours on site.', 'Resolved by
# X', 'Resolved. Root cause: Y'). But it was correct by DEFAULT, not by match, and
# the default flatters: a delivery whose technicians write 'Pending vendor' or
# 'Awaiting parts' would have had every one of those tickets counted as resolved,
# silently inflating the headline number this pipeline exists to publish honestly.
# Found by running the pipeline over a generated delivery with a different note
# vocabulary and checking gold against known truth.
#
# Measured before changing anything: this pattern matches 4,678 of the 4,678
# catch-all rows (100.0%) and 0 of the 3,204 unresolved ones, so the two
# vocabularies are disjoint here and every published figure is unchanged. What
# changes is the failure mode — an unfamiliar note is now `resolution_note_unrecognised`
# and is_resolved NULL, which is the honest answer and a countable one.
_RESOLVED_RE = re.compile(
    r"\b(fixed|done|completed|resolved|replaced|repaired|cleaned|dispatched)\b",
    re.IGNORECASE,
)
_DUP_TARGET_RE = re.compile(r"duplicate of ticket #(\d+)", re.IGNORECASE)


def classify_resolution(note: str | None) -> bool | None:
    """Is this ticket actually resolved? None means the note was blank.

    Blank -> None, not False. 1,575 rows have no note; "we were not told" and
    "it is not fixed" are different facts, and only one of them belongs in a
    backlog count.
    """
    if note is None or not note.strip():
        return None
    if _DUPLICATE_RE.search(note):  # 823 — closed as a duplicate, NOT fixed
        return False
    if _UNRESOLVED_RE.search(note):  # 3,204 — explicitly still open
        return False
    if _RESOLVED_RE.search(note):  # 4,678 — explicitly finished
        return True
    # Neither vocabulary knows this note. NULL, not True: "we cannot read this"
    # and "it is fixed" are different facts, and only one of them belongs in a
    # resolution rate. Flagged as resolution_note_unrecognised by transform_row,
    # so a new source's unfamiliar templates arrive as a COUNT rather than as
    # silent additions to the resolved column.
    return None


def claims_duplicate(note: str | None) -> bool:
    """Does this note ASSERT a duplicate, naming a ticket number?

    Separate from parse_dup_target on purpose. The flag must not depend on whether
    the number fits the column: bounding parse_dup_target to INTEGER silently
    stopped `unverified_dup_claim` firing on an out-of-range citation, so a hostile
    or corrupt ticket number would have made the claim disappear from the data
    rather than merely lose its pointer. Caught by
    test_an_unstorable_dup_target_drops_the_number_and_keeps_the_claim.

    Uses the same regex as the parser, so the population is identical to the one
    that yields a target on well-formed input — 823 rows on this file, unchanged.
    """
    return note is not None and _DUP_TARGET_RE.search(note) is not None


def parse_dup_target(note: str | None) -> int | None:
    """Pull the referenced ticket number out of a duplicate claim.

    Parsed and flagged, never acted on. MERGE NOTHING: these are unverified
    assertions by whoever closed the ticket, the referenced number is not a
    foreign key to anything, and collapsing 823 rows on an unchecked claim is
    not reversible. Recording the claim lets a separate analysis test it.
    """
    if not note:
        return None
    match = _DUP_TARGET_RE.search(note)
    if match is None:
        return None
    target = int(match.group(1))
    # Above what INTEGER holds the number is unstorable, and returning it anyway
    # would abort the whole load on one row. Dropping only the number is the right
    # loss: `unverified_dup_claim` still fires — the claim is what matters and it
    # is still recorded — while an unusable pointer becomes NULL rather than fatal.
    return target if target <= MAX_DUP_CLAIM_TARGET else None


# --------------------------------------------------------------------------- #
# Column-swap repair
# --------------------------------------------------------------------------- #

# 46 rows have an entire description sitting in the `category` column, with the
# category in `description`. The thresholds are not guesses: across all 10,280
# rows the longest legitimate category is 19 characters and the shortest
# transposed one is 30, so any cut in 20..29 selects the same 46 rows. 28 sits
# in that gap. The `description` half of the test is redundant on this file
# (all 46 rows with a long category also have a short description) and is kept
# as a guard, so a future file with genuinely verbose categories does not get
# silently scrambled. The gap is what makes 28 arbitrary rather than tuned, so it
# is asserted rather than remembered: tests/test_profile_expectations.py checks
# every cut in 19..29 still selects the same rows, and that the guard still
# selects nothing.
_MAX_CATEGORY_LEN = 28
_MAX_SWAPPED_DESCRIPTION_LEN = 19


def needs_category_swap(category: str | None, description: str | None) -> bool:
    """True when category and description were transposed at the source."""
    return (
        len(category or "") > _MAX_CATEGORY_LEN
        and len(description or "") <= _MAX_SWAPPED_DESCRIPTION_LEN
    )


# --------------------------------------------------------------------------- #
# Test-data leakage
# --------------------------------------------------------------------------- #

_TEST_CATEGORIES = frozenset({"delete me"})
_TEST_DESCRIPTIONS = frozenset({"ignore this row", "."})

# NOT test markers, deliberately: 'admin' (7 rows) and 'system' (5 rows).
# Automated ticket creation is a real business event and those tickets carry real
# costs and real SLAs. A blanket "suspicious username" rule reads as thorough and
# quietly deletes them. Likewise the 22 rows whose ticket_id is 'N/A'/'NULL'/''
# are real tickets with a broken key, not test rows — a missing identifier is a
# data-entry failure, not evidence of fabrication.
#
# Both sentences are about the RULE, not the outcome, and the difference is
# measured in tests/test_profile_expectations.py: 6 of the 12 automation rows and
# 7 of the 22 broken-id rows reach gold as business rows; the rest are excluded as
# test rows on independent evidence. Do not read either count as a mart total.
_NON_TEST_AUTOMATION = frozenset({"admin", "system"})


def is_test_row(
    category: str | None,
    building: str | None,
    submitted_by: str | None,
    description: str | None,
) -> bool:
    """Flag obvious test/QA leakage. Marked, never dropped.

    These 21 rows stay in silver, fully typed, because silver's job is to say
    what the source contained. Only gold excludes them — which means the
    exclusion is a visible line of business logic somebody can question, rather
    than 21 rows that vanished during cleaning with no record.
    """
    return (
        (category or "").strip().lower() in _TEST_CATEGORIES
        or "test" in (building or "").lower()
        or "test" in (submitted_by or "").lower()
        or (description or "").strip().lower() in _TEST_DESCRIPTIONS
    )


# --------------------------------------------------------------------------- #
# Category — the one column that wants an agent
# --------------------------------------------------------------------------- #

CATEGORY_MAP_FILE = ROOT / "seeds" / "category_map.csv"

# THE APPROVAL GATE — and the measurement that argues against its own threshold.
#
# A `decided_by = model` row below this floor does not reach silver unless a human
# has countersigned that specific mapping. That is the difference between a
# convention and a checkpoint: `decided_by` already recorded who decided, and a
# provenance column nothing enforces is a note.
#
# But `make eval` split the 31 model answers on the prompt's own 0.9 instruction
# (agent_output/eval_offline.json) and the four sub-0.9 answers were 4/4 CORRECT,
# the 27 at-or-above 26/27, and the single error arrived at confidence 1.00. On
# this sample the floor selects exactly the wrong rows. It is not a correctness
# filter and must not be described as one.
#
# So it decides WHO HAS TO LOOK, not what the mapping is. Refusing on the number
# alone would withhold '???', 'Maintenance', 'Misc' and 'Other' and drop their
# 517 tickets into category_unmapped — measured, the flag moves 5 -> 522 — on a
# signal measured here as uninformative. All four are countersigned, so the gate
# is enforced today and admits everything: output is unchanged.
#
# FLIP CONDITION. Four answers is not a calibration curve; it is too small to
# conclude anything, including the above. Re-measure on a second source file or
# on the independent hand labels docs/REVIEW.md P2 asks for. If sub-floor answers
# are then measurably worse, the floor earns the right to withhold outright. If
# they are measurably no worse, delete it rather than keep a checkpoint no
# evidence supports.
CONFIDENCE_FLOOR = 0.9


def _withhold_reason(row: Mapping[str, str | None]) -> str | None:
    """Why the gate refuses this seed row, or None when it may be admitted.

    Only `decided_by = model` is subject to the floor. A code row is an identity
    match on the canonical's own name — 'hvac' -> HVAC contains no judgement to
    review — and a `human` row IS the review. Putting either behind the floor
    would ask a reviewer to re-approve a decision no model made, and a gate that
    fires on rows nobody doubts is a gate people learn to wave through.

    Fail CLOSED when the confidence is missing or unreadable. "We do not know how
    sure the model was" is not "the model was sure", and admitting on an absent
    column would make the whole gate removable by deleting one header field. The
    strict reading costs nothing silent: the row is named in the warning below,
    and a human can countersign it in one line.
    """
    if (row.get("decided_by") or "").strip().lower() != "model":
        return None
    # Checked BEFORE the confidence is even parsed: a countersignature is a human
    # saying "I read this mapping and it is right", which is a strictly better
    # signal than any number the model reports about itself.
    if (row.get("countersigned_by") or "").strip():
        return None
    recorded = (row.get("confidence") or "").strip()
    if not recorded:
        return "no confidence recorded"
    try:
        confidence = float(recorded)
    except ValueError:
        return f"confidence {recorded!r} is not a number"
    if confidence < CONFIDENCE_FLOOR:
        return f"confidence {confidence:.2f} is below the {CONFIDENCE_FLOOR:.2f} floor"
    return None


def load_category_map(path: Path | None = None) -> dict[str, str]:
    """Load raw_value -> canonical, or {} when the seed does not exist yet.

    The canonical map is produced by an LLM agent that is not built yet. Until
    it is, this returns {} and every row is flagged `category_unmapped` with
    the raw value preserved — the pipeline runs end to end and the gap is
    visible in the data instead of blocking the build. Dropping the seed file
    in later requires no code change.

    A DICT, NOT A DATAFRAME MERGE. A seed containing a duplicate `raw_value`
    would fan a merge out to extra rows and silently break the grain invariant,
    and it would break it in the layer whose entire job is to preserve it. A
    dict cannot fan out; a duplicate key just loses, loudly, here.

    THIS FUNCTION IS THE APPROVAL GATE. A model row below `CONFIDENCE_FLOOR`
    that no human has countersigned never enters the returned dict, so its
    tickets keep the raw value and pick up `category_unmapped` downstream. The
    gate lives here rather than in the agent because the agent is a separate
    program a human runs on purpose, while this is the code path every silver
    load takes — enforcing at the producer only stops the producer.

    Every column the gate reads is OPTIONAL. A seed written before any of them
    existed — the two-column files in tests/test_transform.py, or the first
    version of this file — has no `decided_by`, so nothing is model-decided, so
    nothing is withheld and it loads exactly as it always did.
    """
    path = path or CATEGORY_MAP_FILE
    if not path.exists():
        log.info("no category map at %s — categories pass through unmapped", path)
        return {}

    mapping: dict[str, str] = {}
    withheld: list[str] = []
    with path.open(newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            raw, canonical = row.get("raw_value"), row.get("canonical")
            if not raw or not canonical:
                continue

            refusal = _withhold_reason(row)
            if refusal is not None:
                # Collected by name and confidence, never dropped quietly. A gate
                # that withholds in silence fails the same way a mistyped flag
                # does: the data gets emptier, nothing raises, and the dashboard
                # built on it reads as healthy.
                withheld.append(f"{raw.strip()!r} -> {canonical.strip()} ({refusal})")
                continue

            key = raw.strip().lower()
            if key in mapping and mapping[key] != canonical.strip():
                log.warning(
                    "duplicate raw_value %r in %s (%r vs %r) — keeping the first",
                    raw,
                    path.name,
                    mapping[key],
                    canonical.strip(),
                )
                continue
            mapping[key] = canonical.strip()

    if withheld:
        log.warning(
            "category gate: %d model mapping(s) in %s WITHHELD — %s. Their tickets "
            "keep the raw value and are flagged category_unmapped. To admit one, a "
            "human checks the mapping and puts their name in `countersigned_by` on "
            "that row.",
            len(withheld),
            path.name,
            "; ".join(withheld),
        )

    log.info(
        "loaded %d category mappings from %s (%d withheld by the confidence gate)",
        len(mapping),
        path.name,
        len(withheld),
    )
    return mapping


# --------------------------------------------------------------------------- #
# The transform
# --------------------------------------------------------------------------- #

SILVER_COLUMNS: tuple[str, ...] = (
    "source_file",
    "source_row",
    "ticket_id",
    "created_at",
    "resolved_at",
    "resolution_hours",
    "category",
    "priority",
    "status",
    "is_resolved",
    "building",
    "description",
    "submitted_by",
    "assigned_to",
    "cost_usd",
    "sla_hours",
    "sla_met",
    "is_test_row",
    "quality_flags",
    "dup_claim_target",
)

_TICKET_ID_SENTINELS = frozenset({"", "N/A", "NULL"})


def _clean_ticket_id(value: str | None) -> str | None:
    """Sentinel ids become NULL. The row still counts — it is a real ticket."""
    text = (value or "").strip()
    return None if text in _TICKET_ID_SENTINELS else text


def _blank_to_none(value: str | None) -> str | None:
    text = (value or "").strip()
    return text or None


def _timestamps(
    raw: dict[str, str], flags: _Flags
) -> tuple[datetime | None, datetime | None, float | None]:
    """Parse both timestamps and the duration between them, flagging as it goes."""
    created_text = raw.get("created_at") or ""
    resolved_text = raw.get("resolved_at") or ""
    created = parse_timestamp(created_text)
    resolved = parse_timestamp(resolved_text)

    if created is None:
        flags.add("created_at_unparsed")
    # A blank resolved_at is an open ticket, not a parse failure. Only non-blank
    # junk ('???', 'never', 'pending') is a quality problem worth flagging;
    # conflating the two would flag 4,939 perfectly normal open tickets.
    if resolved is None and resolved_text.strip():
        flags.add("resolved_at_unparsed")
    if is_ambiguous_date(created_text) or is_ambiguous_date(resolved_text):
        flags.add("ambiguous_date")

    hours = resolution_hours(created, resolved)
    if created and resolved and hours is None:
        # Keep BOTH timestamps and null only the duration. The row is not
        # swapped: some of these inversions are our own artifacts from the
        # ambiguous month-first reading, and swapping would launder a parse bug
        # into fabricated data that looks clean and is impossible to audit.
        flags.add("negative_duration")
    return created, resolved, hours


def _enumerations(
    raw: dict[str, str], category_raw: str, category_map: dict[str, str], flags: _Flags
) -> tuple[str | None, str, str | None]:
    """The three closed-ish domains: priority, building, category."""
    priority = normalise_priority(raw.get("priority"))
    if priority is None:
        flags.add("priority_unmapped")

    building, building_ok = normalise_building(raw.get("building"))
    if not building_ok:
        flags.add("building_unknown")

    category = category_map.get(category_raw.strip().lower())
    if category is None:
        category = category_raw.strip() or None
        flags.add("category_unmapped")
    return priority, building, category


def transform_row(raw: dict[str, str], category_map: dict[str, str]) -> dict[str, object]:
    """Clean exactly one row. Pure, and the unit every test targets."""
    flags = _Flags()

    # Repair the transposed columns FIRST. Everything downstream — the category
    # mapping, the test-row check, the description — must see the corrected
    # values, or 46 rows get classified on the wrong field.
    category_raw = raw.get("category") or ""
    description_raw = raw.get("description") or ""
    if needs_category_swap(category_raw, description_raw):
        category_raw, description_raw = description_raw, category_raw
        flags.add("category_swap_repaired")

    created, resolved, hours = _timestamps(raw, flags)

    cost, cost_ok = parse_cost(raw.get("cost"))
    if not cost_ok:
        flags.add("cost_invalid")

    sla, sla_ok = parse_sla(raw.get("sla_hours"))
    if not sla_ok:
        flags.add("sla_invalid")

    priority, building, category = _enumerations(raw, category_raw, category_map, flags)

    # --- resolution state ---
    note = raw.get("resolution_notes") or ""
    is_resolved = classify_resolution(note)
    dup_target = parse_dup_target(note)
    # Flagged on the CLAIM, not on the pointer — see claims_duplicate.
    if claims_duplicate(note):
        flags.add("unverified_dup_claim")
    # A non-blank note that neither vocabulary recognises. Blank stays unflagged:
    # "we were not told" is not a data-quality problem, it is an open ticket.
    if note.strip() and is_resolved is None:
        flags.add("resolution_note_unrecognised")

    return {
        "source_file": raw.get("source_file"),
        "source_row": raw.get("source_row"),
        "ticket_id": _clean_ticket_id(raw.get("ticket_id")),
        "created_at": created,
        "resolved_at": resolved,
        "resolution_hours": hours,
        "category": category,
        "priority": priority,
        # The RAW status is kept alongside the derived `is_resolved`. It is half
        # the headline finding: gold publishes both readings side by side with
        # the 43.8% disagreement rate, which is only possible if silver refuses
        # to pick a winner here.
        "status": _blank_to_none(raw.get("status")),
        "is_resolved": is_resolved,
        "building": building,
        "description": _blank_to_none(description_raw),
        "submitted_by": _blank_to_none(raw.get("submitted_by")),
        "assigned_to": _blank_to_none(raw.get("assigned_to")),
        "cost_usd": cost,
        "sla_hours": sla,
        "sla_met": sla_met(hours, sla),
        "is_test_row": is_test_row(
            category_raw, raw.get("building"), raw.get("submitted_by"), description_raw
        ),
        "quality_flags": flags.render(),
        "dup_claim_target": dup_target,
    }


@dataclass(frozen=True)
class TransformResult:
    """The cleaned frame plus the counts worth logging."""

    frame: pd.DataFrame
    rows_in: int
    flag_counts: dict[str, int]

    @property
    def rows_out(self) -> int:
        return len(self.frame)

    @property
    def detail(self) -> str:
        top = sorted(self.flag_counts.items(), key=lambda kv: -kv[1])
        return " ".join(f"{name}={n}" for name, n in top if n)


# Guardrail, not decoration. The parse rate is the one number that silently
# collapses when a dependency changes how it reads a string, and the failure is
# invisible in row counts because the rows are all still there — just emptier.
# A hard floor turns that into a failed build.
MIN_CREATED_AT_PARSED = 10_200


def transform(frame: pd.DataFrame, category_map: dict[str, str] | None = None) -> TransformResult:
    """Clean a bronze frame into the silver shape. Pure — no database.

    Row-wise rather than vectorised, and that is a real trade: at 10,280 rows it
    costs well under a second, and it buys rules that are ordinary Python
    functions a test can call with one string. At 10M rows the hot paths here
    (the format loop, the regexes) would move to vectorised `str` operations
    per format, keeping these functions as the reference implementation the
    vectorised version is tested against.
    """
    category_map = load_category_map() if category_map is None else category_map

    records = [transform_row(raw, category_map) for raw in frame.to_dict("records")]
    out = pd.DataFrame.from_records(records, columns=list(SILVER_COLUMNS))

    # THE GRAIN INVARIANT. Cheap to check, catastrophic to get wrong, and the
    # only failure mode of this file that a downstream consumer cannot detect.
    if len(out) != len(frame):
        raise AssertionError(f"grain broken: {len(frame)} rows in, {len(out)} rows out")

    # The floor is an absolute count about a full load of THIS source, so it is
    # only meaningful on a full-sized frame. A caller cleaning 5 rows in a test
    # or a partial batch is not evidence of a regression; a full load that drops
    # below the floor always is.
    parsed = int(out["created_at"].notna().sum())
    if len(out) >= MIN_CREATED_AT_PARSED and parsed < MIN_CREATED_AT_PARSED:
        raise AssertionError(
            f"created_at parse rate collapsed: {parsed} of {len(out)} parsed, "
            f"expected at least {MIN_CREATED_AT_PARSED}. A date format is no "
            f"longer being recognised — check TIMESTAMP_FORMATS against the source."
        )

    # Split once rather than once per flag: the comprehension below runs 11
    # times, one per FLAG_VOCABULARY entry, and each was re-splitting all 10,280
    # rows. Same counts, one pass.
    split_flags = out["quality_flags"].str.split(FLAG_SEP)
    flag_counts = {
        # B023 is a false positive here. Late binding only bites when the
        # closure outlives the iteration; `.apply` consumes this lambda before
        # `flag` is rebound, so every count is taken against its own flag.
        flag: int(split_flags.apply(lambda fs: flag in fs).sum())  # noqa: B023
        for flag in sorted(FLAG_VOCABULARY)
    }

    log.info(
        "transform: %d rows in, %d rows out, %d created_at parsed", len(frame), len(out), parsed
    )
    return TransformResult(frame=out, rows_in=len(frame), flag_counts=flag_counts)


def bronze_frame_columns() -> tuple[str, ...]:
    """The columns `transform` expects on its input frame."""
    return ("source_file", "source_row", *SOURCE_COLUMNS)
