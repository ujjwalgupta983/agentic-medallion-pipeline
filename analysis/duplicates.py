"""823 tickets claim to be duplicates. This module is the reason we believe none of them.

    uv run python -m analysis.duplicates

`resolution_notes` on 823 rows reads "Duplicate of ticket #N. Closing.", and every
one of those pointers resolves to a real ticket_id in the file. That looks like a
foreign key, and it is tempting to treat it as one — collapse the child into the
parent and the dataset gets 8% cleaner overnight.

WHY THIS MODULE EXISTS AT ALL, rather than a `MERGE` in gold:

1. **Resolvability is not corroboration.** A pointer resolving proves the number
   is in range. It says nothing about whether the two tickets describe the same
   event. The only way to find out is to measure whether claimed pairs resemble
   each other MORE THAN TWO TICKETS PICKED AT RANDOM — so every number in this
   report is printed next to a baseline, because a similarity figure without one
   is unreadable. 6.8% agreement sounds like a signal until you learn that dice
   score 5.8%.

2. **The failure mode is silent and irreversible.** Merging on a false claim
   deletes the child row, and the evidence that the merge was wrong disappears
   with it. Nobody files a bug for a ticket that no longer exists. So the
   burden of proof sits on the merge, not on the refusal, and this report is
   how that burden is discharged in public.

3. **"No signal" and "broken instrument" print identically.** A measurement that
   always returns "nothing here" is worthless. tests/test_duplicates.py feeds
   this same code a synthetic set of genuine duplicates and requires it to score
   far above baseline, and §5 below runs the same check against real rows. The
   instrument is shown to work before it is believed when it says no.

WHAT IT FINDS: the claims carry no corroborating signal at all — two of the three
signals land BELOW chance — and §4 identifies where the pointers actually come
from. 801 of 823 targets are the child's own ticket number minus a uniform draw
from 1..50, and ticket numbers in this file are uncorrelated with time, so half
the claims point at tickets created AFTER the ticket claiming to duplicate them.
That is not a weak duplicate signal. It is a random number wearing a sentence.

SOURCE: `data/raw_tickets.csv`, read with the stdlib `csv` module — not bronze,
not silver, not pandas. Three reasons. The analysis has to be runnable by a
reviewer with no Postgres. Reading raw keeps it independent of silver, so it
cannot inherit and then confirm a bug in the cleaning rules it is meant to be
auditing. And pandas would coerce the sentinels ('N/A', 'NULL', '') into one
indistinguishable NaN before the first measurement — same reason bronze.py
avoids it. The one thing borrowed from silver is `parse_timestamp`: seven date
formats plus raw epochs is a solved problem there, and a second, worse date
parser written here would be a liability, not independence.
"""

from __future__ import annotations

import argparse
import csv
import logging
import math
import random
import re
import statistics
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from pipeline.config import DATA_FILE, ROOT
from pipeline.transform import parse_timestamp

log = logging.getLogger(__name__)

# Fixed so the report is reproducible line for line. §2 also re-runs the
# baseline under three other seeds and prints the spread, because "we picked a
# seed" and "we picked the seed that helped" are indistinguishable otherwise.
DEFAULT_SEED = 20250101
DEFAULT_BASELINE_PAIRS = 50_000

# Below this, the BASELINE is the noisy number and the whole comparison inverts.
# Measured, not guessed: at --baseline-n 2000 this seed draws a 4.80% building
# rate against a true ~5.8%, and the claimed 6.80% clears significance against
# it — the report would announce a signal that is an artefact of a small
# baseline sample. The threshold is where the baseline's standard error falls to
# a third of the claimed set's, i.e. where it stops contributing to the test.
MIN_BASELINE_PAIRS = 7_500
SEED_STABILITY_SEEDS: tuple[int, ...] = (1, 7, 20240617)

# The window §4 tests the id gaps against. Not tuned to fit: it is the round
# number nearest the observed maximum of the tight cluster, and the chi-square
# printed in the report is what decides whether the window means anything.
NEAR_GAP = 50

CATEGORY_MAP_FILE = ROOT / "seeds" / "category_map.csv"


# --------------------------------------------------------------------------- #
# Parsing the claim
# --------------------------------------------------------------------------- #

# DELIBERATELY BROADER than silver's `_DUP_TARGET_RE`. Silver matches the exact
# sentence this file happens to contain; this one also accepts "dupe of #12",
# "duplicate of TKT-12" and a missing '#'. That is not gold-plating — it is the
# check that silver's narrow pattern is not quietly dropping claims it cannot
# read. If this regex ever finds more claims than silver's, the difference is a
# silver bug, and tests/test_duplicates.py asserts the two counts still agree.
_CLAIM_RE = re.compile(
    r"\bdup(?:licate|e)?\s+of\b[^#\d]*(?:#|TKT-)?\s*(\d+)",
    re.IGNORECASE,
)

# The looser "does this note make a duplicate claim at all" test, so a claim we
# can parse and a claim we merely detect are counted separately.
_CLAIM_MENTION_RE = re.compile(r"\bdup(?:licate|e)?\s+of\b", re.IGNORECASE)

_TICKET_NUMBER_RE = re.compile(r"^TKT-(\d+)$")

# Words, for description similarity. No stemming and no stopword list: both are
# tunable knobs, and a knob is a place to accidentally tune until the answer
# comes out right. §2 reports the same measure at three minimum token lengths
# instead, which is a robustness check rather than a choice.
_TOKEN_RE = re.compile(r"[a-z0-9]+")

# Digits -> N. The whole point of §6: descriptions are mail-merged, and the
# variable part is almost always a number (room 391, floor 5, desk 12).
_DIGITS_RE = re.compile(r"\d+")


def parse_claim(note: str | None) -> int | None:
    """The ticket number a note claims to duplicate, or None if it claims nothing.

    Pure and total — never raises, blank in means None out. This is the one
    piece of silver's logic re-implemented rather than imported, so that the
    audit does not depend on the code being audited.
    """
    if not note:
        return None
    match = _CLAIM_RE.search(note)
    return int(match.group(1)) if match else None


def mentions_claim(note: str | None) -> bool:
    """Does this note assert a duplicate, whether or not a number can be parsed?"""
    return note is not None and _CLAIM_MENTION_RE.search(note) is not None


def tokenise(text: str | None) -> frozenset[str]:
    return frozenset(_TOKEN_RE.findall((text or "").lower()))


def jaccard(left: frozenset[str], right: frozenset[str]) -> float:
    """|A n B| / |A u B|. Two empty descriptions score 0, not 1.

    Two blanks are not evidence of duplication — scoring them 1.0 would inflate
    exactly the pairs that carry the least information.
    """
    union = left | right
    return len(left & right) / len(union) if union else 0.0


def description_template(text: str | None) -> str:
    """Collapse a description to its mail-merge shell by blanking the digits."""
    return _DIGITS_RE.sub("N", (text or "").strip())


# --------------------------------------------------------------------------- #
# The data
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class Ticket:
    """One source row, reduced to the fields this analysis compares on."""

    source_row: int
    ticket_id: str
    number: int | None  # the numeric part, when the id is well-formed
    building: str
    category: str
    description: str
    tokens: frozenset[str]
    created_at: datetime | None
    note: str


@dataclass(frozen=True)
class Claim:
    """One "Duplicate of ticket #N" assertion, and whether N exists."""

    child: Ticket
    target: int
    parent: Ticket | None

    @property
    def resolved(self) -> bool:
        return self.parent is not None


def load_tickets(path: Path | None = None) -> list[Ticket]:
    """Read the CSV. Every row survives, including the ones with a broken id."""
    path = path or DATA_FILE
    tickets: list[Ticket] = []
    # utf-8-sig for the same reason bronze uses it: a BOM would ride along on
    # the first header name and every `row["ticket_id"]` lookup would KeyError.
    with path.open(newline="", encoding="utf-8-sig") as fh:
        for line_no, row in enumerate(csv.DictReader(fh), start=1):
            ticket_id = (row.get("ticket_id") or "").strip()
            match = _TICKET_NUMBER_RE.match(ticket_id)
            description = (row.get("description") or "").strip()
            tickets.append(
                Ticket(
                    source_row=line_no,
                    ticket_id=ticket_id,
                    number=int(match.group(1)) if match else None,
                    building=(row.get("building") or "").strip(),
                    category=(row.get("category") or "").strip(),
                    description=description,
                    tokens=tokenise(description),
                    created_at=parse_timestamp(row.get("created_at")),
                    note=(row.get("resolution_notes") or "").strip(),
                )
            )
    return tickets


def index_by_number(tickets: Sequence[Ticket]) -> dict[int, Ticket]:
    """number -> ticket. First wins; a repeated number is logged, not merged."""
    index: dict[int, Ticket] = {}
    for ticket in tickets:
        if ticket.number is None:
            continue
        if ticket.number in index:
            log.warning(
                "ticket number %d appears twice (rows %d and %d) — keeping the first",
                ticket.number,
                index[ticket.number].source_row,
                ticket.source_row,
            )
            continue
        index[ticket.number] = ticket
    return index


def extract_claims(tickets: Sequence[Ticket], index: dict[int, Ticket]) -> list[Claim]:
    claims: list[Claim] = []
    for ticket in tickets:
        target = parse_claim(ticket.note)
        if target is None:
            continue
        claims.append(Claim(child=ticket, target=target, parent=index.get(target)))
    return claims


def load_category_map(path: Path | None = None) -> dict[str, str]:
    """raw category spelling -> canonical, from the agent's seed. Optional.

    Supplementary, and never pinned by a test: this file is an agent output that
    can legitimately change, whereas `data/raw_tickets.csv` is frozen. It exists
    to answer the one honest objection to the raw-string category comparison —
    "your categories only disagree because 'PLUMBING' and 'Plumbing' are
    different strings". They are not; §2 shows the canonical comparison lands
    below chance too.
    """
    path = path or CATEGORY_MAP_FILE
    if not path.exists():
        log.info("no category map at %s — skipping the canonical comparison", path)
        return {}
    with path.open(newline="", encoding="utf-8-sig") as fh:
        return {
            (row["raw_value"] or "").strip().lower(): (row["canonical"] or "").strip()
            for row in csv.DictReader(fh)
            if (row.get("raw_value") or "").strip()
        }


# --------------------------------------------------------------------------- #
# The measurement
# --------------------------------------------------------------------------- #

Pair = tuple[Ticket, Ticket]


@dataclass(frozen=True)
class Corroboration:
    """How much a set of (child, parent) pairs agrees with itself.

    Counts and denominators are both kept. A rate whose denominator is invisible
    hides the rows that could not be compared at all — 'same building' over
    pairs where one building is blank is not 'different building', it is
    'unknown', and averaging it in as a disagreement understates every set
    equally but silently.
    """

    label: str
    pairs: int
    building_agree: int
    building_comparable: int
    category_agree: int
    category_comparable: int
    canonical_agree: int
    canonical_comparable: int
    identical_description: int
    jaccard_mean: float
    jaccard_var: float
    jaccard_by_min_length: dict[int, float] = field(default_factory=dict)

    @property
    def building_rate(self) -> float:
        return _rate(self.building_agree, self.building_comparable)

    @property
    def category_rate(self) -> float:
        return _rate(self.category_agree, self.category_comparable)

    @property
    def canonical_rate(self) -> float:
        return _rate(self.canonical_agree, self.canonical_comparable)

    @property
    def identical_rate(self) -> float:
        return _rate(self.identical_description, self.pairs)


def _rate(numerator: int, denominator: int) -> float:
    return numerator / denominator if denominator else 0.0


def corroborate(
    label: str,
    pairs: Sequence[Pair],
    category_map: dict[str, str] | None = None,
    min_lengths: Sequence[int] = (3, 4),
) -> Corroboration:
    """Measure agreement on building, category and description over a pair set.

    Deterministic: the same pairs in the same order always produce the same
    numbers. All the randomness in this module lives in how the pairs are
    CHOSEN, never in how they are scored, which is what makes a seeded baseline
    reproducible.
    """
    category_map = category_map or {}
    b_agree = b_comp = c_agree = c_comp = k_agree = k_comp = identical = 0
    scores: list[float] = []
    extra: dict[int, list[float]] = {n: [] for n in min_lengths}

    for left, right in pairs:
        if left.building and right.building:
            b_comp += 1
            b_agree += left.building == right.building
        if left.category and right.category:
            c_comp += 1
            c_agree += left.category.lower() == right.category.lower()
        left_canon = category_map.get(left.category.lower())
        right_canon = category_map.get(right.category.lower())
        if left_canon and right_canon:
            k_comp += 1
            k_agree += left_canon == right_canon
        if left.description and left.description == right.description:
            identical += 1
        scores.append(jaccard(left.tokens, right.tokens))
        for n, bucket in extra.items():
            # Filtering the token set is exactly equivalent to re-tokenising
            # with a minimum length, and costs one pass instead of two.
            bucket.append(
                jaccard(
                    frozenset(t for t in left.tokens if len(t) >= n),
                    frozenset(t for t in right.tokens if len(t) >= n),
                )
            )

    return Corroboration(
        label=label,
        pairs=len(pairs),
        building_agree=b_agree,
        building_comparable=b_comp,
        category_agree=c_agree,
        category_comparable=c_comp,
        canonical_agree=k_agree,
        canonical_comparable=k_comp,
        identical_description=identical,
        jaccard_mean=statistics.fmean(scores) if scores else 0.0,
        jaccard_var=statistics.pvariance(scores) if len(scores) > 1 else 0.0,
        jaccard_by_min_length={
            n: (statistics.fmean(v) if v else 0.0) for n, v in extra.items()
        },
    )


# --------------------------------------------------------------------------- #
# Baselines — the whole point
# --------------------------------------------------------------------------- #


def random_pairs(tickets: Sequence[Ticket], n: int, seed: int) -> list[Pair]:
    """n uniformly random distinct-row pairs. The null hypothesis, made concrete.

    "What would a claim that means nothing look like?" is not a rhetorical
    question — it is this list.
    """
    rng = random.Random(seed)
    out: list[Pair] = []
    while len(out) < n:
        left, right = rng.sample(tickets, 2)
        out.append((left, right))
    return out


def child_matched_pairs(claims: Sequence[Claim], n: int, seed: int) -> list[Pair]:
    """Real children, shuffled onto real parents.

    A stricter null than uniform sampling, and it closes the obvious objection
    to it. Tickets that get closed as duplicates might not be a random slice of
    the file — maybe they skew towards one building, or towards the buildings
    that generate the most tickets — in which case uniform pairs would be the
    wrong comparison and any excess agreement would be a population artefact
    rather than evidence. This baseline holds both populations fixed and
    destroys only the PAIRING, so the only thing left to detect is whether the
    specific pointer carries information.
    """
    children = [c.child for c in claims]
    parents = [c.parent for c in claims if c.parent is not None]
    if not children or not parents:
        return []
    rng = random.Random(seed)
    out: list[Pair] = []
    while len(out) < n:
        left = rng.choice(children)
        right = rng.choice(parents)
        if left is not right:
            out.append((left, right))
    return out


def same_template_pairs(tickets: Sequence[Ticket], n: int, seed: int) -> list[Pair]:
    """Pairs of tickets sharing a description template. The positive control.

    NOT a set of true duplicates — same template means "same mail-merge shell",
    and 209 rows share the top one. Its job is to prove the instrument is alive:
    if a genuinely related pair scored the same as dice, the measurement would
    be broken and "no signal" would mean nothing. These pairs are related by
    construction, and they score far above baseline on every signal, on the
    same code path and the same real rows as the claims.
    """
    groups: dict[str, list[Ticket]] = defaultdict(list)
    for ticket in tickets:
        if ticket.description:
            groups[description_template(ticket.description)].append(ticket)
    shared = [g for g in groups.values() if len(g) > 1]
    if not shared:
        return []
    rng = random.Random(seed)
    out: list[Pair] = []
    while len(out) < n:
        group = rng.choice(shared)
        left, right = rng.sample(group, 2)
        out.append((left, right))
    return out


# --------------------------------------------------------------------------- #
# Significance — is the gap bigger than the noise?
# --------------------------------------------------------------------------- #


def _normal_p(z: float) -> float:
    """Two-sided p for a standard normal. erfc, so no scipy."""
    return math.erfc(abs(z) / math.sqrt(2.0))


def proportion_z(a_hits: int, a_n: int, b_hits: int, b_n: int) -> tuple[float, float]:
    """Two-proportion z and its two-sided p. (0.0, 1.0) when undefined."""
    if a_n == 0 or b_n == 0:
        return 0.0, 1.0
    pooled = (a_hits + b_hits) / (a_n + b_n)
    se = math.sqrt(pooled * (1 - pooled) * (1 / a_n + 1 / b_n))
    if se == 0:
        return 0.0, 1.0
    z = (a_hits / a_n - b_hits / b_n) / se
    return z, _normal_p(z)


def half_width(rate: float, n: int) -> float:
    """Half the 95% CI for a proportion. Printed so the baseline's own precision
    is visible — an imprecise baseline is the one way this whole method fails,
    and it fails by manufacturing a signal rather than by hiding one."""
    if n <= 0:
        return 0.0
    return 1.96 * math.sqrt(max(rate * (1 - rate), 0.0) / n)


def detectable_effect(baseline_rate: float, n: int, power: float = 0.80) -> float:
    """Smallest excess over `baseline_rate` this test would catch, in proportion.

    The number that turns "not significant" from a shrug into an argument. A
    null result only means something if the test could have found the effect;
    otherwise "we saw nothing" and "we could not have seen anything" print the
    same. With n=823 the answer is a few percentage points, and §5 shows a real
    duplicate relationship is worth tens — so the null here is informative, not
    underpowered.
    """
    if n <= 0 or not 0 < baseline_rate < 1:
        return 0.0
    z_alpha, z_beta = 1.96, {0.80: 0.8416, 0.90: 1.2816}.get(power, 0.8416)
    return (z_alpha + z_beta) * math.sqrt(2 * baseline_rate * (1 - baseline_rate) / n)


def chi_square_uniform(values: Sequence[int], low: int, high: int) -> tuple[float, int]:
    """Chi-square of `values` against Uniform{low..high}, and its df.

    Used on the id gaps in §4. A good fit is not a curiosity — it names the
    generator. "The target is the child's number minus a uniform draw from
    1..50" is a falsifiable claim about how these rows were made, and this is
    the falsification test it survives.
    """
    bins = high - low + 1
    if bins < 2 or not values:
        return 0.0, 0
    observed = Counter(values)
    expected = len(values) / bins
    chi = sum((observed.get(k, 0) - expected) ** 2 / expected for k in range(low, high + 1))
    return chi, bins - 1


def chi_square_critical(df: int, z: float = 1.645) -> float:
    """Upper 5% critical value for chi-square, via Wilson-Hilferty. No scipy.

    Accurate to ~0.1% for the df used here (checked against the published table:
    df=49 gives 66.3 against a true 66.34).
    """
    if df <= 0:
        return 0.0
    return df * (1 - 2 / (9 * df) + z * math.sqrt(2 / (9 * df))) ** 3


def _ranks(values: Sequence[float]) -> list[float]:
    """Average ranks, ties shared. The tie handling matters: 501 rows here share
    a timestamp to the second, and competition-ranking them would invent an
    ordering the data does not contain."""
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and values[order[j + 1]] == values[order[i]]:
            j += 1
        shared = (i + j) / 2 + 1
        for k in range(i, j + 1):
            ranks[order[k]] = shared
        i = j + 1
    return ranks


def spearman(xs: Sequence[float], ys: Sequence[float]) -> float:
    """Rank correlation, exact over every row rather than sampled.

    §4 rests on one load-bearing fact: ticket numbers in this file carry no time
    information. That is asserted often enough about id columns to be worth
    measuring rather than assuming — if numbers WERE chronological, "the target
    is always a lower number" would be evidence FOR the claims instead of
    against them, and the whole reading of §4 would invert.
    """
    if len(xs) < 2 or len(xs) != len(ys):
        return 0.0
    rx, ry = _ranks(xs), _ranks(ys)
    mx, my = statistics.fmean(rx), statistics.fmean(ry)
    num = sum((a - mx) * (b - my) for a, b in zip(rx, ry))
    den = math.sqrt(sum((a - mx) ** 2 for a in rx) * sum((b - my) ** 2 for b in ry))
    return num / den if den else 0.0


def mean_z(
    a_mean: float, a_var: float, a_n: int, b_mean: float, b_var: float, b_n: int
) -> tuple[float, float]:
    """Welch z on two means. n is in the thousands here, so z rather than t."""
    if a_n == 0 or b_n == 0:
        return 0.0, 1.0
    se = math.sqrt(a_var / a_n + b_var / b_n)
    if se == 0:
        return 0.0, 1.0
    z = (a_mean - b_mean) / se
    return z, _normal_p(z)


# --------------------------------------------------------------------------- #
# Where the pointers actually come from
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class PointerStructure:
    """Forensics on the pointers themselves, ignoring ticket content entirely.

    §2 shows the claims carry no signal. This is the positive half of the case:
    not "we found nothing" but "we found the rule that generated them".
    """

    claims: int
    resolvable: int
    self_referential: int
    distinct_parents: int
    reference_counts: Counter[int]  # times-referenced -> number of parents
    chain_parents: int  # parents that are themselves duplicate children
    chain_claims: int
    id_gaps: list[int]  # child number - target number, where both are known
    parent_earlier: int  # by created_at — what a real duplicate must look like
    parent_later: int  # physically impossible for a real duplicate
    same_instant: int
    undated: int
    components: int  # connected components if every claim were merged
    largest_component: int
    rows_lost_to_merge: int
    universe: int  # tickets with a usable number — the draw pool
    gap_chi_square: float  # fit of the near gaps to Uniform{1..NEAR_GAP}
    gap_chi_df: int
    id_time_rho: float  # Spearman(ticket number, created_at) over the whole file
    id_time_n: int
    # The near/far split is clean rather than a tail: every claim whose gap
    # exceeds NEAR_GAP comes from a strictly higher block of ticket numbers than
    # every claim whose gap does not. Two batches, two rules — reported because
    # "801 of 823 fit the rule" is the honest sentence, not "all of them do".
    # The split is recomputed from silver in tests/test_profile_expectations.py:
    # if the far batch ever empties, this caveat describes a subtlety that no
    # longer exists and should be deleted rather than left to look careful.
    far_gap_claims: int
    near_gap_max_child: int | None
    far_gap_min_child: int | None

    @property
    def backwards_by_id(self) -> int:
        return sum(1 for g in self.id_gaps if g > 0)

    @property
    def near_gaps(self) -> int:
        """Claims whose target is within NEAR_GAP ticket numbers below the child."""
        return sum(1 for g in self.id_gaps if 0 < g <= NEAR_GAP)


def analyse_pointers(claims: Sequence[Claim], tickets: Sequence[Ticket]) -> PointerStructure:
    """Everything measurable about the pointers without looking at the tickets."""
    child_numbers = {c.child.number for c in claims if c.child.number is not None}
    targets = [c.target for c in claims]
    ref_counts = Counter(targets)

    gaps = [
        c.child.number - c.target
        for c in claims
        if c.child.number is not None and c.parent is not None
    ]

    earlier = later = same = undated = 0
    for claim in claims:
        if claim.parent is None:
            continue
        child_at, parent_at = claim.child.created_at, claim.parent.created_at
        if child_at is None or parent_at is None:
            undated += 1
        elif parent_at < child_at:
            earlier += 1
        elif parent_at > child_at:
            later += 1
        else:
            same += 1

    components, largest = _merge_components(claims)
    chi, df = chi_square_uniform([g for g in gaps if 0 < g <= NEAR_GAP], 1, NEAR_GAP)

    near_children = [
        c.child.number
        for c in claims
        if c.parent is not None and c.child.number is not None
        and 0 < c.child.number - c.target <= NEAR_GAP
    ]
    far_children = [
        c.child.number
        for c in claims
        if c.parent is not None and c.child.number is not None
        and c.child.number - c.target > NEAR_GAP
    ]

    dated = [t for t in tickets if t.number is not None and t.created_at is not None]
    rho = spearman(
        [float(t.number) for t in dated],  # type: ignore[arg-type]
        [t.created_at.timestamp() for t in dated],  # type: ignore[union-attr]
    )

    return PointerStructure(
        claims=len(claims),
        resolvable=sum(1 for c in claims if c.resolved),
        self_referential=sum(1 for c in claims if c.child.number == c.target),
        distinct_parents=len(ref_counts),
        reference_counts=Counter(ref_counts.values()),
        chain_parents=len(set(targets) & child_numbers),
        chain_claims=sum(1 for t in targets if t in child_numbers),
        id_gaps=gaps,
        parent_earlier=earlier,
        parent_later=later,
        same_instant=same,
        undated=undated,
        components=components,
        largest_component=largest,
        rows_lost_to_merge=sum(1 for c in claims if c.resolved),
        universe=sum(1 for t in tickets if t.number is not None),
        gap_chi_square=chi,
        gap_chi_df=df,
        id_time_rho=rho,
        id_time_n=len(dated),
        far_gap_claims=len(far_children),
        near_gap_max_child=max(near_children) if near_children else None,
        far_gap_min_child=min(far_children) if far_children else None,
    )


def _merge_components(claims: Sequence[Claim]) -> tuple[int, int]:
    """Union-find over the claim edges: what a transitive merge would collapse.

    Chains mean the damage is not 823 independent two-row merges. If A claims B
    and B claims C, a naive merge folds three tickets into one, and the size of
    the largest component is how many unrelated events end up as a single row.
    """
    parent: dict[int, int] = {}

    def find(x: int) -> int:
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: int, b: int) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[ra] = rb

    for claim in claims:
        if claim.child.number is None or claim.parent is None:
            continue
        union(claim.child.number, claim.target)

    if not parent:
        return 0, 0
    sizes = Counter(find(x) for x in parent)
    return len(sizes), max(sizes.values())


def expected_repeat_parents(claims: int, universe: int) -> tuple[float, float]:
    """Poisson expectation for parents referenced exactly twice / three times.

    If the targets were drawn independently, collisions follow Poisson(k/N).
    Reporting the expectation next to the observation stops "47 parents were
    named twice!" from reading as a pattern when it is what dice do.
    """
    if universe <= 0:
        return 0.0, 0.0
    lam = claims / universe
    base = universe * math.exp(-lam)
    return base * lam**2 / 2, base * lam**3 / 6


# --------------------------------------------------------------------------- #
# Why not embeddings or MinHash
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class TemplateCensus:
    """How templated the descriptions are — the case against similarity search."""

    rows_with_description: int
    distinct_descriptions: int
    templates: int
    largest_template: int
    largest_template_text: str
    largest_exact_group: int
    largest_exact_text: str
    rows_in_shared_templates: int
    # Pairs a near-duplicate detector would surface at template-level recall.
    # Every pair inside a shared template is a near-duplicate by any string or
    # embedding measure, so this is the false-positive pool, counted not guessed.
    false_positive_pool: int
    claimed_pairs_with_identical_description: int
    baseline_identical_rate: float


def census_templates(
    tickets: Sequence[Ticket],
    claimed: Corroboration,
    baseline: Corroboration,
) -> TemplateCensus:
    described = [t for t in tickets if t.description]
    exact = Counter(t.description for t in described)
    templates = Counter(description_template(t.description) for t in described)
    shared = {k: v for k, v in templates.items() if v > 1}
    top_template, top_n = templates.most_common(1)[0] if templates else ("", 0)
    top_exact, top_exact_n = exact.most_common(1)[0] if exact else ("", 0)
    pairs = sum(v * (v - 1) // 2 for v in shared.values())
    return TemplateCensus(
        rows_with_description=len(described),
        distinct_descriptions=len(exact),
        templates=len(templates),
        largest_template=top_n,
        largest_template_text=top_template,
        largest_exact_group=top_exact_n,
        largest_exact_text=top_exact,
        rows_in_shared_templates=sum(shared.values()),
        false_positive_pool=pairs,
        claimed_pairs_with_identical_description=claimed.identical_description,
        baseline_identical_rate=baseline.identical_rate,
    )


# --------------------------------------------------------------------------- #
# The verdict
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class SignalVerdict:
    """One signal, its baselines, and whether the gap survives a significance test.

    Carries every number the report prints for its row. The alternative — the
    renderer looking values back up by signal name — breaks silently the day a
    label is reworded, and prints the wrong column rather than failing.
    """

    name: str
    claimed: float
    baseline: float  # uniform-random
    matched: float  # child-matched
    z: float
    p: float
    is_rate: bool = True  # False for the Jaccard score, which is not a percentage

    @property
    def delta(self) -> float:
        return self.claimed - self.baseline

    @property
    def reading(self) -> str:
        if self.p >= 0.05:
            return "indistinguishable from chance"
        return "ABOVE chance" if self.delta > 0 else "BELOW chance"


def verdict_signals(
    claimed: Corroboration,
    baseline: Corroboration,
    matched: Corroboration | None = None,
) -> list[SignalVerdict]:
    """Every headline signal, each with its own significance test."""
    matched = matched or baseline
    bz, bp = proportion_z(
        claimed.building_agree,
        claimed.building_comparable,
        baseline.building_agree,
        baseline.building_comparable,
    )
    cz, cp = proportion_z(
        claimed.category_agree,
        claimed.category_comparable,
        baseline.category_agree,
        baseline.category_comparable,
    )
    jz, jp = mean_z(
        claimed.jaccard_mean,
        claimed.jaccard_var,
        claimed.pairs,
        baseline.jaccard_mean,
        baseline.jaccard_var,
        baseline.pairs,
    )
    signals = [
        SignalVerdict(
            "same building",
            claimed.building_rate,
            baseline.building_rate,
            matched.building_rate,
            bz,
            bp,
        ),
        SignalVerdict(
            "same category",
            claimed.category_rate,
            baseline.category_rate,
            matched.category_rate,
            cz,
            cp,
        ),
        SignalVerdict(
            "description Jaccard",
            claimed.jaccard_mean,
            baseline.jaccard_mean,
            matched.jaccard_mean,
            jz,
            jp,
            is_rate=False,
        ),
    ]
    if claimed.canonical_comparable and baseline.canonical_comparable:
        kz, kp = proportion_z(
            claimed.canonical_agree,
            claimed.canonical_comparable,
            baseline.canonical_agree,
            baseline.canonical_comparable,
        )
        signals.insert(
            2,
            SignalVerdict(
                "same category (canon)",
                claimed.canonical_rate,
                baseline.canonical_rate,
                matched.canonical_rate,
                kz,
                kp,
            ),
        )
    return signals


def corroborated(signals: Sequence[SignalVerdict]) -> bool:
    """Is ANY signal significantly above chance? One would be enough to pause."""
    return any(s.delta > 0 and s.p < 0.05 for s in signals)


@dataclass(frozen=True)
class Analysis:
    """Every number the report prints, plus what produced them.

    Carrying `path`, `seed` and `baseline_n` alongside the results is what makes
    the report self-describing: the header states the exact inputs a reader
    needs to reproduce it, and it cannot drift from the run that made it,
    because it is the same object.
    """

    path: Path
    seed: int
    baseline_n: int
    tickets: list[Ticket]
    claims: list[Claim]
    claimed: Corroboration
    uniform: Corroboration
    matched: Corroboration
    control: Corroboration
    pointers: PointerStructure
    census: TemplateCensus
    signals: list[SignalVerdict]
    seed_spread: dict[str, tuple[float, float]]


# --------------------------------------------------------------------------- #
# Report
# --------------------------------------------------------------------------- #

_RULE = "=" * 78
_THIN = "-" * 78


def _pct(value: float) -> str:
    return f"{value * 100:6.2f}%"


def _p(value: float) -> str:
    return "<0.001" if value < 0.001 else f"{value:.3f}"


def render(r: Analysis) -> None:
    """Print the report. One function per section, in the order they are read.

    Split by section rather than written as one long emit, so that changing what
    §4 argues cannot accidentally reflow §2, and so each section's inputs are
    visible in its signature.
    """
    _render_header(r)
    _render_claims(r)
    _render_comparison(r)
    _render_power(r)
    _render_pointers(r)
    _render_pointer_targets(r)
    _render_control(r)
    _render_templates(r)
    _render_verdict(r)


def _render_header(r: Analysis) -> None:
    notes = sum(1 for t in r.tickets if t.note)
    print()
    print(_RULE)
    print(f"  DUPLICATE CLAIMS — {len(r.claims):,} assertions, measured against chance")
    print(_RULE)
    print(f"  source        {r.path}")
    print(f"  rows          {len(r.tickets):,}   ({notes:,} carry a resolution note)")
    print(f"  seed          {r.seed}   baseline pairs {r.baseline_n:,}")


def _render_claims(r: Analysis) -> None:
    mentions = sum(1 for t in r.tickets if mentions_claim(t.note))
    print(f"\n{_THIN}\n  1. THE CLAIMS\n{_THIN}")
    print(f"  notes asserting a duplicate            {mentions:>7,}")
    print(f"  ... with a ticket number parsed out    {len(r.claims):>7,}"
          f"   ({_rate(len(r.claims), mentions) * 100:.1f}%)")
    print(f"  ... whose target is a real ticket_id   {r.pointers.resolvable:>7,}"
          f"   ({_rate(r.pointers.resolvable, len(r.claims)) * 100:.1f}%)")
    print(f"  ... pointing at themselves             {r.pointers.self_referential:>7,}")
    print()
    print("  100% resolvability is the trap. It proves the number is in range,")
    print("  which is what a random draw from the id column also produces. It is")
    print("  not evidence that the two tickets describe the same event, and §2 is")
    print("  the only thing in this report that can speak to that.")


def _render_comparison(r: Analysis) -> None:
    claimed, uniform, matched = r.claimed, r.uniform, r.matched
    print(f"\n{_THIN}\n  2. DO CLAIMED PAIRS RESEMBLE EACH OTHER MORE THAN DICE?\n{_THIN}")
    print(f"  claimed pairs {claimed.pairs:,}   uniform-random {uniform.pairs:,}"
          f"   child-matched {matched.pairs:,}")
    print()
    print(f"  {'signal':<24}{'claimed':>9}{'random':>9}{'matched':>9}"
          f"{'delta':>9}{'p':>9}  reading")
    for signal in r.signals:
        fmt = _pct if signal.is_rate else (lambda v: f"{v:.4f}")
        delta = f"{signal.delta * 100:+.2f}pp" if signal.is_rate else f"{signal.delta:+.4f}"
        print(
            f"  {signal.name:<24}{fmt(signal.claimed):>9}{fmt(signal.baseline):>9}"
            f"{fmt(signal.matched):>9}{delta:>9}{_p(signal.p):>9}  {signal.reading}"
        )
    print(f"  {'identical description':<24}{_pct(claimed.identical_rate):>9}"
          f"{_pct(uniform.identical_rate):>9}{_pct(matched.identical_rate):>9}"
          f"{'':>9}{'':>9}  {claimed.identical_description} pair; chance predicts "
          f"{uniform.identical_rate * claimed.pairs:.1f}")

    print()
    print("  Jaccard robustness (minimum token length):")
    for n in sorted(claimed.jaccard_by_min_length):
        mine, theirs = claimed.jaccard_by_min_length[n], uniform.jaccard_by_min_length[n]
        print(f"    >= {n} chars   claimed {mine:.4f}   random {theirs:.4f}"
              f"   -> {'below' if mine < theirs else 'above'}")

    print()
    print("  Baseline precision — the one way this method fails is a baseline too")
    print("  noisy to compare against, and it fails by INVENTING a signal:")
    print(f"    same building  {_pct(uniform.building_rate)} +/-"
          f" {half_width(uniform.building_rate, uniform.pairs) * 100:.2f}pp   (95% CI,"
          f" N={uniform.pairs:,})")
    print(f"    same category  {_pct(uniform.category_rate)} +/-"
          f" {half_width(uniform.category_rate, uniform.pairs) * 100:.2f}pp")
    if uniform.pairs < MIN_BASELINE_PAIRS:
        print(f"    WARNING: N below {MIN_BASELINE_PAIRS:,} — the baseline is the noisy")
        print("             number here, and the verdict below is not trustworthy.")

    print()
    print("  Baseline stability (was the seed shopped?):")
    for name, (low, high) in r.seed_spread.items():
        print(f"    {name:<22} across seeds {SEED_STABILITY_SEEDS}: {low:.4f} .. {high:.4f}")


def _render_power(r: Analysis) -> None:
    print(f"\n{_THIN}\n  3. WHAT THE SIGNALS ADD UP TO — AND COULD WE HAVE SEEN ONE?\n{_THIN}")
    above = [s for s in r.signals if s.delta > 0 and s.p < 0.05]
    lower = [s for s in r.signals if s.delta < 0]
    print(f"  signals significantly ABOVE chance     {len(above)} of {len(r.signals)}"
          f"{'  (' + ', '.join(s.name for s in above) + ')' if above else ''}")
    print(f"  point estimates BELOW the baseline     {len(lower)} of {len(r.signals)}"
          f"{'  (' + ', '.join(s.name for s in lower) + ')' if lower else ''}")
    print()
    mde = detectable_effect(r.uniform.building_rate, r.claimed.pairs)
    real = r.control.building_rate - r.uniform.building_rate
    if mde <= 0:
        # No claims, or a baseline with no variance. Nothing to say, and saying
        # something anyway is how a report starts inventing findings.
        print("  Not enough claimed pairs to run a power calculation.")
        return
    print("  A null result is only worth anything if the test had the power to")
    print("  find the effect. It did, by a wide margin:")
    print(f"    smallest same-building excess detectable at 80% power, n={r.claimed.pairs}"
          f"   +{mde * 100:.1f}pp")
    print("    excess a genuinely related pair produces (§5)"
          f"                    +{real * 100:.1f}pp")
    print("    excess actually measured on the claimed pairs"
          f"                     {r.signals[0].delta * 100:+.1f}pp")
    print()
    print(f"  The real effect is {real / mde:.0f}x the detection threshold. If a meaningful")
    print("  fraction of these claims were true, this table could not look like")
    print("  this. And the signals that moved moved the WRONG WAY — categories")
    print("  agree LESS often than dice, which no partially-true set of claims")
    print("  produces. That is not a weak signal; it is the shape of no")
    print("  relationship at all, plus noise in both directions.")


def _render_pointers(r: Analysis) -> None:
    p = r.pointers
    print(f"\n{_THIN}\n  4. WHERE THE POINTERS ACTUALLY COME FROM\n{_THIN}")
    gaps = sorted(p.id_gaps)
    if gaps:
        crit = chi_square_critical(p.gap_chi_df)
        fit = "consistent with" if p.gap_chi_square < crit else "DEPARTS from"
        print(f"  target id BELOW child id               {p.backwards_by_id:>7,}"
              f" of {len(gaps):,}")
        print(f"  ... and within {NEAR_GAP} numbers of it        {p.near_gaps:>7,}"
              f"   (median gap {statistics.median(gaps):.0f},"
              f" min {gaps[0]}, max {gaps[-1]})")
        print(f"  those gaps vs Uniform{{1..{NEAR_GAP}}}          "
              f"chi2={p.gap_chi_square:.1f} df={p.gap_chi_df}"
              f" (5% crit {crit:.1f}) — {fit} uniform")
    print(f"  Spearman(ticket number, created_at)    {p.id_time_rho:>7.4f}"
          f"   over {p.id_time_n:,} rows")
    print(f"  parent created EARLIER than child      {p.parent_earlier:>7,}")
    print(f"  parent created LATER than child        {p.parent_later:>7,}"
          "   <-- impossible for a real duplicate")
    if p.same_instant or p.undated:
        print(f"  same instant / undated                 "
              f"{p.same_instant:>7,} / {p.undated:,}")

    print()
    print("  This is the positive half of the case. §2 says the claims carry no")
    print(f"  signal; this says what they carry instead. For {p.near_gaps} of"
          f" {len(gaps)} claims the")
    print("  target is the child's own ticket number minus a uniform draw from")
    print(f"  1..{NEAR_GAP} — a rule that reads nothing from the ticket: not the building,")
    print("  not the category, not the text, not the date.")
    if p.far_gap_claims and p.far_gap_min_child and p.near_gap_max_child:
        print()
        print(f"  The other {p.far_gap_claims} are not a ragged tail of that rule, they are a")
        print(f"  SECOND rule: every one has a child number >= {p.far_gap_min_child:,},"
              " and every")
        print(f"  claim fitting the first rule has one <= {p.near_gap_max_child:,}."
              " The split is clean,")
        print("  with no overlap — two batches, two generators. Neither reads the")
        print("  ticket.")

    print()
    print("  The rho above is what makes the two date lines fatal rather than")
    print("  merely odd. Ticket numbers here are NOT chronological — rho is")
    print("  effectively zero — so 'always a lower number' buys no ordering in")
    print("  time, and the rule fires roughly half its pointers at tickets created")
    print("  AFTER the ticket claiming to duplicate them. A person closing a")
    print("  duplicate cannot cite a ticket from the future. A random number does")
    print("  it half the time, and here it does.")
    print()
    print("  (Had rho been near 1, this section would read the other way: a lower")
    print("  number would mean an earlier ticket, and the pointers would be aimed")
    print("  exactly where genuine duplicates belong. It is measured, not assumed,")
    print("  because the conclusion inverts on it.)")


def _render_pointer_targets(r: Analysis) -> None:
    """The second half of section 4: WHO the pointers land on, and the merge cost.

    Split from _render_pointers because the two halves answer different questions
    — how the target is chosen, then what choosing it that way implies — and
    because one 57-statement function tripped the PLR0915 limit this repo now
    enforces. The section heading stays in the first half; this continues it.
    """
    p = r.pointers
    print()
    twice, thrice = expected_repeat_parents(len(r.claims), p.universe)
    print(f"  distinct parents referenced            {p.distinct_parents:>7,}")
    for times in sorted(p.reference_counts):
        expected = {2: twice, 3: thrice}.get(times)
        note = f"   (chance predicts {expected:.1f})" if expected is not None else ""
        print(f"  ... referenced {times}x{'':<24}{p.reference_counts[times]:>7,}{note}")
    print(f"      'chance predicts' assumes uniform draws over all {p.universe:,} ids;")
    print("      the narrow window above concentrates them, so a mild excess of")
    print("      repeats is what that rule predicts too. Reported, not leaned on.")
    print(f"  parents that are themselves claimants   {p.chain_parents:>7,}"
          f"   ({p.chain_claims:,} claims form chains)")
    print("      A chain is its own disproof: if A is a duplicate of B and B is a")
    print("      duplicate of C, the 'authoritative' parent was itself closed as")
    print("      not-the-real-ticket. Merging would fold all three into one row.")

    print()
    print(f"  IF MERGED: {p.rows_lost_to_merge:,} rows deleted"
          f" ({_rate(p.rows_lost_to_merge, len(r.tickets)) * 100:.2f}% of the file),")
    print(f"             collapsing into {p.components:,} components,"
          f" largest {p.largest_component} tickets.")
    print("             The deleted rows are the only evidence the merge was wrong.")


def _render_control(r: Analysis) -> None:
    control, claimed, uniform = r.control, r.claimed, r.uniform
    print(f"\n{_THIN}\n  5. POSITIVE CONTROL — the instrument is not stuck on 'no'\n{_THIN}")
    print(f"  {'signal':<24}{'related':>9}{'claimed':>9}{'random':>9}")
    print(f"  {'same building':<24}{_pct(control.building_rate):>9}"
          f"{_pct(claimed.building_rate):>9}{_pct(uniform.building_rate):>9}")
    print(f"  {'same category':<24}{_pct(control.category_rate):>9}"
          f"{_pct(claimed.category_rate):>9}{_pct(uniform.category_rate):>9}")
    print(f"  {'description Jaccard':<24}{control.jaccard_mean:>9.4f}"
          f"{claimed.jaccard_mean:>9.4f}{uniform.jaccard_mean:>9.4f}")
    print()
    print("  'related' = pairs sharing a description template, scored by the same")
    print("  code on the same real rows. They are not certified duplicates, but")
    print("  they are certainly related — and the measurement sees it instantly.")
    print("  So when it reports nothing for the claimed pairs, that is a reading,")
    print("  not a malfunction. tests/test_duplicates.py makes the same point with")
    print("  synthetic true duplicates and requires them to clear the baseline.")


def _render_templates(r: Analysis) -> None:
    c, claimed, uniform = r.census, r.claimed, r.uniform
    by_chance = uniform.identical_rate * claimed.pairs
    print(f"\n{_THIN}\n  6. WOULD EMBEDDINGS OR MinHash FIND THE REAL DUPLICATES?\n{_THIN}")
    print(f"  rows with a description                {c.rows_with_description:>7,}")
    print(f"  distinct description strings           {c.distinct_descriptions:>7,}")
    print(f"  ... collapsing to templates (digits->N){c.templates:>7,}")
    print(f"  largest template                       {c.largest_template:>7,} rows"
          f"   {c.largest_template_text[:38]!r}")
    print(f"  largest identical-string group         {c.largest_exact_group:>7,} rows"
          f"   {c.largest_exact_text[:38]!r}")
    print(f"  pairs inside a shared template         {c.false_positive_pool:>7,}")
    print(f"  claimed pairs sharing a description    "
          f"{c.claimed_pairs_with_identical_description:>7,} of {claimed.pairs:,}")
    print()
    print("  NO — and this is a measurement, not a preference. Similarity search")
    print(f"  ranks by description, but {c.false_positive_pool:,} unrelated pairs are already")
    print("  string-identical modulo a room number, so anything with enough recall")
    print("  to be useful returns those first. And on the other side it would")
    print(f"  recover {c.claimed_pairs_with_identical_description} of the"
          f" {claimed.pairs:,} declared pairs — where chance alone")
    print(f"  predicts {by_chance:.1f}. Maximum false positives, no recall. The cost is not")
    print("  the embedding bill; it is that the output would look authoritative")
    print("  while being an index of the mail merge.")
    print()
    print("  A near-duplicate detector IS the right tool for this dataset — just")
    print("  not for validating these claims. Run it as its own proposal, over")
    print("  building + category + time window with descriptions as a tiebreak,")
    print("  and have a human confirm before anything merges.")


def _render_verdict(r: Analysis) -> None:
    p = r.pointers
    print(f"\n{_RULE}")
    if corroborated(r.signals):
        print("  VERDICT: at least one signal cleared chance. Do NOT merge on this")
        print("  report alone — investigate the signal named in §2 and re-run.")
    else:
        print("  VERDICT: FLAG THEM, MERGE NOTHING.")
        print()
        print(f"  {r.claimed.pairs:,} claims. Not one signal above chance — on a test with the")
        print("  power to find an effect twenty times smaller than a real duplicate")
        print("  relationship — and two rules in §4 that between them place every")
        print("  pointer using the child's ticket number alone, without reading a")
        print("  single field of the ticket. The notes are real text written by a")
        print("  real process; what they assert about the data is not true.")
        print()
        print("  So silver records them and stops: `unverified_dup_claim` on the")
        print("  row, the target number kept, the row kept. That leaves the claim")
        print("  countable, auditable and reversible. Merging would delete"
              f" {p.rows_lost_to_merge:,} rows")
        share = _rate(p.rows_lost_to_merge, len(r.tickets)) * 100
        print(f"  ({share:.1f}% of the file) on evidence that measures as noise, and would")
        print("  take the evidence of its own error with it.")
    print(_RULE)
    print()


# --------------------------------------------------------------------------- #
# Entry point
# --------------------------------------------------------------------------- #


def analyse(
    path: Path | None = None,
    seed: int = DEFAULT_SEED,
    baseline_n: int = DEFAULT_BASELINE_PAIRS,
    category_map: dict[str, str] | None = None,
) -> Analysis:
    """Run every measurement. Deterministic for a given (path, seed, baseline_n)."""
    path = path or DATA_FILE
    if baseline_n < MIN_BASELINE_PAIRS:
        log.warning(
            "baseline-n=%d is below %d — the baseline estimate is noisier than the "
            "claimed set it is compared against, and this test can report a signal "
            "that is not there. Treat the verdict as unreliable.",
            baseline_n,
            MIN_BASELINE_PAIRS,
        )
    tickets = load_tickets(path)
    index = index_by_number(tickets)
    claims = extract_claims(tickets, index)
    if category_map is None:
        category_map = load_category_map()

    pairs = [(c.child, c.parent) for c in claims if c.parent is not None]
    unresolved = len(claims) - len(pairs)
    if unresolved:
        log.warning(
            "%d of %d claims name a ticket that is not in the file",
            unresolved,
            len(claims),
        )

    claimed = corroborate("claimed", pairs, category_map)
    uniform = corroborate("uniform", random_pairs(tickets, baseline_n, seed), category_map)
    matched = corroborate("matched", child_matched_pairs(claims, baseline_n, seed), category_map)
    control = corroborate("related", same_template_pairs(tickets, baseline_n, seed), category_map)

    # The same baseline under three other seeds. If the conclusion depended on
    # the seed, this is where it would show, and it would show before a reviewer
    # had to ask.
    spread: dict[str, tuple[float, float]] = {}
    alt = [
        corroborate(f"s{s}", random_pairs(tickets, min(baseline_n, 20_000), s))
        for s in SEED_STABILITY_SEEDS
    ]
    for name, get in (
        ("same building", lambda c: c.building_rate),
        ("same category", lambda c: c.category_rate),
        ("description Jaccard", lambda c: c.jaccard_mean),
    ):
        values = [get(c) for c in alt]
        spread[name] = (min(values), max(values))

    return Analysis(
        path=path,
        seed=seed,
        baseline_n=baseline_n,
        tickets=tickets,
        claims=claims,
        claimed=claimed,
        uniform=uniform,
        matched=matched,
        control=control,
        pointers=analyse_pointers(claims, tickets),
        census=census_templates(tickets, claimed, uniform),
        signals=verdict_signals(claimed, uniform, matched),
        seed_spread=spread,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Test the 'Duplicate of ticket #N' claims against chance."
    )
    parser.add_argument("--data-file", type=Path, default=None, help=f"default {DATA_FILE}")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--baseline-n", type=int, default=DEFAULT_BASELINE_PAIRS)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="  %(levelname)-7s %(message)s")

    render(analyse(path=args.data_file, seed=args.seed, baseline_n=args.baseline_n))
    # Always 0. This is a report, and a report that can fail a build becomes a
    # report people stop running.
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
