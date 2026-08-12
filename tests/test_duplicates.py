"""Tests for the duplicate-claim analysis.

No database. The analysis reads `data/raw_tickets.csv` directly, so every test
here is a unit test and `make test` covers all of them.

Three groups are doing something beyond the usual:

`TestSyntheticDuplicates` is THE test in this file. Every other number here is
a null result, and a null result is worthless from a measurement that always
returns null — "no signal in the claims" and "the instrument is broken" print
identically. So this group feeds the SAME functions a set of hand-built genuine
duplicates and requires them to clear the baseline by a mile and to flip the
verdict to "corroborated". Without it, §2 of the report proves nothing.

`TestHeadlineNumbers` pins the real figures. They are the argument for not
merging 823 rows, and an argument that can drift silently is not one you can
defend six months later. If a change moves them, that change should have to say
so out loud.

`test_matches_silvers_parser` guards a seam. The analysis re-implements the
claim parser on purpose, so that the audit does not depend on the code being
audited — which is only safe if someone checks the two still agree.
"""

from __future__ import annotations

import random
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytest

# `[tool.pytest.ini_options] pythonpath` in pyproject.toml lists only "src", so
# the repo root — where `analysis/` lives — is not importable when pytest loads
# this module. Adding "." to that list is the tidier fix and belongs to whoever
# owns pyproject.toml; until then the workaround stays in the one file that
# needs it rather than leaking into a shared conftest.
_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from analysis import duplicates as dup  # noqa: E402
from pipeline import transform  # noqa: E402
from pipeline.config import DATA_FILE  # noqa: E402

# The seed and pair count every pinned number below was measured under.
SEED = dup.DEFAULT_SEED
BASELINE_N = dup.DEFAULT_BASELINE_PAIRS


@pytest.fixture(scope="module")
def analysis() -> dup.Analysis:
    """The full real-data run, once. ~2s, no database."""
    return dup.analyse(path=DATA_FILE, seed=SEED, baseline_n=BASELINE_N)


def _ticket(
    number: int,
    *,
    building: str = "HQ Floor 2",
    category: str = "Plumbing",
    description: str = "",
    created_at: datetime | None = None,
    note: str = "",
) -> dup.Ticket:
    return dup.Ticket(
        source_row=number,
        ticket_id=f"TKT-{number}",
        number=number,
        building=building,
        category=category,
        description=description,
        tokens=dup.tokenise(description),
        created_at=created_at,
        note=note,
    )


# --------------------------------------------------------------------------- #
# The claim parser
# --------------------------------------------------------------------------- #


class TestParseClaim:
    def test_extracts_the_number_from_the_real_note_text(self):
        """The exact sentence 823 rows carry."""
        assert dup.parse_claim("Duplicate of ticket #3098. Closing.") == 3098

    @pytest.mark.parametrize(
        "note, expected",
        [
            ("Duplicate of ticket #10623. Closing.", 10623),  # 5 digits, not truncated
            ("duplicate of ticket #1. closing.", 1),
            ("DUPLICATE OF TICKET #42.", 42),
            ("Dupe of #900", 900),  # variant silver's narrower regex would miss
            ("duplicate of TKT-4501", 4501),
            ("Duplicate of 77", 77),  # no hash
            ("  Duplicate of ticket #55. Closing.  ", 55),
        ],
    )
    def test_accepts_claim_variants(self, note, expected):
        """Deliberately broader than silver's pattern — see the module docstring."""
        assert dup.parse_claim(note) == expected

    @pytest.mark.parametrize(
        "note",
        [
            None,
            "",
            "   ",
            "Resolved on site.",
            "Temporary fix applied. Needs follow-up.",
            "Parts on order.",
            "Could not be reproduced.",
        ],
    )
    def test_ignores_notes_without_a_claim(self, note):
        assert dup.parse_claim(note) is None

    def test_a_number_alone_is_not_a_claim(self):
        """The regex must key on the assertion, not on the presence of digits.

        Otherwise every note mentioning a room or a part count becomes a claim,
        and the 823 becomes thousands of pointers to arbitrary tickets.
        """
        assert dup.parse_claim("Replaced 3 filters and cleared line #12.") is None
        assert dup.parse_claim("Escalated to vendor, PO 4471.") is None

    def test_duplicate_without_of_is_not_a_claim(self):
        """"Duplicate entry in the system" asserts nothing about another ticket."""
        assert dup.parse_claim("Duplicate entry in the system, ignore.") is None

    def test_mentions_claim_is_broader_than_parse_claim(self):
        assert dup.mentions_claim("Duplicate of ticket. Closing.")
        assert dup.parse_claim("Duplicate of ticket. Closing.") is None

    def test_matches_silvers_parser_on_every_real_note(self):
        """The two implementations must still agree on the real file.

        A disagreement means one of them is dropping claims. Silver's is the
        narrow one, so a difference here is a silver bug, not a tolerance to
        widen — hence an assertion rather than a warning.
        """
        tickets = dup.load_tickets(DATA_FILE)
        mine = {t.source_row: dup.parse_claim(t.note) for t in tickets}
        theirs = {t.source_row: transform.parse_dup_target(t.note) for t in tickets}
        assert mine == theirs


# --------------------------------------------------------------------------- #
# Similarity primitives
# --------------------------------------------------------------------------- #


class TestPrimitives:
    def test_jaccard_of_identical_text_is_one(self):
        t = dup.tokenise("Toilet in 3 floor men's restroom is overflowing")
        assert dup.jaccard(t, t) == 1.0

    def test_jaccard_of_disjoint_text_is_zero(self):
        assert dup.jaccard(dup.tokenise("badge reader"), dup.tokenise("wasp nest")) == 0.0

    def test_two_blank_descriptions_score_zero_not_one(self):
        """Two absent descriptions are not evidence of duplication.

        Scoring empty-vs-empty as a perfect match would inflate exactly the
        pairs carrying the least information, and 117 rows have no description.
        """
        assert dup.jaccard(dup.tokenise(""), dup.tokenise("")) == 0.0

    def test_tokenise_is_case_and_punctuation_insensitive(self):
        assert dup.tokenise("Toilet OVERFLOWING -- urgent!") == dup.tokenise(
            "  toilet, overflowing.  URGENT  "
        )

    def test_tokenise_splits_on_punctuation_inside_words(self):
        """'A/C' becomes {'a','c'}, not {'ac'} — documented, not accidental.

        It is a real limitation: the tokeniser cannot see that A/C and AC are
        the same thing. It does not touch the finding, because the baseline is
        computed with the identical tokeniser and eats the identical penalty.
        """
        assert dup.tokenise("A/C leaking") == {"a", "c", "leaking"}

    def test_template_blanks_the_variable_part(self):
        assert dup.description_template("Network jack at desk 42 not active.") == (
            dup.description_template("Network jack at desk 7 not active.")
        )

    def test_chi_square_critical_matches_the_published_table(self):
        assert dup.chi_square_critical(49) == pytest.approx(66.34, abs=0.1)
        assert dup.chi_square_critical(1) == pytest.approx(3.84, abs=0.1)

    def test_spearman_is_one_for_a_monotone_relationship(self):
        assert dup.spearman([1, 2, 3, 4, 5], [10, 20, 30, 40, 50]) == pytest.approx(1.0)
        assert dup.spearman([1, 2, 3, 4, 5], [50, 40, 30, 20, 10]) == pytest.approx(-1.0)

    def test_detectable_effect_shrinks_as_n_grows(self):
        assert dup.detectable_effect(0.06, 100) > dup.detectable_effect(0.06, 10_000)


# --------------------------------------------------------------------------- #
# Determinism — a report nobody can reproduce is an opinion
# --------------------------------------------------------------------------- #


class TestDeterminism:
    def test_random_pairs_are_identical_under_the_same_seed(self):
        tickets = [_ticket(i, description=f"thing {i}") for i in range(200)]
        a = dup.random_pairs(tickets, 500, seed=7)
        b = dup.random_pairs(tickets, 500, seed=7)
        assert [(x.number, y.number) for x, y in a] == [(x.number, y.number) for x, y in b]

    def test_random_pairs_differ_under_a_different_seed(self):
        """Guards against a baseline that is accidentally constant."""
        tickets = [_ticket(i, description=f"thing {i}") for i in range(200)]
        a = dup.random_pairs(tickets, 500, seed=7)
        b = dup.random_pairs(tickets, 500, seed=8)
        assert [(x.number, y.number) for x, y in a] != [(x.number, y.number) for x, y in b]

    def test_corroboration_is_deterministic_given_a_fixed_seed(self):
        tickets = [
            _ticket(i, building=f"B{i % 5}", category=f"C{i % 7}", description=f"leak in room {i}")
            for i in range(300)
        ]
        first = dup.corroborate("x", dup.random_pairs(tickets, 2_000, seed=SEED))
        second = dup.corroborate("x", dup.random_pairs(tickets, 2_000, seed=SEED))
        assert first == second

    def test_scoring_does_not_depend_on_pair_order(self):
        """Agreement is symmetric; only the pair CHOICE is random."""
        a = _ticket(1, building="HQ", category="Pest", description="wasp nest by door 4")
        b = _ticket(2, building="HQ", category="Pest", description="wasps near door 4")
        forward = dup.corroborate("x", [(a, b)])
        reverse = dup.corroborate("x", [(b, a)])
        assert forward == reverse

    def test_full_analysis_is_reproducible(self, analysis):
        again = dup.analyse(path=DATA_FILE, seed=SEED, baseline_n=BASELINE_N)
        assert again.claimed == analysis.claimed
        assert again.uniform == analysis.uniform
        assert again.matched == analysis.matched


# --------------------------------------------------------------------------- #
# THE POSITIVE CONTROL
# --------------------------------------------------------------------------- #


def _synthetic_world(n_duplicates: int = 400, n_noise: int = 2_000):
    """A file where 400 pairs really ARE duplicates, and 2,000 rows are not.

    Each true pair is two people reporting one event: same building, same
    category, same subject, different wording — which is what a real duplicate
    looks like and what the claimed pairs conspicuously do not.
    """
    buildings = ["HQ Floor 1", "HQ Floor 2", "Tower B", "Annex East", "Warehouse South"]
    categories = ["Plumbing", "HVAC", "Pest", "Electrical", "Access Control"]
    subjects = [
        ("toilet overflowing in the {b} mens restroom", "mens toilet overflowing at {b} urgent"),
        ("air conditioning not cooling on {b}", "ac unit at {b} is not cooling the floor"),
        ("wasp nest above the {b} entrance", "wasps nesting over the entrance at {b}"),
        ("breaker tripping in the {b} riser room", "riser room breaker keeps tripping {b}"),
        ("badge reader dead at the {b} side door", "side door badge reader not reading {b}"),
    ]
    base = datetime(2024, 1, 1)

    truth: list[tuple[dup.Ticket, dup.Ticket]] = []
    world: list[dup.Ticket] = []
    for i in range(n_duplicates):
        k = i % len(subjects)
        building, category = buildings[k], categories[k]
        left_text, right_text = (s.format(b=building) for s in subjects[k])
        left = _ticket(
            10_000 + i * 2,
            building=building,
            category=category,
            description=left_text,
            created_at=base + timedelta(hours=i),
        )
        right = _ticket(
            10_001 + i * 2,
            building=building,
            category=category,
            description=right_text,
            created_at=base + timedelta(hours=i, minutes=20),
        )
        truth.append((left, right))
        world += [left, right]

    # The noise has to be genuinely varied, or the baseline is inflated by the
    # test's own boilerplate and the comparison flatters itself. Sampled from a
    # wide vocabulary with a fixed seed rather than templated off the index.
    vocabulary = [
        "leak", "drain", "vent", "filter", "alarm", "siren", "cable", "switch", "panel",
        "lock", "hinge", "glass", "carpet", "ceiling", "window", "radiator", "boiler", "pump",
        "valve", "sensor", "camera", "printer", "kettle", "fridge", "chair", "desk", "locker",
        "gate", "ramp", "lamp", "bulb", "socket", "fuse", "duct", "spill", "odour", "damp",
        "mould", "rodent", "ant", "wasp", "fly", "noise", "draught", "heat", "cold"
    ]
    rng = random.Random(SEED)
    for j in range(n_noise):
        words = rng.sample(vocabulary, 6)
        world.append(
            _ticket(
                90_000 + j,
                building=buildings[j % len(buildings)],
                category=categories[(j * 3) % len(categories)],
                description=" ".join(words),
                created_at=base + timedelta(hours=j),
            )
        )
    return truth, world


@pytest.fixture(scope="module")
def measured() -> tuple[dup.Corroboration, dup.Corroboration]:
    """(true duplicates, random baseline) over the synthetic world."""
    truth, world = _synthetic_world()
    return (
        dup.corroborate("true duplicates", truth),
        dup.corroborate("random", dup.random_pairs(world, 20_000, seed=SEED)),
    )


class TestSyntheticDuplicates:
    """THE MOST IMPORTANT TEST HERE. Proves the measurement can say yes."""

    def test_true_duplicates_agree_on_building_far_above_baseline(self, measured):
        real, chance = measured
        assert real.building_rate == 1.0
        assert real.building_rate > chance.building_rate * 4

    def test_true_duplicates_agree_on_category_far_above_baseline(self, measured):
        real, chance = measured
        assert real.category_rate == 1.0
        assert real.category_rate > chance.category_rate * 4

    def test_true_duplicates_share_description_wording_far_above_baseline(self, measured):
        real, chance = measured
        # Absolute and relative, because either alone can be gamed: a high ratio
        # over a near-zero baseline is meaningless, and a high absolute score
        # means nothing if random pairs score the same.
        assert real.jaccard_mean > 0.4
        assert real.jaccard_mean > chance.jaccard_mean * 5

    def test_every_signal_clears_significance(self, measured):
        """Not just bigger — bigger than the noise, by the same test §2 uses."""
        real, chance = measured
        for signal in dup.verdict_signals(real, chance):
            assert signal.delta > 0, signal.name
            assert signal.p < 0.001, (signal.name, signal.p)
            assert signal.reading == "ABOVE chance"

    def test_the_verdict_function_flips_to_corroborated(self, measured):
        """The exact call the report makes. On real duplicates it must say yes.

        This is what makes the real-data 'no' meaningful: the same predicate,
        on the same code path, returns True when the duplicates are genuine.
        """
        real, chance = measured
        assert dup.corroborated(dup.verdict_signals(real, chance)) is True

    def test_true_duplicates_beat_the_claimed_pairs_by_an_order_of_magnitude(
        self, measured, analysis
    ):
        real, _ = measured
        assert real.building_rate > analysis.claimed.building_rate * 10
        assert real.jaccard_mean > analysis.claimed.jaccard_mean * 10

    def test_detection_threshold_is_far_below_the_real_effect(self, measured, analysis):
        """The power argument in §3, asserted rather than merely printed."""
        real, chance = measured
        threshold = dup.detectable_effect(chance.building_rate, analysis.claimed.pairs)
        assert real.building_rate - chance.building_rate > threshold * 10


class TestRealDataPositiveControl:
    """The same point made on real rows, not synthetic ones."""

    def test_same_template_pairs_score_far_above_baseline(self, analysis):
        assert analysis.control.building_rate > analysis.uniform.building_rate * 5
        assert analysis.control.jaccard_mean > analysis.uniform.jaccard_mean * 10

    def test_same_template_pairs_score_far_above_the_claimed_pairs(self, analysis):
        assert analysis.control.building_rate > analysis.claimed.building_rate * 5
        assert analysis.control.jaccard_mean > analysis.claimed.jaccard_mean * 10


# --------------------------------------------------------------------------- #
# The headline numbers, pinned
# --------------------------------------------------------------------------- #


class TestHeadlineNumbers:
    def test_claim_counts(self, analysis):
        assert len(analysis.claims) == 823
        assert analysis.pointers.resolvable == 823, "every pointer resolves — the trap"
        assert analysis.pointers.self_referential == 0

    def test_every_note_asserting_a_duplicate_also_parses(self, analysis):
        mentions = sum(1 for t in analysis.tickets if dup.mentions_claim(t.note))
        assert mentions == len(analysis.claims) == 823

    def test_claimed_pair_agreement(self, analysis):
        c = analysis.claimed
        assert (c.building_agree, c.building_comparable) == (56, 823)  # 6.80%
        assert (c.category_agree, c.category_comparable) == (14, 823)  # 1.70%
        assert c.identical_description == 1
        assert c.jaccard_mean == pytest.approx(0.0409, abs=0.0002)

    def test_uniform_baseline(self, analysis):
        u = analysis.uniform
        assert u.pairs == BASELINE_N
        assert u.building_rate == pytest.approx(0.0582, abs=0.0002)
        assert u.category_rate == pytest.approx(0.0280, abs=0.0002)
        assert u.jaccard_mean == pytest.approx(0.0424, abs=0.0002)

    def test_child_matched_baseline_agrees_with_the_uniform_one(self, analysis):
        """If the two baselines disagreed, the claimed children would be a
        skewed population and the uniform baseline would be the wrong null."""
        u, m = analysis.uniform, analysis.matched
        assert m.building_rate == pytest.approx(u.building_rate, abs=0.005)
        assert m.category_rate == pytest.approx(u.category_rate, abs=0.005)
        assert m.jaccard_mean == pytest.approx(u.jaccard_mean, abs=0.005)

    @pytest.mark.parametrize("min_length", [3, 4])
    def test_jaccard_stays_below_baseline_at_every_token_length(self, analysis, min_length):
        """The finding is not an artefact of one tokenisation choice."""
        assert (
            analysis.claimed.jaccard_by_min_length[min_length]
            < analysis.uniform.jaccard_by_min_length[min_length]
        )

    def test_pointer_structure(self, analysis):
        p = analysis.pointers
        assert p.backwards_by_id == 823, "every target is a LOWER ticket number"
        assert p.near_gaps == 801, "801 of them within 50 numbers of the child"
        assert p.gap_chi_square < dup.chi_square_critical(p.gap_chi_df)
        assert (p.parent_earlier, p.parent_later) == (409, 414)
        assert p.distinct_parents == 774
        assert p.reference_counts[2] == 47
        assert (p.chain_parents, p.chain_claims) == (60, 66)
        assert (p.components, p.largest_component) == (714, 5)
        assert p.rows_lost_to_merge == 823

    def test_the_pointers_come_from_two_generators_not_one(self, analysis):
        """801 near, 22 far — and the split is by ticket-number block, cleanly.

        Pinned because it is the difference between "801 of 823 fit the rule"
        and the overstatement "all of them do". The 22 are a second batch, not
        a ragged tail of the first.
        """
        p = analysis.pointers
        assert p.far_gap_claims == 22
        assert p.near_gaps + p.far_gap_claims == 823
        assert p.near_gap_max_child == 10_997
        assert p.far_gap_min_child == 11_006
        assert p.far_gap_min_child > p.near_gap_max_child, "no overlap between batches"

    def test_ticket_numbers_carry_no_time_information(self, analysis):
        """The fact §4 inverts on. rho ~ 0, so a lower number is not an earlier
        ticket, so 'points backwards by id' is worth nothing."""
        assert abs(analysis.pointers.id_time_rho) < 0.05

    def test_half_the_claims_point_forwards_in_time(self, analysis):
        """A real duplicate cannot reference a ticket that did not exist yet.

        414 of 823 do. Not a rounding error — a coin flip, which is exactly what
        a content-blind generator produces.
        """
        p = analysis.pointers
        forwards = p.parent_later / (p.parent_earlier + p.parent_later)
        assert forwards == pytest.approx(0.5, abs=0.05)

    def test_description_template_census(self, analysis):
        """The 'why not embeddings' numbers."""
        t = analysis.census
        assert t.rows_with_description == 10_163
        assert t.distinct_descriptions == 4_615
        assert t.templates == 699
        assert t.largest_template == 209
        assert t.false_positive_pool == 244_293

    def test_embeddings_would_miss_essentially_every_claimed_pair(self, analysis):
        """1 of 823 — and chance alone predicts about that many."""
        expected_by_chance = analysis.uniform.identical_rate * analysis.claimed.pairs
        assert analysis.claimed.identical_description == 1
        assert expected_by_chance == pytest.approx(1.0, abs=0.5)


# --------------------------------------------------------------------------- #
# The verdict
# --------------------------------------------------------------------------- #


class TestVerdict:
    def test_no_signal_is_significantly_above_chance(self, analysis):
        above = [s for s in analysis.signals if s.delta > 0 and s.p < 0.05]
        assert above == []

    def test_category_and_jaccard_land_below_chance(self, analysis):
        """Two independent signals below the baseline. Not a weak signal — the
        absence of one."""
        by_name = {s.name: s for s in analysis.signals}
        assert by_name["same category"].delta < 0
        assert by_name["description Jaccard"].delta < 0

    def test_canonical_categories_are_below_chance_too(self, analysis):
        """Closes the obvious objection: the categories are not merely spelled
        differently. Skipped if the agent's seed map is absent."""
        if "same category (canon)" not in {s.name for s in analysis.signals}:
            pytest.skip("no seeds/category_map.csv")
        by_name = {s.name: s for s in analysis.signals}
        assert by_name["same category (canon)"].delta < 0

    def test_the_verdict_is_merge_nothing(self, analysis):
        assert dup.corroborated(analysis.signals) is False

    def test_merging_would_delete_eight_percent_of_the_file(self, analysis):
        share = analysis.pointers.rows_lost_to_merge / len(analysis.tickets)
        assert share == pytest.approx(0.080, abs=0.001)


# --------------------------------------------------------------------------- #
# The command
# --------------------------------------------------------------------------- #


class TestEntryPoint:
    def test_exits_zero(self, capsys):
        """A report, not a gate. A report that can fail a build stops being run."""
        assert dup.main(["--baseline-n", "10000"]) == 0

    def test_prints_the_verdict_and_the_baseline(self, capsys):
        dup.main(["--baseline-n", "10000"])
        out = capsys.readouterr().out
        assert "MERGE NOTHING" in out
        assert "823" in out
        assert "random" in out  # the baseline column is present

    def test_honours_an_alternative_seed(self, capsys):
        """The conclusion must not be a property of one lucky seed."""
        dup.main(["--baseline-n", "10000", "--seed", "999"])
        assert "MERGE NOTHING" in capsys.readouterr().out

    def test_a_too_small_baseline_warns_and_says_so_in_the_report(self, capsys, caplog):
        """The one failure mode of this method, pinned.

        At --baseline-n 2000 the baseline itself is a small sample: this seed
        draws 4.80% same-building against a true ~5.8%, and the claimed 6.80%
        then clears significance against it. The method would announce a signal
        that is not there. It must not do that quietly.
        """
        with caplog.at_level("WARNING"):
            assert dup.main(["--baseline-n", "2000"]) == 0
        assert "baseline" in caplog.text.lower()
        assert "WARNING" in capsys.readouterr().out

    def test_the_default_baseline_is_comfortably_above_the_danger_zone(self):
        assert dup.DEFAULT_BASELINE_PAIRS >= dup.MIN_BASELINE_PAIRS * 5

    def test_a_file_with_no_claims_does_not_crash_or_invent_a_finding(self, tmp_path, capsys):
        """The degenerate input. It must decline to conclude, not divide by zero.

        This caught a real ZeroDivisionError in the power calculation, which is
        the point: a report that crashes on an edge case gets its edge case
        silently excluded instead of fixed.
        """
        csv_path = tmp_path / "tiny.csv"
        header = "ticket_id,created_at,category,building,description,resolution_notes"
        csv_path.write_text(
            header
            + "\nTKT-1,2024-01-01,Plumbing,HQ Floor 1,leak,Resolved on site."
            + "\nTKT-2,2024-01-02,HVAC,Tower B,cold,Resolved on site.\n"
        )
        assert dup.main(["--data-file", str(csv_path), "--baseline-n", "50"]) == 0
        assert "Not enough claimed pairs" in capsys.readouterr().out

    def test_a_claim_pointing_at_a_missing_ticket_is_counted_not_dropped(self, tmp_path, caplog):
        """Unresolvable targets must be visible. On the real file there are
        none, which is only meaningful if the code could report some."""
        csv_path = tmp_path / "dangling.csv"
        header = "ticket_id,created_at,category,building,description,resolution_notes"
        csv_path.write_text(
            header
            + "\nTKT-1,2024-01-01,Plumbing,HQ Floor 1,leak,Duplicate of ticket #9999. Closing."
            + "\nTKT-2,2024-01-02,HVAC,Tower B,cold,Resolved on site.\n"
        )
        with caplog.at_level("WARNING"):
            result = dup.analyse(path=csv_path, baseline_n=50)
        assert len(result.claims) == 1
        assert result.pointers.resolvable == 0
        assert result.claimed.pairs == 0
        assert "not in the file" in caplog.text


def test_module_docstring_states_the_conclusion():
    """The WHY has to survive in the file, not only in a commit message."""
    assert dup.__doc__ is not None
    assert "MERGE" in dup.__doc__.upper()
