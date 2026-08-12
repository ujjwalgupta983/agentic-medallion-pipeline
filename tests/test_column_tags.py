"""Tests for the landing-time tagger — bronze.column_tags.

Four of these carry claims that are otherwise only prose, and they are the reason
the file is worth reading:

`test_a_column_nobody_declared_arrives_tagged_in_the_next_delivery` is THE
FEATURE. A second delivery of the same source arrives with a fourteenth column
that no code, no list and no test had ever heard of, through the real ingest path,
and it lands classified as a personal-name column. That is the whole difference
between a JSONB landing table that merely tolerates a new column and one that
notices it.

`test_the_derived_rule_reproduces_its_measured_agreement_with_the_declared_list`
pins every number in column_tags.py's docstring, INCLUDING the two the rule gets
wrong. A rule whose score lives in a comment is a rule whose score is out of date;
this one fails when the score moves.

`test_no_source_value_reaches_the_tag_table` is the privacy proof. The tagger
reads people's names and free text and must emit a description of them without
emitting any of them — the same guarantee agents/profile.py makes about the
profile, now made about a table that is meant to be granted more widely than the
data it describes.

`test_a_tag_a_human_corrected_survives_the_next_run` is what makes `tagged_by`
more than a label. An override channel that the next nightly run silently reverts
is not a channel.

The unit tests need no database and are not marked integration, so the rule itself
stays checkable on a laptop with nothing running — which matters, because the rule
is the part a reviewer will disagree with.
"""

from __future__ import annotations

import csv

import pytest

from pipeline import bronze, run, shapes
from pipeline import column_tags as ct
from pipeline.agents import profile as profiling
from pipeline.config import EXPECTED_ROWS, SOURCE_COLUMNS

integration = pytest.mark.integration

# The one delivery this repository ships. Named once, because every tag row is
# keyed by it and a test that hardcoded it four times would be four edits.
DELIVERED = "raw_tickets.csv"

# What the rule concluded about the delivered file, measured. Kept as data rather
# than as thirteen assertions so the disagreements are readable in one glance:
# `building` is tagged and the declared list does not name it; `assigned_to` is
# NULL — not FALSE — and the declared list does name it.
MEASURED = {
    # column            inferred_type   pii_hint
    "assigned_to": ("mixed", None),
    "building": ("name_like", True),
    "category": ("word", False),
    "cost": ("numeric", False),
    "created_at": ("temporal", False),
    "description": ("free_text", True),
    "priority": ("word", False),
    "resolution_notes": ("free_text", True),
    "resolved_at": ("temporal", False),
    "sla_hours": ("numeric", False),
    "status": ("word", False),
    "submitted_by": ("name_like", True),
    "ticket_id": ("identifier", False),
}


def rows(source_file: str, **columns: list[str]) -> list[tuple[str, dict[str, str]]]:
    """Landed rows for one delivery, cycling each column's vocabulary.

    Shaped like `_stream_landed`'s output — (source_file, content) — so the pure
    core is exercised through exactly the interface the database half feeds it.
    """
    width = max(len(values) for values in columns.values())
    return [
        (source_file, {name: values[i % len(values)] for name, values in columns.items()})
        for i in range(width)
    ]


# --------------------------------------------------------------------------- #
# The shape grammar — no database
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "shape, family",
    [
        # All seven date layouts in this file, plus the epoch that is not one.
        ("#*4-##-## ##:##:##", "temporal"),
        ("#*4-##-##A##:##:##", "temporal"),  # the ISO 'T' shapes as a capital A
        ("##/##/#*4 ##:## AA", "temporal"),
        ("##-Aaa-#*4 ##:##", "temporal"),  # 28-Feb-2024
        ("#*10", "numeric"),  # a bare epoch IS a number, and says so
        ("$#,###.##", "numeric"),
        ("-#", "numeric"),
        ("AAA-#*5", "identifier"),
        ("A. Aa*5", "name_like"),  # R. Martinez
        ("Aa*4 Aa*4", "name_like"),  # Nancy White
        ("Aaaa-Aaaa Aa*5", "name_like"),  # a hyphenated given name
        ("Aa*8", "word"),
        ("AaaaAaaa", "word"),  # CamelCase is one word
        ("A/A", "other"),  # 'N/A' — a sentinel, not a family
        ("Aaa (aa-a*5)", "other"),  # 'Joe (in-house)'
        ("", "empty"),
        ("   ", "empty"),  # whitespace is missing, not a three-space format
    ],
)
def test_shape_family_names_the_families_it_claims_to(shape, family):
    assert ct.shape_family(shape) == family


def test_a_lowercase_word_pair_is_not_name_like_which_is_why_the_score_is_not_100():
    """The rule requires the capital, and that choice is visible in its score.

    'john smith' -> 'a*4 a*5' is a person and is NOT counted. Accepting bare
    lowercase pairs would also accept 'vendor tech' and 'pest control', which is a
    far weaker claim; the price is submitted_by scoring 84.7% instead of ~100%,
    and the missing 15.3% is precisely that column's lowercase spellings.
    """
    assert ct.shape_family("a*4 a*5") == "other"
    assert ct.shape_family("Aa*4 Aa*5") == "name_like"


def test_the_tagger_and_the_profiler_share_one_shape_implementation():
    """Not two implementations that agree today — the same function object.

    The pipeline may not import an agent, so the notation was moved DOWN into
    pipeline.shapes rather than copied. If someone re-adds a private copy to
    either side, this fails, and it fails before the two have had time to drift.
    """
    assert profiling.value_shape is shapes.value_shape
    assert ct.shapes.value_shape is shapes.value_shape
    assert profiling.MAX_SHAPE_CHARS == shapes.MAX_SHAPE_CHARS


# --------------------------------------------------------------------------- #
# The rule, on rows it has never seen — no database
# --------------------------------------------------------------------------- #


def test_a_column_nobody_declared_is_tagged_from_its_shapes_alone():
    """The point of deriving rather than declaring.

    `escalation_contact` is in no list, no CHECK constraint and no frozenset. It
    is tagged because it LOOKS like names, which is a rule that can be written
    before the column exists.
    """
    scan = ct.scan_rows(
        rows(
            "delivery.csv",
            escalation_contact=["Priya Nair", "S. Okafor", "Amara Chen", "D. Whitfield"],
        )
    )
    tag = scan.tag("escalation_contact")

    assert tag is not None
    assert "escalation_contact" not in profiling.PII_COLUMNS
    assert (tag.inferred_type, tag.pii_hint, tag.sensitivity) == ("name_like", True, "restricted")
    assert tag.tagged_by == ct.SHAPE_RULE
    assert "name_like on 100.0%" in tag.evidence


def test_a_shape_rule_cannot_tell_a_building_from_a_person_and_this_is_that_bug():
    """The measured false positive, as a test rather than as an apology.

    On the delivered file 'Main Office' (601 building rows) and 'Alex Garcia' (297
    submitted_by rows) are the same string of symbols. No threshold fixes that,
    because there is nothing left to threshold on — so the rule tags both, and the
    error runs in the direction to prefer: a false positive costs a withheld
    histogram, a false negative costs a name in a prompt.
    """
    assert shapes.value_shape("Main Office") == shapes.value_shape("Alex Garcia") == "Aaaa Aa*5"

    scan = ct.scan_rows(
        rows(
            "delivery.csv",
            building=["Main Office", "Warehouse South", "Annex East", "Remote Site"],
            submitted_by=["Alex Garcia", "Chris Taylor", "Nancy White", "Jane Doe"],
        )
    )

    building, person = scan.tag("building"), scan.tag("submitted_by")
    assert building is not None and person is not None
    assert building.inferred_type == person.inferred_type == "name_like"
    assert building.pii_hint is True  # wrong, knowingly, and in the safe direction


def test_cardinality_does_not_separate_the_two_which_is_why_there_is_no_such_gate():
    """The rejected alternative, kept honest by measurement.

    A distinct-count gate is the obvious fix for the building false positive, and
    on the delivered file it does not work: submitted_by holds 37 distinct values
    and building holds 21, both over 10,280 rows. Any threshold that keeps one
    keeps the other. Flip condition: a real customer table with thousands of
    distinct names separates cleanly, and then the gate is worth adding.
    """
    scan = ct.scan_rows(
        rows(
            "delivery.csv",
            building=["Warehouse South", "Annex East"] * 8,
            submitted_by=["Nancy White", "Chris Taylor"] * 8,
        )
    )
    building, person = scan.tag("building"), scan.tag("submitted_by")
    assert building is not None and person is not None
    assert building.distinct_estimate == person.distinct_estimate == 2


def test_free_text_is_recognised_by_length_and_dispersion_not_by_a_family():
    """Free text has no shape; it has hundreds. So it is caught by two statistics
    rather than by a grammar, and the statistics are in the evidence."""
    notes = [
        "Dispatched technician. Fixed on site. Replaced the motor assembly.",
        "Temporary fix applied. Permanent repair scheduled for next quarter.",
        "Vendor called back twice; second visit resolved the recurring leak.",
        "Root cause: corroded fitting behind the wall panel, now replaced.",
        "Tenant reports the smell has gone; closing after a follow-up call.",
        "Escalated to the building manager, who authorised the replacement.",
        "No fault found on inspection. Advised the reporter to call again.",
        "Filter changed and the return duct cleared of construction dust.",
    ]
    tag = ct.scan_rows(rows("delivery.csv", resolution_notes=notes)).tag("resolution_notes")

    assert tag is not None
    assert (tag.inferred_type, tag.pii_hint, tag.sensitivity) == (
        "free_text",
        True,
        "confidential",
    )
    assert "prose, not a format" in tag.evidence


def test_a_long_fixed_format_value_is_not_mistaken_for_prose():
    """The dispersion half of the free-text rule, which this file never exercises.

    A 36-character UUID is 100% long and 100% one shape. Length alone would call
    it prose and withhold it; the top-shape ceiling is what stops that.
    """
    uuids = [
        "3f2504e0-4f89-11d3-9a0c-0305e82c3301",
        "9c858901-8a57-4791-81fe-4c455b099bc9",
        "b1f2c3d4-5e6f-4a7b-8c9d-0e1f2a3b4c5d",
    ]
    tag = ct.scan_rows(rows("delivery.csv", external_ref=uuids)).tag("external_ref")

    assert tag is not None
    assert tag.inferred_type != "free_text"
    assert tag.pii_hint is not True


def test_a_column_the_rule_cannot_type_gets_a_null_hint_rather_than_a_false_one():
    """`assigned_to` in miniature, and the reason pii_hint is nullable.

    Vendor labels, crew names and a parenthesised person all in one column: no
    family reaches a majority, so the tag is `mixed` and the hint is NULL. FALSE
    would be a claim the shapes do not support, and `WHERE NOT pii_hint` would
    then quietly wave it through.
    """
    tag = ct.scan_rows(
        rows(
            "delivery.csv",
            assigned_to=["maintenance team", "ABC Mechanical", "Joe (in-house)", "PestPro Svc"],
        )
    ).tag("assigned_to")

    assert tag is not None
    assert (tag.inferred_type, tag.pii_hint) == ("mixed", None)
    # NULL confidence too: 'mixed' is the absence of a verdict, and a number
    # beside it would read as confidence IN one.
    assert tag.confidence is None
    assert tag.sensitivity == "internal"


def test_an_all_blank_column_claims_nothing_at_all():
    tag = ct.scan_rows(rows("delivery.csv", deprecated_field=["", "   ", ""])).tag(
        "deprecated_field"
    )
    assert tag is not None
    assert (tag.inferred_type, tag.pii_hint) == ("empty", None)
    assert tag.rows_seen == 3
    assert "nothing to infer" in tag.evidence


def test_the_grain_is_one_tag_per_column_per_delivery():
    """Two files, one column name, two tags — because a column's shapes are a
    property of the file that carried it. Collapsing to one row per column name
    would let today's delivery overwrite the evidence for yesterday's."""
    scan = ct.scan_rows(
        [
            *rows("monday.csv", cost=["1234.56", "987.00", "N/A"]),
            *rows("tuesday.csv", cost=["", "", ""]),
        ]
    )

    assert [(t.source_file, t.inferred_type) for t in scan.tags] == [
        ("monday.csv", "numeric"),
        ("tuesday.csv", "empty"),
    ]


def test_distinct_estimate_says_when_it_is_only_a_lower_bound(monkeypatch):
    """The cap is what keeps memory bounded at 10M rows; the flag is what keeps
    the number honest when the cap bites. Patched rather than fed 20,001 values,
    because the mechanism is the claim and the constant is not."""
    monkeypatch.setattr(ct, "MAX_TRACKED_VALUES", 3)
    scan = ct.scan_rows(rows("delivery.csv", ticket_id=["a", "b", "c", "d", "e", "f"]))
    tag = scan.tag("ticket_id")

    assert tag is not None
    assert tag.distinct_estimate == 3
    assert tag.distinct_is_lower_bound is True


def test_blanks_count_as_rows_but_never_dilute_the_type():
    """resolved_at is 48% empty and still unambiguously temporal. Missingness is a
    separate fact, reported by the profiler, and mixing the two would make every
    sparse column 'mixed'."""
    dates = ["2024-10-24 14:32:10", "", "02/14/2025", "", "2024-11-01", ""]
    tag = ct.scan_rows(rows("delivery.csv", resolved_at=dates)).tag("resolved_at")

    assert tag is not None
    assert tag.inferred_type == "temporal"
    assert tag.rows_seen == 6
    assert "50.0% blank" in tag.evidence


# --------------------------------------------------------------------------- #
# Against the real landed table
# --------------------------------------------------------------------------- #


def tags_in_table(conn, source_file: str = DELIVERED) -> dict[str, tuple]:
    """Every stored tag for one delivery, keyed by column name."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT column_name, inferred_type, pii_hint, sensitivity, rows_seen, "
            "distinct_estimate, distinct_is_lower_bound, confidence, evidence, "
            "tagged_by, tagged_at, run_id FROM bronze.column_tags "
            "WHERE source_file = %s ORDER BY column_name",
            (source_file,),
        )
        return {row[0]: row[1:] for row in cur.fetchall()}


@pytest.fixture
def tagged(conn):
    """The delivered file, tagged, with no transaction left open."""
    conn.rollback()
    ct.tag(conn)
    yield conn
    conn.rollback()


@integration
def test_every_column_of_the_delivered_file_lands_tagged_with_its_provenance(tagged):
    stored = tags_in_table(tagged)

    assert set(stored) == set(SOURCE_COLUMNS)
    for column, row in stored.items():
        inferred_type, _pii, _sensitivity, rows_seen = row[:4]
        evidence, tagged_by, tagged_at, run_id = row[7:]
        # Provenance is the point of this test: every row says what assigned it,
        # when, in which run, and on what evidence. A tag nobody can attribute is
        # a tag nobody can overrule.
        assert tagged_by == ct.SHAPE_RULE, column
        assert tagged_at is not None and run_id is not None, column
        assert evidence, column
        assert rows_seen == EXPECTED_ROWS, column
        assert inferred_type in ct._PII_BY_TYPE, column  # inside the CHECK's vocabulary

    # run_id is a key, not a number: it resolves to the column_tags run that
    # assigned the tag. That is the same lineage claim silver makes about its rows.
    with tagged.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT r.stage, r.status FROM bronze.column_tags t "
            "JOIN public.pipeline_runs r ON r.run_id = t.run_id WHERE t.source_file = %s",
            (DELIVERED,),
        )
        assert cur.fetchall() == [("column_tags", "ok")]


@integration
def test_the_derived_rule_reproduces_its_measured_agreement_with_the_declared_list(tagged):
    """THE SCORE, pinned. 11 of 13 columns agree; the other two are the finding.

    agents/profile.PII_COLUMNS is a hand-written frozenset of four names. The rule
    here reads shapes and reaches three of them on the evidence alone, over-tags
    `building`, and ABSTAINS on `assigned_to` rather than clearing it. Both
    disagreements are asserted, so neither can quietly go away.
    """
    stored = tags_in_table(tagged)
    derived = {column: (row[0], row[1]) for column, row in stored.items()}

    assert derived == MEASURED

    declared = profiling.PII_COLUMNS
    flagged = {c for c, (_t, hint) in derived.items() if hint is True}
    abstained = {c for c, (_t, hint) in derived.items() if hint is None}
    agreed = {c for c, (_t, hint) in derived.items() if (hint is True) == (c in declared)}

    assert flagged == (declared - {"assigned_to"}) | {"building"}
    assert abstained == {"assigned_to"}
    assert len(agreed) == 11, sorted(set(derived) - agreed)
    # The rule never says FALSE about a column the humans named. Its one miss is a
    # refusal to answer, which is a different failure and a survivable one.
    assert not {c for c in declared if derived[c][1] is False}

    # Two confidences pinned, because two claims in the module docstring rest on
    # them: submitted_by carries the rule comfortably, and building sits 2.6
    # points above the 0.50 line — which is exactly why the line is not moved to
    # 0.60 to make the false positive disappear.
    assert float(stored["submitted_by"][6]) == 0.8466
    assert float(stored["building"][6]) == 0.5260


@integration
def test_running_the_tagger_twice_changes_nothing_the_second_time(tagged):
    """Idempotency on the stored ROWS, not on the counters.

    The upsert's WHERE clause is what makes this true: a re-derived identical tag
    writes nothing, so tagged_at keeps meaning "since when has this column looked
    like this" instead of decaying into a copy of the last run's clock.
    """
    before = tags_in_table(tagged)
    rows_before = ct.count(tagged)

    second = ct.tag(tagged)

    assert (second.inserted, second.updated) == (0, 0)
    assert second.rows_out == 0
    assert second.unchanged == len(second.tags) == len(SOURCE_COLUMNS)
    assert ct.count(tagged) == rows_before
    assert tags_in_table(tagged) == before  # tagged_at and run_id included


@integration
def test_a_tag_a_human_corrected_survives_the_next_run(tagged):
    """What makes `tagged_by` a provenance column rather than a label.

    The rule abstains on assigned_to and a human knows better ('Joe (in-house)',
    997 rows). That correction has to outlive the next nightly run, or the channel
    is decoration. Restored afterwards, so the table is left as it was found.
    """
    original = tags_in_table(tagged)["assigned_to"]
    with tagged.cursor() as cur:
        cur.execute(
            "UPDATE bronze.column_tags SET pii_hint = TRUE, sensitivity = 'restricted', "
            "tagged_by = %s, evidence = 'one of the seven labels is a person' "
            "WHERE source_file = %s AND column_name = 'assigned_to'",
            (ct.HUMAN, DELIVERED),
        )
    tagged.commit()

    try:
        result = ct.tag(tagged)
        held = tags_in_table(tagged)["assigned_to"]

        assert result.overridden == 1
        assert (held[0], held[1], held[2]) == ("mixed", True, "restricted")
        assert held[-3] == ct.HUMAN
        # The rule ran, found 13 columns, and wrote nothing over the human row.
        assert (result.inserted, result.updated) == (0, 0)
    finally:
        with tagged.cursor() as cur:
            cur.execute(
                "UPDATE bronze.column_tags SET inferred_type=%s, pii_hint=%s, "
                "sensitivity=%s, rows_seen=%s, distinct_estimate=%s, "
                "distinct_is_lower_bound=%s, confidence=%s, evidence=%s, tagged_by=%s, "
                "tagged_at=%s, run_id=%s "
                "WHERE source_file=%s AND column_name='assigned_to'",
                (*original, DELIVERED),
            )
        tagged.commit()


@integration
def test_no_source_value_reaches_the_tag_table(tagged):
    """The privacy proof. The tagger reads names and free text and stores neither.

    Checked against every distinct value of the two name columns rather than
    against a sample: a metadata table is only safe to grant widely if that is
    true of all of them, not of most.
    """
    with tagged.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT v FROM bronze.raw_tickets, "
            "LATERAL (SELECT record_content ->> 'submitted_by' UNION ALL "
            "         SELECT record_content ->> 'assigned_to') AS s(v) "
            "WHERE v IS NOT NULL AND length(v) > 3"
        )
        values = [v for (v,) in cur.fetchall()]
        cur.execute("SELECT t.*::text FROM bronze.column_tags t")
        dumped = " ".join(row[0] for row in cur.fetchall())

    assert len(values) > 30, "expected the real vocabulary, not an empty table"
    leaked = [v for v in values if v in dumped]
    assert not leaked, f"source values reached bronze.column_tags: {leaked[:5]}"
    # ...while the SHAPES of those values are exactly what did land.
    assert "A. Aaa" in dumped


# --------------------------------------------------------------------------- #
# THE FEATURE — a column nobody declared, arriving in a real delivery
# --------------------------------------------------------------------------- #

# A second delivery of the same source, one column wider. Values are invented and
# obviously so; what matters is that the new column is shaped like people's names
# and that nothing anywhere knows it exists.
DRIFTED_FILE = "raw_tickets_2026-08-13_drifted.csv"
NEW_COLUMN = "escalation_contact"
CONTACTS = [
    "Priya Nair",
    "S. Okafor",
    "Amara Chen",
    "D. Whitfield",
    "Rosa Delacroix-Ruiz",
    "",  # a delivery with no gaps in a new column would be the unrealistic case
    "N/A",
]


@pytest.fixture
def drifted_delivery(conn, tmp_path):
    """Land a 14-column delivery through the real ingest path, then remove it.

    Cleaned up in a finally, and not merely out of tidiness: silver is a full
    refresh of bronze, so rows left behind here would change every row count in
    every other test in the suite.
    """
    conn.rollback()
    path = tmp_path / DRIFTED_FILE
    header = [*SOURCE_COLUMNS, NEW_COLUMN]
    vocabulary = {
        "ticket_id": ["TKT-90001", "TKT-90002", "TKT-90003"],
        "created_at": ["2026-08-01 09:15:00", "08/02/2026", "2026-08-03"],
        "resolved_at": ["2026-08-04 11:00:00", "", "2026-08-05"],
        "category": ["HVAC", "plumbing", "Electrical"],
        "priority": ["high", "MEDIUM", "low"],
        "status": ["Open", "Resolved", "In Progress"],
        "building": ["Tower B", "HQ Floor 2", "Annex East"],
        "description": [
            "The rooftop unit is cycling every four minutes and tripping the breaker.",
            "Water pooling under the third-floor sink cabinet since Tuesday morning.",
            "Two ceiling panels in the east corridor are stained and sagging badly.",
        ],
        "submitted_by": ["J. Ferreira", "Maya Lindqvist", "t. nakamura"],
        "assigned_to": ["maintenance team", "ABC Mechanical", ""],
        "resolution_notes": ["Parts on order. ETA 6 days.", "", "Resolved. Reseated the unit."],
        "cost": ["1420.00", "N/A", "$310.50"],
        "sla_hours": ["24", "4", "999"],
        NEW_COLUMN: CONTACTS,
    }
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(header)
        for i in range(42):
            writer.writerow([vocabulary[name][i % len(vocabulary[name])] for name in header])

    try:
        yield bronze.ingest(conn, path)
    finally:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM bronze.column_tags WHERE source_file = %s", (DRIFTED_FILE,))
            cur.execute("DELETE FROM bronze.raw_tickets WHERE source_file = %s", (DRIFTED_FILE,))
        conn.commit()


@integration
def test_a_column_nobody_declared_arrives_tagged_in_the_next_delivery(conn, drifted_delivery):
    """THE WHOLE FEATURE, on real drifted data through the real ingest path.

    Bronze already noticed that a column APPEARED — it classifies the header drift
    as `appended` and lands the rows without a migration. What it could not say is
    what is IN it, and that gap is how a column of people's names becomes a column
    of people's names that nobody classified. After this stage it arrives with a
    type, a hint, a sensitivity and the evidence for all three.
    """
    assert drifted_delivery.drift is not None
    assert drifted_delivery.drift.kind == "appended"  # landing saw the column...
    assert NEW_COLUMN not in SOURCE_COLUMNS  # ...and nothing knows what it is
    assert NEW_COLUMN not in profiling.PII_COLUMNS

    before = tags_in_table(conn)  # the earlier delivery's tags, for comparison
    result = ct.tag(conn)

    new = tags_in_table(conn, DRIFTED_FILE)[NEW_COLUMN]
    inferred_type, pii_hint, sensitivity, rows_seen = new[:4]
    confidence, evidence, tagged_by = new[6], new[7], new[8]

    assert (inferred_type, pii_hint, sensitivity) == ("name_like", True, "restricted")
    assert rows_seen == 42
    assert tagged_by == ct.SHAPE_RULE
    assert float(confidence) == 0.8333  # 30 of 36 non-blank values are name-shaped
    assert "name_like on 83.3%" in evidence

    # The 14 columns of the new delivery are tagged as well as the 13 of the old,
    # and the old delivery's rows are untouched: the grain is per delivery, so a
    # second file adds evidence instead of overwriting it.
    assert len(tags_in_table(conn, DRIFTED_FILE)) == len(SOURCE_COLUMNS) + 1
    assert tags_in_table(conn) == before
    assert result.inserted == len(SOURCE_COLUMNS) + 1
    assert result.updated == 0


@integration
def test_the_stage_is_recorded_in_the_run_log_like_every_other(conn):
    """column_tags earns a run_id, a status and both counts, on its own row.

    Scoped by watermark rather than "the newest row", for the reason
    tests/test_run.py gives: a concurrent `make run` against the same dev database
    is normal use of it, not a fault.
    """
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute("SELECT coalesce(max(run_id), 0) FROM public.pipeline_runs")
        watermark = cur.fetchone()[0]

    result = ct.tag(conn)

    with conn.cursor() as cur:
        cur.execute(
            "SELECT stage, status, rows_in, rows_out, detail FROM public.pipeline_runs "
            "WHERE run_id > %s AND stage = 'column_tags' ORDER BY run_id",
            (watermark,),
        )
        logged = cur.fetchall()

    assert len(logged) == 1
    stage, status, rows_in, rows_out, detail = logged[0]
    assert (stage, status) == ("column_tags", "ok")
    assert rows_in == EXPECTED_ROWS  # every landed row was read
    assert rows_out == result.rows_out
    assert "tags=13" in detail
    assert "overridden=0" in detail  # printed at zero, like bronze's content_changed
    assert "column_tags" in run.STAGES
