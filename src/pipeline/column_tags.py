"""Metadata auto-tagging at landing — bronze.column_tags.

Bronze lands rows as JSONB keyed by column NAME, so a new column costs no DDL, no
migration and no failed load. That is only half of what schema-on-read is for.
The other half is that a column which arrives unnoticed is a column nobody
classified, and "nobody classified it" is how a person's name reaches a prompt,
an export or a dashboard. This stage closes that half: after every ingest, every
column of every delivery carries a type, a PII hint, a sensitivity and the
evidence they were derived from.

DERIVED, NOT DECLARED, and that distinction is the whole point. The alternative
already exists — `agents/profile.PII_COLUMNS` is a hand-written frozenset of four
names — and its failure mode is precise: it cannot tag a column nobody has heard
of. The rule here reads the value-SHAPE histogram (`pipeline.shapes`) and applies
a family table, so an `escalation_contact` column arriving next Tuesday full of
'Jane Smith' — shape 'Aaaa Aa*4' — is tagged on arrival by a rule written before
anyone had heard of it.

HOW THE DERIVED RULE ACTUALLY DID, measured against that hand-written list on the
delivered file (10,280 rows, 13 columns). Reported before the design, because a
rule's score is the only part of it a reader cannot check by reading it.

    submitted_by      name_like 84.7%   pii_hint TRUE   agrees
    description       free_text 93.6%   pii_hint TRUE   agrees
    resolution_notes  free_text 73.8%   pii_hint TRUE   agrees
    assigned_to       mixed             pii_hint NULL   ABSTAINS  (list says PII)
    building          name_like 52.6%   pii_hint TRUE   OVER-TAGS (list is silent)
    the other 8       typed             pii_hint FALSE  agree

Eleven of thirteen columns match outright. The two that do not are worth more
than the eleven that do:

  * `building` is a FALSE POSITIVE and cannot be fixed from shapes. Measured: the
    shape 'Aaaa Aa*5' is 'Main Office' on 601 building rows and 'Alex Garcia' on
    297 submitted_by rows — one string, one place, one person. The rule keys on
    the family rather than the exact shape, so 52.6% of building is
    indistinguishable from a name in the only respect a shape can be read.
    Raising DOMINANT_SHARE_MIN from 0.50 to 0.60 would drop building (52.6%) and
    change no other column on this file; that is not done, because a threshold
    fitted to one column of one delivery stops meaning anything the moment the
    next delivery's building names get longer. The error also runs in the
    direction to prefer: a false positive costs a withheld histogram, a false
    negative costs a name in a prompt.
  * `assigned_to` is the REAL finding. Its eight distinct values are seven vendor
    and crew labels ('maintenance team', 'ABC Mechanical') plus the empty string
    on 30.4% of rows, and it types as `mixed` — so the rule declines to answer
    rather than answering FALSE. The hand-written list is right to include it:
    one of those seven labels is 'Joe (in-house)', on 997 rows. No dominance rule
    reaches that, because PII is a MINORITY-value property and a dominant-family
    share is a majority statistic. Lowering the bar to a 0.20 minority share
    would catch it and would also tag `status` (34.4% name-shaped) and keep
    `building`: two more false positives to buy one true one, measured, so it is
    not done.

WHICH DO I BELIEVE? The hand-written list, on both columns — and that is exactly
why `tagged_by` exists and why `PII_COLUMNS` stays where it is. The derived tag
is a FLOOR that no new column can fall through, not a replacement for judgement.
The one thing the table cannot yet do is record the correction: a `human` row for
assigned_to is representable and unwritten, because the review workflow that
would produce it does not exist. What the writer below does guarantee is that
when that row exists, no later run overwrites it.

NO SOURCE VALUE IS RETAINED, in the table or in memory. Shapes, lengths, counts
and 64-bit hashes only — so the tagger cannot leak a value it never held, and
bronze.column_tags can be granted to people who may not read bronze.

COST, stated because it is not free. One sequential scan of bronze.raw_tickets per
run: 10,280 rows in a median 0.47s over five runs, against a median 1.75s for the
whole pipeline — 27%, second only to silver's 0.82s. Memory is bounded by the
counters rather than by the data, so the number grows linearly in rows and not at
all in columns. Flip condition, and it is a cheap one: past a few million rows,
tag only the deliveries this run actually landed
(`WHERE record_metadata->>'run_id' = ...`). That is correct rather than merely
faster, because the grain is per delivery and a landed delivery never changes —
it is not done today because a full recompute is also what repairs a tag that a
bad rule wrote, and at 0.47s that repair is worth more than the 27%.
"""

from __future__ import annotations

import logging
import re
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field

from psycopg2.extensions import connection as Connection
from psycopg2.extras import execute_values

from pipeline import shapes
from pipeline.config import ROOT
from pipeline.db import run_stage

log = logging.getLogger(__name__)

# Derived from this file's location the same way SCHEMA_FILE is, so it resolves
# identically regardless of the working directory. Not added to config.py, which
# is owned elsewhere. Same pattern as SILVER_SCHEMA_FILE and GOLD_SCHEMA_FILE.
COLUMN_TAGS_SCHEMA_FILE = ROOT / "sql" / "column_tags.sql"

# The table this reads. THE TABLE, not the bronze.tickets view: the view projects
# the thirteen columns silver requires, so a column that drifted in would be
# invisible to exactly the stage whose job is to notice it. Reading the JSONB is
# what makes an unknown column taggable at all.
_LANDED = """
SELECT source_file, record_content
FROM bronze.raw_tickets
"""

# --------------------------------------------------------------------------- #
# The rule. Every threshold here is followed by what it measured.
# --------------------------------------------------------------------------- #

# A family must cover a majority of a column's non-blank values to name it.
# Measured winners on the delivered file: priority 99.8% word, ticket_id 99.8%
# identifier, resolved_at 95.3% temporal, created_at 95.0% temporal, sla_hours
# 87.3% numeric, cost 87.0% numeric, submitted_by 84.7% name_like, status 65.6%
# word, category 57.7% word, building 52.6% name_like, assigned_to 0% (nothing
# classifiable at all). Only building sits near the line — see the module
# docstring for why the line is not moved to exclude it.
DOMINANT_SHARE_MIN = 0.50

# Free text is recognised by LENGTH plus DISPERSION, not by a family, because
# free text has no shape — it has hundreds. Measured share of values reaching 30
# characters: description 93.6%, resolution_notes 73.8%, then category at 0.4%
# and every other column at 0.0%. A 73-point gap is not a tuned threshold;
# anything from 0.01 to 0.70 gives the same twelve answers.
LONG_VALUE_CHARS = 30
FREE_TEXT_LONG_SHARE = 0.50

# The dispersion half. Measured top-shape coverage: description 2.0%,
# resolution_notes 9.5%. It exists for the case this file does not contain — a
# long FIXED-format value, say a 36-character UUID, which is 100% long and 100%
# one shape and is emphatically not prose.
FREE_TEXT_TOP_SHAPE_MAX = 0.25

# Bounded, for the same reason the profiler's counters are: a free-text column at
# 10M rows must cost the same as a categorical one. 500 shapes is above the
# widest column here (description, 339 distinct shapes) and 20,000 hashes is
# above the widest cardinality (ticket_id, 10,261 distinct), so nothing saturates
# on this file — `distinct_is_lower_bound` says so honestly when something does.
MAX_TRACKED_SHAPES = 500
MAX_TRACKED_VALUES = 20_000

# Provenance vocabulary, mirroring `decided_by` in seeds/category_map.csv. Only
# SHAPE_RULE is ever written from here; MODEL and HUMAN are named so the rows
# that will eventually carry them are already representable, and so the writer
# below has something to refuse to overwrite.
SHAPE_RULE = "shape_rule"
MODEL = "model"
HUMAN = "human"

# Shape grammar. A shape is a value with its content removed (see
# pipeline.shapes): runs of 1-3 identical symbols stay literal, runs of 4+
# compress to `x*n`. So every "one run of digits" is `#`, `##`, `###` or `#*7`,
# and these three fragments are the alphabet everything below is built from.
_D = r"(?:#{1,3}|#\*\d+)"  # a run of digits
_L = r"(?:a{1,3}|a\*\d+)"  # a run of lowercase letters
_U = r"(?:A{1,3}|A\*\d+)"  # a run of uppercase letters

# '1234', '-1', '1234.56', '$1,234.56' — an optional sign, an optional currency
# mark, grouped digits, an optional fraction.
_NUMERIC = re.compile(rf"^[-+]?\$?{_D}(?:,{_D})*(?:\.{_D})?$")

# All seven date layouts in this file plus their time parts. The month may be
# digits or a three-letter abbreviation ('28-Feb-2024' -> '##-Aaa-#*4'), the
# date/time separator may be a space or the ISO 'T' (which shapes as 'A'), and a
# trailing meridiem ('AA') is allowed.
_DATE = rf"{_D}[-/.](?:{_D}|A?{_L}|{_U})[-/.]{_D}"
_TIME = rf"{_D}:{_D}(?::{_D})?"
_TEMPORAL = re.compile(rf"^{_DATE}(?:[ A]{_TIME}(?: ?(?:{_U}|{_L}))?)?$")

# A personal-name TOKEN: a capitalised word ('Aa*5'), or an initial ('A.'),
# optionally hyphenated or apostrophed ('Aaaa-Aaaa', "A'Aaaaa"). Deliberately
# requires the capital: 'john smith' -> 'a*4 a*5' does NOT match, which is why
# submitted_by scores 84.7% and not 100% — the missing 15.3% is that column's
# lowercase spellings. Accepting bare lowercase pairs would also accept 'vendor
# tech' and 'pest control', which is a much weaker claim to be making.
_NAME_TOKEN = rf"(?:A\.|A{_L}(?:['-](?:A?{_L}))*)"
_NAME_LIKE = re.compile(rf"^{_NAME_TOKEN}(?: {_NAME_TOKEN}){{1,3}}$")

# One word, any case, including CamelCase ('AaaaAaaa' — 'PestPro').
_WORD = re.compile(rf"^(?:{_U}|{_L}|(?:{_U}{_L})+|{_L}{_U})$")

# A single token mixing letters and digits: 'TKT-11268' -> 'AAA-#*5'.
_IDENTIFIER = re.compile(rf"^(?:{_U}|{_L}|{_D})(?:[-_/.#]?(?:{_U}|{_L}|{_D}))*$")

# type -> is this PII. TRUE and FALSE are claims; NULL is the refusal to make
# one, and it is not a hedge — `mixed` means no family reached a majority, which
# is precisely the state in which "this column is safe" would be a guess. SQL's
# three-valued logic then does the right thing for a consumer filtering on
# `NOT pii_hint`: it excludes the unknowns rather than clearing them.
#
# KNOWN BLIND SPOT, named rather than discovered later: a column of bare
# surnames ('Smith', 'Okafor') types as `word` and is tagged FALSE. Nothing in
# the shape of a single capitalised word separates a surname from a status. That
# needs a value-level signal — a name dictionary, or the model that `tagged_by =
# 'model'` is reserved for — and neither belongs in a stage that must run with no
# network and no API key.
_PII_BY_TYPE: dict[str, bool | None] = {
    "name_like": True,
    "free_text": True,
    "numeric": False,
    "temporal": False,
    "identifier": False,
    "word": False,
    "empty": None,
    "mixed": None,
}

# WHY it must be withheld, which the boolean cannot say: a name is redacted, free
# text has to be reviewed. Everything else is 'internal' — the default posture of
# a support-ticket warehouse, not a claim that the column is publishable.
_SENSITIVITY_BY_TYPE: dict[str, str] = {
    "name_like": "restricted",
    "free_text": "confidential",
}
_DEFAULT_SENSITIVITY = "internal"


def shape_family(shape: str) -> str:
    """Name the family one SHAPE belongs to. Pure, and the whole rule table.

    Order matters where the grammars overlap: '#*4' is numeric before it is an
    identifier, and '##-Aaa-#*4' is temporal before its 'Aaa' can be read as a
    word. Anything unrecognised is `other` rather than being forced into the
    nearest family — sentinels ('N/A' -> 'A/A'), CamelCase pairs and parenthesised
    labels all land there, and a column made mostly of them is reported as
    `mixed` instead of being confidently mistyped.

    Sentinel spellings are NOT treated as missing here. The vocabulary that knows
    'N/A' from 'TBD' lives in `agents/profile.SENTINELS`, and importing it would
    make the pipeline import an agent; copying it would create a second
    vocabulary to keep in step. So they count as `other` and drag the dominant
    share down, which is why `cost` reads 87.0% numeric rather than ~100%. Flip
    condition: if landing ever needs the sentinel-aware share, SENTINELS moves
    down to pipeline.shapes exactly as value_shape did.
    """
    if not shape.strip():
        return "empty"
    if _NUMERIC.match(shape):
        return "numeric"
    if _TEMPORAL.match(shape):
        return "temporal"
    if _NAME_LIKE.match(shape):
        return "name_like"
    if _WORD.match(shape):
        return "word"
    if " " not in shape and "#" in shape and _IDENTIFIER.match(shape):
        return "identifier"
    return "other"


# --------------------------------------------------------------------------- #
# One tag
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class ColumnTag:
    """One row of bronze.column_tags, before it is a row."""

    source_file: str
    column_name: str
    inferred_type: str
    pii_hint: bool | None
    sensitivity: str
    rows_seen: int
    distinct_estimate: int
    distinct_is_lower_bound: bool
    confidence: float | None
    evidence: str
    tagged_by: str = SHAPE_RULE

    def as_row(self, run_id: int | None) -> tuple[object, ...]:
        """In _UPSERT's column order. run_id rides along on the end, as in silver."""
        return (
            self.source_file,
            self.column_name,
            self.inferred_type,
            self.pii_hint,
            self.sensitivity,
            self.rows_seen,
            self.distinct_estimate,
            self.distinct_is_lower_bound,
            self.confidence,
            self.evidence,
            self.tagged_by,
            run_id,
        )


class _Evidence:
    """Streaming state for one column of one delivery. One pass, bounded memory.

    Holds no source value: a shape, a length and a hash per value, and each of
    the three is one-way. That is deliberate — a landing-time tagger that
    accumulated values would be a second copy of the data with none of bronze's
    guarantees.
    """

    def __init__(self, source_file: str, column_name: str) -> None:
        self.source_file = source_file
        self.column_name = column_name
        self.rows_seen = 0
        self.blanks = 0
        self.long_values = 0
        self.longest = 0
        self.families: Counter[str] = Counter()
        self.shapes: shapes.BoundedCounter[str] = shapes.BoundedCounter(MAX_TRACKED_SHAPES)
        self.values: shapes.BoundedCounter[int] = shapes.BoundedCounter(MAX_TRACKED_VALUES)

    def add(self, value: str) -> None:
        self.rows_seen += 1
        # Hashed, not stored. The count of distinct hashes is the count of
        # distinct values (collisions aside) at eight bytes each, so a 4 KB
        # description costs the same as 'HVAC' and no value survives the loop.
        # Python salts str hashing per process, which is irrelevant here: the
        # CARDINALITY is what is recorded, never a hash, so two runs agree on the
        # number without agreeing on a single one of the values behind it.
        self.values.add(hash(value))

        if not value.strip():
            self.blanks += 1
            return

        # Blanks contribute to rows_seen and to nothing else. A column that is
        # 48% empty (resolved_at) must not have its type diluted by its
        # emptiness — the missing rate is a separate fact, and the profiler
        # already reports it properly.
        self.longest = max(self.longest, len(value))
        if len(value) >= LONG_VALUE_CHARS:
            self.long_values += 1
        shape = shapes.value_shape(value)
        self.shapes.add(shape)
        self.families[shape_family(shape)] += 1

    def finish(self) -> ColumnTag:
        non_blank = self.rows_seen - self.blanks
        if not non_blank:
            return self._tag(
                "empty",
                1.0,
                f"all {self.rows_seen} values are blank — nothing to infer from",
            )

        # `other` is not a candidate type, only a residue. A column that is
        # mostly unrecognised shapes is `mixed` — "I cannot type this" — rather
        # than being typed as its own failure to classify. assigned_to is 100%
        # residue and this is the line that keeps it honest.
        recognised = [(f, n) for f, n in self.families.most_common() if f != "other"]
        family, count = recognised[0] if recognised else ("none", 0)
        share = count / non_blank
        unclassified = self.families.get("other", 0) / non_blank
        top_shape, top_count = self.shapes.top(1)[0]
        top_share = top_count / non_blank
        long_share = self.long_values / non_blank
        blank_share = self.blanks / self.rows_seen

        if long_share >= FREE_TEXT_LONG_SHARE and top_share < FREE_TEXT_TOP_SHAPE_MAX:
            return self._tag(
                "free_text",
                long_share,
                f"{long_share:.1%} of {non_blank} non-blank values reach "
                f"{LONG_VALUE_CHARS}+ characters (longest {self.longest}) and the "
                f"top shape covers only {top_share:.1%} — prose, not a format",
            )
        if share >= DOMINANT_SHARE_MIN:
            return self._tag(
                family,
                share,
                f"{family} on {share:.1%} of {non_blank} non-blank values; top shape "
                f"{top_shape!r}={top_share:.1%}; {blank_share:.1%} blank",
            )
        strongest = (
            f"strongest is {family} at {share:.1%}"
            if recognised
            else "no shape family matches a single value"
        )
        # Confidence is NULL, not the runner-up's share: the tag is an ABSENCE of
        # a verdict, and 0.44 next to 'mixed' would read as 44% sure of one.
        return self._tag(
            "mixed",
            None,
            f"no family reaches {DOMINANT_SHARE_MIN:.0%} of {non_blank} non-blank "
            f"values; {strongest}; {unclassified:.1%} matches no family at all; "
            f"top shape {top_shape!r}={top_share:.1%}",
        )

    def _tag(self, inferred_type: str, confidence: float | None, evidence: str) -> ColumnTag:
        return ColumnTag(
            source_file=self.source_file,
            column_name=self.column_name,
            inferred_type=inferred_type,
            pii_hint=_PII_BY_TYPE[inferred_type],
            sensitivity=_SENSITIVITY_BY_TYPE.get(inferred_type, _DEFAULT_SENSITIVITY),
            rows_seen=self.rows_seen,
            distinct_estimate=self.values.distinct,
            distinct_is_lower_bound=self.values.saturated,
            # Rounded to what the NUMERIC(5,4) column can hold, so a re-run
            # compares equal to what it wrote last time instead of updating every
            # row on a float that differs in its sixteenth digit.
            confidence=None if confidence is None else round(confidence, 4),
            evidence=evidence,
        )


# --------------------------------------------------------------------------- #
# The scan — pure, so the rule is testable without Postgres
# --------------------------------------------------------------------------- #


@dataclass
class Scan:
    """What one pass over the landed rows found."""

    rows: int = 0
    tags: list[ColumnTag] = field(default_factory=list)

    def tag(self, column_name: str, source_file: str | None = None) -> ColumnTag | None:
        return next(
            (
                t
                for t in self.tags
                if t.column_name == column_name
                and (source_file is None or t.source_file == source_file)
            ),
            None,
        )


def scan_rows(rows: Iterable[tuple[str, Mapping[str, str]]]) -> Scan:
    """Derive one tag per (source_file, column) from landed rows. No database.

    Takes an iterable of (source_file, content) so the caller can hand it a
    server-side cursor: nothing here holds more than one row plus the bounded
    counters. The column universe is discovered from the rows themselves rather
    than from SOURCE_COLUMNS — a tagger that only tagged the columns it already
    knew about would be the hand-written list again, with more steps.
    """
    seen: dict[tuple[str, str], _Evidence] = {}
    scan = Scan()
    for source_file, content in rows:
        scan.rows += 1
        for column_name, value in content.items():
            key = (source_file, column_name)
            evidence = seen.get(key)
            if evidence is None:
                evidence = seen[key] = _Evidence(source_file, column_name)
            evidence.add(value)

    scan.tags = [seen[key].finish() for key in sorted(seen)]
    return scan


# --------------------------------------------------------------------------- #
# The database half
# --------------------------------------------------------------------------- #

# ON CONFLICT DO UPDATE ... WHERE is the idempotency mechanism, and both halves
# of it matter.
#
#   * The upsert makes a re-run unable to duplicate a row — the grain is the
#     primary key — without the table having to be truncated first, which a
#     TRUNCATE + INSERT would need and which would throw away every human
#     override in the process.
#   * The WHERE makes a re-run that derives the SAME tag write nothing at all.
#     Not an optimisation at 13 rows: it is what lets `tagged_at` mean "since
#     when has this column looked like this", which is the question this table
#     exists to answer. Without it every run would restamp all 13 rows and the
#     column would degrade into a copy of pipeline_runs.started_at.
#
# The second predicate is the one that makes `tagged_by` honest: a row a human
# corrected is never overwritten by the rule that got it wrong. Without it the
# override channel is decoration, because the next nightly run silently reverts
# it. `model` is protected the same way, for when a model tag costs money.
#
# RETURNING (xmax = 0) distinguishes the two outcomes that DID write: a fresh
# insert has xmax 0, an update does not. Rows the WHERE skipped return nothing,
# so `len(returned)` is exactly the number of rows this run changed.
#
# Nothing is ever DELETED here, including tags for a delivery no longer in bronze.
# Bronze is append-only, so a missing delivery means somebody removed it by hand —
# and at that point the tag is the only surviving description of what that file
# contained, which is worth more than a tidy table.
_UPSERT = """
INSERT INTO bronze.column_tags (
    source_file, column_name, inferred_type, pii_hint, sensitivity, rows_seen,
    distinct_estimate, distinct_is_lower_bound, confidence, evidence, tagged_by, run_id
)
VALUES %s
ON CONFLICT (source_file, column_name) DO UPDATE SET
    inferred_type           = excluded.inferred_type,
    pii_hint                = excluded.pii_hint,
    sensitivity             = excluded.sensitivity,
    rows_seen               = excluded.rows_seen,
    distinct_estimate       = excluded.distinct_estimate,
    distinct_is_lower_bound = excluded.distinct_is_lower_bound,
    confidence              = excluded.confidence,
    evidence                = excluded.evidence,
    tagged_by               = excluded.tagged_by,
    tagged_at               = now(),
    run_id                  = excluded.run_id
WHERE column_tags.tagged_by = 'shape_rule'
  AND (
        column_tags.inferred_type, column_tags.pii_hint, column_tags.sensitivity,
        column_tags.rows_seen, column_tags.distinct_estimate,
        column_tags.distinct_is_lower_bound, column_tags.confidence,
        column_tags.evidence
      ) IS DISTINCT FROM (
        excluded.inferred_type, excluded.pii_hint, excluded.sensitivity,
        excluded.rows_seen, excluded.distinct_estimate,
        excluded.distinct_is_lower_bound, excluded.confidence,
        excluded.evidence
      )
RETURNING (xmax = 0) AS inserted
"""

_HELD_BY_A_HUMAN = """
SELECT count(*) FROM bronze.column_tags WHERE tagged_by <> 'shape_rule'
"""


@dataclass(frozen=True)
class TagResult:
    """What the stage did, in the terms the run log records."""

    rows_scanned: int
    tags: list[ColumnTag]
    inserted: int
    updated: int
    overridden: int  # rows a human or a model holds, which the rule left alone
    run_id: int | None = None

    @property
    def rows_out(self) -> int:
        return self.inserted + self.updated

    @property
    def unchanged(self) -> int:
        return len(self.tags) - self.rows_out - self.overridden

    @property
    def pii(self) -> int:
        return sum(1 for t in self.tags if t.pii_hint)

    @property
    def undecided(self) -> int:
        return sum(1 for t in self.tags if t.pii_hint is None)

    @property
    def detail(self) -> str:
        # Every counter is printed even at zero, for the reason bronze prints
        # content_changed=0: a counter that appears only when it fires is a
        # counter nobody knows to look for. `overridden` is the one that matters
        # on the day somebody has corrected a tag by hand.
        return (
            f"tags={len(self.tags)} new={self.inserted} changed={self.updated} "
            f"unchanged={self.unchanged} overridden={self.overridden} "
            f"pii={self.pii} undecided={self.undecided}"
        )


def apply_schema(conn: Connection) -> None:
    """Apply sql/column_tags.sql. Idempotent — every statement is IF NOT EXISTS."""
    with conn.cursor() as cur:
        cur.execute(COLUMN_TAGS_SCHEMA_FILE.read_text())
    conn.commit()
    log.info("column_tags schema applied")


def _stream_landed(conn: Connection) -> Iterator[tuple[str, dict[str, str]]]:
    """Read every landed row through a server-side cursor, one at a time.

    A named cursor rather than fetchall() for the same reason the counters are
    bounded: 10M rows must not have to fit in the tagger's memory. No ORDER BY —
    accumulation is keyed by (source_file, column), never by adjacency, so a sort
    would buy nothing and cost a temp file at scale.
    """
    with conn.cursor(name="column_tags_scan") as cur:
        cur.itersize = 5_000
        cur.execute(_LANDED)
        yield from cur


def scan(conn: Connection) -> Scan:
    """Derive tags from what is actually on disk in bronze."""
    return scan_rows(_stream_landed(conn))


def write(conn: Connection, tags: list[ColumnTag], run_id: int | None) -> tuple[int, int]:
    """Upsert the tags. Returns (inserted, updated); unchanged rows write nothing."""
    if not tags:
        return 0, 0
    with conn.cursor() as cur:
        written = execute_values(
            cur, _UPSERT, [t.as_row(run_id) for t in tags], page_size=len(tags), fetch=True
        )
    inserted = sum(1 for row in written if row[0])
    return inserted, len(written) - inserted


def overridden_count(conn: Connection) -> int:
    """Tags a human or a model holds, which this stage must not touch."""
    with conn.cursor() as cur:
        cur.execute(_HELD_BY_A_HUMAN)
        return int(cur.fetchone()[0])


def count(conn: Connection) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM bronze.column_tags")
        return cur.fetchone()[0]


def tag(conn: Connection) -> TagResult:
    """Tag every column of every landed delivery. Safe to re-run."""
    apply_schema(conn)

    with run_stage(conn, "column_tags") as stats:
        # run_stage's failure handler commits, to record the failure, so an
        # exception escaping this block would commit a half-written set of tags
        # along with it. Roll back here, before it propagates — the same guard
        # silver.load carries, for the same reason.
        try:
            found = scan(conn)
            inserted, updated = write(conn, found.tags, stats["run_id"])
            overridden = overridden_count(conn)
            conn.commit()
        except Exception:
            conn.rollback()
            raise

        result = TagResult(
            rows_scanned=found.rows,
            tags=found.tags,
            inserted=inserted,
            updated=updated,
            overridden=overridden,
            run_id=stats["run_id"],
        )
        stats["rows_in"] = found.rows
        stats["rows_out"] = result.rows_out
        stats["detail"] = result.detail

    log.info(
        "column_tags: %d tags over %d rows — %d new, %d changed, %d flagged PII",
        len(result.tags),
        result.rows_scanned,
        result.inserted,
        result.updated,
        result.pii,
    )
    return result


def main() -> None:  # pragma: no cover - entry point
    from pipeline import db

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    conn = db.connect()
    try:
        db.apply_schema(conn)
        result = tag(conn)
        print(f"bronze.column_tags: {len(result.tags)} tags ({result.detail})")
        for t in result.tags:
            hint = {True: "PII", False: "   ", None: " ? "}[t.pii_hint]
            confidence = "    -" if t.confidence is None else f"{t.confidence:5.2f}"
            print(f"  {hint}  {t.column_name:<20} {t.inferred_type:<11} {confidence}  {t.evidence}")
    finally:
        conn.close()


if __name__ == "__main__":  # pragma: no cover
    main()
