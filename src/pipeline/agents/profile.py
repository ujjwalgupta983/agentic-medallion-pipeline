"""Agent (b), first half — the deterministic profiler. No model, no network.

The division of labour in this agent is the design. THIS file computes the hard
evidence; the model in `quality.py` writes the rules and the reasoning. Nothing
here is inferred, so nothing here can hallucinate, and every claim the model
later makes can be checked against a number that a `GROUP BY` would reproduce.

TWO PROPERTIES CARRY THE WHOLE AGENT.

1. THE OUTPUT IS CONSTANT-SIZED IN ROWS. The rendered profile of this table is
   7,549 bytes (measured), and it is ~7.5 KB at 10,280 rows, at 100,280, and at
   10 million — it is a function of the column count and the value *vocabulary*,
   never of the row count. That makes agent (b) O(1) in rows, which is the
   single most important cost property in the project: the expensive part of
   profiling is a scan the database does anyway, and the model sees one 8 KB
   document once. Agent (c) is O(distinct labels); a naive row-level quality
   agent would be O(rows) and would cost more than the engineer it replaces.

   Memory is bounded too, not just the output. `shapes.BoundedCounter` stops
   learning new keys past a cap, so a `description` column with 10M distinct
   values costs the same as one with 200 — see its docstring for what that
   approximates and what stays exact.

2. IT SENDS THE PROFILE, NEVER THE ROWS. No PII leaves the database. Columns in
   `PII_COLUMNS` contribute their statistics — null rate, cardinality, length
   distribution, value shapes — and never a single raw value. `submitted_by` and
   `assigned_to` hold people's names; `description` and `resolution_notes` are
   free text that may contain anything at all. Their shapes are still
   informative ('Aaaa Aaaaa' is a name-shaped thing) without being disclosive.

The VALUE-SHAPE HISTOGRAM is what makes a per-column profile worth sending at
all. `created_at` has 10,280 nearly distinct strings and a top-20 list of them
says nothing; as shapes it collapses to exactly the seven layouts transform.py
parses plus a bare unix epoch, and the epoch is instantly visible as `#*10`
(501 rows) rather than hidden among 10,280 unique-looking strings.

The shape NOTATION itself now lives in `pipeline.shapes`, one level below this
package. It was moved there so `pipeline.column_tags` could tag columns at
landing using the same layouts this profile reports, without the pipeline having
to import an agent — see that module's docstring for the two alternatives that
were rejected. Nothing about the notation changed in the move, and
`profile.value_shape` is still the name callers here use.
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field

from pipeline import shapes
from pipeline.config import SOURCE_COLUMNS
from pipeline.shapes import value_shape

log = logging.getLogger(__name__)

# Re-exported under the names this module has always used. The implementation
# moved to pipeline.shapes so the landing-time tagger could share it; the SURFACE
# did not move, because every caller and test here names `profile.value_shape`
# and `profile.MAX_SHAPE_CHARS`, and a refactor that renames a public thing to
# tidy an import is a refactor that broke something for nothing.
MAX_SHAPE_CHARS = shapes.MAX_SHAPE_CHARS
_BoundedCounter = shapes.BoundedCounter

# --------------------------------------------------------------------------- #
# Knobs. Every one of these bounds the SIZE of the output, which is the point.
# --------------------------------------------------------------------------- #

TOP_VALUES = 20
TOP_SHAPES = 10

# Past this many distinct values a column stops learning new ones. Three columns
# here do cross it — ticket_id, created_at and cost all saturate and report
# `distinct` as `>= 5000`. That is the designed behaviour and not a defect: see
# the note in shapes.BoundedCounter for what saturation costs and why the top-20
# it feeds is still right. The cap sits here so a pathological column cannot
# exhaust memory, and low enough that the bound is real on this table rather than
# theoretical.
#
# An earlier version of this comment said 5,000 was "far above every column in
# this file (the widest is `description` at ~9,700)", which contradicted itself
# and was wrong twice over: description tracks 1,733 and is the FOURTH widest,
# and nothing here is near 9,700. A reader who believed it would have trusted
# three `distinct` figures that are floors. Which columns saturate is now
# measured rather than remembered — see
# test_the_bounded_counter_cap_is_not_above_every_column_three_saturate_it in
# tests/test_profile_expectations.py.
MAX_TRACKED_DISTINCT = 5_000
MAX_TRACKED_SHAPES = 500

# Truncation of VALUES. The matching cap on shapes is MAX_SHAPE_CHARS, above.
# A single 4 KB description must not be able to inflate the profile.
MAX_VALUE_CHARS = 32

# A top-20 list is only worth its 400 bytes of prompt if those twenty values
# are actually most of the column. On `ticket_id` they cover 0.4% of rows and
# are twenty rows of count=1; on `cost` they cover 40% and are the entire
# finding. So the test is COVERAGE, not cardinality — and unlike a distinct-count
# ratio it still works when the bounded counter has saturated and no longer
# knows the true cardinality. Sentinels are reported separately either way, so
# the 22 tickets with a broken id — 9 'N/A', 8 blank, 5 'NULL' — stay visible
# even when the values are cut. Both coverages and the 22 are asserted against
# the live table in tests/test_profile_expectations.py; a floor is only obviously
# right while the two cases it separates stay two orders of magnitude apart.
TOP_VALUE_COVERAGE_MIN = 0.05

# Soft ceiling for the rendered profile. Not enforced — exceeded means the
# vocabulary grew, which is worth a log line, not a crash.
PROFILE_SIZE_BUDGET = 12_000

# Columns whose raw values must never leave the database. The brief names
# `submitted_by` (person names) and `description` (free text); `assigned_to` is
# names by the same argument and `resolution_notes` is free text by the same
# argument, so both are included rather than waiting to be named.
#
# DECLARED, and still declared on purpose now that bronze.column_tags derives the
# same judgement from the shape histogram at landing. Measured against this list
# on the delivered file, the derived rule agrees on 11 of the 13 columns: it
# reaches submitted_by, description and resolution_notes on the evidence alone,
# over-tags `building` (52.6% of its values are shaped like a capitalised name
# pair; 'Main Office' and 'Alex Garcia' are both 'Aaaa Aa*5'), and ABSTAINS on
# assigned_to, whose seven distinct vendor labels type as `mixed`. One of those
# seven is 'Joe (in-house)' on 997 rows, so this list is right about assigned_to
# and the shape rule cannot get there: PII is a minority-value property and shape
# dominance is a majority statistic. Nothing here reads the table — a profiler
# that needed a database connection to know what to withhold would fail open.
PII_COLUMNS: frozenset[str] = frozenset(
    {"submitted_by", "assigned_to", "description", "resolution_notes"}
)

# The disguised-null vocabulary, matched case-insensitively on the stripped
# value. These are values that a database reports as present and a human reads
# as absent, and the gap between those two readings is most of what "the data is
# messy" means: `cost` is 0% NULL and 35.3% missing by this vocabulary — silver's
# stricter reading, which also refuses -1 and -999, makes it 37.2%. Both counts
# are pinned in tests/test_profile_expectations.py; quote neither without saying
# whose definition it uses. (This comment said 36.2% until it was measured, which
# is neither figure.)
SENTINELS: frozenset[str] = frozenset(
    {
        "n/a", "na", "#n/a", "null", "none", "nil", "nan", "not available",
        "no data", "missing", "unknown", "undefined", "tbd", "error", "err",
        "-", "--", "?", "??", "???", ".", "(blank)", "blank", "empty", "test",
        # Zero dates. A classic sentinel with a real cost: they parse as a date
        # in some readers and as an error in others, so they are worth naming
        # rather than leaving to be discovered inside a shape bucket.
        "0000-00-00", "00/00/0000", "0000-00-00 00:00:00",
    }
)


# --------------------------------------------------------------------------- #
# Statistics over one column
# --------------------------------------------------------------------------- #


def _percentile(lengths: Counter[int], q: float) -> int:
    """Exact percentile from a length histogram. No sample kept, no sorting."""
    total = sum(lengths.values())
    if not total:
        return 0
    target = math.ceil(q * total)
    cumulative = 0
    for length in sorted(lengths):
        cumulative += lengths[length]
        if cumulative >= target:
            return length
    return max(lengths)


# --------------------------------------------------------------------------- #
# One column
# --------------------------------------------------------------------------- #


@dataclass
class ColumnProfile:
    """Everything the model is told about one column, and nothing else."""

    name: str
    rows: int
    nulls: int
    blanks: int
    sentinels: dict[str, int]
    distinct: int
    distinct_is_lower_bound: bool
    top_values: list[tuple[str, int]] | None
    withheld: str | None  # why top_values is None, when it is
    shapes: list[tuple[str, int]]
    lengths: dict[str, int]
    numeric: dict[str, float] | None

    @property
    def null_rate(self) -> float:
        return self.nulls / self.rows if self.rows else 0.0

    @property
    def disguised_nulls(self) -> int:
        """Blanks plus sentinel spellings — present to SQL, absent to a human."""
        return self.blanks + sum(self.sentinels.values())

    @property
    def disguised_null_rate(self) -> float:
        return self.disguised_nulls / self.rows if self.rows else 0.0

    @property
    def missing_rate(self) -> float:
        return (self.nulls + self.disguised_nulls) / self.rows if self.rows else 0.0

    def to_dict(self) -> dict[str, object]:
        return {
            "column": self.name,
            "rows": self.rows,
            "nulls": self.nulls,
            "null_rate": round(self.null_rate, 4),
            "blanks": self.blanks,
            "sentinels": self.sentinels,
            "disguised_null_rate": round(self.disguised_null_rate, 4),
            "missing_rate": round(self.missing_rate, 4),
            "distinct": self.distinct,
            "distinct_is_lower_bound": self.distinct_is_lower_bound,
            "top_values": self.top_values,
            "values_withheld": self.withheld,
            "shapes": self.shapes,
            "lengths": self.lengths,
            "numeric": self.numeric,
        }

    def render(self) -> str:
        """The compact text the model actually reads. Terse on purpose."""
        lines = [f"COLUMN {self.name}"]
        missing = (
            f"  missing    : null={self.nulls} blank={self.blanks} "
            f"disguised={self.disguised_nulls} ({self.disguised_null_rate:.1%}) "
            f"total_missing={self.missing_rate:.1%}"
        )
        if self.sentinels:
            spellings = " ".join(
                f"{v!r}={n}" for v, n in sorted(self.sentinels.items(), key=lambda kv: -kv[1])
            )
            missing += f"\n  sentinels  : {spellings}"
        lines.append(missing)

        prefix = ">=" if self.distinct_is_lower_bound else ""
        lines.append(f"  distinct   : {prefix}{self.distinct}")

        lens = self.lengths
        lines.append(
            f"  length     : min={lens['min']} p50={lens['p50']} p90={lens['p90']} "
            f"p99={lens['p99']} max={lens['max']}"
        )
        if self.numeric:
            n = self.numeric
            lines.append(
                f"  numeric*   : parses={int(n['count'])} min={n['min']:g} "
                f"max={n['max']:g} mean={n['mean']:.1f}"
            )
        if self.top_values is not None:
            top = " ".join(f"{v!r}={n}" for v, n in self.top_values)
            lines.append(f"  top values : {top}")
        else:
            lines.append(f"  top values : WITHHELD ({self.withheld})")
        shapes = " ".join(f"{s!r}={n}" for s, n in self.shapes)
        lines.append(f"  shapes     : {shapes}")
        return "\n".join(lines)


class _Accumulator:
    """Streaming state for one column. One pass, bounded memory."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.rows = 0
        self.nulls = 0
        self.blanks = 0
        self.sentinels: Counter[str] = Counter()
        self.values: shapes.BoundedCounter[str] = shapes.BoundedCounter(MAX_TRACKED_DISTINCT)
        self.shapes: shapes.BoundedCounter[str] = shapes.BoundedCounter(MAX_TRACKED_SHAPES)
        self.lengths: Counter[int] = Counter()
        self.numeric_count = 0
        self.numeric_sum = 0.0
        self.numeric_min: float | None = None
        self.numeric_max: float | None = None

    def add(self, value: str | None) -> None:
        self.rows += 1
        if value is None:
            self.nulls += 1
            return

        # Length and shape are taken from the RAW value, before stripping, so
        # padding and stray punctuation stay visible instead of being cleaned
        # away by the thing whose job is to report that they need cleaning.
        self.lengths[len(value)] += 1
        self.values.add(value[:MAX_VALUE_CHARS])
        self.shapes.add(value_shape(value))

        stripped = value.strip()
        if not stripped:
            self.blanks += 1
            return
        if stripped.lower() in SENTINELS:
            self.sentinels[stripped] += 1
            return

        try:
            number = float(stripped)
        except ValueError:
            return
        if not math.isfinite(number):  # 'nan' and 'inf' parse; neither is a measurement
            return
        self.numeric_count += 1
        self.numeric_sum += number
        self.numeric_min = number if self.numeric_min is None else min(self.numeric_min, number)
        self.numeric_max = number if self.numeric_max is None else max(self.numeric_max, number)

    def finish(self) -> ColumnProfile:
        present = self.rows - self.nulls
        top = self.values.top(TOP_VALUES)
        coverage = sum(n for _, n in top) / present if present else 0.0

        withheld: str | None = None
        if self.name in PII_COLUMNS:
            withheld = "PII or free text — statistics only, never values"
        elif coverage < TOP_VALUE_COVERAGE_MIN:
            withheld = f"~unique — the top {len(top)} cover {coverage:.1%} of rows; see shapes"

        # The numeric block is only reported when the column is plausibly
        # numeric. Otherwise 501 unix epochs in a date column would be rendered
        # as a "mean created_at" and invite a rule about it.
        numeric: dict[str, float] | None = None
        non_missing = present - self.blanks - sum(self.sentinels.values())
        if self.numeric_count and non_missing and self.numeric_count / non_missing >= 0.2:
            numeric = {
                "count": float(self.numeric_count),
                "min": float(self.numeric_min or 0.0),
                "max": float(self.numeric_max or 0.0),
                "mean": self.numeric_sum / self.numeric_count,
            }

        return ColumnProfile(
            name=self.name,
            rows=self.rows,
            nulls=self.nulls,
            blanks=self.blanks,
            sentinels=dict(self.sentinels.most_common(10)),
            distinct=self.values.distinct,
            distinct_is_lower_bound=self.values.saturated,
            top_values=None if withheld else top,
            withheld=withheld,
            shapes=self.shapes.top(TOP_SHAPES),
            lengths={
                "min": _percentile(self.lengths, 0.0) if self.lengths else 0,
                "p50": _percentile(self.lengths, 0.50),
                "p90": _percentile(self.lengths, 0.90),
                "p99": _percentile(self.lengths, 0.99),
                "max": max(self.lengths) if self.lengths else 0,
            },
            numeric=numeric,
        )


# --------------------------------------------------------------------------- #
# The table
# --------------------------------------------------------------------------- #

LEGEND = (
    "shapes: '#'=digit  'a'=lowercase  'A'=uppercase  punctuation and spaces "
    "are literal  'x*n'=n repeats of x  '...'=truncated. "
    "So '##/##/#*4' is a slash date and '#*10' is a bare 10-digit number.\n"
    "numeric*: computed ONLY over values that parse as a bare float. Currency- "
    "or comma-formatted values are excluded from it, so a mean here can be over "
    "a biased subset — check the shapes before trusting it.\n"
    "'top values' is omitted for columns holding PII or free text, and for "
    "columns where the top 20 cover under 5% of rows."
)


@dataclass(frozen=True)
class TableProfile:
    """The whole payload. This, and only this, is what the model is sent."""

    table: str
    rows: int
    columns: list[ColumnProfile] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return {
            "table": self.table,
            "rows": self.rows,
            "columns": [c.to_dict() for c in self.columns],
        }

    def render(self) -> str:
        head = f"TABLE {self.table}  ({self.rows} rows, all columns TEXT)\n{LEGEND}"
        return "\n\n".join([head, *(c.render() for c in self.columns)])

    @property
    def size_bytes(self) -> int:
        """What the prompt will actually cost. The number the O(1) claim is about."""
        return len(self.render().encode())

    def column(self, name: str) -> ColumnProfile | None:
        return next((c for c in self.columns if c.name == name), None)


def profile_rows(
    rows: Iterable[Mapping[str, str | None]],
    columns: Sequence[str] = SOURCE_COLUMNS,
    *,
    table: str = "bronze.tickets",
) -> TableProfile:
    """Profile an iterable of row mappings. Pure, streaming, no database.

    Takes an iterable rather than a list so the caller can hand it a server-side
    cursor: nothing here ever holds more than one row plus the bounded counters,
    which is what lets the same function profile 10,280 rows and 10M.
    """
    accumulators = {name: _Accumulator(name) for name in columns}
    seen = 0
    for row in rows:
        seen += 1
        for name, acc in accumulators.items():
            acc.add(row.get(name))

    profile = TableProfile(
        table=table, rows=seen, columns=[accumulators[name].finish() for name in columns]
    )
    size = profile.size_bytes
    log.info("profiled %d rows of %s into %d bytes", seen, table, size)
    if size > PROFILE_SIZE_BUDGET:
        log.warning(
            "profile is %d bytes, over the %d budget — the value vocabulary grew, "
            "not the row count; lower TOP_VALUES if the prompt cost matters",
            size, PROFILE_SIZE_BUDGET,
        )
    return profile


def _stream_bronze(columns: Sequence[str]) -> Iterator[dict[str, str | None]]:
    """Read bronze.tickets one row at a time through a server-side cursor.

    A named cursor rather than `fetchall()` for the same reason the counters are
    bounded: 10M rows must not have to fit in the profiler's memory. Read-only,
    and the only SQL this agent ever runs.
    """
    from pipeline import db

    unknown = set(columns) - set(SOURCE_COLUMNS)
    if unknown:  # the column list is interpolated into SQL, so it stays a whitelist
        raise ValueError(f"not bronze columns: {sorted(unknown)}")

    projection = ", ".join(columns)
    with contextlib.closing(db.connect()) as conn:
        with conn.cursor(name="dq_profile") as cur:
            cur.itersize = 5_000
            cur.execute(f"SELECT {projection} FROM bronze.tickets")
            for record in cur:
                yield dict(zip(columns, record))


def profile_bronze(columns: Sequence[str] = SOURCE_COLUMNS) -> TableProfile:
    """Profile the real bronze table. The only entry point that touches Postgres."""
    return profile_rows(_stream_bronze(columns), columns)


def to_json(profile: TableProfile, indent: int = 2) -> str:
    return json.dumps(profile.to_dict(), indent=indent)
