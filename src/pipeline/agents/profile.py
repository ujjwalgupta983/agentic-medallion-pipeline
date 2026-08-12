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

   Memory is bounded too, not just the output. `_BoundedCounter` stops learning
   new keys past a cap, so a `description` column with 10M distinct values costs
   the same as one with 200 — see its docstring for what that approximates and
   what stays exact.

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
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field

from pipeline.config import SOURCE_COLUMNS

log = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# Knobs. Every one of these bounds the SIZE of the output, which is the point.
# --------------------------------------------------------------------------- #

TOP_VALUES = 20
TOP_SHAPES = 10

# Past this many distinct values a column stops learning new ones. 5,000 is far
# above every column in this file (the widest is `description` at ~9,700 — see
# the note in _BoundedCounter about what saturation costs) and small enough that
# a pathological column cannot exhaust memory.
MAX_TRACKED_DISTINCT = 5_000
MAX_TRACKED_SHAPES = 500

# Truncations. A single 4 KB description must not be able to inflate the profile.
MAX_VALUE_CHARS = 32
MAX_SHAPE_CHARS = 24

# A top-20 list is only worth its 400 bytes of prompt if those twenty values
# are actually most of the column. On `ticket_id` they cover 0.4% of rows and
# are twenty rows of count=1; on `cost` they cover 40% and are the entire
# finding. So the test is COVERAGE, not cardinality — and unlike a distinct-count
# ratio it still works when the bounded counter has saturated and no longer
# knows the true cardinality. Sentinels are reported separately either way, so
# the 22 tickets whose id is 'N/A' stay visible even when the values are cut.
TOP_VALUE_COVERAGE_MIN = 0.05

# Soft ceiling for the rendered profile. Not enforced — exceeded means the
# vocabulary grew, which is worth a log line, not a crash.
PROFILE_SIZE_BUDGET = 12_000

# Columns whose raw values must never leave the database. The brief names
# `submitted_by` (person names) and `description` (free text); `assigned_to` is
# names by the same argument and `resolution_notes` is free text by the same
# argument, so both are included rather than waiting to be named.
PII_COLUMNS: frozenset[str] = frozenset(
    {"submitted_by", "assigned_to", "description", "resolution_notes"}
)

# The disguised-null vocabulary, matched case-insensitively on the stripped
# value. These are values that a database reports as present and a human reads
# as absent, and the gap between those two readings is most of what "the data is
# messy" means: `cost` is 0% NULL and 36.2% missing.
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
# Value shapes
# --------------------------------------------------------------------------- #


def value_shape(text: str) -> str:
    """Collapse a value to its LAYOUT: digits to '#', letters to 'a'/'A'.

    Runs of four or more identical symbols compress to `x*n`, which is what
    separates a date from an epoch:

        '02/14/2025'  ->  '##/##/#*4'
        '1726547768'  ->  '#*10'
        '$1,234.56'   ->  '$#,###.##'
        'Jane Doe'    ->  'Aaaa Aaa'

    Punctuation and spacing survive verbatim, so a leading space or a stray
    comma is visible rather than normalised away — the profile's job is to show
    the mess, not to tidy it.

    `x*n` rather than the more obvious `x{n}`: the prompt loader treats `{word}`
    as a placeholder and refuses to render a template that still contains one,
    so a brace-based notation makes every profile look like a half-filled
    prompt. Caught by that check firing on 130 "placeholders" named '4'.
    """
    symbols: list[str] = []
    for ch in text:
        if ch.isdigit():
            symbols.append("#")
        elif ch.isalpha():
            symbols.append("A" if ch.isupper() else "a")
        elif ch.isspace():
            symbols.append(" ")
        else:
            symbols.append(ch)

    out: list[str] = []
    i = 0
    while i < len(symbols):
        j = i
        while j < len(symbols) and symbols[j] == symbols[i]:
            j += 1
        run = j - i
        out.append(f"{symbols[i]}*{run}" if run >= 4 else symbols[i] * run)
        i = j

    shape = "".join(out)
    return shape[:MAX_SHAPE_CHARS] + "..." if len(shape) > MAX_SHAPE_CHARS else shape


# --------------------------------------------------------------------------- #
# Bounded counting — what makes the memory claim true rather than aspirational
# --------------------------------------------------------------------------- #


class _BoundedCounter:
    """A Counter that stops learning new keys once it holds `cap` of them.

    Without this the profiler is O(1) in OUTPUT but O(distinct) in MEMORY, and
    on a free-text column at 10M rows those are the same thing. With it the
    worst case is fixed regardless of input.

    What stays exact: the count of every key that got tracked. An existing key
    always increments, so 'N/A' is never undercounted once it has been seen.

    What becomes approximate: `distinct`, which is reported as a lower bound
    (`distinct_is_lower_bound`), and in principle the top-20, if a value first
    appeared after 5,000 others and then became frequent. That is the standard
    heavy-hitters trade and it is a good one here — a value common enough to
    matter for a data-quality rule is overwhelmingly likely to occur inside the
    first 5,000 distinct values seen. Reported honestly rather than hidden: the
    render says `>= 5000` when saturated.
    """

    def __init__(self, cap: int) -> None:
        self.cap = cap
        self.counts: Counter[str] = Counter()
        self.untracked = 0

    def add(self, key: str) -> None:
        if key in self.counts or len(self.counts) < self.cap:
            self.counts[key] += 1
        else:
            self.untracked += 1

    @property
    def saturated(self) -> bool:
        return self.untracked > 0

    @property
    def distinct(self) -> int:
        return len(self.counts)

    def top(self, n: int) -> list[tuple[str, int]]:
        return self.counts.most_common(n)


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
        self.values = _BoundedCounter(MAX_TRACKED_DISTINCT)
        self.shapes = _BoundedCounter(MAX_TRACKED_SHAPES)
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
