"""Value SHAPES — the notation, plus the bounded counting that makes it affordable.

A shape is a value with its content removed and its layout kept: '02/14/2025'
becomes '##/##/#*4', '1726547768' becomes '#*10', 'Jane Doe' becomes 'Aaaa Aaa'.
Two things follow from that, and they are the reason this notation exists:

  - It is CONSTANT-SIZED IN ROWS. A column with 10,280 nearly distinct timestamps
    has eight shapes. Counting shapes instead of values is what lets a profile of
    10M rows cost the same as a profile of 10,000.
  - It is NON-DISCLOSIVE. 'Aaaa Aaa' says "this column holds people's names"
    without saying whose. A shape histogram can leave the database when the
    values it was computed from cannot.

WHY THIS LIVES IN `pipeline` AND NOT IN `pipeline.agents`, where it was written
and where its first caller still is.

`pipeline.run` must never import `pipeline.agents` — no network, no API key, not
ever, and tests/test_run.py asserts the import graph because a docstring is not a
constraint. The landing-time tagger in `pipeline.column_tags` needs exactly the
notation the profiler already computes, and there were three ways to give it one:

  1. Copy `value_shape` into the pipeline. Two implementations of one notation,
     which drift apart the first time either is corrected — and then the shapes a
     model reasons about stop being the shapes the warehouse recorded, silently.
  2. Let the pipeline import the agent. That deletes the promise the project is
     built on in order to save one file.
  3. Move the notation DOWN, below both callers, where either may import it.

This is (3). Nothing in here touches a network, a model, a database or a config
value; it is string arithmetic over one value at a time, which is exactly the
property that makes it safe to sit underneath both. The import boundary is
unchanged: `pipeline.agents.profile` imports from here, `pipeline.column_tags`
imports from here, and neither imports the other.

INTERPRETATION IS DELIBERATELY NOT HERE. What '##/##/#*4' MEANS — a date, a
person's name, free text — is a judgement, and the two callers make it
differently on purpose: the agent hands the histogram to a model, and
`column_tags` applies a rule table it can be held to. This module only says what
a value LOOKS like.
"""

from __future__ import annotations

from collections import Counter

# A single value must not be able to inflate whatever holds its shape. 24 is
# generous for a layout — every date format in this file fits in 18 — and a
# 4 KB description truncates to 24 characters plus '...' rather than to 4 KB.
MAX_SHAPE_CHARS = 24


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


class BoundedCounter[K]:
    """A Counter that stops learning new keys once it holds `cap` of them.

    Without this a shape histogram is O(1) in OUTPUT but O(distinct) in MEMORY,
    and on a free-text column at 10M rows those are the same thing. With it the
    worst case is fixed regardless of input.

    What stays exact: the count of every key that got tracked. An existing key
    always increments, so 'N/A' is never undercounted once it has been seen.

    What becomes approximate: `distinct`, which callers report as a lower bound
    when `saturated` is true, and in principle the top-n, if a key first appeared
    after `cap` others and then became frequent. That is the standard
    heavy-hitters trade and it is a good one here — a value common enough to
    matter for a data-quality rule is overwhelmingly likely to occur inside the
    first few thousand distinct values seen. Reported honestly rather than
    hidden: the profile renders `>= 5000` and bronze.column_tags carries a
    `distinct_is_lower_bound` column, both driven by `saturated`.

    Generic in the key so the same bound serves both callers without a second
    implementation: the profiler counts shape and value STRINGS, while the
    tagger counts value HASHES (ints), because it must estimate cardinality
    without ever holding a source value in memory.
    """

    def __init__(self, cap: int) -> None:
        self.cap = cap
        self.counts: Counter[K] = Counter()
        self.untracked = 0

    def add(self, key: K) -> None:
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

    def top(self, n: int) -> list[tuple[K, int]]:
        return self.counts.most_common(n)
