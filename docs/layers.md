# The three layers, in detail

The [README](../README.md) has the box diagram and the one-paragraph version. This is the rest:
what each layer guarantees, the constraints that enforce it, and the decisions that would be
invisible from the code alone.

---

## Bronze — what arrived

Two JSONB columns per row, following the shape the Snowflake Kafka connector lands data in:
`record_metadata` (file, line, load time, hashes) and `record_content` (the row, **keyed by column
name**).

Keying by name rather than position is the load-bearing choice. A source that reorders its header
cannot corrupt anything, because nothing is written positionally — the failure is *unrepresentable*
rather than guarded against. A new column becomes a new key: no DDL, no migration, no failed load.
`bronze.tickets` projects the 13 known columns back out, so nothing downstream knows or cares.

**Read with the stdlib `csv` module, not pandas.** Two tests demonstrate why rather than assert it:
`read_csv` collapses `''`, `'N/A'` and `'NULL'` into one indistinguishable `NaN`, and infers a
numeric dtype that turns the `sla_hours` sentinel `999` into `999.0`. `dtype=str,
keep_default_na=False` fixes both — which is exactly the point, because it is a flag someone can
forget. The stdlib reader has no coercion to disable.

**Lineage:** `source_file`, `source_row`, `ingested_at`, `run_id`, `row_hash`, plus a `content_hash`.
Idempotent via `ON CONFLICT (source_file, source_row) DO NOTHING` — a second run inserts 0 rows.
`run_id` names the run that *landed* the row and is never rewritten, so a re-run leaves it pointing
at the run that actually wrote the data rather than the last one to read the file.

> The brief asks for a row hash "for dedup tracking". **On this file it finds nothing** — 10,280
> rows, 10,280 distinct hashes. That zero is asserted in a test and reported rather than left to
> imply it caught something. The real "duplicates" are declared in prose, and turn out not to be
> duplicates at all — see [`duplicates.md`](duplicates.md).

**The hash has a second job, and it is the one that matters.** `DO NOTHING` makes a re-run a no-op —
but it would also make a *corrected* redelivery a no-op, silently. If line 4,211 comes back next week
with `cost` changed from `''` to `99999.99`, the natural key conflicts and the correction is thrown
away without a word. So every conflicting line is probed against its stored `row_hash` before the
insert, differences are counted into `content_changed`, and the first 20 affected line numbers are
named in a warning. The row is still **not** overwritten — bronze holds what arrived, and republishing
a correction means loading it as a new `source_file` version, which is a decision rather than a
default. `content_changed=` prints on the bronze line **even at zero**, because a counter that
appears only when it fires is a counter nobody knows to look for.

Measured cost, on the steady-state re-ingest where every one of the 10,280 rows conflicts and the
probe therefore does its most work: **median 0.059s** over 7 runs of the six batches, against a
bronze stage that medians **0.43s**. Six PK-indexed probes to stop losing facts.

**No secondary indexes, deliberately.** There were two — a `row_hash` index and a GIN index on
`record_content`. `pg_stat_user_indexes` reported `idx_scan = 0` for both against 143,942 scans on
the primary key. They were speculative: the questions they answer are asked *after* a drift event,
and at this size either rebuilds in seconds at that point. Flip condition: a real query needs one, or
past roughly 10M rows where the rebuild stops being free.

---

## Column tags — what it looks like

**Opt-in, not part of `make run`.** It writes 13 rows and costs roughly 0.5s of what would
otherwise be a 1.3s pipeline, and nothing in `src/`, `sql/` or `analysis/` reads those rows — only
tests do. Paying a quarter of every load for data with no consumer is the speculative complexity
this repo argues against elsewhere, so it runs on request (`make tags`, or
`--stage column_tags`) and keeps its place between landing and silver for the day something
consumes it. Flip condition: the first reader.

A stage between bronze and silver that writes `bronze.column_tags`: one row per
`(source_file, column_name)`, carrying `inferred_type`, `pii_hint`, `sensitivity`,
`distinct_estimate`, `confidence`, `evidence` and `tagged_by ∈ {shape_rule, model, human}`.

Tags are **derived from the value-shape histogram**, not declared. The shape alphabet (digits → `#`,
lowercase → `a`, uppercase → `A`) lives in `src/pipeline/shapes.py` so the tagger and the agent
profiler share one implementation and cannot drift; a test asserts they are the *same function
object*. The module sits under `pipeline`, not `pipeline.agents`, because `pipeline.run` must never
import the agents and `tests/test_run.py` asserts that import graph.

**The honest result.** Measured against the hand-written `PII_COLUMNS` frozenset, the derived rule
agrees on **11 of 13 columns** and disagrees on two:

- **`building` is over-tagged** at 0.526 confidence. `'Main Office'` and `'Alex Garcia'` are both the
  shape `'Aaaa Aa*5'` — one string, one place, one person. Raising the dominance threshold to 0.60
  would drop it and change nothing else *on this file*, which is exactly why it was not done: that
  fits a number to one column of one delivery.
- **`assigned_to` abstains** — `mixed`, so `pii_hint` is NULL rather than FALSE. The hand-written list
  is right about it: `'Joe (in-house)'` is 1 of 7 labels on 997 rows. **PII there is a minority-value
  property and a dominance rule is a majority statistic.** No threshold reaches it; a cardinality
  gate does not separate them either (`submitted_by` has 37 distinct values, `building` 21).

The rule is a floor no new column falls through, not a replacement for the declared list. That is
what `tagged_by` is for: a `human` row is never overwritten by a later run.

---

## Silver — what it means

22 typed columns and **exactly the same 10,280 rows**, asserted every run. One rule governs
everything: **a bad field is blanked and named in `quality_flags`; the row survives.** A ticket with
an unparseable date still counts in cost totals.

All cleaning lives in `transform.py`, which takes a DataFrame and returns one and **never opens a
database** — that is what makes 544 of the 800 tests run without Postgres. Two of the 22 columns are
not its business: `transformed_at` and `run_id` are properties of the *write*, attached at the write.

**Lineage reaches the row, not just the file.** `silver.tickets.run_id` is a foreign key to
`public.pipeline_runs`. `transformed_at` cannot answer this and never could: silver is a full
refresh, so `DEFAULT now()` gives all 10,280 rows one timestamp, which identifies a *time*, not a
*run*. There is deliberately no index on it — every row in a full refresh carries the same value, so
the planner would ignore one. Flip condition: silver becoming incremental, at which point one table
holds many runs.

### The cleaning rules

| Rule | Rows | Why |
|---|---:|---|
| 7 date formats + raw Unix epochs | 10,250 of 10,280 parsed | An explicit format ladder, **not** a bare `to_datetime` — that silently misses the 501 epochs |
| Ambiguous slash-dates flagged | 1,797 | Both parts ≤ 12, so undecidable. Parsed month-first: **1,450 are provably month-first, zero day-first** |
| Impossible durations | 1,866 | `resolved_at` < `created_at`. Duration nulled, **never swapped** — see below |
| `sla_hours` 999 / 0 / −1 → NULL | 4,136 | 999 means "no SLA". Kept as a number it moves the mean target from **31.2h to 104.0h** |
| `cost` `$`/comma stripped, negatives nulled, **zeros kept** | 993 / 195 / 295 | Negative cost is *impossible* here so it is a code; zero is merely *surprising* — an in-house fix plausibly costs nothing |
| Priority 22 spellings → 5 | — | A plain dict. **Deliberately not an agent** |
| Column-swap repair | 46 | A whole description had landed in `category`. Thresholds derived, not guessed: longest real category is 19 chars, shortest transposed one 30 |
| `is_resolved` from the notes, not `status` | 8,705 evidence-bearing | They disagree on **4,505 rows** |
| Duplicate claims flagged, never merged | 823 | See [`duplicates.md`](duplicates.md) |
| Test-data rows flagged, excluded from gold | ~21 | `DELETE ME`, `test building`. Never deleted |

**Why durations are nulled rather than repaired.** 35% inversion is far too high for typos — it is
systematic, and we cannot know *which* of the two timestamps is wrong. Swapping them would fabricate
1,866 plausible durations that flow into SLA compliance indistinguishable from real ones, flattering
the numbers in exactly the direction someone would want.

### The grain invariant, enforced three times

Asserted pre-commit inside `silver.load`, again independently in `run.check_grain`, and again as a
primary-key constraint. Three layers, because the first two are requests and only the third is
enforcement. A join fan-out or a dropped row changes no test's expectations and raises nothing — it
just makes every downstream aggregate wrong by an amount nobody can reconstruct afterwards.

### Flag counts and the drift alarm

`public.pipeline_run_flags` holds one row per `(run_id, flag)` with `rows_flagged` and `rows_total`,
so a share can be computed without joining. Zeros are written, not omitted: otherwise `0 → 500` is
indistinguishable from a flag the vocabulary just gained.

After each load, every flag's share is compared with the previous successful run's, and a move past
`FLAG_DRIFT_THRESHOLD = 0.20` warns. **The threshold is a statement about the input, not about
noise** — measured, two consecutive runs over the same source give `differing = 0, compared = 11`,
so the run-over-run noise floor is exactly zero. It warns and never fails: the grain gate fails the
build because bronze ≠ silver has no legitimate reading, whereas a 25% move in `cost_invalid` looks
identical whether the source changed its sentinel or the transform regressed.

**Three alternatives were rejected, each because it needs run history this repo does not have.**
`silver.py` points here rather than carrying the argument inline.

| Rejected | Why | Flip condition |
|---|---|---|
| A per-flag threshold table | Right in principle, indefensible today — eleven numbers fitted to no history are eleven guesses wearing more precision than one | ~30 recorded runs to fit them to |
| An absolute row floor ("ignore moves under N rows") to quiet the small flags | On this vocabulary it would silence exactly the flags whose small counts make them informative — `category_unmapped` is 5 rows and is the one that matters | The first time a small flag warns twice and nobody acts |
| A Poisson or chi-square test per flag instead of a flat percentage | The correct answer. It needs a variance estimated from history | The same ~30 runs |

The measurement behind 0.20, reproducible:

```sql
-- after: uv run python -m pipeline.run && uv run python -m pipeline.run
SELECT count(*) FILTER (WHERE a.rows_flagged <> b.rows_flagged) AS differing,
       count(*)                                                AS compared
  FROM public.pipeline_run_flags a
  JOIN public.pipeline_run_flags b USING (flag)
 WHERE a.run_id = (SELECT min(run_id) FROM public.pipeline_run_flags)
   AND b.run_id = (SELECT max(run_id) FROM public.pipeline_run_flags);
-- differing = 0, compared = 11
```

At 20% the eleven flags span `sla_invalid` needing 827 rows to move and `category_unmapped`
needing 2.

---

## Gold — what the business asks

Three plain views. **House rule with no exceptions: no metric ships without its own denominator on
the same row.** On this data most metrics cover far less than 100%, and hiding that is the failure
this whole design exists to prevent. All three sum to exactly 10,259 business rows, asserted at build
time by `gold.verify()`.

**`gold.ops_scorecard`** — building × category × month, 3,150 rows. Publishes resolution counts
**both ways**: `resolved_by_status` **3,292** against `resolved_by_evidence` **4,678**. That 42% gap
is the most actionable thing in the dataset, and collapsing it into one number would suppress the
pipeline's most valuable output. The right business response is *go fix the ticketing system*, and no
single number triggers that conversation.

The disagreement rate ships **twice**, each named for its denominator: **51.75%** of the 8,705
tickets where a comparison is possible, and **43.91%** of all created. The first is the honest figure
— 1,575 tickets have no note and could never have disagreed — but both travel with their population
so neither can be quoted bare.

**`gold.sla_performance`** — category × priority, 72 rows. `tickets_with_active_sla` 6,144 (59.9%),
of which only **2,056 are measurable** (33.5%). `met_count` is **8**. Median resolution **4,604h
against a median 24h target** — roughly **192×**.

This metric is analytically weak on this data, and the view says so *per row* rather than in a
footnote: every row carries a computed `reliability` verdict, and **66 of 72 cells read
`UNRELIABLE`**. It is published rather than suppressed because suppressing it would hide a real
finding — `created_at` and `resolved_at` look independently generated in the source. A caveat in a
README gets separated from the number the moment someone exports a CSV; a column does not.

**`gold.cost_by_building`** — building × category, 191 rows. `cost_coverage_pct` **62.9%**, total
**$38.4M** across 6,452 costed tickets. The 295 genuine zeros are surfaced separately, since a zero
drags a median.

**`gold.pipeline_health`** — not a business view, and deliberately absent from `GOLD_VIEWS` so
`verify()` does not demand a ticket denominator from it. One row per stage over the run log: last
status, failure rate, duration percentiles, rows-out delta. It carries the coverage analogue —
`runs_measured` against `runs_in_window` — because a percentile computed over three runs is a
maximum, not a tail estimate, and the view says which it is.

**Plain views, not materialized**: no `REFRESH` ordering, no staleness window, and no `CONCURRENTLY`
unique-index requirement that would break the first run on an empty database. They also inherit
silver's transactional guarantee for free — silver rolls back on a grain violation, so gold keeps
returning the last answer that was true.
