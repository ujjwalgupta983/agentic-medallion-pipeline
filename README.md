# AI-Assisted Medallion Pipeline

10,280 deliberately broken support tickets in; three business views you can actually query out.
Two LLM agents sit *beside* the pipeline rather than inside it, so `make run` makes zero network
calls and costs nothing.

Every number in this README was measured against `data/raw_tickets.csv`, or is a recorded figure
from a real agent run and named as one. None are estimates.

---

## How to run

```bash
docker compose up -d --wait     # Postgres 16 on host port 5434
make run                        # bronze -> column_tags -> silver -> gold, ~1.8s
```

That's it. No API key, no network. The numbers below are per-stage medians of 5 steady-state
runs (totals 1.70–1.81s), not the fastest:

```
  stage        status       rows in   rows out  seconds
  bronze       ok            10,280          0     0.42
      inserted=0 already_present=10280 malformed=0 content_changed=0 table_total=10280
  column_tags  ok            10,280          0     0.47
      tags=13 new=0 changed=0 unchanged=13 overridden=0 pii=4 undecided=1
  silver       ok            10,280     10,280     0.81
      flagged=8161 clean=2119 drift=none vs run 539
  gold         ok            10,259      3,413     0.03
      ops_scorecard=3150 sla_performance=72 cost_by_building=191
  grain gate: bronze 10,280 == silver 10,280  OK
  total:      1.75s
```

| Command | What it does |
|---|---|
| `make test` | 490 unit tests — **no database needed** |
| `make test-all` | 692 tests including integration |
| `make lint` | `ruff check` + `mypy` — no database, no key |
| `make eval` | scores the classification prompt against the reviewed seed — **offline, no key** |
| `make tags` | re-derives `bronze.column_tags` from what has landed — no key, no network |
| `make health` | the run log as a dashboard: `gold.pipeline_health`, one row per stage |
| `make agent-cost` | loads the committed agent artefacts into `public.agent_runs` and reports the spend |
| `make agents` | re-runs the classification agent (needs `OPENROUTER_API_KEY`) |
| `make agents-dry` | the deterministic half only — no key, no network |
| `make quality` | the data-quality agent: profile bronze, propose rules (needs a key) |
| `make quality-dry` | the profile only — no key, no network |
| `make eval-live` / `make eval-ablation` | re-score against the live model, or A/B the ablations (needs a key) |
| `uv run python -m analysis.duplicates` | the duplicate-claims investigation |
| `uv run python -m pipeline.run --stage silver` | one stage |

CI (`.github/workflows/ci.yml`) runs three jobs on every push — `lint`, `unit` (the
database-free tests plus `make eval`), and `full` — and asserts idempotency by running the
pipeline twice and checking the second run inserted nothing. No job reads a secret, because
nothing that runs there needs one.

---

## 1. Architecture

```mermaid
flowchart LR
  CSV["raw_tickets.csv<br/>10280 rows"]

  subgraph pipe["THE PIPELINE — make run · no API key · no network"]
    direction LR
    B["BRONZE<br/>what arrived<br/><br/>JSONB, keyed by name<br/>nothing cast or trimmed"]
    T["COLUMN_TAGS<br/>what it looks like<br/><br/>type, PII hint, sensitivity<br/>derived from value shapes"]
    S["SILVER<br/>what it means<br/><br/>22 typed columns<br/>bad field blanked and flagged"]
    G["GOLD<br/>what is asked<br/><br/>3 business views, each with<br/>its own denominator"]
    B --> T --> S --> G
  end

  subgraph off["THE AGENTS — make agents · run once, by a human"]
    direction TB
    A2["Semantic classification<br/>70 labels to 11 categories"]
    A1["Data quality<br/>profile in, rules out"]
    SEED["reviewed output<br/>committed to git"]
    EVAL["make eval<br/>scores the prompt against<br/>the reviewed seed"]
    A2 --> SEED
    A1 --> SEED
    SEED --> EVAL
  end

  Q["a question you can<br/>actually answer"]

  CSV --> B
  B -.->|"distinct values and a 5KB profile<br/>never the rows"| off
  SEED -.->|"read as a file at runtime"| S
  G --> Q
```

Layers are Postgres **schemas**, not table prefixes, for one concrete reason: `GRANT USAGE ON
SCHEMA gold` hands an analyst the business views and makes the messy layers physically unreadable.

More detail in [`docs/hld.md`](docs/hld.md).

### Bronze — what arrived

Two JSONB columns per row, following the shape the Snowflake Kafka connector lands data in:
`record_metadata` (file, line, load time, hashes) and `record_content` (the row, **keyed by column
name**).

Keying by name rather than position is the load-bearing choice. A source that reorders its header
cannot corrupt anything, because nothing is written positionally — the failure is *unrepresentable*
rather than guarded against. A new column becomes a new key: no DDL, no migration, no failed load.
`bronze.tickets` projects the 13 known columns back out, so nothing downstream knows or cares.

Read with the stdlib `csv` module, not pandas. Two tests demonstrate why rather than assert it:
`read_csv` collapses `''`, `'N/A'` and `'NULL'` into one indistinguishable `NaN`, and infers a
numeric dtype that turns the `sla_hours` sentinel `999` into `999.0`. `dtype=str,
keep_default_na=False` fixes both — which is exactly the point, because it's a flag someone can
forget. The stdlib reader has no coercion to disable.

**Lineage:** `source_file`, `source_row`, `ingested_at`, `run_id`, `row_hash`, plus a
`content_hash`. Idempotent via `ON CONFLICT (source_file, source_row) DO NOTHING` — a second run
inserts 0 rows. `run_id` names the run that *landed* the row and is never rewritten, so a re-run
leaves it pointing at the run that actually wrote the data rather than the last one to read the
file.

> The brief asks for a row hash "for dedup tracking". **On this file it finds nothing** — 10,280
> rows, 10,280 distinct hashes. That zero is asserted in a test and reported here rather than left
> to imply it caught something. The real duplicates are declared in prose, and they turn out not to
> be duplicates at all — see §4.

**The hash has a second job, and it is the one that matters.** `DO NOTHING` makes a re-run a
no-op — but it would also make a *corrected* redelivery a no-op, silently. If line 4,211 comes
back next week with `cost` changed from `''` to `99999.99`, the natural key conflicts and the
correction is thrown away without a word. So every conflicting line is probed against its stored
`row_hash` before the insert, differences are counted into `content_changed`, and the first 20
affected line numbers are named in a warning. The row is still **not** overwritten — bronze holds
what arrived, and republishing a correction means loading it as a new `source_file` version, which
is a decision rather than a default. `content_changed=` prints on the bronze line even at zero,
because a counter that appears only when it fires is a counter nobody knows to look for.

Measured cost, on the steady-state re-ingest where every one of the 10,280 rows conflicts and the
probe therefore does its most work: **median 0.059s** over 7 runs of the six batches, against a
bronze stage that medians **0.43s**. Six PK-indexed probes to stop losing facts.

### Silver — what it means

22 typed columns and **exactly the same 10,280 rows**, asserted every run. One rule governs
everything: **a bad field is blanked and named in `quality_flags`; the row survives.** A ticket with
an unparseable date still counts in cost totals.

All cleaning lives in `transform.py`, which takes a DataFrame and returns one and **never opens a
database** — that's what makes every rule testable without Postgres. Two of the 22 columns are not
its business: `transformed_at` and `run_id` are properties of the *write*, attached at the write.

**Lineage reaches the row, not just the file.** `silver.tickets.run_id` is a foreign key to
`public.pipeline_runs`, so the chain reads end to end — gold view → silver row → `run_id` →
`pipeline_runs` → bronze row → the exact line of the exact file. `transformed_at` cannot answer
this and never could: silver is a full refresh, so `DEFAULT now()` gives all 10,280 rows one
timestamp, which identifies a *time*, not a *run*. There is deliberately no index on it — every row
in a full refresh carries the same value, so the planner would ignore one. The flip condition is
silver becoming incremental, at which point one table holds many runs.

| Rule | Rows | Why |
|---|---:|---|
| 7 date formats + raw Unix epochs | 10,250 of 10,280 parsed | An explicit format ladder, **not** a bare `to_datetime` — that silently misses the 501 epochs |
| Ambiguous slash-dates flagged | 1,797 | Both parts ≤ 12, so undecidable. Parsed month-first: **1,450 are provably month-first, zero day-first** |
| Impossible durations | 1,866 | `resolved_at` < `created_at`. Duration nulled, **never swapped** — see below |
| `sla_hours` 999 / 0 / −1 → NULL | 4,136 | 999 means "no SLA". Kept as a number it moves the mean target from **31.2h to 104.0h** |
| `cost` `$`/comma stripped, negatives nulled, **zeros kept** | 993 / 195 / 295 | Negative cost is *impossible* here so it's a code; zero is merely *surprising* — an in-house fix plausibly costs nothing |
| Priority 22 spellings → 5 | — | A plain dict. **Deliberately not an agent** — see §2 |
| Column-swap repair | 46 | A whole description had landed in `category`. Thresholds derived, not guessed: longest real category is 19 chars, shortest transposed one 30 |
| `is_resolved` from the notes, not `status` | 8,705 evidence-bearing | They disagree on **4,505 rows** |
| Duplicate claims flagged, never merged | 823 | See §4 |
| Test-data rows flagged, excluded from gold | ~21 | `DELETE ME`, `test building`. Never deleted |

**Why durations are nulled rather than repaired.** 35% inversion is far too high for typos — it's
systematic, and we cannot know *which* of the two timestamps is wrong. Swapping them would fabricate
1,866 plausible durations that flow into SLA compliance indistinguishable from real ones, flattering
the numbers in exactly the direction someone would want.

### Gold — what the business asks

Three plain views. **House rule with no exceptions: no metric ships without its own denominator on
the same row.** On this data most metrics cover far less than 100%, and hiding that is the failure
this whole design exists to prevent. All three sum to exactly 10,259 business rows, asserted at
build time.

**`gold.ops_scorecard`** — building × category × month, 3,150 rows.
Publishes resolution counts **both ways**: `resolved_by_status` **3,292** against
`resolved_by_evidence` **4,678**. That 42% gap is the most actionable thing in the dataset, and
collapsing it into one number would suppress the pipeline's most valuable output. The right business
response is *go fix the ticketing system*, and no single number triggers that conversation.

The disagreement rate ships **twice**, each named for its denominator: **51.75%** of the 8,705
tickets where a comparison is possible, and **43.91%** of all created. The first is the honest
figure — 1,575 tickets have no note and could never have disagreed — but both travel with their
population so neither can be quoted bare.

**`gold.sla_performance`** — category × priority, 72 rows.
`tickets_with_active_sla` 6,144 (59.9%), of which only **2,056 are measurable** (33.5%). `met_count`
is **8**. Median resolution **4,604h against a median 24h target** — roughly **192×**.

This metric is analytically weak on this data, and the view says so *per row* rather than in a
footnote: every row carries a computed `reliability` verdict, and **66 of 72 cells read
`UNRELIABLE`**. It's published rather than suppressed because suppressing it would hide a real
finding — `created_at` and `resolved_at` look independently generated in the source. A caveat in a
README gets separated from the number the moment someone exports a CSV; a column doesn't.

**`gold.cost_by_building`** — building × category, 191 rows.
`cost_coverage_pct` **62.9%**, total **$38.4M** across 6,452 costed tickets. The 295 genuine zeros
are surfaced separately, since a zero drags a median.

Plain views, not materialized: no `REFRESH` ordering, no staleness window, and no `CONCURRENTLY`
unique-index requirement that would break the first run on an empty database. They also inherit
silver's transactional guarantee for free — silver rolls back on a grain violation, so gold keeps
returning the last answer that was true.

---

## 2. Agent assessment

Both agents send a **summary or the distinct values — never the 10,280 rows**. Output is a file a
human reviews and commits. Git is the cache; the pull request is the approval gate.

Model: `google/gemma-4-26b-a4b-it:free` via OpenRouter. **Free, deliberately.** Mapping 70 short
strings onto 11 categories is not a frontier-model task, and demonstrating that a small model
suffices is better cost thinking than reflexively reaching for the most capable option. Chosen by
testing, not by reading the model list — of the 15 free models OpenRouter offers, 5 advertise
structured-output support and only some honour it (see below).

### Agent (c) — Semantic Classification · **worth it**

**What it does.** Collapses the `category` column's 70 distinct labels onto 11 canonical categories,
classifying the **distinct value set, never the rows**.

**The design that makes the assessment honest:** a deterministic rule runs *first* and takes every
label decidable by identity alone — where the canonical name appears in the label, modulo case and
punctuation. Only what survives reaches the model.

```
70 labels    39 decided by code    (6,649 tickets)
             31 sent to the model  (3,626 tickets)
```

The 31 are exactly the cases needing world knowledge no string comparison contains — including
**six separate ways of writing HVAC**:

```
Sample input (excerpt of 31):
  'Exterminator' (276 tickets)   'Sprinkler' (213)   'Vertical Transport' (163)
  'Janitorial' (162)   'A/C' (109)   'Climate Control' (133)   'asdf' (4)

Sample output:
  Exterminator        -> PEST         1.00  "Refers to pest control services"
  Sprinkler           -> FIRE_SAFETY  1.00  "Sprinklers are fire safety equipment"
  Vertical Transport  -> ELEVATOR     0.90  "Refers to lifts and elevators"
  asdf                -> TEST         1.00  "Nonsense string typical of test data"
```

**Result:** 31 of 31 answered. 921 in / 770 out tokens, 42.8s, $0.00. I reviewed all 31 by hand:
**30 kept, 1 overridden** (`DELETE ME` → the model said `UNKNOWN`; it's `TEST`, and the model itself
classified `test` and `asdf` as `TEST`, so it was inconsistent with its own reasoning).

Applying the map drops `category_unmapped` from **10,280 rows to 5**, and `GROUP BY category`
finally returns eleven real groups instead of 70 that answer nothing.

**Honest verdict — a real win, and I'll quantify it rather than claim it.** A hand-written 70-value
dict is ~40 minutes and would be 100% correct. The model did it in 43 seconds, and I still reviewed
every row, which took nearly as long as writing them. **Measured saving: 15–20 minutes.** The
stronger argument is drift: when three unseen labels arrive next month, the agent regenerates the
map for a fraction of a cent, where the dict silently drops them into `Other`.

**The most useful thing I learned:** the deterministic swap-repair rule, written *first*, cut this
agent's input from 115 labels to 70 — a 39% reduction before a model saw the column. Then the
identity rule took another 39 of the remaining 70. **Write the boring rule first, then measure how
much of the agent's job it deletes.** A test (`test_deterministic_rule_does_not_cheat`) enforces that
the baseline can't be quietly inflated to flatter the number reported here.

**A finding worth more than the mapping:** the escape hatch was offered and *never used*.
`MISLANDED` exists for values that are descriptions rather than categories, and two qualify (`cold`,
`pipe burst`). The model classified them `HVAC` and `PLUMBING` — semantically defensible, but the
data-quality signal is lost. **Offering a model a refusal option does not make it take one.**

### Agent (b) — Data Quality · **not worth it, on this repo**

**What it does.** A deterministic profiler computes null and disguised-null rates, cardinality, top
values, length percentiles, and a value-shape histogram (digits → `#`, so `02/14/2025` and
`1726547768` land in different buckets). That **~5KB summary — never the rows** — goes to the model,
which returns ranked cleaning rules with mandatory reasoning.

```
Sample input (excerpt of a 7,549-byte profile):
  sla_hours: distinct=11, numeric_parse_rate=0.70, min=-1, max=999, mean=104.0
    top: ''=2040, '48'=1267, '24'=1252, 'N/A'=1032, '999'=557, '0'=484, '-1'=9
    shapes: '##'=3712, '#'=2432, '###'=557, '-#'=9

Sample output:
  {"rule_id": "cost_unusable_sentinels", "column": "cost", "severity": "HIGH",
   "action": "NULL",
   "natural_language": "Replace 'N/A','TBD','error' with NULL",
   "why_it_matters": "cost has 494 'N/A' and 484 'TBD' values (9.5% of rows)
                      that a SUM would silently skip"}
```

**Result: 12 rules in 61s for $0.00. Nine were already implemented. Two were wrong. One was
trivial. Zero were new.**

The two wrong ones are the most valuable output:

- **`status_normalization`** justified itself with *"status might have casing or spelling
  variations"*. The profile in front of it showed **10 distinct values and zero casing variants** —
  it invented a premise its own evidence contradicts. Worse, `transform.py` deliberately preserves
  raw `status` because the 43.9% disagreement is the headline gold finding. Adopting it would have
  destroyed that.
- **`cost_negative_values`** proposed `FLAG` where `transform.py` does `NULL`, which would leave
  `-1` (192 rows) live in a column that gets `SUM`med. **A regression dressed as a rule.**

It also **missed `sla_hours = 999` on 557 rows** — the largest single-column finding in the table,
visible four separate ways in the profile it was quoting from — while writing a rule about the *9*
rows of `-1`. And it got arithmetic wrong on numbers handed to it, calling 19/10,280 "1.8%".

**Honest verdict: net −25 to −30 minutes.** ~0 saved on discovery, 25–30 spent verifying 12
proposals against `transform.py` and Postgres. **This one cost time.**

Two things redeem it. First, the *profiler* is genuinely valuable and is where the O(1) cost
property lives — 7,549 bytes at 10,280 rows, with a test asserting it stays flat at 10× — and it
found a real bug in merged code: `is_ambiguous_date('00/00/0000')` returned `True`, flagging 8 rows
as an ambiguous *reading* when nothing had parsed at all. Second, the honest counterfactual: on a
table nobody had cleaned yet, those nine correct-but-known rules are roughly what a competent
engineer writes in the first 25 minutes, so getting them in 61 seconds would be worth about **+20
minutes**.

**The structural limit, which prompting cannot fix:** a per-column profile is 13 independent
marginal distributions with no joint information. The 46-row column swap, the 1,866 inverted
timestamps, and the status disagreement are *invisible to it by construction*. Fixing that needs a
pairwise profiler — cross-tabs and ordering checks — which is a different agent.

### Where AI is deliberately **not** used

**Priority normalisation.** 22 spellings for 5 concepts. I built the LLM version first to be fair to
it: ~200× slower, costs money, and on one retry returned `"Urgent"` — outside the enum. A dict is
instant, free, deterministic, and *structurally incapable* of that. The failure mode matters more
than the cost — a re-run that silently changes a ticket's priority is a data-integrity bug, not a
quality issue.

**Dates, entity extraction, closed domains.** Dates are a format list. Buildings, statuses and
vendors are closed sets of 21, 10 and 7. **The governing rule: if the domain is closed and small
enough to enumerate by hand, code wins. The model touches only unbounded free text.**

**Agents (a) and (d) declined.** (a) Schema inference: 13 columns whose types were known after 20
minutes of profiling, and its genuinely interesting half — drift detection — we built
deterministically in 20 lines that can't hallucinate. (d) Gold design: the marts are shaped by *our*
cleaning decisions; an agent given only the schema would propose "resolution rate by month" computed
from `status`, which is wrong on 43.9% of rows.

### Prompt engineering

Prompts live in [`prompts/*.md`](prompts/), not in string literals — they're graded, and a prompt
buried in Python is hard to read and awkward to diff. Each has frontmatter with a `version`
recorded in every run log, so a change in output traces to a change in wording. Explanatory prose in
the file is *not* sent to the model; a test asserts that.

Guardrails that are structural rather than requested:

- `canonical` is a **JSON-schema enum**, re-validated on receipt. Off-enum answers are recorded and
  dropped, never written to the seed.
- `action` is `Literal["FLAG","NULL","MAP"]` — **`DROP` and `DELETE` are not expressible.**
- `why_it_matters` is mandatory and must cite a profile statistic. A rule without evidence is an
  opinion.
- Labels the model invents that weren't in the input are ignored.

**A finding about the free tier:** *"supports structured outputs" in provider metadata means the
parameter is accepted, not that the output conforms.* The first real run returned **0 of 31 with
zero enum violations** — valid JSON using the model's own field names (`value`/`category` instead of
`raw_value`/`canonical`), so a strict reader dropped every row. Measured across free models on one
prompt: `nemotron-3-super-120b` and `gemma-4-26b` honoured it; `gpt-oss-20b` ignored it entirely.
The silent-zero failure mode is the part worth remembering.

**A truncated reply is not a malformed one.** `llm.complete` sends an explicit `max_tokens` and
raises on `finish_reason == "length"`, naming truncation. Left unchecked, a reply cut off at the
provider's undocumented default surfaces from `extract_json` as *"no JSON found in reply"*, which
reads like a prompt bug and sends the next engineer to rewrite a prompt that was fine. The default
of 4,096 is 3× the longest output either agent has ever produced (1,348 completion tokens, the
quality agent's 12 rules), and a test asserts it clears twice that.

### Evaluating the agent — `make eval`

**Read the caveat before the number.** This is a **regression harness first and an accuracy harness
second**, and it prints that on every run rather than burying it here. The golden set is
`tests/fixtures/category_golden.csv`, a frozen copy of `seeds/category_map.csv` — which *is this
agent's own output*, after a human reviewed it and overrode one row. So a score means "this prompt
still reproduces what we approved", not "this prompt is right". **A prompt that shares the model's
blind spots scores 100%.**

That said, it is the difference between changing a prompt on faith and changing it on evidence.
`make eval` runs offline in 0.5s — no key, no network, so it runs in CI. Real output, with the
`+/-` stdev columns trimmed because a replay repeats identically and they are 0 by construction:

```
  baseline  (prompt v2, google/gemma-4-26b-a4b-it:free)
    accuracy         :  96.8%   (30 of 31)
    coverage         : 100.0%   answered / asked — the silent-zero detector
    format compliance: 100.0%   parsed without the _KEY_ALIASES rescue
    enum violations  : 0.0 per run
    cost             : 921 in / 770 out tokens, 42.8s
    confidence calibration — does 'below 0.9 means review me' work?
      below 0.9      : 4/4 correct   100.0%
      0.9 and above  : 26/27 correct  96.3%
    MISS: 'DELETE ME' -> UNKNOWN, golden says TEST
```

**Coverage is the metric that earns its place**, not accuracy. It is what catches the silent zero
described above — a reply that is valid JSON, parses cleanly, violates no enum, and yields zero
usable rows. Accuracy alone reports that as 0% and tells you nothing about why.

**The one real finding so far: confidence is not a review filter.** The prompt instructs the model
to set confidence below 0.9 on anything a reasonable person could disagree about, so a human looks
there first. The sub-0.9 answers were **4/4 correct**; the single error arrived at **full
confidence**. The instruction works — it just marks debatable-but-correct values, which is not the
same as marking the wrong ones. Nothing short of scoring the split would have shown that.

**Two more limits, stated because they bound what the numbers mean:**

- **The offline tape is reconstructed, not captured.** The original run committed its output and a
  summary but never the raw reply, so `--reconstruct` rebuilds the reply from the golden CSV (the
  file's own `_PROVENANCE` header lists field by field what is a record and what is an inference).
  Offline accuracy of 30/31 is therefore close to true by construction — the miss survives only
  because the human left `HUMAN OVERRIDE: model said UNKNOWN` in the reason column. What the
  offline run genuinely exercises is the parse path, coverage, format compliance, and that the
  harness still catches the planted miss. `make eval-live` is what produces numbers about a model.
- **There is no v1 to A/B against** — the prompt arrived at v2. So the experiment is ablation
  instead, which tests the specific claims the prompt makes about itself:
  `prompts/classify_categories_ablation_no_escape_hatches.md` and `..._no_confidence.md` each remove
  exactly one element v2 says is load-bearing. **Neither has been run** — they need a key, and
  `make eval` reports them as `NOT SCORED: no recorded reply`, never as 0%, because an unrun variant
  reported as a low score would be a lie about the prompt.

The replay seam (`agents/cassette.py`) is opt-in in both directions: a replay *cannot* reach
`urlopen` rather than merely preferring the tape, and a stale `LLM_CASSETTE` in a shell cannot
quietly serve recorded answers to what was meant to be a live run. An edited prompt is a loud miss,
not a stale answer — which is the property the whole harness rests on.

---

## 3. What changes at 100× — measured, not guessed

**Vocabulary growth is the agents' whole cost story, so I measured the curve:**

| rows scanned | distinct categories | distinct descriptions |
|---:|---:|---:|
| 102 | 54 | 90 |
| 1,028 | 76 | 786 |
| 10,280 | **114** | **4,615** |

**100× the rows gave 2.1× the categories** — roughly logarithmic, about +10 per doubling.
Extrapolated to 1M rows: ~180–200 distinct categories. **Still one call.** Agent cost is effectively
flat at 100×.

Note the contrast: **descriptions grow near-linearly.** Any agent built on that column would scale
badly, which is worth knowing before someone proposes one.

**Timings today** (median of 5 steady-state runs): bronze 0.43s, silver 0.86s. Naive 100×
projection: ~43s and ~86s. **A two-minute run for a million rows. Nothing breaks.**

**What actually breaks, in order:**

1. **Silver's in-memory DataFrame.** 9 MB today → **~0.9 GB at 100×**. Survivable, but that's the
   ceiling in sight; it dies around 10–50M rows. The fix is chunked processing plus a watermark —
   and it's a *loop change, not a rewrite*, because `transform.py` is already row-independent.
2. **Gold's plain views** recompute per query. Fine for a dashboard refresh at 1M rows, annoying
   interactively. Fix: date-partitioned aggregates — which is why `ops_scorecard` already has a
   month grain, designed in and unused today.
3. **Bronze doesn't break at 100×.** Streaming read, batched insert, indexed conflict target.

**Remapping is not re-transforming.** When the category map changes, one column changes — dates,
costs and SLA decisions are untouched. Re-running the whole transform for that is the expensive
mistake. At scale: store `category_raw` in silver, load the seed into a `ref_category` table, and
the remap becomes a single set-based `UPDATE ... WHERE category IS DISTINCT FROM` — minutes on 10M
rows, no Python. Partitioning doesn't help here: categories aren't time-bound, so a remap touches
every partition.

**Incremental loads.** Watermark on `(source_file, source_row)` — the natural key, which is
**gapless and file-derived**, so it avoids the sequence-gap bug that bites `BIGSERIAL` watermarks
(values are assigned *before* commit, so a reader at `max(id)` can permanently skip a row that
committed later with a lower id).

**What I'd add, not change:** an orchestrator once there's a schedule and an SLA to miss — today
`run.py` *is* the DAG, in one screen. And a real dimensional model: at 18 buildings, 7 vendors and
14 category members these are lookup joins, not dimensions — the star they would become is
specified in [`docs/dimensional-model.md`](docs/dimensional-model.md), along with the one thing
that document found by writing it down: `dim_category` is *already* a Type 1 dimension by accident,
because silver stores the canonical rather than the raw label and the load is `TRUNCATE` + `INSERT`,
so editing the seed silently restates history and `gold.verify()` cannot see it.

**Embeddings?** Measured as the wrong tool *here*: our hard cases are 1–2 word strings where cosine
similarity is noisiest, and it wouldn't fix the closed-set problem either. Embeddings are for
*discovering* categories when you don't know the set. We know ours. Flip condition: thousands of
distinct values per delivery, or synchronous mapping with no network call.

---

## 4. The finding this pipeline exists to protect

**823 tickets claim `"Duplicate of ticket #N"`. Every pointer resolves to a real ticket ID.** That
looks like strong evidence for merging them. It isn't — resolvability only proves the generator
picked a valid number.

`uv run python -m analysis.duplicates` tests the claims against a random-pair baseline:

| signal | claimed pairs | random baseline |
|---|---:|---:|
| same building | 6.80% | 5.82% |
| same category | **1.70%** | **2.80%** |
| description similarity | **0.0306** | **0.0322** |
| identical description | 1 of 823 | — |

**Two signals land *below* chance.** But absence of evidence is a weak argument, so the analysis
goes further:

- **It reproduces the generator.** For 801 of 823, `target = child's ticket number − Uniform{1..50}`
  — χ² **41.4** against df=49 (5% critical 66.3). A rule that reads *no field of the ticket*.
- **Half the claims are impossible.** Ticket numbers don't encode time, so **414 of 823 point at a
  ticket created *later* than the "duplicate" citing it.**
- **The null is informative, not underpowered.** Minimum detectable effect is **+3.2pp**; a
  genuinely related pair scores **+76.7pp** — 24× the threshold. Measured: **+1.0pp**, p=0.230.
- **Positive control:** real same-template pairs score **82.5% building agreement, 0.91 similarity**.
  The instrument is not stuck on "no".

Merging on these claims would silently delete **8% of the dataset** by folding unrelated tickets
together — and it would go undetected, because the evidence disappears with the rows.

The analysis also found **its own failure mode**: at a 2,000-pair baseline the verdict *flips* to
"corroborated" on sampling noise. Guarded with a minimum baseline size, printed confidence
intervals, and a test.

---

## What I deliberately did not build

dbt (evaluated seriously — SQL-first, but the hard problems here are *parsing*; flip condition: a
second person writing models, or >10 models) · Airflow/Dagster (no schedule to keep) ·
LangGraph/CrewAI (one structured call each; a framework would hide the prompt, which is graded) ·
SQLAlchemy (`to_sql` can't emit `CHECK` constraints, which *are* the validation layer) · Pandera
(its default is "reject the row"; ours is the exact opposite) · materialized views · embeddings ·
per-row LLM classification (~$3 here, ~$300 at 100×, for a worse non-deterministic result) ·
incremental loading (designed above, not built — shipping logic that can't be stress-tested is
speculative complexity) · a star schema.

**Known gaps, stated rather than hidden.** In rough order of how much they would bother me:

- **The eval harness measures reproduction, not correctness.** Its golden set is the agent's own
  reviewed output, so it cannot tell you the agent is right — only that a prompt change did not move
  it. Closing that needs 70 rows classified independently of the model: about an hour, and the one
  thing that would make those numbers mean what they look like they mean.
- **The two ablation prompts have never been run.** They exist, `make eval-ablation` scores them,
  and nobody has spent the key. So "the escape hatches and the confidence instruction are
  load-bearing" is still a claim the prompt makes about itself.
- **Formatting is not enforced, by decision.** `ruff check` and `mypy` are, via `make lint` and a CI
  job. `ruff format` is not: it would reflow 20 of 44 files, because `line-length = 100` is a
  ceiling to the checker and a target to the formatter, and this code is hand-wrapped nearer 88.
- **Silver still reads the whole table into memory** — `fetchall()` into a DataFrame, ~9 MB here and
  the first thing that breaks at scale (see §3). Deliberate; the fix is a loop change, not a rewrite.
- **The derived PII rule abstains on `assigned_to`, and the hand-written list is right.** The
  `column_tags` stage types columns from their value shapes and agrees with `PII_COLUMNS` on 11 of
  13; it over-tags `building` (`'Main Office'` and `'Alex Garcia'` are the same shape) and returns
  NULL rather than FALSE on `assigned_to`, where the PII is a minority value — `'Joe (in-house)'` on
  997 rows, 1 of 7 labels. A dominance rule is a majority statistic and cannot see that. The tag
  table is a floor no new column falls through, not a replacement for the declared list.
- Entity extraction from descriptions is cut though the brief's agent (c) bullet names it;
  `assigned_to` gets no canonicalisation — and it looks like a *second* fabricated signal, since
  PestPro Services (a pest vendor) holds 1,001 tickets of which only ~84 are pest-related.

A full critical review of this repository, including the findings above and what was done about
each, is in [`docs/REVIEW.md`](docs/REVIEW.md).

---

## Layout

```
data/raw_tickets.csv          the source, unmodified
sql/schema.sql                bronze + the shared run log + per-run flag counts
sql/silver.sql                silver DDL — CHECK constraints ARE the validation layer
sql/gold.sql                  three business views, each with its denominator,
                              plus gold.pipeline_health over the run log
sql/column_tags.sql           bronze.column_tags — what landed, typed and tagged
sql/agent_runs.sql            public.agent_runs — what the agents cost
src/pipeline/bronze.py        landing: JSONB, keyed by name
src/pipeline/shapes.py        the value-shape alphabet, shared by the tagger and the profiler
src/pipeline/column_tags.py   landing-time metadata tagging, derived from shapes
src/pipeline/transform.py     ALL cleaning — pure, no database, testable without Postgres
src/pipeline/silver.py        load + the grain invariant
src/pipeline/gold.py          view application + verification
src/pipeline/run.py           the single entrypoint = the DAG
src/pipeline/agents/          profiler, two agents, OpenRouter client, prompt loader
src/pipeline/agents/evaluate.py   the eval harness — regression first, accuracy second
src/pipeline/agents/cassette.py   record/replay, so `make eval` needs no key
prompts/*.md                  the prompts, versioned and reviewable — v2 plus two ablations
src/pipeline/agents/telemetry.py  loads the committed agent artefacts into public.agent_runs
seeds/category_map.csv        70 rows: 39 code, 30 model, 1 human — decided_by is recorded;
                              4 sub-floor rows carry a countersignature the gate reads
analysis/duplicates.py        the investigation above
tests/fixtures/               the frozen golden set and the replay cassette, with a README
                              explaining exactly which parts of it are records
.github/workflows/ci.yml      three jobs; the last asserts idempotency by running twice
tests/                        692 tests
```

**692 tests pass.** `make test` runs 490 of them with no database, in 9 seconds.
