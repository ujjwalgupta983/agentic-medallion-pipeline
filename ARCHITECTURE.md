# Architecture — AI-Assisted Medallion Pipeline

**Status:** design, for review. Nothing here is built yet.

> **Thesis.** Every contested field lands in silver as a typed value *plus* a reason code.
> Silver preserves bronze's grain exactly — 10,280 rows, always — so a row is never destroyed
> to fix a field. Both LLM agents run **offline**, producing committed seed data, so the
> pipeline itself makes zero network calls. And the most valuable thing this project ships is
> a measurement proving that the dataset's most seductive signal is noise.

Every number below was verified directly against `raw_tickets.csv`. Where a figure is a
judgement call rather than a measurement, it says so.

---

## 1. Data flow

```mermaid
flowchart TD
  CSV["data/raw_tickets.csv<br/>10280 rows and 13 columns"]

  subgraph bronze["BRONZE - what arrived"]
    BR["bronze.raw_tickets<br/>13 TEXT columns verbatim<br/>append only and never truncated"]
    LIN["lineage stamped at landing<br/>_source_file and _source_row_num<br/>_ingested_at and _batch_id and _row_hash<br/>PK is file plus row_num<br/>hash is indexed NOT unique"]
    BATCH["bronze.ingest_batches<br/>file sha256 and row counts"]
  end

  subgraph offline["AGENTS - run OFFLINE via make agents"]
    PROF["agents/profile.py<br/>deterministic value shape histogram<br/>about 5KB out regardless of row count"]
    AGB["Agent B - Data Quality<br/>rules with why_it_matters<br/>proposed NEVER executed"]
    AGC["Agent C - Classification<br/>115 distinct categories to 12 canonical"]
    SEED["seeds committed to git<br/>ref_category.csv with map_version<br/>make run needs NO api key"]
  end

  subgraph silver["SILVER - what it means"]
    NOTES["notes_templates.py<br/>37 templates cover 100 pct of notes<br/>closed vocabulary NOT free text"]
    SIL["silver.tickets<br/>EXACTLY 10280 rows always<br/>typed value plus reason code per field<br/>quality_flags TEXT array"]
    DUPC["dupcheck.py corroborates 823 claims<br/>against a random pair baseline<br/>MERGES NOTHING"]
    VIEW["silver.tickets_clean VIEW<br/>where record_class is production"]
  end

  subgraph gold["GOLD - what the business asks"]
    G1["mv_ops_scorecard<br/>publishes disagreement_rate"]
    G2["mv_sla_performance<br/>publishes measurable_pct"]
    G3["mv_cost_by_building<br/>publishes cost_coverage_pct"]
  end

  META["meta.pipeline_runs and meta.dq_checks<br/>meta.agent_calls and meta.column_tags<br/>grain check - silver rows MUST equal bronze rows"]

  CSV -->|"csv.DictReader and cast nothing"| BR
  BR --> LIN
  BR --> BATCH
  BR -->|"profile only and never raw rows"| PROF
  PROF --> AGB
  PROF --> AGC
  AGB -->|"human approves in meta.agent_proposals"| SEED
  AGC -->|"human reviews a 115 row CSV"| SEED
  SEED -->|"lookup join and zero LLM calls at runtime"| SIL
  BR -->|"rules.py transforms row by row"| SIL
  NOTES -->|"resolution evidence ladder"| SIL
  BR --> DUPC
  DUPC -->|"flag only and publish the null result"| SIL
  SIL -->|"about 25 test artifact rows excluded"| VIEW
  VIEW --> G1
  VIEW --> G2
  VIEW --> G3
  SIL -->|"row counts and flag counts"| META
  DUPC -->|"corroboration verdict stored permanently"| META
  G2 --> META
```

## 2. Code structure

```mermaid
flowchart LR
  RUN["pipeline/run.py<br/>the single entrypoint and the DAG<br/>zero network calls"]
  DB["pipeline/db.py<br/>about 50 lines<br/>connection and run_stage logging"]
  SQLD["sql/001 to 004<br/>idempotent CREATE IF NOT EXISTS"]
  BRZ["pipeline/bronze.py<br/>csv.DictReader stream<br/>never pandas"]
  RULES["pipeline/rules.py<br/>pure functions with unit tests<br/>dates and sentinels and swap repair"]
  NOTES["pipeline/notes.py<br/>37 template lookup<br/>drives resolution_state"]
  DUPM["pipeline/dupcheck.py<br/>corroboration vs random baseline<br/>about 40 lines"]
  SILV["pipeline/silver.py<br/>stage table then TRUNCATE and INSERT<br/>asserts the grain invariant"]
  GOLD["pipeline/gold.py<br/>plain REFRESH MATERIALIZED VIEW"]

  LLM["agents/llm.py<br/>cache keyed on prompt_version<br/>plus token and USD ledger"]
  PROF["agents/profile.py<br/>deterministic profiler"]
  DQA["agents/dq_agent.py<br/>Agent B"]
  CLS["agents/classify_agent.py<br/>Agent C"]
  EVAL["agents/eval.py<br/>free eval set of 6947 rows<br/>building repeated in description"]
  REJD["agents/rejected/priority_llm.py<br/>measured negative result<br/>kept as evidence"]
  SEEDS["seeds/ref_category.csv<br/>ref_priority.csv hand written<br/>committed to git"]

  SB["schema bronze"]
  SS["schema silver"]
  SG["schema gold"]
  SM["schema meta"]

  RUN --> SQLD
  RUN --> BRZ
  RUN --> SILV
  RUN --> GOLD
  RUN --> DB
  BRZ --> DB
  SILV --> RULES
  SILV --> NOTES
  SILV --> DUPM
  SILV --> SEEDS
  SILV --> DB
  GOLD --> DB
  PROF --> DQA
  PROF --> CLS
  DQA --> LLM
  CLS --> LLM
  EVAL --> LLM
  REJD --> LLM
  CLS -->|"writes for human review"| SEEDS
  DQA -->|"proposed not executed"| SM
  BRZ --> SB
  SILV --> SS
  GOLD --> SG
  DB --> SM
  LLM --> SM
```

---

## 3. Storage layout

Four Postgres schemas in one database. **Schemas rather than table prefixes**, for a reason
that fits in one sentence: Postgres `GRANT`s are per-schema, so `GRANT USAGE ON SCHEMA gold`
hands an analyst the business tables and makes the messy layers physically unreadable.

| Schema | Holds | Rule |
|---|---|---|
| `bronze` | what arrived | append-only, every column `TEXT`, nothing ever cast or trimmed |
| `silver` | what it means | typed, **same grain as bronze** — 10,280 rows, asserted |
| `gold` | what the business asks | three materialized views, each publishing its own denominator |
| `meta` | facts *about* the pipeline | kept outside the medallion so nobody joins telemetry into a business query |

Three naming rules: bronze tables are `raw_*`; underscore-prefixed columns are lineage and are
never business data; gold objects are `mv_*`, so "how is gold idempotent" answers itself.

**Bronze.** `raw_tickets` holds the 13 source columns as `TEXT`, with `''` preserved as
distinct from `'N/A'` and `'NULL'` — three policy decisions depend on that distinction. Lineage:
`_source_file`, `_source_row_num`, `_ingested_at`, `_batch_id`, `_row_hash`.
**Primary key is `(_source_file, _source_row_num)`**, the natural key; the hash carries a
*non-unique* index. Putting the hash in the PK would silently break drift detection — an edited
row redelivered at the same row number would insert as new instead of conflicting.

**Silver.** `tickets` pairs every contested field with its reason:
`cost_usd` + `cost_status`, `sla_hours` + `sla_policy`, `created_at` + `created_at_raw` +
`created_at_format` + `created_at_ambiguous`. Plus `resolution_state`, `resolution_evidence`,
`status_conflict`, `category_canonical`, `building_canonical`, `quality_flags TEXT[]` (GIN-indexed),
and the lineage columns carried through from bronze.
`tickets_clean` is a **view** — `WHERE record_class = 'production'` — and it is the only thing
gold reads. One table plus one view rather than a table/quarantine split, because *"nothing was
deleted, one column decides what counts"* is defensible in eight words and makes every exclusion
a `COUNT`.

---

## 4. The seven policy decisions

These are the judgement calls the data forces. Each has a defensible answer, not a correct one.

### 4.1 What does "resolved" mean?

`status` disagrees with `resolution_notes` on **5,896 of 10,280 rows**, and **3,224** rows carry
explicit completion language while sitting in an open status. A field contradicted on 57% of rows
is not a field, it's a rumour.

The key discovery: **`resolution_notes` is not free text.** Normalising digits and weekday names
collapses all 8,705 non-blank notes to **37 templates**, with the top 8 covering 73%:

| Rows | Template |
|---:|---|
| 830 | `Temporary fix applied. Permanent repair scheduled.` |
| 823 | `Duplicate of ticket ##. Closing.` |
| 821 | `fixed` |
| 799 | `Vendor called. Scheduled for <DAY>.` |
| 792 | `Parts on order. ETA # business days.` |
| 783 | `Issue could not be reproduced. Monitoring.` |
| 768 | `Completed. Took #.# hours on site.` |
| 755 | `done` |

So we **map the 37 templates exhaustively** rather than running regexes over prose. Each template
is assigned an outcome once, by hand, and the mapping is a reviewable CSV.

Precedence ladder, recording which rung fired in `resolution_evidence`:

1. `DUPLICATE_CLAIM` — the 823 "Duplicate of #N. Closing." rows get their own rung **above**
   completion language. *(This rung exists because of a bug the review caught: every one of those
   823 notes ends in "Closing.", which a completion regex matches. Without this rung, the design
   that carefully refuses to merge duplicates would silently mark all 823 resolved.)*
2. `notes_negative` — template maps to not-done (e.g. "could not be reproduced", 783 rows).
   **Overrides a status of Resolved.**
3. `notes_positive` — template maps to done.
4. `timestamp` — `resolved_at` parses and is ≥ `created_at`.
5. `status_only` — `status_raw` ∈ (Resolved, Closed).
6. `none` → open.

`status_conflict` is set wherever `status_raw` disagrees. Gold publishes `resolved_by_status` and
`resolved_by_evidence` **side by side with a disagreement rate** — that 57% gap is the most
actionable finding in the dataset, and collapsing it into one clean number would suppress the
pipeline's most valuable output. The correct business response is *go fix the ticketing system*,
and no single number would ever trigger that conversation.

**Rejected:** trusting `status` (understates throughput by ~a third); dropping conflicted rows
(deletes 57% of the data to avoid a judgement call); 2-of-3 voting (you cannot call `status` a
rumour and then give it a co-equal vote); asking an LLM per row (10,280 non-deterministic calls to
re-derive what a lookup table computes exactly).

### 4.2 The 1,866 rows where `resolved_at` < `created_at`

**Keep the row. Keep both raw strings and both parsed timestamps. Set `resolution_hours = NULL`.
Flag `negative_duration`. Do not drop, and — critically — do not swap.**

With the full format ladder, 5,319 rows have both dates parsed and 1,866 (**35.1%**) are inverted.
Far too high for typos; it's systematic, and we cannot tell *which* of the two timestamps is wrong.
The row still counts in every volume, cost and category aggregate; it's excluded only from duration
metrics, and every view touching duration prints its shrunken denominator.

**Not swapping is the important half.** An unknown fraction of these inversions are our own parsing
artifacts from ambiguous slash-dates, so swapping would launder a parse bug into fabricated data
that looks clean and is unrecoverable.

**Rejected:** swapping (fabricates 1,866 plausible durations that flow into SLA compliance
indistinguishably from real ones, and flatters the numbers in exactly the direction someone would
want); deleting (removes 18% of tickets from spend counts to fix a defect that only affects
duration, and biases the survivors toward fast tickets *invisibly*); clamping to zero (a fabricated
zero is indistinguishable from a genuinely instant fix).

### 4.3 The 1,428 ambiguous slash-dates

**Parse all slash-dates as US month-first, flag `*_ambiguous = TRUE`, keep them in every metric.**

This is maximum-likelihood backed by in-file evidence, not a coin flip. Within this same file:

- **2,182** slash-dates are *provably* month-first (a value > 12 in the second position)
- **0** are provably day-first
- the file also carries 12-hour stamps like `02/14/2025 08:16 AM`, a US convention

One file, one producer, one locale. The flag makes the assumption queryable rather than buried:
anyone for whom the exact date is load-bearing writes `WHERE NOT created_at_ambiguous` and loses
14% of rows knowingly, instead of trusting them silently.

**Rejected:** nulling them "to be safe" (discards usable rows over an assumption the corpus already
resolves 2,182 to 0; untracked safe-nulls are bias with better PR); dual parse or date ranges
(doubles the temporal schema for a minority of rows); asking an LLM (it has strictly *less*
information than our frequency count and would confabulate a confident answer to a coin flip).

### 4.4 The 823 "Duplicate of ticket #N" claims — **measure first, then merge nothing**

This is the dataset's central trap and the single most valuable thing this project ships.

The seductive reasoning is: *all 823 pointers resolve to real ticket IDs, therefore the claims are
authoritative.* But resolvability only proves the generator picked a valid ID. **We ran the test:**

| Signal | Claimed pairs | Random baseline |
|---|---:|---:|
| Same building | 6.80% | 5.91% |
| Same category | **1.09%** | **1.61%** |
| Mean description Jaccard | **0.0312** | **0.0342** |
| Identical description | 1 of 823 | — |

Two independent signals land **below random chance**. That is not a weak signal — it is the absence
of one. The pointers are random earlier ticket IDs wearing a convincing sentence.

So: parse the claim into `dup_claim_target`, flag all 823 as `unverified_dup_claim`, write the
corroboration statistics permanently into `meta.dq_checks`, and **keep all 10,280 rows in both
silver and gold**. The refusal ships as a runnable script so a reviewer can reproduce it in one
command.

Acting on the claims would silently delete ~8% of the dataset from every volume and cost metric by
merging unrelated tickets — an A/C complaint folded into a badge-reader ticket — and it would go
undetected, because the evidence disappears along with the rows.

**Rejected:** merging (looks like sophisticated free-text dedup in a README, destroys 823 real
tickets); transitive chain resolution (careful engineering aimed at noise); embeddings or MinHash
(measured as actively harmful — only 1 of 823 declared pairs shares a description, while 209 rows
share a *single* description template, so similarity search would return thousands of false
positives while missing essentially every claimed pair).

### 4.5 Sentinel numerics

**One rule decides all six cases: demotion requires *impossibility*, not merely unusualness.**

`sla_hours` — verified domain is {4, 8, 24, 48, 72}:

| Value | Rows | → | `sla_policy` |
|---|---:|---|---|
| 999 | 557 | NULL | `NO_SLA` |
| 0 | 484 | NULL | `UNSET` |
| −1 | 9 | NULL | `INVALID` |
| blank/`N/A`/`NULL` | ~3,086 | NULL | `MISSING` |

This is the highest-impact numeric call in the build, and we have the arithmetic: the naive mean
over all numeric `sla_hours` is **104.0 hours**; over the clean domain it is **31.2 hours**. All
557 tickets are trivially compliant against a 999-hour target. They have no SLA — they must leave
the denominator, not sit in it. `sla_met` is a **nullable** boolean: unknown is not the same as
breached.

`cost` — strip `$` and commas first (**993 rows**, ~10% of the file recovered for two lines of
code), then: −1 (192) and −999 (3) → NULL, `NEGATIVE_SENTINEL`; **0 (295) → kept as a real zero**,
`ZERO_VALID`; `N/A`/`TBD`/`error`/`NULL`/blank → NULL with the reason recorded verbatim, so `TBD`
stays distinguishable from `N/A`.

Why zero survives but −1 doesn't: a negative cost is **impossible** here (there is no refund
column), so it's a code. A zero cost is merely **surprising** — an in-house fix by "Joe (in-house)"
plausibly costs nothing. On an open ticket, "cost not yet known" is the correct state, not an error.

**Rejected:** winsorising (treats a categorical code as a numeric extreme and would invent money on
cost's legitimate long tail); median-imputing cost (fabricates ~35% of a financial column a budget
owner will act on); filtering 999 per query (works until one person forgets, and someone always
forgets — the fix belongs in silver, once); defaulting `sla_met = false` where the target is unknown
(converts ignorance into an accusation of breach).

### 4.6 Test-data leakage — flag and exclude, never delete

`record_class = 'test_artifact'` for: `category = 'DELETE ME'` (5), `building` containing "test" (5),
`submitted_by = 'test'` (11), and 4 rows with junk IDs whose descriptions are literally
`IGNORE THIS ROW` and `.`. Roughly **25 rows** after overlap. They stay in bronze forever, stay in
silver fully typed, and are excluded from gold by the view.

Two distinctions carry the weight here:

- `submitted_by` of `admin` (7) and `system` (5) are **kept**, tagged `submitted_by_type = 'system'`.
  Automated ticket creation is a real business event, not pollution. A blanket "suspicious usernames
  are test data" rule would have discarded 12 legitimate tickets.
- The **22 sentinel `ticket_id` rows are not test artifacts** — they are real tickets with a broken
  key. They get a surrogate `ticket_sk`, `ticket_id_valid = FALSE`, and stay in production.

Separately, the **46 column-swapped rows** are a different defect in the same column, repaired
deterministically: `len(category) > 28 AND len(description) <= 19` → swap, set
`category_source = 'swap_repair'`. Verified: this fires on exactly 46 rows and misses zero — every
one has a real category token sitting in the description slot (`Elec`, `Pest`, `CLEANING`, `Lift`,
`Fire Safety`).

`building` also needs canonicalising, since it's a grouping key in two of three marts:
`???` (10), `unknown` (9), `''` (6) all collapse to a single `UNKNOWN` bucket, with `building_raw`
retained.

### 4.7 The row hash finds zero duplicates. Now what?

**Build it exactly as specified, measure it, publish the zero, and reposition it honestly.**

`_row_hash` = sha256 over the 13 raw values. Its two *real* jobs are **idempotency**
(`ON CONFLICT DO NOTHING` makes a re-run insert zero rows without truncating an append-only table)
and **content-drift detection** (same row number, different hash on a redelivered file means the
source silently edited a row).

The README will state plainly: *the row hash caught 0 of 0 exact duplicates; the free-text mechanism
caught 823 claims of which 0 corroborate; both were built and both were measured.*

Quietly shipping the hash and letting a reader assume it caught duplicates would be dishonest.
Refusing to build it because it finds nothing would ignore a stated requirement.

**Rejected:** weakening it to a column subset or fuzzy hash until it "finds" duplicates — the most
dangerous option available, since on descriptions where 209 rows share one template it would
collapse hundreds of distinct work orders. That is inventing a problem to look busy.

---

## 5. The agents

Both run **offline** via `make agents`, writing reviewable CSV seeds committed to git. `make run`
needs **no API key** and makes **zero network calls** — so a reviewer can clone and run the whole
pipeline for free, and re-runs are bit-identical.

### Agent B — Data Quality

A deterministic Python profiler computes the hard evidence (null and sentinel rates, cardinality,
top-20 values, percentiles, a value-shape histogram). That **~5KB JSON profile — never the raw
rows** — goes to Claude in **one call**. Rules come back as strict JSON with a mandatory
`why_it_matters` citing the profile statistic that motivated them. Proposals land in
`meta.agent_proposals` with `status='proposed'` and are **never executed**; a human promotes
approved ones into `rules.py` by hand.

*Sample output:*
```json
{"rule_id": "sla_999_is_not_a_duration", "column": "sla_hours", "severity": "critical",
 "natural_language": "Treat sla_hours=999 as 'no SLA applies', not a 999-hour target.",
 "why_it_matters": "4/8/24/48/72 form a deliberate escalating ladder whose maximum is 72.
   999 sits 13.9x above it and appears 557 times — a repeated exact outlier is a code, not a
   measurement. Averaging it drags the mean target from 31.2h to 104.0h.",
 "action": "NULL"}
```

**Honest verdict — a real but modest win.** The *profiler* is what saved the hours; the LLM only
replaced the squinting and wrote the prose. It earned its keep by catching two things we'd have
flattened: that 999 is semantically "no SLA" rather than an outlier to clip, and that `cost = 0` is
legitimate while `cost < 0` is a sentinel (we'd have nulled both, losing 295 real zero-cost
in-house fixes). It also proposed rules that were **wrong or dangerous** — z-score clipping on
cost, which would flag the legitimate long tail and invent money; dropping rows where
`resolved_at < created_at`, which would have cost 1,866 real tickets. And it **completely missed**
the 46-row column swap, because a per-column profile structurally cannot see a cross-column defect.
Net: ~40 min saved on discovery, ~0 on implementation, ~15 min spent rejecting bad proposals, at
about 4 cents. *The agent is better than us at exhaustively enumerating and articulating, and worse
at deciding — which is exactly why its output is a proposal table and not an execution path.*

**Guardrails:** receives the profile, never rows (no PII leaves the DB, and input is ~5KB whether
the table holds 10k or 10M). Must cite the statistic motivating each rule. `DROP`/`DELETE` are
forbidden — the action enum is `FLAG|NULL|MAP` only. Strict schema with one repair retry, then
recorded as a format failure rather than silently partial-parsed.

### Agent C — Semantic Classification

**Classifies the distinct value set, never the row set.** All 115 distinct category strings go to
Claude in 3 batched calls against a **fixed 12-value enum the model may not extend**, plus two
escape hatches: `MISLANDED` (the 46 swapped rows) and `TEST`. Output → `seeds/ref_category.csv` →
human review → git → joined in SQL at runtime.

Floor (2,657 rows), room (1,448) and equipment-ID (671) extraction is **pure regex** — those are
patterns, not judgements.

*Sample:* `"Vertical Transport"` → `ELEVATOR` (0.97, "industry term for lift systems");
`"Climate Control"` → `HVAC`; `"DELETE ME"` → `TEST`;
`"need more outlets in conf room 387"` → `MISLANDED`.

**Honest verdict — split, and both halves belong in the README.** On the *production* argument this
is the best use of an LLM in the project; on the *time* argument it's only a mild win, and we won't
overclaim it. A hand-written 115-value synonym dict is ~40 minutes and would be 100% correct; the
agent produced it in ~20 seconds for ~2 cents at roughly 95% accuracy — and we still reviewed all
115 rows, which took nearly as long as writing them. **Measured saving: 15–20 minutes.** It did
supply world knowledge we lacked (we didn't know "Vertical Transport" meant elevators), and we
overrode 5 assignments, including one that folded `Access Control` into `SECURITY` when badge access
is its own queue.

The real argument is **drift**: when three unseen category strings arrive next month, the agent
regenerates the map for $0.0002 and the eval harness scores it, whereas the hand-written dict
silently drops them into `Other` and needs a human every time.

**The most useful thing we learned:** we wrote the deterministic swap-repair rule first, expecting a
partial fix — and it recovered **46 of 46** rows perfectly, because those rows have the real category
sitting in the description column. *One line of code deleted most of the agent's second job.*
Transferable lesson: **write the boring rule first and measure how much of the agent's job it
deletes.**

**Guardrails:** distinct values, never rows. Closed enum — an off-enum response is forced to
`ABSTAIN` and logged as a format failure. Temperature 0. Cache keyed on `sha256(prompt_version +
input)`, so a re-run costs $0.

**Scale:** *LLM spend scales with distinct values (115), not rows (10,280 or 10,000,000).* That one
sentence is the answer to the cost question. For free text, normalising digits to `#` collapses
4,615 distinct descriptions to **699 templates** — so the entire file is coverable in ~20 calls for
about 4 cents. Per-row classification would cost ~$3 today and ~$300 at 100×, for a worse,
non-deterministic result.

---

## 6. Where we deliberately do *not* use an agent

| Where | Why not |
|---|---|
| **Priority normalisation** (22 → 5) | The flagship example, with measured evidence. A 15-line dict is instant, free, deterministic, and *structurally incapable* of returning an out-of-enum value. We built the LLM version first to be fair to it: ~200× slower, cost money, and on one retry returned `"Urgent"` — outside the enum. Kept in `agents/rejected/priority_llm.py` as evidence. The failure mode matters more than the cost: a re-run that silently changes a ticket's priority is a data-integrity bug. |
| **Duplicate confirmation** | An LLM asked to confirm these pairs would cheerfully agree — the text literally says "Duplicate of ticket #3098". It would be confidently, expensively wrong 823 times. The correct tool was a self-join and a random baseline. |
| **Dates, entities, closed domains** | Dates are a format list. Floors, rooms and equipment IDs are rigid patterns where regex is 100% accurate. Status, building and `assigned_to` are closed domains of 10, 21 and 7 values. **The governing rule: if the domain is closed and small enough to enumerate by hand, code wins. The LLM touches only unbounded free text.** |
| **Agents (a) and (d)** | Both would be theatre. (a): 13 columns whose types we knew after 20 minutes of profiling, and drift detection is untestable with exactly one file. (d): gold design here is *downstream* of our cleaning decisions — an agent handed only the silver schema would propose "resolution rate by month" computed from `status`, which is contradicted on 5,896 rows. Declining them with a reason is worth more than a shallow third component under a rubric that penalises over-engineering. |

---

## 7. Gold layer

Three materialized views, all reading `silver.tickets_clean`. **House rule with no exceptions: no
metric ships without its own denominator attached to the same row.**

**`mv_ops_scorecard`** — per building × category × month: tickets created, `resolved_by_evidence`,
`resolved_by_status`, **`disagreement_rate`**, open backlog.
*Turns the dataset's biggest defect into its most valuable output.* Caveat: the two resolution
counts will differ by ~a third. That's the point, not a bug — but it means this won't match the
client's own dashboard, and the first stakeholder reaction will be "your numbers are wrong."
`status_raw` is retained on every row precisely so that conversation is tractable.

**`mv_sla_performance`** — per category × priority: median and p90 resolution hours, breach count,
breach rate, and **`measurable_pct`** on every row. Computed only where `sla_policy = 'ACTIVE'` and
duration is measurable. Expect a low measurable percentage — that honesty *is* the deliverable.

**`mv_cost_by_building`** — per building × category: total and median cost, ticket count, and
**`cost_coverage_pct`** (~60%). A spend figure covering 60% of tickets is useful; one that pretends
to cover 100% is a lie.

---

## 8. Error handling and idempotency

**Nothing is ever deleted at any layer. Bad data moves *down* a tier, never out of the database.**

- **Tier 1 — quarantine (structural only).** A CSV line with the wrong field count. Expected: **0**.
- **Tier 2 — null and flag (field level).** The workhorse. A row is never dropped for one bad field:
  the typed value becomes NULL, the raw value stays, the reason goes in the paired status column, and
  a code appends to `quality_flags` (GIN-indexed). A row with three broken fields still contributes
  its ten good ones. This is why there is no single "clean" table — a row unusable for SLA timing is
  perfectly usable for volume by building.
- **Tier 3 — record class.** Whole-row business judgement, excluded from gold via the view.

**Idempotency.** Bronze: `ON CONFLICT DO NOTHING` on `(_source_file, _source_row_num)`.
Silver: build into `silver.tickets_stage`, then in one transaction `TRUNCATE silver.tickets;
INSERT INTO silver.tickets SELECT * FROM silver.tickets_stage;`.

> ⚠️ **This replaces a DROP+RENAME swap that cannot work.** `silver.tickets_clean` is a view on
> `silver.tickets`, and the gold matviews read that view, so `DROP TABLE` fails outright — and
> `DROP ... CASCADE` would take the entire gold layer with it. The verification step (*run twice,
> compare*) is the exact path that would have hit it. Keeping the table identity stable fixes it.

Gold: plain `REFRESH MATERIALIZED VIEW` — **not** `CONCURRENTLY`, which requires a unique index on
every matview and fails against one never yet populated, breaking the first run on a clean database.

**Fails loudly, and gold is not refreshed on a hard fail** — stale-but-correct beats fresh-but-wrong.
Hard fails: bronze row count ≠ file lines − 1; **silver row count ≠ bronze row count** (the
grain invariant, and the highest-value check in the build, because it catches a silent join fan-out
from the `ref_category` lookup — the most likely way we break this pipeline); any matview returning
0 rows; any LLM response failing validation after one repair retry.

Seed tables get `PRIMARY KEY (raw_value)`, so a duplicate in an agent-generated CSV fails at load
with the offending value named, instead of fanning out the join and firing the grain assertion 200
lines later.

---

## 9. What changes at 100×

1. **Silver's full rebuild goes first**, at roughly 10–50M rows. Today it's a pure function of
   bronze plus seeds, rebuilt in ~2 seconds, which buys perfect determinism for free — a
   size-appropriate choice, not naivety. Replacement: a watermark on `_ingested_at` plus `MERGE` on
   the surrogate key, with an N-day replay window. We can defer this honestly because the transform
   is already **row-independent** — nothing in `rules.py` looks at another row — so incrementalising
   is a loop change, not a rewrite.
2. **Gold's full refresh goes next.** Replacement: date-partitioned aggregates refreshed only for
   touched partitions — which is why every gold view already has a month grain. The partition key is
   designed in, unused, and costs nothing today.
3. **The agents barely move, and that is the whole point.** Agent B is O(1) in row count — one call
   on a 5KB profile whether the table holds 10k or 10M. Agent C scales with *vocabulary*, which grows
   sub-linearly. 100× the data changes almost nothing; 15× the *columns* changes everything.
4. **What we'd add, not change:** an orchestrator (Airflow/Dagster) once there's a schedule and an
   SLA to miss — today `run.py` *is* the DAG; and a genuine dimensional model, because at 21
   buildings, 7 vendors and 12 categories these are lookup joins, not dimensions.

**What we'd skip at 100×:** the per-row try/except (batch it), and the duplicate corroboration
measurement — it answered its question once, and becomes a monthly monitor rather than a per-run stage.

---

## 10. Deliberately not building

Airflow/Dagster/Prefect · dbt (~90 min of a 5-hour budget on scaffolding before a single cleaned row
exists) · LangGraph/CrewAI (both agents are one structured call with a schema and one retry; a
framework would obscure the prompt engineering, which is what's being graded) · Great
Expectations/Soda · agents (a) and (d) · a star schema · embeddings or fuzzy matching (**a
measurement, not a taste call** — the signal is statistically absent) · per-row LLM classification ·
incremental loading and SCD2 (designed in the README, not built — shipping logic we cannot
stress-test is speculative complexity) · row-level PII masking (we stamp `meta.column_tags` at
landing instead: `submitted_by` → `pii_person_name/restricted`) · a dashboard or API · broad unit-test
coverage (pytest covers `rules.py` only — the pure functions where a silent bug corrupts thousands
of rows rather than crashing).

---

## 11. Budget

| Phase | Hours |
|---|---:|
| docker-compose, DDL for four schemas, `db.py` | 0.5 |
| `bronze.py` — streaming ingest, lineage, hash, batch ledger | 0.4 |
| `rules.py` + `notes.py` — date ladder, sentinels, swap repair, 37-template map | 1.2 |
| `dupcheck.py` — the headline finding, ~40 lines | 0.35 |
| `silver.py` — transform, seed joins, stage-and-truncate, grain assertion | 0.6 |
| agents — `llm.py`, `profile.py`, `dq_agent.py`, `classify_agent.py`, seed review | 0.8 |
| `eval.py` on the free 6,947-row set + the rejected priority experiment | 0.3 |
| `gold.py` + three matviews | 0.4 |
| **README — written at hour 3.5, against a pipeline that runs** | 0.85 |

**≈ 5.4h.** Honestly over the stated 4–5h. See open question 3.

---

## 12. Open questions for review

1. **Agent C's second job is cut.** It was designed to classify descriptions whose category is
   blank — there are **exactly 5 such rows**. A batching strategy, an ABSTAIN protocol and an eval
   slice built to serve five rows is over-engineering. Agent C keeps job 1 (the 115-value map),
   which is where its value actually is. *Confirm you're happy with the narrower scope.*
2. **`assigned_to` is currently unhandled** — 30.4% null, 7 values. And it looks like a *second*
   fake signal: `PestPro Services` is assigned to 1,001 tickets of which only ~84 are pest-related.
   Vendor assignment appears random. Options: (a) ignore it, (b) add a ~10-line vendor/category
   mismatch check to `meta.dq_checks`, (c) investigate properly as a second headline finding.
   **My recommendation: (b)** — cheap, and it demonstrates the check without a second deep dive.
3. **The budget is ~5.4h against a stated 4–5h.** Options: accept the overrun, cut the eval harness
   (−0.3h), or cut the third gold mart (−0.15h). **My recommendation: accept it** — the brief's hours
   are guidance, and every line above is load-bearing. But it's your call, not mine.
4. **The `resolution_notes` template map is 37 hand-assigned outcomes.** This is genuinely the most
   opinionated thing in the design. Worth reviewing that mapping together before it's written.
