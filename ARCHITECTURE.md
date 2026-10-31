# Architecture

Three layers, one cleaning file, two agents. Every number below was measured against
`raw_tickets.csv`, not estimated.

---

## 1. How to run it

```bash
docker compose up -d     # Postgres
make run                 # bronze -> silver -> gold, about 5 seconds
make test                # unit tests on the cleaning rules
make agents              # optional: re-runs the two LLM agents, needs an API key
```

`make run` makes **no network calls and needs no API key**. The agents run separately and write
files that are committed to git, so anyone can clone this and get identical results for free.

---

## 2. The picture

```mermaid
flowchart TD
  CSV["raw_tickets.csv<br/>10280 rows and 13 columns"]
  BRONZE["bronze.raw_tickets<br/>all text and append only<br/>plus 4 lineage columns"]
  TRANSFORM["transform.py<br/>pure functions and no database<br/>dates and sentinels and notes"]
  SILVER["silver.tickets<br/>10280 rows always<br/>17 typed columns and quality_flags"]
  DUP["analysis/duplicates.py<br/>tests all 823 duplicate claims<br/>they corroborate below random chance"]
  G1["gold.ops_scorecard<br/>publishes disagreement_rate"]
  G2["gold.sla_performance<br/>publishes measurable_pct"]
  G3["gold.cost_by_building<br/>publishes cost_coverage_pct"]
  LOG["public.pipeline_runs<br/>one row per stage per run"]

  subgraph agents["AGENTS - run offline so the pipeline needs no api key"]
    A1["Agent 1 data quality<br/>5KB profile in and rules out"]
    A2["Agent 2 classification<br/>115 category strings to 12"]
    FILES["reviewed output committed to git<br/>category_map.csv and dq_rules.json"]
  end

  CSV -->|"nothing cast and nothing trimmed"| BRONZE
  BRONZE --> TRANSFORM
  TRANSFORM -->|"bad field is blanked and flagged<br/>the row always survives"| SILVER
  BRONZE -->|"profile only and never raw rows"| A1
  BRONZE -->|"distinct values only"| A2
  A1 -->|"proposed and never executed"| FILES
  A2 --> FILES
  FILES -->|"category map read as a dict"| TRANSFORM
  BRONZE --> DUP
  DUP -->|"verdict is one flag and zero merges"| SILVER
  SILVER -->|"where not is_test_row"| G1
  SILVER --> G2
  SILVER --> G3
  SILVER --> LOG
```

### The six ideas behind it

1. **Three layers.** Bronze = what arrived. Silver = what it means. Gold = what the business asks.
2. **Bronze is append-only text.** Nothing parsed, nothing trimmed, so `''` stays distinct from
   `'N/A'`. Re-running inserts nothing.
3. **Silver keeps every row.** A bad field is blanked and named in `quality_flags`; the row
   survives. Silver row count must equal bronze row count — asserted on every run.
4. **`is_resolved` comes from the notes, not the status.** They disagree on 43.8% of rows.
5. **Every gold view publishes its own denominator.** A number never appears without the share of
   tickets it actually covers.
6. **Agents run offline and write files that git reviews.** The pipeline never calls an API.

That's the whole design. Everything below is detail.

---

## 3. What's broken, and what we do about it

| # | Problem | Rows | What we do | Why |
|---|---|---:|---|---|
| 1 | Dates in 7 formats, plus raw Unix epochs | 501 epochs in `created_at` | Explicit format list + epoch branch. Garbage → NULL + `date_unparseable` | Parses 10,250 of 10,280. The 4 unparsed values are `00/00/0000`, `TBD`, `asap`, `not a date` — genuinely not dates |
| 2 | **The pandas version trap** | all | Pin Python 3.12 + pandas ≥2.2 with `uv`, **and assert ≥10,200 parsed** | On the installed pandas 1.3.3, `format='mixed'` parses **0 of 10,280 and raises nothing**. A pin states intent; the assertion enforces it |
| 3 | `resolved_at` earlier than `created_at` | 1,866 of 5,319 (35.1%) | Keep the row and both timestamps, NULL the duration, flag `negative_duration`. **Never swap** | 35% is far too high for typos. Some are our own parse artifacts — swapping would launder a parse bug into data that looks clean |
| 4 | Slash-dates where both parts ≤ 12 | 957 in `created_at` (1,428 both cols) | Parse month-first, flag `date_ambiguous`, keep them | Not a coin flip: 1,450 are *provably* month-first and **zero** provably day-first, and the file carries AM/PM stamps |
| 5 | `status` contradicted by the notes | 4,505 (43.8%) | Keep raw `status` **and** derive `is_resolved` from notes. Publish both in gold | A field wrong on 44% of rows is a rumour. The gap is the most actionable finding here |
| 6 | `"Duplicate of ticket #N"` claims | 823 | **Flag, merge nothing.** Ship `analysis/duplicates.py` | They corroborate *below* random chance — see §4 |
| 7 | `sla_hours` = 999 / 0 / −1 | 557 / 484 / 9 | All → NULL + `sla_sentinel`. `CHECK sla_hours IN (4,8,24,48,72)` | Naive mean is 104.0h vs a clean 31.2h. All 557 are trivially "compliant" against a 999-hour target |
| 8 | `cost` with `$`, negatives, zeros | 993 / 195 / 295 | Strip `$` and commas, NULL negatives, **keep 0**. `CHECK cost_usd >= 0` | Negative cost is *impossible* here, so it's a code. Zero cost is merely *surprising* — an in-house fix |
| 9 | 115 category variants for ~12 concepts | 115 | Agent 2 writes a reviewed map | No rule tells you `Vertical Transport` means elevators |
| 10 | A whole description in the `category` column | 46 | `len(category) > 28 AND len(description) <= 19` → swap | Fires on exactly 46, misses zero. Written *before* calling the agent |
| 11 | 22 priority variants for 5 concepts | 22 | **A Python dict. No LLM.** | Instant, free, deterministic, and structurally unable to return an out-of-enum value |
| 12 | Test rows: `DELETE ME`, `test building` | ~21 | `is_test_row = TRUE`, excluded by gold, never deleted | Every exclusion stays a `COUNT` |

**Silver is 17 columns.** One `quality_flags` column carries the reasons, using a closed vocabulary
of 8 names.

---

## 4. The four decisions someone will argue with

### The 823 duplicates are fake, and we prove it

Every one of the 823 `"Duplicate of ticket #N"` pointers resolves to a real ticket ID. That looks
like strong evidence. It isn't — resolvability only proves the generator picked a valid number.

We tested the claimed pairs against random pairs:

| Signal | Claimed pairs | Random baseline |
|---|---:|---:|
| Same building | 6.80% | 5.91% |
| Same category | **1.09%** | **1.61%** |
| Description similarity | **0.0312** | **0.0342** |
| Identical description | 1 of 823 | — |

Two independent signals land **below chance**. That's not a weak signal — it's the absence of one.
Merging them would silently delete ~8% of the dataset by folding an A/C complaint into a
badge-reader ticket. So we flag and merge nothing.

*Rejected: embeddings or fuzzy matching.* Not a taste call — a measurement. Only 1 of 823 pairs
shares a description, while 209 unrelated rows share a single description template, so similarity
search would return thousands of false positives and miss essentially every claimed pair.

### "Resolved" means what the notes say, not what the status says

`resolution_notes` turned out **not to be free text** — it collapses to 37 templates covering 100%
of rows. So three ordered regexes classify all 8,705 non-blank notes with **zero fallthrough**:
823 duplicate, 3,204 not-done, 4,678 done.

**Order is load-bearing.** Every one of the 823 duplicate notes ends in `"Closing."` — so if the
duplicate rung isn't first, all 823 get marked resolved.

Gold publishes `resolved_by_status` and `resolved_by_evidence` side by side with a disagreement
rate. Collapsing them into one clean number would suppress the finding. The right business response
is *go fix the ticketing system*, and no single number triggers that conversation.

### Impossible durations are flagged, never repaired

1,866 rows resolve before they were created. We can't tell *which* timestamp is wrong, so we blank
the derived duration and keep both raw facts. Swapping would fabricate 1,866 plausible durations
that flow into SLA compliance indistinguishably from real ones — and flatter the numbers in exactly
the direction someone would want.

### The row hash finds zero duplicates, and we say so

The brief asks for a row hash for dedup tracking. There are **no** duplicate rows or IDs, so it
finds nothing. We build it anyway — it does real work for idempotency and content-drift detection —
and the README states plainly that it caught zero. Quietly shipping it and letting a reader assume
otherwise would be dishonest; refusing to build it would ignore a requirement.

---

## 5. The two agents

Both share one shape: **send Claude a summary or the distinct values — never the rows — against a
fixed list it may not extend, and the output is a file a human reads before it's used.** Both run
offline via `make agents` on `claude-opus-5`, using `client.messages.parse()` with a Pydantic model
so the reply is schema-validated before it can reach the pipeline. Output is committed to git, so
git *is* the cache and the diff *is* the approval gate.

> Note: `temperature`, `top_p` and `top_k` were **removed** on Claude Opus 5 and return a 400.
> Determinism comes from `output_config={"effort": "low"}` and a tight prompt, not a sampling knob —
> and the committed CSV means a re-run is a file read, not a model call, so run-to-run drift is
> structurally impossible at pipeline time.

### Agent 1 — Data Quality

Input is a ~5KB deterministic profile (null rates, cardinality, top values, percentiles, a
value-shape histogram) built by ~25 lines of pandas. **Never raw rows** — so no PII leaves the
database, and the payload is the same size at 10,280 rows or 10 million. This agent is literally
O(1) in row count. One call.

Output is Pydantic-validated rules, each with a mandatory `why_it_matters` citing the statistic that
motivated it, and an action typed `Literal["FLAG","NULL","MAP"]` — so `DROP` and `DELETE` are not
expressible.

```json
{"rule_id": "sla_999_is_not_a_duration", "column": "sla_hours", "severity": "critical",
 "natural_language": "Treat sla_hours=999 as 'no SLA applies', not a 999-hour target.",
 "why_it_matters": "4/8/24/48/72 is a deliberate escalating ladder whose maximum is 72. 999 sits
   13.9x above it and appears 557 times — a repeated exact outlier is a code, not a measurement.
   Averaging it drags the mean target from 31.2h to 104.0h.",
 "action": "NULL"}
```

**Honest verdict: a real but modest win.** The *profiler* saved the hours; the LLM replaced the
squinting and wrote the prose. It earned its keep by catching two things we'd have flattened — that
999 is semantically "no SLA" rather than an outlier to clip, and that `cost = 0` is legitimate while
`cost < 0` is a sentinel (we'd have nulled both, losing 295 real zero-cost in-house fixes). It also
proposed rules that were **wrong or dangerous**: z-score clipping on cost, which would flag the
legitimate long tail and invent money; and dropping rows where `resolved_at < created_at`, which
would have cost 1,866 real tickets. It **completely missed** the 46-row column swap, because a
per-column profile structurally cannot see a cross-column defect. Net ≈ +25 minutes, at about 4 cents.

> The agent is better than us at exhaustively enumerating and articulating, and worse at deciding.
> That's exactly why its output is a proposal file and not an execution path.

### Agent 2 — Semantic Classification

Sends the **115 distinct category strings — never the 10,280 rows** — in 3 batched calls against a
fixed 12-value enum it may not extend, plus escape hatches `MISLANDED` and `TEST`. Output →
`seeds/category_map.csv` → human review → git → read as a dict at runtime.

```
"Vertical Transport"  -> ELEVATOR   0.97  "industry term for lift systems"
"Climate Control"     -> HVAC       0.95
"DELETE ME"           -> TEST       1.00  "not a category, looks like test data"
```

**Honest verdict: split, and both halves matter.** A hand-written 115-value dict is ~40 minutes and
would be 100% correct. The agent produced it in ~20 seconds for ~2 cents at ~95% accuracy — and we
still reviewed all 115 rows, which took nearly as long as writing them. **Measured saving: 15–20
minutes.** It did supply world knowledge we lacked, and we overrode 5 assignments.

The real argument is **drift**: when three unseen category strings arrive next month, the agent
regenerates the map for $0.0002; the hand-written dict silently drops them into `Other`.

**The most useful thing we learned:** we wrote the deterministic swap-repair rule first, expecting a
partial fix — and it recovered **46 of 46** rows, because those rows have the real category sitting
in the description column. One line of code deleted most of the agent's second job.

> Write the boring rule first, then measure how much of the agent's job it deletes.

**Scale:** LLM spend tracks **distinct values (115)**, not rows (10,280 or 10,000,000). Per-row
classification would cost ~$3 today and ~$300 at 100×, for a worse, non-deterministic result.

### Where we deliberately don't use AI

**Priority normalisation** is the flagship. We built the LLM version first to be fair to it: ~200×
slower, cost money, and on one retry returned `"Urgent"` — outside the enum. A 22-entry dict is
instant, free, and structurally incapable of that. The failure mode matters more than the cost — a
re-run that silently changes a ticket's priority is a data-integrity bug.

The governing rule: **if the domain is closed and small enough to enumerate by hand, code wins. The
LLM touches only unbounded free text.** That's also why we declined agents (a) and (d): 13 known
columns, and gold design that's downstream of our own cleaning decisions.

---

## 6. Tooling: what we use, and what we refused

**Straight answer: no new data tool makes this easier** — but "I installed nothing" would be a lie,
because Part 2 needs the Anthropic SDK.

**Adopted:** `uv` (pins Python 3.12 and pandas ≥2.2 — see the version trap in §3) · `anthropic` SDK
(structured output with a Pydantic model deletes ~40 lines of JSON parsing and retry logic) ·
`pandas` (the transform in ~95 lines; **must** be read with `dtype=str, keep_default_na=False`, or
`''`, `'N/A'` and `'NULL'` collapse into one indistinguishable `NaN`) · `pydantic` (one job:
validating the LLM's reply — never used on ticket rows) · **Postgres `CHECK` constraints** (the whole
validation layer, zero install, and the database physically refuses bad data).

> Pydantic guards the untrusted boundary, which is the LLM. Postgres guards the data.
> Two validators, no overlap.

**Refused — and `dbt` deserves a real answer, not a shrug.** It's genuinely purpose-built for this
bronze/silver/gold shape: `ref()` builds the dependency graph, `dbt docs` draws the lineage diagram,
and tests come free in YAML. Three things kill it here. It isn't installed, costing 35–40 minutes of
a 4.5-hour budget before one clean row exists. It's SQL-first, but our hard problems are *parsing* —
seven date formats, Unix epochs, stripping `$1,234.00` — which become nested `CASE` ladders, and
`to_timestamp` aborts the whole statement on one bad value, so a single unguarded row yields no
silver at all. And the lineage graph it generates for us is three boxes; we can draw three boxes.
**Stated flip condition: the day a second person writes a model, or the model count passes ~10, we
port to dbt and lose nothing** — the transform is already row-independent.

Also refused: **SQLAlchemy** (its only draw was `to_sql` creating tables, but `to_sql` can't emit
`CHECK` constraints, which are our validation layer) · **Pandera** (rejected on *philosophy*: its
default is "reject the violating row"; ours is the exact opposite) · **Great Expectations** (a data
context, datasource, suite, checkpoint and docs site to say what 8 `CHECK` constraints already say) ·
**Polars / DuckDB** (solving speed problems we don't have; Postgres is already mandated) ·
**Airflow / Dagster** (no schedule to keep — `run.py` *is* the DAG, 90 readable lines) ·
**LangGraph / CrewAI** (both agents are one call with a schema; a framework would hide the prompt,
which is explicitly graded) · **materialized views** (plain views avoid the `REFRESH` ordering, the
`CONCURRENTLY` unique-index footgun, and first-run-on-empty-database failure).

> Every piece deleted from the previous design was replaced by an *absence* — a print statement, a
> committed CSV, a git diff, a `WHERE` clause. Not one needed a tool.
> **Complexity a tool cannot remove is complexity you chose.**

---

## 7. What changes at 100×

1. **Silver's full rebuild goes first**, around 10–50M rows. Replaced by a watermark on
   `ingested_at` plus `MERGE`, with a replay window for late arrivals. Cheap to defer because the
   transform is already **row-independent** — nothing looks at another row, so it's a loop change,
   not a rewrite.
2. **Gold's plain views get slow.** They become date-partitioned aggregate tables, refreshed only
   for touched partitions — which is why every view already has a month grain.
3. **The agents barely move, and that's the point.** Agent 1 is O(1) in row count. Agent 2 scales
   with *vocabulary*, which grows sub-linearly. 100× the rows changes almost nothing; 15× the
   *columns* changes everything.
4. **What we'd add, not change:** an orchestrator once there's a schedule and an SLA to miss, and a
   real dimensional model — at 21 buildings and 12 categories these are lookup joins, not dimensions.

---

## Appendix A — What we gave up

Honest accounting. A simplification claiming to lose nothing is lying.

- **You can no longer ask "why is this cost NULL?" in one query.** The old `cost_status` column
  distinguished `TBD` from `N/A` from `error`. Now `quality_flags` says `cost_sentinel`, and
  recovering the literal string means joining back to bronze. **The single biggest real loss.**
- **Raw values no longer sit beside cleaned ones.** `created_at_raw`, `building_raw`, `cost_raw` are
  gone (`status` survives, being half the headline finding). "What did this date look like before
  parsing?" is now a join rather than a glance.
- **`quality_flags` is an unconstrained string.** A typo in a flag name returns zero rows instead of
  erroring — the exact failure mode this design otherwise guards against.
- **Which evidence rung fired is no longer stored.** `is_resolved` is a boolean; for a finding whose
  whole value is that people will dispute it, losing the per-row justification is a real cost.
- **No eval harness and no token ledger as code.** Accuracy is "5 wrong of 115", measured by hand and
  typed into the README. Fine for four lifetime API calls; it does not survive a second engineer.
- **Floor/room/equipment extraction is cut** (2,657 / 1,448 / 671 rows). Cheap accurate regex, and
  "entity extraction" is explicitly named in the brief's agent (c) bullet. Cut because no gold view
  groups by it — a defensible reason and also a slightly convenient one. It's a 15-line addition if
  challenged.
- **Plain views recompute on every query.** Always correct, never stale — but deferring a decision
  rather than making one.

## Appendix B — Reduction against the previous design

| | Before | After |
|---|---:|---:|
| Postgres schemas | 4 | 3 |
| Database objects | 15 | 6 |
| Silver columns | ~30 | 17 |
| Python modules | 14 | 5 |
| Python lines | ~1,100 | ~465 |
| Concepts to hold | ~20 | 6 |
| Budget | 5.4h | 4.5h |

The two largest single wins, both **measured rather than asserted**:

- **The 37-entry template map → 3 ordered regexes.** Verified: 823 / 3,204 / 4,678, 100% coverage,
  zero fallthrough. This deletes what the previous doc itself called "the most opinionated thing in
  the design."
- **A whole bug class disappears.** The previous design needed a warning box about a `DROP`+`RENAME`
  that couldn't work, because gold matviews depended on a silver view. Plain views plus
  `TRUNCATE`/`INSERT` means that failure mode doesn't exist — along with `REFRESH` ordering, the
  `CONCURRENTLY` footgun, and first-run-on-empty-database failure.

---

## Appendix C — The two-minute version

> Three layers, one database.
>
> **Bronze** is the CSV exactly as it arrived — every column stored as text, nothing parsed, nothing
> trimmed. I add four columns saying where each row came from: file name, line number, load time,
> and a hash of the row. The key is file plus line number, so running it twice inserts nothing the
> second time.
>
> **Silver** is the same 10,280 rows, cleaned and typed. That count is a rule I check on every run,
> because when a field is bad I never delete the row — I blank that one field and write the reason
> into a column called `quality_flags`. So a ticket with a broken date still counts in the cost
> totals.
>
> All the cleaning lives in one file. A table goes in, a table comes out, and it never touches the
> database — so I can test every rule without starting Postgres.
>
> **Four decisions I'd defend.** Dates arrive in several formats plus raw Unix timestamps. Eighteen
> hundred tickets are marked resolved before they were created — I blank the duration and flag it
> rather than swapping the dates, because swapping invents data that looks clean. Eight hundred and
> twenty-three tickets say "duplicate of ticket N" — I tested those against random pairs, they match
> below chance, so they're noise; I flag them and merge nothing. And an SLA of 999 means "no SLA",
> not a 999-hour target — that one call moves the average target from 104 hours down to 31.
>
> **Gold** is three views, and every number ships next to the share of tickets it actually covers.
>
> Two agents run separately and write files that I read and commit, so the pipeline itself never
> calls an API and needs no key.
>
> I installed almost nothing. The main thing I added was a version pin, because I measured the same
> line of date-parsing code returning two different answers on two versions of pandas, silently.
