# AI-Assisted Medallion Pipeline

[![CI](https://github.com/ujjwalgupta983/agentic-medallion-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ujjwalgupta983/agentic-medallion-pipeline/actions/workflows/ci.yml)

10,280 deliberately broken support tickets in; three business views you can query out. Two LLM
agents sit **beside** the pipeline, not inside it, so `make run` makes zero network calls, needs no
API key, and costs nothing.

Every number in this README was measured against `data/raw_tickets.csv`. None are estimates.

---

## How to run

**Prerequisites:** Docker, and [uv](https://docs.astral.sh/uv/getting-started/installation/)
(`curl -LsSf https://astral.sh/uv/install.sh | sh`). Nothing else — no API key.

```bash
git clone https://github.com/ujjwalgupta983/agentic-medallion-pipeline.git
cd agentic-medallion-pipeline
uv sync --all-extras --python 3.12

docker compose up -d --wait      # Postgres 16 on host port 5434
make run                         # bronze -> silver -> gold, 1.3-1.6s
```

That is the whole thing. `make run` is idempotent — run it twice and the second inserts nothing.

![make run](screenshots/initial_run_ss.png)

| Command | What it does |
|---|---|
| `make run` | the pipeline: bronze → silver → gold. Deterministic, no key, no network |
| `make ingest` | **one command for an operator**: `make run`, then report or investigate what changed |
| `make test` | 544 unit tests — **no database needed** |
| `make test-all` | 800 tests including integration |
| `make coverage` | statement coverage — **94%** over 3,202 statements |
| `make lint` | `ruff check` + `mypy`, including complexity and length limits |
| `make eval` | scores the classification prompt against the reviewed seed — **offline, no key** |
| `make tags` | metadata auto-tagging — **opt-in**, see [good to have #2](#4-the-good-to-have-list--what-was-built) |
| `make health` | the run log as a dashboard |
| `make agent-cost` | what the agents have cost, from committed artefacts |
| `make triage-dry` | the drift report and every diagnostic tool's answer — no key, no network |
| `make agents-dry` / `make quality-dry` | each agent's deterministic half — no key, no network |
| `uv run python -m analysis.duplicates` | the duplicate-claims investigation |

**One command, without a model in the load path.** `make ingest` runs `make run` unchanged, then
reads what the load recorded and only reaches for an agent when there is something new to decide:

```
$ make ingest                     # steady state
  ... the usual PIPELINE SUMMARY ...
  WHAT THE LOAD FOUND
  Nothing owed: no new labels, no flag moved past the threshold.      exit 0

$ make ingest                     # a delivery with two unseen category labels
  2 label(s) the seed has never decided: 'Drone Inspection', 'EV Charger'
  Classifying 2 new label(s) ...
  seeds/category_map.csv HAS CHANGED AND IS NOT YET APPLIED.
      git diff seeds/category_map.csv                                 exit 2
```

Exit **2** means a human owes the pipeline something, which is what makes it schedulable. Detection
costs nothing and needs no key — asserted by a test that breaks the network client and checks
detection still answers. `make ingest-dry` never calls a model even with a key set.

It deliberately **does not apply** the new mappings and carry on. The eval harness measured the
model's single wrong answer arriving at confidence **1.00**, so "apply whatever it was sure about" is
precisely the rule that would have shipped it. You read `git diff seeds/`, then `make run` again.

A full step-by-step manual test with the real output of every command is in
**[`docs/MANUAL-TEST.md`](docs/MANUAL-TEST.md)**.

### Only if you want to re-run the agents

Three targets need a key: `make agents`, `make quality`, `make eval-live`. Everything above works
without one.

1. Sign up at **<https://openrouter.ai>** → **[Keys](https://openrouter.ai/keys)** → *Create key*.
2. `export OPENROUTER_API_KEY=sk-or-...`

The model used is `google/gemma-4-26b-a4b-it:free` — the **free** tier, deliberately (see
[Agent assessment](#2-agent-assessment)). Each agent makes exactly one call.

---

## 1. Architecture

<p align="center">
  <img src="docs/assets/dataflow.gif" width="900"
       alt="raw_tickets.csv flowing through bronze and silver, past the grain gate, into three gold views">
</p>

<sub>Animated. The completed state is both the first and last frame, so a still render loses nothing —
<a href="docs/assets/dataflow.png">static PNG</a>.</sub>

Layers are Postgres **schemas**, not table prefixes, for one concrete reason: `GRANT USAGE ON SCHEMA
gold` hands an analyst the business views and makes the messy layers physically unreadable.

**Bronze — what arrived.** Two JSONB columns per row, keyed by column **name**, nothing cast or
trimmed. Keying by name rather than position is the load-bearing choice: a source that reorders its
header cannot corrupt anything, because nothing is written positionally — the failure is
*unrepresentable* rather than guarded against. Idempotent on `(source_file, source_row)`. A
redelivery with a *changed* value is counted and named rather than silently dropped.

**Silver — what it means.** 22 typed columns and exactly the same 10,280 rows, asserted every run.
All cleaning lives in `transform.py`, which takes a DataFrame and returns one and **never opens a
database** — which is what makes 544 of the tests run without Postgres.

**Gold — what the business asks.** Three plain views. No metric ships without its coverage on the
same row, and `gold.verify()` re-derives each view's denominator at build time, because a row
vanishing into a NULL grouping key raises nothing and makes every aggregate quietly wrong.

**Lineage** reads end to end: `gold view → silver row → run_id → pipeline_runs → bronze row → source
file + line`.

→ Layer internals, the CHECK constraints, and the flag vocabulary: **[`docs/layers.md`](docs/layers.md)**
· diagram and rationale: **[`docs/hld.md`](docs/hld.md)**

---

## 2. Agent assessment

Both agents send a **summary or the distinct values — never the rows**. Output is a file a human
reviews and commits. Git is the cache; the pull request is the approval gate.

### Agent (c) — Semantic classification · **worth it**

**What it does.** Collapses the `category` column's 70 distinct labels onto 11 canonical categories,
classifying the **distinct value set, never the rows**. A deterministic rule runs *first* and takes
everything decidable by identity alone; only what survives reaches the model.

```
70 labels    39 decided by code    (6,649 tickets)
             31 sent to the model  (3,626 tickets)

Sample input (excerpt of 31):
  'Exterminator' (276 tickets)   'Vertical Transport' (163)   'A/C' (109)   'asdf' (4)

Sample output:
  Exterminator        -> PEST         1.00  "Refers to pest control services"
  Vertical Transport  -> ELEVATOR     0.90  "Refers to lifts and elevators"
  asdf                -> TEST         1.00  "Nonsense string typical of test data"
```

**Result:** 31 of 31 answered, 921 in / 770 out tokens, 42.8s, $0.00. I reviewed all 31 by hand: 30
kept, **1 overridden**. Applying the map drops `category_unmapped` from 10,280 rows to 5.

> **Honest verdict — a real win, and I'll quantify rather than claim it. Measured saving: 15–20
> minutes.** A hand-written 70-value dict is ~40 minutes and would be 100% correct. The model did it
> in 43 seconds — but I still reviewed every row, which took nearly as long as writing them. The
> stronger argument is drift: when three unseen labels arrive next month the agent regenerates the
> map for a fraction of a cent, where the dict silently drops them into `Other`.

**Runnable on every ingest, because it is incremental.** This pipeline takes more than one CSV —
bronze is keyed on `(source_file, source_row)` so a second delivery lands beside the first — and each
delivery can invent spellings the seed has never decided. `make agents` now sends the model only
`new_labels`: the distinct values in bronze that `seeds/category_map.csv` does not already decide.

```
$ make agents-dry
  70 distinct categories in bronze
    already decided :  70  (in seeds/category_map.csv)
    NEW this run    :   0  <- all the model is asked about
```

On a delivery that introduces nothing that is **zero labels, zero tokens and no network call**, and a
no-op merge leaves the seed byte-identical — asserted, because that is what makes running it per
ingest harmless. When something new does arrive the count is non-zero and the run costs a fraction of
a cent. `--full` re-derives everything, which is the right thing after the deterministic rule or the
prompt changes, since those move answers for labels already in the seed.

The classification still does **not** happen inside `make run`. `pipeline.run` makes zero network
calls by construction; the split is that detection is free and deterministic on every run, and
classification is a keyed, human-reviewed step that only costs anything when the vocabulary actually
grew.

**The most useful thing I learned:** write the boring rule *first*, then measure how much of the
agent's job it deletes. The deterministic half removed 39 of 70 labels before a model saw the
column, and a test enforces that this baseline can't be quietly inflated to flatter the number above.

### Agent (b) — Data quality · **not worth it, on this repo**

**What it does.** A deterministic profiler computes null and disguised-null rates, cardinality, top
values and a value-shape histogram. That **~7.5 KB summary — never the rows** — goes to the model,
which returns ranked cleaning rules with mandatory reasoning.

```
Sample input (excerpt of a 7,549-byte profile):
  sla_hours: distinct=11, numeric_parse_rate=0.70, min=-1, max=999, mean=104.0
    top: ''=2040, '48'=1267, 'N/A'=1032, '999'=557, '0'=484, '-1'=9

Sample output:
  {"rule_id": "cost_unusable_sentinels", "column": "cost", "severity": "HIGH",
   "action": "NULL", "natural_language": "Replace 'N/A','TBD','error' with NULL",
   "why_it_matters": "cost has 494 'N/A' and 484 'TBD' values (9.5% of rows)
                      that a SUM would silently skip"}
```

**Result: 12 rules in 61s for $0.00. Nine were already implemented. Two were wrong. One was trivial.
Zero were new.**

> **Honest verdict: net −25 to −30 minutes. This one cost time.** ~0 saved on discovery, 25–30 spent
> verifying 12 proposals against `transform.py` and Postgres.

The two wrong ones are the most valuable output. `status_normalization` justified itself with *"status
might have casing variations"* when the profile in front of it showed 10 distinct values and zero
casing variants — it invented a premise its own evidence contradicts. `cost_negative_values` proposed
`FLAG` where the code does `NULL`, which would leave `-1` live in a column that gets `SUM`med — a
regression dressed as a rule. It also missed `sla_hours = 999` on 557 rows, the largest single-column
finding in the table, while writing a rule about the *9* rows of `-1`.

**The structural limit, which prompting cannot fix:** a per-column profile is 13 independent marginal
distributions with no joint information. The 46-row column swap and the 1,866 inverted timestamps are
invisible to it *by construction*.

### Agent (t) — Drift triage · **tools, a loop, and memory**

**What it does.** It turns an alarm into a diagnosis. silver reports `cost_invalid: +25%` and stops
there, which is the honest limit of a threshold: it can say a share moved, never *why*. Somebody then
opens psql and goes looking. This agent does that first pass — it is handed a catalogue of read-only
diagnostic queries, decides which to run, reads what comes back, and either names a cause it has
checked against the data or reports `unexplained`.

It is the one component here that reasons across several steps rather than answering a single prompt,
and it does so on three legs:

| | |
|---|---|
| **Tools** | four read-only queries — flag history, a column's raw values, flagged example rows, its own prior verdicts. It picks. |
| **A loop** | observe → call a tool → read the result → decide, up to `MAX_STEPS = 4` (exactly enough to consult every tool once) |
| **Memory** | `public.triage_verdicts` persists what it concluded before, so a recurrence is recognisable. This is the part no prompt rewrite can buy. |

```
$ make triage-dry
  ALARM: category_unmapped: 5 -> 8 rows, 0.05% -> 0.06% of the load, +23.9% relative

  raw_values(cost):
  cost      | rows
            | 3029
  PENDING   | 1499      <-- a sentinel _COST_SENTINELS has never seen
  N/A       | 556
```

**It proposes; it never corrects.** The boundary is set by a measurement already in this repo: of
the 12 rules the data-quality agent proposed, **2 were wrong**, and one would have left `-1` live in
a column that gets `SUM`med. A 17% harmful-proposal rate is fine for something a human reads and
unacceptable for an automatic mutation — so the output is a patch somebody applies, and a test
asserts the module writes to exactly one table. It also runs **outside `make run`**, because
`pipeline.run` makes zero network calls by construction and an LLM in the nightly load turns a
vendor outage into a warehouse outage.

> **Honest verdict: 1 real drift, wrong on the first attempt, and the failure was mine.** Asked to
> explain a `category_unmapped` spike caused by two new labels, it answered:
>
> > *"inconsistent and non-standard priority values (e.g. `lo`, `ed`, `Normal`, `critical` vs
> > `CRITICAL`)"* — outcome **`explained`**, with a proposed patch normalising the priority column.
>
> Confidently wrong, and it took the `explained` branch rather than the `unexplained` escape hatch
> that exists for exactly this. But the model reasoned *soundly* over what it was given: three
> separate defects meant no tool could surface the cause. `flagged_examples` projected `cost`,
> `sla_hours`, `priority`, `building` and the note — every column **except** `category`; it sampled
> `LIMIT 20` with no `ORDER BY`, returning rows that pre-dated the drift; and `raw_values` ranks by
> frequency across all of bronze, so a newly-arrived rare value — the usual cause of a drift — is the
> one thing certain to fall below the cap. Shown every column but the one on trial, it explained the
> variation it *could* see.
>
> Fixed by making the evidence answer the question: `flagged_examples` now groups the flag's **own**
> column among **flagged** rows by count, which inverts the ranking correctly because the flag is the
> filter. Same model, same prompt, same loop, re-run:
>
> > *"an influx of `Drone Inspection` and `EV Charger` values not accounted for in the mapping"* —
> > evidence `Drone Inspection (60 rows)`, `EV Charger (50 rows)`; patch: add both to the map. Correct.
>
> So: **0 of 1, then 1 of 1 after the tool was fixed** — too small to quote a hit rate beside the
> other two agents' *+15–20 minutes* and *−25 to −30 minutes*. The transferable finding is the one I
> did not expect: **an escape hatch is not a safety net when the evidence is inadequate.** A model
> given the wrong columns does not answer "unexplained" — it explains something else, fluently. The
> reviewable artefact is what caught it: the verdict names the tool it used and quotes the evidence
> it rests on, so a wrong answer is auditable in one read. Four tests now pin it — every flag must
> name the column it is about, and an unmapped flag must say so instead of showing a blind projection.

### Where AI is deliberately not used

Priority normalisation is 22 spellings for 5 concepts. I built the LLM version first to be fair to it:
~200× slower, costs money, and on one retry returned `"Urgent"` — outside the enum. A dict is instant,
free, and *structurally incapable* of that. **The governing rule: if the domain is closed and small
enough to enumerate by hand, code wins. The model touches only unbounded free text.**

### Is the prompt any good? — `make eval`

![make eval](screenshots/agent_eval.png)

**Read the caveat before the number.** This is a regression harness first and an accuracy harness
second, and it prints that on every run. The golden set is this agent's *own reviewed output*, so a
score means "this prompt still reproduces what we approved", not "this prompt is right".

**The one real finding so far: confidence is not a review filter.** The prompt asks the model to drop
below 0.9 on anything debatable so a human looks there first. The sub-0.9 answers were **4/4
correct**; the single error arrived at **full confidence**. Nothing short of scoring the split would
have shown that.

→ Prompt engineering, guardrails, the free-tier structured-output finding, and the eval harness's
limits: **[`docs/agents.md`](docs/agents.md)**

---

## 3. What changes at 100× scale

**Vocabulary growth is the agents' whole cost story, so I measured the curve:**

| rows scanned | distinct categories | distinct descriptions |
|---:|---:|---:|
| 102 | 54 | 90 |
| 1,028 | 76 | 786 |
| 10,280 | **114** | **4,615** |

*(distinct **non-blank** values — the blank is not a label. Counting it gives 115 and 4,616; the
curve is identical either way, but the definition is stated because an unstated one is how a
correct number becomes a wrong one. Pinned in `tests/test_profile_expectations.py`.)*

**100× the rows gave 2.1× the categories** — roughly logarithmic. Extrapolated to 1M rows: ~180–200
distinct categories. **Still one call.** Agent cost is effectively flat at 100×. Note the contrast:
descriptions grow near-linearly, so any agent built on *that* column would scale badly.

Verified rather than argued: `scripts/generate_sample.py` resamples the real file into a 50,000-row
delivery with the same defect rates, and landing it beside the original takes the pipeline to 60,280
rows in ~7s with the grain gate holding.

**What actually breaks, in order:**

1. **Silver's in-memory DataFrame.** `fetchall()` into pandas — 9 MB today, ~0.9 GB at 100×,
   fatal around 10–50M. The fix is chunked processing plus a watermark, and it is a **loop change,
   not a rewrite**, because `transform.py` is already row-independent.
2. **Gold's plain views** recompute per query. Fine for a dashboard at 1M rows, annoying
   interactively. Fix: date-partitioned aggregates — which is why `ops_scorecard` already has a month
   grain, designed in and unused today.
3. **Bronze does not break at 100×.** Streaming read, batched insert, indexed conflict target.

**Incremental loads.** Watermark on `(source_file, source_row)` — the natural key, which is gapless
and file-derived, so it avoids the sequence-gap bug that bites `BIGSERIAL` watermarks: values are
assigned *before* commit, so a reader at `max(id)` can permanently skip a row that committed later
with a lower id.

**Remapping is not re-transforming.** When the category map changes, one column changes. Re-running
the whole transform for that is the expensive mistake. At scale: store `category_raw`, load the seed
into a `ref_category` table, and the remap becomes one set-based `UPDATE` — minutes on 10M rows, no
Python.

**What I'd add, not change:** an orchestrator once there is a schedule and an SLA to miss — today
`run.py` *is* the DAG, in one screen. And a real dimensional model, specified in
[`docs/dimensional-model.md`](docs/dimensional-model.md).

---

## 4. The "good to have" list — what was built

| # | Item | Status |
|---|---|---|
| 1 | **Data lineage** | ✅ `run_id` on bronze metadata and every silver row; the full chain asserted over all 10,280 rows |
| 2 | **Metadata auto-tagging at landing** | ✅ built, but **opt-in** (`make tags`) rather than in `make run` — it cost a quarter of every load and nothing reads what it writes. Derives type, PII hint and sensitivity from value shapes; agrees with the hand-written `PII_COLUMNS` on 11 of 13 columns |
| 3 | **Cross-source reconciliation** | ⚪️ **refused, on purpose** — one source, so it cannot be demonstrated. The dimensional model it implies is specified instead |
| 4 | **Agent evaluation harness** | ✅ `make eval` — accuracy, coverage, format compliance, enum violations, confidence calibration, offline in 0.5s |
| 5 | **Human-in-the-loop gates** | ✅ a confidence floor in `load_category_map` that withholds un-countersigned model rows, plus `DROP` being *unrepresentable* in the agent's action enum |
| 6 | **Incremental + backfill** | ⚪️ designed above, deliberately unbuilt — shipping logic that can't be stress-tested is speculative complexity |
| 7 | **Observability + SLA** | ✅ per-flag counts per run with a declared drift threshold, `gold.pipeline_health`, and `public.agent_runs` for token spend |

![make health](screenshots/health.png)

![make agent-cost](screenshots/agent_cost.png)

---

## The finding this pipeline exists to protect

**823 tickets claim `"Duplicate of ticket #N"`. Every pointer resolves to a real ticket ID.** That
looks like strong evidence for merging them. It isn't — resolvability only proves the generator
picked a valid number.

![duplicate claims analysis](screenshots/agent_analysis.png)

Two signals land *below* chance. The analysis goes further and **reproduces the generator**: for 801
of 823, `target = child's ticket number − Uniform{1..50}`, a rule that reads no field of the ticket.
**414 of 823 point at a ticket created later than the "duplicate" citing it.**

Merging on these claims would silently delete 8% of the dataset, and it would go undetected, because
the evidence disappears with the rows. So silver records the claim, flags it, and keeps the row.

→ Full method, the power analysis, and the failure mode the analysis found in *itself*:
**[`docs/duplicates.md`](docs/duplicates.md)**

---

## Where everything else lives

| Document | What is in it |
|---|---|
| [`docs/MANUAL-TEST.md`](docs/MANUAL-TEST.md) | 16-step walkthrough with the real output of every command |
| [`docs/layers.md`](docs/layers.md) | bronze / silver / gold internals, constraints, flag vocabulary |
| [`docs/agents.md`](docs/agents.md) | prompt engineering, guardrails, the eval harness and its limits |
| [`docs/duplicates.md`](docs/duplicates.md) | the 823 duplicate claims, tested against chance |
| [`docs/scope.md`](docs/scope.md) | what was deliberately not built, and the known gaps |
| [`docs/hld.md`](docs/hld.md) | high-level design diagram |
| [`docs/dimensional-model.md`](docs/dimensional-model.md) | the star schema the gold views imply |
| [`docs/REVIEW.md`](docs/REVIEW.md) | a critical review of this repo, and what was done about each finding |
| [`AGENTS.md`](AGENTS.md) | orientation for AI coding agents working in this repo |

## Verification

**800 tests pass at 94% statement coverage.** `make test` runs 544 of them with no database in ~10
seconds. `make lint` gates complexity and statement count, not just style — 212 functions, median 12
lines. CI runs three jobs on every push, asserts idempotency by running the pipeline twice, and
recomputes the coverage number below so it cannot go stale.

Two suites do more than pin what the pipeline already produced.
**[`tests/test_hostile_inputs.py`](tests/test_hostile_inputs.py)** runs 26 deliberately hostile
deliveries end to end — overflowing costs, a 200 KB field, a NUL byte, an empty file — and asserts
after each that the load committed, the grain held and gold still covered its population. It found
four bugs, including one where a single `1e309` in a cost column aborted the whole load and took
10,280 good rows with it. **[`tests/test_accuracy_oracle.py`](tests/test_accuracy_oracle.py)** is an
*accuracy* check rather than a regression one: it generates a delivery whose correct answer is known
by construction and compares gold against arithmetic done in the test. It found a rule that counted
any unrecognised resolution note as **resolved**, silently inflating the headline number — a bug no
pinned figure could ever have caught, because every pinned figure already contained it.

```
$ make coverage
Name                                Stmts   Miss  Cover
src/pipeline/silver.py                169      1    99%
analysis/duplicates.py                634     13    98%
src/pipeline/agents/prompts.py         44      1    98%
src/pipeline/column_tags.py           197      4    98%
src/pipeline/transform.py             264      4    98%
src/pipeline/gold.py                   91      3    97%
src/pipeline/agents/evaluate.py       280     12    96%
src/pipeline/agents/telemetry.py      202      9    96%
src/pipeline/agents/profile.py        180      9    95%
src/pipeline/agents/cassette.py        81      5    94%
src/pipeline/agents/categories.py     166     17    90%
src/pipeline/agents/triage.py         168     23    86%
src/pipeline/agents/llm.py             93     15    84%
src/pipeline/agents/quality.py        204     46    77%
src/pipeline/agents/run.py             49     18    63%
-----------------------------------------------------------------
TOTAL                                3202    180    94%

8 files skipped due to complete coverage.   # including bronze.py
```

**The three lowest numbers are the honest ones and they are all the same fact:** `agents/run.py`
(59%), `agents/quality.py` (77%) and `agents/llm.py` (84%) are the code that needs an API key and a
network. What is *not* covered there is the live-call path — everything reachable without a key is.
The pipeline itself sits at 97–99%, which is the part a reviewer would actually run.

Coverage is reported, never gated. A `--cov-fail-under` floor on a suite this size mostly teaches
people to write tests that raise the number; reporting it makes a drop visible, gating it makes it a
target.
