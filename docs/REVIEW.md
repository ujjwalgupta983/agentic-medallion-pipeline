# Critical review — medallion pipeline + agents

A review of this repository against the six evaluation criteria, plus the "good to have"
list. Written to be useful rather than flattering: the strengths get one section, the
problems get the rest.

Everything below was measured against the code at `d07bd05`. Where a finding is
reproducible, the command that reproduces it is included.

---

## Status, after the repair pass

The findings below were written first and acted on second. Nothing in the
findings has been edited or removed — a review that quietly rewrites itself once
the code catches up is worth nothing as a record. Each finding now carries a
**Status** line under its severity, naming the code that closed it or saying
plainly that it is still open.

One thing a reader should weigh: **this is a review grading its own repairs.**
The same process that found P1 wrote the fix for P1, so "FIXED" here means "the
described mechanism now exists and a test exercises it", not "an independent
party confirmed it".

| | Finding | Status |
|---|---|---|
| P1 | Corrected redelivery silently discarded | **FIXED** — `bronze.ingest` probes and reports |
| P2 | No agent evaluation harness | **FIXED, with a caveat** — `agents/evaluate.py`, regression-first |
| P3 | Run lineage does not reach the rows | **FIXED** — `run_id` on bronze metadata and silver rows |
| P4 | Nothing runs the tests | **FIXED** — `.github/workflows/ci.yml`, two jobs, idempotency asserted |
| P5 | Truncated reply misdiagnosed | **FIXED** — `max_tokens` + `finish_reason` in `llm.complete` |
| P6 | Three connection leaks, and a lock trap | **FIXED** — `contextlib.closing` ×3, autouse rollback fixture |
| P7 | Two dependencies nothing imports | **FIXED** — both deleted from `pyproject.toml` |
| P8 | Comments hard-code measurements | **OPEN** — no `tests/test_profile_expectations.py` |
| P9 | 47% of the bronze payload is column names | **OPEN** — no storage change |
| P10 | Silver reads the whole table into memory | **OPEN** — still `fetchall()` |
| P11 | Two small time bombs | **PARTIAL** — the `page_size` invariant is documented, not tested; the epoch boundary is untested |
| P12 | No linter, formatter, or type checker | **PARTIAL** — `ruff` and `mypy` configured and clean; nothing runs them automatically |

The three rows above that say OPEN or PARTIAL were the input to a **second pass**,
recorded in its own section below rather than by editing this table. The same rule
applies to it as to the first: nothing here is rewritten once the code catches up.

Measured after the pass, on the same machine:

```
uv run pytest -q -m "not integration"   → 423 passed, 133 deselected in 9.02s
uv run pytest -q                        → 556 passed in 30.05s
uv run ruff check .                     → All checks passed!
uv run mypy                             → Success: no issues found in 29 source files
make run (steady state, 5 runs)         → bronze 0.43s  silver 0.86s  gold 0.04s (medians)
make eval                               → baseline 96.8% (30 of 31), coverage 100.0%
```

The suite grew from 482 to 556 (+74) and the unit-only subset from 363 to 423
(+60): the new tests are P1's redelivery cases, P3's lineage chain, P5's
truncation diagnosis, P6's transaction assertion, and the eval harness's own.

---

## Status, after the second pass

The second pass took the OPEN and PARTIAL rows above, plus the four "good to have"
items that were still 🔴 or 🟡, and was run as eight independent workers against a
strict split of file ownership. What follows is written to the same rule as
everything else here: the first pass's findings and statuses are untouched, and
where this pass contradicts an earlier claim the contradiction is stated rather
than smoothed over.

| | Finding | After pass 1 | After pass 2 |
|---|---|---|---|
| P8 | Comments hard-code measurements | OPEN | **FIXED** — `tests/test_profile_expectations.py`, 18 tests, and it caught four comments that were already wrong |
| P9 | 47% of the bronze payload is column names | OPEN | **STILL OPEN, deliberately** — a scale wall with a written flip condition at ~10M rows |
| P10 | Silver reads the whole table into memory | OPEN | **STILL OPEN, deliberately** — same reason |
| P11 | Two small time bombs | PARTIAL | **FIXED** — `bronze._insert_batch` refuses a tuned `page_size`; the epoch window is pinned from both sides |
| P12 | No linter, formatter, or type checker | PARTIAL | **FIXED** — `make lint` plus a third CI job; the formatter is deliberately *not* enforced, and that is now argued rather than omitted |

And the ledger's remaining gaps:

| # | Item | After pass 1 | After pass 2 |
|---|---|---|---|
| 2 | Metadata auto-tagging at landing | 🔴 | 🟢 **Closed** — a `column_tags` stage derives tags from the value-shape histogram |
| 3 | Cross-source reconciliation + dimensional model | 🔴 | 🟢 **Closed for the half that can be** — `docs/dimensional-model.md`; reconciliation is still refused on one source, on purpose |
| 5 | Human-in-the-loop approval gates | 🟡 | 🟢 **Closed** — `transform.CONFIDENCE_FLOOR`, with a countersignature that survives regeneration |
| 7 | Observability + SLA | 🟡 | 🟢 **Closed** — per-flag counts per run with a declared drift threshold, `gold.pipeline_health`, and `public.agent_runs` |

Measured after the second pass, on the same machine:

```
uv run pytest -q -m "not integration"   → 490 passed, 202 deselected in 9.53s
uv run pytest -q                        → 692 passed in 42.51s
make lint                               → ruff clean; mypy clean over 35 source files
make run (steady state, 5 runs)         → bronze 0.42s  column_tags 0.47s  silver 0.81s
                                           gold 0.03s  total 1.75s (medians; totals 1.70–1.81)
make eval                               → accuracy 96.8% (30 of 31), coverage 100.0%,
                                           format compliance 100.0%, 0 enum violations
make agent-cost                         → 5,778 in + 2,118 out over 2 billable runs, 103.8s
```

The suite grew from 556 to 692 (+136) and the unit-only subset from 423 to 490 (+67).
The new tests are P8's 18 pinned measurements, P11's page-size and epoch cases, the
confidence gate and its countersignatures, the column tagger, the flag-drift alarm and
the health view, and the agent-cost loader.

One number in the pass-1 block above is worth re-reading against this one: `make run`
went from 1.33s to 1.75s, and 0.47s of that is the new `column_tags` stage — 27% of the
pipeline, second only to silver. That is a real cost for a feature nothing downstream
consumes yet, and it is recorded here rather than in a footnote because the flip
condition matters: if the tags are still unconsumed when a second delivery arrives, the
stage should move behind a flag rather than run on every load.

### What this pass got wrong in the review itself

Four claims in the sections below turned out to be false or stale when someone
checked them instead of quoting them. They are listed here rather than corrected
in place, because the point of this document is to be a record.

1. **P11's `RETURNING` reasoning was wrong, and P1's was the source.** P1 argues
   against `RETURNING` on the grounds that it "would mix inserted with conflicting
   rows, corrupting the insert count". Measured: that is true only of the
   `DO UPDATE` form P1 itself sketched. `DO NOTHING ... RETURNING` returns exactly
   the rows written — 1 on a redelivery carrying 1 new row and 1 correction, where
   `DO UPDATE ... RETURNING` returns 2. `RETURNING` is also *not* slower: median
   0.289s against `rowcount`'s 0.319s over 7 paired full loads. Both stated reasons
   to reject it were therefore dead, and the invariant was chosen on a different
   and better argument — that it keeps the guarantee in a file that states and
   tests it, rather than in psycopg2's undocumented page accumulation.

2. **P8 undercounted itself.** The finding says "roughly forty" comments cite a
   number from this one delivery, and predicts they will age. Three were *already
   wrong* at the time the finding was written, and a fourth claimed a fix that did
   not exist. See "Comments that were already lying" below.

3. **`MISLANDED` does not exist in the data.** The dimensional sketch under
   ledger item #3 lists `dim_category` as "11 canonical + UNKNOWN/TEST/MISLANDED".
   `MISLANDED` is declared in `categories.CANONICAL` and **zero raw values map to
   it** — `cold` resolves to `HVAC`, `pipe burst` to `PLUMBING`. The sketch also
   omits `MISSING`, which gold introduces. Measured membership is 14.

4. **"5 levels from 22 spellings" is loose.** 22 is the distinct raw *value* count.
   19 are spellings, folding through 11 `PRIORITY_MAP` keys; the other 3 are junk.

### Comments that were already lying

P8's fix was supposed to stop comments from aging. It found four that had already
gone bad, which is a stronger result than the finding predicted and a worse one for
the codebase.

| Where | Claimed | Measured |
|---|---|---|
| `profile.py`, above `MAX_TRACKED_DISTINCT` | "5,000 is far above every column (the widest is `description` at ~9,700)" | Self-contradictory, and both halves false. **Three columns saturate** — `ticket_id`, `created_at`, `cost` all report `distinct = 5000` as a lower bound. `description` tracks 1,733 and is fourth-widest. |
| `profile.py`, above `SENTINELS` | "`cost` is 0% NULL and 36.2% missing" | 0% NULL holds. 36.2% is neither figure: the profiler measures **35.3%**, silver's stricter reading **37.2%**. |
| `transform.py`, above `_NON_TEST_AUTOMATION` | "those 12 tickets have real costs and real SLAs"; "the 22 rows whose ticket_id is 'N/A'/'NULL'/'' are real tickets" | True of the *rule*, read as the *outcome*. Only **6 of 12** automation rows and **7 of 22** broken-id rows reach gold as business rows. |
| `categories.py`, above `DRY_RUN_FILE` | the dry-run overwrite was closed "before this file grew a default output path and the guard below" | **There was no guard, and the default was never reached.** `agents/run.py` called `write_seed` with no path, so `path or SEED_FILE` selected the reviewed seed on every `make agents-dry`. |

The last of those is the worst kind of comment in this repository: it is not a
number that drifted, it is a claim that a hazard had been handled. It would have
stopped the next reader from checking, and it was wrong for as long as it existed.
The bug it concealed needed no network call, raised nothing, exited 0, and printed
the path it had just overwritten. `make agents-dry` — whose entire promise is "no
key, no network, no harm" — replaced 70 reviewed rows with 39, discarding the 30
the model decided, the 1 a human overrode, and every countersignature the new
confidence gate depends on.

### Why P9 and P10 are still open on purpose

Both are real, both are measured, and neither was touched. They are the two hard
walls at 10M rows, and this file argues at length that deferring them is correct at
10,280 — with flip conditions written down. Building them now would spend the
pass's time contradicting the repository's own strongest asset, which is that its
tradeoffs are argued rather than assumed. The same reasoning keeps all five
Optimizations unbuilt. What would change the answer is a second delivery, not
another pass over this one.

---

## Scorecard

| Area | Score | One-line verdict |
|---|:---:|---|
| **Medallion design** | 4.5 / 5 | Layer separation and idempotency are genuinely clean. Lineage stops one step short, and corrected redeliveries are silently dropped. |
| **Agent usefulness** | 5 / 5 | The strongest part. Deterministic rule first, measured share second, and one agent reports a **net negative** — which is the honest answer. |
| **Prompt engineering** | 4 / 5 | Versioned, externalised, closed enums, evidence requirements, escape hatches. No eval harness, so "v2 is better than v1" is unfalsifiable. |
| **Cost and scale thinking** | 4 / 5 | The O(1)-in-rows profiler is a real idea, and it is measured, not asserted. Three concrete walls at 10M rows are unaddressed. |
| **Tradeoff awareness** | 5 / 5 | Nearly every major decision carries a written flip condition. The refusal to merge 823 duplicates is the best thing in the repo. |
| **Code quality** | 3.5 / 5 | Clean and heavily tested. Loses points for stale dependencies, no CI, no linter, three connection leaks, and comments that hard-code measurements. |

**Overall: 26 / 30.** The AI-engineering judgment on display is well above the bar. The
gaps are mostly *engineering hygiene* and one *correctness* hole, and all of them are
hours of work, not days.

### Re-scored after the repair pass

Only three rows moved, and each moved because a *specific named deduction* above no
longer holds. The three that did not move are listed too, because "unchanged" is a
result.

| Area | Was | Now | Why it moved, or did not |
|---|:---:|:---:|---|
| **Medallion design** | 4.5 | **5** | Both stated deductions are gone: lineage now reaches the rows (P3) and a corrected redelivery is counted and named rather than dropped (P1). |
| **Agent usefulness** | 5 | 5 | Unchanged. Nothing in the pass touched what either agent does. |
| **Prompt engineering** | 4 | **4.5** | An eval harness exists (P2) and reports accuracy, coverage, format compliance and calibration. Not 5: it is a *regression* harness whose golden set is the agent's own output, the offline tape is reconstructed rather than captured, and the ablations have never been run against a live model. |
| **Cost and scale thinking** | 4 | 4 | Unchanged. P9 and P10 — the two hard walls at 10M rows — are both still open. |
| **Tradeoff awareness** | 5 | 5 | Unchanged. |
| **Code quality** | 3.5 | **4.5** | Four of the five stated deductions cleared: dead dependencies deleted (P7), three connection leaks closed and the idle-in-transaction trap defused (P6), CI running two jobs with idempotency asserted (P4), `ruff` and `mypy` configured and both clean (P12). Not 5: nothing runs the linters automatically, and the hard-coded measurements in comments are untouched (P8) — the pass added a few more of them. |

**Overall: 26 → 28 / 30.** The one correctness hole is closed, the largest
"good to have" gap is filled, and the tests now run without anyone remembering. What
remains is a short list and an honest one: linting is configured but unenforced, the
comments that cite this one delivery will age badly, the two scale walls (P9, P10)
are deferred rather than forgotten, and the eval harness measures reproduction rather
than correctness by construction.

---

## What is genuinely strong

Kept short, because the value of this document is in the rest.

1. **The deterministic-first split is the project's best idea.** `agents/categories.py`
   runs a boring rule, measures how much of the agent's job it deletes (39 of 70 labels),
   and only then calls a model. The claim "the agent earned its place on 30 of 70" is only
   *available* because the boring rule was written first. Most submissions cannot make
   that claim because they never built the baseline.

2. **One agent reports a negative result.** The data-quality agent's verdict is 9 rules
   already implemented, 2 actively wrong, 0 new — a net loss of 25–30 minutes. The rubric
   says "we value honesty over impressiveness"; this is what that looks like in practice.

3. **The denominator house rule.** No gold metric ships without its coverage on the same
   row. `sla_performance.reliability` is a per-row computed caveat that travels with the
   data into any CSV export — which is exactly where a caveat written in a README gets
   separated from the number it qualifies.

4. **The grain invariant is enforced, not documented.** Asserted pre-commit inside
   `silver.load`, again independently in `run.check_grain`, and again as a PK constraint.
   Three layers, because the first two are requests and only the third is enforcement.

5. **The duplicates analysis reproduced the generator.** `target = child − Uniform{1..50}`,
   χ² = 41.4 on df = 49. Going from "no evidence of signal" to "here is the rule that
   produced these claims" is the difference between a defensible decision and a lucky one.

---

## Findings

Ordered by severity. Each is reproducible.

### P1 — A corrected redelivery is silently discarded

**Severity: high. This is the one correctness hole in the pipeline.**

> **Status: FIXED.** `src/pipeline/bronze.py` now runs a `_CHANGED_PROBE` before each
> insert batch, comparing the incoming `row_hash` against the stored one for every
> conflicting line. Differences are counted into `IngestResult.content_changed`, the
> first 20 line numbers are named in a `log.warning`, and `content_changed=` is
> printed on the bronze summary line *even at zero* — a counter that only appears
> when it fires is a counter nobody knows to look for. The row is still not
> overwritten, which was the recommendation: bronze holds what arrived, and
> publishing a correction stays a human decision.
>
> The fix differs from the sketch below in one deliberate way. A separate `SELECT`
> was chosen over the proposed `DO UPDATE ... RETURNING` because a no-op `SET` still
> writes a new heap tuple — it would physically rewrite the append-only table on
> exactly the rows someone is about to investigate — and because its `RETURNING`
> would mix inserted with conflicting rows, corrupting the insert count the
> idempotency claim rests on. The reasoning is written out at `bronze.py:305`.
>
> On cost the two available measurements do not quite agree, which is worth stating
> rather than quoting the flattering one. That comment reports a paired A/B of the
> whole stage at median 0.47s → 0.58s. Timing the probe statements alone against the
> same table gives a median of **0.059s** over 7 runs of the six batches, against a
> bronze stage that medians 0.43s end to end over 5 runs. Both say the cost is a
> fraction of a second on a re-ingest where every one of the 10,280 rows conflicts;
> they differ by roughly 2× on how large a fraction, which reads as machine load
> rather than a disputed fact.
>
> The reproduction no longer reproduces: `grep -rn "row_hash" src sql` now returns a
> consumer. Covered by `tests/test_bronze.py` — a redelivery with one changed line
> reports `content_changed == 1` and `changed_rows == (2,)`, an unchanged redelivery
> reports 0, and the 20-name cap is asserted.

Bronze computes `row_hash` on every row, stores it in `record_metadata`, projects it
through `bronze.tickets`, and `sql/schema.sql` documents it as existing for
content-drift detection. **Nothing ever compares it.**

```
grep -rn "row_hash" src sql | grep -v bronze.py
  → only the schema comment and the view projection. No consumer.
```

`ON CONFLICT (source_file, source_row) DO NOTHING` means a re-delivered file with a
*corrected value* at the same line number is dropped without a word. Demonstrated: take
the real file, change one `cost` from `''` to `99999.99`, re-ingest under the same name.

```
  bronze  ok   10,280   0   0.35
      inserted=0 already_present=10280 malformed=0 table_total=10280

  cost in bronze : ''      ← the correction was thrown away
```

The stage reports `ok`. The pipeline summary reports success. The corrected value does
not exist anywhere in the system, and no log line mentions it.

This is worse than an ordinary missing feature because the *mechanism to detect it was
built and paid for* — the hash is computed for all 10,280 rows on every run — and then
left unwired. A reader of `schema.sql` would reasonably conclude drift is handled.

**Fix (~15 lines, 30 min).** Keep bronze append-only; do not switch to `DO UPDATE`, which
would destroy the layer's central promise. Instead, detect and report:

```sql
ON CONFLICT (source_file, source_row) DO UPDATE
   SET record_metadata = bronze.raw_tickets.record_metadata  -- no-op write
 WHERE bronze.raw_tickets.record_metadata->>'row_hash'
       IS DISTINCT FROM excluded.record_metadata->>'row_hash'
RETURNING 1
```

…then count the returned rows as `content_changed`, log a warning naming the affected
line numbers, and surface it in `IngestResult` and the stage detail. A human decides
whether to load the correction as a new `source_file` version. The point is that
"the source changed its mind about 47 rows" becomes *visible* rather than *silent*.

### P2 — No agent evaluation harness, and the golden set already exists

**Severity: high, because prompt engineering is a graded criterion.**

> **Status: FIXED, and the caveat is the interesting part.** `src/pipeline/agents/evaluate.py`
> scores a prompt against `tests/fixtures/category_golden.csv` — a frozen byte copy
> of the seed — and reports every metric in the table below plus confidence
> calibration. `make eval` runs offline in ~1s; `make eval-live` re-scores against
> the real model three times; `make eval-ablation` A/Bs two ablation prompts.
>
> **It is a regression harness first and an accuracy harness second, and it says so
> on every run** rather than in a docstring. The golden set *is* this agent's own
> output with one human override on top, so a score means "reproduces what we
> approved", not "is correct" — a prompt sharing the model's blind spots scores
> 100%. That circularity was not visible when this finding was written; it is the
> honest description of what the finding actually bought.
>
> Two further limits worth stating. **The offline tape is reconstructed, not
> captured** — the original run committed its output and a summary but never the raw
> reply, so `reconstruct_cassette` rebuilds the reply from the golden CSV. Offline
> accuracy of 30/31 is therefore close to true by construction; what it genuinely
> exercises is the parse path, coverage, format compliance, and that the harness
> still catches the one planted miss. And **there is no v1 to A/B against** — the
> prompt file arrived at v2. Ablation is the better experiment anyway, since it
> tests the specific claims the prompt makes about itself, but the two ablation
> variants have never been run: they need a key, and `make eval` reports them as
> `NOT SCORED: no recorded reply`, never as 0%.
>
> One finding already came out of it, and it contradicts an assumption the prompt
> encodes: **confidence is not a review filter.** The sub-0.9 answers were 4/4
> correct and the 0.9-and-above were 26/27 — the single error arrived at full
> confidence. The instruction marked debatable-but-correct values.
>
> Supporting machinery: `src/pipeline/agents/cassette.py` is a record/replay seam so
> a replay *cannot* reach `urlopen` rather than merely preferring the tape, which is
> what makes the harness runnable without a key. `tests/test_evaluate.py` and the
> new half of `tests/test_agents.py` cover both.

`prompts/classify_categories.md` carries `version: 2`. There is no way to demonstrate
that v2 is better than v1. The run log records which version produced a seed file, which
is the *lineage* half of the problem — the *scoring* half is missing entirely. Changing a
prompt today is an unmeasured act of faith.

The striking part: **the labelled set is already committed.** `seeds/category_map.csv`
holds 70 human-reviewed rows with `decided_by ∈ {code, model, human}` — including one row
a human overrode, which is exactly the kind of case an eval needs to catch.

**Fix (~60 lines, 45 min).** Freeze the current seed as `tests/fixtures/category_golden.csv`,
then a scorer that reports, per prompt version:

| Metric | Why it belongs |
|---|---|
| accuracy vs golden | the headline |
| format compliance | share of replies parsed without `_KEY_ALIASES` rescue |
| enum violations | how often the schema was ignored outright |
| coverage | labels answered / labels asked (catches the silent zero) |
| tokens + latency | the cost side of any prompt change |
| confidence calibration | are sub-0.9 answers actually the wrong ones? |

The last row is the interesting one and is nearly free: the prompt *asks* for confidence
below 0.9 on debatable values, and nothing has ever checked whether that instruction
works. Run it three times per version — free-tier models are not deterministic, and a
single run cannot distinguish a prompt improvement from sampling noise.

This is the highest-leverage item on the list. It converts the project's prompt work from
"looks careful" to "measured".

### P3 — Run lineage does not reach the rows

**Severity: medium. Directly against the "data lineage" good-to-have.**

> **Status: FIXED.** `db.run_stage` now yields the `run_id` it just minted.
> `bronze.ingest` writes it into `record_metadata` and never rewrites it, so a
> re-run's `DO NOTHING` leaves it naming the run that actually wrote the row;
> `sql/schema.sql` projects it through `bronze.tickets` (appended last, because
> `CREATE OR REPLACE VIEW` can only append). `silver.tickets` gained a `run_id BIGINT
> REFERENCES public.pipeline_runs`, attached at the write rather than added to
> `SILVER_COLUMNS` — the transform is a pure function of bronze and knows nothing
> about runs.
>
> Two details the sketch below did not anticipate. The column needs its own
> `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`, because `CREATE TABLE IF NOT EXISTS`
> skips the *whole* statement on a database that already has the table — the column
> would exist on a fresh database and silently nowhere else. And there is
> deliberately **no index** on it: silver is a full refresh, so all 10,280 rows carry
> the same value and the planner would ignore one.
>
> `tests/test_silver.py` asserts the chain end to end as a count over the whole table
> — silver row → `run_id` → `pipeline_runs` → bronze row → source file and line, on
> all 10,280 rows — plus the FK rejecting a run that does not exist, and the
> migration reaching a table that already existed.

Lineage today: a silver row carries `(source_file, source_row)` → the exact line of the
exact file. That is real and better than most.

What is missing is the *who/what/when of the transformation*. `public.pipeline_runs` mints
a `run_id` for every stage, and **no row anywhere carries it**. So these are unanswerable:

- Which run produced this silver row?
- Silver was rebuilt at 03:00 and again at 09:00 — which values changed?
- A bad deploy ran at 14:00. Which rows did it touch?

`silver.transformed_at` gets close, but it is `DEFAULT now()` on a full-refresh table, so
every row shares one timestamp and it identifies a *time*, not a *run*.

**Fix (~10 lines, 20 min).** Thread `run_id` from `run_stage` into the insert: add
`run_id BIGINT REFERENCES public.pipeline_runs` to `silver.tickets`, and put it in
bronze's `record_metadata` alongside `ingested_at`. Lineage then reads end to end:
`gold view → silver row → run_id → pipeline_runs → bronze row → source file + line`.

### P4 — 482 tests and nothing runs them

**Severity: medium.** No `.github/workflows`. The test suite is the most valuable asset
in the repo and it only runs when someone remembers.

> **Status: FIXED, including both of the extras.** `.github/workflows/ci.yml` runs
> two jobs in parallel: `unit` (`make test` — now 423 database-free tests in ~9s —
> plus `make eval`, which needs no key because it replays a committed cassette) and
> `full` (a `postgres:16-alpine` service matching `docker-compose.yml`, `make run`
> twice, then `make test-all` — now 556 tests).
>
> The idempotency step is stronger than this finding asked for. Asserting
> `inserted=0` alone would also pass on an empty CSV, so it additionally requires the
> second run's `already_present` to equal the first run's `inserted` — "nothing
> NEEDED inserting", not merely "nothing was inserted" — plus `content_changed=0`
> (a moving hash on an unchanged file would make every later drift report noise) and
> a passing grain gate. The `DATABASE_URL` comment names the trap it guards: a wrong
> URL would make `conftest.py` *skip* every integration test and still report green,
> so `make run` is placed before pytest to fail loudly first.
>
> No step reads a secret, and the workflow says so and why: `make agents`,
> `make eval-live` and `make eval-ablation` all need `OPENROUTER_API_KEY` and are
> deliberately not runnable in CI.

**Fix (~30 lines, 20 min).** A workflow with a `postgres:16` service container running
`make test-all` on push. Two things worth doing beyond the obvious: run
`pytest -m "not integration"` as a separate fast job so the 363 database-free tests gate
in seconds, and add a step asserting `make run` twice in a row yields `inserted=0` on the
second — idempotency is a *claim* until CI checks it.

### P5 — A truncated LLM reply is misdiagnosed as a formatting failure

**Severity: medium.** `llm.complete` sets no `max_tokens` and never inspects
`choices[0].finish_reason`.

> **Status: FIXED.** `llm.complete` now takes a `max_tokens` parameter defaulting to
> `DEFAULT_MAX_TOKENS = 4096`, sends it on every request, and raises `LLMUnavailable`
> naming truncation when `finish_reason == "length"`. The default is justified
> against a measurement rather than picked: the longest output either agent asks for
> is the quality agent's 1,348 completion tokens in `agent_output/dq_rules.json`, and
> a test asserts the default clears twice that. The error text names the lever
> (`--max-rules`) as well as the cause.

When a reply is cut off at the provider's default limit,
`extract_json` raises `no JSON found in reply: ...`, which reads as "the model wrapped it
in prose" and sends the next engineer to fix the prompt. The actual cause is length.

The risk is real for the quality agent specifically: 12 rules × 5 prose fields is the
longest output either agent asks for, and free-tier limits are neither documented nor
stable.

**Fix (~6 lines, 10 min).** Set `max_tokens` explicitly, and check `finish_reason`:

```python
if payload["choices"][0].get("finish_reason") == "length":
    raise LLMUnavailable(
        f"reply truncated at {usage.get('completion_tokens')} tokens — "
        f"raise max_tokens or lower max_rules"
    )
```

### P6 — Three connection leaks, and a lock trap they feed

**Severity: low today, medium once CI exists (P4).** `psycopg2`'s connection context
manager commits or rolls back the transaction; it does **not** close the connection.
Three sites assume it does:

> **Status: FIXED, both halves.** All three sites now use
> `with contextlib.closing(db.connect()) as conn`. The lock trap is defused by an
> autouse `end_transaction` fixture in `tests/conftest.py` that rolls the shared
> connection back after every test that used it, keyed on `conn` being in the test's
> fixture closure so the 423 database-free tests stay database-free — requesting
> `conn` unconditionally would make the whole suite skip whenever Postgres is down.
>
> The fixture also *asserts* the precondition rather than assuming it: with the
> rollback removed, 127 of the 133 integration tests begin on a connection already
> mid-transaction. That number is recorded in the fixture's own docstring, so a
> future wider-scoped fixture reintroducing the hazard fails on the spot instead of
> surfacing as a 15s `lock_timeout` blaming an innocent test.

- `src/pipeline/agents/categories.py:266`
- `src/pipeline/agents/profile.py:499`
- `tests/test_quality_agent.py:600`

Harmless in a CLI that exits immediately, a genuine leak the moment either agent is called
from a long-lived process — which is precisely what "productionise the agents" would mean.

The third site is the interesting one, because it combines with a second hazard.
`tests/conftest.py` hands every integration test one **session-scoped** connection, and
psycopg2 opens a transaction implicitly on first query. So the suite can hold a connection
idle-in-transaction while a leaked second connection holds locks of its own. Today that is
benign and verified so: the only cross-connection test takes `ACCESS SHARE` on `bronze`
via a `SELECT`, which conflicts with nothing, and all 482 tests pass in ~24 s. The trap is
latent, not live.

It is also already mitigated rather than fixed. `config.DATABASE_URL` carries
`options=-c lock_timeout=15s` (confirmed: `SHOW lock_timeout` → `15s` on a live
connection), so the failure mode is a legible error after fifteen seconds rather than an
indefinite hang. That was the right call — a hang in CI reads as an infrastructure
problem and burns a job's full timeout — but it converts the symptom, it does not remove
the cause. The first test that wants `ACCESS EXCLUSIVE` from a second connection while the
session connection sits idle (silver's `TRUNCATE` is the obvious candidate) will fail with
a lock timeout whose stack trace points at the wrong test.

**Fix (~5 min).** `with contextlib.closing(db.connect()) as conn:` at all three sites, and
either commit or roll back the session fixture between tests so it never idles inside a
transaction. Worth doing *before* wiring up CI, not after — this is the most likely source
of a flaky first pipeline.

### P7 — Two dependencies nothing imports

**Severity: low, but it is the first thing a reviewer greps.**

> **Status: FIXED.** Both are gone from `pyproject.toml` — `pydantic` from
> `dependencies`, and the whole `agents` optional group with `anthropic` in it. The
> assertion in `tests/test_run.py` that the pipeline never imports `anthropic` is
> kept: it now documents a boundary rather than a contradiction.

- `pydantic>=2.9` — a **hard** dependency. Zero imports across `src`, `tests`, `analysis`.
- `anthropic>=0.40` — an optional group named `agents`, for a project whose agents run on
  OpenRouter via `urllib`. Its only appearance in the codebase is in `tests/test_run.py`,
  in the list of modules the pipeline is asserted *never* to import.

A repo that argues "a dependency has to earn its place" (`agents/llm.py`, docstring) and
then ships two that earn nothing undercuts its own strongest code-quality argument.

**Fix.** Delete both. One line each.

### P8 — Comments hard-code measurements from a single delivery

**Severity: low today, medium on the second file.**

> **Status: OPEN.** There is no `tests/test_profile_expectations.py`, and the ~forty
> comments citing counts from this one delivery are unchanged. The pass made this
> slightly worse in absolute terms: the new comments in `bronze.py`, `silver.sql` and
> `llm.py` cite their own measurements (`0.47s -> 0.58s`, `1348 completion tokens`,
> `127 of the 133 integration tests`), which is the house style but is also more
> numbers that will age. None of the three is itself asserted anywhere; the closest
> is `test_the_default_limit_clears_the_longest_output_either_agent_asks_for`, which
> pins the *consequence* (`DEFAULT_MAX_TOKENS >= 2 * 1348`) while leaving the 1,348
> as a comment nothing rechecks.
>
> **Second pass: FIXED, and the finding understated the problem.**
> `tests/test_profile_expectations.py` asserts 18 load-bearing measurements against
> the live table — the swap thresholds and the gap that makes 28 arbitrary rather
> than tuned, the three SLA sentinels and both means, priority's 22-against-71
> cardinality argument, the 37 note templates that license four regexes instead of a
> second agent, the 823/3,204/4,678 rule-order split, the bounded-counter cap, the
> token headroom, and the dry-run counterfactual. Thirteen comments now point at it
> for the number while keeping the reasoning.
>
> What the finding got wrong was the tense. It predicted these comments *would*
> become "confidently wrong documentation"; four already were, one of them claiming
> a hazard had been guarded when it had not. See "Comments that were already lying"
> above.
>
> Deliberately not pinned, and the reasons are in the module docstring: numbers
> already asserted elsewhere (duplicating them creates two places to update and a
> second chance to be wrong); wall-clock measurements, which would test CI noise;
> self-referential test counts; and `schema.sql`'s `idx_scan = 0 ... 143,942 scans`,
> which can never be re-measured because the counters are per-database and the two
> indexes are gone. Selectivity was the point — ten good pointers beat forty
> mechanical ones.

Comment and docstring density is 27% (1,360 of 4,963 lines). That is a defensible choice
here — the reasoning *is* the deliverable for this assignment — but roughly forty of those
comments cite exact counts from this one CSV: "4,505 rows", "43.8%", "1,866 invert",
"557 rows carry 999", "the longest legitimate category is 19 characters".

The moment a second file lands, those become confidently wrong documentation, and wrong
documentation is worse than none. Nothing fails; the numbers just quietly stop being true.

The repo already knows the fix and applies it in exactly one place —
`MIN_CREATED_AT_PARSED = 10_200` is a measurement that lives in code and *fails loudly*
when it stops holding.

**Fix (~1 h).** Generalise that pattern. Move the load-bearing numbers into a
`tests/test_profile_expectations.py` that asserts them against the live table, and let the
comments keep the *reasoning* while pointing at the test for the *number*. A stale comment
becomes a red test instead of a plausible lie.

### P9 — 47% of the bronze payload is repeated column names

**Severity: low now, high at 10M rows.** The honest cost of the JSONB landing design:

> **Status: OPEN.** No `ALTER TABLE ... SET STORAGE`, no narrow-column split. The
> `record_metadata` payload grew by one key (`run_id`, from P3), so the redundancy is
> marginally larger than measured here rather than smaller. Correctly deferred: the
> flip condition below is ~10M rows and this file is 10,280.

```
  bronze.raw_tickets :  8.7 MB  (847 bytes/row)
  record_content     :  1.7 MB of KEY NAMES vs 1.9 MB of actual values
  → 47% of the landing payload is the 13 column names, restated on every row
  → at 10M rows, ~1.6 GB of pure redundancy
```

The design is still right for this brief — schema-on-read, drift as a non-event,
positional corruption unrepresentable — and the review should not pretend otherwise. But
the cost is real and is not currently written down anywhere.

Two mitigations, in order of preference: rows here average 847 bytes, below the ~2 KB
TOAST threshold, so nothing is compressed today — dropping `record_content` to
`EXTERNAL`/`MAIN` storage with compression recovers most of it for one `ALTER TABLE`.
Failing that, the flip condition is: past ~10M rows, land the 13 known columns as narrow
TEXT and keep a `record_extra JSONB` for genuine drift only. That preserves every property
the design was chosen for and stops paying for the ones nobody uses.

### P10 — Silver reads the whole table into memory

**Severity: low now, blocking at 10M rows.**

> **Status: OPEN.** `silver.read_bronze` still does `fetchall()` into a DataFrame.
> The README's scale section does name it as the first thing that breaks, which was
> the other half of the recommendation.

`silver.read_bronze` does `cur.fetchall()`
into a pandas DataFrame — measured at ~9 MB here, ~0.9 GB at 100×, so roughly 9 GB at 10M.
That is a hard wall, and unlike the others it cannot be tuned around.

`profile.py` already demonstrates the fix in this repo: a named server-side cursor with
`itersize`, streaming. Silver would additionally need to batch its INSERTs and move the
grain check to a running count. Worth doing *when* it is needed, not now — but the
README's scale section should name this as the first thing that breaks, because it is.

### P11 — Two small time bombs

> **Status: PARTIAL, and only the weaker half.** The `2033-05-18` boundary still has
> no test. The `page_size` invariant is now written down — `bronze.flush` carries a
> comment saying `rowcount` is the inserted count *only* because `page_size ==
> len(batch)` — but nothing asserts it, so tuning the page size for throughput still
> silently breaks the insert count. A comment is a warning to whoever reads it; this
> finding asked for a test, which catches whoever does not.
>
> **Second pass: FIXED, both halves — and this finding's own reasoning was wrong.**
>
> The insert moved into `bronze._insert_batch`, the only route in the module from an
> insert to a count, which refuses `page_size < len(batch)` with an `AssertionError`
> naming both the corrupted count and the remedy. The test demonstrates the hazard
> before asserting the refusal: 5 rows at `page_size=2` land **all five** and report
> `rowcount == 1`, so the count understates a *fully successful* insert rather than a
> partial failure, which is exactly what makes it dangerous. Verified by removing the
> guard and watching the test fail.
>
> The correction: this finding offered "either assert the invariant or use
> `RETURNING`", and P1 had already ruled `RETURNING` out. Both of P1's grounds fail
> when measured. Its mixing objection applies only to the `DO UPDATE` form it
> sketched — `DO NOTHING ... RETURNING` returns 1 row on a redelivery of 1 new row
> plus 1 correction, where `DO UPDATE ... RETURNING` returns 2 — and `RETURNING` is
> not slower, at median 0.289s against 0.319s over 7 paired full loads. The invariant
> still won, on an argument neither finding made: under `RETURNING` the headline
> insert count would rest on psycopg2 concatenating `fetchall()` across pages, which
> its docs imply and never state, so a release that changed it would break the count
> in the same silent way with nothing left to catch it. Flip condition recorded at
> the guard: the day a batch cannot travel as one statement — already 1.2 MB at
> 2,000 rows.
>
> The epoch window is pinned from both sides, and the existing comment's stated range
> was checked and found **correct**, so it was extended rather than fixed. The detail
> it hid is now explicit: the rule lapses mid-morning on 2033-05-18, not at a year
> boundary, and an expired epoch degrades *silently* to `created_at_unparsed` rather
> than raising.

- `_EPOCH_RE = ^1\d{9}$` (`transform.py:107`) stops matching on **2033-05-18**. The
  comment states the range, which is good, but nothing tests the boundary. One test
  asserting a 2034 epoch is currently unparsed makes the limitation explicit rather than
  latent.
- `bronze.flush()` reads `cur.rowcount` after `execute_values(..., page_size=len(batch))`.
  Correct *only* because the page size equals the batch size — `rowcount` reflects the
  last page. Anyone who tunes `page_size` for throughput silently breaks the insert count,
  and no test catches it. Either assert the invariant or use `RETURNING`.

### P12 — No linter, formatter, or type checker

**Severity: low.** No `ruff`, `black`, or `mypy` configuration anywhere.

> **Status: FIXED for configuration, and the prediction held.** `pyproject.toml` now
> carries `[tool.ruff]`, `[tool.ruff.lint]` and `[tool.mypy]`, with both tools in the
> `dev` group. Measured just now:
>
> ```
> uv run ruff check .   → All checks passed!
> uv run mypy           → Success: no issues found in 29 source files
> ```
>
> Both settle a judgement rather than accept a default, in the house style:
> `line-length = 100` because the repo was hand-wrapped to 100 — re-measured just now,
> 7 of 11,575 source lines land on exactly 100 columns and one exceeds it, while
> ruff's default of 88 would flag 212 lines of deliberate layout; `B905` and
> `UP042` are ignored with the reasoning written out — `UP042` because `StrEnum`
> would change what `str()` produces for `Action` and `Severity`, and those values
> reach the reviewed agent artefacts. mypy is deliberately not strict, for the
> pandas/psycopg2 stub reason.
>
> **Still open:** neither tool runs anywhere automatically. There is no `make lint`
> target and no lint job in `.github/workflows/ci.yml`, so this is the discipline
> *and* the configuration without the enforcement — one step short of what this
> finding asked for.
>
> **Second pass: FIXED.** `make lint` runs `ruff check` then `mypy`, fail-fast, and
> `.github/workflows/ci.yml` gained a third job that runs it — declared first,
> because it finishes first and GitHub lists checks in declaration order. It is a
> job rather than a step in `unit` for a reason worth stating: as a step it would sit
> either before the tests, where one import-order nit buries the verdict on 423 of
> them, or after, where one test failure buries the lint verdict. Either way one
> signal is lost per push; a second cache-warm `uv sync` buys both back. That the
> target actually gates was proved by forcing a non-zero exit, not by observing a
> green tree.
>
> **The formatter is deliberately not enforced, and this is the half worth reading.**
> `uv run ruff format --diff .` reports 20 of 44 files reformatted, 544 lines added
> and 330 removed — and it is not an artefact of the new files, since restricting to
> the Python files that predate this branch gives 8 of 16. The cause:
> `line-length = 100` is a *ceiling* to `ruff check` but a *target* to `ruff format`,
> and this code is hand-wrapped nearer 88, so the formatter would spend those 459
> lines greedily rejoining wraps that exist to keep an argument list legible beside
> the comment explaining it. Enforcing it would have destroyed exactly the layout
> `[tool.ruff]`'s own measurement was taken to protect. Flip condition: a second
> author plus observed drift, and then as one commit that reflows everything and is
> reviewed as nothing else — never as a check bolted onto a tree it already
> disagrees with. No rule selection or ignore was weakened to make anything pass;
> `pyproject.toml` is untouched.
>
> The code is
consistently formatted by hand and type-annotated throughout, which makes this cheap:
adding `ruff` + `mypy` to `pyproject.toml` and CI is ~10 lines and would likely pass
close to clean on the first run. Under a "code quality" criterion, having the discipline
without the enforcement is leaving points on the table.

---

## The "good to have" ledger

Honest status of all seven, with what it would actually cost to close each gap. The
**Now** column is the state after the repair pass; the original assessment is left in
place beside it.

| # | Item | At review | Gap as found | After pass 1 | After pass 2 |
|---|---|---|---|---|---|
| 1 | **Data lineage** | 🟡 Partial | Row → source line works. Row → *run* does not. | 🟢 **Closed.** `run_id` on bronze metadata and every silver row; the full chain is asserted over all 10,280 rows (P3). | 🟢 Unchanged, and extended: `bronze.column_tags.run_id` joins the same way. |
| 2 | **Metadata auto-tagging at landing** | 🔴 Missing | `PII_COLUMNS` is a hand-written frozenset inside the *agent*, applied at profiling time, not at landing. | 🔴 **Unchanged.** No `bronze.column_tags`; `grep -rn column_tags sql src` returns nothing. | 🟢 **Closed, with a stated partial result** — see below. |
| 3 | **Cross-source reconciliation + dimensional model** | 🔴 Missing | One source, so reconciliation is genuinely N/A — say so rather than fake it. A dimensional recommendation is absent and cheap. | 🔴 **Unchanged.** The sketch below is still the only place it is written down. | 🟢 **Closed for the half that can be.** `docs/dimensional-model.md`. Reconciliation is still refused, on purpose, and the document specifies what would be built the day a second source arrives. |
| 4 | **Agent evaluation harness** | 🔴 Missing | The single biggest gap. Golden set already exists. | 🟢 **Closed, with the caveat under P2** — regression harness first, accuracy harness second, and it says so on every run. | 🟢 Unchanged. The caveat still stands and still needs 70 independent labels. |
| 5 | **Human-in-the-loop approval gates** | 🟢 Mostly present | Under-claimed in the README. Missing one actual *gate*. | 🟡 **Still no gate.** Nothing in `load_category_map` refuses a low-confidence model row. The README now states the existing gates rather than under-claiming them. | 🟢 **Closed** — `transform.CONFIDENCE_FLOOR`, fail-closed, with a countersignature that survives `make agents`. See below for the tension it carries. |
| 6 | **Incremental + backfill** | 🔴 Broken | Corrected redeliveries silently dropped. | 🟡 **No longer broken, still not built.** A changed redelivery is counted, named and reported (P1); incremental loading is designed in the README and deliberately unbuilt. | 🟡 Unchanged, deliberately. Still designed, still unbuilt. |
| 7 | **Observability + SLA** | 🟡 Partial | Counts and status recorded; no deltas, thresholds, or cost tracking. | 🟡 **Marginally better.** `content_changed` is a new counter on every bronze run and `run_id` makes per-run attribution possible. Still no deltas, no thresholds, no `agent_runs` table, no `gold.pipeline_health`. | 🟢 **Closed, all three bullets.** `public.pipeline_run_flags` holds per-flag counts per run with a declared `FLAG_DRIFT_THRESHOLD`; `gold.pipeline_health` is the dashboard; `public.agent_runs` answers what the agents cost. |

### #2, #5 and #7 as delivered — the parts worth knowing

**#2 auto-tagging is closed with an honest partial result.** `bronze.column_tags` is written
by its own pipeline stage from the value-shape histogram, keyed `(source_file, column_name)`
so a second delivery adds evidence rather than overwriting it, with `tagged_by ∈ {shape_rule,
model, human}` and an upsert that refuses to revert a `human` row. Measured against the
hand-written `PII_COLUMNS`: **11 of 13 columns agree**, and the two that do not are the
interesting result. `building` is over-tagged, because `'Main Office'` and `'Alex Garcia'`
are both the shape `'Aaaa Aa*5'` — one string, one place, one person. `assigned_to`
*abstains* (`mixed` → NULL, not FALSE), and the hand-written list is right about it:
`'Joe (in-house)'` is 1 of 7 labels on 997 rows, and **PII there is a minority-value property
while a dominance rule is a majority statistic**. Raising the threshold to 0.60 would fix
`building` on this file and was deliberately not done, because that fits a number to one
column of one delivery. A cardinality gate does not separate them either — measured,
`submitted_by` has 37 distinct values and `building` 21. The rule is a floor no new column
falls through, not a replacement for the declared list, which is why `tagged_by` exists.

**#5's gate carries a tension that this document created.** The finding asked for a
confidence floor. P2's eval harness then measured that **confidence does not predict
correctness here** — sub-0.9 answers were 4/4 correct, and the single error arrived at 1.00.
A naive floor would therefore withhold four *correct* mappings covering 517 tickets and move
`category_unmapped` from 5 to 522. The resolution: the floor is real enforcement and decides
*who has to look*, not what the mapping is; the four sub-floor rows are countersigned citing
that measurement; and the pipeline's output is provably unchanged. The flip condition is
named in the code — re-measure on a second file or on independent labels, and either the
floor earns the right to withhold outright or it should be deleted.

**#7's threshold is a statement about the input, not about noise.** Measured: two consecutive
runs over the same source give `differing = 0, compared = 11`. The run-over-run noise floor is
exactly zero, so `FLAG_DRIFT_THRESHOLD = 0.20` is not absorbing jitter — it is declaring how
much the *input* may change before somebody looks. It compares shares rather than counts,
because bronze is append-only and a second file would otherwise fire all eleven flags to
announce that more data arrived. It warns and never fails: the grain gate fails the build
because bronze ≠ silver has no legitimate reading, whereas a 25% move in `cost_invalid` looks
identical whether the source changed its sentinel or the transform regressed.

Detail on the four worth expanding:

**#2 — Metadata auto-tagging.** This one is close to free because `profile.py` already
computes the signal. Its value-shape histogram renders a name column as `'Aaaa Aaaaa'` and
a date as `'##/##/#*4'` — that *is* a PII hint and a domain hint, derived rather than
declared. Landing currently ignores it and the human-written `PII_COLUMNS` set does the
work instead, which does not survive a new column arriving.

Proposal: run the profiler at ingest and write a `bronze.column_tags` table —
`(source_file, column_name, inferred_type, pii_hint, sensitivity, distinct_estimate,
tagged_at, tagged_by)` — where `tagged_by ∈ {shape_rule, model, human}`, mirroring the
`decided_by` column that already works well in `seeds/category_map.csv`. A new column then
arrives *tagged* instead of arriving unnoticed, which is the whole point of the JSONB
landing design and is currently only half-delivered.

**#3 — Dimensional model.** Reconciliation across sources cannot be demonstrated with one
input, and inventing a second source to show it off would be worse than saying so plainly.
The dimensional recommendation, though, is a real omission — and the gold views already
imply the model:

```
fact_ticket  (grain: one row per source line — the grain silver already enforces)
  ├── dim_building   17 real sites + UNKNOWN
  ├── dim_category   11 canonical + UNKNOWN/TEST/MISLANDED   ← the agent's output IS this
  ├── dim_priority   5 levels from 22 spellings              ← PRIORITY_MAP IS this
  └── dim_date       month grain already designed as the partition key
```

`dim_category` deserves emphasis: the classification agent is already producing a
conformed dimension with `raw_value`, `canonical`, provenance and confidence. Naming it
one — a slowly-changing dimension with the seed CSV as its source of truth — costs a
paragraph and reframes the agent's output as infrastructure rather than a lookup table.

**#5 — HITL gates.** Stronger than the README claims, and worth stating explicitly because
a reviewer will not infer it:

- `Action` has three members and no `DROP` — a destructive proposal is *unrepresentable*,
  not merely rejected. Enforced at three layers (prompt, JSON schema, `Action(value)`).
- `agent_output/dq_rules.json` is proposals only. Nothing consumes it. A human hand-writes
  accepted rules into `transform.py`, so git records who adopted which rule.
- `seeds/category_map.csv` carries `decided_by` per row, and currently records
  **39 code / 30 model / 1 human** — the human override is a real audit trail.

What is missing is a *gate* rather than a *convention*: nothing stops a low-confidence
model mapping from reaching silver. Ten lines in `load_category_map` — refuse any row with
`decided_by = model AND confidence < 0.9` unless a human has countersigned it, and log
what was withheld — turns the existing convention into an enforced checkpoint.

**#7 — Observability.** `pipeline_runs` records stage, status, rows in/out, duration and a
detail string. That is a genuine foundation and more than most submissions have. Missing:

- **Null deltas run over run.** The failure this pipeline is built to catch — a column
  quietly getting emptier — is invisible in row counts, which is exactly why
  `MIN_CREATED_AT_PARSED` exists. Generalise it: persist per-flag counts per run
  (`silver` already computes `flag_counts` and then throws them away into a string) and
  alert when any flag moves more than ~20% between runs.
- **Token and cost accounting in the database.** Both agents already record tokens and
  latency — into JSON files under `agent_output/`, where nothing can aggregate them. An
  `agent_runs` table would make "what have the agents cost this month" answerable.
- **Thresholds.** No number anywhere is declared as an alerting boundary.

A `gold.pipeline_health` view over `pipeline_runs` — last run per stage, duration
percentile, failure rate over the last N runs, rows-out delta — is ~40 lines of SQL and
makes the run log a *dashboard* rather than a table someone might query.

---

## Optimizations

**Status: none of the five landed, and that is the right call.** Every one of them is
an optimisation for a scale this repository does not have — the pass spent its time on
the correctness hole, the missing measurement and the missing enforcement instead.
`gold.verify` still runs three `sum(denominator)` scans per build; `idx_silver_tickets_business`
is still there and still unexamined.

Ordered by value per hour. The first three are the ones I would actually do.

1. **Stop `verify()` from full-scanning gold three times per run.** `gold.verify` runs
   `SELECT sum(denominator)` over each of the three views on every build. At this size it
   is 30 ms and invisible. At 10M rows it is three full scans of silver *in addition to*
   whatever the views cost. Since all three sums must equal the same number, one query
   over `silver` computing the expected count plus three `count(*)` probes gives the same
   guarantee for a fraction of the work — or run the full coverage check on a schedule
   rather than on every build.

2. **Batch the two agents into one call.** Both currently make a single request each and
   are run separately by a human. They read from the same table and their outputs are
   reviewed together. Not worth doing at two agents — but the moment there is a third,
   the shared-profile prompt prefix becomes the obvious cache boundary, and OpenRouter
   bills prefix reuse.

3. **Make the category agent incremental.** It currently re-classifies all 70 labels on
   every run, including the 39 the deterministic rule already decided and the 30 already
   in the committed seed. Only genuinely new labels need a model. Diff the distinct set
   against `seeds/category_map.csv` and send the difference: on a normal week that is zero
   labels and zero cost. This is also the honest answer to "how does this work at 100×" —
   vocabulary grows logarithmically (measured: 100× rows → 2.1× categories), so an
   incremental agent's cost is roughly *flat* while a full re-run's is not.

4. **Vectorise the transform's hot paths** — the seven-format `strptime` loop and the
   regexes run per row. Per the module docstring this is a deliberate trade (rules stay
   ordinary Python functions a test can call with one string). Correct at 10,280 rows;
   at 10M it is the second thing to fix after streaming, and the current implementation
   becomes the reference the vectorised version is tested against.

5. **Drop `idx_silver_tickets_business`.** The same `pg_stat_user_indexes` argument that
   justified removing two bronze indexes applies here — check `idx_scan` on all three
   silver indexes after a few runs and delete whichever are still zero. The reasoning was
   applied once and not carried through.

---

## If there were four more hours

In this order, because this ordering maximises what a reviewer sees:

| | Item | Time | Why first | Done? |
|---|---|---|---|---|
| 1 | Agent eval harness (P2) | 45 min | Converts prompt work from "careful-looking" to measured. Golden set already exists. | ✅ |
| 2 | Redelivery detection (P1) | 30 min | The only correctness hole. Wires up machinery already paid for. | ✅ |
| 3 | Connection leaks + session fixture (P6) | 5 min | Do this *before* CI, not after — likeliest source of a flaky first pipeline. | ✅ |
| 4 | CI (P4) | 20 min | 482 tests that never run are 482 tests nobody trusts. | ✅ |
| 5 | `run_id` on rows (P3) | 20 min | Closes lineage end to end; one column. | ✅ |
| 6 | Dead deps + `finish_reason` (P5, P7) | 15 min | Cheapest credibility per minute in the whole list. | ✅ |
| 7 | Dimensional model doc (#3) | 45 min | Reframes the classification agent as a conformed dimension. | ✅ pass 2 |
| 8 | `gold.pipeline_health` (#7) | 45 min | Makes the run log a dashboard. | ✅ pass 2 |
| 9 | HITL confidence gate (#5) | 10 min | Turns an existing convention into enforcement. | ✅ pass 2 |

That is ~3.9 hours and it closes every 🔴 in the ledger except cross-source reconciliation,
which cannot honestly be closed with one input file.

**What actually happened: 1–6 landed, 7–9 did not, and P12 was done off-list.** The three
that did not land are the three that produce *documentation and policy* rather than
mechanism, which is a defensible ordering — but it means the ledger still shows two 🔴 and
two 🟡, and the HITL gate in particular remains a convention that nothing enforces. Row 4's
"482 tests" is now 556.

**And in the second pass, 7, 8 and 9 landed too**, along with P8, P11, P12's enforcement
half, and ledger item #2. Rows 7–9 are ✅. Row 4's count is now **692** (490 without a
database). What is left is exactly two findings, P9 and P10, both scale walls held open on
purpose with written flip conditions, plus the five Optimizations for the same reason — and
the eval harness's own caveat, which needs 70 independently produced labels rather than
another pass over this code.

The ordering claim above also turned out to be wrong in an interesting way. Rows 7–9 were
ranked last because they "produce documentation and policy rather than mechanism". Writing
the documentation produced mechanism anyway: the dimensional model surfaced that
`dim_category` is already a Type 1 dimension by accident, and the HITL "policy" item turned
into a fail-closed gate plus a countersignature that survives regeneration. Deprioritising
the writing deprioritised the finding it would have produced.

---

## The one thing I would change if I could change only one

Build the eval harness (P2).

Everything else on this list is an engineering gap with an obvious fix and a known cost.
The eval harness is different in kind: without it, **every claim this project makes about
its agents rests on a single unrepeated run.** "30 of 70 labels needed the model", "the
data-quality agent was net negative", "v2 of the prompt is better" — all of those are
currently observations, not measurements, and free-tier models are not deterministic.

The project's central argument is that it is honest about where AI helped and where it
did not. An eval harness is what turns that argument from a well-told story into a
reproducible result — and this repo is three-quarters of the way there already, because
the labelled data is sitting in `seeds/category_map.csv` waiting to be used.

### What building it actually taught

It was built, and the last paragraph above turns out to have been half right.

The harness does what was hoped on the mechanical claims: coverage catches the silent
zero, format compliance sees through the `_KEY_ALIASES` rescue, and enum violations are
counted rather than assumed. It also produced one genuine finding nobody expected —
**confidence is not a review filter.** The prompt instructs the model to drop below 0.9
on debatable values so a human looks; the sub-0.9 answers were 4/4 correct and the single
error came back at full confidence. That is an instruction working in the wrong
direction, and no amount of reading the prompt would have shown it.

What it cannot do is the thing this section claimed it would. Scoring against
`seeds/category_map.csv` cannot tell you whether the agent is *right*, because that file
is the agent's own output. It tells you whether a prompt change still reproduces the
answer a human approved — valuable, and not the same claim. The sentence "the labelled
data is sitting in `seeds/category_map.csv` waiting to be used" was the error: it is not
labelled data, it is reviewed output, and the difference is the whole distance between a
regression harness and a benchmark. Closing it needs labels produced independently of the
model — which is 70 rows of hand-classification, an hour, and the one thing that would
make these numbers mean what they appear to mean.
