# Manual test walkthrough

Every command below was run against a flushed database in this order, and the outputs
quoted are the real ones. Steps are numbered so a screenshot can name the step it came
from. Timings are from one laptop and will differ; the counts will not.

**Run the steps in order.** Steps 1–9 leave the database in the state the test suite
expects. Steps 10–14 deliberately break things, and each says how to undo it. Step 15
loads a 50,000-row delivery, after which the suite will no longer pass until you reset —
that is expected, and the reset is one command.

```bash
git clone <repo> && cd agentic-medallion-pipeline
uv sync --all-extras --python 3.12
```

---

## 0. Flush and start clean

```bash
make clean      # docker compose down -v — deletes the volume
make up         # Postgres 16 on host port 5434, waits for healthy
```

`make clean` is the reset for every later step. It throws away all data, so nothing you
do below is permanent.

---

## 1. Lint and type-check — no database, no key

```bash
make lint
```

```
uv run ruff check .
All checks passed!
uv run mypy
Success: no issues found in 36 source files
```

Fail-fast: mypy does not run if ruff fails.

---

## 2. Unit tests — no database

```bash
make test
```

```
544 passed, 202 deselected in 12.86s
```

This is the subset CI runs before it has even finished pulling Postgres. If it passes
with the database down, that is the point being demonstrated.

---

## 3. First run, on an empty database

```bash
make run
```

```
  stage        status       rows in   rows out  seconds
  bronze       ok            10,280     10,280     0.45
      inserted=10280 already_present=0 malformed=0 content_changed=0 table_total=10280
  silver       ok            10,280     10,280     0.85
      flagged=8161 clean=2119 drift=n/a (no earlier successful run recorded flag counts)
  gold         ok            10,259      3,413     0.03
      ops_scorecard=3150 sla_performance=72 cost_by_building=191
  grain gate: bronze 10,280 == silver 10,280  OK
  total:      1.33s
```

Three stages. `column_tags` is a fourth, deliberately **opt-in** — it costs ~0.5s and
nothing reads what it writes, so `make run` does not pay for it. Step 7 runs it.
`drift=n/a` because there is no earlier run to compare against: the alarm stays silent on
a fresh database rather than firing on all eleven flags.

---

## 4. Second run — idempotency

```bash
make run
```

```
  bronze       ok            10,280          0     0.44
      inserted=0 already_present=10280 malformed=0 content_changed=0 table_total=10280
  silver       ok            10,280     10,280     0.79
      flagged=8161 clean=2119 drift=none vs run 2
  gold         ok            10,259      3,413     0.03
      ops_scorecard=3150 sla_performance=72 cost_by_building=191
  total:      1.26s
```

Two idempotency claims in one screenshot: bronze `inserted=0` with
`already_present=10280` — nothing *needed* inserting, which is different from nothing
being inserted — and `drift=none` now that there is a predecessor to compare against.

---

## 5. Full suite, including integration

```bash
make test-all
```

```
800 passed in 43.86s
```

---

## 5b. `make ingest` — the one operator command, and how to make it say something

On the canonical delivery `make ingest` correctly reports **"Nothing owed"**, which makes it a poor
demonstration of itself. Both interesting paths need a delivery that actually changed. Use a
**scratch database** so the canonical one stays test-green.

```bash
docker exec turgon-postgres psql -U turgon -d postgres -c \
  "DROP DATABASE IF EXISTS tickets_demo; CREATE DATABASE tickets_demo OWNER turgon;"
export DATABASE_URL='postgresql://turgon:turgon@localhost:5434/tickets_demo?options=-c%20lock_timeout%3D15s'
mkdir -p /tmp/ingest-demo
make ingest          # baseline: exit 0, "Nothing owed"
```

**Case 1 — labels the seed has never decided.** Rewrite 110 rows' category, land it:

```bash
uv run python -c "
import csv, pathlib
rows = list(csv.DictReader(open('data/raw_tickets.csv', newline='', encoding='utf-8')))
for r in rows[:60]:    r['category'] = 'Drone Inspection'
for r in rows[60:110]: r['category'] = 'EV Charger'
out = pathlib.Path('/tmp/ingest-demo/new_labels.csv')
with out.open('w', newline='', encoding='utf-8') as fh:
    w = csv.DictWriter(fh, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
"
TURGON_DATA_FILE=/tmp/ingest-demo/new_labels.csv make ingest
```

```
  WHAT THE LOAD FOUND
  2 label(s) the seed has never decided: 'Drone Inspection', 'EV Charger'
  drift — category_unmapped: 5 -> 120 rows, 0.05% -> 0.58% of the load, +1100.0% relative

  Classifying 2 new label(s) ...
  NOT CLASSIFIED — OPENROUTER_API_KEY is not set.
  The rows are safe: they carry the raw value and are flagged category_unmapped.
```

Both triggers fire together, which is the honest consequence rather than a quirk: unseen labels
*are* unmapped rows, so the label count and the `category_unmapped` drift are two views of one event.

**Case 2 — a moved number with no new labels.** A cost sentinel the rules have never seen:

```bash
uv run python -c "
import csv, pathlib, random
rng = random.Random(5)
rows = list(csv.DictReader(open('data/raw_tickets.csv', newline='', encoding='utf-8')))
for r in rows:
    if r['cost'] and rng.random() < 0.35: r['cost'] = 'PENDING'
out = pathlib.Path('/tmp/ingest-demo/drift_only.csv')
with out.open('w', newline='', encoding='utf-8') as fh:
    w = csv.DictWriter(fh, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
"
TURGON_DATA_FILE=/tmp/ingest-demo/drift_only.csv make ingest
```

```
  drift — cost_invalid: 3828 -> 9928 rows, 37.24% -> 48.29% of the load, +29.7% relative
  Investigating 1 drift(s) ...
```

With `OPENROUTER_API_KEY` set, that last line becomes a diagnosis naming `PENDING` and a proposed
one-line patch to `_COST_SENTINELS`.

**The exit code looks alarming and is not.** `make` prints `*** [ingest] Error 2` on both cases.
Exit **2** is the documented "a human owes the pipeline something", and `make` reports any non-zero
exit as an error. A scheduler wants that code; a human should read the report above the make line.

**Undo:**

```bash
docker exec turgon-postgres psql -U turgon -d postgres -c "DROP DATABASE tickets_demo;"
unset DATABASE_URL && rm -rf /tmp/ingest-demo
```

---

## 6. Lineage — a gold number back to a line of a file

```bash
docker exec turgon-postgres psql -U turgon -d tickets -c "
SELECT s.ticket_id, s.run_id, r.stage, b.source_file, b.source_row
FROM silver.tickets s
JOIN public.pipeline_runs r ON r.run_id = s.run_id
JOIN bronze.tickets b ON (b.source_file, b.source_row) = (s.source_file, s.source_row)
ORDER BY s.source_row LIMIT 3;"
```

```
 ticket_id | run_id | stage  |   source_file   | source_row
-----------+--------+--------+-----------------+------------
 TKT-3960  |     96 | silver | raw_tickets.csv |          1
 TKT-3108  |     96 | silver | raw_tickets.csv |          2
 TKT-5149  |     96 | silver | raw_tickets.csv |          3
```

The chain is `gold view → silver row → run_id → pipeline_runs → bronze row → file + line`.

---

## 7. Metadata auto-tagging at landing — the opt-in stage

`make run` does not run this, so run it first. That is the point: it costs ~0.5s of a
~1.3s pipeline and nothing downstream reads the tags, so the pipeline does not pay for it.

```bash
make tags

docker exec turgon-postgres psql -U turgon -d tickets -c "
SELECT column_name, inferred_type, pii_hint, sensitivity, confidence
FROM bronze.column_tags ORDER BY pii_hint DESC NULLS LAST, column_name LIMIT 7;"
```

```
   column_name    | inferred_type | pii_hint | sensitivity  | confidence
------------------+---------------+----------+--------------+------------
 building         | name_like     | t        | restricted   |     0.5260
 description      | free_text     | t        | confidential |     0.9359
 resolution_notes | free_text     | t        | confidential |     0.7381
 submitted_by     | name_like     | t        | restricted   |     0.8466
 category         | word          | f        | internal     |     0.5765
 cost             | numeric       | f        | internal     |     0.8697
 created_at       | temporal      | f        | internal     |     0.9498
```

Derived from value shapes, not from a hand-written list. `building` at 0.5260 is the
known false positive — `'Main Office'` and `'Alex Garcia'` are the same shape — and
`assigned_to` is absent from the top of this list because it abstains with a NULL hint
rather than claiming FALSE. Both are documented, not accidents.

`make tags` is how this stage runs — it is not part of `make run`.

---

## 8. Observability — the run log as a dashboard

```bash
make health
```

```
  PIPELINE HEALTH — gold.pipeline_health
  stage       last       runs  fail    rate   rows out    delta   p50 s   p90 s
  ----------------------------------------------------------------------------
  bronze      ok           20     0  0.0000          0       +0    0.18    0.42
      20 measured — durations computed over 20 successful runs
  ...
  silver      ok           20     5  0.2500     10,280       +0    0.82    0.86
      15 measured — durations computed over 15 successful runs
```

Every row carries the denominator its numbers were computed over. If you ran step 5,
`silver` shows failures and a `probe` stage appears — those are the test suite's
deliberate failed loads, committed on purpose. For a clean dashboard, screenshot this
before running `make test-all`.

Per-flag counts per run, which is what the drift alarm compares:

```bash
docker exec turgon-postgres psql -U turgon -d tickets -c "
SELECT flag, rows_flagged, rows_total, round(100.0*rows_flagged/rows_total, 2) AS pct
FROM public.pipeline_run_flags
WHERE run_id = (SELECT max(run_id) FROM public.pipeline_run_flags)
ORDER BY rows_flagged DESC LIMIT 6;"
```

```
         flag         | rows_flagged | rows_total |  pct
----------------------+--------------+------------+-------
 sla_invalid          |         4136 |      10280 | 40.23
 cost_invalid         |         3828 |      10280 | 37.24
 negative_duration    |         1866 |      10280 | 18.15
 ambiguous_date       |         1797 |      10280 | 17.48
 priority_unmapped    |         1090 |      10280 | 10.60
 unverified_dup_claim |          823 |      10280 |  8.01
```

---

## 9. The agents — offline, no key

```bash
make eval
```

```
  REGRESSION HARNESS, NOT AN ACCURACY BENCHMARK.
    accuracy         :  96.8%  +/-   0.0%   (30 of 31 on run 1)
    coverage         : 100.0%  answered / asked — the silent-zero detector
    format compliance: 100.0%  parsed without the _KEY_ALIASES rescue
    enum violations  : 0.0 per run
      READ THIS: the low-confidence answers are not the wrong ones.
    MISS: 'DELETE ME' -> UNKNOWN, golden says TEST
```

Replays a committed cassette, so it needs no key and no network.

```bash
make agent-cost
```

```
  month     agent                   runs  bill  replay       in      out    total     secs
  2026-08   classify_categories        2     1       1      921      770    1,691     42.8
  2026-08   propose_quality_rules      1     1       0    4,857    1,348    6,205     61.0
  TOTAL                                3     2       1    5,778    2,118    7,896    103.8
```

The replayed run is recorded but excluded from every sum — counting it would bill one
call twice. No currency figure, because no rate is committed anywhere in the repo.

```bash
uv run python -m analysis.duplicates      # ~13s
```

Ends with the refusal to merge 823 "duplicates" on evidence that measures as noise.

---

## 10. `make agents-dry` must not touch the reviewed seed

This was a real bug — it overwrote `seeds/category_map.csv` with 39 rows, silently,
exit 0. Verify the fix:

```bash
md5 -q seeds/category_map.csv          # note the hash   (Linux: md5sum)
make agents-dry
md5 -q seeds/category_map.csv          # must be identical
ls -la agent_output/category_map.dry_run.csv
```

```
  dry run — wrote 39 rows to .../agent_output/category_map.dry_run.csv
```

---

## 11. A corrected redelivery is detected, not silently dropped

Make a copy of the source with three costs changed, under the **same filename** — bronze
is keyed on `(source_file, source_row)`, so the name is what makes it a redelivery:

```bash
mkdir -p /tmp/corrected
python3 - <<'PY'
import csv, pathlib
rows = list(csv.DictReader(open("data/raw_tickets.csv", newline="", encoding="utf-8")))
for r in rows[:3]:
    r["cost"] = "99999.99"
with open("/tmp/corrected/raw_tickets.csv", "w", newline="", encoding="utf-8") as fh:
    w = csv.DictWriter(fh, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
PY

TURGON_DATA_FILE=/tmp/corrected/raw_tickets.csv uv run python -m pipeline.run --stage bronze
```

```
WARNING pipeline.bronze: raw_tickets.csv: 3 row(s) arrived with DIFFERENT content at a
line number already loaded. NOTHING WAS OVERWRITTEN — bronze holds what arrived first.
source_row [1, 2, 3]. If the correction should be published, load it as a new
source_file version

  bronze  ok  10,280  0  0.46
      inserted=0 already_present=10280 malformed=0 content_changed=3 table_total=10280
```

Confirm the row really was not overwritten:

```bash
docker exec turgon-postgres psql -U turgon -d tickets -c \
  "SELECT source_row, cost FROM bronze.tickets WHERE source_row <= 3 ORDER BY source_row;"
```

`content_changed=3`, and `cost` is still the original. That is the design: bronze holds
what arrived, and publishing a correction stays a human decision.

**Undo:** nothing to undo — nothing was written.

---

## 12. The human-in-the-loop gate, and the drift alarm catching it

The best single screenshot here: two independent features proving each other.

Strip one countersignature from the seed so the confidence gate withholds it:

```bash
python3 - <<'PY'
import csv, io, pathlib
p = pathlib.Path("seeds/category_map.csv")
rows = list(csv.DictReader(p.open(newline="", encoding="utf-8")))
for r in rows:
    if r["raw_value"] == "Misc":
        r["countersigned_by"] = ""; r["countersign_reason"] = ""
buf = io.StringIO(); w = csv.DictWriter(buf, fieldnames=list(rows[0]))
w.writeheader(); w.writerows(rows); p.write_text(buf.getvalue(), encoding="utf-8")
PY

uv run python -m pipeline.run --stage silver
```

```
WARNING pipeline.transform: category gate: 1 model mapping(s) in category_map.csv
WITHHELD — 'Misc' -> GENERAL (confidence 0.80 is below the 0.90 floor). Their tickets
keep the raw value and are flagged category_unmapped. To admit one, a human checks the
mapping and puts their name in `countersigned_by` on that row.

INFO pipeline.transform: loaded 53 category mappings (1 withheld by the confidence gate)

WARNING pipeline.silver: FLAG DRIFT — category_unmapped: 5 -> 181 rows,
0.05% -> 1.76% of the load, +3520.0% relative (threshold +/-20%)

  silver  ok  10,280  10,280  0.86
      flagged=8190 clean=2090 DRIFT=1 vs run 96: category_unmapped=+3520%
```

The gate withholds one mapping; 176 tickets fall to `category_unmapped`; the drift alarm
catches it independently and names the flag and the size of the move.

**Undo:**

```bash
git checkout seeds/category_map.csv
make run
```

---

## 13. The grain gate refuses to build gold on a broken silver

```bash
docker exec turgon-postgres psql -U turgon -d tickets -c \
  "DELETE FROM silver.tickets WHERE ctid IN (SELECT ctid FROM silver.tickets LIMIT 7);"

uv run python -m pipeline.run --stage gold
```

```
ERROR pipeline.run: pipeline FAILED: bronze has 10,280 rows, silver has 10,273. Silver
is one row per bronze row by definition, so the transform dropped or duplicated rows.
GOLD WAS NOT REBUILT — it still reflects the last silver load that was known good.

  gold  skipped  -  -  0.00
```

Gold keeps serving the last good answer rather than a fresh wrong one.

**Undo:** `make run`

---

## 14. Generate a 50,000-row delivery

```bash
uv run python -m scripts.generate_sample --rows 50000
```

```
  wrote 50,000 rows to data/sample_50k.csv  (seed 20260812)
  9.9 MB

  DEFECT RATES — the claim this generator makes about itself:
                                source    sample    delta
  blank cost                   25.65%    25.66%   +0.01%
  sentinel sla (999/0/-1)      10.21%    10.25%   +0.03%
  blank priority               10.51%    10.53%   +0.02%
  duplicate claim               8.01%     7.89%   -0.11%
  broken ticket_id              0.25%     0.24%   -0.01%
  test row marker               0.09%     0.09%   +0.01%
  distinct TKT- ids                      49,878
```

It resamples **whole rows** from the real file, so every co-occurrence survives — swapped
category/description, sentinel costs, status disagreeing with resolution notes. Only
`ticket_id` and the duplicate-claim targets are re-minted, because sampling those would
invent defects the source does not have. Seeded, so the file is byte-reproducible.

The CSV is gitignored; the generator is committed.

---

## 15. Land it beside the original — the second-delivery paths

```bash
TURGON_DATA_FILE=data/sample_50k.csv uv run python -m pipeline.run
```

```
  bronze       ok            50,000     50,000     2.46
      inserted=50000 already_present=0 malformed=0 content_changed=0 table_total=60280
  silver       ok            60,280     60,280     4.30
      flagged=47879 clean=12401 drift=none vs run 5
  gold         ok            60,148      3,413     0.16
      ops_scorecard=3150 sla_performance=72 cost_by_building=191
  grain gate: bronze 60,280 == silver 60,280  OK
  total:      6.92s
```

(`make tags` on this database reports `tags=26 new=13 unchanged=13` — one tag row per
column *per delivery*, which is the second-delivery path.)

What this demonstrates, at roughly 6× the data:

- **It adds rather than replaces.** `table_total=60280`, because bronze is keyed on
  `(source_file, source_row)`.
- **`make tags` reports `tags=26`** — one tag row per column *per delivery*,
  `new=13 unchanged=13`. A column's shapes are a property of the file that carried it.
- **The grain gate holds** over a population it has never seen.
- **`drift=none` is the generator validating itself.** The resampled flag shares stayed
  within the 20% threshold, which is the strongest available evidence that the sample has
  the same defect profile as the source.
- **Gold view row counts do not move** (3,150 / 72 / 191) while coverage rises to 60,148 —
  the views are aggregates, so more tickets fill the same buckets.

To make the drift alarm fire on purpose, land a drifted file under a **new** name:

```bash
uv run python -m scripts.generate_sample --rows 50000 --drift --seed 7 \
    --out data/sample_50k_v2.csv
TURGON_DATA_FILE=data/sample_50k_v2.csv uv run python -m pipeline.run
```

`--drift` blanks a further tenth of the costs (25.65% → 33.14%), which moves the
`cost_invalid` share past the threshold.

---

## 16. Reset

The test suite is pinned to the canonical 10,280-row delivery, so after step 15 it will
fail until you reset:

```bash
make clean && make up && make run && make test-all      # back to 800 passed
```

---

## Do you need an OpenRouter key?

**No.** Every step above — 0 through 16 — was run with `OPENROUTER_API_KEY` unset, and
that is the design rather than a convenience: `pipeline.run` never imports
`pipeline.agents`, and `tests/test_run.py` asserts the import graph, because a docstring
is not a constraint. The agents' output is a committed CSV that silver reads off disk
like any other seed.

Exactly three targets need a key, and each fails legibly and non-zero without one rather
than hanging or half-running:

| Target | Without a key |
|---|---|
| `make agents` | prints the deterministic split (39 of 70 by code), then `cannot reach a model: OPENROUTER_API_KEY is not set` and points at `make agents-dry`. Exit 1. |
| `make quality` | same, via `llm.complete`. Exit 1. |
| `make eval-live` / `make eval-ablation` | records the variant with an `error` field rather than a score, so "never ran" stays distinguishable from "scored 0". Exit 1. |

The keyless equivalents cover the same ground for a reviewer:

```bash
make agents-dry     # the classification agent's deterministic half — 39 of 70 labels
make quality-dry    # the data-quality agent's input: the full bronze profile
make eval           # scores the classification prompt off a committed cassette
```

`make quality-dry` is the interesting one. It prints the profile that *would* have been
sent to the model — per-column null and disguised-null rates, sentinels, length
percentiles and value shapes — which is how you judge whether the agent's answer was
worth the call without making it. Sample of what it shows for `sla_hours`:

```
COLUMN sla_hours
  missing    : null=0 blank=2040 disguised=3086 (30.0%) total_missing=30.0%
  sentinels  : 'N/A'=1032 'NULL'=14
  numeric*   : parses=7194 min=-1 max=999 mean=104.0
  top values : ''=2040 '48'=1267 '24'=1252 '8'=1238 '4'=1194 '72'=1193 'N/A'=1032 '999'=557 '0'=484
  shapes     : '##'=3712 '#'=2916 ''=2040 'A/A'=1032 '###'=557 'A*4'=14 '-#'=9
```

`.env.example` documents the variable, but nothing in Python reads a `.env` file — there
is no dotenv dependency. docker compose reads it for `${TURGON_PG_PORT}` substitution;
set the key yourself with `export OPENROUTER_API_KEY=sk-or-...` if you want the three
live targets.

## What is deliberately not testable here

- The two ablation prompts have never been scored against a live model. `make eval`
  reports them as `NOT SCORED: no recorded reply` rather than as 0%, because a variant
  that never ran and a variant that scored nothing are different claims.
- CI runs no step that reads a secret, so nothing above is covered by a green build that
  would not also be covered on a laptop with no key.
