# Task list

Tracks the build against [ARCHITECTURE.md](./ARCHITECTURE.md). Every "verify" line is a
command or a count — not a feeling.

**Budget: ~4.5h.** The README is written at hour 3.6, against a pipeline that already runs.

---

## M1 — Foundation (~0.9h)

### 1. Scaffold and stand up Postgres
- `uv` project pinning **Python 3.12** and **pandas ≥2.2** (system Python is 3.9.18; pandas is 1.3.3)
- `docker-compose.yml`: one Postgres 16 service, named volume, healthcheck
- `Makefile` with four targets: `up`, `run`, `test`, `agents`
- Copy the CSV verbatim to `data/raw_tickets.csv` and commit it — a reviewer cloning the repo must be able to run it
- **Verify:** `docker compose ps` healthy; `wc -l data/raw_tickets.csv` → 10,281 (header + 10,280)

### 2. Write `sql/schema.sql`
- 3 schemas (`bronze`, `silver`, `gold`) + `public.pipeline_runs`
- **`CHECK` constraints are the validation layer**: `sla_hours IN (4,8,24,48,72)`, `cost_usd >= 0`, category and priority restricted to their canonical lists
- 3 gold objects as **plain views** — not materialized (no `REFRESH` ordering, no `CONCURRENTLY` unique-index requirement, no first-run-on-empty-DB failure)
- **Verify:** applies twice with no error (`CREATE ... IF NOT EXISTS` throughout)

---

## M2 — Pipeline (~1.8h)

### 3. Bronze: ingest with lineage
- All 13 columns as `TEXT`; read with `dtype=str, keep_default_na=False` (otherwise `sla_hours` becomes `float64` and `''`/`N/A`/`NULL` collapse into one indistinguishable `NaN`)
- 4 lineage columns: `source_file`, `source_row`, `ingested_at`, `row_hash`
- PK `(source_file, source_row)`; `ON CONFLICT DO NOTHING` for idempotency
- **Verify:** 10,280 rows; run twice → still 10,280; a row with `cost = 'TBD'` survives as the literal string

### 4. `transform.py` — all cleaning, no database
- Pure: DataFrame in, DataFrame out. Never opens a connection, so it's testable without Postgres
- Explicit date format list + Unix-epoch branch. **Not bare `to_datetime`** — it silently misses 501 rows, and on pandas 1.3.3 `format='mixed'` parses **0 of 10,280 while raising nothing**
- Assert ≥10,200 dates parsed, so a dependency bump fails the build instead of quietly deleting a column
- Sentinels: `cost` (`$`/comma strip, negatives→NULL, **keep 0**), `sla_hours` (999/0/−1→NULL)
- Priority: 22 variants → 5, via a plain dict. **Deliberately not an agent**
- `building`: `???`/`unknown`/`''` → `UNKNOWN`
- Column-swap repair: `len(category) > 28 AND len(description) <= 19` (fires on exactly 46, misses 0)
- `is_resolved` from three ordered regexes — **duplicate rung first**, since all 823 duplicate notes end in `"Closing."`
- One `quality_flags` column, closed vocabulary of 8 names
- **Verify:** `created_at` parses 10,250; note classifier gives 823 / 3,204 / 4,678 with zero fallthrough

### 5. Silver: load and assert
- `TRUNCATE` + `INSERT` in one transaction
- **Grain invariant:** silver row count == bronze row count, asserted every run
- Log rows in / rows out / duration per stage to `public.pipeline_runs`
- **Verify:** 10,280 rows; no row deleted for a bad field

### 6. Gold: three views
- `ops_scorecard` (publishes `disagreement_rate`), `sla_performance` (`measurable_pct`), `cost_by_building` (`cost_coverage_pct` ≈ 60%)
- **House rule:** no metric ships without its own denominator on the same row
- **Verify:** each view returns rows; `WHERE NOT is_test_row` excludes ~21

### 7. `run.py` — the entrypoint and the DAG
- bronze → silver → gold, readable in one screen, **zero network calls**
- **Verify:** `make run` twice back-to-back → identical gold output

---

## M3 — Agents (~1.1h)

### 8. Agent 1 — Data Quality
- ~25-line deterministic profiler (null rates, cardinality, top values, percentiles, value-shape histogram)
- Sends the **~5KB profile, never the rows** — no PII leaves the DB, and the payload is identical at 10,280 rows or 10M. **O(1) in row count**
- `claude-opus-5` via `client.messages.parse()` with a Pydantic model; `action` typed `Literal["FLAG","NULL","MAP"]` so `DROP`/`DELETE` are not expressible
- **Verify:** identifies `sla_hours = 999` as a disguised null and explains the 31.2h → 104.0h consequence

### 9. Agent 2 — Semantic Classification
- Classifies the **115 distinct category strings, never the 10,280 rows** — this is the whole cost story
- Fixed 12-value enum as a Pydantic `Literal`, so an off-enum value is structurally impossible
- Output → `seeds/category_map.csv` → human review → git → read as a dict at runtime
- **Verify:** hand-check all 115 rows; record how many were overridden (expect ~5)

### 10. Record the rejected priority experiment
- Build the LLM priority normaliser, measure it against the 22-entry dict, then **remove it from the pipeline**
- Keep the measurement: ~200× slower, costs money, returned `"Urgent"` (outside the enum) on one retry
- **Verify:** the numbers land in the README's agent-assessment section

> Note: `temperature`, `top_p`, `top_k` were **removed** on Claude Opus 5 and return a 400.
> Determinism comes from `output_config={"effort": "low"}` plus committed output, not a sampling knob.

---

## M4 — Findings and deliverable (~0.9h)

### 11. `analysis/duplicates.py` — the headline finding
- Parse the 823 `"Duplicate of ticket #N"` claims; corroborate each against a random-pair baseline
- **Flag them. Merge nothing.** All 10,280 rows stay in silver and gold
- **Verify:** reproduces same-category 1.09% vs 1.61% baseline, Jaccard 0.0312 vs 0.0342, 1 of 823 sharing a description

### 12. `tests/test_transform.py`
- pytest over `transform.py` only — the pure functions where a silent bug corrupts thousands of rows rather than crashing
- Cover: parse counts, zero note fallthrough, grain preservation, bronze string fidelity, flag vocabulary
- **Verify:** `make test` green

### 13. README — the four required sections
1. Architecture diagram
2. Per-agent assessment with real sample I/O and an **honest verdict, including where an agent wasn't worth it**
3. What changes at 100× — concrete, not generic
4. How to run — one command
- Plus: cleaning rules with the measured number behind each; the policy decisions and what was rejected; and the honest "row hash caught 0 duplicates" finding
- **Verify:** all four sections present; a colleague could run the project from the README alone

### 14. Clean-room verification and push
- Wipe volumes, `docker compose up`, run end-to-end from zero
- Confirm `data/raw_tickets.csv` is byte-identical to the original
- Confirm no secrets committed (`.env` ignored, no keys in history)
- **Verify:** fresh-clone run succeeds; `git status` clean; remote HEAD matches local

---

## Deliberately not doing

dbt · Airflow/Dagster · LangGraph/CrewAI · SQLAlchemy · Pandera · Great Expectations · Polars ·
DuckDB · materialized views · embeddings for duplicate detection · per-row LLM classification ·
a star schema · incremental loading (designed in the README, not built).

Reasons for each are in [ARCHITECTURE.md §6](./ARCHITECTURE.md#6-tooling-what-we-use-and-what-we-refused).

## Open questions

- **Entity extraction is currently cut** (floor 2,657 / room 1,448 / equipment 671 rows). It's named
  explicitly in the brief's agent (c) bullet and is ~15 lines of regex to restore. Decide before M3.
