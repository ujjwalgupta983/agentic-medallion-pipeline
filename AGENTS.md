# AGENTS.md — orientation for AI coding agents

Read this before changing anything. It is short on architecture (the [README](README.md) has that)
and long on **the invariants that break silently**, because those are what an agent gets wrong.

---

## What this repo is

A medallion pipeline over 10,280 deliberately messy support tickets:
`bronze → silver → gold` (plus an opt-in `column_tags` stage), Postgres 16, Python 3.12, uv, pytest. Two LLM agents sit
**beside** the pipeline and are run by hand; their output is a committed CSV.

It is an assignment submission, which changes what "good" means here: **the written reasoning is
part of the deliverable.** A correct change with a thin comment is a worse contribution than the same
change with the alternative-rejected and flip-condition written out.

## Setup

```bash
uv sync --all-extras --python 3.12
docker compose up -d --wait     # Postgres on host port 5434
make run                        # populate; needed by 202 integration tests
```

No API key is needed for anything you will normally do. Only `make agents`, `make quality`,
`make eval-live` and `make eval-ablation` call a model.

## Verify before you claim done

```bash
make lint        # ruff check, then mypy. Fail-fast: mypy does not run if ruff fails.
                 # Gates COMPLEXITY (C901) and statements (PLR0915), not just style —
                 # so a function that grows past the limit fails the build
make test        # 535 unit tests, no database
make test-all    # 786 tests
make coverage    # 95% statement coverage, if you want to check you did not drop it
```

---

## Invariants — breaking one of these is the failure mode that does not raise

**1. `pipeline.run` must never import `pipeline.agents`.**
The pipeline makes zero network calls by construction. `tests/test_run.py` asserts the import graph
statically *and* in a subprocess, because a docstring is not a constraint. If you need agent logic in
the pipeline path, lift the shared part into a module under `pipeline` (see `pipeline/shapes.py`,
which exists for exactly this reason) — never import across the boundary.

**2. Silver has exactly as many rows as bronze.**
Enforced three times: pre-commit inside `silver.load`, independently in `run.check_grain`, and as a
primary key. A join fan-out or a dropped row raises nothing and makes every downstream aggregate
wrong by an amount nobody can reconstruct. Do not "fix" a failing grain gate by relaxing it.

**3. A bad field is blanked and named in `quality_flags`. The row survives.**
This is the central rule of the whole transform. Never drop, never reject, never merge. If you are
tempted to filter rows out, you are writing a different pipeline.

**4. Bronze is append-only and holds what arrived.**
`ON CONFLICT ... DO NOTHING`. A corrected redelivery is *detected and counted* (`content_changed`),
never overwritten. Do not switch to `DO UPDATE`.

**5. No metric ships without its denominator on the same row.**
`gold.verify()` re-derives each business view's coverage at build time and fails the build on a
mismatch. When you add a metric, add its population beside it.

**6. `gold.pipeline_health` must stay out of `GOLD_VIEWS`.**
`GOLD_VIEWS` drives `verify()`, which demands a ticket denominator. `pipeline_health` reads the run
log, not tickets. Adding it fails every build. This is documented in three places and pinned by a
test; the next person to add a gold view will hit it.

**7. `bronze._insert_batch` requires `page_size >= len(batch)`.**
`rowcount` reflects only the last page, so a tuned page size silently corrupts the insert count that
the idempotency claim rests on. The guard raises with the remedy named.

**8. Countersignatures must survive regeneration.**
`transform.load_category_map` withholds a model-decided mapping below `CONFIDENCE_FLOOR = 0.9` unless
`countersigned_by` is set. `categories.write_seed` reads the existing seed before overwriting so
`make agents` cannot delete the evidence the gate depends on. A gate whose evidence a re-run deletes
is not a gate.

**9. Two test files TRUNCATE, and both restore. Do not copy one without its teardown.**
`tests/test_hostile_inputs.py` and `tests/test_accuracy_oracle.py` land generated deliveries, so
they wipe bronze and silver and put the canonical one back in a module fixture — which must end in
`conn.rollback()`, because the restore's own counts are reads and leaving that transaction open
fails every later test through `conftest.end_transaction`. Both mistakes have already been made
here once each.

**Know which kind of test you are writing.** Most of this suite is REGRESSION: it pins numbers that
came out of the pipeline, so it catches change but would go green forever over a rule that was wrong
from the first commit. `test_accuracy_oracle.py` is an ORACLE: the delivery is generated so the
right answer is known independently, and expectations are arithmetic done in the test, never by
calling `transform.py`. It found a bug no regression test could — see its docstring. If you change a
cleaning rule, add the oracle case, not just the pinned count.

**10. The triage agent writes exactly ONE table and never bronze/silver/gold.**
`public.triage_verdicts`, enforced by a test that greps the module for writes to any other
relation. It proposes patches; a human applies them. The reason is measured, not stylistic: 2 of
the 12 rules the quality agent proposed were wrong and one would have left `-1` live in a SUMmed
column. It also stays out of `make run` — see invariant 1.

**11. `tests/fixtures/category_golden.csv` is deliberately frozen.**
It is a byte copy of an earlier state of the seed. Tests rely on it *not* tracking the live seed. Do
not regenerate it.

**12. `column_tags` is in `STAGES` but not `DEFAULT_STAGES`, on purpose.**
It costs ~0.5s of a ~1.3s run and nothing in `src/`, `sql/` or `analysis/` reads
`bronze.column_tags`. Do not "fix" `make run` by putting it back; the flip condition is the first
consumer. It must stay in `STAGES` because the summary table orders rows by `STAGES.index`.

**13. `config.EXPECTED_ROWS = 10_280` pins the test suite to the canonical delivery.**
Loading a second file (e.g. the 50k sample) makes the suite fail until you
`make clean && make up && make run`. That is expected, not a bug.

---

## House style

- **Comments explain WHY**, name the alternative that was rejected, and give the condition that would
  flip the decision. Prose, not notes. Read two neighbouring modules before writing one.
- **Every number in a comment must be measured**, with the command that produced it. Never estimate a
  figure and never copy one from another comment — several were found to be wrong that way, which is
  why `tests/test_profile_expectations.py` now asserts the load-bearing ones against the live table.
  If you cite a number, add or update its assertion there.
- **Line length 100.** `ruff format` is deliberately NOT run — it would reflow 20 of 44 files because
  100 is a ceiling to the checker and a target to the formatter, and this code is hand-wrapped nearer
  88. Do not run it.
- **Tests have long, sentence-like names** and assert the reasoning, not just the value. Integration
  tests carry the `integration` marker and take the `conn` fixture.
- **No new third-party dependencies.** The repo argues a dependency must earn its place, and deleted
  two that did not. If you need one for a throwaway dev script, use `uv run --with <pkg>` so it
  never enters `pyproject.toml` at all.
- **A guard is not verified until you have watched it fail.** Remove it, run the test, see red, put it
  back. Several tests in this repo were written that way and say so.

---

## Where things are

```
src/pipeline/run.py            the single entrypoint = the DAG, meant to read in one screen
src/pipeline/bronze.py         landing: JSONB keyed by name, redelivery detection
src/pipeline/shapes.py         the value-shape alphabet, shared by tagger and profiler
src/pipeline/column_tags.py    metadata tagging from value shapes — OPT-IN, not in DEFAULT_STAGES
src/pipeline/transform.py      ALL cleaning — pure, no database, testable without Postgres
src/pipeline/silver.py         load, grain invariant, flag counts, drift alarm
src/pipeline/gold.py           view application, verification, health renderer
src/pipeline/agents/           profiler, three agents, OpenRouter client, eval harness, cassette
src/pipeline/agents/triage.py  the only agentic one: tools + a loop + memory
sql/                           schema.sql · silver.sql · gold.sql · column_tags.sql ·
                               agent_runs.sql · triage.sql
prompts/*.md                   versioned prompts — v2 plus two unrun ablations
seeds/category_map.csv         the classification agent's reviewed output; decided_by is provenance
scripts/                       dev tools: sample generator, dataflow GIF. Not part of the package
analysis/duplicates.py         the standalone duplicate-claims investigation
docs/                          layers · agents · duplicates · scope · dimensional-model · REVIEW
```

## Traps that have already caught someone

- **`.mypy_cache` corrupts under concurrent access.** Running several agents that each invoke `mypy`
  against the same cache produced 7 phantom `Module "pipeline" has no attribute ...` errors that two
  agents each blamed on the other's new file. `rm -rf .mypy_cache` before believing such an error.
- **`db.run_stage` commits.** Tests that use it leave permanent rows in `public.pipeline_runs`. A test
  asserting a count for a stage name must use a name nothing else writes, or it will pass alone and
  fail under the full suite.
- **Single-file `mypy` invocations report import-untyped noise** for `pipeline.*`, because
  `files = [...]` in `pyproject.toml` is what makes `src` resolvable. Run bare `uv run mypy`.
- **`make agents-dry` used to overwrite the reviewed seed** because the caller passed no path and the
  default was `SEED_FILE`. A comment claimed a guard existed; there was none. Declaring a constant is
  not the same as passing it.

## Working with others in this tree

If several agents run in parallel, take **exclusive file ownership** and do not touch a file you do
not own — describe the change you want instead. Give each agent its own database
(`DATABASE_URL=...:5434/tickets_<name>`) so integration tests do not fight over `TRUNCATE` locks.
