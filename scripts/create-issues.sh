#!/usr/bin/env bash
# Create the project's labels, milestones, and feature issues on GitHub.
#
# Why this is a script and not already done: this repo is reached over a *deploy key*.
# Deploy keys authorize git transport only — they carry no REST/GraphQL rights — so
# issues cannot be created from a session that only has push access.
#
# Run it once you have API auth as the account that owns the repo:
#
#   gh auth login                     # as ujjwalgupta983
#   ./scripts/create-issues.sh
#
# or with a fine-grained PAT (Issues: read & write) without touching your gh login:
#
#   GH_TOKEN=github_pat_xxx ./scripts/create-issues.sh
#
# Safe to re-run: it skips any issue whose title already exists.

set -euo pipefail

REPO="${REPO:-ujjwalgupta983/assignment-turgon}"

command -v gh >/dev/null || { echo "gh CLI not found: https://cli.github.com" >&2; exit 1; }

if ! gh api "repos/$REPO" --jq .full_name >/dev/null 2>&1; then
  cat >&2 <<EOF
Cannot reach $REPO via the GitHub API as $(gh api user --jq .login 2>/dev/null || echo "an unauthenticated user").

A deploy key is not enough — the Issues API needs an account token. Either:
  gh auth login                 # as the account that owns the repo
  GH_TOKEN=<fine-grained PAT> $0
EOF
  exit 1
fi

echo "==> Repo: $REPO"

# ---------------------------------------------------------------- labels
label() {  # name colour description
  gh label create "$1" --repo "$REPO" --color "$2" --description "$3" --force >/dev/null
  echo "    label: $1"
}
echo "==> Labels"
label bronze   "8B5A2B" "Raw ingestion layer"
label silver   "C0C0C0" "Cleaned and typed layer"
label gold     "D4AF37" "Business-ready views"
label agent    "7B68EE" "LLM agent work"
label infra    "0E8A16" "Docker, schema, tooling"
label docs     "1D76DB" "README and written deliverables"
label finding  "D93F0B" "A measured result about the data"
label decision "FBCA04" "Needs a call before work starts"

# ------------------------------------------------------------ milestones
milestone() {  # title description
  local existing
  existing=$(gh api "repos/$REPO/milestones?state=all" --jq ".[] | select(.title==\"$1\") | .number" 2>/dev/null || true)
  if [ -n "$existing" ]; then
    echo "    milestone exists: $1"
  else
    gh api "repos/$REPO/milestones" -f title="$1" -f description="$2" >/dev/null
    echo "    milestone: $1"
  fi
}
echo "==> Milestones"
milestone "M1 Foundation" "uv project, docker-compose Postgres, schema.sql (~0.9h)"
milestone "M2 Pipeline"   "bronze -> silver -> gold, transform.py, run.py (~1.8h)"
milestone "M3 Agents"     "Data Quality + Semantic Classification, and the rejected experiment (~1.1h)"
milestone "M4 Deliverable" "Duplicate finding, tests, README, clean-room verification (~0.9h)"

# ---------------------------------------------------------------- issues
issue() {  # title labels milestone   (body on stdin)
  if gh issue list --repo "$REPO" --state all --search "\"$1\" in:title" --json title \
       --jq '.[].title' 2>/dev/null | grep -qxF "$1"; then
    echo "    skip (exists): $1"
    cat >/dev/null
    return
  fi
  gh issue create --repo "$REPO" --title "$1" --label "$2" --milestone "$3" --body-file - >/dev/null
  echo "    created: $1"
}
echo "==> Issues"

issue "Scaffold project and stand up Postgres" "infra" "M1 Foundation" <<'EOF'
`uv` project pinning **Python 3.12** and **pandas >=2.2**. System Python is 3.9.18 and pandas is 1.3.3 — both too old.

- [ ] `pyproject.toml` — python 3.12, pandas>=2.2, psycopg2-binary, anthropic, pydantic, pytest
- [ ] `docker-compose.yml` — one Postgres 16 service, named volume, healthcheck
- [ ] `Makefile` — `up`, `run`, `test`, `agents`
- [ ] Copy the CSV verbatim to `data/raw_tickets.csv` and commit it (a reviewer cloning the repo must be able to run it)

**Verify:** `docker compose ps` healthy; `wc -l data/raw_tickets.csv` -> 10281.
EOF

issue "Write sql/schema.sql with CHECK constraints as the validation layer" "infra" "M1 Foundation" <<'EOF'
Three schemas (`bronze`, `silver`, `gold`) plus `public.pipeline_runs`, in one readable file.

`CHECK` constraints are the whole validation layer — the database physically refuses bad data, which is stronger than a Python validator someone can forget to call. This is also what removes the argument for Pandera and Great Expectations.

- [ ] `CHECK sla_hours IN (4,8,24,48,72)`
- [ ] `CHECK cost_usd >= 0`
- [ ] `category` and `priority` restricted to their canonical lists
- [ ] Three gold objects as **plain views**, not materialized

Plain views avoid `REFRESH` ordering, the `CONCURRENTLY` unique-index requirement, and first-run-on-empty-database failure.

**Verify:** applies twice with no error.
EOF

issue "Bronze: ingest 10,280 rows as TEXT with lineage" "bronze" "M2 Pipeline" <<'EOF'
All 13 columns as `TEXT`, nothing cast, nothing trimmed.

**Read with `dtype=str, keep_default_na=False`.** Without it, pandas turns `sla_hours` into `float64` and collapses `''`, `N/A` and `NULL` into one indistinguishable `NaN` — three cleaning policies depend on telling those apart.

- [ ] 4 lineage columns: `source_file`, `source_row`, `ingested_at`, `row_hash`
- [ ] PK `(source_file, source_row)`; `ON CONFLICT DO NOTHING`
- [ ] Load via `psycopg2.extras.execute_values`

**Verify:** 10,280 rows; run twice -> still 10,280; a row with `cost = 'TBD'` survives as that literal string.

Note: the row hash will find **zero** duplicates on this file. That is a finding to report honestly, not a bug to hide — see #the duplicates issue.
EOF

issue "transform.py: all cleaning, no database" "silver" "M2 Pipeline" <<'EOF'
Pure functions — a DataFrame goes in, a DataFrame comes out, and it never opens a connection. That is what makes every rule testable without starting Postgres.

**Dates.** Explicit format list plus a Unix-epoch branch. Do **not** use bare `to_datetime`: it silently misses 501 rows, and on pandas 1.3.3 `format='mixed'` parses **0 of 10,280 while raising nothing**. Assert >=10,200 parsed so a dependency bump fails the build instead of quietly deleting a column.

- [ ] Sentinels: `cost` (`$`/comma strip on 993 rows, negatives -> NULL, **keep 0** as a real zero), `sla_hours` (999/0/-1 -> NULL)
- [ ] Priority: 22 variants -> 5 via a plain dict. **Deliberately not an agent**
- [ ] `building`: `???` (10), `unknown` (9), `''` (6) -> `UNKNOWN`
- [ ] Column-swap repair: `len(category) > 28 AND len(description) <= 19` — fires on exactly 46, misses 0
- [ ] `is_resolved` from three ordered regexes
- [ ] One `quality_flags` column, closed vocabulary of 8 names

**Ordering is load-bearing.** All 823 duplicate notes end in `"Closing."`, so the duplicate rung must come first or every one of them is marked resolved.

**Verify:** `created_at` parses 10,250; note classifier gives 823 / 3,204 / 4,678 with zero fallthrough.
EOF

issue "Silver: load, and assert the grain invariant" "silver" "M2 Pipeline" <<'EOF'
`TRUNCATE` + `INSERT` inside one transaction. Table identity stays stable, so the dependent view and gold views never need dropping.

**The grain invariant is the highest-value check in the build:** silver row count must equal bronze row count, asserted on every run. It catches a silent join fan-out from the category-map lookup, which is the most likely way to break this pipeline.

- [ ] 17 typed columns
- [ ] Log rows in / rows out / duration per stage to `public.pipeline_runs`
- [ ] A bad field nulls a value and appends to `quality_flags` — never deletes a row

**Verify:** 10,280 rows, always.
EOF

issue "Gold: three views, each publishing its own denominator" "gold" "M2 Pipeline" <<'EOF'
House rule with no exceptions: **no metric ships without the share of tickets it actually covers, on the same row.**

- [ ] `ops_scorecard` — building x category x month, with `resolved_by_status`, `resolved_by_evidence`, and `disagreement_rate`
- [ ] `sla_performance` — with `measurable_pct`
- [ ] `cost_by_building` — with `cost_coverage_pct` (~60%)

`ops_scorecard` is the one that turns the dataset's biggest defect into its most valuable output: status and the notes disagree on 4,505 rows (43.8%), and publishing both counts side by side makes that a first-class metric instead of a number the pipeline silently picked.

Expect the two resolution counts to differ by roughly a third. That is the point, not a bug — but it means this will not match a stakeholder's own dashboard, so raw `status` is retained on every row to make that conversation tractable.

**Verify:** each view returns rows; `WHERE NOT is_test_row` excludes ~21.
EOF

issue "run.py: single entrypoint, provably idempotent" "infra" "M2 Pipeline" <<'EOF'
bronze -> silver -> gold, readable top to bottom in one screen. **Zero network calls** — the agents run separately and their output is committed, so `make run` needs no API key.

- [ ] Per-stage logging: rows in, rows out, duration
- [ ] Fail loudly on the grain invariant; do not refresh gold on a hard fail (stale-but-correct beats fresh-but-wrong)

**Verify:** `make run` twice back to back -> identical gold output.
EOF

issue "Agent 1: Data Quality profiler and rule proposer" "agent" "M3 Agents" <<'EOF'
A ~25-line deterministic profiler computes the evidence; the LLM writes the rules and the reasoning.

**Sends the ~5KB profile, never the rows.** Two consequences worth stating out loud: no PII leaves the database, and the payload is the same size whether the table holds 10,280 rows or 10 million — this agent is literally **O(1) in row count**. One call.

- [ ] `claude-opus-5` via `client.messages.parse()` with a Pydantic model
- [ ] `action` typed `Literal["FLAG","NULL","MAP"]` — `DROP` and `DELETE` are not expressible
- [ ] Mandatory `why_it_matters` citing the profile statistic that motivated the rule
- [ ] Output to `agent_output/dq_rules.json`, **proposed and never executed** — a human promotes rules into `transform.py` by hand

**Verify:** identifies `sla_hours = 999` as a disguised null and explains the 31.2h -> 104.0h consequence.

Capture the honest verdict while the numbers are fresh: what it caught that we would have flattened, what it proposed that was wrong or dangerous, and what it structurally could not see (a per-column profile cannot detect the cross-column swap).
EOF

issue "Agent 2: Semantic Classification of the 115 category strings" "agent" "M3 Agents" <<'EOF'
**Classifies the distinct value set, never the row set.** 115 strings, not 10,280 rows — that single sentence is the answer to the cost question. Per-row would cost ~\$3 today and ~\$300 at 100x, for a worse, non-deterministic result.

- [ ] Fixed 12-value enum as a Pydantic `Literal`, so an off-enum value is structurally impossible rather than merely discouraged by the prompt
- [ ] Escape hatches: `MISLANDED` (the 46 swapped rows) and `TEST` (`DELETE ME`)
- [ ] Output -> `seeds/category_map.csv` -> human review -> git -> read as a dict at runtime

**Verify:** hand-check all 115 rows and record how many were overridden (expect ~5).

Honest framing for the README: a hand-written dict is ~40 minutes and 100% correct; the agent took ~20 seconds at ~95%, and reviewing all 115 rows took nearly as long as writing them. Measured saving is 15-20 minutes. The real argument is drift — when three unseen strings arrive next month, the agent regenerates the map for \$0.0002 and the dict silently drops them into `Other`.
EOF

issue "Record the rejected priority-normalisation experiment" "agent,finding" "M3 Agents" <<'EOF'
Build the LLM priority normaliser, measure it head to head against the 22-entry dict, then **remove it from the pipeline** and keep the measurement.

Measured result: ~200x slower, costs money, and on one retry returned `"Urgent"` — outside the enum.

The failure mode matters more than the cost: a re-run that silently changes a ticket's priority is a **data-integrity bug**, not a quality issue. A dict is instant, free, deterministic, and structurally incapable of that.

The rubric explicitly asks where agents did *not* help. Deleting the evidence would be the dishonest way to answer.

**Verify:** the numbers land in the README's agent-assessment section.
EOF

issue "analysis/duplicates.py: measure the 823 duplicate claims, merge nothing" "finding" "M4 Deliverable" <<'EOF'
**The headline finding, and roughly 40 lines of code.**

823 rows declare `"Duplicate of ticket #N"`, and every pointer resolves to a real ticket ID. That looks like strong evidence. It is not — resolvability only proves the generator picked a valid number.

Corroboration against a random-pair baseline:

| Signal | Claimed pairs | Random baseline |
|---|---:|---:|
| Same building | 6.80% | 5.91% |
| Same category | **1.09%** | **1.61%** |
| Description similarity | **0.0312** | **0.0342** |
| Identical description | 1 of 823 | - |

Two independent signals land **below chance**. That is not a weak signal, it is the absence of one.

- [ ] Parse the claims, flag all 823, **merge nothing** — all 10,280 rows stay in silver and gold
- [ ] Print the comparison table so a reviewer reproduces it in one command

Merging would silently delete ~8% of the dataset by folding unrelated tickets together, and it would go undetected because the evidence disappears with the rows.

Also rejected, as a measurement rather than a taste call: embeddings / MinHash. Only 1 of 823 declared pairs shares a description, while 209 unrelated rows share a single description template — similarity search would return thousands of false positives and miss essentially every claimed pair.
EOF

issue "tests/test_transform.py" "infra" "M4 Deliverable" <<'EOF'
pytest over `transform.py` only — the pure functions where a silent bug corrupts thousands of rows rather than crashing. Testing the orchestrator or the SQL would be testing Postgres.

- [ ] Date parse counts (10,250 / 5,319 / 1,866)
- [ ] Zero note-classifier fallthrough (823 / 3,204 / 4,678)
- [ ] Grain preservation
- [ ] Bronze string fidelity (`'TBD'` stays `'TBD'`; `''` stays distinct from `'N/A'`)
- [ ] `quality_flags` vocabulary is closed

**Verify:** `make test` green.
EOF

issue "README with the four required sections" "docs" "M4 Deliverable" <<'EOF'
**The deliverable carrying the marks that code alone cannot earn.** Two of the six grading criteria — tradeoff awareness, and cost/scale thinking — can only be demonstrated in writing.

Required:
1. [ ] Architecture diagram
2. [ ] Per-agent assessment: what it does, real sample input/output, and an honest verdict **including where an agent was not worth it**
3. [ ] What changes at 100x — concrete (classify by distinct value, watermark + MERGE, partitioned aggregates), not generic
4. [ ] How to run — one command

Plus, because the brief asks for them: the cleaning rules with the measured number behind each; the policy decisions with the alternatives rejected; and the honest statement that the row hash caught 0 duplicates.

Write it at hour 3.6 against a pipeline that runs — not at hour 5 against one that nearly runs.

**Verify:** all four sections present; a colleague could run the project from the README alone.
EOF

issue "Clean-room verification and final push" "infra" "M4 Deliverable" <<'EOF'
Confirmed working, not hoped working.

- [ ] Wipe volumes, `docker compose up`, run end to end from zero
- [ ] `data/raw_tickets.csv` is byte-identical to the original (assert its sha256)
- [ ] No secrets committed — `.env` ignored, no keys anywhere in history
- [ ] Push and confirm the remote reflects it

**Verify:** fresh-clone run succeeds; `git status` clean; remote HEAD matches local.
EOF

issue "DECISION: restore entity extraction, or document the cut?" "decision,agent" "M3 Agents" <<'EOF'
The simplification **cut floor / room / equipment-ID extraction**: 2,657 rows mention a floor, 1,448 a room, 671 an equipment ID like `H-011`.

It was cut because no gold view groups by those fields, so they would have been three columns nobody reads. That is a defensible reason and also a slightly convenient one — **"entity extraction" is named explicitly in the brief's agent (c) bullet.**

It is ~15 lines of regex to restore, and regex is the right tool here: these are rigid patterns, not judgements, so an LLM would be strictly worse.

Options:
- **A** — restore it (~15 min) and add the columns to silver
- **B** — leave it cut and state the reason plainly in the README

Needs a decision before Agent 2 is built.
EOF

echo
echo "==> Done. https://github.com/$REPO/issues"
