.PHONY: up down run ingest ingest-dry tags test test-all coverage lint health agents \
        agents-dry agent-cost quality quality-dry triage triage-dry clean eval eval-live \
        eval-ablation

# NO .env HANDLING HERE, deliberately. `pipeline.config` loads it with python-dotenv
# and is imported by every entry point, so there is one place that reads it instead
# of two that can disagree. An earlier version of this file did the include-and-
# export dance; it worked, and then config.py made it a second source of truth for
# the same variable, which is how a stale key in one place quietly beats a fresh one
# in the other. If a non-Python recipe ever needs a secret, put the include back and
# say why here.

up:            ## start Postgres and wait for it to be healthy
	docker compose up -d --wait

run:           ## bronze -> silver -> gold
	uv run python -m pipeline.run

# ONE COMMAND for an operator. `run` is the machine and stays deterministic and
# offline; this is the person standing next to it. It loads, then reports what a
# deterministic rule cannot settle, and only reaches for a model when there is
# something new to decide. Exit 2 means a human owes the pipeline something.
ingest:        ## load, then report or investigate what changed (uses a key only if needed)
	uv run python -m pipeline.ingest

ingest-dry:    ## load and report only — never calls a model, even with a key set
	uv run python -m pipeline.ingest --dry-run

tags:          ## opt-in: derive bronze.column_tags from what has landed (no key, no network)
	uv run python -m pipeline.column_tags

# Read-only, and that is enforced rather than intended: `gold.render_health`
# takes a connection and only SELECTs, so printing the dashboard can never be a
# reason for a row to appear in the table it reports on. An observability command
# that perturbs what it observes is worse than no command.
health:        ## the run log as a dashboard: gold.pipeline_health, one row per stage
	uv run python -c "from pipeline import db, gold; print(gold.render_health(db.connect()))"

test:          ## unit tests only (no database needed)
	uv run pytest -q -m "not integration"

test-all:      ## unit + integration (needs `make up`)
	uv run pytest -q

# pytest-cov arrives EPHEMERALLY, so a measurement tool never becomes a runtime
# dependency -- the same argument as the diagram generator. Not wired into CI: a
# coverage gate on a suite this size mostly teaches people to write tests that
# raise the number, and the number here is already an outcome of the testing
# discipline rather than a target it was fitted to. Run it to check that claim.
coverage:      ## statement coverage over src/pipeline and analysis (needs `make up`)
	uv run --with pytest-cov pytest -q --cov=src/pipeline --cov=analysis \
	    --cov-report=term-missing:skip-covered

# ruff first, and mypy does not run if ruff fails. That ordering is the point,
# not an accident of Make's default: ruff's F rules are pyflakes, so an undefined
# name or a dead import is caught here, and those are precisely the faults that
# make mypy print a page of downstream noise instead of one real error. Gating
# the slow checker behind the fast one means it only ever runs on code the fast
# one has vouched for. The cost of the ordering is measured and tiny —
# `/usr/bin/time -p uv run ruff check .` is 0.03s warm, the same on `uv run mypy`
# is 0.23s with a warm cache and 3.32s after `rm -rf .mypy_cache`, over 36 source
# files — so a wasted local round trip costs a fifth of a second. Collect both
# exit codes in a shell one-liner instead if a red CI run ever hides a type error
# often enough to cost a push cycle; that would be the only shell logic in this
# file, and it has not earned its place yet.
#
# No formatter, deliberately. `ruff format` is neither run here nor checked in
# CI, because it disagrees with getting on for half the files in the tree:
# `uv run ruff format --diff .` reports "20 files would be reformatted, 24 files
# already formatted", 544 lines added and 330 removed. That is not an artefact of
# recent work — restricted to the Python files that already existed on `main`
# it is 8 of 16. The cause is that line-length = 100 is a ceiling to
# `ruff check` and a target to `ruff format`: this code is hand-wrapped nearer 88,
# so the formatter would spend those 544 lines greedily rejoining wraps that exist
# to keep a comprehension or an argument list legible beside the comment
# explaining it. Enforce it the day this repo has a second author and the wrapping
# starts to drift — but as one commit that reflows everything and is reviewed as
# nothing else, never as a check bolted onto a tree it already disagrees with.
lint:          ## ruff check + mypy — the same pair CI runs, no database, no key
	uv run ruff check .
	uv run mypy

down:
	docker compose down

clean:         ## down, and delete the volume
	docker compose down -v

agents:        ## re-run the classification agent (needs OPENROUTER_API_KEY)
	uv run python -m pipeline.agents.run

agents-dry:    ## the deterministic half only — no key, no network
	uv run python -m pipeline.agents.run --dry-run

# The SECOND agent, which had no target at all until now: quality.py's own
# docstring described the two targets it "wants" and neither existed, so the
# data-quality agent was reachable only by knowing the module path. `make help`
# and the README command table are where someone looks for what a repo can do.
quality:       ## profile bronze and propose DQ rules (needs OPENROUTER_API_KEY)
	uv run python -m pipeline.agents.quality

quality-dry:   ## the profile only — no key, no network
	uv run python -m pipeline.agents.quality --dry-run

# The cost side of the review's "good to have" #7. Reads only committed artefacts
# under agent_output/, so it needs `make up` and not a key — which is also its
# limitation: an agent run whose artefact was never committed is invisible here.
agent-cost:    ## load agent token/latency artefacts into public.agent_runs and report
	uv run python -m pipeline.agents.telemetry

# The third agent, and the only one that is actually agentic: it CHOOSES tools,
# LOOPS on what they return, and REMEMBERS what it concluded before. Outside
# `make run` on purpose -- pipeline.run makes zero network calls by construction,
# and an LLM in the nightly load turns a vendor outage into a warehouse outage.
triage:        ## explain the last run's flag drift (needs OPENROUTER_API_KEY)
	uv run python -m pipeline.agents.triage

triage-dry:    ## the drift and every tool's answer -- no key, no model
	uv run python -m pipeline.agents.triage --dry-run

eval:          ## score prompt v2 against the reviewed seed — no key, no network, CI-safe
	uv run python -m pipeline.agents.evaluate

eval-live:     ## re-score v2 against the real model, 3 runs, recording a cassette (needs OPENROUTER_API_KEY)
	uv run python -m pipeline.agents.evaluate --live --repeats 3

# The experiment prompts/classify_categories.md invites: it claims the escape
# hatches and the confidence instruction are load-bearing, and each variant
# removes exactly one of them. Live only — a cassette can only replay a reply
# someone already paid for, and no variant has ever been run.
eval-ablation: ## A/B v2 against its ablations, 3 runs each (needs OPENROUTER_API_KEY)
	uv run python -m pipeline.agents.evaluate --live --repeats 3 --variants all
