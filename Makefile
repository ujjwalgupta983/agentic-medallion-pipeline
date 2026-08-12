.PHONY: up down run test agents clean eval eval-live eval-ablation

up:            ## start Postgres and wait for it to be healthy
	docker compose up -d --wait

run:           ## bronze -> silver -> gold
	uv run python -m pipeline.run

test:          ## unit tests only (no database needed)
	uv run pytest -q -m "not integration"

test-all:      ## unit + integration (needs `make up`)
	uv run pytest -q

down:
	docker compose down

clean:         ## down, and delete the volume
	docker compose down -v

agents:        ## re-run the classification agent (needs OPENROUTER_API_KEY)
	uv run python -m pipeline.agents.run

agents-dry:    ## the deterministic half only — no key, no network
	uv run python -m pipeline.agents.run --dry-run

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
