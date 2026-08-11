.PHONY: up down run test agents clean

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
