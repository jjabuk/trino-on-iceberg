.DEFAULT_GOAL := help
.PHONY: help setup up down reset data load sql nb notebooks export test test-integration lint format check clean

-include .env
export

# Two weeks of the shop.
FROM ?= 2026-01-25
TO   ?= 2026-02-07
# Sail reads the files itself: ./data is mounted into its container (docker-compose.yml).
GEN  := uv run python -m clickstream_gen --out data
CLI  := uv run python -m trino_on_iceberg

help: ## Show available targets
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-17s %s\n", $$1, $$2}'

setup: ## Install the locked dependencies into .venv
	uv sync

.env:
	cp .env.example .env

up: .env ## Start Garage, Polaris, Sail and Trino; create the bucket and the catalog
	docker compose up -d --build --wait
	./infra/garage/init.sh
	uv run python infra/polaris/init_catalog.py

down: ## Stop the stack (data volumes are kept)
	docker compose down

reset: ## Stop the stack and DELETE its data volumes
	docker compose down -v

data: ## Write the event files of days FROM..TO with clickstream-gen (default 2026-01-25..2026-02-07)
	$(GEN) --from $(FROM) --to $(TO)

load: ## Sail writes the shop's tables (lakehouse.shop.*) from the files in data/
	$(CLI) load

sql: ## A SQL editor in the terminal (Harlequin) on Trino, with every table in its catalog pane
	uv run harlequin -a trino -h $(TRINO_HOST) -p $(TRINO_PORT) -U harlequin --catalog lakehouse --schema shop

nb: ## Open the notebooks in marimo (needs make up)
	uv run marimo edit notebooks

notebooks: ## Run every notebook and solution as a script: each assert must hold
	@for nb in notebooks/*.py notebooks/solutions/*.py; do \
		echo "== $$nb"; uv run python $$nb > /dev/null || exit 1; \
	done

export: ## Run the notebooks and write them as HTML into docs/, for GitHub Pages (needs make up, make data and make load)
	mkdir -p docs && touch docs/.nojekyll
	for nb in notebooks/[0-9]*.py; do \
	  uv run marimo export html "$$nb" -o "docs/$$(basename "$$nb" .py).html" -f || exit 1; \
	done
	{ echo '<!DOCTYPE html><html><head><meta charset="utf-8"><title>$(notdir $(CURDIR)) notebooks</title></head><body>'; \
	  echo '<h1>$(notdir $(CURDIR))</h1><p>The notebooks, run and exported. Source: <a href="https://github.com/jjabuk/$(notdir $(CURDIR))">github.com/jjabuk/$(notdir $(CURDIR))</a></p><ul>'; \
	  for nb in notebooks/[0-9]*.py; do \
	    name=$$(basename "$$nb" .py); \
	    title=$$(grep -m1 -E '^ *# ' "$$nb" | sed -E 's/^ *# //'); \
	    echo "<li><a href=\"$$name.html\">$$title</a></li>"; \
	  done; \
	  echo '</ul></body></html>'; } > docs/index.html

test: ## Unit tests (no stack needed)
	uv run pytest -q

test-integration: ## Integration tests on the running stack (make up)
	uv run pytest -q -m integration

lint: ## Lint with ruff
	uv run ruff check .

format: ## Format with ruff
	uv run ruff format .

check: lint test ## Lint, format check and unit tests
	uv run ruff format --check .

clean: ## Remove generated data and caches
	rm -rf data .pytest_cache .ruff_cache
