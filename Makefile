.PHONY: help up down setup demo test lint
.DEFAULT_GOAL := help
PYTHON := python3

up: ## Start Docker
	docker compose up -d

down: ## Stop Docker
	docker compose down -v

setup: ## Init catalog
	$(PYTHON) scripts/setup_catalog.py
	$(PYTHON) scripts/create_tables.py

demo: schema-evolution partition-evolution time-travel maintenance branching metadata

schema-evolution: ## Schema evolution
	$(PYTHON) -m lakehouse.schema_evolution

partition-evolution: ## Partition evolution
	$(PYTHON) -m lakehouse.partition_evolution

time-travel: ## Time travel queries
	$(PYTHON) -m lakehouse.time_travel

maintenance: ## Table maintenance
	$(PYTHON) -m lakehouse.maintenance

compact: ## Compaction only
	$(PYTHON) scripts/maintenance_job.py --compact

expire-snapshots: ## Expire snapshots
	$(PYTHON) scripts/maintenance_job.py --expire

branching: ## Branching and WAP
	$(PYTHON) -m lakehouse.branching

metadata: ## Table metadata
	$(PYTHON) -m lakehouse.metadata

test: ## Run tests
	$(PYTHON) -m pytest tests/ -v

test-unit: ## Unit tests
	$(PYTHON) -m pytest tests/ -v -m unit

lint: ## Lint
	ruff check src/ tests/
	mypy src/

clean: ## Clean
	rm -rf build/ dist/ *.egg-info .pytest_cache
