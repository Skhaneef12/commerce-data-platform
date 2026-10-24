# Common commands. Run from the repo root.
PY ?= python3
COMPOSE = docker compose
RUN = $(COMPOSE) run --rm tools

.PHONY: install lint test test-fast docs up down seed day produce pipeline backfill benchmark logs clean

install:        ## Local dev install (Python 3.11, Java 17)
	$(PY) -m pip install -e ".[dev]"

lint:
	ruff check src tests tools orchestration

test-fast:      ## Unit + Spark tests without Delta jars (no internet needed)
	SPARK_DELTA_TESTS=0 pytest -q

test:           ## Everything, including Delta MERGE/SCD2 and the end-to-end pipeline test
	pytest -q

docs:           ## Regenerate docs/source-to-target-mapping.md from the mapping YAML
	$(PY) tools/render_mapping_docs.py

up:             ## Build images and start the whole local platform
	cp -n .env.example .env 2>/dev/null || true
	$(COMPOSE) up -d --build

seed:           ## Create + load the Oracle source and drop today's CRM file
	$(RUN) seed_oracle
	$(RUN) export_crm

day:            ## Simulate one day of source changes (status updates, new orders, profile edits)
	$(RUN) seed_oracle --incremental
	$(RUN) export_crm --date $$(date -u +%F)

produce:        ## Stream events into Kafka for 10 minutes
	$(RUN) produce_events --duration 600

pipeline:       ## Run the daily pipeline once, end to end, outside Airflow
	$(RUN) ingest_oracle
	$(RUN) ingest_crm
	$(RUN) build_silver --date $$(date -u +%F) --full
	$(RUN) run_quality --layer silver
	$(RUN) build_mdm
	$(RUN) build_gold --date $$(date -u +%F) --full
	$(RUN) run_quality --layer gold
	$(RUN) publish_mongo
	$(RUN) check_slos --scope batch

backfill:       ## Example Airflow backfill of one week
	$(COMPOSE) exec airflow airflow dags backfill -s 2026-10-01 -e 2026-10-07 commerce_daily

benchmark:      ## Spark optimization benchmarks (broadcast, pruning, skew, compaction)
	$(RUN) benchmark

logs:
	$(COMPOSE) logs -f streaming

down:
	$(COMPOSE) down

clean:          ## Stop and delete all local data (lake, Oracle, Mongo)
	$(COMPOSE) down -v
