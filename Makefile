.PHONY: help setup test test-integration lint up down produce summary logs dlq-list dlq-replay clean

PYTHON ?= python3.12
STREAM ?= .venv/bin/fnb-stream
EVENTS ?= 200
SEED ?= 42
START_INDEX ?= 1
ARGS ?=

help:
	@echo "Targets:"
	@echo "  setup             Create .venv and install project + dev dependencies"
	@echo "  test              Run fast unit tests (no Kafka/Postgres needed)"
	@echo "  test-integration  Start kafka+postgres, run integration tests"
	@echo "  lint              Run Ruff"
	@echo "  up                Start Kafka, Postgres, init and consumer (docker compose)"
	@echo "  produce           Produce a demo batch (EVENTS=200 SEED=42 START_INDEX=1)"
	@echo "  summary           Print sink summary from Postgres"
	@echo "  dlq-list          List dead letters (ARGS=\"--unreplayed --error unknown_venue\")"
	@echo "  dlq-replay        Replay dead letters (ARGS=\"--id 4 --fix venue_id=V01 --dry-run\")"
	@echo "  logs              Follow consumer logs"
	@echo "  down              Stop Compose stack"
	@echo "  clean             Remove caches and local build artifacts"

setup:
	$(PYTHON) -m venv .venv
	.venv/bin/python -m pip install --upgrade pip
	.venv/bin/python -m pip install -e ".[dev]"

test:
	.venv/bin/pytest -m "not integration"

test-integration:
	docker compose up -d --wait kafka postgres
	RUN_INTEGRATION=1 \
	KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
	POSTGRES_DSN=postgresql://fnb:fnb@localhost:5432/fnb_streaming \
	.venv/bin/pytest -m integration

lint:
	.venv/bin/ruff check .

up:
	docker compose up -d --build

down:
	docker compose down

produce:
	docker compose run --rm producer produce --events $(EVENTS) --seed $(SEED) --start-index $(START_INDEX)

summary:
	docker compose run --rm --no-deps consumer summary

dlq-list:
	docker compose run --rm --no-deps consumer dlq list $(ARGS)

dlq-replay:
	docker compose run --rm --no-deps consumer dlq replay $(ARGS)

logs:
	docker compose logs -f consumer

clean:
	rm -rf .pytest_cache .ruff_cache build dist *.egg-info
