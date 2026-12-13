.PHONY: install test test-integration lint fmt run worker db-init up down

install:
	python -m pip install -e ".[dev]"

test:
	pytest -q -m "not integration"

test-integration:
	pytest -q -m integration

lint:
	ruff check .
	ruff format --check .

fmt:
	ruff format .

run:
	uvicorn ingest_workers.api:app --reload --port 8000

worker:
	python -m ingest_workers.worker

db-init:
	python -m ingest_workers.db

up:
	docker compose up -d

down:
	docker compose down -v
