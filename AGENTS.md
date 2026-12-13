# AGENTS.md

Instructions for agents working in `async-ingest-workers`. Keep changes inside
the documented contract and verify them locally.

## Purpose

Idempotent document ingestion: FastAPI accepts a document, PostgreSQL stores the
job, RabbitMQ carries retries through fixed-TTL wait queues and a dead-letter
queue, and a worker records the result. This is a reference implementation, not
production experience.

## Commands (verified)

```bash
make install            # pip install -e ".[dev]"
make test               # unit tests, no Docker
make test-integration   # Testcontainers: PostgreSQL + RabbitMQ; needs Docker
make lint               # ruff check + ruff format --check
make fmt                # ruff format
make up                 # docker compose up -d
make db-init            # create the schema
make run                # API on :8000
make worker             # worker process
```

`REQUIRE_DOCKER=1` makes integration tests fail instead of skipping when Docker
is unavailable.

## Environment

| Variable | Default / meaning |
|---|---|
| `INGEST_DATABASE_URL` | `postgresql+asyncpg://ingest:ingest@localhost:5432/ingest` |
| `INGEST_RABBITMQ_URL` | `amqp://guest:guest@localhost:5672/` |
| `INGEST_RABBITMQ_ENABLED` | `false` by default; `true` enables real publishing |
| `INGEST_MAX_ATTEMPTS` | `4`; after this the job goes to `ingest.dlq` and is `failed` |
| `INGEST_RETRY_DELAYS` | `5,15,45` seconds; one fixed-TTL queue per value |
| `REQUIRE_DOCKER` | `1` makes integration tests hard-fail when Docker is absent |

## Invariants

- The idempotency upsert is `ON CONFLICT (idempotency_key) DO UPDATE ... RETURNING`.
  Do not switch to `DO NOTHING RETURNING`; it returns no row on conflict.
- Retry queues are `ingest.retry.5s`, `ingest.retry.15s`, `ingest.retry.45s` with
  fixed `x-message-ttl` and DLX back to `ingest.jobs`. Do not change names, TTLs
  or DLX wiring without updating the topology test.
- After `INGEST_MAX_ATTEMPTS`, the message goes to `ingest.dlq` and the job is
  marked `failed`. Delivery is at-least-once, never exactly-once.
- Malformed messages go straight to the DLQ with `x-retry-count: 0`; unknown job
  ids are acknowledged and dropped.
- Do not commit `.env`, real credentials or broker URLs with secrets.

## Validation before commit

```bash
make lint
make test
REQUIRE_DOCKER=1 make test-integration
```

## Contract and layout

- API contract: `docs/api.md`.
- `src/ingest_workers/` — API, worker, repository, publisher, topology, config.
- `tests/unit/`, `tests/integration/` — unit and Testcontainers suites.
- `docs/architecture.md` — signal/retry flow and limits.
