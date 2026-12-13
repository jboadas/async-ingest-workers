# async-ingest-workers

[![CI](https://github.com/jboadas/async-ingest-workers/actions/workflows/ci.yml/badge.svg)](https://github.com/jboadas/async-ingest-workers/actions/workflows/ci.yml)

Idempotent document ingestion with FastAPI, RabbitMQ and PostgreSQL.

This is a **reference implementation**, not production experience. It is built
to demonstrate a small set of backend patterns end to end:

- Idempotent `POST /documents` under concurrent retries.
- RabbitMQ retries with fixed-TTL wait queues and a dead-letter queue.
- A worker that stores a SHA-256 digest of each processed document.
- Integration tests with Testcontainers (PostgreSQL and RabbitMQ).

## Architecture

```mermaid
flowchart LR
    API[FastAPI<br/>POST /documents] -->|upsert| DB[(PostgreSQL<br/>jobs)]
    API -->|publish| EX{{ingest<br/>direct exchange}}
    EX -->|jobs| Q[ingest.jobs]
    Q --> W[Worker]
    W -->|success| DOC[(documents)]
    W -->|failure| R5[ingest.retry.5s]
    R5 -->|TTL + DLX| Q
    W -->|failure| R15[ingest.retry.15s]
    R15 -->|TTL + DLX| Q
    W -->|failure| R45[ingest.retry.45s]
    R45 -->|TTL + DLX| Q
    W -->|exhausted| DLQ[(ingest.dlq)]
```

## Quickstart

```bash
cp .env.example .env
make install
make up
make db-init
```

Run the API and the worker in separate terminals:

```bash
make run
make worker
```

The API only publishes to RabbitMQ when `INGEST_RABBITMQ_ENABLED=true`. Set
that in `.env` for the full path.

Create a document:

```bash
curl -sS -X POST http://localhost:8000/documents \
  -H 'content-type: application/json' \
  -d '{"idempotency_key":"demo-1","text":"hello","metadata":{"source":"curl"}}'
```

The response is `202` with a `job_id`. Repeat the same request: it returns the
same `job_id` and does not create a second job.

Check the job:

```bash
curl -sS http://localhost:8000/documents/<job_id>
```

## Idempotency contract

The `jobs` table has a unique `idempotency_key`. The insert uses:

```sql
INSERT INTO jobs (...) VALUES (...)
ON CONFLICT (idempotency_key)
DO UPDATE SET updated_at = EXCLUDED.updated_at
RETURNING id, status;
```

`ON CONFLICT ... DO NOTHING RETURNING` returns no row on conflict, so
concurrent duplicate requests would receive `None`. The `DO UPDATE` variant
locks the conflicting row and always returns it. The integration test sends 20
concurrent requests with the same key and asserts one row and one `job_id`.

## Retry topology

| Attempt | Queue | TTL | On expiry |
|---|---|---|---|
| 1 | `ingest.retry.5s` | 5 s | DLX → `ingest.jobs` |
| 2 | `ingest.retry.15s` | 15 s | DLX → `ingest.jobs` |
| 3 | `ingest.retry.45s` | 45 s | DLX → `ingest.jobs` |
| 4 | `ingest.dlq` | — | Manual inspection |

Each retry queue has a fixed TTL. Per-message TTL in a single queue is
intentionally avoided: a long-delay message at the head would block shorter
delays behind it. The worker sets `x-retry-count` to the current attempt count
and publishes to the next queue.

## Delivery semantics

- Delivery is **at-least-once**, not exactly-once.
- The worker is idempotent: a job already in `done` is acknowledged without
  reprocessing and without creating a second document.
- A failed attempt increments `jobs.attempts` before the error is handled.
  After `INGEST_MAX_ATTEMPTS` (default `4`), the message goes to `ingest.dlq`
  and the job is marked `failed`.
- Malformed messages (invalid JSON or missing `job_id`) go straight to the
  DLQ with `x-retry-count: 0`.
- Messages for unknown job IDs are acknowledged and dropped.

## Tests

```bash
make test              # unit tests, no Docker
make test-integration  # requires Docker
make lint
```

The integration suite uses Testcontainers and covers:

- 20 concurrent `POST /documents` requests with one idempotency key create one
  job and return one `job_id`.
- Retry queues are declared with the expected TTL and DLX arguments.
- A successful message stores the document digest exactly once.
- Redelivering a completed job does not duplicate the document.
- A processing failure lands in the first retry queue with `x-retry-count: 1`.
- An exhausted job lands in `ingest.dlq` and is marked `failed`.
- Malformed and unknown-job messages are acknowledged safely.

Integration tests are skipped locally when Docker is not available. GitHub
Actions sets `REQUIRE_DOCKER=1`, so a missing Docker daemon fails the job
instead of silently skipping the suite.


## What this demonstrates

- Async SQLAlchemy 2.0 with PostgreSQL and a real `ON CONFLICT` upsert.
- RabbitMQ topology: direct exchange, wait queues with TTL, dead-lettering.
- Idempotency under concurrent requests.
- Integration tests with ephemeral PostgreSQL and RabbitMQ containers.

## What this does not demonstrate

- Production queue operations, HA, or on-call experience.
- Exactly-once delivery across services.
- Real OCR or PDF parsing; the API receives already-extracted text.
- Kubernetes, Terraform or cloud deployment.

## License

MIT. See [LICENSE](LICENSE).

## Agent-readable layer

- [AGENTS.md](AGENTS.md) — commands, env vars, invariants.
- [llms.txt](llms.txt) — compact index for agents.
- [docs/api.md](docs/api.md) — exact request/response contract.
- [docs/architecture.md](docs/architecture.md) — retry flow and limits.
