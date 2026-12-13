# Architecture

```mermaid
flowchart LR
    API[FastAPI /documents] -->|upsert| DB[(PostgreSQL jobs)]
    API -->|publish| EX{{ingest exchange}}
    EX --> Q[ingest.jobs] --> W[Worker]
    W -->|success| DOC[(documents)]
    W -->|failure| R5[ingest.retry.5s]
    R15[ingest.retry.15s]
    R45[ingest.retry.45s]
    R5 -->|TTL + DLX| Q
    R15 -->|TTL + DLX| Q
    R45 -->|TTL + DLX| Q
    W -->|exhausted| DLQ[(ingest.dlq)]
```

## Delivery semantics

- At-least-once. Duplicate delivery is expected and handled by the consumer.
- `jobs.idempotency_key` is unique. The upsert locks the conflicting row and
  always returns it.
- A failed attempt increments `attempts`; after `INGEST_MAX_ATTEMPTS` the job is
  marked `failed` and the message is dead-lettered.
- Retry queues use fixed TTLs to avoid head-of-line blocking from per-message
  delays.

## Limits

Reference implementation only: no HA, exactly-once delivery, production broker
operations, authentication, admin UI or cloud deployment.
