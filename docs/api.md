# API contract

Base URL: `http://localhost:8000`. JSON only. No authentication.

## `GET /health/live`

Liveness. Does not touch dependencies.

```json
{"status": "ok"}
```

## `GET /health/ready`

Readiness. Runs `SELECT 1` against PostgreSQL.

- `200`: `{"status": "ok"}`
- `503`: `{"detail": "database unavailable"}`

## `POST /documents`

Idempotent ingestion. The same `idempotency_key` returns the same `job_id` and
does not create a second job.

### Request

```json
{
  "idempotency_key": "ingest-2026-12-13-0001",
  "text": "hello",
  "metadata": {"source": "curl"}
}
```

| Field | Type | Rules |
|---|---|---|
| `idempotency_key` | string | 1–200 chars, `^[A-Za-z0-9._:-]+$` |
| `text` | string | min 1 char |
| `metadata` | object<string,string> | optional, default `{}` |

### Response

`202 Accepted`:

```json
{
  "job_id": "4b0f6f8e-7b2a-4b7e-9f0e-0b8a2d6f3c11",
  "status": "queued"
}
```

Errors:

| Status | Body | Meaning |
|---|---|---|
| `422` | FastAPI validation shape | Invalid JSON/field values |
| `503` | `{"detail":"queue unavailable"}` | Broker publish failed |

With `INGEST_RABBITMQ_ENABLED=false`, the API uses a null publisher: the job is
stored but no message is published.

## `GET /documents/{job_id}`

`job_id` is a UUID.

### Response

`200`:

```json
{
  "job_id": "4b0f6f8e-7b2a-4b7e-9f0e-0b8a2d6f3c11",
  "status": "done",
  "attempts": 1,
  "error": null,
  "sha256": "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
}
```

`status` is one of `queued`, `processing`, `retry`, `done`, `failed`.
`error` and `sha256` are nullable.

Errors:

| Status | Body | Meaning |
|---|---|---|
| `404` | `{"detail":"job not found"}` | Unknown UUID |
| `422` | FastAPI validation shape | `job_id` is not a UUID |

## Idempotency SQL

```sql
INSERT INTO jobs (...) VALUES (...)
ON CONFLICT (idempotency_key)
DO UPDATE SET updated_at = EXCLUDED.updated_at
RETURNING id, status;
```

`DO NOTHING RETURNING` is not equivalent: it returns no row on conflict.

## Out of scope

No authentication, pagination, batch endpoint, admin queue inspection or real
cloud deployment.
