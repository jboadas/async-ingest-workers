from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest
from httpx import AsyncClient
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ingest_workers.models import Job

pytestmark = pytest.mark.integration


def _payload(key: str) -> dict[str, object]:
    return {
        "idempotency_key": key,
        "text": "hello from the idempotency test",
        "metadata": {"source": "pytest"},
    }


async def test_concurrent_duplicates_create_one_job(
    client: AsyncClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    key = f"race-{uuid4()}"
    responses = await asyncio.gather(
        *(client.post("/documents", json=_payload(key)) for _ in range(20))
    )

    assert all(response.status_code == 202 for response in responses)
    job_ids = {response.json()["job_id"] for response in responses}
    assert len(job_ids) == 1

    async with session_factory() as session:
        count = await session.scalar(
            select(func.count()).select_from(Job).where(Job.idempotency_key == key)
        )
    assert count == 1


async def test_sequential_duplicate_returns_same_job(client: AsyncClient) -> None:
    key = f"seq-{uuid4()}"
    first = await client.post("/documents", json=_payload(key))
    second = await client.post("/documents", json=_payload(key))

    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["job_id"] == second.json()["job_id"]


async def test_different_keys_create_different_jobs(client: AsyncClient) -> None:
    first = await client.post("/documents", json=_payload(f"a-{uuid4()}"))
    second = await client.post("/documents", json=_payload(f"b-{uuid4()}"))

    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["job_id"] != second.json()["job_id"]


async def test_get_job_returns_queued_status(client: AsyncClient) -> None:
    created = await client.post("/documents", json=_payload(f"get-{uuid4()}"))
    job_id = created.json()["job_id"]

    response = await client.get(f"/documents/{job_id}")

    assert response.status_code == 200
    assert response.json()["job_id"] == job_id
    assert response.json()["status"] == "queued"
    assert response.json()["attempts"] == 0
