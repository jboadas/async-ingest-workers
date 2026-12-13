from __future__ import annotations

import hashlib
import json
from collections.abc import AsyncIterator
from types import SimpleNamespace
from uuid import UUID, uuid4

import aio_pika
import pytest
import pytest_asyncio
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ingest_workers import worker
from ingest_workers.config import Settings
from ingest_workers.models import Document, Job, JobStatus
from ingest_workers.topology import Topology, TopologyHandles, declare_topology
from ingest_workers.worker import handle_message

pytestmark = pytest.mark.integration

TOPOLOGY = Topology(retry_delays=(5, 15, 45))
SETTINGS = Settings(max_attempts=4, retry_delays="5,15,45")


class FakeMessage:
    """Minimal stand-in for aio_pika.IncomingMessage."""

    def __init__(self, body: bytes) -> None:
        self.body = body
        self.acked = False
        self.nacked = False

    @classmethod
    def for_job(cls, job_id: UUID) -> FakeMessage:
        return cls(json.dumps({"job_id": str(job_id)}).encode("utf-8"))

    async def ack(self) -> None:
        self.acked = True

    async def nack(self, requeue: bool = False) -> None:
        self.nacked = True


def _raise_hash_error(*args: object, **kwargs: object) -> str:
    raise RuntimeError("simulated processing failure")


@pytest_asyncio.fixture
async def handles(rabbitmq_url: str) -> AsyncIterator[TopologyHandles]:
    connection = await aio_pika.connect_robust(rabbitmq_url)
    channel = await connection.channel()
    topology_handles = await declare_topology(channel, TOPOLOGY)
    queues = [
        topology_handles.jobs,
        topology_handles.dlq,
        *topology_handles.retry_queues.values(),
    ]
    for queue in queues:
        await queue.purge()
    try:
        yield topology_handles
    finally:
        for queue in queues:
            await queue.purge()
        await connection.close()


async def _create_job(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    attempts: int = 0,
    text: str = "hello from the worker test",
) -> Job:
    async with session_factory() as session:
        job = Job(
            idempotency_key=f"worker-{uuid4()}",
            payload={"text": text},
            attempts=attempts,
        )
        session.add(job)
        await session.commit()
        return job


async def _deliver(
    job_id: UUID,
    handles: TopologyHandles,
    session_factory: async_sessionmaker[AsyncSession],
) -> FakeMessage:
    message = FakeMessage.for_job(job_id)
    await handle_message(
        message=message,  # type: ignore[arg-type]
        exchange=handles.exchange,
        dlx=handles.dlx,
        session_factory=session_factory,
        topology=TOPOLOGY,
        settings=SETTINGS,
    )
    return message


async def test_worker_marks_job_done_and_stores_digest(
    session_factory: async_sessionmaker[AsyncSession],
    handles: TopologyHandles,
) -> None:
    job = await _create_job(session_factory, text="hello worker")
    message = await _deliver(job.id, handles, session_factory)

    assert message.acked is True
    assert message.nacked is False

    async with session_factory() as session:
        stored = await session.get(Job, job.id)
        assert stored is not None
        assert stored.status == JobStatus.done.value
        assert stored.attempts == 1
        assert stored.error is None

        document = await session.scalar(select(Document).where(Document.job_id == job.id))
        assert document is not None
        assert document.sha256 == hashlib.sha256(b"hello worker").hexdigest()
        assert document.text == "hello worker"


async def test_done_job_is_acked_on_redelivery_without_duplicate_document(
    session_factory: async_sessionmaker[AsyncSession],
    handles: TopologyHandles,
) -> None:
    job = await _create_job(session_factory)

    first = await _deliver(job.id, handles, session_factory)
    second = await _deliver(job.id, handles, session_factory)

    assert first.acked is True
    assert second.acked is True

    async with session_factory() as session:
        stored = await session.get(Job, job.id)
        assert stored is not None
        assert stored.status == JobStatus.done.value
        assert stored.attempts == 1

        count = await session.scalar(
            select(func.count()).select_from(Document).where(Document.job_id == job.id)
        )
    assert count == 1


async def test_failed_job_is_sent_to_first_retry_queue(
    monkeypatch: pytest.MonkeyPatch,
    session_factory: async_sessionmaker[AsyncSession],
    handles: TopologyHandles,
) -> None:
    job = await _create_job(session_factory)
    monkeypatch.setattr(
        worker,
        "hashlib",
        SimpleNamespace(sha256=_raise_hash_error),
    )

    message = await _deliver(job.id, handles, session_factory)

    assert message.acked is True
    async with session_factory() as session:
        stored = await session.get(Job, job.id)
        assert stored is not None
        assert stored.attempts == 1
        assert stored.status == JobStatus.processing.value
        assert stored.error is not None
        assert "simulated processing failure" in stored.error

    retry_message = await handles.retry_queues["ingest.retry.5s"].get(
        no_ack=True, fail=False, timeout=2
    )
    assert retry_message is not None
    assert retry_message.headers["x-retry-count"] == 1
    assert json.loads(retry_message.body)["job_id"] == str(job.id)


async def test_exhausted_job_is_sent_to_dlq(
    monkeypatch: pytest.MonkeyPatch,
    session_factory: async_sessionmaker[AsyncSession],
    handles: TopologyHandles,
) -> None:
    job = await _create_job(session_factory, attempts=3)
    monkeypatch.setattr(
        worker,
        "hashlib",
        SimpleNamespace(sha256=_raise_hash_error),
    )

    message = await _deliver(job.id, handles, session_factory)

    assert message.acked is True
    async with session_factory() as session:
        stored = await session.get(Job, job.id)
        assert stored is not None
        assert stored.attempts == 4
        assert stored.status == JobStatus.failed.value

    dead_letter = await handles.dlq.get(no_ack=True, fail=False, timeout=2)
    assert dead_letter is not None
    assert dead_letter.headers["x-retry-count"] == 4
    assert json.loads(dead_letter.body)["job_id"] == str(job.id)


async def test_invalid_message_is_dead_lettered(
    session_factory: async_sessionmaker[AsyncSession],
    handles: TopologyHandles,
) -> None:
    message = FakeMessage(b"this is not json")
    await handle_message(
        message=message,  # type: ignore[arg-type]
        exchange=handles.exchange,
        dlx=handles.dlx,
        session_factory=session_factory,
        topology=TOPOLOGY,
        settings=SETTINGS,
    )

    assert message.acked is True
    dead_letter = await handles.dlq.get(no_ack=True, fail=False, timeout=2)
    assert dead_letter is not None
    assert dead_letter.body == b"this is not json"
    assert dead_letter.headers["x-retry-count"] == 0


async def test_unknown_job_is_acked_without_publishing(
    session_factory: async_sessionmaker[AsyncSession],
    handles: TopologyHandles,
) -> None:
    message = await _deliver(uuid4(), handles, session_factory)

    assert message.acked is True
    assert message.nacked is False
    assert await handles.dlq.get(no_ack=True, fail=False, timeout=0.2) is None
