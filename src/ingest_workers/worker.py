from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from uuid import UUID

import aio_pika
from aio_pika import DeliveryMode, Message
from aio_pika.abc import (
    AbstractExchange,
    AbstractIncomingMessage,
)
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .config import Settings, get_settings
from .db import build_engine, build_session_factory
from .models import Document, Job, JobStatus
from .topology import Topology, declare_topology

logger = logging.getLogger(__name__)


async def _process_job(session: AsyncSession, job: Job) -> None:
    if job.status == JobStatus.done.value:
        return

    job.status = JobStatus.processing.value
    job.attempts += 1
    await session.commit()

    text = str(job.payload.get("text", ""))
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()

    existing = await session.scalar(select(Document).where(Document.job_id == job.id))
    if existing is None:
        session.add(Document(job_id=job.id, sha256=digest, text=text))

    job.status = JobStatus.done.value
    job.error = None
    await session.commit()


async def _retry_or_fail(
    message: AbstractIncomingMessage,
    exchange: AbstractExchange,
    dlx: AbstractExchange,
    session_factory: async_sessionmaker[AsyncSession],
    topology: Topology,
    settings: Settings,
    job_id: UUID,
    error: Exception,
) -> None:
    async with session_factory() as session:
        job = await session.get(Job, job_id)
        if job is None:
            await message.ack()
            return

        job.error = str(error)
        if job.attempts >= settings.max_attempts:
            job.status = JobStatus.failed.value
            await session.commit()
            await dlx.publish(
                Message(
                    body=message.body,
                    headers={"x-retry-count": job.attempts},
                    delivery_mode=DeliveryMode.PERSISTENT,
                ),
                routing_key="dlq",
            )
        else:
            await session.commit()
            await exchange.publish(
                Message(
                    body=message.body,
                    headers={"x-retry-count": job.attempts},
                    delivery_mode=DeliveryMode.PERSISTENT,
                ),
                routing_key=topology.retry_queue(job.attempts),
            )

    await message.ack()


async def handle_message(
    message: AbstractIncomingMessage,
    exchange: AbstractExchange,
    dlx: AbstractExchange,
    session_factory: async_sessionmaker[AsyncSession],
    topology: Topology,
    settings: Settings,
) -> None:
    try:
        body = json.loads(message.body)
        job_id = UUID(body["job_id"])
    except (ValueError, KeyError, TypeError):
        logger.exception("invalid message body")
        await dlx.publish(
            Message(
                body=message.body,
                headers={"x-retry-count": 0},
                delivery_mode=DeliveryMode.PERSISTENT,
            ),
            routing_key="dlq",
        )
        await message.ack()
        return

    async with session_factory() as session:
        job = await session.get(Job, job_id)
        if job is None:
            logger.warning("job %s not found; dropping message", job_id)
            await message.ack()
            return

        try:
            await _process_job(session, job)
        except Exception as exc:
            logger.exception("job %s failed", job_id)
            await session.rollback()
            try:
                await _retry_or_fail(
                    message=message,
                    exchange=exchange,
                    dlx=dlx,
                    session_factory=session_factory,
                    topology=topology,
                    settings=settings,
                    job_id=job_id,
                    error=exc,
                )
            except Exception:
                logger.exception("could not publish retry for job %s", job_id)
                await message.nack(requeue=True)
            return

    await message.ack()


async def run_worker() -> None:
    settings = get_settings()
    topology = Topology(retry_delays=settings.retry_delay_seconds)
    engine = build_engine(settings.database_url)
    session_factory = build_session_factory(engine)

    connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    try:
        async with connection:
            channel = await connection.channel()
            await channel.set_qos(prefetch_count=10)
            handles = await declare_topology(channel, topology)
            await handles.jobs.consume(
                lambda message: handle_message(
                    message=message,
                    exchange=handles.exchange,
                    dlx=handles.dlx,
                    session_factory=session_factory,
                    topology=topology,
                    settings=settings,
                )
            )
            logger.info("worker consuming from %s", topology.jobs_queue)
            await asyncio.Future()
    finally:
        await engine.dispose()


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
