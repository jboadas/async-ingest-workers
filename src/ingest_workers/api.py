from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import FastAPI, HTTPException, Request
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .config import get_settings
from .db import build_engine, build_session_factory
from .publisher import NullPublisher, Publisher, RabbitPublisher
from .repository import create_or_get_job, get_job_with_document
from .schemas import DocumentCreate, JobAccepted, JobRead
from .topology import Topology


def create_app(
    *,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    publisher: Publisher | None = None,
) -> FastAPI:
    settings = get_settings()
    engine: AsyncEngine | None = None
    if session_factory is None:
        engine = build_engine(settings.database_url)
        session_factory = build_session_factory(engine)

    if publisher is None:
        topology = Topology(retry_delays=settings.retry_delay_seconds)
        publisher = (
            RabbitPublisher(settings.rabbitmq_url, topology)
            if settings.rabbitmq_enabled
            else NullPublisher()
        )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if isinstance(app.state.publisher, RabbitPublisher):
            await app.state.publisher.connect()
        yield
        await app.state.publisher.close()
        if app.state.engine is not None:
            await app.state.engine.dispose()

    app = FastAPI(
        title="async-ingest-workers",
        version="0.1.0",
        description="Idempotent document ingestion with RabbitMQ retries and a DLQ.",
        lifespan=lifespan,
    )
    app.state.session_factory = session_factory
    app.state.publisher = publisher
    app.state.engine = engine

    @app.get("/health/live")
    async def live() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/health/ready")
    async def ready(request: Request) -> dict[str, str]:
        try:
            async with request.app.state.session_factory() as session:
                await session.execute(text("SELECT 1"))
        except Exception as exc:
            raise HTTPException(status_code=503, detail="database unavailable") from exc
        return {"status": "ok"}

    @app.post("/documents", status_code=202, response_model=JobAccepted)
    async def create_document(payload: DocumentCreate, request: Request) -> JobAccepted:
        async with request.app.state.session_factory() as session:
            ref = await create_or_get_job(
                session,
                idempotency_key=payload.idempotency_key,
                payload=payload.model_dump(),
            )

        try:
            await request.app.state.publisher.publish(ref.id)
        except Exception as exc:
            raise HTTPException(status_code=503, detail="queue unavailable") from exc

        return JobAccepted(job_id=ref.id, status=ref.status)

    @app.get("/documents/{job_id}", response_model=JobRead)
    async def read_document(job_id: UUID, request: Request) -> JobRead:
        async with request.app.state.session_factory() as session:
            job, document = await get_job_with_document(session, job_id)

        if job is None:
            raise HTTPException(status_code=404, detail="job not found")

        return JobRead(
            job_id=job.id,
            status=job.status,
            attempts=job.attempts,
            error=job.error,
            sha256=document.sha256 if document is not None else None,
        )

    return app


app = create_app()
