from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from .models import Document, Job, JobStatus


@dataclass(frozen=True)
class JobRef:
    id: UUID
    status: str


async def create_or_get_job(
    session: AsyncSession,
    idempotency_key: str,
    payload: dict[str, Any],
) -> JobRef:
    """Insert a job or return the existing one for the same idempotency key.

    ``ON CONFLICT ... DO NOTHING RETURNING`` returns no row on conflict, which
    makes concurrent duplicate requests return ``None``. The ``DO UPDATE``
    variant locks the conflicting row and always returns it, so every request
    in the race gets the same ``job_id``.
    """

    statement = (
        pg_insert(Job)
        .values(
            idempotency_key=idempotency_key,
            payload=payload,
            status=JobStatus.queued.value,
        )
        .on_conflict_do_update(
            index_elements=[Job.idempotency_key],
            set_={"updated_at": func.now()},
        )
        .returning(Job.id, Job.status)
    )
    row = (await session.execute(statement)).one()
    await session.commit()
    return JobRef(id=row.id, status=row.status)


async def get_job_with_document(
    session: AsyncSession,
    job_id: UUID,
) -> tuple[Job | None, Document | None]:
    job = await session.get(Job, job_id)
    if job is None:
        return None, None
    document = await session.scalar(select(Document).where(Document.job_id == job_id))
    return job, document
