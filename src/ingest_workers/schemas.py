from __future__ import annotations

from uuid import UUID

from pydantic import BaseModel, Field


class DocumentCreate(BaseModel):
    idempotency_key: str = Field(
        min_length=1,
        max_length=200,
        pattern=r"^[A-Za-z0-9._:-]+$",
        examples=["ingest-2026-12-13-0001"],
    )
    text: str = Field(min_length=1)
    metadata: dict[str, str] = Field(default_factory=dict)


class JobAccepted(BaseModel):
    job_id: UUID
    status: str


class JobRead(BaseModel):
    job_id: UUID
    status: str
    attempts: int
    error: str | None = None
    sha256: str | None = None
