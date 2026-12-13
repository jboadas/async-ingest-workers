import pytest
from pydantic import ValidationError

from ingest_workers.schemas import DocumentCreate


def test_valid_document_payload() -> None:
    payload = DocumentCreate(
        idempotency_key="ingest-2026-12-13-0001",
        text="hello",
        metadata={"source": "test"},
    )
    assert payload.metadata == {"source": "test"}


def test_idempotency_key_rejects_spaces() -> None:
    with pytest.raises(ValidationError):
        DocumentCreate(idempotency_key="not valid", text="hello")


def test_text_cannot_be_empty() -> None:
    with pytest.raises(ValidationError):
        DocumentCreate(idempotency_key="valid-key", text="")


def test_metadata_defaults_to_empty_dict() -> None:
    payload = DocumentCreate(idempotency_key="valid-key", text="hello")
    assert payload.metadata == {}


def test_idempotency_key_length_boundary() -> None:
    DocumentCreate(idempotency_key="a" * 200, text="hello")
    with pytest.raises(ValidationError):
        DocumentCreate(idempotency_key="a" * 201, text="hello")
