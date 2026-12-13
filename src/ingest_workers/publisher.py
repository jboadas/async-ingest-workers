from __future__ import annotations

import json
from typing import Protocol
from uuid import UUID

import aio_pika
from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractExchange

from .topology import Topology, declare_topology


class Publisher(Protocol):
    async def publish(self, job_id: UUID) -> None: ...

    async def close(self) -> None: ...


class NullPublisher:
    """No-op publisher used by tests and by API-only deployments."""

    async def publish(self, job_id: UUID) -> None:
        return None

    async def close(self) -> None:
        return None


class RabbitPublisher:
    def __init__(self, url: str, topology: Topology) -> None:
        self._url = url
        self._topology = topology
        self._connection: AbstractConnection | None = None
        self._channel: AbstractChannel | None = None
        self._exchange: AbstractExchange | None = None

    async def connect(self) -> None:
        self._connection = await aio_pika.connect_robust(self._url)
        self._channel = await self._connection.channel()
        handles = await declare_topology(self._channel, self._topology)
        self._exchange = handles.exchange

    async def publish(self, job_id: UUID) -> None:
        if self._exchange is None:
            raise RuntimeError("RabbitPublisher.connect() must be called first")
        body = json.dumps({"job_id": str(job_id)}).encode("utf-8")
        await self._exchange.publish(
            Message(body=body, delivery_mode=DeliveryMode.PERSISTENT),
            routing_key="jobs",
        )

    async def close(self) -> None:
        if self._connection is not None:
            await self._connection.close()
            self._connection = None
            self._channel = None
            self._exchange = None
