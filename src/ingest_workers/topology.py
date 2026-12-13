from __future__ import annotations

from dataclasses import dataclass

from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel, AbstractExchange, AbstractQueue


@dataclass(frozen=True)
class Topology:
    exchange: str = "ingest"
    jobs_queue: str = "ingest.jobs"
    dlx: str = "ingest.dlx"
    dlq: str = "ingest.dlq"
    retry_delays: tuple[int, ...] = (5, 15, 45)

    @property
    def retry_queues(self) -> tuple[str, ...]:
        return tuple(f"ingest.retry.{delay}s" for delay in self.retry_delays)

    def retry_queue(self, attempt: int) -> str:
        index = min(max(attempt, 1), len(self.retry_delays)) - 1
        return f"ingest.retry.{self.retry_delays[index]}s"


@dataclass(frozen=True)
class TopologyHandles:
    exchange: AbstractExchange
    dlx: AbstractExchange
    jobs: AbstractQueue
    retry_queues: dict[str, AbstractQueue]
    dlq: AbstractQueue


async def declare_topology(
    channel: AbstractChannel,
    topology: Topology,
) -> TopologyHandles:
    """Declare exchanges and queues.

    Retry queues have a fixed TTL and dead-letter back to the main exchange.
    Per-message TTL in a single queue is intentionally avoided: a long-delay
    message at the head would block shorter-delay messages behind it.
    """

    exchange = await channel.declare_exchange(topology.exchange, ExchangeType.DIRECT, durable=True)
    dlx = await channel.declare_exchange(topology.dlx, ExchangeType.DIRECT, durable=True)

    jobs = await channel.declare_queue(topology.jobs_queue, durable=True)
    await jobs.bind(exchange, routing_key="jobs")

    retry_queues: dict[str, AbstractQueue] = {}
    for delay, queue_name in zip(topology.retry_delays, topology.retry_queues, strict=True):
        retry_queue = await channel.declare_queue(
            queue_name,
            durable=True,
            arguments={
                "x-message-ttl": delay * 1000,
                "x-dead-letter-exchange": topology.exchange,
                "x-dead-letter-routing-key": "jobs",
            },
        )
        await retry_queue.bind(exchange, routing_key=queue_name)
        retry_queues[queue_name] = retry_queue

    dead_letter_queue = await channel.declare_queue(topology.dlq, durable=True)
    await dead_letter_queue.bind(dlx, routing_key="dlq")

    return TopologyHandles(
        exchange=exchange,
        dlx=dlx,
        jobs=jobs,
        retry_queues=retry_queues,
        dlq=dead_letter_queue,
    )
