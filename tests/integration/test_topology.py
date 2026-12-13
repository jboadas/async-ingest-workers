from __future__ import annotations

import aio_pika
import pytest
from testcontainers.community.rabbitmq import RabbitMqContainer

from ingest_workers.topology import Topology, declare_topology

pytestmark = pytest.mark.integration


def _amqp_url(container: RabbitMqContainer) -> str:
    host = container.get_container_host_ip()
    port = container.get_exposed_port(container.port)
    return f"amqp://{container.username}:{container.password}@{host}:{port}/"


async def test_retry_queues_have_fixed_ttl_and_dlx(
    rabbitmq_container: RabbitMqContainer,
) -> None:
    topology = Topology(retry_delays=(5, 15, 45))
    connection = await aio_pika.connect_robust(_amqp_url(rabbitmq_container))
    async with connection:
        channel = await connection.channel()
        handles = await declare_topology(channel, topology)

        assert set(handles.retry_queues) == set(topology.retry_queues)
        for delay, name in zip(topology.retry_delays, topology.retry_queues, strict=True):
            arguments = handles.retry_queues[name].arguments
            assert arguments["x-message-ttl"] == delay * 1000
            assert arguments["x-dead-letter-exchange"] == topology.exchange
            assert arguments["x-dead-letter-routing-key"] == "jobs"


async def test_declaring_topology_twice_is_idempotent(
    rabbitmq_container: RabbitMqContainer,
) -> None:
    topology = Topology(retry_delays=(5, 15, 45))
    connection = await aio_pika.connect_robust(_amqp_url(rabbitmq_container))
    async with connection:
        channel = await connection.channel()
        await declare_topology(channel, topology)
        handles = await declare_topology(channel, topology)
        assert handles.jobs.name == topology.jobs_queue
        assert handles.dlq.name == topology.dlq
