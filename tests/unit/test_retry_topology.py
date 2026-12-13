from ingest_workers.topology import Topology


def test_retry_queue_names_follow_delays() -> None:
    topology = Topology(retry_delays=(5, 15, 45))
    assert topology.retry_queues == (
        "ingest.retry.5s",
        "ingest.retry.15s",
        "ingest.retry.45s",
    )


def test_retry_queue_selection_is_clamped() -> None:
    topology = Topology(retry_delays=(5, 15, 45))
    assert topology.retry_queue(1) == "ingest.retry.5s"
    assert topology.retry_queue(2) == "ingest.retry.15s"
    assert topology.retry_queue(3) == "ingest.retry.45s"
    assert topology.retry_queue(4) == "ingest.retry.45s"
    assert topology.retry_queue(0) == "ingest.retry.5s"


def test_custom_retry_delays_are_reflected_in_queue_names() -> None:
    topology = Topology(retry_delays=(7,))
    assert topology.retry_queues == ("ingest.retry.7s",)
    assert topology.retry_queue(1) == "ingest.retry.7s"
    assert topology.retry_queue(99) == "ingest.retry.7s"
