from ingest_workers.config import Settings


def test_retry_delays_are_parsed_in_order() -> None:
    settings = Settings(retry_delays="5, 15,45")
    assert settings.retry_delay_seconds == (5, 15, 45)


def test_empty_retry_delays_are_rejected() -> None:
    settings = Settings(retry_delays=" ")
    try:
        _ = settings.retry_delay_seconds
    except ValueError as exc:
        assert "INGEST_RETRY_DELAYS" in str(exc)
    else:
        raise AssertionError("empty retry delays should raise ValueError")
