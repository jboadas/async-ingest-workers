from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration.

    All variables use the ``INGEST_`` prefix, for example
    ``INGEST_DATABASE_URL`` and ``INGEST_RABBITMQ_URL``.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_prefix="INGEST_",
        extra="ignore",
    )

    database_url: str = "postgresql+asyncpg://ingest:ingest@localhost:5432/ingest"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    rabbitmq_enabled: bool = False
    max_attempts: int = 4
    retry_delays: str = "5,15,45"

    @property
    def retry_delay_seconds(self) -> tuple[int, ...]:
        delays = tuple(int(part.strip()) for part in self.retry_delays.split(",") if part.strip())
        if not delays:
            raise ValueError("INGEST_RETRY_DELAYS must contain at least one value")
        return delays


@lru_cache
def get_settings() -> Settings:
    return Settings()
