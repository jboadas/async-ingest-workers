from __future__ import annotations

import asyncio

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from .config import get_settings
from .models import Base


def build_engine(url: str | None = None) -> AsyncEngine:
    return create_async_engine(
        url or get_settings().database_url,
        pool_pre_ping=True,
    )


def build_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


async def init_db(engine: AsyncEngine | None = None) -> None:
    """Create tables for local development and tests.

    Production deployments should use a migration tool; this project keeps the
    first slice intentionally small.
    """

    owns_engine = engine is None
    engine = engine or build_engine()
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
    finally:
        if owns_engine:
            await engine.dispose()


async def _main() -> None:
    await init_db()
    print("database schema created")


if __name__ == "__main__":
    asyncio.run(_main())
