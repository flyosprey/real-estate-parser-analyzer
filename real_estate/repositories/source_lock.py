from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

_SOURCE_LOCK = text("SELECT pg_try_advisory_lock(hashtext(:scope))")
_SOURCE_UNLOCK = text("SELECT pg_advisory_unlock(hashtext(:scope))")


class SourceWorkerLock:
    def __init__(self, engine: AsyncEngine):
        self._engine = engine

    @asynccontextmanager
    async def source_worker(self, source: str) -> AsyncIterator[None]:
        scope = {"scope": f"listing-scraper:{source}"}
        async with self._engine.connect() as connection:
            if not await connection.scalar(_SOURCE_LOCK, scope):
                raise RuntimeError(f"A listing scraper is already running for {source}")
            try:
                await connection.commit()
                yield
            finally:
                await connection.execute(_SOURCE_UNLOCK, scope)
