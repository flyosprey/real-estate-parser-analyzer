from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

_NEXT_EVENT = text("""
    SELECT event_id, payload
    FROM crawl.outbox
    WHERE published_at IS NULL AND routing_key = :routing_key
    ORDER BY created_at, event_id
    LIMIT 1 FOR UPDATE SKIP LOCKED
""")
_MARK_PUBLISHED = text("""
    UPDATE crawl.outbox SET published_at = clock_timestamp() WHERE event_id = :event_id
""")


@dataclass(frozen=True)
class ClaimedOutboxEvent:
    event_id: UUID
    payload: dict[str, Any]
    _connection: AsyncConnection = field(repr=False, compare=False)

    async def mark_published(self) -> None:
        await self._connection.execute(_MARK_PUBLISHED, {"event_id": self.event_id})


class OutboxRepository:
    def __init__(self, engine: AsyncEngine):
        self._engine = engine

    @asynccontextmanager
    async def claim_next(
        self, routing_key: str
    ) -> AsyncIterator[ClaimedOutboxEvent | None]:
        """Keep the next pending event locked until the caller exits the context."""
        async with self._engine.begin() as connection:
            result = await connection.execute(_NEXT_EVENT, {"routing_key": routing_key})
            row = result.one_or_none()
            if row is None:
                yield None
            else:
                yield ClaimedOutboxEvent(row.event_id, row.payload, connection)
