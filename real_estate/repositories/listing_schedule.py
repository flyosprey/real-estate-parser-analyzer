from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from real_estate.constants import (
    LISTING_FETCH_ROUTING_KEY,
    LISTING_FETCH_SCHEMA_VERSION,
    OLX_SOURCE,
)

_SCHEDULE = text("""
    WITH jobs AS (
        INSERT INTO crawl.fetch_jobs (id, target_id, run_id, capture_id)
        SELECT gen_random_uuid(), target.id, :run_id, gen_random_uuid()
        FROM crawl.targets AS target
        WHERE target.source = :source
          AND NOT EXISTS (
              SELECT 1 FROM crawl.fetch_jobs AS existing
              WHERE existing.target_id = target.id
                AND existing.status IN ('pending', 'running', 'retry_wait')
          )
        ORDER BY target.id
        ON CONFLICT (target_id, run_id) DO NOTHING
        RETURNING id
    ), events AS (
        SELECT gen_random_uuid() AS event_id, id AS job_id FROM jobs
    )
    INSERT INTO crawl.outbox (event_id, routing_key, payload)
    SELECT event_id, :routing_key,
           jsonb_build_object('schema_version', CAST(:schema_version AS integer),
                              'event_id', event_id, 'job_id', job_id)
    FROM events
""")
_SCHEDULE_LOCK = text("SELECT pg_advisory_xact_lock(hashtext(:scope))")


class ListingScheduleRepository:
    def __init__(self, engine: AsyncEngine):
        self._engine = engine

    async def schedule(self, run_id: UUID) -> int:
        async with self._engine.begin() as connection:
            await connection.execute(_SCHEDULE_LOCK, {"scope": "listing-schedule:olx"})
            result = await connection.execute(
                _SCHEDULE,
                {
                    "run_id": run_id,
                    "source": OLX_SOURCE,
                    "routing_key": LISTING_FETCH_ROUTING_KEY,
                    "schema_version": LISTING_FETCH_SCHEMA_VERSION,
                },
            )
        return result.rowcount
