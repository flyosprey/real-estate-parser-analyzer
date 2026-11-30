from collections.abc import Mapping
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from real_estate.constants import (
    LISTING_FETCH_ROUTING_KEY,
    LISTING_FETCH_SCHEMA_VERSION,
    OLX_SOURCE,
)
from real_estate.repositories.listing_schedule_lock import lock_listing_schedule
from real_estate.repositories.target_queries import (
    TARGET_UPSERT,
    TARGET_VALUES,
    encode_listings,
)

_REGISTER_PAGE = text(f"""
    WITH incoming AS ({TARGET_VALUES}), registered AS (
        {TARGET_UPSERT}
        RETURNING id
    ), jobs AS (
        INSERT INTO crawl.fetch_jobs (id, target_id, run_id, capture_id)
        SELECT gen_random_uuid(), registered.id, :run_id, gen_random_uuid()
        FROM registered
        WHERE NOT EXISTS (
            SELECT 1 FROM crawl.fetch_jobs AS existing
            WHERE existing.target_id = registered.id
        )
        ORDER BY registered.id
        ON CONFLICT (target_id, run_id) DO NOTHING
        RETURNING id
    ), events AS (
        SELECT gen_random_uuid() AS event_id, id AS job_id FROM jobs
    )
    INSERT INTO crawl.outbox (event_id, routing_key, payload)
    SELECT event_id, :routing_key,
           jsonb_build_object('schema_version', CAST(:schema_version AS integer), 'event_id', event_id, 'job_id', job_id)
    FROM events
""")


class PageRegistrationRepository:
    def __init__(self, engine: AsyncEngine):
        self._engine = engine

    async def register_page(self, run_id: UUID, listings: Mapping[str, str]) -> int:
        if not listings:
            return 0
        async with self._engine.begin() as connection:
            await lock_listing_schedule(connection, OLX_SOURCE)
            result = await connection.execute(
                _REGISTER_PAGE,
                {
                    "run_id": run_id,
                    "listings": encode_listings(listings),
                    "source": OLX_SOURCE,
                    "routing_key": LISTING_FETCH_ROUTING_KEY,
                    "schema_version": LISTING_FETCH_SCHEMA_VERSION,
                },
            )
        return result.rowcount
