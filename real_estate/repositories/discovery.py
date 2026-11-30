import json
from collections.abc import Mapping
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from real_estate.constants import (
    LISTING_FETCH_ROUTING_KEY,
    LISTING_FETCH_SCHEMA_VERSION,
    OLX_SOURCE,
)

_TARGET_VALUES = """
    SELECT source_url_key, url
    FROM jsonb_to_recordset(CAST(:listings AS jsonb)) AS entry(source_url_key text, url text)
"""
_TARGET_UPSERT = """
    INSERT INTO crawl.targets AS target (source, source_url_key, url)
    SELECT CAST(:source AS text), source_url_key, url FROM incoming ORDER BY source_url_key
    ON CONFLICT (source, source_url_key) DO UPDATE SET
        url = CASE WHEN EXCLUDED.last_seen_at >= target.last_seen_at
                   THEN EXCLUDED.url ELSE target.url END,
        first_seen_at = LEAST(EXCLUDED.first_seen_at, target.first_seen_at),
        last_seen_at = GREATEST(EXCLUDED.last_seen_at, target.last_seen_at)
"""
_UPSERT_TARGETS = text(f"WITH incoming AS ({_TARGET_VALUES}) {_TARGET_UPSERT}")

# Explicit immediate scheduling remains available to existing callers of register_page.
_REGISTER_PAGE = text(f"""
    WITH incoming AS ({_TARGET_VALUES}), registered AS (
        {_TARGET_UPSERT}
        RETURNING id
    ), jobs AS (
        INSERT INTO crawl.fetch_jobs (id, target_id, run_id, capture_id)
        SELECT gen_random_uuid(), id, :run_id, gen_random_uuid()
        FROM registered ORDER BY id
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


class DiscoveryRepository:
    def __init__(self, engine: AsyncEngine):
        self._engine = engine

    async def upsert_targets(self, listings: Mapping[str, str]) -> int:
        if not listings:
            return 0
        records = [{"source_url_key": key, "url": url} for key, url in listings.items()]
        async with self._engine.begin() as connection:
            result = await connection.execute(
                _UPSERT_TARGETS, {"listings": json.dumps(records), "source": OLX_SOURCE}
            )
        return result.rowcount

    async def register_page(self, run_id: UUID, listings: Mapping[str, str]) -> int:
        if not listings:
            return 0

        records = [{"source_url_key": key, "url": url} for key, url in listings.items()]
        async with self._engine.begin() as connection:
            result = await connection.execute(
                _REGISTER_PAGE,
                {
                    "run_id": run_id,
                    "listings": json.dumps(records),
                    "source": OLX_SOURCE,
                    "routing_key": LISTING_FETCH_ROUTING_KEY,
                    "schema_version": LISTING_FETCH_SCHEMA_VERSION,
                },
            )
        return result.rowcount
