from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from real_estate.constants import (
    BRONZE_READY_ROUTING_KEY,
    BRONZE_READY_SCHEMA_VERSION,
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

_CLAIM = text("""
    UPDATE crawl.fetch_jobs AS job
    SET status = 'running',
        attempts = attempts + 1,
        next_attempt_at = NULL,
        lease_expires_at = clock_timestamp() + make_interval(secs => :lease_seconds)
    FROM crawl.targets AS target
    WHERE job.id = :job_id AND target.id = job.target_id
      AND (
        job.status = 'pending'
        OR (job.status = 'retry_wait' AND job.next_attempt_at <= clock_timestamp())
        OR (job.status = 'running' AND job.lease_expires_at <= clock_timestamp())
      )
    RETURNING job.id AS job_id, job.run_id, job.capture_id, job.attempts,
              target.source, target.url
""")
_STATE = text("""
    SELECT status,
           GREATEST(0, EXTRACT(EPOCH FROM (
               COALESCE(next_attempt_at, lease_expires_at) - clock_timestamp()
           ))) AS wait_seconds
    FROM crawl.fetch_jobs WHERE id = :job_id
""")
_CAPTURE = text("""
    WITH completed AS (
        UPDATE crawl.fetch_jobs
        SET status = 'captured', raw_key = :raw_key, last_error = NULL,
            next_attempt_at = NULL, lease_expires_at = NULL
        WHERE id = :job_id AND status = 'running' AND attempts = :attempts
        RETURNING capture_id
    ), events AS (
        SELECT gen_random_uuid() AS event_id, capture_id FROM completed
    )
    INSERT INTO crawl.outbox (event_id, routing_key, payload)
    SELECT event_id, :routing_key,
           jsonb_build_object('schema_version', CAST(:schema_version AS integer),
                              'event_id', event_id, 'capture_id', capture_id,
                              'source', CAST(:source AS text), 'raw_key', CAST(:raw_key AS text))
    FROM events
""")
_FAILURE = text("""
    UPDATE crawl.fetch_jobs
    SET status = CASE WHEN CAST(:retry_seconds AS double precision) IS NULL THEN 'failed' ELSE 'retry_wait' END,
        last_error = :error,
        lease_expires_at = NULL,
        next_attempt_at = clock_timestamp() + make_interval(secs => CAST(:retry_seconds AS double precision))
    WHERE id = :job_id AND status = 'running' AND attempts = :attempts
""")
_SOURCE_LOCK = text("SELECT pg_try_advisory_lock(hashtext(:scope))")
_SOURCE_UNLOCK = text("SELECT pg_advisory_unlock(hashtext(:scope))")


@dataclass(frozen=True)
class FetchJob:
    job_id: UUID
    run_id: UUID
    capture_id: UUID
    attempts: int
    source: str
    url: str


@dataclass(frozen=True)
class FetchState:
    status: str
    wait_seconds: float


class FetchJobRepository:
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

    async def claim(self, job_id: UUID, lease_seconds: int) -> FetchJob | None:
        async with self._engine.begin() as connection:
            result = await connection.execute(
                _CLAIM, {"job_id": job_id, "lease_seconds": lease_seconds}
            )
            row = result.mappings().one_or_none()
        return FetchJob(**row) if row is not None else None

    async def state(self, job_id: UUID) -> FetchState | None:
        async with self._engine.connect() as connection:
            result = await connection.execute(_STATE, {"job_id": job_id})
            row = result.one_or_none()
        return FetchState(row.status, float(row.wait_seconds)) if row else None

    async def capture(self, job: FetchJob, raw_key: str) -> bool:
        async with self._engine.begin() as connection:
            result = await connection.execute(
                _CAPTURE,
                {
                    "job_id": job.job_id,
                    "attempts": job.attempts,
                    "raw_key": raw_key,
                    "source": job.source,
                    "routing_key": BRONZE_READY_ROUTING_KEY,
                    "schema_version": BRONZE_READY_SCHEMA_VERSION,
                },
            )
        return result.rowcount == 1

    async def fail(self, job: FetchJob, error: str, retry_seconds: int | None) -> bool:
        async with self._engine.begin() as connection:
            result = await connection.execute(
                _FAILURE,
                {
                    "job_id": job.job_id,
                    "attempts": job.attempts,
                    "error": error,
                    "retry_seconds": retry_seconds,
                },
            )
        return result.rowcount == 1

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
