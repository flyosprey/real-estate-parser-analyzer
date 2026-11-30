from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from real_estate.constants import (
    BRONZE_READY_ROUTING_KEY,
    BRONZE_READY_SCHEMA_VERSION,
)
from real_estate.models.fetch_jobs import FetchJob, FetchState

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
_RENEW = text("""
    UPDATE crawl.fetch_jobs
    SET lease_expires_at = clock_timestamp() + make_interval(secs => :lease_seconds)
    WHERE id = :job_id AND status = 'running' AND attempts = :attempts
      AND lease_expires_at > clock_timestamp()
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

class FetchJobRepository:
    def __init__(self, engine: AsyncEngine):
        self._engine = engine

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

    async def renew(self, job: FetchJob, lease_seconds: int) -> bool:
        async with self._engine.begin() as connection:
            result = await connection.execute(
                _RENEW,
                {
                    "job_id": job.job_id,
                    "attempts": job.attempts,
                    "lease_seconds": lease_seconds,
                },
            )
        return result.rowcount == 1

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
