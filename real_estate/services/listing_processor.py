import asyncio
import logging
from collections.abc import Awaitable, Callable
from uuid import UUID

from botocore.exceptions import BotoCoreError, ClientError

from real_estate.services.bronze import BronzeStorage, InvalidSnapshot, bronze_key
from real_estate.constants import (
    LISTING_LEASE_SECONDS,
    LISTING_MAX_ATTEMPTS,
    LISTING_RETRY_BASE_SECONDS,
    LISTING_RETRY_MAX_SECONDS,
    OLX_SOURCE,
)
from real_estate.models.fetch_jobs import FetchJob
from real_estate.repositories.fetch_jobs import FetchJobRepository
from real_estate.services.target import DownloadRefused, DownloadRetry

logger = logging.getLogger(__name__)


class ListingJobProcessor:
    def __init__(
        self,
        jobs: FetchJobRepository,
        storage: BronzeStorage,
        crawl: Callable[[FetchJob], Awaitable[None]],
    ):
        self._jobs = jobs
        self._storage = storage
        self._crawl = crawl

    async def process(self, job_id: UUID) -> bool:
        """Return whether the delivery can be acknowledged instead of dead-lettered."""
        while True:
            job = await self._jobs.claim(job_id, LISTING_LEASE_SECONDS)
            if job is not None:
                await self._process_claim(job)
                continue
            state = await self._jobs.state(job_id)
            if state is None or state.status == "failed":
                return False
            if state.status == "captured":
                return True
            await asyncio.sleep(max(0.1, state.wait_seconds))

    async def _process_claim(self, job: FetchJob) -> None:
        try:
            if job.source != OLX_SOURCE:
                raise DownloadRefused(f"Unsupported source: {job.source!r}")

            if not await self._storage.exists(job):
                if job.attempts > LISTING_MAX_ATTEMPTS:
                    raise DownloadRefused("listing attempts exhausted")

                await self._crawl(job)
        except Exception as exc:
            await self._finish_claim(job, exc)
            return
        await self._finish_claim(job, None)

    async def _finish_claim(self, job: FetchJob, error: BaseException | None) -> None:
        if isinstance(error, (DownloadRefused, InvalidSnapshot)):
            await self._record_failure(job, str(error), None)
            return
        if isinstance(error, DownloadRetry):
            await self._record_failure(
                job, str(error), retry_delay(job.attempts, error.retry_after)
            )
            return
        if isinstance(error, (BotoCoreError, ClientError)):
            await self._record_failure(
                job, f"Bronze storage: {type(error).__name__}", retry_delay(job.attempts)
            )
            return
        if error is not None:
            raise error
        if await self._jobs.capture(job, bronze_key(job)):
            logger.info(
                "listing_captured run_id=%s job_id=%s capture_id=%s source=%s",
                job.run_id,
                job.job_id,
                job.capture_id,
                job.source,
            )

    async def process_batch(
        self,
        job_ids: list[UUID],
        crawl_batch: Callable[
            [list[FetchJob]], Awaitable[dict[UUID, BaseException | None]]
        ],
        completed: Callable[[UUID, bool], Awaitable[None]],
    ) -> None:
        active: dict[UUID, FetchJob] = {}
        processing = asyncio.create_task(
            self._process_batch(job_ids, crawl_batch, completed, active)
        )
        renewal = asyncio.create_task(self._renew_leases(active))
        try:
            done, _ = await asyncio.wait(
                {processing, renewal}, return_when=asyncio.FIRST_COMPLETED
            )
            if renewal in done:
                await renewal
                raise RuntimeError("Listing lease renewal stopped unexpectedly")
            await processing
            if renewal.done():
                await renewal
        finally:
            for task in (processing, renewal):
                if not task.done():
                    task.cancel()
            await asyncio.gather(processing, renewal, return_exceptions=True)

    async def _process_batch(
        self,
        job_ids: list[UUID],
        crawl_batch: Callable[
            [list[FetchJob]], Awaitable[dict[UUID, BaseException | None]]
        ],
        completed: Callable[[UUID, bool], Awaitable[None]],
        active: dict[UUID, FetchJob],
    ) -> None:
        pending = set(job_ids)
        unexpected: list[Exception] = []
        while pending:
            claims: list[FetchJob] = []
            wait_seconds: list[float] = []
            for job_id in tuple(pending):
                job = await self._jobs.claim(job_id, LISTING_LEASE_SECONDS)
                if job is None:
                    state = await self._jobs.state(job_id)
                    if state is None or state.status == "failed":
                        await completed(job_id, False)
                        pending.remove(job_id)
                    elif state.status == "captured":
                        await completed(job_id, True)
                        pending.remove(job_id)
                    else:
                        wait_seconds.append(max(0.1, state.wait_seconds))
                    continue
                active[job.job_id] = job
                try:
                    if job.source != OLX_SOURCE:
                        raise DownloadRefused(f"Unsupported source: {job.source!r}")
                    if await self._storage.exists(job):
                        await self._finish_claim(job, None)
                        active.pop(job.job_id)
                    elif job.attempts > LISTING_MAX_ATTEMPTS:
                        raise DownloadRefused("listing attempts exhausted")
                    else:
                        claims.append(job)
                except Exception as exc:
                    try:
                        await self._finish_claim(job, exc)
                    except Exception as unexpected_error:
                        unexpected.append(unexpected_error)
                        pending.remove(job_id)
                    finally:
                        active.pop(job.job_id, None)

            if claims:
                results = await crawl_batch(claims)
                for job in claims:
                    try:
                        await self._finish_claim(job, results[job.job_id])
                    except Exception as exc:
                        unexpected.append(exc)
                        pending.remove(job.job_id)
                    finally:
                        active.pop(job.job_id, None)
            elif pending and wait_seconds:
                await asyncio.sleep(min(wait_seconds))
        if unexpected:
            raise unexpected[0]

    async def _renew_leases(self, active: dict[UUID, FetchJob]) -> None:
        while True:
            await asyncio.sleep(LISTING_LEASE_SECONDS / 3)
            for job in list(active.values()):
                renewed = await self._jobs.renew(job, LISTING_LEASE_SECONDS)
                if not renewed and active.get(job.job_id) == job:
                    raise RuntimeError(f"Lost lease for listing job {job.job_id}")

    async def _record_failure(
        self, job: FetchJob, error: str, delay: int | None
    ) -> None:
        if await self._jobs.fail(job, error, delay):
            logger.warning(
                "listing_attempt_failed run_id=%s job_id=%s capture_id=%s source=%s "
                "attempt=%s retry_seconds=%s error=%s",
                job.run_id,
                job.job_id,
                job.capture_id,
                job.source,
                job.attempts,
                delay,
                error,
            )


def retry_delay(attempts: int, retry_after: int | None = None) -> int | None:
    if (
        attempts >= LISTING_MAX_ATTEMPTS
        or (retry_after or 0) > LISTING_RETRY_MAX_SECONDS
    ):
        return None
    return max(LISTING_RETRY_BASE_SECONDS * 2 ** (attempts - 1), retry_after or 0)
