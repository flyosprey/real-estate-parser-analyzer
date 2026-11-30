import argparse
import asyncio
import logging
from collections.abc import Awaitable, Callable
from os import environ
from uuid import UUID

from aio_pika.abc import AbstractQueue
from botocore.exceptions import BotoCoreError, ClientError
from pydantic import ValidationError
from scrapy.crawler import CrawlerProcess
from scrapy.utils.project import get_project_settings

from real_estate.bronze import (
    BronzeStorage,
    InvalidSnapshot,
    bronze_key,
)
from real_estate.constants import (
    LISTING_LEASE_SECONDS,
    LISTING_MAX_ATTEMPTS,
    LISTING_RETRY_BASE_SECONDS,
    LISTING_RETRY_MAX_SECONDS,
    OLX_SOURCE,
    SCRAPY_SETTINGS_MODULE,
)
from real_estate.events import ListingFetch
from real_estate.repositories.fetch_jobs import FetchJob, FetchJobRepository
from real_estate.target import DownloadRefused, DownloadRetry, TargetResponse

logger = logging.getLogger(__name__)


class ListingScraper:
    def __init__(
        self,
        jobs: FetchJobRepository,
        storage: BronzeStorage,
        fetch: Callable[[str], Awaitable[TargetResponse]],
        persist: Callable[[FetchJob, TargetResponse], Awaitable[None]],
    ):
        self._jobs = jobs
        self._storage = storage
        self._fetch = fetch
        self._persist = persist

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
                response = await self._fetch(job.url)
                await self._persist(job, response)
        except (DownloadRefused, InvalidSnapshot) as exc:
            await self._record_failure(job, str(exc), None)
            return
        except DownloadRetry as exc:
            await self._record_failure(
                job, str(exc), retry_delay(job.attempts, exc.retry_after)
            )
            return
        except (BotoCoreError, ClientError) as exc:
            await self._record_failure(
                job, f"Bronze storage: {type(exc).__name__}", retry_delay(job.attempts)
            )
            return

        if await self._jobs.capture(job, bronze_key(job)):
            logger.info(
                "listing_captured run_id=%s job_id=%s capture_id=%s source=%s",
                job.run_id,
                job.job_id,
                job.capture_id,
                job.source,
            )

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


async def consume(queue: AbstractQueue, scraper: ListingScraper) -> None:
    async with queue.iterator() as messages:
        async for message in messages:
            try:
                event = ListingFetch.model_validate_json(message.body)
            except ValidationError:
                logger.warning(
                    "invalid listing.fetch message id=%s", message.message_id
                )
                await message.reject(requeue=False)
                continue
            if await scraper.process(event.job_id):
                await message.ack()
            else:
                await message.reject(requeue=False)


def main() -> int:
    from real_estate.spiders.olx_target import OlxTargetSpider

    argparse.ArgumentParser(
        description="Crawl OLX listing fetch jobs into Bronze."
    ).parse_args()
    environ.setdefault("SCRAPY_SETTINGS_MODULE", SCRAPY_SETTINGS_MODULE)
    process = CrawlerProcess(get_project_settings())
    crawler = process.create_crawler(OlxTargetSpider)
    deferred = process.crawl(crawler)
    failed = []

    def record_failure(failure):
        failed.append(failure)
        logger.error("listing_spider_start_failed: %s", failure.value)

    deferred.addErrback(record_failure)
    process.start()
    return int(
        bool(
            failed or (crawler.stats and crawler.stats.get_value("finish_reason_error"))
        )
    )


if __name__ == "__main__":
    raise SystemExit(main())
