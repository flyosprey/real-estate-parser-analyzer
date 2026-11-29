import argparse
import asyncio
import logging
from contextlib import closing
from os import environ
from uuid import UUID

from aio_pika.abc import AbstractQueue
from botocore.exceptions import BotoCoreError, ClientError
from curl_cffi.requests import AsyncSession
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import create_async_engine

from infra.bootstrap import wait_for_bronze
from infra.connections import bronze_client, connect_broker, database_url
from real_estate.bronze import (
    BronzeStorage,
    InvalidSnapshot,
    ListingSnapshot,
    bronze_key,
)
from real_estate.constants import (
    LISTING_FETCH_ROUTING_KEY,
    LISTING_LEASE_SECONDS,
    LISTING_MAX_ATTEMPTS,
    LISTING_RETRY_BASE_SECONDS,
    LISTING_RETRY_MAX_SECONDS,
    LISTING_USER_AGENT,
    OLX_SOURCE,
)
from real_estate.downloaders.target import (
    DownloadRefused,
    DownloadRetry,
    TargetDownloader,
)
from real_estate.events import ListingFetch
from real_estate.repositories.fetch_jobs import FetchJob, FetchJobRepository

logger = logging.getLogger(__name__)


class ListingScraper:
    def __init__(
        self,
        jobs: FetchJobRepository,
        storage: BronzeStorage,
        downloader: TargetDownloader,
    ):
        self._jobs = jobs
        self._storage = storage
        self._downloader = downloader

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
                response = await self._downloader.fetch(job.url)
                snapshot = ListingSnapshot.from_response(job, response)
                await self._storage.put_once(job, snapshot)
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


async def run_from_cli() -> None:
    engine = create_async_engine(database_url())
    jobs = FetchJobRepository(engine)
    try:
        async with (
            jobs.source_worker(OLX_SOURCE),
            await connect_broker() as broker,
            AsyncSession(
                headers={"User-Agent": LISTING_USER_AGENT}, default_headers=False
            ) as http,
        ):
            with closing(bronze_client()) as s3:
                bucket = environ["S3_BUCKET"]
                await asyncio.to_thread(wait_for_bronze, s3, bucket)
                channel = await broker.channel()
                await channel.set_qos(prefetch_count=1)
                queue = await channel.get_queue(LISTING_FETCH_ROUTING_KEY, ensure=True)
                scraper = ListingScraper(
                    jobs, BronzeStorage(s3, bucket), TargetDownloader(http)
                )
                await consume(queue, scraper)
    finally:
        await engine.dispose()


def main() -> None:
    argparse.ArgumentParser(
        description="Consume OLX listing fetch jobs into Bronze."
    ).parse_args()
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(run_from_cli())
    except KeyboardInterrupt:
        logger.info("Listing scraper stopped.")


if __name__ == "__main__":
    main()
