import argparse
import asyncio
from contextlib import closing
from os import environ

from scrapy.crawler import AsyncCrawlerRunner
from scrapy.utils.defer import deferred_f_from_coro_f, deferred_from_coro
from scrapy.utils.log import configure_logging
from scrapy.utils.project import get_project_settings
from scrapy.utils.reactor import install_reactor
from sqlalchemy.ext.asyncio import create_async_engine

from infra.bootstrap import wait_for_bronze
from infra.connections import bronze_client, connect_broker, database_url
from real_estate.services.bronze import BronzeStorage
from real_estate.constants import (
    LISTING_FETCH_ROUTING_KEY,
    LISTING_BATCH_SIZE,
    OLX_SOURCE,
    SCRAPY_SETTINGS_MODULE,
)
from real_estate.consumers.listing_consumer import ListingMessageConsumer
from real_estate.services.listing_processor import ListingJobProcessor
from real_estate.services.listing_runner import ListingCrawlRunner
from real_estate.repositories.fetch_jobs import FetchJobRepository
from real_estate.repositories.source_lock import SourceWorkerLock


async def run_worker(runner: AsyncCrawlerRunner) -> None:
    engine = create_async_engine(database_url())
    jobs = FetchJobRepository(engine)
    try:
        async with (
            SourceWorkerLock(engine).source_worker(OLX_SOURCE),
            await connect_broker() as broker,
        ):
            with closing(bronze_client()) as s3:
                bucket = environ["S3_BUCKET"]
                await asyncio.to_thread(wait_for_bronze, s3, bucket)
                channel = await broker.channel()
                await channel.set_qos(prefetch_count=LISTING_BATCH_SIZE)
                queue = await channel.get_queue(LISTING_FETCH_ROUTING_KEY, ensure=True)
                storage = BronzeStorage(s3, bucket)
                crawl_runner = ListingCrawlRunner(runner, storage)
                processor = ListingJobProcessor(jobs, storage, crawl_runner.crawl)
                await ListingMessageConsumer(
                    queue, processor, crawl_runner.crawl_batch
                ).consume()
    finally:
        await engine.dispose()


async def _wait_for_cancel(task: asyncio.Task[None]) -> None:
    try:
        await task
    except asyncio.CancelledError:
        pass


async def _run(reactor) -> None:
    runner = AsyncCrawlerRunner(get_project_settings())
    task = asyncio.create_task(run_worker(runner))

    def stop_worker():
        if not task.done():
            task.cancel()
            return deferred_from_coro(_wait_for_cancel(task))
        return None

    reactor.addSystemEventTrigger("before", "shutdown", stop_worker)
    await _wait_for_cancel(task)


def main() -> None:
    argparse.ArgumentParser(
        description="Consume OLX listing jobs and crawl them into Bronze."
    ).parse_args()
    environ.setdefault("SCRAPY_SETTINGS_MODULE", SCRAPY_SETTINGS_MODULE)
    install_reactor()
    from twisted.internet.task import react

    configure_logging()
    react(deferred_f_from_coro_f(_run))


if __name__ == "__main__":
    main()
