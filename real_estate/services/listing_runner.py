import asyncio
from uuid import UUID

from scrapy import signals
from scrapy.crawler import AsyncCrawlerRunner
from twisted.python.failure import Failure

from real_estate.services.bronze import BronzeStorage
from real_estate.constants import LISTING_REQUEST_DELAY_SECONDS
from real_estate.downloaders.rate_limit import TargetRateLimiter
from real_estate.models.fetch_jobs import FetchJob
from real_estate.models.target_items import TargetSnapshot
from real_estate.spiders.olx_target import OlxTargetSpider


class ListingCrawlRunner:
    def __init__(
        self,
        runner: AsyncCrawlerRunner,
        storage: BronzeStorage,
        *,
        min_delay: float = LISTING_REQUEST_DELAY_SECONDS,
    ):
        self._runner = runner
        self._storage = storage
        self._rate_limiter = TargetRateLimiter(min_delay)

    async def crawl(self, job: FetchJob) -> None:
        result = await self.crawl_batch([job])
        error = result[job.job_id]
        if error is not None:
            raise error

    async def crawl_batch(self, jobs: list[FetchJob]) -> dict[UUID, BaseException | None]:
        if len({job.job_id for job in jobs}) != len(jobs):
            raise ValueError("Duplicate job IDs in crawl batch")
        if not jobs:
            return {}
        crawler = self._runner.create_crawler(OlxTargetSpider)
        items: dict[UUID, list[FetchJob]] = {job.job_id: [] for job in jobs}
        errors: dict[UUID, BaseException] = {}
        unattributed: list[BaseException] = []

        def item_scraped(item: object) -> None:
            if isinstance(item, TargetSnapshot) and item.job.job_id in items:
                items[item.job.job_id].append(item.job)
            else:
                unattributed.append(RuntimeError("OLX crawl returned an unexpected item"))

        def item_error(item: object, failure: Failure) -> None:
            record_item_error(item, failure.value)

        def item_dropped(item: object, exception: BaseException) -> None:
            record_item_error(item, exception)

        def record_item_error(item: object, error: BaseException) -> None:
            job = getattr(item, "job", None)
            if isinstance(job, FetchJob) and job.job_id in items:
                errors[job.job_id] = error
            else:
                unattributed.append(error)

        def spider_error(failure: Failure, response: object) -> None:
            request = getattr(response, "request", None)
            job = request.meta.get("target_job") if request is not None else None
            if isinstance(job, FetchJob) and job.job_id in items:
                errors[job.job_id] = failure.value
            else:
                unattributed.append(failure.value)

        crawler.signals.connect(item_scraped, signal=signals.item_scraped, weak=False)
        crawler.signals.connect(item_error, signal=signals.item_error, weak=False)
        crawler.signals.connect(item_dropped, signal=signals.item_dropped, weak=False)
        crawler.signals.connect(spider_error, signal=signals.spider_error, weak=False)

        task = self._runner.crawl(
            crawler, jobs=jobs, storage=self._storage, rate_limiter=self._rate_limiter
        )
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            await crawler.stop_async(mode="fast")
            await task
            raise

        spider = crawler.spider
        if not isinstance(spider, OlxTargetSpider):
            raise RuntimeError("OLX crawler did not start its spider")
        if unattributed:
            raise unattributed[0]
        results: dict[UUID, BaseException | None] = {}
        for job in jobs:
            snapshots = items[job.job_id]
            if job.job_id in spider.failures:
                results[job.job_id] = spider.failures[job.job_id]
            elif job.job_id in errors:
                results[job.job_id] = errors[job.job_id]
            elif len(snapshots) != 1:
                results[job.job_id] = RuntimeError(
                    "OLX crawl did not produce exactly one stored snapshot"
                )
            elif snapshots[0] != job:
                results[job.job_id] = RuntimeError(
                    "OLX crawl returned a snapshot for a different job"
                )
            else:
                results[job.job_id] = None
        return results
