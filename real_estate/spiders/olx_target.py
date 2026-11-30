import asyncio
from collections.abc import AsyncIterator
from contextlib import closing
from os import environ
from urllib.parse import urljoin

from curl_cffi.requests.exceptions import RequestException
from scrapy import Request, Spider
from scrapy.exceptions import (
    DownloadCancelledError,
    DownloadFailedError,
    DownloadTimeoutError,
    IgnoreRequest,
)
from scrapy.http import Response
from sqlalchemy.ext.asyncio import create_async_engine

from infra.bootstrap import wait_for_bronze
from infra.connections import bronze_client, connect_broker, database_url
from real_estate.bronze import BronzeStorage
from real_estate.constants import (
    LISTING_FETCH_ROUTING_KEY,
    LISTING_MAX_REDIRECTS,
    LISTING_REDIRECT_HTTP_STATUSES,
    LISTING_REQUEST_TIMEOUT_SECONDS,
    LISTING_RETRY_HTTP_STATUSES,
    OLX_DOMAIN,
    OLX_SOURCE,
    OLX_TARGET_SPIDER_NAME,
)
from real_estate.listing_scraper import ListingScraper, consume
from real_estate.pipelines.target import TargetPage
from real_estate.repositories.fetch_jobs import FetchJob, FetchJobRepository
from real_estate.scrapy_settings import TargetSettings
from real_estate.target import (
    DownloadRefused,
    DownloadRetry,
    TargetResponse,
    is_listing_url,
)


class OlxTargetSpider(Spider):
    name = OLX_TARGET_SPIDER_NAME
    allowed_domains = (OLX_DOMAIN,)
    custom_settings = TargetSettings().model_dump(by_alias=True)

    async def start(self) -> AsyncIterator[object]:
        await self._consume_jobs()
        async for item in super().start():
            yield item

    async def _consume_jobs(self) -> None:
        engine = create_async_engine(database_url())
        jobs = FetchJobRepository(engine)
        try:
            async with jobs.source_worker(OLX_SOURCE), await connect_broker() as broker:
                with closing(bronze_client()) as s3:
                    bucket = environ["S3_BUCKET"]
                    await asyncio.to_thread(wait_for_bronze, s3, bucket)
                    channel = await broker.channel()
                    await channel.set_qos(prefetch_count=1)
                    queue = await channel.get_queue(
                        LISTING_FETCH_ROUTING_KEY, ensure=True
                    )
                    self.bronze_storage = BronzeStorage(s3, bucket)
                    scraper = ListingScraper(
                        jobs, self.bronze_storage, self.fetch, self._persist
                    )
                    await consume(queue, scraper)
        finally:
            await engine.dispose()

    async def fetch(self, url: str) -> TargetResponse:
        try:
            async with asyncio.timeout(LISTING_REQUEST_TIMEOUT_SECONDS):
                for _ in range(LISTING_MAX_REDIRECTS + 1):
                    if not is_listing_url(url):
                        raise DownloadRefused(
                            "URL is outside the supported OLX listing paths"
                        )
                    response = await self._get(url)
                    location = self._header(response, "Location")
                    if (
                        response.status not in LISTING_REDIRECT_HTTP_STATUSES
                        or not location
                    ):
                        return self.parse(response)
                    try:
                        next_url = urljoin(url, location)
                    except ValueError:
                        return self.parse(response)
                    if not is_listing_url(next_url):
                        return self.parse(response)
                    url = next_url
        except (TimeoutError, DownloadTimeoutError) as exc:
            raise DownloadRetry("listing download timed out") from exc
        raise DownloadRefused("listing redirect limit exceeded")

    def parse(self, response: Response, **kwargs: object) -> TargetResponse:
        return TargetResponse(
            response.url,
            response.status,
            self._header(response, "Content-Type"),
            response.body,
        )

    async def _persist(self, job: FetchJob, response: TargetResponse) -> None:
        assert self.crawler.engine is not None
        await self.crawler.engine.scraper.itemproc.process_item_async(
            TargetPage(job, response)
        )

    async def _get(self, url: str) -> Response:
        assert self.crawler.engine is not None
        try:
            response = await self.crawler.engine.download_async(Request(url))
        except (DownloadCancelledError, IgnoreRequest) as exc:
            raise DownloadRefused(str(exc)) from exc
        except (DownloadFailedError, RequestException) as exc:
            raise DownloadRetry(f"listing transport: {type(exc).__name__}") from exc
        if (
            response.status in LISTING_RETRY_HTTP_STATUSES
            or 500 <= response.status < 600
        ):
            retry_after = self._header(response, "Retry-After") or ""
            delay = (
                int(retry_after)
                if retry_after.isdecimal() and len(retry_after) <= 8
                else None
            )
            raise DownloadRetry(f"listing HTTP {response.status}", retry_after=delay)
        return response

    @staticmethod
    def _header(response: Response, name: str) -> str | None:
        value = response.headers.get(name)
        return value.decode("latin-1") if value is not None else None
