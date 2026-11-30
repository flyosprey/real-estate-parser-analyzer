import asyncio

from scrapy import Request
from scrapy.core.downloader.handlers.base import BaseDownloadHandler
from scrapy.crawler import Crawler
from scrapy.exceptions import DownloadTimeoutError
from scrapy.http import Response
from scrapy.utils.misc import build_from_crawler, load_object


class TargetRateLimiter:
    def __init__(self, min_delay: float):
        self._min_delay = min_delay
        self._lock = asyncio.Lock()
        self._next_request = 0.0

    async def wait(self) -> None:
        async with self._lock:
            loop = asyncio.get_running_loop()
            delay = self._next_request - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
            self._next_request = loop.time() + self._min_delay


class TargetRateLimitedDownloadHandler(BaseDownloadHandler):
    def __init__(self, crawler: Crawler):
        super().__init__(crawler)
        handler_class = load_object(crawler.settings["TARGET_DOWNLOAD_HANDLER"])
        self._handler = build_from_crawler(handler_class, crawler)

    async def download_request(self, request: Request) -> Response:
        from real_estate.spiders.olx_target import OlxTargetSpider

        spider = self.crawler.spider
        if not isinstance(spider, OlxTargetSpider):
            raise TypeError("Target rate limiter requires an OLX target spider")

        await spider.rate_limiter.wait()
        if "target_job" not in request.meta:
            return await self._handler.download_request(request)

        loop = asyncio.get_running_loop()
        remaining = request.meta.get("target_remaining")
        if remaining is None:
            from real_estate.constants import LISTING_REQUEST_TIMEOUT_SECONDS

            remaining = LISTING_REQUEST_TIMEOUT_SECONDS
        started = loop.time()
        try:
            async with asyncio.timeout(remaining):
                return await self._handler.download_request(request)
        except TimeoutError as exc:
            raise DownloadTimeoutError("listing download timed out") from exc
        finally:
            request.meta["target_remaining"] = max(
                0, remaining - (loop.time() - started)
            )

    async def close(self) -> None:
        await self._handler.close()
