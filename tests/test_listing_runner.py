import asyncio
import unittest
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

from scrapy.crawler import AsyncCrawlerRunner
from scrapy.exceptions import (
    DownloadFailedError,
    DownloadTimeoutError,
    DropItem,
    IgnoreRequest,
)
from scrapy.http import Response

from real_estate.constants import OLX_SOURCE
from real_estate.models.events import ListingFetch
from real_estate.consumers.listing_consumer import ListingMessageConsumer
from real_estate.services.listing_processor import ListingJobProcessor
from real_estate.services.listing_runner import ListingCrawlRunner
from real_estate.models.fetch_jobs import FetchJob
from real_estate.spiders.olx_target import OlxTargetSpider
from real_estate.services.target import DownloadRefused, DownloadRetry

URL = "https://www.olx.ua/d/uk/obyavlenie/test-ID11c14p.html"


class FakeDownloadHandler:
    lazy = True
    requests = []

    def __init__(self, crawler):
        self.settings = crawler.settings

    @classmethod
    def from_crawler(cls, crawler):
        return cls(crawler)

    async def download_request(self, request):
        self.requests.append((request.url, asyncio.get_running_loop().time()))
        if request.url.endswith("/robots.txt"):
            return Response(request.url, body=b"User-agent: *\nAllow: /")
        if self.settings.getbool("TEST_HANG"):
            await asyncio.Event().wait()
        if error := self.settings.get("TEST_EXCEPTION"):
            raise error("simulated download error")
        return Response(
            request.url,
            status=self.settings.getint("TEST_RESPONSE_STATUS", 200),
            headers={
                "Content-Type": "text/html",
                "Retry-After": "30",
                "Location": request.url,
            },
            body=b"<html>listing</html>",
        )

    async def close(self):
        pass


class ListingCrawlRunnerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, URL)
        self.storage = Mock(put_once=AsyncMock())
        settings = {
            **OlxTargetSpider.custom_settings,
            "TARGET_DOWNLOAD_HANDLER": "test_listing_runner.FakeDownloadHandler",
        }
        patcher = patch.object(OlxTargetSpider, "custom_settings", settings)
        patcher.start()
        self.addCleanup(patcher.stop)

    def make_runner(self, status=200, hang=False, min_delay=0, error=None):
        runner = AsyncCrawlerRunner(
            {
                "TWISTED_REACTOR_ENABLED": False,
                "TEST_RESPONSE_STATUS": status,
                "TEST_HANG": hang,
                "TEST_EXCEPTION": error,
                "LOG_ENABLED": False,
            }
        )
        return ListingCrawlRunner(runner, self.storage, min_delay=min_delay)

    async def test_real_scrapy_pipeline_persists_item(self):
        await self.make_runner().crawl(self.job)
        self.storage.put_once.assert_awaited_once()
        job, snapshot = self.storage.put_once.await_args.args
        self.assertEqual(job, self.job)
        self.assertEqual(snapshot.http_status, 200)

    async def test_one_crawl_handles_multiple_jobs_independently(self):
        second = FetchJob(
            uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE,
            "https://www.olx.ua/d/uk/obyavlenie/other-ID12345.html",
        )
        invalid = FetchJob(
            uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, "https://example.invalid/"
        )
        runner = self.make_runner()
        self.assertTrue(callable(getattr(runner, "crawl_batch", None)))

        results = await runner.crawl_batch([self.job, second, invalid])

        self.assertIsNone(results[self.job.job_id])
        self.assertIsNone(results[second.job_id])
        self.assertIsInstance(results[invalid.job_id], DownloadRefused)
        stored = [call.args[0] for call in self.storage.put_once.await_args_list]
        self.assertCountEqual(stored, [self.job, second])

    async def test_failed_pipeline_does_not_hide_other_batch_result(self):
        second = FetchJob(
            uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE,
            "https://www.olx.ua/d/uk/obyavlenie/other-ID12345.html",
        )

        async def store(job, snapshot):
            if job == self.job:
                raise RuntimeError("storage failure")

        self.storage.put_once.side_effect = store
        results = await self.make_runner().crawl_batch([self.job, second])
        self.assertIsInstance(results[self.job.job_id], RuntimeError)
        self.assertIsNone(results[second.job_id])

    async def test_http_failure_in_batch_does_not_prevent_other_snapshot(self):
        second = FetchJob(
            uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE,
            "https://www.olx.ua/d/uk/obyavlenie/other-ID12345.html",
        )
        original = FakeDownloadHandler.download_request

        async def respond(handler, request):
            if request.url == self.job.url:
                return Response(request.url, status=429, headers={"Retry-After": "30"})
            return await original(handler, request)

        with patch.object(FakeDownloadHandler, "download_request", respond):
            results = await self.make_runner().crawl_batch([self.job, second])
        self.assertIsInstance(results[self.job.job_id], DownloadRetry)
        self.assertEqual(results[self.job.job_id].retry_after, 30)
        self.assertIsNone(results[second.job_id])
        self.storage.put_once.assert_awaited_once()

    async def test_timeout_in_batch_does_not_cancel_other_request(self):
        second = FetchJob(
            uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE,
            "https://www.olx.ua/d/uk/obyavlenie/other-ID12345.html",
        )
        original = FakeDownloadHandler.download_request

        async def respond(handler, request):
            if request.url == self.job.url:
                await asyncio.Event().wait()
            return await original(handler, request)

        OlxTargetSpider.custom_settings["DOWNLOAD_DELAY"] = 0
        with (
            patch.object(FakeDownloadHandler, "download_request", respond),
            patch("real_estate.constants.LISTING_REQUEST_TIMEOUT_SECONDS", 0.1),
        ):
            results = await asyncio.wait_for(
                self.make_runner().crawl_batch([self.job, second]), 3
            )
        self.assertIsInstance(results[self.job.job_id], DownloadRetry)
        self.assertIsNone(results[second.job_id])
        self.storage.put_once.assert_awaited_once()

    async def test_timeout_excludes_time_waiting_for_other_batch_requests(self):
        second = FetchJob(
            uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE,
            "https://www.olx.ua/d/uk/obyavlenie/other-ID12345.html",
        )
        original = FakeDownloadHandler.download_request

        async def respond(handler, request):
            if not request.url.endswith("/robots.txt"):
                await asyncio.sleep(0.07)
            return await original(handler, request)

        OlxTargetSpider.custom_settings["DOWNLOAD_DELAY"] = 0
        with (
            patch.object(FakeDownloadHandler, "download_request", respond),
            patch("real_estate.constants.LISTING_REQUEST_TIMEOUT_SECONDS", 0.1),
        ):
            results = await self.make_runner().crawl_batch([self.job, second])
        self.assertIsNone(results[self.job.job_id])
        self.assertIsNone(results[second.job_id])

    async def test_redirects_share_one_download_timeout_budget(self):
        next_url = "https://www.olx.ua/d/uk/obyavlenie/other-ID12345.html"
        original = FakeDownloadHandler.download_request

        async def respond(handler, request):
            if request.url.endswith("/robots.txt"):
                return await original(handler, request)
            await asyncio.sleep(0.07)
            if request.url == self.job.url:
                return Response(request.url, status=302, headers={"Location": next_url})
            return await original(handler, request)

        OlxTargetSpider.custom_settings["DOWNLOAD_DELAY"] = 0
        with (
            patch.object(FakeDownloadHandler, "download_request", respond),
            patch("real_estate.constants.LISTING_REQUEST_TIMEOUT_SECONDS", 0.1),
        ):
            with self.assertRaises(DownloadRetry):
                await self.make_runner().crawl(self.job)

    async def test_pipeline_failure_is_not_reported_as_success(self):
        self.storage.put_once.side_effect = RuntimeError("Bronze unavailable")
        with self.assertRaisesRegex(RuntimeError, "Bronze unavailable"):
            await self.make_runner().crawl(self.job)

    async def test_spider_error_preserves_retry_after(self):
        with self.assertRaises(DownloadRetry) as caught:
            await self.make_runner(status=429).crawl(self.job)
        self.assertEqual(caught.exception.retry_after, 30)

    async def test_invalid_start_url_is_refused(self):
        job = FetchJob(
            self.job.job_id, self.job.run_id, self.job.capture_id, 1,
            OLX_SOURCE, "https://example.invalid/",
        )
        with self.assertRaises(DownloadRefused):
            await self.make_runner().crawl(job)

    async def test_redirect_loop_hits_redirect_limit(self):
        with self.assertRaisesRegex(DownloadRefused, "redirect limit"):
            await self.make_runner(status=302).crawl(self.job)

    async def test_dropped_item_is_not_reported_as_success(self):
        self.storage.put_once.side_effect = DropItem("rejected")
        with self.assertRaisesRegex(DropItem, "rejected"):
            await self.make_runner().crawl(self.job)

    async def test_missing_item_is_not_reported_as_success(self):
        with patch.object(OlxTargetSpider, "parse", return_value=iter(())):
            with self.assertRaisesRegex(RuntimeError, "exactly one"):
                await self.make_runner().crawl(self.job)

    async def test_total_download_timeout_is_retryable(self):
        with patch("real_estate.constants.LISTING_REQUEST_TIMEOUT_SECONDS", 0.05):
            with self.assertRaisesRegex(DownloadRetry, "timed out"):
                await asyncio.wait_for(self.make_runner(hang=True).crawl(self.job), 3)

    async def test_cancel_stops_active_crawl(self):
        crawl = asyncio.create_task(self.make_runner(hang=True).crawl(self.job))
        await asyncio.sleep(0.3)
        crawl.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(crawl, 3)
        self.storage.put_once.assert_not_awaited()

    async def test_downloader_errors_reach_processor_with_their_classification(self):
        for error, expected in (
            (DownloadTimeoutError, DownloadRetry),
            (DownloadFailedError, DownloadRetry),
            (IgnoreRequest, DownloadRefused),
        ):
            with self.subTest(error=error):
                with self.assertRaises(expected):
                    await self.make_runner(error=error).crawl(self.job)

    async def test_pipeline_time_is_not_counted_as_download_timeout(self):
        async def slow_write(*args):
            await asyncio.sleep(0.7)

        self.storage.put_once.side_effect = slow_write
        OlxTargetSpider.custom_settings["DOWNLOAD_DELAY"] = 0
        with patch("real_estate.constants.LISTING_REQUEST_TIMEOUT_SECONDS", 0.5):
            await self.make_runner().crawl(self.job)
        self.storage.put_once.assert_awaited_once()

    async def test_rate_limit_is_shared_across_crawlers_and_robots(self):
        FakeDownloadHandler.requests.clear()
        runner = self.make_runner(min_delay=0.1)
        await runner.crawl(self.job)
        await runner.crawl(self.job)
        requests = FakeDownloadHandler.requests
        self.assertEqual(len(requests), 4)
        self.assertTrue(requests[0][0].endswith("/robots.txt"))
        self.assertTrue(requests[2][0].endswith("/robots.txt"))
        for (_, first), (_, second) in zip(requests, requests[1:]):
            self.assertGreaterEqual(second - first, 0.09)

    async def test_real_crawl_captures_before_message_ack(self):
        order = []

        async def put(*args):
            order.append("bronze")

        async def capture(*args):
            order.append("capture")
            return True

        async def ack():
            order.append("ack")

        self.storage.exists = AsyncMock(return_value=False)
        self.storage.put_once.side_effect = put
        jobs = Mock(
            claim=AsyncMock(side_effect=[self.job, None]),
            state=AsyncMock(return_value=Mock(status="captured")),
            capture=AsyncMock(side_effect=capture),
        )
        event = ListingFetch(schema_version=1, event_id=uuid4(), job_id=self.job.job_id)
        message = Mock(
            body=event.model_dump_json().encode(), ack=AsyncMock(side_effect=ack)
        )
        runner = self.make_runner()
        processor = ListingJobProcessor(jobs, self.storage, runner.crawl)

        await ListingMessageConsumer(Mock(), processor, runner.crawl_batch)._process_messages([message])

        self.assertEqual(order, ["bronze", "capture", "ack"])

    async def test_real_crawl_pipeline_failure_never_captures_or_acks(self):
        self.storage.exists = AsyncMock(return_value=False)
        self.storage.put_once.side_effect = RuntimeError("Bronze unavailable")
        jobs = Mock(claim=AsyncMock(return_value=self.job), capture=AsyncMock())
        event = ListingFetch(schema_version=1, event_id=uuid4(), job_id=self.job.job_id)
        message = Mock(
            body=event.model_dump_json().encode(), ack=AsyncMock(), reject=AsyncMock()
        )
        runner = self.make_runner()
        processor = ListingJobProcessor(jobs, self.storage, runner.crawl)

        with self.assertRaisesRegex(RuntimeError, "Bronze unavailable"):
            await ListingMessageConsumer(Mock(), processor, runner.crawl_batch)._process_messages([message])

        jobs.capture.assert_not_awaited()
        message.ack.assert_not_awaited()
        message.reject.assert_not_awaited()

    async def test_batch_acks_success_despite_another_pipeline_failure(self):
        second = FetchJob(
            uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE,
            "https://www.olx.ua/d/uk/obyavlenie/other-ID12345.html",
        )
        claims = {self.job.job_id: self.job, second.job_id: second}

        async def store(job, snapshot):
            if job == self.job:
                raise RuntimeError("Bronze unavailable")

        self.storage.exists = AsyncMock(return_value=False)
        self.storage.put_once.side_effect = store
        jobs = Mock(
            claim=AsyncMock(side_effect=lambda job_id, lease: claims.pop(job_id, None)),
            state=AsyncMock(return_value=Mock(status="captured")),
            capture=AsyncMock(return_value=True),
        )
        messages = []
        for job in (self.job, second):
            event = ListingFetch(schema_version=1, event_id=uuid4(), job_id=job.job_id)
            messages.append(Mock(
                body=event.model_dump_json().encode(), ack=AsyncMock(), reject=AsyncMock()
            ))
        runner = self.make_runner()
        processor = ListingJobProcessor(jobs, self.storage, runner.crawl)

        with self.assertRaisesRegex(RuntimeError, "Bronze unavailable"):
            await ListingMessageConsumer(Mock(), processor, runner.crawl_batch)._process_messages(messages)

        messages[0].ack.assert_not_awaited()
        messages[0].reject.assert_not_awaited()
        messages[1].ack.assert_awaited_once()
        self.assertEqual(jobs.capture.await_args.args[0], second)
