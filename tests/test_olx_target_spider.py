import unittest
from unittest.mock import Mock
from uuid import uuid4

from scrapy import Request
from scrapy.http import Response
from twisted.python.failure import Failure

from real_estate.constants import OLX_SOURCE
from real_estate.models.fetch_jobs import FetchJob
from real_estate.models.target_items import TargetPage
from real_estate.spiders.olx_target import OlxTargetSpider
from real_estate.services.target import DownloadRefused, DownloadRetry

URL = "https://www.olx.ua/d/uk/obyavlenie/test-ID11c14p.html"


class OlxTargetSpiderTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, URL)
        self.spider = OlxTargetSpider(job=self.job, storage=Mock(), rate_limiter=Mock())

    async def test_start_yields_request_for_one_job(self):
        (request,) = [item async for item in self.spider.start()]
        self.assertIsInstance(request, Request)
        self.assertEqual(request.url, URL)
        self.assertTrue(request.meta["handle_httpstatus_all"])

    def test_parse_emits_item_with_original_job(self):
        response = Response(URL, status=404, headers={"Content-Type": "text/html"})
        (item,) = self.spider.parse(response)
        self.assertIsInstance(item, TargetPage)
        self.assertEqual(item.job, self.job)
        self.assertEqual(item.response.status, 404)

    def test_redirect_is_followed_only_for_supported_listing(self):
        response = Response(URL, status=302, headers={"Location": "https://example.invalid/"})
        (item,) = self.spider.parse(response)
        self.assertIsInstance(item, TargetPage)
        self.assertEqual(item.response.status, 302)

        redirect = Response(URL, status=302, headers={"Location": "/d/uk/obyavlenie/other-IDABC.html"})
        (request,) = self.spider.parse(redirect)
        self.assertIsInstance(request, Request)
        self.assertEqual(request.cb_kwargs["redirects"], 1)

    def test_http_retry_propagates_retry_after(self):
        response = Response(URL, status=429, headers={"Retry-After": "30"})
        with self.assertRaises(DownloadRetry) as caught:
            list(self.spider.parse(response))
        self.assertEqual(caught.exception.retry_after, 30)

    def test_errback_classifies_refused_request(self):
        with self.assertRaises(DownloadRefused):
            self.spider.page_error(Failure(DownloadRefused("blocked")))
