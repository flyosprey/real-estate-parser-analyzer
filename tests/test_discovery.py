import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from uuid import uuid4

from scrapy.http import HtmlResponse

from real_estate.constants import VINNYTSIA_HOUSES
from real_estate.discovery import OlxDiscoverySpider, listing_links


class DiscoveryTests(unittest.TestCase):
    def setUp(self):
        fixture = Path(__file__).with_name("fixtures") / "olx_results.html"
        self.response = HtmlResponse(
            VINNYTSIA_HOUSES, body=fixture.read_bytes(), encoding="utf-8"
        )

    def test_extracts_only_olx_ads_and_strips_tracking(self):
        links = list(listing_links(self.response))
        self.assertEqual([key for key, _ in links], ["ID11c14p", "ID11c14p", "IDZX8L1"])
        self.assertEqual(links[0], links[1])
        self.assertEqual(
            links[-1][1], "https://www.olx.ua/d/uk/obyavlenie/dupleks-IDZX8L1.html"
        )

    @patch("real_estate.discovery.register_page", return_value=2)
    def test_writes_one_page_batch_and_respects_page_limit(self, register_page):
        run_id = uuid4()
        engine = Mock()
        spider = OlxDiscoverySpider([VINNYTSIA_HOUSES], 2, run_id, engine)
        spider.crawler = Mock()
        (next_request,) = spider.parse(self.response)
        self.assertEqual(next_request.url, f"{VINNYTSIA_HOUSES}?page=2")
        self.assertEqual(next_request.cb_kwargs, {"page": 2})
        self.assertEqual(list(spider.parse(self.response, page=2)), [])
        args = register_page.call_args.args
        self.assertEqual(args[:2], (engine, run_id))
        self.assertEqual(set(args[2]), {"ID11c14p", "IDZX8L1"})
