import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

from scrapy import Request
from scrapy.http import HtmlResponse

from real_estate.constants import (
    DISCOVERY_DUPLICATES_STAT,
    DISCOVERY_JOBS_STAT,
    DISCOVERY_PERSISTENCE_ERRORS_STAT,
    VINNYTSIA_HOUSES,
)
from real_estate.items import DiscoveryPage
from real_estate.pipelines.discovery import DiscoveryRegistryPipeline
from real_estate.spiders.olx_discovery import OlxDiscoverySpider, listing_links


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

    def test_emits_one_page_item_and_respects_page_limit(self):
        run_id = uuid4()
        spider = OlxDiscoverySpider([VINNYTSIA_HOUSES], 2, run_id)
        spider.crawler = Mock()
        item, next_request = spider.parse(self.response)
        self.assertIsInstance(item, DiscoveryPage)
        self.assertEqual(item.run_id, run_id)
        self.assertEqual(item.page_url, VINNYTSIA_HOUSES)
        self.assertEqual(item.link_count, 3)
        self.assertEqual(set(item.listings), {"ID11c14p", "IDZX8L1"})
        self.assertIsInstance(next_request, Request)
        self.assertEqual(next_request.url, f"{VINNYTSIA_HOUSES}?page=2")
        self.assertEqual(next_request.cb_kwargs, {"page": 2})
        self.assertEqual(list(spider.parse(self.response, page=2)), [item])


class DiscoveryPipelineTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.engine = Mock(dispose=AsyncMock())
        self.stats = Mock()
        self.repository = Mock(register_page=AsyncMock())
        self.pipeline = DiscoveryRegistryPipeline(
            self.repository, self.stats, self.engine.dispose
        )
        self.item = DiscoveryPage(
            run_id=uuid4(),
            page_url=VINNYTSIA_HOUSES,
            listings={
                "ID11c14p": "https://www.olx.ua/d/uk/obyavlenie/budynok-ID11c14p.html"
            },
            link_count=2,
        )

    async def test_registers_page_and_counts_committed_jobs(self):
        self.repository.register_page.return_value = 1
        self.assertIs(await self.pipeline.process_item(self.item), self.item)
        self.repository.register_page.assert_awaited_once_with(
            self.item.run_id, self.item.listings
        )
        self.stats.inc_value.assert_any_call(DISCOVERY_JOBS_STAT, 1)
        self.stats.inc_value.assert_any_call(DISCOVERY_DUPLICATES_STAT, 1)
        await self.pipeline.close_spider()
        self.engine.dispose.assert_awaited_once_with()

    async def test_records_failed_write_without_counting_jobs(self):
        self.repository.register_page.side_effect = RuntimeError("write failed")
        with self.assertRaisesRegex(RuntimeError, "write failed"):
            await self.pipeline.process_item(self.item)
        self.repository.register_page.assert_awaited_once_with(
            self.item.run_id, self.item.listings
        )
        self.stats.inc_value.assert_called_once_with(DISCOVERY_PERSISTENCE_ERRORS_STAT)
