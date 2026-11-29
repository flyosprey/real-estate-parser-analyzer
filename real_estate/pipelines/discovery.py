import asyncio

from scrapy.crawler import Crawler
from scrapy.statscollectors import StatsCollector
from sqlalchemy import Engine, create_engine

from infra.connections import database_url
from real_estate.constants import (
    DISCOVERY_DUPLICATES_STAT,
    DISCOVERY_JOBS_STAT,
    DISCOVERY_PERSISTENCE_ERRORS_STAT,
)
from real_estate.items import DiscoveryPage
from real_estate.registry import register_page


class DiscoveryRegistryPipeline:
    def __init__(self, engine: Engine, stats: StatsCollector):
        self.engine = engine
        self.stats = stats

    @classmethod
    def from_crawler(cls, crawler: Crawler) -> "DiscoveryRegistryPipeline":
        assert crawler.stats is not None
        return cls(create_engine(database_url()), crawler.stats)

    async def process_item(self, item: DiscoveryPage) -> DiscoveryPage:
        try:
            new_jobs = await asyncio.to_thread(
                register_page, self.engine, item.run_id, item.listings
            )
        except Exception:
            self.stats.inc_value(DISCOVERY_PERSISTENCE_ERRORS_STAT)
            raise

        self.stats.inc_value(DISCOVERY_JOBS_STAT, new_jobs)
        self.stats.inc_value(DISCOVERY_DUPLICATES_STAT, item.link_count - new_jobs)
        return item

    async def close_spider(self) -> None:
        await asyncio.to_thread(self.engine.dispose)
