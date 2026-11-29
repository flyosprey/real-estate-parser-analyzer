from collections.abc import Awaitable, Callable

from scrapy.crawler import Crawler
from scrapy.statscollectors import StatsCollector
from sqlalchemy.ext.asyncio import create_async_engine

from infra.connections import database_url
from real_estate.constants import (
    DISCOVERY_DUPLICATES_STAT,
    DISCOVERY_JOBS_STAT,
    DISCOVERY_PERSISTENCE_ERRORS_STAT,
)
from real_estate.items import DiscoveryPage
from real_estate.repositories.discovery import DiscoveryRepository


class DiscoveryRegistryPipeline:
    def __init__(
        self,
        repository: DiscoveryRepository,
        stats_collector: StatsCollector,
        dispose: Callable[[], Awaitable[None]],
    ):
        self._dispose = dispose
        self.repository = repository
        self.stats_collector = stats_collector

    @classmethod
    def from_crawler(cls, crawler: Crawler) -> "DiscoveryRegistryPipeline":
        assert crawler.stats is not None
        engine = create_async_engine(database_url())
        return cls(DiscoveryRepository(engine), crawler.stats, engine.dispose)

    async def process_item(self, item: DiscoveryPage) -> DiscoveryPage:
        try:
            new_jobs = await self.repository.register_page(item.run_id, item.listings)
        except Exception:
            self.stats_collector.inc_value(DISCOVERY_PERSISTENCE_ERRORS_STAT)
            raise

        self.stats_collector.inc_value(DISCOVERY_JOBS_STAT, new_jobs)
        self.stats_collector.inc_value(
            DISCOVERY_DUPLICATES_STAT, item.link_count - new_jobs
        )
        return item

    async def close_spider(self) -> None:
        await self._dispose()
