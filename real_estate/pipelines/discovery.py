from collections.abc import Awaitable, Callable

from scrapy.crawler import Crawler
from scrapy.signalmanager import SignalManager
from sqlalchemy.ext.asyncio import create_async_engine

from infra.connections import database_url
from real_estate.models.items import DiscoveryPage
from real_estate.repositories.discovery import DiscoveryRepository
from real_estate.signals import discovery_page_persisted, discovery_page_write_failed


class DiscoveryRegistryPipeline:
    def __init__(
        self,
        repository: DiscoveryRepository,
        signals: SignalManager,
        dispose: Callable[[], Awaitable[None]],
    ):
        self._dispose = dispose
        self.repository = repository
        self.signals = signals

    @classmethod
    def from_crawler(cls, crawler: Crawler) -> "DiscoveryRegistryPipeline":
        engine = create_async_engine(database_url())
        return cls(DiscoveryRepository(engine), crawler.signals, engine.dispose)

    async def process_item(self, item: DiscoveryPage) -> DiscoveryPage:
        try:
            stored_targets = await self.repository.upsert_targets(item.listings)
        except Exception:
            self.signals.send_catch_log(signal=discovery_page_write_failed)
            raise

        self.signals.send_catch_log(
            signal=discovery_page_persisted,
            link_count=item.link_count,
            stored_targets=stored_targets,
        )
        return item

    async def close_spider(self) -> None:
        await self._dispose()
