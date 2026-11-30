from scrapy.crawler import Crawler

from real_estate.services.bronze import BronzeStorage
from real_estate.models.target_items import TargetPage, TargetSnapshot
from real_estate.models.snapshot import ListingSnapshot


class TargetSnapshotPipeline:
    async def process_item(self, item: TargetPage) -> TargetSnapshot:
        return TargetSnapshot(
            item.job, ListingSnapshot.from_response(item.job, item.response)
        )


class TargetBronzePipeline:
    def __init__(self, crawler: Crawler):
        self._crawler = crawler

    @classmethod
    def from_crawler(cls, crawler: Crawler) -> "TargetBronzePipeline":
        return cls(crawler)

    async def process_item(self, item: TargetSnapshot) -> TargetSnapshot:
        storage: BronzeStorage = self._crawler.spider.bronze_storage
        await storage.put_once(item.job, item.snapshot)
        return item
