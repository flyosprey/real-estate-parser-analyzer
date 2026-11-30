from dataclasses import dataclass

from scrapy.crawler import Crawler

from real_estate.bronze import BronzeStorage, ListingSnapshot
from real_estate.repositories.fetch_jobs import FetchJob
from real_estate.target import TargetResponse


@dataclass(frozen=True)
class TargetPage:
    job: FetchJob
    response: TargetResponse


class TargetBronzePipeline:
    def __init__(self, crawler: Crawler):
        self._crawler = crawler

    @classmethod
    def from_crawler(cls, crawler: Crawler) -> "TargetBronzePipeline":
        return cls(crawler)

    async def process_item(self, item: TargetPage) -> TargetPage:
        storage: BronzeStorage = self._crawler.spider.bronze_storage
        await storage.put_once(
            item.job, ListingSnapshot.from_response(item.job, item.response)
        )
        return item
