from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from scrapy import signals
from scrapy.crawler import Crawler
from scrapy.statscollectors import StatsCollector

from real_estate.constants import (
    DISCOVERY_DUPLICATES_STAT,
    DISCOVERY_LINKS_STAT,
    DISCOVERY_PAGES_STAT,
    DISCOVERY_PERSISTENCE_ERRORS_STAT,
    DISCOVERY_REQUEST_ERRORS_STAT,
    DISCOVERY_TARGETS_STAT,
    OLX_SOURCE,
    SCRAPY_SPIDER_EXCEPTIONS_STAT,
)
from real_estate.signals import (
    discovery_page_parsed,
    discovery_page_persisted,
    discovery_page_write_failed,
    discovery_request_failed,
)

if TYPE_CHECKING:
    from real_estate.spiders.olx_discovery import OlxDiscoverySpider


class DiscoverySummary:
    def __init__(self, stats_collector: StatsCollector):
        self.stats_collector = stats_collector

    @classmethod
    def from_crawler(cls, crawler: Crawler) -> "DiscoverySummary":
        assert crawler.stats is not None
        extension = cls(crawler.stats)
        crawler.signals.connect(
            extension.record_parsed_page, signal=discovery_page_parsed
        )
        crawler.signals.connect(
            extension.record_persisted_page, signal=discovery_page_persisted
        )
        crawler.signals.connect(
            extension.record_persistence_error, signal=discovery_page_write_failed
        )
        crawler.signals.connect(
            extension.record_request_error, signal=discovery_request_failed
        )
        crawler.signals.connect(extension.spider_closed, signal=signals.spider_closed)
        return extension

    def record_parsed_page(self, link_count: int) -> None:
        self.stats_collector.inc_value(DISCOVERY_PAGES_STAT)
        self.stats_collector.inc_value(DISCOVERY_LINKS_STAT, link_count)

    def record_persisted_page(self, link_count: int, stored_targets: int) -> None:
        self.stats_collector.inc_value(DISCOVERY_TARGETS_STAT, stored_targets)
        self.stats_collector.inc_value(
            DISCOVERY_DUPLICATES_STAT, link_count - stored_targets
        )

    def record_persistence_error(self) -> None:
        self.stats_collector.inc_value(DISCOVERY_PERSISTENCE_ERRORS_STAT)

    def record_request_error(self) -> None:
        self.stats_collector.inc_value(DISCOVERY_REQUEST_ERRORS_STAT)

    def spider_closed(self, spider: "OlxDiscoverySpider", reason: str) -> None:
        stats = self.stats_collector.get_stats()
        spider.logger.info(
            "discovery_finished run_id=%s source=%s pages=%d links=%d targets=%d "
            "duplicates=%d errors=%d reason=%s",
            spider.run_id,
            OLX_SOURCE,
            stats.get(DISCOVERY_PAGES_STAT, 0),
            stats.get(DISCOVERY_LINKS_STAT, 0),
            stats.get(DISCOVERY_TARGETS_STAT, 0),
            stats.get(DISCOVERY_DUPLICATES_STAT, 0),
            self.discovery_errors(stats),
            reason,
        )

    @staticmethod
    def discovery_errors(stats: Mapping[str, Any]) -> int:
        return (
            stats.get(DISCOVERY_REQUEST_ERRORS_STAT, 0)
            + stats.get(DISCOVERY_PERSISTENCE_ERRORS_STAT, 0)
            + stats.get(SCRAPY_SPIDER_EXCEPTIONS_STAT, 0)
        )
