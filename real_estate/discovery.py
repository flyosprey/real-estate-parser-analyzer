import argparse
import logging
from collections.abc import Sequence
from os import environ
from uuid import UUID, uuid4

from scrapy.crawler import CrawlerProcess
from scrapy.utils.project import get_project_settings
from twisted.python.failure import Failure

from real_estate.constants import (
    DISCOVERY_DEFAULT_MAX_PAGES,
    DISCOVERY_FIRST_PAGE,
    DISCOVERY_PAGES_STAT,
    SCRAPY_FINISH_REASON_STAT,
    SCRAPY_FINISHED_REASON,
    SCRAPY_SETTINGS_MODULE,
)
from real_estate.extensions.discovery import DiscoverySummary
from real_estate.spiders.olx_discovery import (
    OlxDiscoverySpider,
    listing_links,
    normalize_discovery_urls,
)

logger = logging.getLogger(__name__)

__all__ = ["OlxDiscoverySpider", "listing_links", "main", "parse_args"]


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Discover OLX listings and queue fetch jobs."
    )
    parser.add_argument(
        "--url",
        dest="urls",
        action="append",
        help="OLX results URL. May be passed multiple times.",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=DISCOVERY_DEFAULT_MAX_PAGES,
        help="Maximum pages per results URL.",
    )
    parser.add_argument(
        "--run-id", type=UUID, help="Reuse this ID to retry a previous run."
    )
    args = parser.parse_args(argv)
    try:
        args.urls = normalize_discovery_urls(args.urls)
    except ValueError as exc:
        parser.error(str(exc))
    if args.max_pages < DISCOVERY_FIRST_PAGE:
        parser.error("--max-pages must be at least 1")
    return args


def main() -> int:
    args = parse_args()
    run_id = args.run_id or uuid4()
    environ.setdefault("SCRAPY_SETTINGS_MODULE", SCRAPY_SETTINGS_MODULE)
    process = CrawlerProcess(settings=get_project_settings())
    crawler = process.create_crawler(OlxDiscoverySpider)
    startup_failed = False

    def failed(failure: Failure) -> None:
        nonlocal startup_failed
        startup_failed = True
        logger.error("discovery_start_failed run_id=%s error=%s", run_id, failure.value)

    process.crawl(
        crawler, urls=args.urls, max_pages=args.max_pages, run_id=run_id
    ).addErrback(failed)
    process.start()

    stats = crawler.stats.get_stats() if crawler.stats else {}
    return int(
        startup_failed
        or DiscoverySummary.discovery_errors(stats) > 0
        or stats.get(SCRAPY_FINISH_REASON_STAT) != SCRAPY_FINISHED_REASON
        or stats.get(DISCOVERY_PAGES_STAT, 0) == 0
    )


if __name__ == "__main__":
    raise SystemExit(main())
