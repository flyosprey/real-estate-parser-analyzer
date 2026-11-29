import argparse
import logging
from collections.abc import Iterator, Sequence
from urllib.parse import urljoin, urlsplit, urlunsplit
from uuid import UUID, uuid4

from scrapy import Request, Spider
from scrapy.crawler import CrawlerProcess
from scrapy.http import HtmlResponse
from twisted.python.failure import Failure

from real_estate.constants import (
    DISCOVERY_DEFAULT_MAX_PAGES,
    DISCOVERY_DUPLICATES_STAT,
    DISCOVERY_FIRST_PAGE,
    DISCOVERY_JOBS_STAT,
    DISCOVERY_LINKS_STAT,
    DISCOVERY_PAGES_STAT,
    DISCOVERY_PERSISTENCE_ERRORS_STAT,
    DISCOVERY_REQUEST_ERRORS_STAT,
    OLX_ALLOWED_HOSTS,
    OLX_ALLOWED_SCHEMES,
    OLX_CANONICAL_HOST,
    OLX_CANONICAL_SCHEME,
    OLX_DISCOVERY_SPIDER_NAME,
    OLX_DOMAIN,
    OLX_HOUSE_SALES_PATH,
    OLX_LISTING_LINKS_XPATH,
    OLX_LISTING_PATH,
    OLX_NEXT_PAGE_SELECTOR,
    OLX_SOURCE,
    SCRAPY_FINISH_REASON_STAT,
    SCRAPY_FINISHED_REASON,
    SCRAPY_SPIDER_EXCEPTIONS_STAT,
    VINNYTSIA_HOUSES,
)
from real_estate.items import DiscoveryPage
from real_estate.scrapy_settings import ScrapySettings

logger = logging.getLogger(__name__)


def olx_url(url: str) -> bool:
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    return (
        parsed.scheme in OLX_ALLOWED_SCHEMES
        and parsed.netloc.lower() in OLX_ALLOWED_HOSTS
    )


def listing_links(response: HtmlResponse) -> Iterator[tuple[str, str]]:
    for href in response.xpath(OLX_LISTING_LINKS_XPATH).getall():
        try:
            url = urlsplit(urljoin(response.url, href))
        except ValueError:
            continue
        match = OLX_LISTING_PATH.fullmatch(url.path)
        if (
            match
            and url.scheme in OLX_ALLOWED_SCHEMES
            and url.netloc.lower() in OLX_ALLOWED_HOSTS
        ):
            canonical = urlunsplit(
                (OLX_CANONICAL_SCHEME, OLX_CANONICAL_HOST, url.path.rstrip("/"), "", "")
            )
            yield match[1], canonical


class OlxDiscoverySpider(Spider):
    name = OLX_DISCOVERY_SPIDER_NAME
    allowed_domains = (OLX_DOMAIN,)

    def __init__(self, urls: list[str], max_pages: int, run_id: UUID):
        super().__init__()
        self.urls = urls
        self.max_pages = max_pages
        self.run_id = run_id

    async def start(self):
        for url in self.urls:
            yield Request(
                url,
                callback=self.parse,
                errback=self.page_error,
                cb_kwargs={"page": DISCOVERY_FIRST_PAGE},
            )

    def parse(
        self, response: HtmlResponse, page: int = DISCOVERY_FIRST_PAGE
    ) -> Iterator[DiscoveryPage | Request]:
        stats = self.crawler.stats
        listings: dict[str, str] = {}
        links = list(listing_links(response))
        for key, url in links:
            listings.setdefault(key, url)

        stats.inc_value(DISCOVERY_PAGES_STAT)
        stats.inc_value(DISCOVERY_LINKS_STAT, len(links))
        if listings:
            yield DiscoveryPage(
                run_id=self.run_id,
                page_url=response.url,
                listings=listings,
                link_count=len(links),
            )
        if page < self.max_pages and (
            next_href := response.css(OLX_NEXT_PAGE_SELECTOR).get()
        ):
            next_url = response.urljoin(next_href)
            if (
                olx_url(next_url)
                and urlsplit(next_url).path == urlsplit(response.url).path
            ):
                yield Request(
                    next_url,
                    callback=self.parse,
                    errback=self.page_error,
                    cb_kwargs={"page": page + 1},
                )

    def page_error(self, failure: Failure) -> None:
        self.crawler.stats.inc_value(DISCOVERY_REQUEST_ERRORS_STAT)
        response = getattr(failure.value, "response", None)
        self.logger.error(
            "run_id=%s page=%s status=%s error=%s",
            self.run_id,
            failure.request.url,
            getattr(response, "status", None),
            failure.value,
        )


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
    args.urls = list(dict.fromkeys(args.urls or [VINNYTSIA_HOUSES]))
    if args.max_pages < DISCOVERY_FIRST_PAGE or not all(
        olx_url(url) and OLX_HOUSE_SALES_PATH in urlsplit(url).path for url in args.urls
    ):
        parser.error("use OLX results URLs and --max-pages of at least 1")
    return args


def main() -> int:
    args = parse_args()
    run_id = args.run_id or uuid4()
    process = CrawlerProcess(settings=ScrapySettings().model_dump(by_alias=True))
    crawler = process.create_crawler(OlxDiscoverySpider)
    logger.info(
        "discovery_started run_id=%s source=%s urls=%s max_pages=%d",
        run_id,
        OLX_SOURCE,
        args.urls,
        args.max_pages,
    )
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
    pages = stats.get(DISCOVERY_PAGES_STAT, 0)
    links = stats.get(DISCOVERY_LINKS_STAT, 0)
    jobs = stats.get(DISCOVERY_JOBS_STAT, 0)
    duplicates = stats.get(DISCOVERY_DUPLICATES_STAT, 0)
    errors = (
        stats.get(DISCOVERY_REQUEST_ERRORS_STAT, 0)
        + stats.get(SCRAPY_SPIDER_EXCEPTIONS_STAT, 0)
        + stats.get(DISCOVERY_PERSISTENCE_ERRORS_STAT, 0)
    )
    logger.info(
        "discovery_finished run_id=%s source=%s pages=%d links=%d jobs=%d duplicates=%d errors=%d",
        run_id,
        OLX_SOURCE,
        pages,
        links,
        jobs,
        duplicates,
        errors,
    )
    return int(
        startup_failed
        or errors > 0
        or stats.get(SCRAPY_FINISH_REASON_STAT) != SCRAPY_FINISHED_REASON
        or pages == 0
    )


if __name__ == "__main__":
    raise SystemExit(main())
