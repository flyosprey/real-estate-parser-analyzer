import argparse
import logging
import re
from collections.abc import Iterator
from urllib.parse import urljoin, urlsplit, urlunsplit
from uuid import UUID, uuid4

from scrapy import Request, Spider
from scrapy.crawler import CrawlerProcess
from scrapy.http import HtmlResponse
from sqlalchemy import Engine, create_engine
from twisted.python.failure import Failure

from infra.connections import database_url
from real_estate.registry import register_page

VINNYTSIA_HOUSES = "https://www.olx.ua/uk/nedvizhimost/doma/prodazha-domov/vinnitsa/"
_OLX_HOSTS = {"olx.ua", "www.olx.ua"}
_LISTING_PATH = re.compile(r"/d/(?:uk/)?obyavlenie/[^/]+-(ID[0-9A-Za-z]+)\.html/?$")
_NEXT_PAGE = '[data-testid="pagination-forward"]::attr(href), a[rel="next"]::attr(href)'
logger = logging.getLogger(__name__)


def olx_url(url: str) -> bool:
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    return parsed.scheme in {"http", "https"} and parsed.netloc.lower() in _OLX_HOSTS


def listing_links(response: HtmlResponse) -> Iterator[tuple[str, str]]:
    for href in response.xpath('//a[contains(@href, "/obyavlenie/")]/@href').getall():
        try:
            url = urlsplit(urljoin(response.url, href))
        except ValueError:
            continue
        match = _LISTING_PATH.fullmatch(url.path)
        if (
            match
            and url.scheme in {"http", "https"}
            and url.netloc.lower() in _OLX_HOSTS
        ):
            canonical = urlunsplit(
                ("https", "www.olx.ua", url.path.rstrip("/"), "", "")
            )
            yield match[1], canonical


class OlxDiscoverySpider(Spider):
    name = "olx_discovery"
    allowed_domains = ("olx.ua",)

    def __init__(self, urls: list[str], max_pages: int, run_id: UUID, engine: Engine):
        super().__init__()
        self.urls = urls
        self.max_pages = max_pages
        self.run_id = run_id
        self.engine = engine

    async def start(self):
        for url in self.urls:
            yield Request(
                url, callback=self.parse, errback=self.page_error, cb_kwargs={"page": 1}
            )

    def parse(self, response: HtmlResponse, page: int = 1):
        stats = self.crawler.stats
        listings: dict[str, str] = {}
        links = list(listing_links(response))
        for key, url in links:
            listings.setdefault(key, url)

        new_jobs = register_page(self.engine, self.run_id, listings)
        stats.inc_value("discovery/pages")
        stats.inc_value("discovery/links", len(links))
        stats.inc_value("discovery/jobs", new_jobs)
        if page < self.max_pages and (next_href := response.css(_NEXT_PAGE).get()):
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
        self.crawler.stats.inc_value("discovery/request_errors")
        response = getattr(failure.value, "response", None)
        self.logger.error(
            "run_id=%s page=%s status=%s error=%s",
            self.run_id,
            failure.request.url,
            getattr(response, "status", None),
            failure.value,
        )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Discover OLX listings and queue fetch jobs."
    )
    parser.add_argument(
        "--url", action="append", help="OLX results URL. May be passed multiple times."
    )
    parser.add_argument(
        "--max-pages", type=int, default=3, help="Maximum pages per results URL."
    )
    parser.add_argument(
        "--run-id", type=UUID, help="Reuse this ID to retry a previous run."
    )
    args = parser.parse_args()
    urls = list(dict.fromkeys(args.url or [VINNYTSIA_HOUSES]))
    if args.max_pages < 1 or not all(
        olx_url(url) and "/nedvizhimost/doma/prodazha-domov/" in urlsplit(url).path
        for url in urls
    ):
        parser.error("use OLX results URLs and --max-pages of at least 1")

    run_id = args.run_id or uuid4()
    process = CrawlerProcess(
        settings={
            "ROBOTSTXT_OBEY": True,
            "CONCURRENT_REQUESTS_PER_DOMAIN": 1,
            "DOWNLOAD_DELAY": 1,
            "DOWNLOAD_TIMEOUT": 25,
            "RETRY_TIMES": 2,
            "TELNETCONSOLE_ENABLED": False,
            "REMOTE_CONTROL_ENABLED": False,
            "LOG_LEVEL": "INFO",
        }
    )
    crawler = process.create_crawler(OlxDiscoverySpider)
    engine = create_engine(database_url())
    logger.info(
        "discovery_started run_id=%s source=olx urls=%s max_pages=%d",
        run_id,
        urls,
        args.max_pages,
    )
    startup_failed = False

    def failed(failure: Failure) -> None:
        nonlocal startup_failed
        startup_failed = True
        logger.error("discovery_start_failed run_id=%s error=%s", run_id, failure.value)

    try:
        process.crawl(
            crawler, urls=urls, max_pages=args.max_pages, run_id=run_id, engine=engine
        ).addErrback(failed)
        process.start()
    finally:
        engine.dispose()

    stats = crawler.stats.get_stats() if crawler.stats else {}
    pages = stats.get("discovery/pages", 0)
    links = stats.get("discovery/links", 0)
    jobs = stats.get("discovery/jobs", 0)
    errors = stats.get("discovery/request_errors", 0) + stats.get(
        "spider_exceptions/count", 0
    )
    logger.info(
        "discovery_finished run_id=%s source=olx pages=%d links=%d jobs=%d duplicates=%d errors=%d",
        run_id,
        pages,
        links,
        jobs,
        links - jobs,
        errors,
    )
    return int(
        startup_failed
        or errors > 0
        or stats.get("finish_reason") != "finished"
        or pages == 0
    )


if __name__ == "__main__":
    raise SystemExit(main())
