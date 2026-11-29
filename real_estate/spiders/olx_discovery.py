from collections.abc import Iterator, Sequence
from urllib.parse import urljoin, urlsplit, urlunsplit
from uuid import UUID, uuid4

from scrapy import Request, Spider
from scrapy.http import HtmlResponse
from twisted.python.failure import Failure

from real_estate.constants import (
    DISCOVERY_DEFAULT_MAX_PAGES,
    DISCOVERY_FIRST_PAGE,
    DISCOVERY_LINKS_STAT,
    DISCOVERY_PAGES_STAT,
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
    VINNYTSIA_HOUSES,
)
from real_estate.items import DiscoveryPage
from real_estate.scrapy_settings import DiscoverySettings


def olx_url(url: str) -> bool:
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    return (
        parsed.scheme in OLX_ALLOWED_SCHEMES
        and parsed.netloc.lower() in OLX_ALLOWED_HOSTS
    )


def normalize_discovery_urls(urls: Sequence[str] | None) -> list[str]:
    normalized = list(dict.fromkeys(urls or [VINNYTSIA_HOUSES]))
    if not all(
        olx_url(url) and OLX_HOUSE_SALES_PATH in urlsplit(url).path
        for url in normalized
    ):
        raise ValueError("use OLX results URLs")
    return normalized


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
    custom_settings = DiscoverySettings().model_dump(by_alias=True)

    def __init__(
        self,
        urls: Sequence[str] | None = None,
        max_pages: int | str = DISCOVERY_DEFAULT_MAX_PAGES,
        run_id: UUID | str | None = None,
        *,
        url: str | None = None,
    ):
        super().__init__()
        if url is not None and urls is not None:
            raise ValueError("use either url or urls")
        self.urls = normalize_discovery_urls([url] if url is not None else urls)
        self.max_pages = int(max_pages)
        if self.max_pages < DISCOVERY_FIRST_PAGE:
            raise ValueError("max_pages must be at least 1")
        self.run_id = UUID(run_id) if isinstance(run_id, str) else (run_id or uuid4())

    async def start(self):
        self.logger.info(
            "discovery_started run_id=%s source=%s urls=%s max_pages=%d",
            self.run_id,
            OLX_SOURCE,
            self.urls,
            self.max_pages,
        )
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
