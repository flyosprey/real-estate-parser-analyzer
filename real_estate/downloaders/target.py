import asyncio
from dataclasses import dataclass
from io import BytesIO
from time import monotonic
from urllib.parse import urljoin, urlsplit

from curl_cffi.curl import CURL_WRITEFUNC_ERROR
from curl_cffi.requests import AsyncSession, Headers
from curl_cffi.requests.exceptions import RequestException
from scrapy.robotstxt import ProtegoRobotParser

from real_estate.constants import (
    LISTING_MAX_BODY_BYTES,
    LISTING_MAX_REDIRECTS,
    LISTING_REDIRECT_HTTP_STATUSES,
    LISTING_REQUEST_DELAY_SECONDS,
    LISTING_REQUEST_TIMEOUT_SECONDS,
    LISTING_RETRY_HTTP_STATUSES,
    LISTING_ROBOTS_CACHE_SECONDS,
    LISTING_USER_AGENT,
    OLX_ALLOWED_HOSTS,
    OLX_LISTING_PATH,
)


class DownloadRefused(Exception):
    pass


class DownloadRetry(Exception):
    def __init__(self, message: str, retry_after: int | None = None):
        super().__init__(message)
        self.retry_after = retry_after


@dataclass(frozen=True)
class TargetResponse:
    url: str
    status: int
    content_type: str | None
    body: bytes


def is_listing_url(url: str) -> bool:
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    return (
        parsed.scheme == "https"
        and parsed.netloc.lower() in OLX_ALLOWED_HOSTS
        and OLX_LISTING_PATH.fullmatch(parsed.path) is not None
    )


class TargetDownloader:
    def __init__(self, session: AsyncSession):
        self._session = session
        self._robots: dict[str, tuple[float, ProtegoRobotParser]] = {}
        self._next_request_at = 0.0

    async def fetch(self, url: str) -> TargetResponse:
        try:
            async with asyncio.timeout(LISTING_REQUEST_TIMEOUT_SECONDS):
                return await self._fetch_listing(url)
        except TimeoutError as exc:
            raise DownloadRetry("listing download timed out") from exc

    async def _fetch_listing(self, url: str) -> TargetResponse:
        for _ in range(LISTING_MAX_REDIRECTS + 1):
            if not is_listing_url(url):
                raise DownloadRefused("URL is outside the supported OLX listing paths")
            await self._check_robots(url)
            response, headers = await self._get(url)
            location = headers.get("location")
            if response.status not in LISTING_REDIRECT_HTTP_STATUSES or not location:
                return response
            try:
                next_url = urljoin(url, location)
            except ValueError:
                return response
            if not is_listing_url(next_url):
                return response
            url = next_url
        raise DownloadRefused("listing redirect limit exceeded")

    async def _check_robots(self, url: str) -> None:
        host = urlsplit(url).netloc
        cached = self._robots.get(host)
        if cached is None or cached[0] <= monotonic():
            response, _ = await self._get(f"https://{host}/robots.txt")
            if response.status in (404, 410):
                rules = b""
            elif 200 <= response.status < 300:
                rules = response.body
            else:
                raise DownloadRefused(
                    f"could not verify robots.txt (HTTP {response.status})"
                )
            cached = (
                monotonic() + LISTING_ROBOTS_CACHE_SECONDS,
                ProtegoRobotParser(rules, None),
            )
            self._robots[host] = cached
        if not cached[1].allowed(url, LISTING_USER_AGENT):
            raise DownloadRefused("listing blocked by robots.txt")

    async def _get(self, url: str) -> tuple[TargetResponse, Headers]:
        await asyncio.sleep(max(0, self._next_request_at - monotonic()))
        self._next_request_at = monotonic() + LISTING_REQUEST_DELAY_SECONDS
        with BytesIO() as body:
            exceeded = False

            def write(chunk: bytes) -> int:
                nonlocal exceeded
                if body.tell() + len(chunk) > LISTING_MAX_BODY_BYTES:
                    exceeded = True
                    return CURL_WRITEFUNC_ERROR
                return body.write(chunk)

            try:
                response = await self._session.get(
                    url, allow_redirects=False, content_callback=write
                )
            except RequestException as exc:
                if exceeded:
                    raise DownloadRefused(
                        "listing response exceeds the size limit"
                    ) from exc
                raise DownloadRetry(f"listing transport: {type(exc).__name__}") from exc
            status = response.status_code
            if status in LISTING_RETRY_HTTP_STATUSES or 500 <= status < 600:
                retry_after = response.headers.get("retry-after") or ""
                delay = (
                    int(retry_after)
                    if retry_after.isdecimal() and len(retry_after) <= 8
                    else None
                )
                raise DownloadRetry(f"listing HTTP {status}", retry_after=delay)
            return TargetResponse(
                response.url,
                status,
                response.headers.get("content-type"),
                body.getvalue(),
            ), response.headers
