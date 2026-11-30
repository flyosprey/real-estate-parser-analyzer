from collections.abc import AsyncIterator, Iterator
from urllib.parse import urljoin
from uuid import UUID

from curl_cffi.requests.exceptions import RequestException
from scrapy import Request, Spider
from scrapy.exceptions import (
    DownloadCancelledError,
    DownloadFailedError,
    DownloadTimeoutError,
    IgnoreRequest,
)
from scrapy.http import Response
from twisted.python.failure import Failure

from real_estate.services.bronze import BronzeStorage
from real_estate.constants import (
    LISTING_MAX_REDIRECTS,
    LISTING_REDIRECT_HTTP_STATUSES,
    LISTING_RETRY_HTTP_STATUSES,
    OLX_DOMAIN,
    OLX_TARGET_SPIDER_NAME,
)
from real_estate.downloaders.rate_limit import TargetRateLimiter
from real_estate.models.fetch_jobs import FetchJob
from real_estate.models.target import TargetResponse
from real_estate.models.target_items import TargetPage
from real_estate.scrapy_settings import TargetSettings
from real_estate.services.target import (
    DownloadRefused,
    DownloadRetry,
    is_listing_url,
)


class OlxTargetSpider(Spider):
    name = OLX_TARGET_SPIDER_NAME
    allowed_domains = (OLX_DOMAIN,)
    custom_settings = TargetSettings().model_dump(by_alias=True)

    def __init__(
        self,
        *,
        storage: BronzeStorage,
        rate_limiter: TargetRateLimiter,
        job: FetchJob | None = None,
        jobs: list[FetchJob] | None = None,
    ):
        super().__init__()
        if (job is None) == (jobs is None):
            raise ValueError("Provide either job or jobs")
        self.jobs: list[FetchJob] = [job] if job is not None else list(jobs or ())
        self.job = job
        self.bronze_storage = storage
        self.rate_limiter = rate_limiter
        self.failures: dict[UUID, Exception] = {}

    async def start(self) -> AsyncIterator[Request]:
        for job in self.jobs:
            if not is_listing_url(job.url):
                self.failures[job.job_id] = DownloadRefused(
                    "URL is outside the supported OLX listing paths"
                )
                continue
            yield self._request(job.url, job=job, redirects=0)

    def _request(
        self, url: str, *, job: FetchJob, redirects: int, remaining: float | None = None
    ) -> Request:
        return Request(
            url,
            callback=self.parse,
            errback=self.page_error,
            cb_kwargs={"redirects": redirects, "job": job},
            meta={
                "handle_httpstatus_all": True,
                "target_job": job,
                "target_remaining": remaining,
            },
        )

    def parse(
        self,
        response: Response,
        redirects: int = 0,
        job: FetchJob | None = None,
        **kwargs: object,
    ) -> Iterator[TargetPage | Request]:
        job = job or self.job
        if job is None:
            raise RuntimeError("Missing job for listing response")
        if (
            response.status in LISTING_RETRY_HTTP_STATUSES
            or 500 <= response.status < 600
        ):
            retry_after = self._header(response, "Retry-After") or ""
            delay = (
                int(retry_after)
                if retry_after.isdecimal() and len(retry_after) <= 8
                else None
            )
            raise DownloadRetry(f"listing HTTP {response.status}", retry_after=delay)

        location = self._header(response, "Location")
        if response.status in LISTING_REDIRECT_HTTP_STATUSES and location:
            try:
                next_url = urljoin(response.url, location)
            except ValueError:
                next_url = ""
            if is_listing_url(next_url):
                if redirects >= LISTING_MAX_REDIRECTS:
                    raise DownloadRefused("listing redirect limit exceeded")
                remaining = (
                    response.meta.get("target_remaining") if response.request else None
                )
                yield self._request(
                    next_url, job=job, redirects=redirects + 1, remaining=remaining
                )
                return

        yield TargetPage(
            job,
            TargetResponse(
                response.url,
                response.status,
                self._header(response, "Content-Type"),
                response.body,
            ),
        )

    def page_error(self, failure: Failure) -> None:
        if failure.check(DownloadRefused):
            raise DownloadRefused(str(failure.value)) from failure.value
        if failure.check(DownloadTimeoutError, TimeoutError):
            raise DownloadRetry("listing download timed out") from failure.value
        if failure.check(DownloadCancelledError, IgnoreRequest):
            raise DownloadRefused(str(failure.value)) from failure.value
        if failure.check(DownloadFailedError, RequestException):
            raise DownloadRetry(
                f"listing transport: {type(failure.value).__name__}"
            ) from failure.value
        raise RuntimeError("Unexpected listing download error") from failure.value

    @staticmethod
    def _header(response: Response, name: str) -> str | None:
        value = response.headers.get(name)
        return value.decode("latin-1") if value is not None else None
