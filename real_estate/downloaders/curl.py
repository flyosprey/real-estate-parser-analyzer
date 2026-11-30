from io import BytesIO
from time import monotonic

from curl_cffi import CurlECode, CurlOpt
from curl_cffi.curl import CURL_WRITEFUNC_ERROR
from curl_cffi.requests import AsyncSession
from curl_cffi.requests.exceptions import ConnectionError as CurlConnectionError
from curl_cffi.requests.exceptions import RequestException
from curl_cffi.requests.exceptions import Timeout as CurlTimeout
from scrapy import Request
from scrapy.core.downloader.handlers.base import BaseDownloadHandler
from scrapy.crawler import Crawler
from scrapy.exceptions import (
    DownloadCancelledError,
    DownloadFailedError,
    DownloadTimeoutError,
)
from scrapy.http import Headers, Response
from scrapy.responsetypes import responsetypes


class CurlDownloadHandler(BaseDownloadHandler):
    def __init__(self, crawler: Crawler, session: AsyncSession):
        super().__init__(crawler)
        self.timeout = crawler.settings.getfloat("DOWNLOAD_TIMEOUT")
        self.max_size = crawler.settings.getint("DOWNLOAD_MAXSIZE")
        self.session = session

    @classmethod
    def from_crawler(cls, crawler: Crawler) -> "CurlDownloadHandler":
        if crawler.settings.getbool("STANDARD_HTTP_TRANSPORT"):
            return cls(
                crawler,
                AsyncSession(
                    allow_redirects=False,
                    default_headers=False,
                    discard_cookies=True,
                    curl_options={CurlOpt.HTTP_CONTENT_DECODING: 0},
                ),
            )
        session = AsyncSession(
            impersonate="firefox",
            default_headers=True,
            allow_redirects=False,
            discard_cookies=False,
            timeout=15,
        )
        return cls(crawler, session)

    async def download_request(self, request: Request) -> Response:
        max_size = request.meta.get("download_maxsize", self.max_size)
        body = BytesIO()
        exceeded_limit = False

        def append_chunk(chunk: bytes) -> int:
            nonlocal exceeded_limit
            if max_size and body.tell() + len(chunk) > max_size:
                exceeded_limit = True
                body.close()
                return CURL_WRITEFUNC_ERROR
            return body.write(chunk)

        started = monotonic()
        try:
            result = await self.session.request(
                method=request.method,
                url=request.url,
                data=request.body or None,
                headers=request.headers.to_tuple_list()
                if not self.session.impersonate
                else None,
                timeout=request.meta.get("download_timeout", self.timeout),
                accept_encoding=None,
                content_callback=append_chunk,
            )
        except CurlTimeout as exc:
            raise DownloadTimeoutError(str(exc)) from exc
        except CurlConnectionError as exc:
            raise DownloadFailedError(str(exc)) from exc
        except RequestException as exc:
            if exceeded_limit and exc.code == CurlECode.WRITE_ERROR:
                raise DownloadCancelledError(
                    f"Response exceeds DOWNLOAD_MAXSIZE ({max_size} bytes)"
                ) from exc
            raise

        request.meta["download_latency"] = monotonic() - started
        response_headers = Headers(
            (name, value or b"") for name, value in result.headers.raw
        )
        content = body.getvalue()
        response_type = responsetypes.from_args(
            headers=response_headers, url=result.url, body=content
        )
        return response_type(
            url=result.url,
            status=result.status_code,
            headers=response_headers,
            body=content,
        )

    async def close(self) -> None:
        await self.session.close()
