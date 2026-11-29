from time import monotonic

from curl_cffi import CurlOpt
from curl_cffi.requests import AsyncSession
from curl_cffi.requests.exceptions import ConnectionError as CurlConnectionError
from curl_cffi.requests.exceptions import Timeout as CurlTimeout
from scrapy import Request
from scrapy.core.downloader.handlers.base import BaseDownloadHandler
from scrapy.crawler import Crawler
from scrapy.exceptions import DownloadFailedError, DownloadTimeoutError
from scrapy.http import Headers, Response
from scrapy.responsetypes import responsetypes


class CurlDownloadHandler(BaseDownloadHandler):
    lazy = True

    def __init__(self, crawler: Crawler):
        super().__init__(crawler)
        self.timeout = crawler.settings.getfloat("DOWNLOAD_TIMEOUT")
        self.session = AsyncSession(
            allow_redirects=False,
            discard_cookies=True,
            default_headers=False,
            curl_options={CurlOpt.HTTP_CONTENT_DECODING: 0},
        )

    async def download_request(self, request: Request) -> Response:
        headers = [
            (name, value)
            for name, values in request.headers.items()
            if name.lower() != b"proxy-authorization"
            for value in values
        ]
        started = monotonic()
        try:
            result = await self.session.request(
                method=request.method,
                url=request.url,
                headers=headers,
                data=request.body or None,
                timeout=request.meta.get("download_timeout", self.timeout),
                accept_encoding=None,
            )
        except CurlTimeout as exc:
            raise DownloadTimeoutError(str(exc)) from exc
        except CurlConnectionError as exc:
            raise DownloadFailedError(str(exc)) from exc

        request.meta["download_latency"] = monotonic() - started
        response_headers = Headers(
            (name, value or b"") for name, value in result.headers.raw
        )
        response_type = responsetypes.from_args(
            headers=response_headers, url=result.url, body=result.content
        )
        return response_type(
            url=result.url,
            status=result.status_code,
            headers=response_headers,
            body=result.content,
        )

    async def close(self) -> None:
        await self.session.close()
