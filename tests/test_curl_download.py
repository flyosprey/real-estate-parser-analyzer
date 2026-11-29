import gzip
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock

from curl_cffi import CurlOpt
from curl_cffi.requests import AsyncSession
from scrapy import Request
from scrapy.downloadermiddlewares.httpcompression import HttpCompressionMiddleware
from scrapy.exceptions import DownloadCancelledError
from scrapy.http import HtmlResponse
from scrapy.settings import Settings

from real_estate.downloaders.curl import CurlDownloadHandler
from real_estate.scrapy_settings import ScrapySettings

TEST_BODY = b"x" * 4096


class TestServer(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        match self.path:
            case "/redirect":
                self.send_response(302)
                self.send_header("Location", "/html")
                self.send_header("Content-Length", "0")
                self.end_headers()
            case "/forbidden":
                self.send_response(403)
                self.send_header("Content-Length", "0")
                self.end_headers()
            case "/fixed":
                self.send_response(200)
                self.send_header("Content-Length", str(len(TEST_BODY)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(TEST_BODY)
            case "/chunked":
                self.send_response(200)
                self.send_header("Transfer-Encoding", "chunked")
                self.send_header("Connection", "close")
                self.end_headers()
                for start in range(0, len(TEST_BODY), 1024):
                    chunk = TEST_BODY[start : start + 1024]
                    self.wfile.write(f"{len(chunk):X}\r\n".encode() + chunk + b"\r\n")
                self.wfile.write(b"0\r\n\r\n")
            case _:
                body = gzip.compress(b"<html><title>Discovery</title></html>")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Encoding", "gzip")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Set-Cookie", "a=1")
                self.send_header("Set-Cookie", "b=2")
                self.end_headers()
                self.wfile.write(body)

    def log_message(self, format, *args):
        pass


class CurlDownloadTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), TestServer)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def setup_handler(self, settings: ScrapySettings) -> CurlDownloadHandler:
        self.endpoint = f"http://127.0.0.1:{self.server.server_port}"
        self.crawler = Mock(settings=Settings(settings.model_dump(by_alias=True)))
        session = AsyncSession(
            allow_redirects=False, curl_options={CurlOpt.HTTP_CONTENT_DECODING: 0}
        )
        handler = CurlDownloadHandler(self.crawler, session)
        self.addAsyncCleanup(handler.close)
        return handler

    async def test_transport_preserves_responses_for_scrapy_middleware(self):
        handler = self.setup_handler(ScrapySettings())

        redirect = await handler.download_request(Request(f"{self.endpoint}/redirect"))
        self.assertEqual(redirect.status, 302)
        self.assertEqual(redirect.headers["Location"], b"/html")

        forbidden = await handler.download_request(
            Request(f"{self.endpoint}/forbidden")
        )
        self.assertEqual(forbidden.status, 403)

        request = Request(f"{self.endpoint}/html", headers={"Accept-Encoding": "gzip"})
        response = await handler.download_request(request)
        self.assertEqual(response.headers.getlist("Set-Cookie"), [b"a=1", b"b=2"])
        middleware = HttpCompressionMiddleware.from_crawler(self.crawler)
        decoded = await middleware.process_response(request, response)
        self.assertIsInstance(decoded, HtmlResponse)
        self.assertEqual(decoded.css("title::text").get(), "Discovery")

    async def test_download_limit_applies_to_fixed_and_chunked_responses(self):
        handler = self.setup_handler(ScrapySettings(download_maxsize=2048))

        for path in ("/fixed", "/chunked"):
            with (
                self.subTest(path=path),
                self.assertRaisesRegex(DownloadCancelledError, "2048 bytes"),
            ):
                await handler.download_request(Request(f"{self.endpoint}{path}"))

    async def test_request_can_set_download_limit(self):
        handler = self.setup_handler(ScrapySettings(download_maxsize=2048))
        url = f"{self.endpoint}/fixed"

        for limit in (len(TEST_BODY), 0):
            with self.subTest(limit=limit):
                response = await handler.download_request(
                    Request(url, meta={"download_maxsize": limit})
                )
                self.assertEqual(response.body, TEST_BODY)
