import gzip
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock

from scrapy import Request
from scrapy.downloadermiddlewares.httpcompression import HttpCompressionMiddleware
from scrapy.http import HtmlResponse
from scrapy.settings import Settings

from real_estate.curl_download import CurlDownloadHandler
from real_estate.scrapy_settings import ScrapySettings


class TestServer(BaseHTTPRequestHandler):
    def do_GET(self):
        match self.path:
            case "/redirect":
                self.send_response(302)
                self.send_header("Location", "/html")
                self.end_headers()
            case "/forbidden":
                self.send_response(403)
                self.end_headers()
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

    async def test_transport_preserves_responses_for_scrapy_middleware(self):
        settings = ScrapySettings().model_dump(by_alias=True)
        crawler = Mock(settings=Settings(settings))
        handler = CurlDownloadHandler(crawler)
        self.addAsyncCleanup(handler.close)
        endpoint = f"http://127.0.0.1:{self.server.server_port}"

        redirect = await handler.download_request(Request(f"{endpoint}/redirect"))
        self.assertEqual(redirect.status, 302)
        self.assertEqual(redirect.headers["Location"], b"/html")

        forbidden = await handler.download_request(Request(f"{endpoint}/forbidden"))
        self.assertEqual(forbidden.status, 403)

        request = Request(f"{endpoint}/html", headers={"Accept-Encoding": "gzip"})
        response = await handler.download_request(request)
        self.assertEqual(response.headers.getlist("Set-Cookie"), [b"a=1", b"b=2"])
        middleware = HttpCompressionMiddleware.from_crawler(crawler)
        decoded = await middleware.process_response(request, response)
        self.assertIsInstance(decoded, HtmlResponse)
        self.assertEqual(decoded.css("title::text").get(), "Discovery")
