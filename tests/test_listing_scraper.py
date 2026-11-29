import asyncio
import base64
import gzip
import unittest
from contextlib import closing
from os import environ
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

from botocore.exceptions import ClientError
from curl_cffi.requests import Headers
from pamqp.commands import Basic
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from infra.connections import bronze_client
from real_estate.bronze import BronzeStorage, ListingSnapshot, bronze_key
from real_estate.constants import BRONZE_READY_ROUTING_KEY, OLX_SOURCE
from real_estate.downloaders.target import (
    DownloadRefused,
    TargetDownloader,
    TargetResponse,
)
from real_estate.events import ListingFetch
from real_estate.listing_scraper import ListingScraper, consume, retry_delay
from real_estate.outbox import publish_next
from real_estate.repositories.discovery import DiscoveryRepository
from real_estate.repositories.fetch_jobs import FetchJob, FetchJobRepository
from real_estate.repositories.outbox import OutboxRepository

LISTING_URL = "https://www.olx.ua/d/uk/obyavlenie/test-ID11c14p.html"
BODY = b'<html><meta property="og:image" content="/photo.jpg"></html>'
DATABASE_URL = environ.get("DISCOVERY_TEST_DATABASE_URL")


def storage_error(status: int, operation: str) -> ClientError:
    return ClientError({"ResponseMetadata": {"HTTPStatusCode": status}}, operation)


class MemoryS3:
    def __init__(self):
        self.objects = {}

    def head_object(self, *, Bucket, Key):
        item = self.objects.get((Bucket, Key))
        if item is None:
            raise storage_error(404, "HeadObject")
        return {
            "ContentLength": len(item["Body"]),
            "ContentEncoding": item["ContentEncoding"],
            "Metadata": item["Metadata"],
        }

    def put_object(self, *, Bucket, Key, IfNoneMatch, **options):
        if IfNoneMatch != "*":
            raise AssertionError("Expected conditional write")
        if (Bucket, Key) in self.objects:
            raise storage_error(412, "PutObject")
        self.objects[Bucket, Key] = options


class ListingTargetTests(unittest.IsolatedAsyncioTestCase):
    @patch("real_estate.downloaders.target.LISTING_REQUEST_DELAY_SECONDS", 0)
    async def test_respects_robots_and_does_not_follow_non_listing_redirect(self):
        calls = []

        async def get(url, **kwargs):
            calls.append(url)
            kwargs["content_callback"](
                b"User-agent: *\nDisallow: /*blocked-ID\n"
                if url.endswith("robots.txt")
                else b""
            )
            headers = (
                {}
                if url.endswith("robots.txt")
                else {"Location": "https://example.invalid/"}
            )
            return SimpleNamespace(
                url=url,
                status_code=200 if url.endswith("robots.txt") else 302,
                headers=Headers(headers),
            )

        downloader = TargetDownloader(Mock(get=get))
        response = await downloader.fetch(LISTING_URL)
        self.assertEqual(response.status, 302)
        with self.assertRaises(DownloadRefused):
            await downloader.fetch(LISTING_URL.replace("test-ID", "blocked-ID"))
        self.assertEqual(calls, ["https://www.olx.ua/robots.txt", LISTING_URL])

    async def test_conditional_put_preserves_original_bytes(self):
        client = MemoryS3()
        storage = BronzeStorage(client, "bronze")
        job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, LISTING_URL)
        reply = TargetResponse(LISTING_URL, 200, "text/html", BODY)
        snapshot = ListingSnapshot.from_response(job, reply)
        self.assertEqual(snapshot.media_urls, ["https://www.olx.ua/photo.jpg"])
        await storage.put_once(job, snapshot)
        modified = snapshot.model_copy(update={"body_base64": "ZGlmZmVyZW50"})
        await storage.put_once(job, modified)
        data = gzip.decompress(client.objects["bronze", bronze_key(job)]["Body"])
        self.assertEqual(
            base64.b64decode(ListingSnapshot.model_validate_json(data).body_base64),
            BODY,
        )

    async def test_acknowledges_completed_deliveries_and_rejects_bad_messages(self):
        event = ListingFetch(schema_version=1, event_id=uuid4(), job_id=uuid4())
        good = Mock(
            body=event.model_dump_json().encode(), ack=AsyncMock(), reject=AsyncMock()
        )
        bad = Mock(body=b"invalid", reject=AsyncMock())
        messages = AsyncMock()
        messages.__aenter__.return_value = messages
        messages.__aiter__.return_value = [good, bad]
        queue = Mock(iterator=Mock(return_value=messages))
        scraper = Mock(process=AsyncMock(return_value=True))

        await consume(queue, scraper)

        scraper.process.assert_awaited_once_with(event.job_id)
        good.ack.assert_awaited_once_with()
        good.reject.assert_not_awaited()
        bad.reject.assert_awaited_once_with(requeue=False)


@unittest.skipUnless(DATABASE_URL, "requires a migrated PostgreSQL test database")
class ListingWorkerTests(unittest.IsolatedAsyncioTestCase):
    async def test_recovers_from_saved_snapshot_and_publishes_bronze_event(self):
        engine = create_async_engine(DATABASE_URL)
        self.addAsyncCleanup(engine.dispose)
        run_id = uuid4()
        discovery = DiscoveryRepository(engine)
        await discovery.register_page(run_id, {"ID11c14p": LISTING_URL})
        async with engine.connect() as connection:
            job_id = await connection.scalar(
                text("SELECT id FROM crawl.fetch_jobs WHERE run_id = :run_id"),
                {"run_id": run_id},
            )

        jobs = FetchJobRepository(engine)
        claimed = await jobs.claim(job_id, lease_seconds=0)
        self.assertIsNotNone(claimed)
        client = MemoryS3()
        storage = BronzeStorage(client, "bronze")
        snapshot = ListingSnapshot.from_response(
            claimed, TargetResponse(LISTING_URL, 200, "text/html", BODY)
        )
        await storage.put_once(claimed, snapshot)
        downloader = Mock(fetch=AsyncMock())
        scraper = ListingScraper(jobs, storage, downloader)
        self.assertTrue(await scraper.process(job_id))
        self.assertTrue(await scraper.process(job_id))
        downloader.fetch.assert_not_awaited()
        self.assertFalse(await jobs.capture(claimed, bronze_key(claimed)))

        exchange = AsyncMock()
        exchange.publish.return_value = Basic.Ack()
        outbox = OutboxRepository(engine)
        self.assertTrue(await publish_next(outbox, exchange, BRONZE_READY_ROUTING_KEY))
        self.assertFalse(await publish_next(outbox, exchange, BRONZE_READY_ROUTING_KEY))
        async with engine.connect() as connection:
            result = await connection.execute(
                text(
                    "SELECT status, attempts, raw_key FROM crawl.fetch_jobs WHERE id = :job_id"
                ),
                {"job_id": job_id},
            )
            self.assertEqual(result.one(), ("captured", 2, bronze_key(claimed)))
            # The other integration test drains listing.fetch with a test exchange.
            await connection.execute(
                text(
                    "UPDATE crawl.outbox SET published_at = clock_timestamp() WHERE routing_key = 'listing.fetch' AND payload->>'job_id' = :job_id"
                ),
                {"job_id": str(job_id)},
            )
            await connection.commit()

    async def test_retry_and_exhausted_jobs(self):
        engine = create_async_engine(DATABASE_URL)
        self.addAsyncCleanup(engine.dispose)
        run_id = uuid4()
        await DiscoveryRepository(engine).register_page(
            run_id, {"test-retry": LISTING_URL}
        )
        async with engine.connect() as connection:
            job_id = await connection.scalar(
                text("SELECT id FROM crawl.fetch_jobs WHERE run_id = :run_id"),
                {"run_id": run_id},
            )

        jobs = FetchJobRepository(engine)
        async with jobs.source_worker(OLX_SOURCE):
            with self.assertRaisesRegex(RuntimeError, "already running"):
                async with jobs.source_worker(OLX_SOURCE):
                    self.fail("expected advisory lock conflict")

        for attempt in range(1, 4):
            claim = await jobs.claim(job_id, lease_seconds=30)
            self.assertEqual(claim.attempts, attempt)
            state = await jobs.state(job_id)
            self.assertEqual(state.status, "running")
            self.assertIsNone(await jobs.claim(job_id, lease_seconds=30))
            delay = retry_delay(attempt)
            if delay is not None:
                self.assertTrue(await jobs.fail(claim, "temporary", retry_seconds=0))
                self.assertEqual((await jobs.state(job_id)).status, "retry_wait")
            else:
                self.assertTrue(await jobs.fail(claim, "exhausted", retry_seconds=None))
        self.assertEqual((await jobs.state(job_id)).status, "failed")
        self.assertIsNone(await jobs.claim(job_id, lease_seconds=30))

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE crawl.outbox SET published_at = clock_timestamp() WHERE routing_key = 'listing.fetch' AND payload->>'job_id' = :job_id"
                ),
                {"job_id": str(job_id)},
            )


@unittest.skipUnless(
    environ.get("SEAWEEDFS_TEST_ENDPOINT_URL"), "requires SeaweedFS mini"
)
class SeaweedConditionalWriteTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_first_conditional_put_wins(self):
        with (
            patch.dict(
                environ,
                {
                    "S3_ENDPOINT_URL": environ["SEAWEEDFS_TEST_ENDPOINT_URL"],
                    "AWS_ACCESS_KEY_ID": environ["S3_ACCESS_KEY"],
                    "AWS_SECRET_ACCESS_KEY": environ["S3_SECRET_KEY"],
                },
            ),
            closing(bronze_client()) as client,
        ):
            bucket = environ.get("S3_BUCKET", "bronze")
            job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, LISTING_URL)
            first = ListingSnapshot.from_response(
                job, TargetResponse(LISTING_URL, 200, "text/html", b"first")
            )
            second = ListingSnapshot.from_response(
                job, TargetResponse(LISTING_URL, 200, "text/html", b"second")
            )
            key = bronze_key(job)
            try:
                results = await asyncio.gather(
                    asyncio.to_thread(self.write_candidate, client, bucket, job, first),
                    asyncio.to_thread(
                        self.write_candidate, client, bucket, job, second
                    ),
                )
                (written,) = [snapshot for snapshot in results if snapshot is not None]
                self.assertTrue(await BronzeStorage(client, bucket).exists(job))
                with closing(client.get_object(Bucket=bucket, Key=key)["Body"]) as body:
                    stored = ListingSnapshot.model_validate_json(
                        gzip.decompress(body.read())
                    )
                self.assertEqual(stored, written)
            finally:
                client.delete_object(Bucket=bucket, Key=key)

    @staticmethod
    def write_candidate(client, bucket, job, snapshot):
        try:
            client.put_object(
                Bucket=bucket,
                Key=bronze_key(job),
                Body=gzip.compress(snapshot.model_dump_json().encode()),
                ContentType="application/json",
                ContentEncoding="gzip",
                Metadata={"capture-id": str(job.capture_id)},
                IfNoneMatch="*",
            )
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] not in (409, 412):
                raise
            return None
        return snapshot
