import asyncio
import base64
import gzip
import unittest
from contextlib import closing
from os import environ
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

from botocore.exceptions import ClientError
from pamqp.commands import Basic
from scrapy.pipelines import ItemPipelineManager
from scrapy.settings import Settings
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from infra.connections import bronze_client
from real_estate.services.bronze import BronzeStorage, bronze_key
from real_estate.constants import BRONZE_READY_ROUTING_KEY, OLX_SOURCE
from real_estate.models.events import ListingFetch
from real_estate.consumers.listing_consumer import ListingMessageConsumer
from real_estate.services.listing_processor import ListingJobProcessor, retry_delay
from real_estate.services.outbox import publish_next
from real_estate.models.fetch_jobs import FetchJob
from real_estate.models.snapshot import ListingSnapshot
from real_estate.models.target import TargetResponse
from real_estate.models.target_items import TargetPage, TargetSnapshot
from real_estate.repositories.fetch_jobs import FetchJobRepository
from real_estate.repositories.outbox import OutboxRepository
from real_estate.repositories.page_registration import PageRegistrationRepository
from real_estate.repositories.source_lock import SourceWorkerLock
from real_estate.scrapy_settings import TargetSettings
from real_estate.services.target import DownloadRetry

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
    async def test_pipeline_creates_and_stores_snapshot_before_capture(self):
        job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, LISTING_URL)
        reply = TargetResponse(LISTING_URL, 200, "text/html", BODY)
        client = MemoryS3()
        storage = BronzeStorage(client, "bronze")
        crawler = Mock(
            settings=Settings(TargetSettings().model_dump(by_alias=True)),
            spider=Mock(bronze_storage=storage),
        )
        pipeline = ItemPipelineManager.from_crawler(crawler)
        captured = []

        async def crawl(job):
            captured.append(await pipeline.process_item_async(TargetPage(job, reply)))

        async def capture(job, key):
            self.assertTrue(await storage.exists(job))
            return True

        jobs = Mock(capture=AsyncMock(side_effect=capture))
        processor = ListingJobProcessor(jobs, storage, crawl)
        await processor._process_claim(job)
        jobs.capture.assert_awaited_once_with(job, bronze_key(job))
        (result,) = captured
        self.assertIsInstance(result, TargetSnapshot)
        self.assertEqual(result.job, job)
        self.assertEqual(result.snapshot.media_urls, ["https://www.olx.ua/photo.jpg"])

    async def test_snapshot_failure_prevents_storage_and_capture(self):
        job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, LISTING_URL)
        reply = TargetResponse(LISTING_URL, 200, "text/html", BODY)
        storage = Mock(exists=AsyncMock(return_value=False), put_once=AsyncMock())
        crawler = Mock(
            settings=Settings(TargetSettings().model_dump(by_alias=True)),
            spider=Mock(bronze_storage=storage),
        )
        pipeline = ItemPipelineManager.from_crawler(crawler)
        jobs = Mock(capture=AsyncMock())

        async def crawl(job):
            await pipeline.process_item_async(TargetPage(job, reply))

        processor = ListingJobProcessor(jobs, storage, crawl)
        with patch.object(
            ListingSnapshot, "from_response", side_effect=RuntimeError("snapshot failure")
        ):
            with self.assertRaisesRegex(RuntimeError, "snapshot failure"):
                await processor._process_claim(job)
        storage.put_once.assert_not_awaited()
        jobs.capture.assert_not_awaited()

    async def test_pipeline_write_error_propagates_without_capture(self):
        job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, LISTING_URL)
        reply = TargetResponse(LISTING_URL, 200, "text/html", BODY)
        storage = Mock(
            exists=AsyncMock(return_value=False),
            put_once=AsyncMock(side_effect=RuntimeError("storage failure")),
        )
        crawler = Mock(
            settings=Settings(TargetSettings().model_dump(by_alias=True)),
            spider=Mock(bronze_storage=storage),
        )
        pipeline = ItemPipelineManager.from_crawler(crawler)
        jobs = Mock(capture=AsyncMock())

        async def crawl(job):
            await pipeline.process_item_async(TargetPage(job, reply))

        processor = ListingJobProcessor(jobs, storage, crawl)
        with self.assertRaisesRegex(RuntimeError, "storage failure"):
            await processor._process_claim(job)
        jobs.capture.assert_not_awaited()

    async def test_failed_or_missing_job_is_rejected(self):
        jobs = Mock(
            claim=AsyncMock(return_value=None),
            state=AsyncMock(side_effect=[None, Mock(status="failed")]),
        )
        processor = ListingJobProcessor(jobs, Mock(), AsyncMock())
        self.assertFalse(await processor.process(uuid4()))
        self.assertFalse(await processor.process(uuid4()))

    async def test_exhausted_retry_records_permanent_failure(self):
        job = FetchJob(uuid4(), uuid4(), uuid4(), 3, OLX_SOURCE, LISTING_URL)
        jobs = Mock(fail=AsyncMock(return_value=True), capture=AsyncMock())
        processor = ListingJobProcessor(
            jobs,
            Mock(exists=AsyncMock(return_value=False)),
            AsyncMock(side_effect=DownloadRetry("temporary")),
        )
        await processor._process_claim(job)
        jobs.fail.assert_awaited_once_with(job, "temporary", None)
        jobs.capture.assert_not_awaited()

    async def test_persistence_failure_prevents_capture(self):
        job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, LISTING_URL)
        jobs = Mock(capture=AsyncMock())
        processor = ListingJobProcessor(
            jobs,
            Mock(exists=AsyncMock(return_value=False)),
            AsyncMock(side_effect=RuntimeError("pipeline failed")),
        )
        with self.assertRaisesRegex(RuntimeError, "pipeline failed"):
            await processor._process_claim(job)
        jobs.capture.assert_not_awaited()

    async def test_processor_processes_and_captures_job(self):
        job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, LISTING_URL)
        jobs = Mock(
            claim=AsyncMock(side_effect=[job, None]),
            state=AsyncMock(return_value=Mock(status="captured")),
            capture=AsyncMock(return_value=True),
        )
        crawl = AsyncMock()
        processor = ListingJobProcessor(
            jobs, Mock(exists=AsyncMock(return_value=False)), crawl
        )
        self.assertTrue(await processor.process(job.job_id))
        crawl.assert_awaited_once_with(job)
        jobs.capture.assert_awaited_once_with(job, bronze_key(job))

    async def test_batch_captures_success_and_records_independent_failure(self):
        first = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, LISTING_URL)
        second = FetchJob(uuid4(), uuid4(), uuid4(), 3, OLX_SOURCE, LISTING_URL)
        claims = {first.job_id: first, second.job_id: second}
        states = {first.job_id: "captured", second.job_id: "failed"}
        jobs = Mock(
            claim=AsyncMock(side_effect=lambda job_id, lease: claims.pop(job_id, None)),
            state=AsyncMock(side_effect=lambda job_id: Mock(status=states[job_id])),
            capture=AsyncMock(return_value=True),
            fail=AsyncMock(return_value=True),
        )
        storage = Mock(exists=AsyncMock(return_value=False))
        crawl_batch = AsyncMock(return_value={
            first.job_id: None, second.job_id: DownloadRetry("temporary"),
        })
        completed = AsyncMock()
        processor = ListingJobProcessor(jobs, storage, AsyncMock())
        self.assertTrue(callable(getattr(processor, "process_batch", None)))

        await processor.process_batch([first.job_id, second.job_id], crawl_batch, completed)

        crawl_batch.assert_awaited_once()
        self.assertCountEqual(crawl_batch.await_args.args[0], [first, second])
        jobs.capture.assert_awaited_once_with(first, bronze_key(first))
        jobs.fail.assert_awaited_once_with(second, "temporary", None)
        self.assertCountEqual(
            completed.await_args_list,
            [unittest.mock.call(first.job_id, True), unittest.mock.call(second.job_id, False)],
        )

    async def test_batch_renews_leases_while_crawl_is_running(self):
        job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, LISTING_URL)
        jobs = Mock(
            claim=AsyncMock(side_effect=[job, None]),
            state=AsyncMock(return_value=Mock(status="captured")),
            capture=AsyncMock(return_value=True),
            renew=AsyncMock(return_value=True),
        )
        async def slow_crawl(jobs):
            await asyncio.sleep(0.08)
            return {job.job_id: None}

        processor = ListingJobProcessor(jobs, Mock(exists=AsyncMock(return_value=False)), AsyncMock())
        with patch("real_estate.services.listing_processor.LISTING_LEASE_SECONDS", 0.06):
            await processor.process_batch([job.job_id], slow_crawl, AsyncMock())
        self.assertGreaterEqual(jobs.renew.await_count, 1)

    async def test_lost_lease_cancels_batch_without_capture_or_ack(self):
        job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, LISTING_URL)
        jobs = Mock(
            claim=AsyncMock(return_value=job), capture=AsyncMock(),
            renew=AsyncMock(return_value=False),
        )
        cancelled = asyncio.Event()

        async def blocked_crawl(claims):
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        completed = AsyncMock()
        processor = ListingJobProcessor(jobs, Mock(exists=AsyncMock(return_value=False)), AsyncMock())
        with patch("real_estate.services.listing_processor.LISTING_LEASE_SECONDS", 0.06):
            with self.assertRaisesRegex(RuntimeError, "Lost lease"):
                await processor.process_batch([job.job_id], blocked_crawl, completed)
        self.assertTrue(cancelled.is_set())
        jobs.capture.assert_not_awaited()
        completed.assert_not_awaited()

    async def test_processor_reuses_existing_snapshot(self):
        job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, LISTING_URL)
        jobs = Mock(capture=AsyncMock(return_value=True))
        crawl = AsyncMock()
        processor = ListingJobProcessor(
            jobs, Mock(exists=AsyncMock(return_value=True)), crawl
        )
        await processor._process_claim(job)
        crawl.assert_not_awaited()
        jobs.capture.assert_awaited_once_with(job, bronze_key(job))

    async def test_processor_records_download_retry(self):
        job = FetchJob(uuid4(), uuid4(), uuid4(), 1, OLX_SOURCE, LISTING_URL)
        jobs = Mock(fail=AsyncMock(return_value=True), capture=AsyncMock())
        processor = ListingJobProcessor(
            jobs,
            Mock(exists=AsyncMock(return_value=False)),
            AsyncMock(side_effect=DownloadRetry("temporary", retry_after=60)),
        )
        await processor._process_claim(job)
        jobs.fail.assert_awaited_once_with(job, "temporary", retry_delay(1, 60))
        jobs.capture.assert_not_awaited()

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
        failed_event = ListingFetch(schema_version=1, event_id=uuid4(), job_id=uuid4())
        good = Mock(
            body=event.model_dump_json().encode(), ack=AsyncMock(), reject=AsyncMock()
        )
        failed = Mock(
            body=failed_event.model_dump_json().encode(), ack=AsyncMock(), reject=AsyncMock()
        )
        bad = Mock(body=b"invalid", reject=AsyncMock())

        async def process(job_ids, crawl, completed):
            await completed(event.job_id, True)
            await completed(failed_event.job_id, False)

        processor = Mock(process_batch=AsyncMock(side_effect=process))
        consumer = ListingMessageConsumer(Mock(), processor, AsyncMock())
        await consumer._process_messages([good, failed, bad])

        self.assertEqual(
            processor.process_batch.await_args.args[0], [event.job_id, failed_event.job_id]
        )
        good.ack.assert_awaited_once_with()
        good.reject.assert_not_awaited()
        failed.ack.assert_not_awaited()
        failed.reject.assert_awaited_once_with(requeue=False)
        bad.reject.assert_awaited_once_with(requeue=False)

    async def test_consumer_propagates_unexpected_processing_error(self):
        event = ListingFetch(schema_version=1, event_id=uuid4(), job_id=uuid4())
        message = Mock(
            body=event.model_dump_json().encode(), ack=AsyncMock(), reject=AsyncMock()
        )
        processor = Mock(process_batch=AsyncMock(side_effect=RuntimeError("worker failed")))
        consumer = ListingMessageConsumer(Mock(), processor, AsyncMock())

        with self.assertRaisesRegex(RuntimeError, "worker failed"):
            await consumer._process_messages([message])
        message.ack.assert_not_awaited()
        message.reject.assert_not_awaited()


@unittest.skipUnless(DATABASE_URL, "requires a migrated PostgreSQL test database")
class ListingWorkerTests(unittest.IsolatedAsyncioTestCase):
    async def test_capture_rolls_back_if_bronze_event_insert_fails(self):
        engine = create_async_engine(DATABASE_URL)
        self.addAsyncCleanup(engine.dispose)
        run_id = uuid4()
        key = f"capture-rollback-{uuid4()}"
        await PageRegistrationRepository(engine).register_page(run_id, {key: LISTING_URL})
        async with engine.connect() as connection:
            job_id = await connection.scalar(
                text("SELECT id FROM crawl.fetch_jobs WHERE run_id = :run_id"),
                {"run_id": run_id},
            )

        async def cleanup():
            async with engine.begin() as connection:
                await connection.execute(
                    text("DELETE FROM crawl.outbox WHERE payload->>'job_id' = :job_id"),
                    {"job_id": str(job_id)},
                )
                await connection.execute(
                    text("DELETE FROM crawl.fetch_jobs WHERE id = :job_id"),
                    {"job_id": job_id},
                )
                await connection.execute(
                    text(
                        "DELETE FROM crawl.targets "
                        "WHERE source = :source AND source_url_key = :key"
                    ),
                    {"source": OLX_SOURCE, "key": key},
                )

        self.addAsyncCleanup(cleanup)
        jobs = FetchJobRepository(engine)
        job = await jobs.claim(job_id, lease_seconds=30)
        with patch("real_estate.repositories.fetch_jobs.BRONZE_READY_ROUTING_KEY", None):
            with self.assertRaises(IntegrityError):
                await jobs.capture(job, bronze_key(job))
        self.assertEqual((await jobs.state(job_id)).status, "running")

    async def test_recovers_from_saved_snapshot_and_publishes_bronze_event(self):
        engine = create_async_engine(DATABASE_URL)
        self.addAsyncCleanup(engine.dispose)
        run_id = uuid4()
        discovery = PageRegistrationRepository(engine)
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
        fetch = AsyncMock()
        processor = ListingJobProcessor(jobs, storage, fetch)
        self.assertTrue(await processor.process(job_id))
        self.assertTrue(await processor.process(job_id))
        fetch.assert_not_awaited()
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
        await PageRegistrationRepository(engine).register_page(
            run_id, {"test-retry": LISTING_URL}
        )
        async with engine.connect() as connection:
            job_id = await connection.scalar(
                text("SELECT id FROM crawl.fetch_jobs WHERE run_id = :run_id"),
                {"run_id": run_id},
            )

        jobs = FetchJobRepository(engine)
        async with SourceWorkerLock(engine).source_worker(OLX_SOURCE):
            with self.assertRaisesRegex(RuntimeError, "already running"):
                async with SourceWorkerLock(engine).source_worker(OLX_SOURCE):
                    self.fail("expected advisory lock conflict")

        for attempt in range(1, 4):
            claim = await jobs.claim(job_id, lease_seconds=30)
            self.assertEqual(claim.attempts, attempt)
            self.assertTrue(await jobs.renew(claim, lease_seconds=30))
            state = await jobs.state(job_id)
            self.assertEqual(state.status, "running")
            self.assertIsNone(await jobs.claim(job_id, lease_seconds=30))
            delay = retry_delay(attempt)
            if delay is not None:
                self.assertTrue(await jobs.fail(claim, "temporary", retry_seconds=0))
                self.assertEqual((await jobs.state(job_id)).status, "retry_wait")
            else:
                self.assertTrue(await jobs.fail(claim, "exhausted", retry_seconds=None))
            self.assertFalse(await jobs.renew(claim, lease_seconds=30))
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
