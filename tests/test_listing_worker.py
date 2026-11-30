import asyncio
import subprocess
import sys
import unittest
from os import environ
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

from aio_pika import DeliveryMode, Message
from botocore.exceptions import ClientError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from infra.bootstrap import declare_queues
from infra.connections import bronze_client, connect_broker, database_url
from real_estate.constants import LISTING_FETCH_ROUTING_KEY, OLX_SOURCE
from real_estate.models.events import ListingFetch
from real_estate.consumers.listing_worker import run_worker
from real_estate.repositories.page_registration import PageRegistrationRepository
from test_listing_runner import FakeDownloadHandler


class BlockingBatchDownloadHandler(FakeDownloadHandler):
    def __init__(self, crawler):
        super().__init__(crawler)
        self.listings = 0

    async def download_request(self, request):
        if not request.url.endswith("/robots.txt"):
            self.listings += 1
            if self.listings == 2:
                await asyncio.Event().wait()
        return await super().download_request(request)


class ListingWorkerTests(unittest.IsolatedAsyncioTestCase):
    async def test_composes_components_and_closes_resources_on_failure(self):
        engine = Mock(dispose=AsyncMock())
        jobs = Mock()
        lock_context = AsyncMock()
        lock = Mock(source_worker=Mock(return_value=lock_context))
        queue = Mock()
        channel = Mock(set_qos=AsyncMock(), get_queue=AsyncMock(return_value=queue))
        broker = AsyncMock()
        broker.__aenter__.return_value = broker
        broker.channel.return_value = channel
        s3 = Mock()
        storage = Mock()
        crawl_runner = Mock()
        processor = Mock()
        consumer = Mock(consume=AsyncMock(side_effect=RuntimeError("consumer stopped")))
        runner = Mock()

        with (
            patch.dict(environ, {"S3_BUCKET": "bronze"}),
            patch("real_estate.consumers.listing_worker.database_url", return_value="db"),
            patch("real_estate.consumers.listing_worker.create_async_engine", return_value=engine),
            patch("real_estate.consumers.listing_worker.FetchJobRepository", return_value=jobs),
            patch("real_estate.consumers.listing_worker.SourceWorkerLock", return_value=lock),
            patch(
                "real_estate.consumers.listing_worker.connect_broker",
                new=AsyncMock(return_value=broker),
            ),
            patch("real_estate.consumers.listing_worker.bronze_client", return_value=s3),
            patch("real_estate.consumers.listing_worker.asyncio.to_thread", new=AsyncMock()),
            patch("real_estate.consumers.listing_worker.BronzeStorage", return_value=storage),
            patch(
                "real_estate.consumers.listing_worker.ListingCrawlRunner",
                return_value=crawl_runner,
            ) as crawl_cls,
            patch(
                "real_estate.consumers.listing_worker.ListingJobProcessor",
                return_value=processor,
            ) as processor_cls,
            patch(
                "real_estate.consumers.listing_worker.ListingMessageConsumer",
                return_value=consumer,
            ) as consumer_cls,
        ):
            with self.assertRaisesRegex(RuntimeError, "consumer stopped"):
                await run_worker(runner)

        lock.source_worker.assert_called_once_with(OLX_SOURCE)
        channel.set_qos.assert_awaited_once_with(prefetch_count=50)
        channel.get_queue.assert_awaited_once_with(LISTING_FETCH_ROUTING_KEY, ensure=True)
        crawl_cls.assert_called_once_with(runner, storage)
        processor_cls.assert_called_once_with(jobs, storage, crawl_runner.crawl)
        consumer_cls.assert_called_once_with(queue, processor, crawl_runner.crawl_batch)
        s3.close.assert_called_once_with()
        broker.__aexit__.assert_awaited_once()
        lock_context.__aexit__.assert_awaited_once()
        engine.dispose.assert_awaited_once_with()

    async def test_shutdown_cancels_worker_and_waits_for_cleanup(self):
        from real_estate.consumers.listing_worker import _run

        started = asyncio.Event()
        cleaned = asyncio.Event()

        async def worker(runner):
            try:
                started.set()
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                cleaned.set()

        reactor = Mock()
        with patch("real_estate.consumers.listing_worker.run_worker", side_effect=worker):
            task = asyncio.create_task(_run(reactor))
            await started.wait()
            trigger = reactor.addSystemEventTrigger.call_args.args[2]
            deferred = trigger()
            await deferred.asFuture(asyncio.get_running_loop())
            await task

        self.assertTrue(cleaned.is_set())

    def test_worker_starts_and_shuts_down_under_asyncio_reactor(self):
        script = """
import asyncio
from unittest.mock import patch
from scrapy.utils.defer import deferred_f_from_coro_f
from scrapy.utils.reactor import install_reactor
install_reactor()
from twisted.internet.task import react
from real_estate.consumers.listing_worker import _run
async def worker(runner):
    try:
        from twisted.internet import reactor
        reactor.callLater(0.01, reactor.stop)
        await asyncio.Event().wait()
    finally:
        print("cleanup complete")
with patch("real_estate.consumers.listing_worker.run_worker", side_effect=worker):
    react(deferred_f_from_coro_f(_run))
"""
        result = subprocess.run(
            [sys.executable, "-c", script], capture_output=True, text=True, timeout=10
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("cleanup complete", result.stdout)


@unittest.skipUnless(
    environ.get("LISTING_WORKER_INTEGRATION"),
    "requires isolated PostgreSQL, RabbitMQ and SeaweedFS",
)
class ListingWorkerIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_worker_captures_and_acknowledges_batch(self):
        engine = create_async_engine(database_url())
        self.addAsyncCleanup(engine.dispose)
        run_id = uuid4()
        keys = [str(uuid4()), str(uuid4())]
        await PageRegistrationRepository(engine).register_page(
            run_id, {
                keys[0]: "https://www.olx.ua/d/uk/obyavlenie/test-ID11c14p.html",
                keys[1]: "https://www.olx.ua/d/uk/obyavlenie/other-ID12345.html",
            }
        )
        async with engine.connect() as connection:
            jobs = (await connection.execute(
                text("SELECT id, capture_id FROM crawl.fetch_jobs WHERE run_id = :run_id"),
                {"run_id": run_id},
            )).all()
            job_ids = [job.id for job in jobs]
        self.assertEqual(len(job_ids), 2)

        async def cleanup():
            async with engine.begin() as connection:
                await connection.execute(
                    text("""
                        DELETE FROM crawl.outbox
                        WHERE payload->>'job_id' IN (
                               SELECT id::text FROM crawl.fetch_jobs
                               WHERE run_id = :run_id
                           )
                           OR payload->>'capture_id' IN (
                               SELECT capture_id::text FROM crawl.fetch_jobs
                               WHERE run_id = :run_id
                           )
                    """),
                    {"run_id": run_id},
                )
                await connection.execute(
                    text("DELETE FROM crawl.fetch_jobs WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
                await connection.execute(
                    text(
                        "DELETE FROM crawl.targets "
                        "WHERE source = :source AND source_url_key = ANY(:keys)"
                    ),
                    {"source": OLX_SOURCE, "keys": keys},
                )

        self.addAsyncCleanup(cleanup)
        async with await connect_broker() as broker:
            channel = await broker.channel()
            await declare_queues(channel)
            queue = await channel.get_queue(LISTING_FETCH_ROUTING_KEY)
            for job_id in job_ids:
                event = ListingFetch(schema_version=1, event_id=uuid4(), job_id=job_id)
                await channel.default_exchange.publish(
                    Message(
                        event.model_dump_json().encode(),
                        delivery_mode=DeliveryMode.PERSISTENT,
                    ),
                    routing_key=LISTING_FETCH_ROUTING_KEY,
                )
            script = """
import sys
sys.path.insert(0, "tests")
from real_estate.spiders.olx_target import OlxTargetSpider
from real_estate.consumers.listing_worker import main
OlxTargetSpider.custom_settings["TARGET_DOWNLOAD_HANDLER"] = "test_listing_runner.FakeDownloadHandler"
main()
"""
            blocked_script = script.replace(
                "test_listing_runner.FakeDownloadHandler",
                "test_listing_worker.BlockingBatchDownloadHandler",
            )
            blocked_process = await asyncio.create_subprocess_exec(
                sys.executable, "-c", blocked_script,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            client = bronze_client()
            saved_key = None
            saved_bytes = None
            try:
                async with asyncio.timeout(30):
                    while saved_key is None:
                        if blocked_process.returncode is not None:
                            output = (await blocked_process.communicate())[0].decode()
                            self.fail(f"worker exited early: {output}")
                        for job in jobs:
                            key = f"olx/listings/{job.capture_id}.json.gz"
                            try:
                                obj = await asyncio.to_thread(
                                    client.get_object, Bucket=environ["S3_BUCKET"], Key=key
                                )
                            except ClientError as exc:
                                if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                                    raise
                            else:
                                with obj["Body"] as body:
                                    saved_bytes = body.read()
                                saved_key = key
                                break
                        await asyncio.sleep(0.1)
            finally:
                client.close()
                if blocked_process.returncode is None:
                    blocked_process.terminate()
                try:
                    output = (await asyncio.wait_for(blocked_process.communicate(), 10))[0].decode()
                except TimeoutError:
                    blocked_process.kill()
                    await blocked_process.communicate()
                    raise
            self.assertEqual(blocked_process.returncode, 0, output)
            self.assertEqual(output.count("Spider opened"), 1, output)
            redelivered = [await queue.get(fail=False), await queue.get(fail=False)]
            self.assertTrue(all(message is not None and message.redelivered for message in redelivered))
            for message in redelivered:
                await message.nack(requeue=True)
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE crawl.fetch_jobs "
                        "SET lease_expires_at = clock_timestamp() - interval '1 second' "
                        "WHERE run_id = :run_id AND status = 'running'"
                    ),
                    {"run_id": run_id},
                )

            process = await asyncio.create_subprocess_exec(
                sys.executable, "-c", script,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            try:
                rows = []
                async with asyncio.timeout(30):
                    while len(rows) != 2 or any(row.status != "captured" for row in rows):
                        if process.returncode is not None:
                            output = (await process.communicate())[0].decode()
                            self.fail(f"worker exited early: {output}")
                        async with engine.connect() as connection:
                            rows = (await connection.execute(
                                text(
                                    "SELECT status, raw_key FROM crawl.fetch_jobs "
                                    "WHERE run_id = :run_id"
                                ),
                                {"run_id": run_id},
                            )).all()
                        await asyncio.sleep(0.1)
                await asyncio.sleep(0.3)
            finally:
                if process.returncode is None:
                    process.terminate()
                try:
                    output = (await asyncio.wait_for(process.communicate(), 10))[0].decode()
                except TimeoutError:
                    process.kill()
                    await process.communicate()
                    raise

            self.assertEqual(process.returncode, 0, output)
            self.assertEqual(output.count("Spider opened"), 1, output)
            self.assertIsNone(await queue.get(fail=False))
            async with engine.connect() as connection:
                events = await connection.scalar(
                    text(
                        "SELECT count(*) FROM crawl.outbox "
                        "WHERE routing_key = 'bronze.ready' "
                        "AND payload->>'raw_key' = ANY(:raw_keys)"
                    ),
                    {"raw_keys": [row.raw_key for row in rows]},
                )
            self.assertEqual(events, 2)
            client = bronze_client()
            try:
                for row in rows:
                    client.head_object(Bucket=environ["S3_BUCKET"], Key=row.raw_key)
                obj = client.get_object(Bucket=environ["S3_BUCKET"], Key=saved_key)
                with obj["Body"] as body:
                    self.assertEqual(body.read(), saved_bytes)
            finally:
                for row in rows:
                    client.delete_object(Bucket=environ["S3_BUCKET"], Key=row.raw_key)
                client.close()
