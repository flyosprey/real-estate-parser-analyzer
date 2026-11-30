import asyncio
import unittest
from os import environ
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from pamqp.commands import Basic
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from real_estate.constants import LISTING_FETCH_ROUTING_KEY
from real_estate.services.outbox import publish_next
from real_estate.services.registry import register_page
from real_estate.repositories.listing_schedule import ListingScheduleRepository
from real_estate.repositories.outbox import OutboxRepository

DATABASE_URL = environ.get("DISCOVERY_TEST_DATABASE_URL")


@unittest.skipUnless(
    DATABASE_URL, "requires an empty, migrated PostgreSQL test database"
)
class PostgresWorkflowTests(unittest.IsolatedAsyncioTestCase):
    def cleanup_source(self, engine, source):
        async def cleanup():
            async with engine.begin() as connection:
                await connection.execute(
                    text("""
                        DELETE FROM crawl.outbox
                        WHERE payload->>'job_id' IN (
                            SELECT job.id::text FROM crawl.fetch_jobs AS job
                            JOIN crawl.targets AS target ON target.id = job.target_id
                            WHERE target.source = :source
                        )
                    """), {"source": source},
                )
                await connection.execute(
                    text("""
                        DELETE FROM crawl.fetch_jobs
                        WHERE target_id IN (
                            SELECT id FROM crawl.targets WHERE source = :source
                        )
                    """), {"source": source},
                )
                await connection.execute(
                    text("DELETE FROM crawl.targets WHERE source = :source"),
                    {"source": source},
                )
        self.addAsyncCleanup(cleanup)

    async def test_schedule_only_creates_jobs_for_never_scheduled_targets(self):
        engine = create_async_engine(DATABASE_URL)
        self.addAsyncCleanup(engine.dispose)
        source = f"schedule-once-{uuid4()}"
        self.cleanup_source(engine, source)
        async with engine.begin() as connection:
            for key, status in (("captured", "captured"), ("failed", "failed"), ("new", None)):
                target_id = await connection.scalar(
                    text("""
                        INSERT INTO crawl.targets (source, source_url_key, url)
                        VALUES (:source, :key, 'https://example.invalid/')
                        RETURNING id
                    """), {"source": source, "key": key},
                )
                if status:
                    await connection.execute(
                        text("""
                            INSERT INTO crawl.fetch_jobs (id, target_id, run_id, capture_id, status)
                            VALUES (:id, :target_id, :run_id, :capture_id, :status)
                        """),
                        {"id": uuid4(), "target_id": target_id, "run_id": uuid4(),
                         "capture_id": uuid4(), "status": status},
                    )
        repository = ListingScheduleRepository(engine)
        with patch("real_estate.repositories.listing_schedule.OLX_SOURCE", source):
            self.assertEqual(await repository.schedule(uuid4()), 1)
            self.assertEqual(await repository.schedule(uuid4()), 0)

        async with engine.connect() as connection:
            rows = (await connection.execute(
                text("""
                    SELECT target.source_url_key, count(job.id)
                    FROM crawl.targets AS target
                    LEFT JOIN crawl.fetch_jobs AS job ON job.target_id = target.id
                    WHERE target.source = :source
                    GROUP BY target.source_url_key
                """), {"source": source},
            )).all()
        self.assertEqual(dict(rows), {"captured": 1, "failed": 1, "new": 1})

    async def test_concurrent_registration_and_schedule_create_one_job(self):
        engine = create_async_engine(DATABASE_URL)
        self.addAsyncCleanup(engine.dispose)
        source = f"registration-once-{uuid4()}"
        self.cleanup_source(engine, source)
        async with engine.begin() as connection:
            await connection.execute(
                text("""
                    INSERT INTO crawl.targets (source, source_url_key, url)
                    VALUES (:source, 'same', 'https://example.invalid/')
                """), {"source": source},
            )
        with (
            patch("real_estate.repositories.page_registration.OLX_SOURCE", source),
            patch("real_estate.repositories.listing_schedule.OLX_SOURCE", source),
        ):
            counts = await asyncio.gather(
                register_page(engine, uuid4(), {"same": "https://example.invalid/"}),
                register_page(engine, uuid4(), {"same": "https://example.invalid/"}),
                ListingScheduleRepository(engine).schedule(uuid4()),
            )
        self.assertEqual(sorted(counts), [0, 0, 1])
        async with engine.connect() as connection:
            count = await connection.scalar(
                text("""
                    SELECT count(*) FROM crawl.fetch_jobs AS job
                    JOIN crawl.targets AS target ON target.id = job.target_id
                    WHERE target.source = :source
                """), {"source": source},
            )
        self.assertEqual(count, 1)

    async def test_registration_rolls_back_if_outbox_insert_fails(self):
        engine = create_async_engine(DATABASE_URL)
        self.addAsyncCleanup(engine.dispose)
        key = f"rollback-{uuid4()}"
        with patch(
            "real_estate.repositories.page_registration.LISTING_FETCH_ROUTING_KEY",
            None,
        ):
            with self.assertRaises(IntegrityError):
                await register_page(engine, uuid4(), {key: "https://example.invalid/"})

        async with engine.connect() as connection:
            count = await connection.scalar(
                text("SELECT count(*) FROM crawl.targets WHERE source_url_key = :key"),
                {"key": key},
            )
        self.assertEqual(count, 0)

    async def test_concurrent_schedule_creates_only_one_active_job(self):
        engine = create_async_engine(DATABASE_URL)
        self.addAsyncCleanup(engine.dispose)
        source = f"schedule-test-{uuid4()}"

        async def cleanup():
            async with engine.begin() as connection:
                await connection.execute(
                    text("""
                        DELETE FROM crawl.outbox
                        WHERE payload->>'job_id' IN (
                            SELECT job.id::text FROM crawl.fetch_jobs AS job
                            JOIN crawl.targets AS target ON target.id = job.target_id
                            WHERE target.source = :source
                        )
                    """),
                    {"source": source},
                )
                await connection.execute(
                    text("""
                        DELETE FROM crawl.fetch_jobs
                        WHERE target_id IN (
                            SELECT id FROM crawl.targets WHERE source = :source
                        )
                    """),
                    {"source": source},
                )
                await connection.execute(
                    text("DELETE FROM crawl.targets WHERE source = :source"),
                    {"source": source},
                )

        self.addAsyncCleanup(cleanup)
        async with engine.begin() as connection:
            await connection.execute(
                text("""
                    INSERT INTO crawl.targets (source, source_url_key, url)
                    VALUES (:source, 'test', 'https://example.invalid/')
                """),
                {"source": source},
            )
        repository = ListingScheduleRepository(engine)
        with patch("real_estate.repositories.listing_schedule.OLX_SOURCE", source):
            counts = await asyncio.gather(
                repository.schedule(uuid4()), repository.schedule(uuid4())
            )
        self.assertEqual(sorted(counts), [0, 1])
        async with engine.connect() as connection:
            count = await connection.scalar(
                text("""
                    SELECT count(*) FROM crawl.outbox AS event
                    JOIN crawl.fetch_jobs AS job
                        ON job.id = (event.payload->>'job_id')::uuid
                    JOIN crawl.targets AS target ON target.id = job.target_id
                    WHERE target.source = :source
                """),
                {"source": source},
            )
        self.assertEqual(count, 1)

    async def test_concurrent_discovery_and_confirmed_outbox(self):
        engine = create_async_engine(DATABASE_URL)
        self.addAsyncCleanup(engine.dispose)
        key = f"test-{uuid4()}"
        url = f"https://www.olx.ua/d/uk/obyavlenie/{key}.html"
        first_run, second_run = uuid4(), uuid4()
        counts = await asyncio.gather(
            register_page(engine, first_run, {key: url}),
            register_page(engine, first_run, {key: url}),
        )
        self.assertEqual(sorted(counts), [0, 1])
        self.assertEqual(await register_page(engine, first_run, {key: url}), 0)
        self.assertEqual(await register_page(engine, second_run, {key: url}), 0)
        other_key = f"{key}-other"
        self.assertEqual(
            await register_page(engine, second_run, {other_key: url}), 1
        )

        query = text("""
            SELECT event.event_id, event.published_at, job.capture_id
            FROM crawl.outbox AS event
            JOIN crawl.fetch_jobs AS job ON job.id = (event.payload->>'job_id')::uuid
            JOIN crawl.targets AS target ON target.id = job.target_id
            WHERE target.source_url_key = ANY(:keys)
        """)
        async with engine.connect() as connection:
            rows = (await connection.execute(query, {"keys": [key, other_key]})).all()
        self.assertEqual(len({row.capture_id for row in rows}), 2)

        repository = OutboxRepository(engine)
        exchange = AsyncMock()
        exchange.publish.side_effect = [TimeoutError(), Basic.Ack(), Basic.Ack()]
        with self.assertRaises(TimeoutError):
            await publish_next(repository, exchange)
        self.assertTrue(await publish_next(repository, exchange))
        async with repository.claim_next(LISTING_FETCH_ROUTING_KEY) as claimed:
            self.assertIsNotNone(claimed)
            self.assertFalse(await publish_next(repository, exchange))
        self.assertTrue(await publish_next(repository, exchange))
        self.assertFalse(await publish_next(repository, exchange))
        failed, retried, second = exchange.publish.await_args_list
        self.assertEqual(failed.args[0].message_id, retried.args[0].message_id)
        self.assertNotEqual(retried.args[0].message_id, second.args[0].message_id)
        self.assertEqual(retried.kwargs["routing_key"], "listing.fetch")
        self.assertTrue(retried.kwargs["mandatory"])

        async with engine.connect() as connection:
            published = (await connection.execute(query, {"keys": [key, other_key]})).all()
        self.assertEqual(len(published), 2)
        self.assertTrue(all(row.published_at for row in published))
