import asyncio
import unittest
from os import environ
from unittest.mock import AsyncMock
from uuid import uuid4

from pamqp.commands import Basic
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from real_estate.constants import LISTING_FETCH_ROUTING_KEY
from real_estate.outbox import publish_next
from real_estate.registry import register_page
from real_estate.repositories.outbox import OutboxRepository

DATABASE_URL = environ.get("DISCOVERY_TEST_DATABASE_URL")


@unittest.skipUnless(
    DATABASE_URL, "requires an empty, migrated PostgreSQL test database"
)
class PostgresWorkflowTests(unittest.IsolatedAsyncioTestCase):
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
        self.assertEqual(await register_page(engine, second_run, {key: url}), 1)

        query = text("""
            SELECT event.event_id, event.published_at, job.capture_id
            FROM crawl.outbox AS event
            JOIN crawl.fetch_jobs AS job ON job.id = (event.payload->>'job_id')::uuid
            JOIN crawl.targets AS target ON target.id = job.target_id
            WHERE target.source_url_key = :key
        """)
        async with engine.connect() as connection:
            rows = (await connection.execute(query, {"key": key})).all()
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
            published = (await connection.execute(query, {"key": key})).all()
        self.assertEqual(len(published), 2)
        self.assertTrue(all(row.published_at for row in published))
