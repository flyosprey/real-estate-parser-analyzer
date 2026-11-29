import asyncio
import unittest
from concurrent.futures import ThreadPoolExecutor
from os import environ
from unittest.mock import AsyncMock
from uuid import uuid4

from pamqp.commands import Basic
from sqlalchemy import create_engine, text
from sqlalchemy.ext.asyncio import create_async_engine

from real_estate.outbox import publish_next
from real_estate.registry import register_page

DATABASE_URL = environ.get("DISCOVERY_TEST_DATABASE_URL")


@unittest.skipUnless(
    DATABASE_URL, "requires an empty, migrated PostgreSQL test database"
)
class PostgresWorkflowTests(unittest.TestCase):
    def test_concurrent_discovery_and_confirmed_outbox(self):
        engine = create_engine(DATABASE_URL)
        self.addCleanup(engine.dispose)
        key = f"test-{uuid4()}"
        url = f"https://www.olx.ua/d/uk/obyavlenie/{key}.html"
        first_run, second_run = uuid4(), uuid4()
        with ThreadPoolExecutor(max_workers=2) as workers:
            counts = list(
                workers.map(
                    lambda _: register_page(engine, first_run, {key: url}), range(2)
                )
            )
        self.assertEqual(sorted(counts), [0, 1])
        self.assertEqual(register_page(engine, first_run, {key: url}), 0)
        self.assertEqual(register_page(engine, second_run, {key: url}), 1)

        query = text("""
            SELECT event.event_id, event.published_at, job.capture_id
            FROM crawl.outbox AS event
            JOIN crawl.fetch_jobs AS job ON job.id = (event.payload->>'job_id')::uuid
            JOIN crawl.targets AS target ON target.id = job.target_id
            WHERE target.source_url_key = :key
        """)
        with engine.connect() as connection:
            rows = connection.execute(query, {"key": key}).all()
        self.assertEqual(len({row.capture_id for row in rows}), 2)

        async def verify_publish():
            async_engine = create_async_engine(DATABASE_URL)
            try:
                exchange = AsyncMock()
                exchange.publish.side_effect = [
                    TimeoutError(),
                    Basic.Ack(),
                    Basic.Ack(),
                ]
                with self.assertRaises(TimeoutError):
                    await publish_next(async_engine, exchange)
                self.assertTrue(await publish_next(async_engine, exchange))
                self.assertTrue(await publish_next(async_engine, exchange))
                self.assertFalse(await publish_next(async_engine, exchange))
                failed, retried, second = exchange.publish.await_args_list
                self.assertEqual(failed.args[0].message_id, retried.args[0].message_id)
                self.assertNotEqual(
                    retried.args[0].message_id, second.args[0].message_id
                )
                self.assertEqual(retried.kwargs["routing_key"], "listing.fetch")
                self.assertTrue(retried.kwargs["mandatory"])
            finally:
                await async_engine.dispose()

        asyncio.run(verify_publish())
        with engine.connect() as connection:
            self.assertTrue(
                all(row.published_at for row in connection.execute(query, {"key": key}))
            )
