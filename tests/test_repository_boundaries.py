import unittest
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

from real_estate.repositories.listing_schedule import ListingScheduleRepository
from real_estate.repositories.page_registration import PageRegistrationRepository
from real_estate.repositories.source_lock import SourceWorkerLock


class RepositoryBoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def test_schedule_holds_lock_and_returns_scheduled_count(self):
        connection = Mock(execute=AsyncMock(side_effect=[Mock(), Mock(rowcount=2)]))
        transaction = AsyncMock()
        transaction.__aenter__.return_value = connection
        engine = Mock(begin=Mock(return_value=transaction))

        self.assertEqual(await ListingScheduleRepository(engine).schedule(uuid4()), 2)
        self.assertEqual(connection.execute.await_count, 2)
        self.assertIn(
            "pg_advisory_xact_lock", str(connection.execute.await_args_list[0].args[0])
        )
        self.assertIn(
            "crawl.outbox", str(connection.execute.await_args_list[1].args[0])
        )

    async def test_source_lock_is_released_when_worker_fails(self):
        connection = Mock(
            scalar=AsyncMock(return_value=True), commit=AsyncMock(), execute=AsyncMock()
        )
        context = AsyncMock()
        context.__aenter__.return_value = connection
        engine = Mock(connect=Mock(return_value=context))

        with self.assertRaisesRegex(RuntimeError, "worker failure"):
            async with SourceWorkerLock(engine).source_worker("olx"):
                raise RuntimeError("worker failure")
        connection.commit.assert_awaited_once()
        self.assertIn("pg_advisory_unlock", str(connection.execute.await_args.args[0]))
        self.assertEqual(
            connection.execute.await_args.args[1], {"scope": "listing-scraper:olx"}
        )

    async def test_register_page_writes_in_single_transaction(self):
        connection = Mock(execute=AsyncMock(return_value=Mock(rowcount=1)))
        transaction = AsyncMock()
        transaction.__aenter__.return_value = connection
        engine = Mock(begin=Mock(return_value=transaction))
        run_id = uuid4()

        count = await PageRegistrationRepository(engine).register_page(
            run_id, {"id": "https://example.invalid/id"}
        )
        self.assertEqual(count, 1)
        engine.begin.assert_called_once_with()
        self.assertEqual(connection.execute.await_count, 2)
        self.assertIn(
            "pg_advisory_xact_lock", str(connection.execute.await_args_list[0].args[0])
        )
        sql, params = connection.execute.await_args.args
        self.assertIn("INSERT INTO crawl.targets", str(sql))
        self.assertIn("INSERT INTO crawl.fetch_jobs", str(sql))
        self.assertIn("INSERT INTO crawl.outbox", str(sql))
        self.assertEqual(params["run_id"], run_id)
