import asyncio
import unittest
from itertools import chain, repeat
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

from real_estate.consumers.listing_consumer import ListingMessageConsumer
from real_estate.models.events import ListingFetch


class BatchConsumerTests(unittest.IsolatedAsyncioTestCase):
    async def test_ready_messages_share_batch_and_ack_independently(self):
        events = [
            ListingFetch(schema_version=1, event_id=uuid4(), job_id=uuid4())
            for _ in range(3)
        ]
        messages = [
            Mock(body=event.model_dump_json().encode(), ack=AsyncMock(), reject=AsyncMock())
            for event in events
        ]
        done = asyncio.Event()

        async def process_batch(job_ids, crawl, completed):
            for index, job_id in enumerate(job_ids):
                await completed(job_id, index != 1)
            done.set()

        queue = Mock(get=AsyncMock(side_effect=chain(messages, repeat(None))))
        processor = Mock(process_batch=AsyncMock(side_effect=process_batch))
        crawl = AsyncMock()
        consumer = ListingMessageConsumer(queue, processor, crawl)
        task = asyncio.create_task(consumer.consume())
        await asyncio.wait_for(done.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

        job_ids = processor.process_batch.await_args.args[0]
        self.assertEqual(job_ids, [event.job_id for event in events])
        messages[0].ack.assert_awaited_once()
        messages[1].reject.assert_awaited_once_with(requeue=False)
        messages[2].ack.assert_awaited_once()

    async def test_no_batch_exceeds_fifty_messages(self):
        events = [
            ListingFetch(schema_version=1, event_id=uuid4(), job_id=uuid4())
            for _ in range(51)
        ]
        messages = [
            Mock(body=event.model_dump_json().encode(), ack=AsyncMock(), reject=AsyncMock())
            for event in events
        ]
        done = asyncio.Event()
        batches = []

        async def process(job_ids, crawl, completed):
            batches.append(job_ids)
            for job_id in job_ids:
                await completed(job_id, True)
            if len(batches) == 2:
                done.set()

        queue = Mock(get=AsyncMock(side_effect=chain(messages, repeat(None))))
        consumer = ListingMessageConsumer(
            queue, Mock(process_batch=AsyncMock(side_effect=process)), AsyncMock()
        )
        task = asyncio.create_task(consumer.consume())
        await asyncio.wait_for(done.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual([len(batch) for batch in batches], [50, 1])

    async def test_duplicate_deliveries_are_acknowledged_together(self):
        event = ListingFetch(schema_version=1, event_id=uuid4(), job_id=uuid4())
        messages = [
            Mock(body=event.model_dump_json().encode(), ack=AsyncMock(), reject=AsyncMock())
            for _ in range(2)
        ]

        async def process(job_ids, crawl, completed):
            self.assertEqual(job_ids, [event.job_id])
            await completed(event.job_id, True)

        consumer = ListingMessageConsumer(
            Mock(), Mock(process_batch=AsyncMock(side_effect=process)), AsyncMock()
        )
        await consumer._process_messages(messages)
        for message in messages:
            message.ack.assert_awaited_once()

    async def test_cancellation_leaves_unfinished_delivery_unacknowledged(self):
        event = ListingFetch(schema_version=1, event_id=uuid4(), job_id=uuid4())
        message = Mock(
            body=event.model_dump_json().encode(), ack=AsyncMock(), reject=AsyncMock()
        )
        started = asyncio.Event()

        async def process(job_ids, crawl, completed):
            started.set()
            await asyncio.Event().wait()

        consumer = ListingMessageConsumer(
            Mock(), Mock(process_batch=AsyncMock(side_effect=process)), AsyncMock()
        )
        task = asyncio.create_task(consumer._process_messages([message]))
        await started.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        message.ack.assert_not_awaited()
        message.reject.assert_not_awaited()
