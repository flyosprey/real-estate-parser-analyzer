import asyncio
import logging
from collections.abc import Awaitable, Callable
from uuid import UUID

from aio_pika.abc import AbstractIncomingMessage, AbstractQueue
from pydantic import ValidationError

from real_estate.constants import LISTING_BATCH_SIZE
from real_estate.models.events import ListingFetch
from real_estate.models.fetch_jobs import FetchJob
from real_estate.services.listing_processor import ListingJobProcessor

logger = logging.getLogger(__name__)


class ListingMessageConsumer:
    def __init__(
        self,
        queue: AbstractQueue,
        processor: ListingJobProcessor,
        crawl_batch: Callable[
            [list[FetchJob]], Awaitable[dict[UUID, BaseException | None]]
        ],
    ):
        self._queue = queue
        self._processor = processor
        self._crawl_batch = crawl_batch

    async def consume(self) -> None:
        while True:
            messages: list[AbstractIncomingMessage] = []
            while len(messages) < LISTING_BATCH_SIZE:
                message = await self._queue.get(fail=False)
                if message is None:
                    break
                messages.append(message)
            if messages:
                await self._process_messages(messages)
            else:
                await asyncio.sleep(0.25)

    async def _process_messages(self, messages: list[AbstractIncomingMessage]) -> None:
        by_job: dict[UUID, list[AbstractIncomingMessage]] = {}
        for message in messages:
            try:
                event = ListingFetch.model_validate_json(message.body)
            except ValidationError:
                logger.warning(
                    "invalid listing.fetch message id=%s", message.message_id
                )
                await message.reject(requeue=False)
                continue
            by_job.setdefault(event.job_id, []).append(message)

        async def complete(job_id: UUID, success: bool) -> None:
            for message in by_job[job_id]:
                if success:
                    await message.ack()
                else:
                    await message.reject(requeue=False)

        if by_job:
            await self._processor.process_batch(
                list(by_job), self._crawl_batch, complete
            )
