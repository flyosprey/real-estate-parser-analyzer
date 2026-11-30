import logging

from aio_pika.abc import AbstractQueue
from pydantic import ValidationError

from real_estate.events import ListingFetch
from real_estate.listing_processor import ListingJobProcessor

logger = logging.getLogger(__name__)


class ListingMessageConsumer:
    def __init__(self, queue: AbstractQueue, processor: ListingJobProcessor):
        self._queue = queue
        self._processor = processor

    async def consume(self) -> None:
        async with self._queue.iterator() as messages:
            async for message in messages:
                try:
                    event = ListingFetch.model_validate_json(message.body)
                except ValidationError:
                    logger.warning(
                        "invalid listing.fetch message id=%s", message.message_id
                    )
                    await message.reject(requeue=False)
                    continue
                if await self._processor.process(event.job_id):
                    await message.ack()
                else:
                    await message.reject(requeue=False)
