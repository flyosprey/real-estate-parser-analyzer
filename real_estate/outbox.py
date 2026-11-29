import argparse
import asyncio
import logging
from collections.abc import Sequence

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractExchange
from pamqp.commands import Basic
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from infra.connections import connect_broker, database_url
from real_estate.constants import (
    LISTING_FETCH_ROUTING_KEY,
    OUTBOX_CONTENT_TYPE,
    OUTBOX_POLL_INTERVAL_SECONDS,
    OUTBOX_PUBLISH_TIMEOUT_SECONDS,
)
from real_estate.events import ListingFetch

logger = logging.getLogger(__name__)

_NEXT_EVENT = text("""
    SELECT event_id, payload
    FROM crawl.outbox
    WHERE published_at IS NULL AND routing_key = :routing_key
    ORDER BY created_at, event_id
    LIMIT 1 FOR UPDATE SKIP LOCKED
""")
_MARK_PUBLISHED = text("""
    UPDATE crawl.outbox SET published_at = clock_timestamp() WHERE event_id = :event_id
""")


async def publish_next(engine: AsyncEngine, exchange: AbstractExchange) -> bool:
    async with engine.begin() as connection:
        row = (
            await connection.execute(
                _NEXT_EVENT, {"routing_key": LISTING_FETCH_ROUTING_KEY}
            )
        ).one_or_none()
        if row is None:
            return False

        event = ListingFetch.model_validate(row.payload)
        if event.event_id != row.event_id:
            raise ValueError(
                f"Outbox payload event ID does not match row {row.event_id}"
            )
        confirmation = await exchange.publish(
            Message(
                event.model_dump_json().encode("utf-8"),
                message_id=str(event.event_id),
                content_type=OUTBOX_CONTENT_TYPE,
                delivery_mode=DeliveryMode.PERSISTENT,
            ),
            routing_key=LISTING_FETCH_ROUTING_KEY,
            mandatory=True,
            timeout=OUTBOX_PUBLISH_TIMEOUT_SECONDS,
        )
        if not isinstance(confirmation, Basic.Ack):
            raise RuntimeError(f"RabbitMQ did not acknowledge event {event.event_id}")  # noqa: TRY004
        await connection.execute(_MARK_PUBLISHED, {"event_id": event.event_id})

    logger.debug("outbox_published event_id=%s job_id=%s", event.event_id, event.job_id)
    return True


async def run(watch: bool) -> None:
    engine = create_async_engine(database_url())
    published = 0
    try:
        async with await connect_broker() as broker:
            channel = await broker.channel(
                publisher_confirms=True, on_return_raises=True
            )
            while True:
                if await publish_next(engine, channel.default_exchange):
                    published += 1
                elif watch:
                    await asyncio.sleep(OUTBOX_POLL_INTERVAL_SECONDS)
                else:
                    break
    finally:
        await engine.dispose()
        logger.info("outbox_published_total=%d", published)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Publish pending listing.fetch events."
    )
    parser.add_argument(
        "--watch", action="store_true", help="Keep polling instead of draining once."
    )
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args()
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run(args.watch))


if __name__ == "__main__":
    main()
