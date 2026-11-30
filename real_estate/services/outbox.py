import argparse
import asyncio
import logging
from collections.abc import Sequence

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractExchange
from pamqp.commands import Basic
from sqlalchemy.ext.asyncio import create_async_engine

from infra.connections import connect_broker, database_url
from real_estate.constants import (
    BRONZE_READY_ROUTING_KEY,
    LISTING_FETCH_ROUTING_KEY,
    OUTBOX_CONTENT_TYPE,
    OUTBOX_POLL_INTERVAL_SECONDS,
    OUTBOX_PUBLISH_TIMEOUT_SECONDS,
)
from real_estate.models.events import BronzeReady, ListingFetch
from real_estate.repositories.outbox import OutboxRepository

logger = logging.getLogger(__name__)

EVENT_MODELS = {
    LISTING_FETCH_ROUTING_KEY: ListingFetch,
    BRONZE_READY_ROUTING_KEY: BronzeReady,
}


async def publish_next(
    repository: OutboxRepository,
    exchange: AbstractExchange,
    routing_key: str = LISTING_FETCH_ROUTING_KEY,
) -> bool:
    event_model = EVENT_MODELS[routing_key]
    async with repository.claim_next(routing_key) as row:
        if row is None:
            return False

        event = event_model.model_validate(row.payload)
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
            routing_key=routing_key,
            mandatory=True,
            timeout=OUTBOX_PUBLISH_TIMEOUT_SECONDS,
        )
        if not isinstance(confirmation, Basic.Ack):
            raise RuntimeError(f"RabbitMQ did not acknowledge event {event.event_id}")  # noqa: TRY004
        await row.mark_published()

    logger.debug(
        "outbox_published event_id=%s routing_key=%s", event.event_id, routing_key
    )
    return True


async def run(
    repository: OutboxRepository, exchange: AbstractExchange, *, watch: bool
) -> None:
    published = 0
    try:
        while True:
            published_now = 0
            for routing_key in EVENT_MODELS:
                published_now += await publish_next(repository, exchange, routing_key)
            published += published_now
            if not published_now:
                if not watch:
                    break
                await asyncio.sleep(OUTBOX_POLL_INTERVAL_SECONDS)
    finally:
        logger.info("outbox_published_total=%d", published)


async def run_from_cli(watch: bool) -> None:
    engine = create_async_engine(database_url())
    try:
        async with await connect_broker() as broker:
            channel = await broker.channel(
                publisher_confirms=True, on_return_raises=True
            )
            await run(OutboxRepository(engine), channel.default_exchange, watch=watch)
    finally:
        await engine.dispose()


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
    asyncio.run(run_from_cli(args.watch))


if __name__ == "__main__":
    main()
