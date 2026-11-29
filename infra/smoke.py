import argparse
import asyncio
from contextlib import closing
from os import environ
from uuid import UUID

from aio_pika import DeliveryMode, Message
from sqlalchemy import create_engine, text

from infra.bootstrap import QUEUES, wait_for_bronze
from infra.connections import bronze_client, connect_broker, database_url


def probe_database(action: str, key: str) -> None:
    engine = create_engine(database_url())
    with engine.begin() as connection:
        params = {"key": key, "url": f"https://example.invalid/{key}"}
        if action == "seed":
            connection.execute(
                text("""
                    INSERT INTO crawl.targets (source, source_url_key, url)
                    VALUES ('infra-smoke', :key, :url)
                """),
                params,
            )
        elif action == "verify":
            connection.execute(text("SELECT postgis_full_version()")).scalar_one()
            url = connection.execute(
                text("""
                    SELECT url FROM crawl.targets
                    WHERE source = 'infra-smoke' AND source_url_key = :key
                """),
                params,
            ).scalar_one()
            if url != params["url"]:
                raise RuntimeError("PostgreSQL probe row changed")
        else:
            connection.execute(
                text("DELETE FROM crawl.targets WHERE source = 'infra-smoke' AND source_url_key = :key"),
                params,
            )


async def probe_broker(action: str, key: str, data: bytes) -> None:
    async with await connect_broker() as connection:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        queue_name = f"infra-smoke.{key}"

        if action == "seed":
            await channel.declare_queue(queue_name, durable=True)
            await channel.default_exchange.publish(
                Message(data, delivery_mode=DeliveryMode.PERSISTENT),
                routing_key=queue_name,
                mandatory=True,
                timeout=10,
            )
        elif action == "verify":
            for name in QUEUES:
                await channel.get_queue(name, ensure=True)
                await channel.get_queue(f"{name}.dlq", ensure=True)
            queue = await channel.get_queue(queue_name, ensure=True)
            message = await queue.get(timeout=10)
            if message.body != data:
                raise RuntimeError("RabbitMQ probe message changed")
            await message.ack()
        else:
            await channel.queue_delete(queue_name, if_unused=False, if_empty=False)


def probe_storage(action: str, key: str, data: bytes) -> None:
    bucket = environ["S3_BUCKET"]
    object_key = f"_infra_smoke/{key}.txt"
    with closing(bronze_client()) as client:
        if action == "seed":
            client.put_object(Bucket=bucket, Key=object_key, Body=data)
        elif action == "verify":
            response = client.get_object(Bucket=bucket, Key=object_key)
            with closing(response["Body"]) as body:
                if body.read() != data:
                    raise RuntimeError("Bronze probe object changed")
        else:
            client.delete_object(Bucket=bucket, Key=object_key)


def main() -> None:
    parser = argparse.ArgumentParser(description="Probe persistence across Compose container recreation.")
    parser.add_argument("action", choices=("seed", "verify", "clean"))
    parser.add_argument("probe_id", type=UUID)
    args = parser.parse_args()
    key = args.probe_id.hex
    data = key.encode("ascii")

    wait_for_bronze()
    probe_database(args.action, key)
    probe_storage(args.action, key, data)
    asyncio.run(probe_broker(args.action, key, data))


if __name__ == "__main__":
    main()
