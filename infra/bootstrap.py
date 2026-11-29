import asyncio
from contextlib import closing
from os import environ
from time import monotonic, sleep
from typing import Protocol

from aio_pika.abc import AbstractChannel
from botocore.exceptions import ClientError, ConnectionError, HTTPClientError

from infra.connections import bronze_client, connect_broker

QUEUES = ("listing.fetch", "bronze.ready")


class BucketClient(Protocol):
    def head_bucket(self, *, Bucket: str) -> object: ...


async def declare_queues(channel: AbstractChannel) -> None:
    for name in QUEUES:
        await channel.declare_queue(f"{name}.dlq", durable=True)
        await channel.declare_queue(
            name,
            durable=True,
            arguments={
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": f"{name}.dlq",
            },
        )


def wait_for_bronze(client: BucketClient, bucket: str, timeout: float = 90) -> None:
    deadline = monotonic() + timeout
    while True:
        try:
            client.head_bucket(Bucket=bucket)
            return
        except ClientError as exc:
            status = exc.response["ResponseMetadata"]["HTTPStatusCode"]
            if status != 404 and status < 500:
                raise
            cause = exc
        except (ConnectionError, HTTPClientError) as exc:
            cause = exc

        if monotonic() >= deadline:
            raise RuntimeError(f"S3 bucket {bucket!r} did not become ready") from cause
        sleep(1)


async def initialize_broker() -> None:
    async with await connect_broker() as connection:
        await declare_queues(await connection.channel())


def main() -> None:
    asyncio.run(initialize_broker())
    with closing(bronze_client()) as client:
        wait_for_bronze(client, environ["S3_BUCKET"])
    print("RabbitMQ queues and the Bronze bucket are ready.")


if __name__ == "__main__":
    main()
