import asyncio
from contextlib import closing
from os import environ
from time import monotonic, sleep

from botocore.exceptions import ClientError, ConnectionError, HTTPClientError

from infra.connections import bronze_client, connect_broker

QUEUES = ("listing.fetch", "bronze.ready")


async def declare_queues() -> None:
    async with await connect_broker() as connection:
        channel = await connection.channel()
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


def wait_for_bronze(timeout: float = 90) -> None:
    bucket = environ["S3_BUCKET"]
    deadline = monotonic() + timeout
    with closing(bronze_client()) as client:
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


if __name__ == "__main__":
    asyncio.run(declare_queues())
    wait_for_bronze()
    print("RabbitMQ queues and the Bronze bucket are ready.")
