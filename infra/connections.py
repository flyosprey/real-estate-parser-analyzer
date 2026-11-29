from os import environ

import aio_pika
import boto3
from botocore.config import Config
from sqlalchemy.engine import URL


def database_url() -> URL:
    return URL.create(
        "postgresql+psycopg",
        username=environ.get("POSTGRES_USER", "real_estate"),
        password=environ.get("POSTGRES_PASSWORD"),
        host=environ.get("POSTGRES_HOST", "127.0.0.1"),
        port=int(environ.get("POSTGRES_PORT", "5432")),
        database=environ.get("POSTGRES_DB", "real_estate"),
    )


async def connect_broker() -> aio_pika.abc.AbstractConnection:
    return await aio_pika.connect(
        host=environ.get("RABBITMQ_HOST", "127.0.0.1"),
        port=int(environ.get("RABBITMQ_PORT", "5672")),
        login=environ.get("RABBITMQ_DEFAULT_USER", "real_estate"),
        password=environ.get("RABBITMQ_DEFAULT_PASS") or environ["RABBITMQ_PASSWORD"],
        timeout=10,
    )


def bronze_client():
    return boto3.client(
        "s3",
        endpoint_url=environ["S3_ENDPOINT_URL"],
        aws_access_key_id=environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=environ["AWS_SECRET_ACCESS_KEY"],
        region_name="us-east-1",
        config=Config(
            connect_timeout=3,
            read_timeout=5,
            retries={"total_max_attempts": 1},
            s3={"addressing_style": "path"},
        ),
    )
