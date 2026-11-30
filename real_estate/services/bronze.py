import asyncio
import gzip
from typing import Any

from botocore.exceptions import ClientError

from real_estate.models.fetch_jobs import FetchJob
from real_estate.models.snapshot import ListingSnapshot


def bronze_key(job: FetchJob) -> str:
    return f"{job.source}/listings/{job.capture_id}.json.gz"


class InvalidSnapshot(Exception):
    pass


class BronzeStorage:
    def __init__(self, client: Any, bucket: str):
        self._client = client
        self._bucket = bucket

    async def exists(self, job: FetchJob) -> bool:
        try:
            head = await asyncio.to_thread(
                self._client.head_object, Bucket=self._bucket, Key=bronze_key(job)
            )
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
                return False
            raise
        if (
            head.get("Metadata", {}).get("capture-id") != str(job.capture_id)
            or head.get("ContentEncoding") != "gzip"
            or head.get("ContentLength", 0) <= 0
        ):
            raise InvalidSnapshot(
                f"Bronze object has invalid capture metadata for {job.capture_id}"
            )
        return True

    async def put_once(self, job: FetchJob, snapshot: ListingSnapshot) -> None:
        payload = gzip.compress(snapshot.model_dump_json().encode("utf-8"), mtime=0)
        try:
            await asyncio.to_thread(
                self._client.put_object,
                Bucket=self._bucket,
                Key=bronze_key(job),
                Body=payload,
                ContentType="application/json",
                ContentEncoding="gzip",
                Metadata={"capture-id": str(job.capture_id)},
                IfNoneMatch="*",
            )
        except ClientError as exc:
            status = exc.response["ResponseMetadata"]["HTTPStatusCode"]
            if status not in (409, 412) or not await self.exists(job):
                raise
