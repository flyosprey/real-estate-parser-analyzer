import asyncio
import base64
import gzip
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin, urlsplit

from botocore.exceptions import ClientError
from lxml import etree, html
from pydantic import BaseModel

from real_estate.constants import CAPTURE_SCHEMA_VERSION, CaptureSchemaVersion
from real_estate.downloaders.target import TargetResponse
from real_estate.repositories.fetch_jobs import FetchJob


class ListingSnapshot(BaseModel):
    schema_version: CaptureSchemaVersion = CAPTURE_SCHEMA_VERSION
    capture_id: str
    run_id: str
    source: str
    url: str
    final_url: str
    observed_at: datetime
    http_status: int
    content_type: str | None
    outcome: str
    body_base64: str
    media_urls: list[str]

    @classmethod
    def from_response(
        cls, job: FetchJob, response: TargetResponse
    ) -> "ListingSnapshot":
        match response.status:
            case 401 | 403:
                outcome = "forbidden"
            case 404 | 410:
                outcome = "not_found"
            case status if 200 <= status < 300:
                outcome = "ok"
            case _:
                outcome = "http_error"
        return cls(
            capture_id=str(job.capture_id),
            run_id=str(job.run_id),
            source=job.source,
            url=job.url,
            final_url=response.url,
            observed_at=datetime.now(UTC),
            http_status=response.status,
            content_type=response.content_type,
            outcome=outcome,
            body_base64=base64.b64encode(response.body).decode("ascii"),
            media_urls=extract_media_urls(response) if outcome == "ok" else [],
        )


def extract_media_urls(response: TargetResponse) -> list[str]:
    if "html" not in (response.content_type or "").lower():
        return []
    try:
        document = html.fromstring(response.body)
    except (etree.ParserError, ValueError):
        return []
    urls = {}
    for href in document.xpath(
        "//meta[@property='og:image' or @property='og:image:secure_url']/@content"
    ):
        try:
            url = urljoin(response.url, href.strip())
            if urlsplit(url).scheme in {"http", "https"}:
                urls[url] = None
        except ValueError:
            continue
    return list(urls)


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
