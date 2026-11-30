import base64
from datetime import UTC, datetime
from urllib.parse import urljoin, urlsplit

from lxml import etree, html
from pydantic import BaseModel

from real_estate.constants import CAPTURE_SCHEMA_VERSION, CaptureSchemaVersion
from real_estate.models.fetch_jobs import FetchJob
from real_estate.models.target import TargetResponse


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
