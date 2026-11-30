from dataclasses import dataclass
from urllib.parse import urlsplit

from real_estate.constants import (
    OLX_ALLOWED_HOSTS,
    OLX_LISTING_PATH,
)


class DownloadRefused(Exception):
    pass


class DownloadRetry(Exception):
    def __init__(self, message: str, retry_after: int | None = None):
        super().__init__(message)
        self.retry_after = retry_after


@dataclass(frozen=True)
class TargetResponse:
    url: str
    status: int
    content_type: str | None
    body: bytes


def is_listing_url(url: str) -> bool:
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    return (
        parsed.scheme == "https"
        and parsed.netloc.lower() in OLX_ALLOWED_HOSTS
        and OLX_LISTING_PATH.fullmatch(parsed.path) is not None
    )
