from dataclasses import dataclass


@dataclass(frozen=True)
class TargetResponse:
    url: str
    status: int
    content_type: str | None
    body: bytes
