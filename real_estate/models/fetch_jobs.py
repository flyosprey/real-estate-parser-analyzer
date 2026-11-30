from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True)
class FetchJob:
    job_id: UUID
    run_id: UUID
    capture_id: UUID
    attempts: int
    source: str
    url: str


@dataclass(frozen=True)
class FetchState:
    status: str
    wait_seconds: float
