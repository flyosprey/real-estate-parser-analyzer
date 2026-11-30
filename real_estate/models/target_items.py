from dataclasses import dataclass

from real_estate.models.fetch_jobs import FetchJob
from real_estate.models.snapshot import ListingSnapshot
from real_estate.models.target import TargetResponse


@dataclass(frozen=True)
class TargetPage:
    job: FetchJob
    response: TargetResponse


@dataclass(frozen=True)
class TargetSnapshot:
    job: FetchJob
    snapshot: ListingSnapshot
