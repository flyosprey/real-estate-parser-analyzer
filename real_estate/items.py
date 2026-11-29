from dataclasses import dataclass, field
from uuid import UUID


@dataclass(frozen=True)
class DiscoveryPage:
    run_id: UUID
    page_url: str
    listings: dict[str, str] = field(repr=False)
    link_count: int
