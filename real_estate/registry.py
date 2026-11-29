from collections.abc import Mapping
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncEngine

from real_estate.repositories.discovery import DiscoveryRepository


async def register_page(
    engine: AsyncEngine, run_id: UUID, listings: Mapping[str, str]
) -> int:
    """Register a page from scripts that already manage their own engine."""
    return await DiscoveryRepository(engine).register_page(run_id, listings)
