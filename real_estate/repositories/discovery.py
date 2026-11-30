from collections.abc import Mapping

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from real_estate.constants import OLX_SOURCE
from real_estate.repositories.target_queries import (
    TARGET_UPSERT,
    TARGET_VALUES,
    encode_listings,
)

_UPSERT_TARGETS = text(f"WITH incoming AS ({TARGET_VALUES}) {TARGET_UPSERT}")


class DiscoveryRepository:
    def __init__(self, engine: AsyncEngine):
        self._engine = engine

    async def upsert_targets(self, listings: Mapping[str, str]) -> int:
        if not listings:
            return 0
        async with self._engine.begin() as connection:
            result = await connection.execute(
                _UPSERT_TARGETS,
                {"listings": encode_listings(listings), "source": OLX_SOURCE},
            )
        return result.rowcount
