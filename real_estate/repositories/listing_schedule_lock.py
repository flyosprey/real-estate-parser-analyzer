from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection


_LOCK = text("SELECT pg_advisory_xact_lock(hashtext(:scope))")


async def lock_listing_schedule(connection: AsyncConnection, source: str) -> None:
    await connection.execute(_LOCK, {"scope": f"listing-schedule:{source}"})
