import argparse
import asyncio
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import create_async_engine

from infra.connections import database_url
from real_estate.repositories.listing_schedule import ListingScheduleRepository


async def schedule(run_id: UUID) -> int:
    engine = create_async_engine(database_url())
    try:
        return await ListingScheduleRepository(engine).schedule(run_id)
    finally:
        await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Queue discovered OLX targets for crawling."
    )
    parser.add_argument(
        "--run-id", type=UUID, help="Reuse the schedule ID when retrying a run."
    )
    args = parser.parse_args()
    run_id = args.run_id or uuid4()
    jobs = asyncio.run(schedule(run_id))
    print(f"listing_scheduled run_id={run_id} jobs={jobs}")
