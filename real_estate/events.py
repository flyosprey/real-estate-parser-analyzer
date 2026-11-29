from uuid import UUID

from pydantic import BaseModel, ConfigDict

from real_estate.constants import ListingFetchSchemaVersion


class ListingFetch(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: ListingFetchSchemaVersion
    event_id: UUID
    job_id: UUID
