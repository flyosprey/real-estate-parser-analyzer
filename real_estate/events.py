from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class ListingFetch(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal[1]
    event_id: UUID
    job_id: UUID
