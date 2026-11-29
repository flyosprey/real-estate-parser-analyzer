from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    NonNegativeFloat,
    NonNegativeInt,
    PositiveInt,
)


class ScrapySettings(BaseModel):
    model_config = ConfigDict(
        alias_generator=str.upper,
        extra="forbid",
        frozen=True,
        populate_by_name=True,
        validate_default=True,
    )

    robotstxt_obey: bool = True
    concurrent_requests_per_domain: PositiveInt = 1
    download_delay: NonNegativeFloat = 1
    download_timeout: Annotated[float, Field(gt=0, allow_inf_nan=False)] = 25
    retry_times: NonNegativeInt = 2
    telnetconsole_enabled: bool = False
    remote_control_enabled: bool = False
    log_level: Literal["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"] = "INFO"
