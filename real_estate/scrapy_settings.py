from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    NonNegativeFloat,
    NonNegativeInt,
    PositiveInt,
)

from real_estate.constants import (
    CURL_DOWNLOAD_HANDLER,
    DISCOVERY_DOWNLOAD_MAXSIZE_BYTES,
    DISCOVERY_REGISTRY_PIPELINE,
    DISCOVERY_REGISTRY_PIPELINE_PRIORITY,
    DISCOVERY_SUMMARY_EXTENSION,
    DISCOVERY_SUMMARY_EXTENSION_PRIORITY,
    LISTING_MAX_BODY_BYTES,
    LISTING_REQUEST_DELAY_SECONDS,
    LISTING_REQUEST_TIMEOUT_SECONDS,
    LISTING_USER_AGENT,
    TARGET_BRONZE_PIPELINE,
    TARGET_SNAPSHOT_PIPELINE,
)


class ScrapySettings(BaseModel):
    model_config = ConfigDict(
        alias_generator=str.upper,
        extra="forbid",
        frozen=True,
        populate_by_name=True,
        validate_default=True,
    )

    download_handlers: dict[str, str] = Field(
        default_factory=lambda: dict.fromkeys(("http", "https"), CURL_DOWNLOAD_HANDLER)
    )
    robotstxt_obey: bool = True
    concurrent_requests_per_domain: PositiveInt = 1
    download_delay: NonNegativeFloat = 1
    download_timeout: Annotated[float, Field(gt=0, allow_inf_nan=False)] = 25
    download_maxsize: NonNegativeInt = DISCOVERY_DOWNLOAD_MAXSIZE_BYTES
    retry_times: NonNegativeInt = 2
    telnetconsole_enabled: bool = False
    remote_control_enabled: bool = False
    log_level: Literal["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"] = "INFO"


class DiscoverySettings(BaseModel):
    model_config = ScrapySettings.model_config

    item_pipelines: dict[str, int] = Field(
        default_factory=lambda: {
            DISCOVERY_REGISTRY_PIPELINE: DISCOVERY_REGISTRY_PIPELINE_PRIORITY
        }
    )
    extensions: dict[str, int] = Field(
        default_factory=lambda: {
            DISCOVERY_SUMMARY_EXTENSION: DISCOVERY_SUMMARY_EXTENSION_PRIORITY
        }
    )


class TargetSettings(BaseModel):
    model_config = ScrapySettings.model_config

    dupefilter_class: str = "scrapy.dupefilters.BaseDupeFilter"
    download_handlers: dict[str, str] = Field(
        default_factory=lambda: dict.fromkeys(
            ("http", "https"),
            "real_estate.downloaders.rate_limit.TargetRateLimitedDownloadHandler",
        )
    )
    target_download_handler: str = CURL_DOWNLOAD_HANDLER
    item_pipelines: dict[str, int] = Field(
        default_factory=lambda: {
            TARGET_SNAPSHOT_PIPELINE: 300,
            TARGET_BRONZE_PIPELINE: 400,
        }
    )
    robotstxt_obey: bool = True
    redirect_enabled: bool = False
    metarefresh_enabled: bool = False
    retry_enabled: bool = False
    cookies_enabled: bool = False
    download_maxsize: NonNegativeInt = LISTING_MAX_BODY_BYTES
    download_delay: NonNegativeFloat = LISTING_REQUEST_DELAY_SECONDS
    download_timeout: PositiveInt = LISTING_REQUEST_TIMEOUT_SECONDS
    user_agent: str = LISTING_USER_AGENT
