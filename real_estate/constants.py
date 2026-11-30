import re
from typing import Literal

OLX_SOURCE = "olx"
OLX_DOMAIN = "olx.ua"
OLX_CANONICAL_HOST = "www.olx.ua"
OLX_CANONICAL_SCHEME = "https"
OLX_ALLOWED_HOSTS = frozenset({OLX_DOMAIN, OLX_CANONICAL_HOST})
OLX_ALLOWED_SCHEMES = frozenset({"http", OLX_CANONICAL_SCHEME})
OLX_HOUSE_SALES_PATH = "/nedvizhimost/doma/prodazha-domov/"
VINNYTSIA_HOUSES = (
    f"{OLX_CANONICAL_SCHEME}://{OLX_CANONICAL_HOST}/uk{OLX_HOUSE_SALES_PATH}vinnitsa/"
)
OLX_LISTING_PATH = re.compile(r"/d/(?:uk/)?obyavlenie/[^/]+-(ID[0-9A-Za-z]+)\.html/?$")
OLX_LISTING_LINKS_XPATH = '//a[contains(@href, "/obyavlenie/")]/@href'
OLX_NEXT_PAGE_SELECTOR = (
    '[data-testid="pagination-forward"]::attr(href), a[rel="next"]::attr(href)'
)

DISCOVERY_DOWNLOAD_MAXSIZE_BYTES = 8 * 1024 * 1024
SCRAPY_BOT_NAME = "real_estate"
SCRAPY_SETTINGS_MODULE = "real_estate.settings"
SCRAPY_SPIDER_MODULE = "real_estate.spiders"
CURL_DOWNLOAD_HANDLER = "real_estate.downloaders.curl.CurlDownloadHandler"
DISCOVERY_REGISTRY_PIPELINE = (
    "real_estate.pipelines.discovery.DiscoveryRegistryPipeline"
)
DISCOVERY_REGISTRY_PIPELINE_PRIORITY = 300
DISCOVERY_SUMMARY_EXTENSION = "real_estate.extensions.discovery.DiscoverySummary"
DISCOVERY_SUMMARY_EXTENSION_PRIORITY = 500
OLX_DISCOVERY_SPIDER_NAME = "olx_discovery"
DISCOVERY_FIRST_PAGE = 1
DISCOVERY_DEFAULT_MAX_PAGES = 3
DISCOVERY_PAGES_STAT = "discovery/pages"
DISCOVERY_LINKS_STAT = "discovery/links"
DISCOVERY_TARGETS_STAT = "discovery/targets"
DISCOVERY_DUPLICATES_STAT = "discovery/duplicates"
DISCOVERY_PERSISTENCE_ERRORS_STAT = "discovery/persistence_errors"
DISCOVERY_REQUEST_ERRORS_STAT = "discovery/request_errors"
SCRAPY_SPIDER_EXCEPTIONS_STAT = "spider_exceptions/count"
SCRAPY_FINISH_REASON_STAT = "finish_reason"
SCRAPY_FINISHED_REASON = "finished"

LISTING_FETCH_ROUTING_KEY = "listing.fetch"
LISTING_BATCH_SIZE = 50
ListingFetchSchemaVersion = Literal[1]
LISTING_FETCH_SCHEMA_VERSION: ListingFetchSchemaVersion = 1
OUTBOX_CONTENT_TYPE = "application/json"
OUTBOX_PUBLISH_TIMEOUT_SECONDS = 10
OUTBOX_POLL_INTERVAL_SECONDS = 1

BRONZE_READY_ROUTING_KEY = "bronze.ready"
BronzeReadySchemaVersion = Literal[1]
BRONZE_READY_SCHEMA_VERSION: BronzeReadySchemaVersion = 1
CaptureSchemaVersion = Literal[1]
CAPTURE_SCHEMA_VERSION: CaptureSchemaVersion = 1
LISTING_MAX_ATTEMPTS = 3
LISTING_LEASE_SECONDS = 90
LISTING_REQUEST_TIMEOUT_SECONDS = 20
LISTING_MAX_REDIRECTS = 3
LISTING_MAX_BODY_BYTES = 8 * 1024 * 1024
LISTING_REQUEST_DELAY_SECONDS = 1
LISTING_RETRY_BASE_SECONDS = 2
LISTING_RETRY_MAX_SECONDS = 60
LISTING_USER_AGENT = "RealEstateDiscovery/0.1"
LISTING_RETRY_HTTP_STATUSES = frozenset({408, 429})
LISTING_REDIRECT_HTTP_STATUSES = frozenset({301, 302, 303, 307, 308})

OLX_TARGET_SPIDER_NAME = "olx_target"
TARGET_SNAPSHOT_PIPELINE = "real_estate.pipelines.target.TargetSnapshotPipeline"
TARGET_BRONZE_PIPELINE = "real_estate.pipelines.target.TargetBronzePipeline"
