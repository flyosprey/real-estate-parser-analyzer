from real_estate.constants import SCRAPY_BOT_NAME, SCRAPY_SPIDER_MODULE
from real_estate.scrapy_settings import ScrapySettings

BOT_NAME = SCRAPY_BOT_NAME
SPIDER_MODULES = [SCRAPY_SPIDER_MODULE]
NEWSPIDER_MODULE = SCRAPY_SPIDER_MODULE

_defaults = ScrapySettings()

DOWNLOAD_HANDLERS = _defaults.download_handlers
ROBOTSTXT_OBEY = _defaults.robotstxt_obey
CONCURRENT_REQUESTS_PER_DOMAIN = _defaults.concurrent_requests_per_domain
DOWNLOAD_DELAY = _defaults.download_delay
DOWNLOAD_TIMEOUT = _defaults.download_timeout
DOWNLOAD_MAXSIZE = _defaults.download_maxsize
RETRY_TIMES = _defaults.retry_times
TELNETCONSOLE_ENABLED = _defaults.telnetconsole_enabled
REMOTE_CONTROL_ENABLED = _defaults.remote_control_enabled
LOG_LEVEL = _defaults.log_level
