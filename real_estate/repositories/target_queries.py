import json
from collections.abc import Mapping

TARGET_VALUES = """
    SELECT source_url_key, url
    FROM jsonb_to_recordset(CAST(:listings AS jsonb)) AS entry(source_url_key text, url text)
"""
TARGET_UPSERT = """
    INSERT INTO crawl.targets AS target (source, source_url_key, url)
    SELECT CAST(:source AS text), source_url_key, url FROM incoming ORDER BY source_url_key
    ON CONFLICT (source, source_url_key) DO UPDATE SET
        url = CASE WHEN EXCLUDED.last_seen_at >= target.last_seen_at
                   THEN EXCLUDED.url ELSE target.url END,
        first_seen_at = LEAST(EXCLUDED.first_seen_at, target.first_seen_at),
        last_seen_at = GREATEST(EXCLUDED.last_seen_at, target.last_seen_at)
"""


def encode_listings(listings: Mapping[str, str]) -> str:
    return json.dumps(
        [{"source_url_key": key, "url": url} for key, url in listings.items()]
    )
