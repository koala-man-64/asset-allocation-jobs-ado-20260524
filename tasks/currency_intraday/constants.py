from __future__ import annotations

import os
from typing import Final

from asset_allocation_contracts.paths import DataPaths, bucket_letter

DOMAIN_SLUG: Final[str] = "currency-intraday"
BRONZE_DOMAIN_SLUG: Final[str] = DOMAIN_SLUG
SILVER_DOMAIN_SLUG: Final[str] = DOMAIN_SLUG
GOLD_DOMAIN_SLUG: Final[str] = DOMAIN_SLUG
BRONZE_ROOT_PREFIX: Final[str] = f"{DOMAIN_SLUG}/runs"

BRONZE_JOB_NAME: Final[str] = "bronze-currency-intraday-job"
SILVER_JOB_NAME: Final[str] = "silver-currency-intraday-job"
GOLD_JOB_NAME: Final[str] = "gold-currency-intraday-job"

SUPPORTED_INTERVALS: Final[tuple[str, ...]] = ("1m", "5m", "15m")
DEFAULT_PAIRS: Final[tuple[str, ...]] = ("BTCUSD",)


def normalize_interval(interval: object) -> str:
    normalized = str(interval or "").strip().lower()
    if normalized not in SUPPORTED_INTERVALS:
        raise ValueError("Currency intraday interval must be one of: 1m, 5m, 15m.")
    return normalized


def normalize_pair(pair: object) -> str:
    raw = str(pair or "").strip().upper()
    if not raw:
        raise ValueError("Currency pair values must be non-empty.")
    if len(raw) > 2 and raw[1] == ":":
        raw = raw[2:]
    raw = raw.replace("/", "").replace("-", "").replace("_", "")
    if not raw:
        raise ValueError("Currency pair values must be non-empty.")
    if not raw.endswith("USD"):
        raw = f"{raw}USD"
    if len(raw) <= len("USD") or not raw.isalnum():
        raise ValueError(f"Invalid currency pair: {pair!r}.")
    return raw


def base_currency(pair: object) -> str:
    normalized = normalize_pair(pair)
    return normalized[:-3]


def normalize_bucket(pair: object) -> str:
    return bucket_letter(base_currency(pair))


def bronze_run_prefix(run_id: str) -> str:
    return DataPaths.get_bronze_currency_intraday_run_path(run_id)


def bronze_raw_path(run_id: str, pair: str, interval: str) -> str:
    clean_pair = normalize_pair(pair)
    clean_interval = normalize_interval(interval)
    bucket = normalize_bucket(clean_pair)
    return f"{bronze_run_prefix(run_id)}/raw/{clean_pair}/{clean_interval}/buckets/{bucket}.json"


def bronze_manifest_path(run_id: str) -> str:
    return f"{bronze_run_prefix(run_id)}/manifest.json"


def domain_slug_for_layer(layer: str) -> str:
    return DOMAIN_SLUG


def domain_artifact_path_for_layer(layer: str) -> str:
    return f"{domain_slug_for_layer(layer)}/_metadata/domain.json"


def silver_table_path(interval: str, bucket: str) -> str:
    helper = getattr(DataPaths, "get_silver_currency_intraday_bucket_path", None)
    if callable(helper):
        return helper(normalize_interval(interval), bucket)
    return f"{DOMAIN_SLUG}/{normalize_interval(interval)}/buckets/{str(bucket).strip().upper()}"


def gold_feature_table_path(interval: str, bucket: str) -> str:
    helper = getattr(DataPaths, "get_gold_currency_intraday_features_bucket_path", None)
    if callable(helper):
        return helper(normalize_interval(interval), bucket)
    return f"{DOMAIN_SLUG}/features/{normalize_interval(interval)}/buckets/{str(bucket).strip().upper()}"


def configured_domain_slug() -> str:
    return str(os.environ.get("AZURE_FOLDER_CURRENCY_INTRADAY") or DOMAIN_SLUG).strip() or DOMAIN_SLUG
