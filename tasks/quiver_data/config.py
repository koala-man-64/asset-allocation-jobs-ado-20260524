from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date

_INCREMENTAL_MAX_PAGES_PER_REQUEST_DEFAULT = 500
_HISTORICAL_MAX_PAGES_PER_REQUEST_DEFAULT = 0
_DELTA_OVERLAP_DAYS_DEFAULT = 7
_BOOTSTRAP_LOOKBACK_DAYS_DEFAULT = 30


def _strip(value: object) -> str:
    return str(value or "").strip()


def _env_text(name: str, default: str = "") -> str:
    value = _strip(os.environ.get(name))
    return value or default


def _env_int(name: str, default: int) -> int:
    raw = _strip(os.environ.get(name))
    if not raw:
        return int(default)
    try:
        return int(raw)
    except Exception as exc:
        raise ValueError(f"{name} must be an integer.") from exc


def _env_positive_int(name: str, default: int) -> int:
    value = _env_int(name, default)
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer.")
    return value


def _env_date(name: str, default: str = "") -> date | None:
    raw = _strip(os.environ.get(name))
    text = raw or _strip(default)
    if not text:
        return None
    try:
        return date.fromisoformat(text)
    except Exception as exc:
        raise ValueError(f"{name} must be a YYYY-MM-DD date.") from exc


def _env_bool(name: str, default: bool) -> bool:
    raw = _strip(os.environ.get(name))
    if not raw:
        return bool(default)
    return raw.lower() in {"1", "true", "yes", "on"}


def _max_pages_default(job_mode: str) -> int:
    if job_mode == "historical_backfill":
        return _HISTORICAL_MAX_PAGES_PER_REQUEST_DEFAULT
    return _INCREMENTAL_MAX_PAGES_PER_REQUEST_DEFAULT


def _min_event_date_default(job_mode: str) -> str:
    return ""


@dataclass(frozen=True)
class QuiverDataConfig:
    bronze_container: str
    silver_container: str
    gold_container: str
    job_mode: str
    ticker_batch_size: int
    historical_batch_size: int
    symbol_limit: int
    page_size: int
    max_pages_per_request: int
    delta_overlap_days: int
    bootstrap_lookback_days: int
    min_event_date: date | None
    sec13f_today_only: bool
    postgres_dsn: str | None

    def symbol_batch_size(self) -> int:
        if self.job_mode == "historical_backfill":
            return self.historical_batch_size
        return self.ticker_batch_size

    @staticmethod
    def from_env() -> "QuiverDataConfig":
        job_mode = _env_text("QUIVER_DATA_JOB_MODE", "incremental").lower()
        if job_mode not in {"incremental", "historical_backfill"}:
            raise ValueError("QUIVER_DATA_JOB_MODE must be one of: incremental, historical_backfill.")

        max_pages_per_request = _env_int("QUIVER_DATA_MAX_PAGES_PER_REQUEST", _max_pages_default(job_mode))
        if job_mode == "incremental" and max_pages_per_request <= 0:
            raise ValueError("QUIVER_DATA_MAX_PAGES_PER_REQUEST must be greater than 0 for incremental mode.")

        return QuiverDataConfig(
            bronze_container=_env_text("AZURE_CONTAINER_BRONZE", "bronze"),
            silver_container=_env_text("AZURE_CONTAINER_SILVER", "silver"),
            gold_container=_env_text("AZURE_CONTAINER_GOLD", "gold"),
            job_mode=job_mode,
            ticker_batch_size=max(1, _env_int("QUIVER_DATA_TICKER_BATCH_SIZE", 50)),
            historical_batch_size=max(1, _env_int("QUIVER_DATA_HISTORICAL_BATCH_SIZE", 20)),
            symbol_limit=max(0, _env_int("QUIVER_DATA_SYMBOL_LIMIT", 500)),
            page_size=max(1, min(500, _env_int("QUIVER_DATA_PAGE_SIZE", 100))),
            max_pages_per_request=max(0, max_pages_per_request),
            delta_overlap_days=_env_positive_int("QUIVER_DATA_DELTA_OVERLAP_DAYS", _DELTA_OVERLAP_DAYS_DEFAULT),
            bootstrap_lookback_days=_env_positive_int(
                "QUIVER_DATA_BOOTSTRAP_LOOKBACK_DAYS",
                _BOOTSTRAP_LOOKBACK_DAYS_DEFAULT,
            ),
            min_event_date=_env_date("QUIVER_DATA_MIN_EVENT_DATE", _min_event_date_default(job_mode)),
            sec13f_today_only=_env_bool("QUIVER_DATA_SEC13F_TODAY_ONLY", False),
            postgres_dsn=_env_text("POSTGRES_DSN") or None,
        )
