from __future__ import annotations

import os
from dataclasses import dataclass

from tasks.currency.intraday import constants

_DEFAULT_BACKFILL_START_DATE = "2024-01-01"


def _strip(value: object) -> str:
    return str(value or "").strip()


def _env_text(name: str, default: str = "") -> str:
    value = _strip(os.environ.get(name))
    return value or default


def _env_bool(name: str, default: bool) -> bool:
    raw = _strip(os.environ.get(name))
    if not raw:
        return bool(default)
    return raw.lower() in {"1", "true", "yes", "y", "on"}


def _env_positive_int(name: str, default: int) -> int:
    raw = _strip(os.environ.get(name))
    if not raw:
        return int(default)
    try:
        value = int(raw)
    except Exception as exc:
        raise ValueError(f"{name} must be an integer.") from exc
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer.")
    return value


def _parse_csv(value: str, *, default: tuple[str, ...]) -> tuple[str, ...]:
    raw_items = str(value or "").split(",")
    out: list[str] = []
    seen: set[str] = set()
    for raw in raw_items:
        item = raw.strip()
        if not item:
            continue
        if item in seen:
            continue
        seen.add(item)
        out.append(item)
    return tuple(out) if out else tuple(default)


@dataclass(frozen=True)
class CurrencyIntradayConfig:
    bronze_container: str
    silver_container: str
    gold_container: str
    pairs: tuple[str, ...]
    intervals: tuple[str, ...]
    adjusted: bool
    limit: int
    pagination: bool
    overlap_minutes: int
    bootstrap_lookback_days: int
    backfill_start_date: str | None
    backfill_from: str | None
    backfill_to: str | None
    postgres_dsn: str | None

    @staticmethod
    def from_env() -> "CurrencyIntradayConfig":
        pairs = tuple(
            constants.normalize_pair(pair)
            for pair in _parse_csv(
                _env_text("CURRENCY_INTRADAY_PAIRS", ",".join(constants.DEFAULT_PAIRS)),
                default=constants.DEFAULT_PAIRS,
            )
        )
        intervals = tuple(
            constants.normalize_interval(interval)
            for interval in _parse_csv(
                _env_text("CURRENCY_INTRADAY_INTERVALS", ",".join(constants.SUPPORTED_INTERVALS)),
                default=constants.SUPPORTED_INTERVALS,
            )
        )
        return CurrencyIntradayConfig(
            bronze_container=_env_text("AZURE_CONTAINER_BRONZE", "bronze"),
            silver_container=_env_text("AZURE_CONTAINER_SILVER", "silver"),
            gold_container=_env_text("AZURE_CONTAINER_GOLD", "gold"),
            pairs=pairs,
            intervals=intervals,
            adjusted=_env_bool("CURRENCY_INTRADAY_ADJUSTED", True),
            limit=min(50000, _env_positive_int("CURRENCY_INTRADAY_LIMIT", 50000)),
            pagination=_env_bool("CURRENCY_INTRADAY_PAGINATION", True),
            overlap_minutes=_env_positive_int("CURRENCY_INTRADAY_OVERLAP_MINUTES", 180),
            bootstrap_lookback_days=_env_positive_int("CURRENCY_INTRADAY_BOOTSTRAP_LOOKBACK_DAYS", 30),
            backfill_start_date=(
                _env_text("CURRENCY_INTRADAY_BACKFILL_START_DATE", _DEFAULT_BACKFILL_START_DATE) or None
            ),
            backfill_from=_env_text("CURRENCY_INTRADAY_BACKFILL_FROM") or None,
            backfill_to=_env_text("CURRENCY_INTRADAY_BACKFILL_TO") or None,
            postgres_dsn=_env_text("POSTGRES_DSN") or None,
        )
