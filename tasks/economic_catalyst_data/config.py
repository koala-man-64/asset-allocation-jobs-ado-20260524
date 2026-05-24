from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from tasks.economic_catalyst_data import constants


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
    except Exception:
        return int(default)


def _env_bool(name: str, default: bool) -> bool:
    raw = _strip(os.environ.get(name))
    if not raw:
        return bool(default)
    return raw.lower() in {"1", "true", "t", "yes", "y", "on"}


def _env_datetime(name: str, default: str = "") -> datetime | None:
    raw = _strip(os.environ.get(name))
    text = raw or _strip(default)
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except Exception as exc:
        raise ValueError(f"{name} must be a YYYY-MM-DD date or ISO-8601 datetime.") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _env_float(name: str, default: float) -> float:
    raw = _strip(os.environ.get(name))
    if not raw:
        return float(default)
    try:
        return float(raw)
    except Exception:
        return float(default)


def _csv_or_default(raw: str, default: tuple[str, ...]) -> tuple[str, ...]:
    text = _strip(raw)
    if not text:
        return tuple(default)
    return tuple(dict.fromkeys(part.strip() for part in text.split(",") if part.strip()))


def _csv_or_empty(*names: str) -> tuple[str, ...]:
    for name in names:
        text = _strip(os.environ.get(name))
        if text:
            return tuple(dict.fromkeys(part.strip() for part in text.split(",") if part.strip()))
    return ()


def _json_list(raw: str) -> list[Any]:
    text = _strip(raw)
    if not text:
        return []
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON payload: {exc}") from exc
    if not isinstance(parsed, list):
        raise ValueError("Expected a JSON list payload.")
    return parsed


@dataclass(frozen=True)
class NasdaqTableConfig:
    table: str
    dataset_name: str
    date_column: str | None = None
    title_column: str = "event_name"
    effective_at_column: str | None = None
    published_at_column: str | None = None
    updated_at_column: str | None = None
    country_column: str | None = None
    region_column: str | None = None
    currency_column: str | None = None
    actual_column: str | None = None
    consensus_column: str | None = None
    previous_column: str | None = None
    revised_previous_column: str | None = None
    unit_column: str | None = None
    period_column: str | None = None
    frequency_column: str | None = None
    status_column: str | None = None
    importance_column: str | None = None
    event_type: str = "macro_release"
    filters: dict[str, Any] = field(default_factory=dict)
    static_values: dict[str, Any] = field(default_factory=dict)

    @staticmethod
    def from_dict(data: dict[str, Any]) -> "NasdaqTableConfig":
        table = _strip(data.get("table"))
        if not table:
            raise ValueError("Nasdaq table config requires 'table'.")
        dataset_name = _strip(data.get("dataset_name")) or table.replace("/", "_").lower()
        filters = data.get("filters") or {}
        static_values = data.get("static_values") or {}
        if not isinstance(filters, dict):
            raise ValueError("Nasdaq table config 'filters' must be an object.")
        if not isinstance(static_values, dict):
            raise ValueError("Nasdaq table config 'static_values' must be an object.")
        return NasdaqTableConfig(
            table=table,
            dataset_name=dataset_name,
            date_column=_strip(data.get("date_column")) or None,
            title_column=_strip(data.get("title_column")) or "event_name",
            effective_at_column=_strip(data.get("effective_at_column")) or None,
            published_at_column=_strip(data.get("published_at_column")) or None,
            updated_at_column=_strip(data.get("updated_at_column")) or None,
            country_column=_strip(data.get("country_column")) or None,
            region_column=_strip(data.get("region_column")) or None,
            currency_column=_strip(data.get("currency_column")) or None,
            actual_column=_strip(data.get("actual_column")) or None,
            consensus_column=_strip(data.get("consensus_column")) or None,
            previous_column=_strip(data.get("previous_column")) or None,
            revised_previous_column=_strip(data.get("revised_previous_column")) or None,
            unit_column=_strip(data.get("unit_column")) or None,
            period_column=_strip(data.get("period_column")) or None,
            frequency_column=_strip(data.get("frequency_column")) or None,
            status_column=_strip(data.get("status_column")) or None,
            importance_column=_strip(data.get("importance_column")) or None,
            event_type=_strip(data.get("event_type")) or "macro_release",
            filters={str(key): value for key, value in filters.items()},
            static_values={str(key): value for key, value in static_values.items()},
        )


@dataclass(frozen=True)
class EconomicCatalystConfig:
    bronze_container: str
    silver_container: str
    gold_container: str
    structured_lookback_days: int
    headline_lookback_days: int
    future_schedule_days: int
    general_poll_minutes: int
    job_mode: str
    backfill_start_at: datetime | None
    backfill_end_at: datetime | None
    backfill_window_days: int
    enabled_sources: tuple[str, ...]
    disabled_sources: tuple[str, ...]
    source_cadence_minutes: dict[str, int]
    disable_dedupe: bool
    disable_cadence: bool
    fred_api_key: str
    alpha_vantage_api_key: str
    alpha_vantage_circuit_failure_threshold: int
    alpha_vantage_circuit_open_seconds: float
    massive_api_key: str
    alpaca_key_id: str
    alpaca_secret_key: str
    nasdaq_api_key: str
    alpha_vantage_news_topics: str
    alpha_vantage_indicators: tuple[str, ...]
    fomc_schedule_urls: tuple[str, ...]
    bls_ics_url: str
    bea_schedule_url: str
    ecb_calendar_url: str
    boe_calendar_url: str
    boj_schedule_url: str
    treasury_auctions_url: str
    nasdaq_table_configs: tuple[NasdaqTableConfig, ...]
    massive_base_url: str
    alpaca_news_base_url: str
    http_timeout_seconds: float
    fred_release_http_timeout_seconds: float = 10.0
    fred_release_http_max_attempts: int = 2

    @staticmethod
    def from_env() -> "EconomicCatalystConfig":
        job_mode = _env_text("ECONOMIC_CATALYST_JOB_MODE", "incremental").lower()
        if job_mode not in {"incremental", "historical_backfill"}:
            raise ValueError("ECONOMIC_CATALYST_JOB_MODE must be one of: incremental, historical_backfill.")
        backfill_start_at = _env_datetime("ECONOMIC_CATALYST_BACKFILL_START_DATE")
        if backfill_start_at is None and job_mode == "historical_backfill":
            backfill_start_at = _env_datetime("BACKFILL_START_DATE")
        backfill_end_at = _env_datetime("ECONOMIC_CATALYST_BACKFILL_END_DATE")
        if backfill_start_at is not None and backfill_end_at is not None and backfill_end_at < backfill_start_at:
            raise ValueError("ECONOMIC_CATALYST_BACKFILL_END_DATE must be on or after the backfill start date.")
        nasdaq_table_configs = tuple(
            NasdaqTableConfig.from_dict(item)
            for item in _json_list(os.environ.get("ECONOMIC_CATALYST_NASDAQ_TABLES", ""))
            if isinstance(item, dict)
        )
        timeout_raw = _env_text("ECONOMIC_CATALYST_HTTP_TIMEOUT_SECONDS", "30")
        try:
            http_timeout_seconds = float(timeout_raw)
        except Exception:
            http_timeout_seconds = 30.0
        fred_release_timeout_seconds = max(
            1.0,
            _env_float("ECONOMIC_CATALYST_FRED_RELEASE_HTTP_TIMEOUT_SECONDS", min(http_timeout_seconds, 10.0)),
        )
        fred_release_max_attempts = max(1, _env_int("ECONOMIC_CATALYST_FRED_RELEASE_HTTP_MAX_ATTEMPTS", 2))
        source_cadence_minutes = {
            source_name: max(
                1,
                _env_int(
                    f"ECONOMIC_CATALYST_CADENCE_{source_name.upper()}_MINUTES",
                    constants.DEFAULT_SOURCE_CADENCE_MINUTES.get(source_name, 60),
                ),
            )
            for source_name in constants.ALL_SOURCES
        }
        return EconomicCatalystConfig(
            bronze_container=_env_text("AZURE_CONTAINER_BRONZE", "bronze"),
            silver_container=_env_text("AZURE_CONTAINER_SILVER", "silver"),
            gold_container=_env_text("AZURE_CONTAINER_GOLD", "gold"),
            structured_lookback_days=_env_int("ECONOMIC_CATALYST_STRUCTURED_CORRECTION_LOOKBACK_DAYS", 90),
            headline_lookback_days=_env_int("ECONOMIC_CATALYST_HEADLINE_CORRECTION_LOOKBACK_DAYS", 14),
            future_schedule_days=_env_int("ECONOMIC_CATALYST_FUTURE_SCHEDULE_DAYS", 180),
            general_poll_minutes=_env_int("ECONOMIC_CATALYST_GENERAL_POLL_MINUTES", 15),
            job_mode=job_mode,
            backfill_start_at=backfill_start_at,
            backfill_end_at=backfill_end_at,
            backfill_window_days=max(1, _env_int("ECONOMIC_CATALYST_BACKFILL_WINDOW_DAYS", 31)),
            enabled_sources=_csv_or_empty(
                "ECONOMIC_CATALYST_ENABLED_SOURCES",
                "ECONOMIC_CATALYST_SOURCE_ALLOWLIST",
            ),
            disabled_sources=_csv_or_empty(
                "ECONOMIC_CATALYST_DISABLED_SOURCES",
                "ECONOMIC_CATALYST_SOURCE_DENYLIST",
            ),
            source_cadence_minutes=source_cadence_minutes,
            disable_dedupe=_env_bool("ECONOMIC_CATALYST_DISABLE_DEDUPE", False),
            disable_cadence=_env_bool("ECONOMIC_CATALYST_DISABLE_CADENCE", False),
            fred_api_key=_env_text("FRED_API_KEY"),
            alpha_vantage_api_key=_env_text("ALPHA_VANTAGE_API_KEY"),
            alpha_vantage_circuit_failure_threshold=max(1, _env_int("ALPHA_VANTAGE_CIRCUIT_FAILURE_THRESHOLD", 3)),
            alpha_vantage_circuit_open_seconds=max(0.0, _env_float("ALPHA_VANTAGE_CIRCUIT_OPEN_SECONDS", 300.0)),
            massive_api_key=_env_text("MASSIVE_API_KEY"),
            alpaca_key_id=_env_text("ALPACA_KEY_ID"),
            alpaca_secret_key=_env_text("ALPACA_SECRET_KEY"),
            nasdaq_api_key=_env_text("NASDAQ_API_KEY"),
            alpha_vantage_news_topics=_env_text(
                "ECONOMIC_CATALYST_ALPHA_VANTAGE_TOPICS",
                "economy_macro,financial_markets,fiscal_policy,finance",
            ),
            alpha_vantage_indicators=tuple(
                indicator.upper()
                for indicator in _csv_or_default(
                    os.environ.get("ECONOMIC_CATALYST_ALPHA_VANTAGE_INDICATORS", ""),
                    constants.DEFAULT_ALPHA_VANTAGE_ECONOMIC_INDICATORS,
                )
            ),
            fomc_schedule_urls=_csv_or_default(
                os.environ.get("ECONOMIC_CATALYST_FOMC_SCHEDULE_URLS", ""),
                constants.DEFAULT_FOMC_SCHEDULE_URLS,
            ),
            bls_ics_url=_env_text("ECONOMIC_CATALYST_BLS_ICS_URL", constants.DEFAULT_BLS_ICS_URL),
            bea_schedule_url=_env_text("ECONOMIC_CATALYST_BEA_SCHEDULE_URL", constants.DEFAULT_BEA_SCHEDULE_URL),
            ecb_calendar_url=_env_text("ECONOMIC_CATALYST_ECB_CALENDAR_URL", constants.DEFAULT_ECB_CALENDAR_URL),
            boe_calendar_url=_env_text("ECONOMIC_CATALYST_BOE_CALENDAR_URL", constants.DEFAULT_BOE_CALENDAR_URL),
            boj_schedule_url=_env_text("ECONOMIC_CATALYST_BOJ_SCHEDULE_URL", constants.DEFAULT_BOJ_SCHEDULE_URL),
            treasury_auctions_url=_env_text(
                "ECONOMIC_CATALYST_TREASURY_AUCTIONS_URL", constants.DEFAULT_TREASURY_AUCTIONS_URL
            ),
            nasdaq_table_configs=nasdaq_table_configs,
            massive_base_url=_env_text("MASSIVE_BASE_URL", "https://api.massive.com"),
            alpaca_news_base_url=_env_text("ALPACA_NEWS_BASE_URL", "https://data.alpaca.markets/v1beta1"),
            http_timeout_seconds=http_timeout_seconds,
            fred_release_http_timeout_seconds=fred_release_timeout_seconds,
            fred_release_http_max_attempts=fred_release_max_attempts,
        )

    def configured_sources(self) -> tuple[str, ...]:
        sources: list[str] = []
        if self.fred_api_key:
            sources.append("fred_releases")
            sources.append("fred_macro_observations")
        sources.extend(
            source_name
            for source_name, configured in (
                ("bls_release_calendar", self.bls_ics_url),
                ("bea_release_schedule", self.bea_schedule_url),
                ("fomc_schedule", self.fomc_schedule_urls),
                ("ecb_policy_calendar", self.ecb_calendar_url),
                ("boe_mpc_calendar", self.boe_calendar_url),
                ("boj_release_schedule", self.boj_schedule_url),
                ("treasury_auction_schedule", self.treasury_auctions_url),
            )
            if configured
        )
        if self.nasdaq_table_configs:
            sources.append("nasdaq_tables")
        if self.alpha_vantage_api_key and self.alpha_vantage_indicators:
            sources.append(constants.ALPHA_VANTAGE_INDICATOR_SOURCE)
        if self.massive_api_key:
            sources.append("massive_news")
        if self.alpaca_key_id and self.alpaca_secret_key:
            sources.append("alpaca_news")
        if self.alpha_vantage_api_key:
            sources.append("alpha_vantage_news")
        enabled = {source for source in self.enabled_sources if source in constants.ALL_SOURCES}
        disabled = {source for source in self.disabled_sources if source in constants.ALL_SOURCES}
        filtered = tuple(dict.fromkeys(source for source in sources if source in constants.ALL_SOURCES))
        if enabled:
            filtered = tuple(source for source in filtered if source in enabled)
        if disabled:
            filtered = tuple(source for source in filtered if source not in disabled)
        return filtered

    def source_cadence_minutes_for(self, source_name: str) -> int:
        source = _strip(source_name)
        return max(
            1,
            int(self.source_cadence_minutes.get(source, constants.DEFAULT_SOURCE_CADENCE_MINUTES.get(source, 60))),
        )

    def source_configuration_errors(self, source_names: tuple[str, ...] | None = None) -> dict[str, str]:
        selected = tuple(dict.fromkeys(source_names or self.configured_sources()))
        errors: dict[str, str] = {}
        for source_name in selected:
            if source_name == "fred_releases" and not self.fred_api_key:
                errors[source_name] = "FRED_API_KEY is not configured."
            elif source_name == "fred_macro_observations" and not self.fred_api_key:
                errors[source_name] = "FRED_API_KEY is not configured."
            elif source_name == "bls_release_calendar" and not self.bls_ics_url:
                errors[source_name] = "ECONOMIC_CATALYST_BLS_ICS_URL is not configured."
            elif source_name == "bea_release_schedule" and not self.bea_schedule_url:
                errors[source_name] = "ECONOMIC_CATALYST_BEA_SCHEDULE_URL is not configured."
            elif source_name == "fomc_schedule" and not self.fomc_schedule_urls:
                errors[source_name] = "ECONOMIC_CATALYST_FOMC_SCHEDULE_URLS is not configured."
            elif source_name == "ecb_policy_calendar" and not self.ecb_calendar_url:
                errors[source_name] = "ECONOMIC_CATALYST_ECB_CALENDAR_URL is not configured."
            elif source_name == "boe_mpc_calendar" and not self.boe_calendar_url:
                errors[source_name] = "ECONOMIC_CATALYST_BOE_CALENDAR_URL is not configured."
            elif source_name == "boj_release_schedule" and not self.boj_schedule_url:
                errors[source_name] = "ECONOMIC_CATALYST_BOJ_SCHEDULE_URL is not configured."
            elif source_name == "treasury_auction_schedule" and not self.treasury_auctions_url:
                errors[source_name] = "ECONOMIC_CATALYST_TREASURY_AUCTIONS_URL is not configured."
            elif source_name == "nasdaq_tables":
                if not self.nasdaq_table_configs:
                    errors[source_name] = "ECONOMIC_CATALYST_NASDAQ_TABLES is empty."
                elif not self.nasdaq_api_key:
                    errors[source_name] = "NASDAQ_API_KEY is not configured."
            elif source_name == constants.ALPHA_VANTAGE_INDICATOR_SOURCE:
                if not self.alpha_vantage_api_key:
                    errors[source_name] = "ALPHA_VANTAGE_API_KEY is not configured."
                elif not self.alpha_vantage_indicators:
                    errors[source_name] = "ECONOMIC_CATALYST_ALPHA_VANTAGE_INDICATORS is empty."
                else:
                    invalid = tuple(
                        indicator
                        for indicator in self.alpha_vantage_indicators
                        if indicator not in constants.ALPHA_VANTAGE_ECONOMIC_INDICATORS
                    )
                    if invalid:
                        errors[source_name] = (
                            "Unsupported Alpha Vantage economic indicator(s): " + ", ".join(invalid)
                        )
            elif source_name == "massive_news" and not self.massive_api_key:
                errors[source_name] = "MASSIVE_API_KEY is not configured."
            elif source_name == "alpaca_news" and (not self.alpaca_key_id or not self.alpaca_secret_key):
                errors[source_name] = "ALPACA_KEY_ID or ALPACA_SECRET_KEY is not configured."
            elif source_name == "alpha_vantage_news" and not self.alpha_vantage_api_key:
                errors[source_name] = "ALPHA_VANTAGE_API_KEY is not configured."
        return errors

    def structured_window_start(self, *, now: datetime | None = None) -> datetime:
        anchor = now or datetime.now(timezone.utc)
        if self.job_mode == "historical_backfill" and self.backfill_start_at is not None:
            return self.backfill_start_at
        return anchor - timedelta(days=max(self.structured_lookback_days, 1))

    def headline_window_start(self, *, now: datetime | None = None) -> datetime:
        anchor = now or datetime.now(timezone.utc)
        if self.job_mode == "historical_backfill" and self.backfill_start_at is not None:
            return self.backfill_start_at
        return anchor - timedelta(days=max(self.headline_lookback_days, 1))

    def headline_window_end(self, *, now: datetime | None = None) -> datetime:
        anchor = now or datetime.now(timezone.utc)
        if self.job_mode == "historical_backfill" and self.backfill_end_at is not None:
            return min(self.backfill_end_at, anchor)
        return anchor

    def future_window_end(self, *, now: datetime | None = None) -> datetime:
        anchor = now or datetime.now(timezone.utc)
        if self.job_mode == "historical_backfill" and self.backfill_end_at is not None:
            return self.backfill_end_at
        return anchor + timedelta(days=max(self.future_schedule_days, 1))
