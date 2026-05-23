from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd

from tasks.currency.intraday import constants
from tasks.currency.intraday.bronze_currency_intraday import resolve_fetch_window
from tasks.currency.intraday.config import CurrencyIntradayConfig
from tasks.currency.intraday.gold_currency_intraday import build_feature_frame
from tasks.currency.intraday.silver_currency_intraday import normalize_bronze_batch


def _config(**overrides) -> CurrencyIntradayConfig:
    values = {
        "bronze_container": "bronze",
        "silver_container": "silver",
        "gold_container": "gold",
        "pairs": ("BTCUSD",),
        "intervals": ("1m", "5m", "15m"),
        "adjusted": True,
        "limit": 50000,
        "pagination": True,
        "overlap_minutes": 180,
        "bootstrap_lookback_days": 30,
        "backfill_start_date": "2024-01-01",
        "backfill_from": None,
        "backfill_to": None,
        "postgres_dsn": None,
    }
    values.update(overrides)
    return CurrencyIntradayConfig(**values)


def test_currency_intraday_constants_use_unified_domain_paths() -> None:
    assert constants.DOMAIN_SLUG == "currency"
    assert constants.bronze_raw_path("run-1", "BTC", "1m") == "currency/intraday/runs/run-1/raw/BTCUSD/1m/buckets/B.json"
    assert constants.silver_table_path("5m", "b") == "currency/intraday/5m/buckets/B"
    assert constants.gold_feature_table_path("15m", "b") == "currency/intraday/features/15m/buckets/B"


def test_bronze_fetch_window_uses_bootstrap_then_overlap_watermark() -> None:
    now = datetime(2026, 5, 21, 12, 0, tzinfo=timezone.utc)
    config = _config()

    bootstrap = resolve_fetch_window(config, pair="BTCUSD", interval="1m", watermarks={}, now=now)
    assert bootstrap.source == "backfill_start_date"
    assert bootstrap.from_timestamp == datetime(2024, 1, 1, tzinfo=timezone.utc)

    watermark = resolve_fetch_window(
        config,
        pair="BTCUSD",
        interval="1m",
        watermarks={"BTCUSD:1m": {"last_provider_timestamp": "2026-05-21T11:30:00Z"}},
        now=now,
    )
    assert watermark.source == "watermark"
    assert watermark.from_timestamp == datetime(2026, 5, 21, 8, 30, tzinfo=timezone.utc)


def test_bronze_fetch_window_falls_back_to_lookback_when_no_backfill_start_date() -> None:
    now = datetime(2026, 5, 21, 12, 0, tzinfo=timezone.utc)
    config = _config(backfill_start_date=None)

    bootstrap = resolve_fetch_window(config, pair="BTCUSD", interval="1m", watermarks={}, now=now)

    assert bootstrap.source == "bootstrap"
    assert bootstrap.from_timestamp == datetime(2026, 4, 21, 12, 0, tzinfo=timezone.utc)


def test_bronze_fetch_window_prefers_explicit_backfill_range() -> None:
    now = datetime(2026, 5, 21, 12, 0, tzinfo=timezone.utc)
    config = _config(backfill_from="2025-01-01", backfill_to="2025-01-02")

    backfill = resolve_fetch_window(config, pair="BTCUSD", interval="1m", watermarks={}, now=now)

    assert backfill.source == "backfill"
    assert backfill.from_timestamp == datetime(2025, 1, 1, tzinfo=timezone.utc)
    assert backfill.to_timestamp == datetime(2025, 1, 2, tzinfo=timezone.utc)


def test_silver_normalizes_currency_bar_payload_and_deduplicates() -> None:
    frame = normalize_bronze_batch(
        {
            "__source_blob_name": "currency/intraday/runs/run-1/raw/BTCUSD/1m/buckets/B.json",
            "symbol": "BTCUSD",
            "baseCurrency": "BTC",
            "quoteCurrency": "USD",
            "providerSymbol": "X:BTCUSD",
            "interval": "1m",
            "metadata": {"runId": "run-1", "ingestedAt": "2026-05-21T12:00:00Z"},
            "rows": [
                {"timestamp": "2026-05-21T12:00:00Z", "open": 1, "high": 2, "low": 0.5, "close": 1.5, "volume": 10},
                {"timestamp": "2026-05-21T12:00:00Z", "open": 1, "high": 2, "low": 0.5, "close": 1.6, "volume": 11},
            ],
        }
    )

    assert len(frame) == 1
    assert frame.iloc[0]["symbol"] == "BTCUSD"
    assert frame.iloc[0]["base_currency"] == "BTC"
    assert frame.iloc[0]["close"] == 1.6
    assert str(frame.iloc[0]["source_hash"])


def test_gold_feature_frame_computes_intraday_features_without_provider_specific_naming() -> None:
    source = pd.DataFrame(
        {
            "symbol": ["BTCUSD"] * 25,
            "base_currency": ["BTC"] * 25,
            "quote_currency": ["USD"] * 25,
            "provider_symbol": ["X:BTCUSD"] * 25,
            "interval": ["1m"] * 25,
            "timestamp": pd.date_range("2026-05-21T12:00:00Z", periods=25, freq="min"),
            "open": [100 + i for i in range(25)],
            "high": [101 + i for i in range(25)],
            "low": [99 + i for i in range(25)],
            "close": [100 + i for i in range(25)],
            "volume": [10 + i for i in range(25)],
            "vwap": [100 + i for i in range(25)],
            "transactions": [1] * 25,
            "source_hash": [f"h{i}" for i in range(25)],
        }
    )

    features = build_feature_frame(source, computed_at="2026-05-21T13:00:00Z")

    assert "return_20_bar" in features.columns
    assert "rsi_14_bar" in features.columns
    assert "dollar_volume_20_bar" in features.columns
    assert features.iloc[-1]["symbol"] == "BTCUSD"
    assert features.iloc[-1]["interval"] == "1m"
    assert features.iloc[-1]["dollar_volume"] == features.iloc[-1]["close"] * features.iloc[-1]["volume"]
