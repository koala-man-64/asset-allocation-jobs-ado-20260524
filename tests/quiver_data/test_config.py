from __future__ import annotations

from datetime import date

import pytest

from tasks.quiver_data.config import QuiverDataConfig


def test_quiver_data_config_defaults_are_rollout_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("QUIVER_DATA_JOB_MODE", raising=False)
    monkeypatch.delenv("QUIVER_DATA_TICKER_BATCH_SIZE", raising=False)
    monkeypatch.delenv("QUIVER_DATA_HISTORICAL_BATCH_SIZE", raising=False)
    monkeypatch.delenv("QUIVER_DATA_SYMBOL_LIMIT", raising=False)
    monkeypatch.delenv("QUIVER_DATA_PAGE_SIZE", raising=False)
    monkeypatch.delenv("QUIVER_DATA_MAX_PAGES_PER_REQUEST", raising=False)
    monkeypatch.delenv("QUIVER_DATA_DELTA_OVERLAP_DAYS", raising=False)
    monkeypatch.delenv("QUIVER_DATA_BOOTSTRAP_LOOKBACK_DAYS", raising=False)
    monkeypatch.delenv("QUIVER_DATA_MIN_EVENT_DATE", raising=False)
    monkeypatch.delenv("QUIVER_DATA_SEC13F_TODAY_ONLY", raising=False)
    monkeypatch.delenv("POSTGRES_DSN", raising=False)

    config = QuiverDataConfig.from_env()

    assert config.job_mode == "incremental"
    assert config.ticker_batch_size == 50
    assert config.historical_batch_size == 20
    assert config.symbol_limit == 500
    assert config.page_size == 100
    assert config.max_pages_per_request == 500
    assert config.delta_overlap_days == 7
    assert config.bootstrap_lookback_days == 30
    assert config.min_event_date is None
    assert config.sec13f_today_only is False
    assert config.postgres_dsn is None


def test_quiver_data_config_reads_positive_max_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QUIVER_DATA_MAX_PAGES_PER_REQUEST", "25")

    config = QuiverDataConfig.from_env()

    assert config.max_pages_per_request == 25


def test_quiver_data_config_reads_delta_window_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QUIVER_DATA_DELTA_OVERLAP_DAYS", "5")
    monkeypatch.setenv("QUIVER_DATA_BOOTSTRAP_LOOKBACK_DAYS", "14")

    config = QuiverDataConfig.from_env()

    assert config.delta_overlap_days == 5
    assert config.bootstrap_lookback_days == 14


def test_quiver_data_config_historical_backfill_defaults_to_unbounded_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QUIVER_DATA_JOB_MODE", "historical_backfill")
    monkeypatch.delenv("QUIVER_DATA_MAX_PAGES_PER_REQUEST", raising=False)
    monkeypatch.delenv("QUIVER_DATA_MIN_EVENT_DATE", raising=False)

    config = QuiverDataConfig.from_env()

    assert config.max_pages_per_request == 0
    assert config.min_event_date is None


def test_quiver_data_config_reads_min_event_date(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QUIVER_DATA_MIN_EVENT_DATE", "2021-06-30")

    config = QuiverDataConfig.from_env()

    assert config.min_event_date == date(2021, 6, 30)


def test_quiver_data_config_rejects_explicit_unbounded_incremental_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QUIVER_DATA_JOB_MODE", "incremental")
    monkeypatch.setenv("QUIVER_DATA_MAX_PAGES_PER_REQUEST", "0")

    with pytest.raises(ValueError, match="greater than 0 for incremental mode"):
        QuiverDataConfig.from_env()


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("QUIVER_DATA_TICKER_BATCH_SIZE", "bad"),
        ("QUIVER_DATA_HISTORICAL_BATCH_SIZE", "bad"),
        ("QUIVER_DATA_SYMBOL_LIMIT", "bad"),
        ("QUIVER_DATA_PAGE_SIZE", "bad"),
        ("QUIVER_DATA_MAX_PAGES_PER_REQUEST", "bad"),
        ("QUIVER_DATA_DELTA_OVERLAP_DAYS", "bad"),
        ("QUIVER_DATA_BOOTSTRAP_LOOKBACK_DAYS", "bad"),
        ("QUIVER_DATA_MIN_EVENT_DATE", "bad"),
    ],
)
def test_quiver_data_config_rejects_invalid_env(monkeypatch: pytest.MonkeyPatch, name: str, value: str) -> None:
    monkeypatch.setenv(name, value)

    with pytest.raises(ValueError, match=name):
        QuiverDataConfig.from_env()


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("QUIVER_DATA_DELTA_OVERLAP_DAYS", "0"),
        ("QUIVER_DATA_BOOTSTRAP_LOOKBACK_DAYS", "-1"),
    ],
)
def test_quiver_data_config_rejects_non_positive_delta_env(
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    value: str,
) -> None:
    monkeypatch.setenv(name, value)

    with pytest.raises(ValueError, match=name):
        QuiverDataConfig.from_env()


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("QUIVER_DATA_JOB_MODE", "bogus"),
    ],
)
def test_quiver_data_config_rejects_invalid_enum_env(monkeypatch: pytest.MonkeyPatch, name: str, value: str) -> None:
    monkeypatch.setenv(name, value)

    with pytest.raises(ValueError, match=name):
        QuiverDataConfig.from_env()
