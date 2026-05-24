from __future__ import annotations

from datetime import datetime, timezone

import httpx
import pytest

from tasks.economic_catalyst_data import constants
from tasks.economic_catalyst_data.config import EconomicCatalystConfig, NasdaqTableConfig
from tasks.economic_catalyst_data.sources import RawSourceBatch, fetch_requested_sources
from tasks.economic_catalyst_data import sources as source_module


def _config(
    *,
    fred_api_key: str = "",
    alpha_vantage_api_key: str = "",
    alpha_vantage_indicators: tuple[str, ...] = constants.DEFAULT_ALPHA_VANTAGE_ECONOMIC_INDICATORS,
    massive_api_key: str = "massive",
    nasdaq_api_key: str = "nasdaq",
    nasdaq_tables: tuple[NasdaqTableConfig, ...] | None = None,
    job_mode: str = "incremental",
    backfill_start_at: datetime | None = None,
    backfill_end_at: datetime | None = None,
    backfill_window_days: int = 31,
) -> EconomicCatalystConfig:
    return EconomicCatalystConfig(
        bronze_container="bronze",
        silver_container="silver",
        gold_container="gold",
        structured_lookback_days=90,
        headline_lookback_days=14,
        future_schedule_days=180,
        general_poll_minutes=15,
        job_mode=job_mode,
        backfill_start_at=backfill_start_at,
        backfill_end_at=backfill_end_at,
        backfill_window_days=backfill_window_days,
        enabled_sources=(),
        disabled_sources=(),
        source_cadence_minutes=dict(constants.DEFAULT_SOURCE_CADENCE_MINUTES),
        disable_dedupe=False,
        disable_cadence=False,
        fred_api_key=fred_api_key,
        alpha_vantage_api_key=alpha_vantage_api_key,
        alpha_vantage_circuit_failure_threshold=3,
        alpha_vantage_circuit_open_seconds=300.0,
        massive_api_key=massive_api_key,
        alpaca_key_id="",
        alpaca_secret_key="",
        nasdaq_api_key=nasdaq_api_key,
        alpha_vantage_news_topics="economy_macro",
        alpha_vantage_indicators=alpha_vantage_indicators,
        fomc_schedule_urls=("https://example.com/fomc",),
        bls_ics_url="https://example.com/bls.ics",
        bea_schedule_url="https://example.com/bea",
        ecb_calendar_url="https://example.com/ecb",
        boe_calendar_url="https://example.com/boe",
        boj_schedule_url="https://example.com/boj",
        treasury_auctions_url="https://example.com/treasury.xml",
        nasdaq_table_configs=nasdaq_tables or (NasdaqTableConfig(table="DB/TEST", dataset_name="macro_table"),),
        massive_base_url="https://api.massive.com",
        alpaca_news_base_url="https://data.alpaca.markets/v1beta1",
        http_timeout_seconds=30.0,
    )


def test_fetch_requested_sources_respects_selected_sources(
    monkeypatch,
) -> None:
    called: list[str] = []

    def _ok_fetcher(config: EconomicCatalystConfig, now: datetime) -> list[RawSourceBatch]:
        called.append("massive_news")
        return [
            RawSourceBatch(
                source_name="massive_news",
                dataset_name="benzinga_news",
                fetched_at=now.isoformat(),
                request_url="https://api.massive.com/benzinga/v2/news",
                payload_format="json",
                payload={"results": []},
                metadata={},
            )
        ]

    def _failing_fetcher(config: EconomicCatalystConfig, now: datetime) -> list[RawSourceBatch]:
        called.append("nasdaq_tables")
        raise RuntimeError("entitlement denied")

    monkeypatch.setitem(source_module._FETCHERS, "massive_news", _ok_fetcher)
    monkeypatch.setitem(source_module._FETCHERS, "nasdaq_tables", _failing_fetcher)
    monkeypatch.setattr(source_module.mdc, "write_line", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(source_module.mdc, "write_error", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(source_module.mdc, "write_warning", lambda *_args, **_kwargs: None)

    batches, warnings, failures = fetch_requested_sources(
        _config(fred_api_key="fred"),
        now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
        source_names=("massive_news", "nasdaq_tables"),
    )

    assert [batch.source_name for batch in batches] == ["massive_news"]
    assert warnings == []
    assert failures == ["nasdaq_tables: RuntimeError: entitlement denied"]
    assert called == ["massive_news", "nasdaq_tables"]


def test_fetch_requested_sources_logs_counts_and_payload_sizes(monkeypatch) -> None:
    logs: list[str] = []

    def _ok_fetcher(config: EconomicCatalystConfig, now: datetime) -> list[RawSourceBatch]:
        return [
            RawSourceBatch(
                source_name="massive_news",
                dataset_name="benzinga_news",
                fetched_at=now.isoformat(),
                request_url="https://api.massive.com/benzinga/v2/news",
                payload_format="json",
                payload={"results": [{"id": 1}, {"id": 2}]},
                metadata={},
            )
        ]

    monkeypatch.setitem(source_module._FETCHERS, "massive_news", _ok_fetcher)
    monkeypatch.setattr(source_module.mdc, "write_line", lambda message: logs.append(str(message)))
    monkeypatch.setattr(source_module.mdc, "write_warning", lambda *_args, **_kwargs: None)

    batches, warnings, failures = fetch_requested_sources(
        _config(),
        now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
        source_names=("massive_news",),
    )

    assert len(batches) == 1
    assert warnings == []
    assert failures == []
    assert any(
        "economic_catalyst_source_fetch source=massive_news status=ok batches=1 records=2 payload_bytes=" in message
        for message in logs
    )
    assert any("datasets=benzinga_news formats=json" in message for message in logs)
    assert any("elapsed_sec=" in message for message in logs)


def test_fetch_requested_sources_logs_failed_source_duration(monkeypatch) -> None:
    warnings: list[str] = []

    def _failing_fetcher(config: EconomicCatalystConfig, now: datetime) -> list[RawSourceBatch]:
        raise RuntimeError("entitlement denied")

    monkeypatch.setitem(source_module._FETCHERS, "nasdaq_tables", _failing_fetcher)
    monkeypatch.setattr(source_module.mdc, "write_warning", lambda message: warnings.append(str(message)))

    _, _, failures = fetch_requested_sources(
        _config(),
        now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
        source_names=("nasdaq_tables",),
    )

    assert failures == ["nasdaq_tables: RuntimeError: entitlement denied"]
    assert any(
        "economic_catalyst_source_fetch source=nasdaq_tables status=failed elapsed_sec=" in message
        for message in warnings
    )


def test_fred_release_batches_uses_bounded_timeout_and_attempts(monkeypatch) -> None:
    captured: dict[str, object] = {}

    def _http_client(timeout_seconds: float) -> object:
        captured["timeout_seconds"] = timeout_seconds
        return object()

    def _request_json_with_retry(client, url, **kwargs):
        captured["max_attempts"] = kwargs.get("max_attempts")
        captured["params"] = dict(kwargs.get("params") or {})
        return {"release_dates": [], "count": 0}

    monkeypatch.setattr(source_module, "_http_client", _http_client)
    monkeypatch.setattr(source_module, "_request_json_with_retry", _request_json_with_retry)

    batches = source_module._fred_release_batches(
        _config(fred_api_key="fred"),
        now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
    )

    assert len(batches) == 1
    assert captured["timeout_seconds"] == 10.0
    assert captured["max_attempts"] == 2
    assert batches[0].metadata["http_timeout_seconds"] == 10.0
    assert batches[0].metadata["http_max_attempts"] == 2


def test_fetch_requested_sources_rejects_selected_source_missing_config() -> None:
    with pytest.raises(RuntimeError, match="fred_releases: FRED_API_KEY is not configured"):
        fetch_requested_sources(
            _config(fred_api_key=""),
            now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
            source_names=("fred_releases",),
        )


def test_fetch_requested_sources_rejects_fred_macro_observations_missing_config() -> None:
    with pytest.raises(RuntimeError, match="fred_macro_observations: FRED_API_KEY is not configured"):
        fetch_requested_sources(
            _config(fred_api_key=""),
            now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
            source_names=("fred_macro_observations",),
        )


def test_fetch_requested_sources_rejects_alpha_vantage_indicators_missing_config() -> None:
    with pytest.raises(RuntimeError, match="alpha_vantage_indicators: ALPHA_VANTAGE_API_KEY is not configured"):
        fetch_requested_sources(
            _config(alpha_vantage_api_key="", alpha_vantage_indicators=("CPI",)),
            now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
            source_names=(constants.ALPHA_VANTAGE_INDICATOR_SOURCE,),
        )


def test_fetch_requested_sources_rejects_unsupported_alpha_vantage_indicator() -> None:
    with pytest.raises(RuntimeError, match="Unsupported Alpha Vantage economic indicator\\(s\\): NOT_A_SERIES"):
        fetch_requested_sources(
            _config(alpha_vantage_api_key="av", alpha_vantage_indicators=("CPI", "NOT_A_SERIES")),
            now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
            source_names=(constants.ALPHA_VANTAGE_INDICATOR_SOURCE,),
        )


def test_fetch_requested_sources_sanitizes_failure_details(monkeypatch) -> None:
    def _failing_fetcher(config: EconomicCatalystConfig, now: datetime) -> list[RawSourceBatch]:
        raise RuntimeError("GET https://example.com/feed?api_key=secret-token failed with Bearer abc123")

    monkeypatch.setitem(source_module._FETCHERS, "massive_news", _failing_fetcher)
    monkeypatch.setattr(source_module.mdc, "write_warning", lambda *_args, **_kwargs: None)

    _, _, failures = fetch_requested_sources(
        _config(),
        now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
        source_names=("massive_news",),
    )

    assert failures == ["massive_news: RuntimeError: GET <url> failed with Bearer <redacted>"]
    assert "secret-token" not in failures[0]


def test_fetch_requested_sources_sanitizes_provider_secret_prose(monkeypatch) -> None:
    def _failing_fetcher(config: EconomicCatalystConfig, now: datetime) -> list[RawSourceBatch]:
        raise RuntimeError(
            "Alpha Vantage throttle limit reached for API key as SECRET12345; "
            "retry token: token-secret-67890 authorization: Basic basic-secret-123"
        )

    monkeypatch.setitem(source_module._FETCHERS, "massive_news", _failing_fetcher)
    monkeypatch.setattr(source_module.mdc, "write_warning", lambda *_args, **_kwargs: None)

    _, _, failures = fetch_requested_sources(
        _config(),
        now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
        source_names=("massive_news",),
    )

    failure = failures[0]
    assert "API key as <redacted>" in failure
    assert "token=<redacted>" in failure
    assert "authorization=<redacted>" in failure
    assert "SECRET12345" not in failure
    assert "token-secret-67890" not in failure
    assert "basic-secret-123" not in failure


def test_request_json_with_retry_retries_retryable_http_failures(monkeypatch) -> None:
    calls: list[int] = []

    class _FakeResponse:
        status_code = 200

        def raise_for_status(self) -> None:
            return None

        def json(self) -> object:
            return {"ok": True}

    class _FakeClient:
        def get(self, url, headers=None, params=None):
            calls.append(len(calls) + 1)
            if len(calls) < 3:
                raise httpx.ReadTimeout("timed out")
            return _FakeResponse()

    sleeps: list[float] = []
    monkeypatch.setattr(source_module.time, "sleep", lambda seconds: sleeps.append(float(seconds)))
    warnings: list[str] = []
    monkeypatch.setattr(source_module.mdc, "write_warning", lambda message: warnings.append(str(message)))

    payload = source_module._request_json_with_retry(
        _FakeClient(),
        "https://api.example.test/fred",
        attempt_label="fred_releases",
        max_attempts=3,
        base_delay_seconds=0.5,
    )

    assert payload == {"ok": True}
    assert calls == [1, 2, 3]
    assert sleeps == [0.5, 1.0]
    assert len(warnings) == 2


def test_request_json_with_retry_does_not_retry_non_retryable_status() -> None:
    request = httpx.Request("GET", "https://api.example.test/fred")
    response = httpx.Response(400, request=request, text="bad request")

    class _FakeClient:
        def get(self, url, headers=None, params=None):
            return response

    with pytest.raises(httpx.HTTPStatusError):
        source_module._request_json_with_retry(
            _FakeClient(),
            "https://api.example.test/fred",
            attempt_label="fred_releases",
            max_attempts=3,
        )


def test_official_calendar_fetchers_send_public_calendar_headers(monkeypatch) -> None:
    captured: list[dict[str, str]] = []

    def _request_text(_client, _url, *, headers=None, params=None) -> str:
        captured.append(dict(headers or {}))
        return "calendar payload"

    monkeypatch.setattr(source_module, "_request_text", _request_text)
    config = _config()
    now = datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc)

    source_module._bls_release_batches(config, now=now)
    source_module._boe_schedule_batches(config, now=now)

    assert len(captured) == 2
    assert all(headers["User-Agent"].startswith("AssetAllocationJobs/") for headers in captured)
    assert captured[0]["Accept"].startswith("text/calendar")
    assert captured[1]["Accept"].startswith("text/html")


def test_economic_catalyst_sources_ignore_allow_list_envs(monkeypatch) -> None:
    monkeypatch.setenv("ECONOMIC_CATALYST_OFFICIAL_SOURCES", "")
    monkeypatch.setenv("ECONOMIC_CATALYST_VENDOR_SOURCES", "")
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    monkeypatch.delenv("NASDAQ_API_KEY", raising=False)
    monkeypatch.delenv("MASSIVE_API_KEY", raising=False)
    monkeypatch.delenv("ALPACA_KEY_ID", raising=False)
    monkeypatch.delenv("ALPACA_SECRET_KEY", raising=False)
    monkeypatch.delenv("ALPHA_VANTAGE_API_KEY", raising=False)
    monkeypatch.setenv("ECONOMIC_CATALYST_NASDAQ_TABLES", "[]")

    config = EconomicCatalystConfig.from_env()

    assert config.configured_sources() == (
        "bls_release_calendar",
        "bea_release_schedule",
        "fomc_schedule",
        "ecb_policy_calendar",
        "boe_mpc_calendar",
        "boj_release_schedule",
        "treasury_auction_schedule",
    )


def test_economic_catalyst_sources_support_enabled_and_disabled_envs(monkeypatch) -> None:
    monkeypatch.setenv("FRED_API_KEY", "fred")
    monkeypatch.setenv("ALPHA_VANTAGE_API_KEY", "av")
    monkeypatch.setenv("MASSIVE_API_KEY", "massive")
    monkeypatch.setenv("ECONOMIC_CATALYST_NASDAQ_TABLES", "[]")
    monkeypatch.setenv("ECONOMIC_CATALYST_ENABLED_SOURCES", "fred_releases,alpha_vantage_news,massive_news")
    monkeypatch.setenv("ECONOMIC_CATALYST_DISABLED_SOURCES", "massive_news")

    config = EconomicCatalystConfig.from_env()

    assert config.enabled_sources == ("fred_releases", "alpha_vantage_news", "massive_news")
    assert config.disabled_sources == ("massive_news",)
    assert config.configured_sources() == ("fred_releases", "alpha_vantage_news")


def test_fred_macro_observations_requires_fred_api_key_for_configured_sources() -> None:
    assert "fred_macro_observations" not in _config(fred_api_key="").configured_sources()
    assert "fred_macro_observations" in _config(fred_api_key="fred").configured_sources()


def test_alpha_vantage_indicators_require_key_for_configured_sources() -> None:
    assert constants.ALPHA_VANTAGE_INDICATOR_SOURCE not in _config(alpha_vantage_api_key="").configured_sources()
    assert constants.ALPHA_VANTAGE_INDICATOR_SOURCE in _config(alpha_vantage_api_key="av").configured_sources()


def test_economic_catalyst_source_cadence_envs_override_defaults(monkeypatch) -> None:
    monkeypatch.setenv("ECONOMIC_CATALYST_CADENCE_FRED_RELEASES_MINUTES", "120")
    monkeypatch.setenv("ECONOMIC_CATALYST_CADENCE_FRED_MACRO_OBSERVATIONS_MINUTES", "360")
    monkeypatch.setenv("ECONOMIC_CATALYST_CADENCE_ALPHA_VANTAGE_INDICATORS_MINUTES", "1440")
    monkeypatch.setenv("ECONOMIC_CATALYST_CADENCE_BLS_RELEASE_CALENDAR_MINUTES", "0")
    monkeypatch.setenv("ECONOMIC_CATALYST_NASDAQ_TABLES", "[]")

    config = EconomicCatalystConfig.from_env()

    assert config.source_cadence_minutes_for("fred_releases") == 120
    assert config.source_cadence_minutes_for("fred_macro_observations") == 360
    assert config.source_cadence_minutes_for(constants.ALPHA_VANTAGE_INDICATOR_SOURCE) == 1440
    assert config.source_cadence_minutes_for("bls_release_calendar") == 1
    assert config.source_cadence_minutes_for("unknown_source") == 60


def test_economic_catalyst_config_reads_fred_release_http_overrides(monkeypatch) -> None:
    monkeypatch.setenv("FRED_API_KEY", "fred")
    monkeypatch.setenv("ECONOMIC_CATALYST_NASDAQ_TABLES", "[]")
    monkeypatch.setenv("ECONOMIC_CATALYST_FRED_RELEASE_HTTP_TIMEOUT_SECONDS", "7.5")
    monkeypatch.setenv("ECONOMIC_CATALYST_FRED_RELEASE_HTTP_MAX_ATTEMPTS", "1")

    config = EconomicCatalystConfig.from_env()

    assert config.fred_release_http_timeout_seconds == 7.5
    assert config.fred_release_http_max_attempts == 1


def test_economic_catalyst_backfill_mode_uses_explicit_source_windows(monkeypatch) -> None:
    monkeypatch.setenv("ECONOMIC_CATALYST_JOB_MODE", "historical_backfill")
    monkeypatch.setenv("ECONOMIC_CATALYST_BACKFILL_START_DATE", "2024-01-01")
    monkeypatch.setenv("ECONOMIC_CATALYST_BACKFILL_END_DATE", "2024-03-01")
    monkeypatch.setenv("ECONOMIC_CATALYST_BACKFILL_WINDOW_DAYS", "14")
    monkeypatch.setenv("ECONOMIC_CATALYST_NASDAQ_TABLES", "[]")

    config = EconomicCatalystConfig.from_env()
    now = datetime(2026, 5, 15, 12, 0, tzinfo=timezone.utc)

    assert config.job_mode == "historical_backfill"
    assert config.backfill_window_days == 14
    assert config.structured_window_start(now=now) == datetime(2024, 1, 1, tzinfo=timezone.utc)
    assert config.headline_window_start(now=now) == datetime(2024, 1, 1, tzinfo=timezone.utc)
    assert config.future_window_end(now=now) == datetime(2024, 3, 1, tzinfo=timezone.utc)
    assert config.headline_window_end(now=now) == datetime(2024, 3, 1, tzinfo=timezone.utc)


def test_fred_release_batches_paginates_wide_backfill_ranges(monkeypatch) -> None:
    captured_offsets: list[int] = []

    def _request_json(_client, _url, *, headers=None, params=None):
        del headers
        captured_offsets.append(int(params["offset"]))
        if params["offset"] == 0:
            return {"count": 1001, "release_dates": [{"release_id": index} for index in range(1000)]}
        return {"count": 1001, "release_dates": [{"release_id": 1000}]}

    monkeypatch.setattr(source_module, "_request_json", _request_json)
    config = _config(
        fred_api_key="fred",
        job_mode="historical_backfill",
        backfill_start_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
        backfill_end_at=datetime(2024, 12, 31, tzinfo=timezone.utc),
    )

    batches = source_module._fred_release_batches(config, now=datetime(2026, 5, 15, 12, 0, tzinfo=timezone.utc))

    assert captured_offsets == [0, 1000]
    assert [batch.dataset_name for batch in batches] == ["release_dates", "release_dates_offset_1000"]
    assert all(batch.metadata["window_start"] == "2024-01-01" for batch in batches)
    assert all(batch.metadata["window_end"] == "2024-12-31" for batch in batches)


def test_fred_macro_observation_batches_fetches_target_series_with_stable_metadata(monkeypatch) -> None:
    captured: list[dict[str, object]] = []

    def _request_json(_client, _url, *, headers=None, params=None):
        del headers
        captured.append(dict(params or {}))
        return {
            "count": 1,
            "observations": [
                {
                    "date": "2026-05-15",
                    "value": "4.00",
                }
            ],
        }

    monkeypatch.setattr(source_module, "_request_json", _request_json)

    batches = source_module._fred_macro_observation_batches(
        _config(fred_api_key="fred"),
        now=datetime(2026, 5, 17, 12, 0, tzinfo=timezone.utc),
    )

    assert [batch.source_name for batch in batches] == ["fred_macro_observations"] * 3
    assert [batch.dataset_name for batch in batches] == [
        "rate_2y_observations",
        "rate_10y_observations",
        "hy_oas_observations",
    ]
    assert [batch.metadata["series_id"] for batch in batches] == ["DGS2", "DGS10", "BAMLH0A0HYM2"]
    assert [batch.metadata["target_field"] for batch in batches] == ["rate_2y", "rate_10y", "hy_oas"]
    assert [batch.payload["series_id"] for batch in batches] == ["DGS2", "DGS10", "BAMLH0A0HYM2"]
    assert [batch.payload["target_field"] for batch in batches] == ["rate_2y", "rate_10y", "hy_oas"]
    assert all(batch.request_url == "https://api.stlouisfed.org/fred/series/observations" for batch in batches)
    assert all(batch.metadata["observation_start"] == "2026-02-16" for batch in batches)
    assert all(batch.metadata["observation_end"] == "2026-05-17" for batch in batches)
    assert [params["series_id"] for params in captured] == ["DGS2", "DGS10", "BAMLH0A0HYM2"]
    assert all(params["api_key"] == "fred" for params in captured)
    assert all(params["limit"] == 1000 and params["offset"] == 0 for params in captured)


def test_alpha_vantage_indicator_batches_fetch_configured_functions_with_metadata(monkeypatch) -> None:
    captured: list[dict[str, object]] = []
    closed = False

    class _Client:
        def __init__(self, config):
            self.config = config

        def fetch(self, function, symbol=None, **params):
            captured.append({"function": function, "symbol": symbol, **params})
            return {
                "name": function,
                "interval": params.get("interval", "monthly"),
                "unit": "percent",
                "data": [{"date": "2026-05-15", "value": "3.1"}],
            }

        def close(self):
            nonlocal closed
            closed = True

    monkeypatch.setattr(source_module, "AlphaVantageClient", _Client)
    config = _config(
        alpha_vantage_api_key="av",
        alpha_vantage_indicators=("CPI", "TREASURY_YIELD", "UNEMPLOYMENT"),
    )

    batches = source_module._alpha_vantage_indicator_batches(
        config,
        now=datetime(2026, 5, 17, 12, 0, tzinfo=timezone.utc),
    )

    assert [batch.source_name for batch in batches] == [constants.ALPHA_VANTAGE_INDICATOR_SOURCE] * 3
    assert [batch.dataset_name for batch in batches] == [
        "cpi_monthly",
        "treasury_yield_monthly_10year",
        "unemployment",
    ]
    assert [batch.metadata["function"] for batch in batches] == ["CPI", "TREASURY_YIELD", "UNEMPLOYMENT"]
    assert [batch.payload["target_field"] for batch in batches] == [
        "cpi",
        "treasury_yield_10year",
        "unemployment_rate",
    ]
    assert captured == [
        {"function": "CPI", "symbol": None, "interval": "monthly"},
        {"function": "TREASURY_YIELD", "symbol": None, "interval": "monthly", "maturity": "10year"},
        {"function": "UNEMPLOYMENT", "symbol": None},
    ]
    assert closed is True


def test_fred_macro_observation_batches_paginates_each_series_safely(monkeypatch) -> None:
    captured: list[tuple[str, int]] = []

    def _request_json(_client, _url, *, headers=None, params=None):
        del headers
        series_id = str(params["series_id"])
        offset = int(params["offset"])
        captured.append((series_id, offset))
        if series_id == "DGS2" and offset == 0:
            return {"count": 1001, "observations": [{"date": str(index), "value": "1"} for index in range(1000)]}
        return {"count": 1001 if series_id == "DGS2" else 1, "observations": [{"date": "tail", "value": "2"}]}

    monkeypatch.setattr(source_module, "_request_json", _request_json)

    batches = source_module._fred_macro_observation_batches(
        _config(fred_api_key="fred"),
        now=datetime(2026, 5, 17, 12, 0, tzinfo=timezone.utc),
    )

    assert captured == [("DGS2", 0), ("DGS2", 1000), ("DGS10", 0), ("BAMLH0A0HYM2", 0)]
    assert [batch.dataset_name for batch in batches] == [
        "rate_2y_observations",
        "rate_2y_observations_offset_1000",
        "rate_10y_observations",
        "hy_oas_observations",
    ]
    assert batches[1].metadata["offset"] == 1000


def test_fred_macro_observation_batches_uses_historical_backfill_window(monkeypatch) -> None:
    captured_windows: list[tuple[str, str]] = []

    def _request_json(_client, _url, *, headers=None, params=None):
        del headers
        captured_windows.append((str(params["observation_start"]), str(params["observation_end"])))
        return {"count": 0, "observations": []}

    monkeypatch.setattr(source_module, "_request_json", _request_json)
    config = _config(
        fred_api_key="fred",
        job_mode="historical_backfill",
        backfill_start_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
        backfill_end_at=datetime(2024, 3, 1, tzinfo=timezone.utc),
    )

    batches = source_module._fred_macro_observation_batches(
        config,
        now=datetime(2026, 5, 17, 12, 0, tzinfo=timezone.utc),
    )

    assert len(batches) == 3
    assert captured_windows == [("2024-01-01", "2024-03-01")] * 3


def test_headline_backfill_windows_split_large_ranges() -> None:
    config = _config(
        job_mode="historical_backfill",
        backfill_start_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
        backfill_end_at=datetime(2024, 2, 15, tzinfo=timezone.utc),
        backfill_window_days=31,
    )

    windows = source_module._query_windows(
        config,
        start=config.headline_window_start(now=datetime(2026, 5, 15, tzinfo=timezone.utc)),
        end=config.headline_window_end(now=datetime(2026, 5, 15, tzinfo=timezone.utc)),
    )

    assert windows == [
        (datetime(2024, 1, 1, tzinfo=timezone.utc), datetime(2024, 2, 1, tzinfo=timezone.utc)),
        (datetime(2024, 2, 1, tzinfo=timezone.utc), datetime(2024, 2, 15, tzinfo=timezone.utc)),
    ]
