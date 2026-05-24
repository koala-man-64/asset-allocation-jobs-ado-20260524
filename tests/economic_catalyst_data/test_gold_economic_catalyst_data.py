from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd

from tasks.economic_catalyst_data import constants
from tasks.economic_catalyst_data import gold_economic_catalyst_data as gold
from tasks.economic_catalyst_data.config import EconomicCatalystConfig


def _config() -> EconomicCatalystConfig:
    return EconomicCatalystConfig(
        bronze_container="bronze",
        silver_container="silver",
        gold_container="gold",
        structured_lookback_days=90,
        headline_lookback_days=14,
        future_schedule_days=180,
        general_poll_minutes=30,
        job_mode="incremental",
        backfill_start_at=None,
        backfill_end_at=None,
        backfill_window_days=31,
        enabled_sources=(),
        disabled_sources=(),
        source_cadence_minutes=dict(constants.DEFAULT_SOURCE_CADENCE_MINUTES),
        disable_dedupe=False,
        disable_cadence=False,
        fred_api_key="fred",
        alpha_vantage_api_key="av",
        alpha_vantage_circuit_failure_threshold=3,
        alpha_vantage_circuit_open_seconds=300.0,
        massive_api_key="massive",
        alpaca_key_id="alpaca-key",
        alpaca_secret_key="alpaca-secret",
        nasdaq_api_key="nasdaq",
        alpha_vantage_news_topics="economy_macro",
        alpha_vantage_indicators=constants.DEFAULT_ALPHA_VANTAGE_ECONOMIC_INDICATORS,
        fomc_schedule_urls=("https://example.com/fomc",),
        bls_ics_url="https://example.com/bls.ics",
        bea_schedule_url="https://example.com/bea",
        ecb_calendar_url="https://example.com/ecb",
        boe_calendar_url="https://example.com/boe",
        boj_schedule_url="https://example.com/boj",
        treasury_auctions_url="https://example.com/treasury.xml",
        nasdaq_table_configs=(),
        massive_base_url="https://api.massive.com",
        alpaca_news_base_url="https://data.alpaca.markets/v1beta1",
        http_timeout_seconds=30.0,
    )


def _macro_observation_row(
    *,
    as_of_date: str,
    series_id: str,
    field_name: str,
    value: float,
    realtime_end: str | None = None,
) -> dict[str, object]:
    return {
        "as_of_date": as_of_date,
        "series_id": series_id,
        "field_name": field_name,
        "value": value,
        "realtime_start": as_of_date,
        "realtime_end": realtime_end or as_of_date,
        "source_name": constants.FRED_MACRO_OBSERVATION_SOURCE,
        "source_updated_at": pd.Timestamp(f"{realtime_end or as_of_date}T18:00:00Z"),
        "ingested_at": pd.Timestamp(f"{realtime_end or as_of_date}T18:05:00Z"),
        "source_blob_name": f"economic-catalyst/runs/run-1/raw/fred_macro_observations/{field_name}.json",
        "bronze_content_hash": f"hash-{field_name}-{as_of_date}",
        "bronze_run_id": "run-1",
        "silver_run_id": "silver-run-1",
        "source_hash": f"source-hash-{field_name}-{as_of_date}-{value}",
        "raw_identifier": f"{series_id}:{as_of_date}",
    }


def _ready_macro_observations_frame() -> pd.DataFrame:
    rows: list[dict[str, object]] = []
    for offset, as_of_date in enumerate(pd.date_range("2026-04-01", periods=21, freq="D")):
        day = as_of_date.date().isoformat()
        rows.extend(
            [
                _macro_observation_row(
                    as_of_date=day,
                    series_id="DGS2",
                    field_name="rate_2y",
                    value=4.0 + offset,
                ),
                _macro_observation_row(
                    as_of_date=day,
                    series_id="DGS10",
                    field_name="rate_10y",
                    value=4.4 + offset,
                ),
                _macro_observation_row(
                    as_of_date=day,
                    series_id="BAMLH0A0HYM2",
                    field_name="hy_oas",
                    value=1.5 + offset,
                ),
            ]
        )
    return pd.DataFrame(rows, columns=list(constants.MACRO_OBSERVATION_COLUMNS))


def test_build_regime_macro_inputs_daily_derives_features_and_rates_event_flag() -> None:
    dates = pd.date_range("2026-04-01", periods=21, freq="D")
    rows: list[dict[str, object]] = []
    for offset, as_of_date in enumerate(dates):
        day = as_of_date.date().isoformat()
        rows.extend(
            [
                _macro_observation_row(
                    as_of_date=day,
                    series_id="DGS2",
                    field_name="rate_2y",
                    value=4.0 + offset,
                ),
                _macro_observation_row(
                    as_of_date=day,
                    series_id="DGS10",
                    field_name="rate_10y",
                    value=4.5 + offset,
                ),
                _macro_observation_row(
                    as_of_date=day,
                    series_id="BAMLH0A0HYM2",
                    field_name="hy_oas",
                    value=1.0 + offset,
                ),
            ]
        )
    rows.append(
        _macro_observation_row(
            as_of_date="2026-04-21",
            series_id="DGS10",
            field_name="rate_10y",
            value=31.25,
            realtime_end="2026-04-22",
        )
    )
    macro_observations = pd.DataFrame(rows, columns=list(constants.MACRO_OBSERVATION_COLUMNS))
    entity_daily = pd.DataFrame(
        [
            {
                "as_of_date": pd.Timestamp("2026-04-10").date(),
                "rates_event_count": 1,
                "policy_event_count": 0,
            },
            {
                "as_of_date": pd.Timestamp("2026-04-11").date(),
                "rates_event_count": 0,
                "policy_event_count": 1,
            },
        ]
    )
    computed_at = datetime(2026, 4, 22, 12, 0, tzinfo=timezone.utc)

    frame = gold.build_regime_macro_inputs_daily(
        macro_observations=macro_observations,
        entity_daily=entity_daily,
        computed_at=computed_at,
    )

    assert list(frame.columns) == list(constants.REGIME_MACRO_INPUT_COLUMNS)
    assert len(frame) == 21
    assert frame["hy_oas_z_20d"].notna().sum() == 2

    flagged = frame.loc[frame["as_of_date"] == pd.Timestamp("2026-04-10").date()].iloc[0]
    policy_flagged = frame.loc[frame["as_of_date"] == pd.Timestamp("2026-04-11").date()].iloc[0]
    quiet = frame.loc[frame["as_of_date"] == pd.Timestamp("2026-04-12").date()].iloc[0]
    latest_vintage = frame.loc[frame["as_of_date"] == pd.Timestamp("2026-04-21").date()].iloc[0]

    assert bool(flagged["rates_event_flag"]) is True
    assert bool(policy_flagged["rates_event_flag"]) is True
    assert bool(quiet["rates_event_flag"]) is False
    assert latest_vintage["rate_10y"] == 31.25
    assert latest_vintage["curve_2s10s"] == 31.25 - latest_vintage["rate_2y"]
    assert set(frame["computed_at"]) == {computed_at}

    coverage = gold.summarize_regime_macro_inputs(frame)
    assert coverage["status"] == "ready"
    assert coverage["rows"] == 21
    assert coverage["completeRows"] == 2
    assert coverage["dateMin"] == "2026-04-01"
    assert coverage["dateMax"] == "2026-04-21"
    assert coverage["ratesEventDays"] == 2
    assert coverage["nonNullRows"]["hy_oas_z_20d"] == 2


def test_gold_main_logs_input_output_and_postgres_skip(monkeypatch) -> None:
    silver_client = object()
    gold_client = object()
    logs: list[str] = []
    warnings: list[str] = []
    saved_success: dict[str, object] = {}

    frames = {
        "events": pd.DataFrame([{"event_id": "event-1", "effective_at": datetime(2026, 5, 13, tzinfo=timezone.utc)}]),
        "event_versions": pd.DataFrame([{"version_id": "version-1"}]),
        "headlines": pd.DataFrame([{"headline_id": "headline-1"}]),
        "headline_versions": pd.DataFrame([{"version_id": "headline-version-1"}]),
        "mentions": pd.DataFrame([{"mention_id": "mention-1"}]),
        "macro_observations": pd.DataFrame(
            [
                _macro_observation_row(
                    as_of_date="2026-05-13",
                    series_id="DGS2",
                    field_name="rate_2y",
                    value=4.25,
                )
            ],
            columns=list(constants.MACRO_OBSERVATION_COLUMNS),
        ),
    }

    def _load_snapshot(*, client, path, columns):
        del client, columns
        table_name = str(path).rsplit("/", 1)[-1].replace(".parquet", "")
        return frames[table_name]

    monkeypatch.delenv("POSTGRES_DSN", raising=False)
    monkeypatch.setattr(gold.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(gold.mdc, "write_line", lambda message: logs.append(str(message)))
    monkeypatch.setattr(gold.mdc, "write_warning", lambda message: warnings.append(str(message)))
    monkeypatch.setattr(
        gold.mdc, "get_storage_client", lambda container: silver_client if container == "silver" else gold_client
    )
    monkeypatch.setattr(gold.EconomicCatalystConfig, "from_env", staticmethod(_config))
    monkeypatch.setattr(gold, "load_parquet_snapshot", _load_snapshot)
    monkeypatch.setattr(gold, "build_entity_daily", lambda **_kwargs: pd.DataFrame([{"as_of_date": "2026-05-13"}]))
    monkeypatch.setattr(gold, "write_parquet_snapshot", lambda **_kwargs: None)
    monkeypatch.setattr(gold, "write_domain_artifact", lambda **_kwargs: None)
    monkeypatch.setattr(
        gold,
        "save_last_success",
        lambda key, when=None, metadata=None: saved_success.update({"key": key, "metadata": dict(metadata or {})}),
    )

    assert gold.main() == 1
    assert saved_success == {}
    assert any("gold_economic_catalyst_inputs" in message and "events=1" in message for message in logs)
    assert any(
        "gold_economic_catalyst_regime_macro_coverage" in message
        and "status=partial" in message
        and "complete_rows=0" in message
        for message in logs
    )
    assert any(
        "gold_economic_catalyst_regime_macro_readiness" in message
        and "ready=false" in message
        and "reason=no_complete_rows" in message
        for message in logs
    )
    assert any("gold_economic_catalyst_outputs" in message and "entity_daily=1" in message for message in logs)
    assert any(
        "gold_economic_catalyst_outputs" in message and "regime_macro_inputs_daily=1" in message
        for message in logs
    )
    assert any("gold_economic_catalyst_postgres_apply status=skipped" in message for message in warnings)


def test_gold_main_applies_postgres_and_source_state_for_regime_macro_inputs(monkeypatch) -> None:
    silver_client = object()
    gold_client = object()
    applied: dict[str, object] = {}
    source_states: list[dict[str, object]] = []
    written_paths: list[str] = []
    domain_tables: dict[str, pd.DataFrame] = {}
    domain_metadata: dict[str, object] = {}

    frames = {
        "events": pd.DataFrame([{"event_id": "event-1", "effective_at": datetime(2026, 5, 13, tzinfo=timezone.utc)}]),
        "event_versions": pd.DataFrame([{"version_id": "version-1"}]),
        "headlines": pd.DataFrame([{"headline_id": "headline-1"}]),
        "headline_versions": pd.DataFrame([{"version_id": "headline-version-1"}]),
        "mentions": pd.DataFrame([{"mention_id": "mention-1"}]),
        "macro_observations": _ready_macro_observations_frame(),
    }

    def _load_snapshot(*, client, path, columns):
        del client, columns
        table_name = str(path).rsplit("/", 1)[-1].replace(".parquet", "")
        return frames[table_name]

    def _replace_postgres_tables(dsn, **kwargs):
        applied["dsn"] = dsn
        applied.update(kwargs)

    def _upsert_source_state(dsn, **kwargs):
        source_states.append({"dsn": dsn, **kwargs})

    monkeypatch.setenv("POSTGRES_DSN", "postgresql://test")
    monkeypatch.setenv("GOLD_ECONOMIC_CATALYST_REGIME_MAX_STALENESS_DAYS", "60")
    monkeypatch.setattr(gold.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(gold.mdc, "write_line", lambda _message: None)
    monkeypatch.setattr(
        gold.mdc, "get_storage_client", lambda container: silver_client if container == "silver" else gold_client
    )
    monkeypatch.setattr(gold.EconomicCatalystConfig, "from_env", staticmethod(_config))
    monkeypatch.setattr(gold, "load_parquet_snapshot", _load_snapshot)
    monkeypatch.setattr(
        gold,
        "build_entity_daily",
        lambda **_kwargs: pd.DataFrame(
            [
                {
                    "as_of_date": pd.Timestamp("2026-04-20").date(),
                    "rates_event_count": 1,
                    "policy_event_count": 0,
                }
            ]
        ),
    )
    monkeypatch.setattr(
        gold,
        "write_parquet_snapshot",
        lambda *, client, path, frame: written_paths.append(str(path)),
    )
    monkeypatch.setattr(
        gold,
        "write_domain_artifact",
        lambda *, client, layer, job_name, run_id, tables, extra_metadata=None, **_kwargs: (
            domain_tables.update(tables),
            domain_metadata.update(extra_metadata or {}),
        ),
    )
    monkeypatch.setattr(gold, "replace_postgres_tables", _replace_postgres_tables)
    monkeypatch.setattr(gold, "upsert_source_state", _upsert_source_state)
    monkeypatch.setattr(gold, "save_last_success", lambda *_args, **_kwargs: None)

    assert gold.main() == 0

    regime_frame = applied["regime_macro_inputs_daily"]
    assert applied["dsn"] == "postgresql://test"
    assert isinstance(regime_frame, pd.DataFrame)
    assert len(regime_frame) == 21
    assert bool(regime_frame.loc[regime_frame["as_of_date"] == pd.Timestamp("2026-04-20").date()].iloc[0]["rates_event_flag"]) is True
    assert "economic-catalyst/regime_macro_inputs_daily.parquet" in written_paths
    assert "regime_macro_inputs_daily" in domain_tables
    assert domain_metadata["regimeMacroCoverage"]["status"] == "ready"
    assert domain_metadata["regimeMacroReadiness"]["ready"] is True
    assert domain_metadata["regimeMacroCoverage"]["rows"] == 21

    state_by_dataset = {str(item["dataset_name"]): item for item in source_states}
    assert state_by_dataset["regime_macro_inputs_daily"]["metadata"]["rowCount"] == 21
    assert state_by_dataset["regime_macro_inputs_daily"]["metadata"]["applyStatus"] == "applied"
    assert state_by_dataset["regime_macro_inputs_daily"]["metadata"]["readinessReady"] is True
    assert state_by_dataset["macro_observations"]["metadata"]["rowCount"] == 63


def test_gold_main_skips_regime_macro_postgres_apply_when_readiness_is_blocked(monkeypatch) -> None:
    silver_client = object()
    gold_client = object()
    applied: dict[str, object] = {}
    source_states: list[dict[str, object]] = []

    frames = {
        "events": pd.DataFrame([{"event_id": "event-1", "effective_at": datetime(2026, 5, 13, tzinfo=timezone.utc)}]),
        "event_versions": pd.DataFrame([{"version_id": "version-1"}]),
        "headlines": pd.DataFrame([{"headline_id": "headline-1"}]),
        "headline_versions": pd.DataFrame([{"version_id": "headline-version-1"}]),
        "mentions": pd.DataFrame([{"mention_id": "mention-1"}]),
        "macro_observations": pd.DataFrame(
            [
                _macro_observation_row(
                    as_of_date="2026-05-13",
                    series_id="DGS2",
                    field_name="rate_2y",
                    value=4.25,
                )
            ],
            columns=list(constants.MACRO_OBSERVATION_COLUMNS),
        ),
    }

    def _load_snapshot(*, client, path, columns):
        del client, columns
        table_name = str(path).rsplit("/", 1)[-1].replace(".parquet", "")
        return frames[table_name]

    def _replace_postgres_tables(dsn, **kwargs):
        applied["dsn"] = dsn
        applied.update(kwargs)

    def _upsert_source_state(dsn, **kwargs):
        source_states.append({"dsn": dsn, **kwargs})

    monkeypatch.setenv("POSTGRES_DSN", "postgresql://test")
    monkeypatch.setenv("GOLD_ECONOMIC_CATALYST_REGIME_MAX_STALENESS_DAYS", "60")
    monkeypatch.setattr(gold.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(gold.mdc, "write_line", lambda _message: None)
    monkeypatch.setattr(gold.mdc, "write_warning", lambda _message: None)
    monkeypatch.setattr(gold.mdc, "write_error", lambda _message: None)
    monkeypatch.setattr(
        gold.mdc, "get_storage_client", lambda container: silver_client if container == "silver" else gold_client
    )
    monkeypatch.setattr(gold.EconomicCatalystConfig, "from_env", staticmethod(_config))
    monkeypatch.setattr(gold, "load_parquet_snapshot", _load_snapshot)
    monkeypatch.setattr(gold, "build_entity_daily", lambda **_kwargs: pd.DataFrame([{"as_of_date": "2026-05-13"}]))
    monkeypatch.setattr(gold, "write_parquet_snapshot", lambda **_kwargs: None)
    monkeypatch.setattr(gold, "write_domain_artifact", lambda **_kwargs: None)
    monkeypatch.setattr(gold, "replace_postgres_tables", _replace_postgres_tables)
    monkeypatch.setattr(gold, "upsert_source_state", _upsert_source_state)
    monkeypatch.setattr(gold, "save_last_success", lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("save_last_success should not run when readiness is blocked")))

    assert gold.main() == 1
    assert applied["dsn"] == "postgresql://test"
    assert "apply_tables" in applied
    assert "gold.regime_macro_inputs_daily" not in applied["apply_tables"]
    state_by_dataset = {str(item["dataset_name"]): item for item in source_states}
    assert state_by_dataset["regime_macro_inputs_daily"]["metadata"]["applyStatus"] == "skipped_blocked"
    assert state_by_dataset["regime_macro_inputs_daily"]["metadata"]["readinessReady"] is False
