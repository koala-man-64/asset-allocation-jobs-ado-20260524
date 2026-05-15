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

    assert gold.main() == 0
    assert saved_success["key"] == "gold_economic_catalyst_data"
    assert any("gold_economic_catalyst_inputs" in message and "events=1" in message for message in logs)
    assert any("gold_economic_catalyst_outputs" in message and "entity_daily=1" in message for message in logs)
    assert any("gold_economic_catalyst_postgres_apply status=skipped" in message for message in warnings)
