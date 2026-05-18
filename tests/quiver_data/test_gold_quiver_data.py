from __future__ import annotations

import pandas as pd
import pytest

from tasks.quiver_data import gold_quiver_data as gold
from tasks.quiver_data.config import QuiverDataConfig
from tasks.quiver_data.transform import (
    build_government_contract_features,
    build_institutional_holding_change_features,
)


def test_institutional_holding_change_features_capture_breadth_and_normalized_change() -> None:
    frame = pd.DataFrame(
        [
            {
                "symbol": "NVDA",
                "public_availability_time": "2026-04-01T00:00:00Z",
                "change_pct": 0.25,
                "held_normalized": 10.0,
            },
            {
                "symbol": "NVDA",
                "public_availability_time": "2026-04-02T00:00:00Z",
                "change_pct": -0.10,
                "held_normalized": 8.0,
            },
        ]
    )
    features = build_institutional_holding_change_features(frame)

    assert "breadth_30d" in features.columns
    assert "held_normalized_30d" in features.columns


def test_government_contract_features_do_not_emit_forward_looking_columns() -> None:
    frame = pd.DataFrame(
        [
            {
                "symbol": "PLTR",
                "public_availability_time": "2026-04-01T00:00:00Z",
                "amount_numeric": 10_000_000.0,
                "spy_change": 0.2,
            }
        ]
    )
    features = build_government_contract_features(frame)

    assert "spy_change" not in features.columns


def test_gold_main_reads_government_contracts_without_all_family(monkeypatch: pytest.MonkeyPatch) -> None:
    loaded_families: list[str] = []
    written_paths: list[str] = []

    def fake_load_feature_source(*, client, dataset_family: str) -> pd.DataFrame:
        del client
        loaded_families.append(dataset_family)
        if dataset_family == "government_contracts":
            return pd.DataFrame(
                [
                    {
                        "symbol": "PLTR",
                        "public_availability_time": "2026-04-01T00:00:00Z",
                        "amount_numeric": 10_000_000.0,
                    }
                ]
            )
        return pd.DataFrame()

    monkeypatch.setattr(gold.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(gold.mdc, "get_storage_client", lambda _container: object())
    monkeypatch.setattr(
        gold.QuiverDataConfig,
        "from_env",
        staticmethod(
            lambda: QuiverDataConfig(
                bronze_container="bronze",
                silver_container="silver",
                gold_container="gold",
                job_mode="incremental",
                ticker_batch_size=2,
                historical_batch_size=1,
                symbol_limit=500,
                page_size=100,
                max_pages_per_request=500,
                delta_overlap_days=7,
                bootstrap_lookback_days=30,
                min_event_date=None,
                sec13f_today_only=False,
                postgres_dsn=None,
            )
        ),
    )
    monkeypatch.setattr(gold, "_load_feature_source", fake_load_feature_source)
    monkeypatch.setattr(gold, "load_parquet_snapshot", lambda **_kwargs: pd.DataFrame())
    monkeypatch.setattr(gold, "write_parquet_snapshot", lambda *, client, path, frame: written_paths.append(path))
    monkeypatch.setattr(gold, "write_domain_artifact", lambda **_kwargs: {})
    monkeypatch.setattr(gold, "save_last_success", lambda *args, **kwargs: None)

    assert gold.main() == 0
    assert "government_contracts" in loaded_families
    assert "government_contracts_all" not in loaded_families
    assert any(path.startswith("quiver/government_contracts_daily/") for path in written_paths)


def test_gold_main_writes_new_supported_datasets_and_reports_blocked_congress_holdings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    written_paths: list[str] = []
    artifact_payload: dict[str, object] = {}
    saved_metadata: dict[str, object] = {}
    warnings: list[str] = []

    def fake_load_feature_source(*, client, dataset_family: str) -> pd.DataFrame:
        del client
        if dataset_family == "wall_street_bets":
            return pd.DataFrame(
                [
                    {
                        "symbol": "TSLA",
                        "public_availability_time": "2026-04-01T00:00:00Z",
                        "mentions": 12,
                    }
                ]
            )
        if dataset_family == "patents":
            return pd.DataFrame(
                [
                    {
                        "symbol": "IBM",
                        "public_availability_time": "2026-04-02T00:00:00Z",
                    }
                ]
            )
        if dataset_family == "congress_holdings":
            return pd.DataFrame(
                [
                    {
                        "Politician": "Test User",
                        "Holdings": "AAPL",
                        "Type": "Stock",
                    }
                ]
            )
        return pd.DataFrame()

    monkeypatch.setattr(gold.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(gold.mdc, "get_storage_client", lambda _container: object())
    monkeypatch.setattr(gold.mdc, "write_warning", lambda message: warnings.append(str(message)))
    monkeypatch.setattr(
        gold.QuiverDataConfig,
        "from_env",
        staticmethod(
            lambda: QuiverDataConfig(
                bronze_container="bronze",
                silver_container="silver",
                gold_container="gold",
                job_mode="incremental",
                ticker_batch_size=2,
                historical_batch_size=1,
                symbol_limit=500,
                page_size=100,
                max_pages_per_request=500,
                delta_overlap_days=7,
                bootstrap_lookback_days=30,
                min_event_date=None,
                sec13f_today_only=False,
                postgres_dsn=None,
            )
        ),
    )
    monkeypatch.setattr(gold, "_load_feature_source", fake_load_feature_source)
    monkeypatch.setattr(gold, "load_parquet_snapshot", lambda **_kwargs: pd.DataFrame())
    monkeypatch.setattr(gold, "write_parquet_snapshot", lambda *, client, path, frame: written_paths.append(path))
    monkeypatch.setattr(gold, "write_domain_artifact", lambda **kwargs: artifact_payload.update(kwargs))
    monkeypatch.setattr(gold, "save_last_success", lambda _key, *, when, metadata: saved_metadata.update(metadata))

    assert gold.main() == 0
    assert any(path.startswith("quiver/wall_street_bets_daily/") for path in written_paths)
    assert any(path.startswith("quiver/patents_daily/") for path in written_paths)
    assert all("congress_holdings_daily" not in path for path in written_paths)
    assert "congress_holdings" in artifact_payload["extra_metadata"]["blockedFeatureDatasets"]
    assert any("congress_holdings" in message for message in warnings)
    assert "congress_holdings" in saved_metadata["blocked_feature_datasets"]


def test_gold_main_syncs_supported_quiver_buckets_to_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    sync_calls: list[dict[str, object]] = []
    validated_domains: list[str] = []

    def fake_load_feature_source(*, client, dataset_family: str) -> pd.DataFrame:
        del client
        if dataset_family == "wall_street_bets":
            return pd.DataFrame(
                [
                    {
                        "symbol": "TSLA",
                        "public_availability_time": "2026-04-01T00:00:00Z",
                        "ingested_at": "2026-04-01T01:00:00Z",
                        "mentions": 5,
                    }
                ]
            )
        return pd.DataFrame()

    monkeypatch.setattr(gold.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(gold.mdc, "get_storage_client", lambda _container: object())
    monkeypatch.setattr(
        gold.QuiverDataConfig,
        "from_env",
        staticmethod(
            lambda: QuiverDataConfig(
                bronze_container="bronze",
                silver_container="silver",
                gold_container="gold",
                job_mode="incremental",
                ticker_batch_size=2,
                historical_batch_size=1,
                symbol_limit=500,
                page_size=100,
                max_pages_per_request=500,
                delta_overlap_days=7,
                bootstrap_lookback_days=30,
                min_event_date=None,
                sec13f_today_only=False,
                postgres_dsn="postgresql://test",
            )
        ),
    )
    monkeypatch.setattr(gold, "_load_feature_source", fake_load_feature_source)
    monkeypatch.setattr(gold, "load_parquet_snapshot", lambda **_kwargs: pd.DataFrame())
    monkeypatch.setattr(gold, "write_parquet_snapshot", lambda **_kwargs: None)
    monkeypatch.setattr(gold, "write_domain_artifact", lambda **_kwargs: {})
    monkeypatch.setattr(gold, "save_last_success", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        gold,
        "validate_sync_target_schema",
        lambda dsn, *, domain, remediation_hint=None: validated_domains.append(domain),
    )
    monkeypatch.setattr(
        gold,
        "sync_gold_bucket",
        lambda **kwargs: sync_calls.append(kwargs)
        or type(
            "SyncResult",
            (),
            {
                "status": "ok",
                "domain": kwargs["domain"],
                "bucket": kwargs["bucket"],
                "row_count": len(kwargs["frame"]),
                "symbol_count": len(kwargs["scope_symbols"]),
                "scope_symbol_count": len(kwargs["scope_symbols"]),
                "source_commit": kwargs["source_commit"],
                "min_key": None,
                "max_key": None,
                "error": None,
            },
        )(),
    )

    assert gold.main() == 0
    assert "quiver-wall-street-bets" in validated_domains
    assert "quiver-congress-holdings" in validated_domains
    assert len(sync_calls) == 1
    assert sync_calls[0]["domain"] == "quiver-wall-street-bets"
    assert sync_calls[0]["bucket"] == "T"
    assert sync_calls[0]["scope_symbols"] == ["TSLA"]
