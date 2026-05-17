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
    monkeypatch.setattr(gold, "write_parquet_snapshot", lambda *, client, path, frame: written_paths.append(path))
    monkeypatch.setattr(gold, "write_domain_artifact", lambda **_kwargs: {})
    monkeypatch.setattr(gold, "save_last_success", lambda *args, **kwargs: None)

    assert gold.main() == 0
    assert "government_contracts" in loaded_families
    assert "government_contracts_all" not in loaded_families
    assert any(path.startswith("quiver/government_contracts_daily/") for path in written_paths)
