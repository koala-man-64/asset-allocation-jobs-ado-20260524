from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd
import pytest

from tasks.quiver_data.config import QuiverDataConfig
from tasks.quiver_data import silver_quiver_data as silver
from tasks.quiver_data.transform import merge_normalized_frames, normalize_bronze_batch


def test_merge_normalized_frames_dedupes_by_source_hash() -> None:
    batch = {
        "source_dataset": "insiders_live",
        "dataset_family": "insider_trading",
        "rows": [{"Ticker": "AAPL", "Date": "2026-04-01T00:00:00Z", "uploaded": "2026-04-02T00:00:00Z"}],
    }
    frame = normalize_bronze_batch(batch)
    merged = merge_normalized_frames(frame, frame)

    assert len(merged) == 1
    assert merged.iloc[0]["symbol"] == "AAPL"


def test_normalize_bronze_batch_returns_empty_frame_for_invalid_rows() -> None:
    frame = normalize_bronze_batch({"source_dataset": "broken", "dataset_family": "lobbying", "rows": ["bad"]})
    assert isinstance(frame, pd.DataFrame)
    assert frame.empty


def test_silver_main_rewrites_existing_rows_when_processed_state_requires_reprocess(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = QuiverDataConfig(
        bronze_container="bronze",
        silver_container="silver",
        gold_container="gold",
        job_mode="incremental",
        ticker_batch_size=50,
        historical_batch_size=20,
        symbol_limit=500,
        page_size=100,
        max_pages_per_request=500,
        delta_overlap_days=7,
        bootstrap_lookback_days=30,
        min_event_date=None,
        sec13f_today_only=False,
        postgres_dsn=None,
    )
    bronze_client = object()
    silver_client = object()
    existing = pd.DataFrame(
        [
            {
                "dataset_family": "government_contracts",
                "source_dataset": "government_contracts_live",
                "symbol": "LMT",
                "bucket": "L",
                "vendor_event_time": None,
                "public_availability_time": None,
                "ingested_at": "2026-04-02T12:00:00Z",
                "source_hash": "same-hash",
            }
        ]
    )
    normalized = pd.DataFrame(
        [
            {
                "dataset_family": "government_contracts",
                "source_dataset": "government_contracts_live",
                "symbol": "LMT",
                "bucket": "L",
                "vendor_event_time": "2025-10-01T00:00:00+00:00",
                "public_availability_time": "2025-10-01T00:00:00+00:00",
                "ingested_at": "2026-04-02T12:00:00Z",
                "source_hash": "same-hash",
            }
        ]
    )
    writes: list[tuple[str, pd.DataFrame]] = []

    monkeypatch.setattr(silver.QuiverDataConfig, "from_env", staticmethod(lambda: config))
    monkeypatch.setattr(
        silver.mdc,
        "get_storage_client",
        lambda container: bronze_client if container == config.bronze_container else silver_client,
    )
    monkeypatch.setattr(silver, "load_watermarks", lambda key: {})
    monkeypatch.setattr(silver, "load_last_success", lambda key: datetime(2026, 4, 3, tzinfo=timezone.utc))
    monkeypatch.setattr(silver, "_candidate_blob_infos", lambda **kwargs: ([{"name": "blob1", "etag": "1"}], 0))
    monkeypatch.setattr(
        silver,
        "read_json_batches",
        lambda **kwargs: [
            {
                "__source_blob_name": "blob1",
                "source_dataset": "government_contracts_live",
                "dataset_family": "government_contracts",
                "rows": [{"Ticker": "LMT", "Qtr": "Q1", "Year": 2026, "Amount": "$12,500"}],
            }
        ],
    )
    monkeypatch.setattr(silver, "normalize_bronze_batch", lambda batch: normalized.copy())
    monkeypatch.setattr(silver, "processed_state_enabled", lambda: True)
    monkeypatch.setattr(silver.mdc, "common_storage_client", object(), raising=False)
    monkeypatch.setattr(silver, "load_processed_state", lambda domain: pd.DataFrame([{"entity_key": "quiver|L|government_contracts_live:government_contracts:L"}]))
    monkeypatch.setattr(silver, "build_processed_state_index", lambda frame: {"quiver|L|government_contracts_live:government_contracts:L": {"status": "ok"}})
    monkeypatch.setattr(silver, "should_process_entity", lambda current, prior, force_reprocess=False: (True, "processor_version"))
    monkeypatch.setattr(silver, "load_parquet_snapshot", lambda **kwargs: existing.copy())
    monkeypatch.setattr(
        silver,
        "write_parquet_snapshot",
        lambda *, client, path, frame: writes.append((path, frame.copy())),
    )
    monkeypatch.setattr(silver, "write_domain_artifact", lambda **kwargs: {})
    monkeypatch.setattr(silver, "save_processed_state", lambda domain, frame: None)
    monkeypatch.setattr(silver, "save_watermarks", lambda key, watermarks: None)
    monkeypatch.setattr(silver, "save_last_success", lambda key, when, metadata: None)
    monkeypatch.setattr(silver, "resolve_job_run_status", lambda failed_count, warning_count: ("success", 0))

    exit_code = silver.main()

    assert exit_code == 0
    assert len(writes) == 1
    written_path, written_frame = writes[0]
    assert written_path.endswith("/government_contracts/buckets/L")
    assert written_frame.iloc[0]["public_availability_time"] == "2025-10-01T00:00:00+00:00"
