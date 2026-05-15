from __future__ import annotations

import json
from datetime import datetime, timezone

import pandas as pd
import pytest

from tasks.economic_catalyst_data import constants
from tasks.economic_catalyst_data import silver_economic_catalyst_data as silver
from tasks.economic_catalyst_data import storage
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


class _FakeBronzeClient:
    def __init__(self, blobs: list[dict[str, object]]) -> None:
        self._blobs = blobs

    def list_blob_infos(self, name_starts_with: str | None = None) -> list[dict[str, object]]:
        prefix = str(name_starts_with or "").strip("/")
        return [dict(blob) for blob in self._blobs if not prefix or str(blob.get("name") or "").startswith(prefix)]


def test_silver_economic_catalyst_imports_streaming_storage_reader() -> None:
    assert silver.iter_json_batches is storage.iter_json_batches


def test_missing_checkpoint_bootstraps_from_latest_manifest(monkeypatch) -> None:
    old_manifest = "economic-catalyst/runs/old/manifest.json"
    new_manifest = "economic-catalyst/runs/new/manifest.json"
    old_raw = "economic-catalyst/runs/old/raw/fred_releases/release_dates.json"
    new_raw = "economic-catalyst/runs/new/raw/fred_releases/release_dates.json"
    blobs = [
        {"name": old_raw, "size": 10, "last_modified": datetime(2026, 5, 8, tzinfo=timezone.utc)},
        {"name": new_raw, "size": 20, "last_modified": datetime(2026, 5, 9, tzinfo=timezone.utc)},
        {"name": old_manifest, "last_modified": datetime(2026, 5, 8, 0, 1, tzinfo=timezone.utc)},
        {"name": new_manifest, "last_modified": datetime(2026, 5, 9, 0, 1, tzinfo=timezone.utc)},
    ]

    def _read(path, *, client=None, **_kwargs):
        del client
        payload = {"batchPaths": [new_raw]} if path == new_manifest else {"batchPaths": [old_raw]}
        return json.dumps(payload).encode("utf-8")

    monkeypatch.setattr(silver.mdc, "read_raw_bytes", _read)

    candidates, skipped, mode = silver._candidate_blob_infos(
        client=_FakeBronzeClient(blobs),
        watermarks={},
        last_success=None,
    )

    assert [item["name"] for item in candidates] == [new_raw]
    assert skipped == 1
    assert mode == f"latest_manifest:{new_manifest}"


def test_missing_checkpoint_bootstraps_from_manifest_batches_shape(monkeypatch) -> None:
    manifest_path = "economic-catalyst/runs/new/manifest.json"
    raw_path = "economic-catalyst/runs/new/raw/fred_releases/release_dates.json"
    blobs = [
        {"name": raw_path, "size": 20, "last_modified": datetime(2026, 5, 9, tzinfo=timezone.utc)},
        {"name": manifest_path, "last_modified": datetime(2026, 5, 9, 0, 1, tzinfo=timezone.utc)},
    ]

    def _read(path, *, client=None, **_kwargs):
        del client
        assert path == manifest_path
        payload = {
            "batches": [
                {
                    "source": "fred_releases",
                    "dataset": "release_dates",
                    "contentHash": "abc123",
                    "changed": True,
                    "canonicalPath": raw_path,
                }
            ]
        }
        return json.dumps(payload).encode("utf-8")

    monkeypatch.setattr(silver.mdc, "read_raw_bytes", _read)

    candidates, skipped, mode = silver._candidate_blob_infos(
        client=_FakeBronzeClient(blobs),
        watermarks={},
        last_success=None,
    )

    assert [item["name"] for item in candidates] == [raw_path]
    assert skipped == 0
    assert mode == f"latest_manifest:{manifest_path}"


def test_candidate_limits_fail_fast_without_force_rebuild(monkeypatch) -> None:
    monkeypatch.setenv("SILVER_ECONOMIC_CATALYST_MAX_CANDIDATE_BLOBS", "1")
    monkeypatch.setenv("SILVER_ECONOMIC_CATALYST_MAX_CANDIDATE_BYTES", "10")

    with pytest.raises(RuntimeError, match="silver_economic_catalyst_candidate_limit_exceeded") as exc_info:
        silver._enforce_candidate_limits(
            candidate_blobs=[
                {"name": "economic-catalyst/runs/new/raw/fred_releases/one.json", "size": 8},
                {"name": "economic-catalyst/runs/new/raw/massive_news/two.json", "size": 8},
            ],
            force_full_rebuild=False,
        )

    message = str(exc_info.value)
    assert "candidate_sources=fred_releases=1,massive_news=1" in message

    total_bytes, max_blobs, max_bytes = silver._enforce_candidate_limits(
        candidate_blobs=[
            {"name": "one.json", "size": 8},
            {"name": "two.json", "size": 8},
        ],
        force_full_rebuild=True,
    )
    assert (total_bytes, max_blobs, max_bytes) == (16, 1, 10)


def test_force_full_rebuild_selects_all_raw_blobs(monkeypatch) -> None:
    blobs = [
        {"name": "economic-catalyst/runs/new/raw/fred_releases/one.json", "size": 8},
        {"name": "economic-catalyst/runs/new/raw/massive_news/two.json", "size": 8},
        {"name": "economic-catalyst/runs/new/manifest.json", "size": 2},
    ]

    candidates, skipped, mode = silver._candidate_blob_infos(
        client=_FakeBronzeClient(blobs),
        watermarks={},
        last_success=None,
        force_full_rebuild=True,
    )

    assert [blob["name"] for blob in candidates] == [
        "economic-catalyst/runs/new/raw/fred_releases/one.json",
        "economic-catalyst/runs/new/raw/massive_news/two.json",
    ]
    assert skipped == 0
    assert mode == "force_full_rebuild"


def test_candidate_source_counts_group_by_bronze_raw_source() -> None:
    blobs = [
        {"name": "economic-catalyst/runs/run-1/raw/fred_releases/release_dates.json", "size": 10},
        {"name": "economic-catalyst/runs/run-1/raw/fred_releases/release_dates_2.json", "size": 20},
        {"name": "economic-catalyst/runs/run-1/raw/nasdaq_tables/macro.json", "size": 30},
    ]

    assert silver._candidate_source_counts(blobs) == {"fred_releases": 2, "nasdaq_tables": 1}
    assert silver._candidate_source_bytes(blobs) == {"fred_releases": 30, "nasdaq_tables": 30}


def test_select_run_candidate_blobs_orders_by_source_priority_and_bounds() -> None:
    blobs = [
        {
            "name": "economic-catalyst/runs/run-1/raw/alpha_vantage_news/news.json",
            "size": 10,
            "last_modified": datetime(2026, 5, 1, tzinfo=timezone.utc),
        },
        {
            "name": "economic-catalyst/runs/run-2/raw/nasdaq_tables/macro.json",
            "size": 10,
            "last_modified": datetime(2026, 5, 2, tzinfo=timezone.utc),
        },
        {
            "name": "economic-catalyst/runs/run-3/raw/fred_releases/release_dates.json",
            "size": 10,
            "last_modified": datetime(2026, 5, 3, tzinfo=timezone.utc),
        },
    ]

    selected, remaining, selected_bytes = silver._select_run_candidate_blobs(
        blobs,
        max_blobs_per_run=2,
        max_bytes_per_run=100,
    )

    assert [item["name"] for item in selected] == [
        "economic-catalyst/runs/run-3/raw/fred_releases/release_dates.json",
        "economic-catalyst/runs/run-2/raw/nasdaq_tables/macro.json",
    ]
    assert remaining == 1
    assert selected_bytes == 20


def test_iter_json_batches_yields_valid_payloads_and_logs_failures(monkeypatch) -> None:
    errors: list[str] = []

    def _read(path, *, client=None, **_kwargs):
        del client
        if path == "bad.json":
            raise ValueError("invalid json")
        return b'{"source_name": "fred_releases", "dataset_name": "release_dates"}'

    monkeypatch.setattr(storage.mdc, "read_raw_bytes", _read)
    monkeypatch.setattr(storage.mdc, "write_error", lambda message: errors.append(str(message)))

    iterator = storage.iter_json_batches(
        client=object(),
        blob_infos=[{"name": "good.json"}, {"name": "bad.json"}],
    )

    assert not isinstance(iterator, list)
    batches = list(iterator)
    assert len(batches) == 1
    assert batches[0]["__source_blob_name"] == "good.json"
    assert any("bad.json" in message for message in errors)


def test_main_watermarks_only_successfully_read_payloads(monkeypatch) -> None:
    bronze_client = object()
    silver_client = object()
    candidate_blobs = [
        {
            "name": "economic-catalyst/runs/new/raw/fred_releases/ok.json",
            "etag": "ok",
            "last_modified": "2026-05-09T00:00:00Z",
        },
        {
            "name": "economic-catalyst/runs/new/raw/fred_releases/bad.json",
            "etag": "bad",
            "last_modified": "2026-05-09T00:01:00Z",
        },
    ]
    saved_watermarks: dict[str, object] = {}
    saved_success: dict[str, object] = {}
    artifact_metadata: dict[str, object] = {}

    monkeypatch.setattr(silver.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(silver.mdc, "write_line", lambda _message: None)
    monkeypatch.setattr(silver.EconomicCatalystConfig, "from_env", staticmethod(_config))
    monkeypatch.setattr(
        silver.mdc,
        "get_storage_client",
        lambda container: bronze_client if container == "bronze" else silver_client,
    )
    monkeypatch.setattr(silver, "load_watermarks", lambda _key: {"preexisting": {"etag": "keep"}})
    monkeypatch.setattr(silver, "load_last_success", lambda _key: datetime(2026, 5, 8, tzinfo=timezone.utc))
    monkeypatch.setattr(
        silver,
        "_candidate_blob_infos",
        lambda **_kwargs: (list(candidate_blobs), 0, "watermark"),
    )
    monkeypatch.setattr(silver, "processed_state_enabled", lambda: False)

    def _iter_json(*, client, blob_infos):
        del client
        for blob in blob_infos:
            if str(blob["name"]).endswith("ok.json"):
                yield {
                    "__source_blob_name": blob["name"],
                    "source_name": "fred_releases",
                    "dataset_name": "release_dates",
                    "payload": {"release_dates": []},
                }

    monkeypatch.setattr(silver, "iter_json_batches", _iter_json)
    monkeypatch.setattr(
        silver,
        "load_parquet_snapshot",
        lambda *, client, path, columns: pd.DataFrame(columns=list(columns)),
    )
    monkeypatch.setattr(
        silver,
        "parse_raw_batches_to_source_frames",
        lambda batches: (
            pd.DataFrame([{"source_record_id": "event-1"}]),
            pd.DataFrame(columns=["source_record_id"]),
            pd.DataFrame(columns=["source_name"]),
        ),
    )
    monkeypatch.setattr(
        silver,
        "dedupe_source_frames",
        lambda **kwargs: (
            kwargs["new_source_events"],
            kwargs["new_source_headlines"],
            kwargs["new_quarantine"],
        ),
    )
    monkeypatch.setattr(
        silver,
        "canonicalize_source_state",
        lambda **_kwargs: {
            "events": pd.DataFrame([{"event_id": "event-1"}]),
            "event_versions": pd.DataFrame(),
            "headlines": pd.DataFrame(),
            "headline_versions": pd.DataFrame(),
            "mentions": pd.DataFrame(),
            "quarantine": pd.DataFrame(),
        },
    )
    monkeypatch.setattr(silver, "write_parquet_snapshot", lambda **_kwargs: None)
    monkeypatch.setattr(
        silver,
        "write_domain_artifact",
        lambda **kwargs: artifact_metadata.update(kwargs["extra_metadata"]) or {},
    )
    monkeypatch.setattr(
        silver,
        "save_watermarks",
        lambda key, items: saved_watermarks.update({"key": key, "items": dict(items)}),
    )
    monkeypatch.setattr(
        silver,
        "save_last_success",
        lambda key, when=None, metadata=None: saved_success.update({"key": key, "metadata": dict(metadata or {})}),
    )

    assert silver.main() == 0
    assert saved_watermarks["key"] == "economic_catalyst_bronze_raw"
    assert "economic-catalyst/runs/new/raw/fred_releases/ok.json" in saved_watermarks["items"]
    assert "economic-catalyst/runs/new/raw/fred_releases/bad.json" not in saved_watermarks["items"]
    assert saved_success["metadata"]["parsed_blob_count"] == 1
    assert saved_success["metadata"]["candidate_blob_count"] == 2
    assert artifact_metadata["parsedBlobCount"] == 1


def test_main_processes_only_per_run_bound_and_leaves_backlog(monkeypatch) -> None:
    bronze_client = object()
    silver_client = object()
    candidate_blobs = [
        {
            "name": "economic-catalyst/runs/new/raw/alpha_vantage_news/news.json",
            "etag": "alpha",
            "last_modified": datetime(2026, 5, 9, 0, 0, tzinfo=timezone.utc),
            "size": 8,
        },
        {
            "name": "economic-catalyst/runs/new/raw/nasdaq_tables/macro.json",
            "etag": "nasdaq",
            "last_modified": datetime(2026, 5, 9, 0, 1, tzinfo=timezone.utc),
            "size": 8,
        },
        {
            "name": "economic-catalyst/runs/new/raw/fred_releases/release_dates.json",
            "etag": "fred",
            "last_modified": datetime(2026, 5, 9, 0, 2, tzinfo=timezone.utc),
            "size": 8,
        },
    ]
    read_blob_names: list[str] = []
    saved_success: list[dict[str, object]] = []
    artifact_metadata: dict[str, object] = {}

    monkeypatch.setenv("SILVER_ECONOMIC_CATALYST_MAX_BLOBS_PER_RUN", "1")
    monkeypatch.setattr(silver.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(silver.mdc, "write_line", lambda _message: None)
    monkeypatch.setattr(silver.EconomicCatalystConfig, "from_env", staticmethod(_config))
    monkeypatch.setattr(
        silver.mdc,
        "get_storage_client",
        lambda container: bronze_client if container == "bronze" else silver_client,
    )
    monkeypatch.setattr(silver, "load_watermarks", lambda _key: {})
    monkeypatch.setattr(silver, "load_last_success", lambda _key: datetime(2026, 5, 8, tzinfo=timezone.utc))
    monkeypatch.setattr(
        silver,
        "_candidate_blob_infos",
        lambda **_kwargs: (list(candidate_blobs), 0, "watermark"),
    )
    monkeypatch.setattr(silver, "processed_state_enabled", lambda: False)

    def _iter_json(*, client, blob_infos):
        del client
        for blob in blob_infos:
            read_blob_names.append(str(blob["name"]))
            yield {
                "__source_blob_name": blob["name"],
                "source_name": "fred_releases",
                "dataset_name": "release_dates",
                "payload": {"release_dates": []},
            }

    monkeypatch.setattr(silver, "iter_json_batches", _iter_json)
    monkeypatch.setattr(
        silver,
        "load_parquet_snapshot",
        lambda *, client, path, columns: pd.DataFrame(columns=list(columns)),
    )
    monkeypatch.setattr(
        silver,
        "parse_raw_batches_to_source_frames",
        lambda batches: (
            pd.DataFrame([{"source_record_id": "event-1"}]),
            pd.DataFrame(columns=["source_record_id"]),
            pd.DataFrame(columns=["source_name"]),
        ),
    )
    monkeypatch.setattr(
        silver,
        "dedupe_source_frames",
        lambda **kwargs: (
            kwargs["new_source_events"],
            kwargs["new_source_headlines"],
            kwargs["new_quarantine"],
        ),
    )
    monkeypatch.setattr(
        silver,
        "canonicalize_source_state",
        lambda **_kwargs: {
            "events": pd.DataFrame([{"event_id": "event-1"}]),
            "event_versions": pd.DataFrame(),
            "headlines": pd.DataFrame(),
            "headline_versions": pd.DataFrame(),
            "mentions": pd.DataFrame(),
            "quarantine": pd.DataFrame(),
        },
    )
    monkeypatch.setattr(silver, "write_parquet_snapshot", lambda **_kwargs: None)
    monkeypatch.setattr(
        silver,
        "write_domain_artifact",
        lambda **kwargs: artifact_metadata.update(kwargs["extra_metadata"]) or {},
    )
    monkeypatch.setattr(silver, "save_watermarks", lambda _key, _items: None)
    monkeypatch.setattr(
        silver,
        "save_last_success",
        lambda key, when=None, metadata=None: saved_success.append({"key": key, "metadata": dict(metadata or {})}),
    )

    assert silver.main() == 0
    assert read_blob_names == ["economic-catalyst/runs/new/raw/fred_releases/release_dates.json"]
    assert saved_success[-1]["metadata"]["candidate_blob_count"] == 1
    assert saved_success[-1]["metadata"]["total_candidate_blob_count"] == 3
    assert saved_success[-1]["metadata"]["remaining_candidate_blob_count"] == 2
    assert artifact_metadata["candidateBlobCount"] == 1
    assert artifact_metadata["totalCandidateBlobCount"] == 3
    assert artifact_metadata["remainingCandidateBlobCount"] == 2


def test_main_no_candidate_blobs_still_exits_success(monkeypatch) -> None:
    bronze_client = object()
    silver_client = object()
    logs: list[str] = []

    monkeypatch.setattr(silver.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(silver.mdc, "write_line", lambda message: logs.append(str(message)))
    monkeypatch.setattr(silver.EconomicCatalystConfig, "from_env", staticmethod(_config))
    monkeypatch.setattr(
        silver.mdc,
        "get_storage_client",
        lambda container: bronze_client if container == "bronze" else silver_client,
    )
    monkeypatch.setattr(silver, "load_watermarks", lambda _key: {"existing": {"etag": "keep"}})
    monkeypatch.setattr(silver, "load_last_success", lambda _key: datetime(2026, 5, 8, tzinfo=timezone.utc))
    monkeypatch.setattr(silver, "_candidate_blob_infos", lambda **_kwargs: ([], 3, "watermark"))

    assert silver.main() == 0
    assert any(
        "silver_economic_catalyst_candidate_precheck" in message
        and "candidate_blob_count=0" in message
        and "force_full_rebuild=false" in message
        for message in logs
    )
    assert any("no changed bronze raw blobs" in message for message in logs)
