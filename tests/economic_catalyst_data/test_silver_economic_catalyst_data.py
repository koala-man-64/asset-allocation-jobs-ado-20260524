from __future__ import annotations

import json
from datetime import datetime, timezone
from io import BytesIO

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


class _FakeBronzeClient:
    def __init__(self, blobs: list[dict[str, object]]) -> None:
        self._blobs = blobs

    def list_blob_infos(self, name_starts_with: str | None = None) -> list[dict[str, object]]:
        prefix = str(name_starts_with or "").strip("/")
        return [dict(blob) for blob in self._blobs if not prefix or str(blob.get("name") or "").startswith(prefix)]


class _RecordingBronzeClient(_FakeBronzeClient):
    def __init__(self, blobs: list[dict[str, object]]) -> None:
        super().__init__(blobs)
        self.prefixes: list[str] = []

    def list_blob_infos(self, name_starts_with: str | None = None) -> list[dict[str, object]]:
        self.prefixes.append(str(name_starts_with or "").strip("/"))
        return super().list_blob_infos(name_starts_with=name_starts_with)


def _macro_columns() -> tuple[str, ...]:
    return tuple(
        getattr(
            constants,
            "MACRO_OBSERVATION_COLUMNS",
            (
                "as_of_date",
                "series_id",
                "field_name",
                "value",
                "realtime_start",
                "realtime_end",
                "source_name",
                "source_updated_at",
                "ingested_at",
                "source_blob_name",
                "bronze_content_hash",
                "bronze_run_id",
                "silver_run_id",
                "source_hash",
                "raw_identifier",
            ),
        )
    )


def _install_stage_store(monkeypatch: pytest.MonkeyPatch) -> dict[str, tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]]:
    staged_payloads: dict[str, tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]] = {}

    def _list_staged(*, client):
        del client
        return [{"name": path} for path in sorted(staged_payloads)]

    def _write_staged(*, client, source_blob_name, source_events, source_headlines, quarantine, macro_observations=None):
        del client
        path = constants.silver_staged_blob_path(source_blob_name)
        staged_payloads[path] = (
            source_events.copy(),
            source_headlines.copy(),
            (macro_observations.copy() if macro_observations is not None else pd.DataFrame(columns=list(_macro_columns()))),
            quarantine.copy(),
        )
        return path

    def _load_staged(*, client, blob_infos=None):
        del client
        selected_paths = [
            str(blob.get("name") or "").strip()
            for blob in (blob_infos if blob_infos is not None else _list_staged(client=None))
            if str(blob.get("name") or "").strip()
        ]
        event_frames = [staged_payloads[path][0] for path in selected_paths if path in staged_payloads]
        headline_frames = [staged_payloads[path][1] for path in selected_paths if path in staged_payloads]
        quarantine_frames = [staged_payloads[path][3] for path in selected_paths if path in staged_payloads]
        return (
            pd.concat(event_frames, ignore_index=True, sort=False)
            if event_frames
            else pd.DataFrame(columns=list(constants.INTERNAL_SOURCE_EVENT_COLUMNS)),
            pd.concat(headline_frames, ignore_index=True, sort=False)
            if headline_frames
            else pd.DataFrame(columns=list(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS)),
            pd.concat(quarantine_frames, ignore_index=True, sort=False)
            if quarantine_frames
            else pd.DataFrame(columns=list(constants.QUARANTINE_COLUMNS)),
            selected_paths,
        )

    def _load_staged_with_macro(*, client, blob_infos=None):
        del client
        selected_paths = [
            str(blob.get("name") or "").strip()
            for blob in (blob_infos if blob_infos is not None else _list_staged(client=None))
            if str(blob.get("name") or "").strip()
        ]
        event_frames = [staged_payloads[path][0] for path in selected_paths if path in staged_payloads]
        headline_frames = [staged_payloads[path][1] for path in selected_paths if path in staged_payloads]
        macro_frames = [staged_payloads[path][2] for path in selected_paths if path in staged_payloads]
        quarantine_frames = [staged_payloads[path][3] for path in selected_paths if path in staged_payloads]
        return (
            pd.concat(event_frames, ignore_index=True, sort=False)
            if event_frames
            else pd.DataFrame(columns=list(constants.INTERNAL_SOURCE_EVENT_COLUMNS)),
            pd.concat(headline_frames, ignore_index=True, sort=False)
            if headline_frames
            else pd.DataFrame(columns=list(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS)),
            pd.concat(macro_frames, ignore_index=True, sort=False)
            if macro_frames
            else pd.DataFrame(columns=list(_macro_columns())),
            pd.concat(quarantine_frames, ignore_index=True, sort=False)
            if quarantine_frames
            else pd.DataFrame(columns=list(constants.QUARANTINE_COLUMNS)),
            selected_paths,
        )

    def _clear_staged(*, client):
        del client
        deleted = len(staged_payloads)
        staged_payloads.clear()
        return deleted

    monkeypatch.setattr(silver, "list_staged_checkpoint_blob_infos", _list_staged)
    monkeypatch.setattr(silver, "write_staged_checkpoint", _write_staged)
    monkeypatch.setattr(silver, "load_staged_checkpoint_frames_with_macro", _load_staged_with_macro)
    monkeypatch.setattr(silver, "clear_staged_checkpoint_payloads", _clear_staged)
    return staged_payloads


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


def test_candidate_blob_infos_uses_cached_candidates_and_bronze_feed(monkeypatch) -> None:
    old_raw = "economic-catalyst/runs/old/raw/fred_releases/old.json"
    new_raw = "economic-catalyst/runs/new/raw/massive_news/new.json"
    ignored_raw = "economic-catalyst/runs/ignored/raw/fred_releases/ignored.json"
    client = _RecordingBronzeClient(
        [
            {"name": old_raw, "size": 10, "last_modified": datetime(2026, 5, 8, tzinfo=timezone.utc)},
            {"name": new_raw, "size": 20, "last_modified": datetime(2026, 5, 9, tzinfo=timezone.utc)},
            {"name": ignored_raw, "size": 30, "last_modified": datetime(2026, 5, 7, tzinfo=timezone.utc)},
        ]
    )

    monkeypatch.setattr(
        silver,
        "_load_candidate_blob_cache",
        lambda: [{"name": old_raw, "size": 10, "last_modified": "2026-05-08T00:00:00+00:00"}],
    )
    monkeypatch.setattr(
        silver,
        "_load_bronze_candidate_feed",
        lambda: [{"name": new_raw, "size": 20, "last_modified": "2026-05-09T00:00:00+00:00"}],
    )

    candidates, skipped, mode = silver._candidate_blob_infos(
        client=client,
        watermarks={"seed": {"etag": "keep"}},
        last_success=datetime(2026, 5, 7, tzinfo=timezone.utc),
    )

    assert sorted(item["name"] for item in candidates) == [new_raw, old_raw]
    assert skipped == 0
    assert mode == "candidate_cache+bronze_feed"
    assert client.prefixes == []


def test_candidate_blob_infos_falls_back_to_full_scan_without_cache(monkeypatch) -> None:
    old_raw = "economic-catalyst/runs/old/raw/fred_releases/old.json"
    new_raw = "economic-catalyst/runs/new/raw/massive_news/new.json"
    client = _RecordingBronzeClient(
        [
            {"name": old_raw, "size": 10, "last_modified": datetime(2026, 5, 8, tzinfo=timezone.utc)},
            {"name": new_raw, "size": 20, "last_modified": datetime(2026, 5, 9, tzinfo=timezone.utc)},
        ]
    )

    monkeypatch.setattr(silver, "_load_candidate_blob_cache", lambda: [])
    monkeypatch.setattr(silver, "_load_bronze_candidate_feed", lambda: [])

    candidates, skipped, mode = silver._candidate_blob_infos(
        client=client,
        watermarks={"seed": {"etag": "keep"}},
        last_success=datetime(2026, 5, 7, tzinfo=timezone.utc),
    )

    assert sorted(item["name"] for item in candidates) == [new_raw, old_raw]
    assert skipped == 0
    assert mode == "watermark_full_scan"
    assert client.prefixes == ["economic-catalyst/runs"]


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


def test_storage_staged_checkpoint_roundtrip_and_clear(monkeypatch) -> None:
    store: dict[str, bytes] = {}

    class _FakeSilverClient:
        def list_blob_infos(self, name_starts_with: str | None = None) -> list[dict[str, object]]:
            prefix = str(name_starts_with or "")
            return [{"name": path} for path in sorted(store) if not prefix or path.startswith(prefix)]

        def delete_prefix(self, prefix: str | None = None) -> int:
            normalized = str(prefix or "")
            paths = [path for path in list(store) if not normalized or path.startswith(normalized)]
            for path in paths:
                del store[path]
            return len(paths)

    client = _FakeSilverClient()

    monkeypatch.setattr(
        storage.mdc,
        "save_json_content",
        lambda data, file_path, client=None: store.__setitem__(str(file_path), json.dumps(data).encode("utf-8")),
    )
    monkeypatch.setattr(
        storage.mdc,
        "read_raw_bytes",
        lambda path, *, client=None, **_kwargs: store.get(str(path), b""),
    )

    path = storage.write_staged_checkpoint(
        client=client,
        source_blob_name="economic-catalyst/runs/new/raw/fred_releases/release_dates.json",
        source_events=pd.DataFrame([{"source_record_id": "event-1"}]),
        source_headlines=pd.DataFrame([{"source_record_id": "headline-1"}]),
        macro_observations=pd.DataFrame(
            [
                {
                    "as_of_date": "2026-05-15",
                    "series_id": "DGS2",
                    "field_name": "rate_2y",
                    "value": 4.12,
                    "source_name": "fred_macro_observations",
                    "source_hash": "macro-hash",
                    "raw_identifier": "DGS2:2026-05-15",
                }
            ]
        ),
        quarantine=pd.DataFrame([{"source_name": "fred_releases"}]),
    )

    source_events, source_headlines, quarantine, staged_paths = storage.load_staged_checkpoint_frames(client=client)
    (
        _source_events_with_macro,
        _source_headlines_with_macro,
        macro_observations,
        _quarantine_with_macro,
        staged_paths_with_macro,
    ) = storage.load_staged_checkpoint_frames_with_macro(client=client)

    assert staged_paths == [path]
    assert staged_paths_with_macro == [path]
    assert list(source_events["source_record_id"].dropna()) == ["event-1"]
    assert list(source_headlines["source_record_id"].dropna()) == ["headline-1"]
    assert list(macro_observations["series_id"].dropna()) == ["DGS2"]
    assert list(quarantine["source_name"].dropna()) == ["fred_releases"]
    assert storage.clear_staged_checkpoint_payloads(client=client) == 1
    assert store == {}


def test_staged_source_events_with_iso_datetimes_write_to_parquet(monkeypatch) -> None:
    store: dict[str, bytes] = {}

    class _FakeSilverClient:
        def __init__(self) -> None:
            self.written_parquet: dict[str, bytes] = {}

        def list_blob_infos(self, name_starts_with: str | None = None) -> list[dict[str, object]]:
            prefix = str(name_starts_with or "").strip("/")
            return [{"name": path} for path in sorted(store) if path.startswith(prefix)]

        def write_parquet(self, path: str, frame: pd.DataFrame) -> None:
            output = BytesIO()
            frame.to_parquet(output, index=False)
            self.written_parquet[str(path)] = output.getvalue()

    client = _FakeSilverClient()

    monkeypatch.setattr(
        storage.mdc,
        "save_json_content",
        lambda data, file_path, client=None: store.__setitem__(str(file_path), json.dumps(data).encode("utf-8")),
    )
    monkeypatch.setattr(
        storage.mdc,
        "read_raw_bytes",
        lambda path, *, client=None, **_kwargs: store.get(str(path), b""),
    )

    storage.write_staged_checkpoint(
        client=client,
        source_blob_name="economic-catalyst/runs/new/raw/fred_releases/release_dates.json",
        source_events=pd.DataFrame(
            [
                {
                    "source_record_id": "event-1",
                    "source_name": "fred_releases",
                    "dataset_name": "release_dates",
                    "source_event_key": "release-1",
                    "event_name": "FOMC Decision",
                    "effective_at": datetime(2026, 5, 20, 18, 0, tzinfo=timezone.utc),
                    "published_at": datetime(2026, 5, 20, 18, 1, tzinfo=timezone.utc),
                    "source_updated_at": datetime(2026, 5, 20, 18, 2, tzinfo=timezone.utc),
                    "ingested_at": datetime(2026, 5, 20, 18, 3, tzinfo=timezone.utc),
                }
            ]
        ),
        source_headlines=pd.DataFrame(),
        macro_observations=pd.DataFrame(columns=list(_macro_columns())),
        quarantine=pd.DataFrame(),
    )

    source_events, _source_headlines, _macro_observations, _quarantine, _staged_paths = (
        storage.load_staged_checkpoint_frames_with_macro(client=client)
    )

    assert isinstance(source_events["effective_at"].dtype, pd.DatetimeTZDtype)

    silver._write_source_events_raw_snapshot(silver_client=client, source_events=source_events)

    output_path = constants.silver_state_table_path("source_events_raw")
    assert client.written_parquet[output_path]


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
    staged_payloads = _install_stage_store(monkeypatch)

    monkeypatch.setattr(silver.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(silver.mdc, "write_line", lambda _message: None)
    monkeypatch.setattr(silver.mdc, "write_warning", lambda _message: None)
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
    assert len(staged_payloads) == 1
    assert saved_success["metadata"]["status"] == "partial_checkpoint"
    assert saved_success["metadata"]["parsed_blob_count"] == 1
    assert saved_success["metadata"]["candidate_blob_count"] == 2
    assert saved_success["metadata"]["remaining_candidate_blob_count"] == 1
    assert saved_success["metadata"]["staged_blobs_committed"] == 1
    assert artifact_metadata["status"] == "partial_checkpoint"
    assert artifact_metadata["reason"] == "remaining_backlog"
    assert artifact_metadata["publishedThisRun"] is True
    assert artifact_metadata["downstreamTriggerAllowed"] is False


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
    saved_candidate_cache: dict[str, object] = {}
    staged_payloads = _install_stage_store(monkeypatch)

    monkeypatch.setenv("SILVER_ECONOMIC_CATALYST_MAX_BLOBS_PER_RUN", "1")
    monkeypatch.setattr(silver.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(silver.mdc, "write_line", lambda _message: None)
    monkeypatch.setattr(silver.mdc, "write_warning", lambda _message: None)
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
    monkeypatch.setattr(
        silver,
        "_save_candidate_blob_cache",
        lambda blob_infos: saved_candidate_cache.update({"names": [str(blob["name"]) for blob in blob_infos]}),
    )
    monkeypatch.setattr(silver, "_clear_candidate_blob_cache", lambda: saved_candidate_cache.update({"cleared": True}))

    assert silver.main() == 0
    assert read_blob_names == ["economic-catalyst/runs/new/raw/fred_releases/release_dates.json"]
    assert len(staged_payloads) == 1
    assert saved_success[-1]["metadata"]["status"] == "partial_checkpoint"
    assert saved_success[-1]["metadata"]["candidate_blob_count"] == 1
    assert saved_success[-1]["metadata"]["total_candidate_blob_count"] == 3
    assert saved_success[-1]["metadata"]["remaining_candidate_blob_count"] == 2
    assert saved_success[-1]["metadata"]["staged_backlog_blob_count"] == 1
    assert saved_success[-1]["metadata"]["candidate_cache_blob_count"] == 2
    assert saved_candidate_cache["names"] == [
        "economic-catalyst/runs/new/raw/alpha_vantage_news/news.json",
        "economic-catalyst/runs/new/raw/nasdaq_tables/macro.json",
    ]
    assert "cleared" not in saved_candidate_cache
    assert artifact_metadata["status"] == "partial_checkpoint"
    assert artifact_metadata["reason"] == "remaining_backlog"
    assert artifact_metadata["publishedThisRun"] is True
    assert artifact_metadata["downstreamTriggerAllowed"] is False


def test_main_no_candidate_blobs_still_exits_success(monkeypatch) -> None:
    bronze_client = object()
    silver_client = object()
    logs: list[str] = []
    saved_success: dict[str, object] = {}
    cache_events: list[str] = []

    _install_stage_store(monkeypatch)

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
    monkeypatch.setattr(
        silver,
        "save_last_success",
        lambda key, when=None, metadata=None: saved_success.update({"key": key, "metadata": dict(metadata or {})}),
    )
    monkeypatch.setattr(silver, "_save_candidate_blob_cache", lambda _blob_infos: cache_events.append("save"))
    monkeypatch.setattr(silver, "_clear_candidate_blob_cache", lambda: cache_events.append("clear"))

    assert silver.main() == 0
    assert saved_success["metadata"]["status"] == "published"
    assert saved_success["metadata"]["reason"] == "no_candidates"
    assert saved_success["metadata"]["candidate_cache_blob_count"] == 0
    assert cache_events == ["clear"]
    assert any(
        "silver_economic_catalyst_candidate_precheck" in message
        and "candidate_blob_count=0" in message
        and "force_full_rebuild=false" in message
        for message in logs
    )
    assert any("no changed bronze raw blobs" in message for message in logs)


def test_main_publishes_staged_progress_when_backlog_is_drained(monkeypatch) -> None:
    bronze_client = object()
    silver_client = object()
    saved_success: list[dict[str, object]] = []
    artifact_metadata: dict[str, object] = {}
    staged_payloads = _install_stage_store(monkeypatch)

    monkeypatch.setattr(silver.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(silver.mdc, "write_line", lambda _message: None)
    monkeypatch.setattr(silver.mdc, "write_warning", lambda _message: None)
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
        lambda **_kwargs: (
            [
                {
                    "name": "economic-catalyst/runs/new/raw/fred_releases/release_dates.json",
                    "etag": "fred",
                    "last_modified": datetime(2026, 5, 9, 0, 2, tzinfo=timezone.utc),
                    "size": 8,
                }
            ],
            0,
            "watermark",
        ),
    )
    monkeypatch.setattr(silver, "processed_state_enabled", lambda: False)
    monkeypatch.setattr(
        silver,
        "iter_json_batches",
        lambda *, client, blob_infos: iter(
            [
                {
                    "__source_blob_name": blob_infos[0]["name"],
                    "source_name": "fred_releases",
                    "dataset_name": "release_dates",
                    "payload": {"release_dates": []},
                }
            ]
        ),
    )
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
    assert staged_payloads == {}
    assert saved_success[-1]["metadata"]["status"] == "published"
    assert saved_success[-1]["metadata"]["published_this_run"] is True
    assert saved_success[-1]["metadata"]["downstream_trigger_allowed"] is True
    assert saved_success[-1]["metadata"]["staged_backlog_blob_count"] == 0
    assert artifact_metadata["status"] == "published"
    assert artifact_metadata["candidateBlobCount"] == 1


def test_main_resumes_existing_staged_backlog_without_reprocessing_raw(monkeypatch) -> None:
    bronze_client = object()
    silver_client = object()
    saved_success: list[dict[str, object]] = []
    artifact_metadata: dict[str, object] = {}
    staged_payloads = _install_stage_store(monkeypatch)
    staged_payloads["economic-catalyst/_state/staged/existing.json"] = (
        pd.DataFrame([{"source_record_id": "event-1"}]),
        pd.DataFrame(columns=["source_record_id"]),
        pd.DataFrame(columns=list(_macro_columns())),
        pd.DataFrame(columns=["source_name"]),
    )

    monkeypatch.setattr(silver.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(silver.mdc, "write_line", lambda _message: None)
    monkeypatch.setattr(silver.mdc, "write_warning", lambda _message: None)
    monkeypatch.setattr(silver.EconomicCatalystConfig, "from_env", staticmethod(_config))
    monkeypatch.setattr(
        silver.mdc,
        "get_storage_client",
        lambda container: bronze_client if container == "bronze" else silver_client,
    )
    monkeypatch.setattr(silver, "load_watermarks", lambda _key: {})
    monkeypatch.setattr(silver, "load_last_success", lambda _key: datetime(2026, 5, 8, tzinfo=timezone.utc))
    monkeypatch.setattr(silver, "_candidate_blob_infos", lambda **_kwargs: ([], 0, "watermark"))
    monkeypatch.setattr(silver, "processed_state_enabled", lambda: False)
    monkeypatch.setattr(
        silver,
        "iter_json_batches",
        lambda **_kwargs: (_ for _ in ()).throw(AssertionError("raw blobs should not be re-read when staged backlog exists")),
    )
    monkeypatch.setattr(
        silver,
        "load_parquet_snapshot",
        lambda *, client, path, columns: pd.DataFrame(columns=list(columns)),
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
    assert staged_payloads == {}
    assert saved_success[-1]["metadata"]["status"] == "published"
    assert saved_success[-1]["metadata"]["published_this_run"] is True
    assert artifact_metadata["status"] == "published"


def test_trigger_gold_if_current_run_published_suppresses_partial_exit(monkeypatch) -> None:
    messages: list[str] = []
    triggered = {"count": 0}

    monkeypatch.setattr(silver.mdc, "write_line", lambda message: messages.append(str(message)))
    silver._set_current_run_outcome(
        {
            "status": "partial_checkpoint",
            "reason": "remaining_backlog",
            "published_this_run": False,
            "downstream_trigger_allowed": False,
            "remaining_candidate_blob_count": 4,
            "staged_backlog_blob_count": 2,
        }
    )

    silver._trigger_gold_if_current_run_published(lambda: triggered.__setitem__("count", triggered["count"] + 1))

    assert triggered["count"] == 0
    assert any("silver_economic_catalyst_downstream_trigger_suppressed" in message for message in messages)


def test_trigger_gold_if_current_run_published_allows_published_exit() -> None:
    triggered = {"count": 0}

    silver._set_current_run_outcome(
        {
            "status": "published",
            "reason": "none",
            "published_this_run": True,
            "downstream_trigger_allowed": True,
        }
    )

    silver._trigger_gold_if_current_run_published(lambda: triggered.__setitem__("count", triggered["count"] + 1))

    assert triggered["count"] == 1
