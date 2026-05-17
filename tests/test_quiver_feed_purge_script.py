from __future__ import annotations

import importlib.util
from pathlib import Path

import pandas as pd
import pytest


def _load_module(relative_path: str, module_name: str):
    path = Path(__file__).resolve().parents[1] / relative_path
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise AssertionError(f"Could not load module from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _FakeStorageClient:
    def __init__(self, *, blob_names: list[str] | None = None, prefix_counts: dict[str, int] | None = None) -> None:
        self._blob_names = list(blob_names or [])
        self._prefix_counts = dict(prefix_counts or {})
        self.deleted_files: list[str] = []
        self.deleted_prefixes: list[str] = []

    def list_blob_infos(self, *, name_starts_with: str):
        prefix = str(name_starts_with or "")
        if self._prefix_counts:
            count = int(self._prefix_counts.get(prefix, 0))
            return [{"name": f"{prefix}blob-{index}"} for index in range(count)]
        return [{"name": name} for name in self._blob_names if str(name).startswith(prefix)]

    def delete_file(self, blob_name: str) -> None:
        self.deleted_files.append(str(blob_name))

    def delete_prefix(self, prefix: str) -> int:
        self.deleted_prefixes.append(str(prefix))
        return int(self._prefix_counts.get(str(prefix), 0))


def test_purge_quiver_feeds_dry_run_reports_expected_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    module = _load_module("scripts/ops/purge_quiver_feeds.py", "purge_quiver_feeds_dry_run")
    bronze_client = _FakeStorageClient(
        blob_names=[
            "quiver-data/runs/run-1/raw/government_contracts_all_live/buckets/A.json",
            "quiver-data/runs/run-2/raw/lobbying_live/buckets/B.json",
            "quiver-data/runs/run-3/raw/insiders_live_all/buckets/C.json",
        ]
    )
    silver_client = _FakeStorageClient(
        prefix_counts={
            "quiver-data/government_contracts_all/": 26,
            "quiver-data/lobbying/": 12,
            "quiver-data/institutional_holdings/": 4,
            "quiver-data/etf_holdings/": 3,
        }
    )
    gold_client = _FakeStorageClient(prefix_counts={"quiver/government_contracts_daily/": 26})

    monkeypatch.setattr(module, "_resolve_storage_clients", lambda: (bronze_client, silver_client, gold_client))
    monkeypatch.setattr(
        module,
        "load_watermarks",
        lambda key: {
            module.RAW_WATERMARK_KEY: {
                "quiver-data/runs/run-1/raw/government_contracts_all_live/buckets/A.json": {"etag": "1"},
                "quiver-data/runs/run-2/raw/lobbying_live/buckets/B.json": {"etag": "2"},
            },
            module.PAGINATED_CURSOR_WATERMARK_KEY: {
                "government_contracts_all_live": {"next_page": 2},
                "lobbying_live": {"next_page": 3},
                "insiders_live_all": {"next_page": 4},
            },
        }[key],
    )
    monkeypatch.setattr(
        module,
        "load_processed_state",
        lambda _domain: pd.DataFrame(
            [
                {"sub_domain": "government_contracts_all", "entity_key": "quiver|A|government_contracts_all_live:government_contracts_all:A"},
                {"sub_domain": "insider_trading", "entity_key": "quiver|I|insiders_live_all:insider_trading:I"},
            ]
        ),
    )

    summary = module.purge_quiver_feeds(apply=False)

    assert summary["mode"] == "dry-run"
    assert summary["planned"]["bronzeRawBlobCount"] == 2
    assert summary["planned"]["rawWatermarkCount"] == 2
    assert summary["planned"]["paginatedCursorCount"] == 2
    assert summary["planned"]["processedStateRows"] == 1
    assert bronze_client.deleted_files == []
    assert silver_client.deleted_prefixes == []
    assert gold_client.deleted_prefixes == []


def test_purge_quiver_feeds_apply_deletes_storage_and_updates_common_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_module("scripts/ops/purge_quiver_feeds.py", "purge_quiver_feeds_apply")
    bronze_client = _FakeStorageClient(
        blob_names=[
            "quiver-data/runs/run-1/raw/government_contracts_all_live/buckets/A.json",
            "quiver-data/runs/run-2/raw/sec13f_live/buckets/M.json",
        ]
    )
    silver_client = _FakeStorageClient(
        prefix_counts={
            "quiver-data/government_contracts_all/": 26,
            "quiver-data/lobbying/": 12,
            "quiver-data/institutional_holdings/": 4,
            "quiver-data/etf_holdings/": 3,
        }
    )
    gold_client = _FakeStorageClient(prefix_counts={"quiver/government_contracts_daily/": 26})
    saved_watermarks: dict[str, dict[str, object]] = {}
    saved_processed_state: dict[str, pd.DataFrame] = {}

    monkeypatch.setattr(module, "_resolve_storage_clients", lambda: (bronze_client, silver_client, gold_client))
    monkeypatch.setattr(
        module,
        "load_watermarks",
        lambda key: {
            module.RAW_WATERMARK_KEY: {
                "quiver-data/runs/run-1/raw/government_contracts_all_live/buckets/A.json": {"etag": "1"},
                "quiver-data/runs/run-2/raw/sec13f_live/buckets/M.json": {"etag": "2"},
                "quiver-data/runs/run-9/raw/insiders_live_all/buckets/I.json": {"etag": "3"},
            },
            module.PAGINATED_CURSOR_WATERMARK_KEY: {
                "government_contracts_all_live": {"next_page": 2},
                "sec13f_live:MSFT": {"next_page": 3},
                "insiders_live_all": {"next_page": 4},
            },
        }[key],
    )
    monkeypatch.setattr(module, "save_watermarks", lambda key, payload: saved_watermarks.__setitem__(key, dict(payload)))
    monkeypatch.setattr(
        module,
        "load_processed_state",
        lambda _domain: pd.DataFrame(
            [
                {"sub_domain": "government_contracts_all", "entity_key": "quiver|A|government_contracts_all_live:government_contracts_all:A"},
                {"sub_domain": "institutional_holdings", "entity_key": "quiver|M|sec13f_live:institutional_holdings:M"},
                {"sub_domain": "insider_trading", "entity_key": "quiver|I|insiders_live_all:insider_trading:I"},
            ]
        ),
    )
    monkeypatch.setattr(module, "save_processed_state", lambda domain, frame: saved_processed_state.__setitem__(domain, frame.copy()))

    summary = module.purge_quiver_feeds(apply=True)

    assert summary["mode"] == "apply"
    assert bronze_client.deleted_files == [
        "quiver-data/runs/run-1/raw/government_contracts_all_live/buckets/A.json",
        "quiver-data/runs/run-2/raw/sec13f_live/buckets/M.json",
    ]
    assert silver_client.deleted_prefixes == [
        "quiver-data/etf_holdings/",
        "quiver-data/government_contracts_all/",
        "quiver-data/institutional_holdings/",
        "quiver-data/lobbying/",
    ]
    assert gold_client.deleted_prefixes == ["quiver/government_contracts_daily/"]
    assert sorted(saved_watermarks[module.RAW_WATERMARK_KEY]) == [
        "quiver-data/runs/run-9/raw/insiders_live_all/buckets/I.json"
    ]
    assert sorted(saved_watermarks[module.PAGINATED_CURSOR_WATERMARK_KEY]) == ["insiders_live_all"]
    assert list(saved_processed_state[module.PROCESSED_STATE_DOMAIN]["sub_domain"]) == ["insider_trading"]
