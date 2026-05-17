from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Final

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from core import config as app_config
from asset_allocation_runtime_common.market_data import core as mdc

from tasks.common.silver_processed_state import load_processed_state, save_processed_state
from tasks.common.watermarks import load_watermarks, save_watermarks
from tasks.quiver_data import constants

REMOVED_SOURCE_DATASETS: Final[tuple[str, ...]] = (
    "government_contracts_all_live",
    "government_contracts_all_historical",
    "lobbying_live",
    "lobbying_historical",
    "sec13f_live",
    "etf_holdings_live",
)
REMOVED_DATASET_FAMILIES: Final[tuple[str, ...]] = (
    "government_contracts_all",
    "lobbying",
    "institutional_holdings",
    "etf_holdings",
)
REMOVED_GOLD_DATASET_FAMILIES: Final[tuple[str, ...]] = ("government_contracts_daily",)
REMOVED_PAGINATED_SOURCE_DATASETS: Final[tuple[str, ...]] = (
    "government_contracts_all_live",
    "lobbying_live",
    "sec13f_live",
)
RAW_WATERMARK_KEY: Final[str] = "quiver_bronze_raw"
PAGINATED_CURSOR_WATERMARK_KEY: Final[str] = "quiver_bronze_paginated_cursor_incremental"
PROCESSED_STATE_DOMAIN: Final[str] = "quiver"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Dry-run or apply a Quiver feed purge for disabled source datasets.",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Delete blobs and update common-state artifacts. Defaults to dry-run.",
    )
    return parser.parse_args()


def _source_prefix_marker(source_dataset: str) -> str:
    return f"/raw/{str(source_dataset or '').strip()}/"


def _matches_removed_raw_blob_name(blob_name: str, source_datasets: tuple[str, ...]) -> bool:
    clean_name = str(blob_name or "").strip()
    return any(_source_prefix_marker(source_dataset) in clean_name for source_dataset in source_datasets)


def _matches_removed_cursor_key(cursor_key: str, source_datasets: tuple[str, ...]) -> bool:
    clean_key = str(cursor_key or "").strip()
    return any(clean_key == source_dataset or clean_key.startswith(f"{source_dataset}:") for source_dataset in source_datasets)


def _silver_family_prefix(dataset_family: str) -> str:
    return f"{constants.SILVER_DOMAIN_SLUG}/{constants.normalize_quiver_dataset(dataset_family)}/"


def _gold_family_prefix(dataset_family: str) -> str:
    clean_family = str(dataset_family or "").strip().lower().replace("-", "_").replace(" ", "_")
    return f"{constants.GOLD_DOMAIN_SLUG}/{clean_family}/"


def _resolve_storage_clients() -> tuple[Any, Any, Any]:
    app_config.reload_settings()
    bronze_client = mdc.get_storage_client(str(app_config.AZURE_CONTAINER_BRONZE or "bronze"))
    silver_client = mdc.get_storage_client(str(app_config.AZURE_CONTAINER_SILVER or "silver"))
    gold_client = mdc.get_storage_client(str(app_config.AZURE_CONTAINER_GOLD or "gold"))
    if bronze_client is None or silver_client is None or gold_client is None:
        raise RuntimeError("Quiver feed purge requires bronze, silver, and gold storage clients.")
    return bronze_client, silver_client, gold_client


def _delete_blob_names(*, client: Any, blob_names: tuple[str, ...], apply: bool) -> int:
    if not apply:
        return len(blob_names)
    deleted = 0
    for blob_name in blob_names:
        client.delete_file(blob_name)
        deleted += 1
    return deleted


def _delete_prefixes(*, client: Any, prefixes: tuple[str, ...], apply: bool) -> dict[str, int]:
    counts: dict[str, int] = {}
    for prefix in prefixes:
        if apply:
            counts[prefix] = int(client.delete_prefix(prefix) or 0)
        else:
            counts[prefix] = len(client.list_blob_infos(name_starts_with=prefix))
    return counts


def _processed_state_removal_mask(
    frame: pd.DataFrame,
    *,
    source_datasets: tuple[str, ...],
    dataset_families: tuple[str, ...],
) -> pd.Series:
    if frame.empty:
        return pd.Series(dtype="bool")
    normalized_families = {constants.normalize_quiver_dataset(dataset_family) for dataset_family in dataset_families}
    sub_domain_mask = frame["sub_domain"].astype("string").fillna("").str.strip().isin(normalized_families)
    entity_key_mask = frame["entity_key"].astype("string").fillna("").apply(
        lambda value: any(f"{source_dataset}:" in str(value) for source_dataset in source_datasets)
    )
    return sub_domain_mask | entity_key_mask


def purge_quiver_feeds(
    *,
    apply: bool = False,
    source_datasets: tuple[str, ...] = REMOVED_SOURCE_DATASETS,
    dataset_families: tuple[str, ...] = REMOVED_DATASET_FAMILIES,
    gold_dataset_families: tuple[str, ...] = REMOVED_GOLD_DATASET_FAMILIES,
) -> dict[str, Any]:
    bronze_client, silver_client, gold_client = _resolve_storage_clients()
    bronze_blob_infos = bronze_client.list_blob_infos(name_starts_with=f"{constants.BRONZE_ROOT_PREFIX}/")
    bronze_raw_paths = tuple(
        sorted(
            str(blob.get("name") or "").strip()
            for blob in bronze_blob_infos
            if _matches_removed_raw_blob_name(str(blob.get("name") or "").strip(), source_datasets)
        )
    )

    silver_prefixes = tuple(sorted(_silver_family_prefix(dataset_family) for dataset_family in dataset_families))
    gold_prefixes = tuple(sorted(_gold_family_prefix(dataset_family) for dataset_family in gold_dataset_families))

    raw_watermarks = load_watermarks(RAW_WATERMARK_KEY)
    raw_watermark_keys = tuple(
        sorted(key for key in raw_watermarks if _matches_removed_raw_blob_name(str(key), source_datasets))
    )

    paginated_cursors = load_watermarks(PAGINATED_CURSOR_WATERMARK_KEY)
    paginated_cursor_keys = tuple(
        sorted(
            key
            for key in paginated_cursors
            if _matches_removed_cursor_key(str(key), REMOVED_PAGINATED_SOURCE_DATASETS)
        )
    )

    processed_state = load_processed_state(PROCESSED_STATE_DOMAIN)
    processed_state_removal_mask = _processed_state_removal_mask(
        processed_state,
        source_datasets=source_datasets,
        dataset_families=dataset_families,
    )
    processed_state_rows_removed = int(processed_state_removal_mask.sum()) if not processed_state.empty else 0

    summary: dict[str, Any] = {
        "mode": "apply" if apply else "dry-run",
        "targetSourceDatasets": list(source_datasets),
        "targetDatasetFamilies": list(dataset_families),
        "targetGoldDatasetFamilies": list(gold_dataset_families),
        "planned": {
            "bronzeRawBlobCount": len(bronze_raw_paths),
            "silverPrefixes": list(silver_prefixes),
            "goldPrefixes": list(gold_prefixes),
            "rawWatermarkCount": len(raw_watermark_keys),
            "paginatedCursorCount": len(paginated_cursor_keys),
            "processedStateRows": processed_state_rows_removed,
        },
    }

    deleted_bronze_raw_blobs = _delete_blob_names(client=bronze_client, blob_names=bronze_raw_paths, apply=apply)
    deleted_silver_prefix_counts = _delete_prefixes(client=silver_client, prefixes=silver_prefixes, apply=apply)
    deleted_gold_prefix_counts = _delete_prefixes(client=gold_client, prefixes=gold_prefixes, apply=apply)

    if apply and raw_watermark_keys:
        updated_raw_watermarks = dict(raw_watermarks)
        for key in raw_watermark_keys:
            updated_raw_watermarks.pop(key, None)
        save_watermarks(RAW_WATERMARK_KEY, updated_raw_watermarks)

    if apply and paginated_cursor_keys:
        updated_paginated_cursors = dict(paginated_cursors)
        for key in paginated_cursor_keys:
            updated_paginated_cursors.pop(key, None)
        save_watermarks(PAGINATED_CURSOR_WATERMARK_KEY, updated_paginated_cursors)

    if apply and processed_state_rows_removed:
        save_processed_state(
            PROCESSED_STATE_DOMAIN,
            processed_state.loc[~processed_state_removal_mask].reset_index(drop=True),
        )

    summary["deleted"] = {
        "bronzeRawBlobs": deleted_bronze_raw_blobs,
        "silverPrefixCounts": deleted_silver_prefix_counts,
        "goldPrefixCounts": deleted_gold_prefix_counts,
        "rawWatermarks": len(raw_watermark_keys),
        "paginatedCursors": len(paginated_cursor_keys),
        "processedStateRows": processed_state_rows_removed,
    }
    return summary


def main() -> None:
    args = parse_args()
    summary = purge_quiver_feeds(apply=bool(args.apply))
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
