from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from typing import Any

import pandas as pd
from asset_allocation_runtime_common.market_data import core as mdc

from tasks.common.job_status import resolve_job_run_status
from tasks.common.watermarks import (
    build_blob_signature,
    load_last_success,
    load_watermarks,
    normalize_watermark_blob_name,
    save_last_success,
    save_watermarks,
    should_process_blob_since_last_success,
)
from tasks.currency.intraday import constants
from tasks.currency.intraday.config import CurrencyIntradayConfig
from tasks.currency.intraday.storage import (
    computed_at_iso,
    load_blob_infos,
    load_parquet_snapshot,
    read_json_batches,
    write_domain_artifact,
    write_parquet_snapshot,
)

_WATERMARK_KEY = "currency_intraday_bronze_raw"

SILVER_COLUMNS = (
    "symbol",
    "base_currency",
    "quote_currency",
    "provider_symbol",
    "interval",
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "transactions",
    "provider_timestamp_ms",
    "ingested_at",
    "source_run_id",
    "source_blob_name",
    "source_hash",
)


def _runtime_job_name(default_name: str) -> str:
    configured = str(os.environ.get("CONTAINER_APP_JOB_NAME") or "").strip()
    return configured or default_name


def _candidate_blob_infos(*, client: Any, watermarks: dict[str, object], last_success: datetime | None) -> tuple[list[dict], int]:
    all_blobs = load_blob_infos(client=client, prefix=constants.BRONZE_ROOT_PREFIX)
    candidates: list[dict] = []
    skipped = 0
    for blob in all_blobs:
        name = str(blob.get("name") or "").strip()
        if not name.endswith(".json") or name.endswith("manifest.json"):
            continue
        watermark_key = normalize_watermark_blob_name(name)
        prior = watermarks.get(watermark_key)
        if should_process_blob_since_last_success(blob, prior_signature=prior, last_success_at=last_success):
            candidates.append(blob)
        else:
            skipped += 1
    return candidates, skipped


def _row_hash(row: dict[str, Any], *, source_blob_name: str) -> str:
    payload = {"source_blob_name": source_blob_name, "row": row}
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def normalize_bronze_batch(batch: dict[str, Any]) -> pd.DataFrame:
    source_blob_name = str(batch.get("__source_blob_name") or "").strip()
    metadata = batch.get("metadata") if isinstance(batch.get("metadata"), dict) else {}
    source_run_id = str(metadata.get("runId") or batch.get("runId") or "").strip()
    symbol = constants.normalize_pair(batch.get("symbol"))
    base_currency = str(batch.get("baseCurrency") or constants.base_currency(symbol)).strip().upper()
    quote_currency = str(batch.get("quoteCurrency") or "USD").strip().upper()
    provider_symbol = str(batch.get("providerSymbol") or symbol).strip().upper()
    interval = constants.normalize_interval(batch.get("interval"))
    ingested_at = str(metadata.get("ingestedAt") or computed_at_iso())

    rows: list[dict[str, Any]] = []
    for raw_row in batch.get("rows") or []:
        if not isinstance(raw_row, dict):
            continue
        row = dict(raw_row)
        rows.append(
            {
                "symbol": symbol,
                "base_currency": base_currency,
                "quote_currency": quote_currency,
                "provider_symbol": provider_symbol,
                "interval": interval,
                "timestamp": row.get("timestamp"),
                "open": row.get("open"),
                "high": row.get("high"),
                "low": row.get("low"),
                "close": row.get("close"),
                "volume": row.get("volume"),
                "vwap": row.get("vwap"),
                "transactions": row.get("transactions"),
                "provider_timestamp_ms": row.get("providerTimestampMs"),
                "ingested_at": ingested_at,
                "source_run_id": source_run_id,
                "source_blob_name": source_blob_name,
                "source_hash": _row_hash(row, source_blob_name=source_blob_name),
            }
        )

    frame = pd.DataFrame(rows, columns=SILVER_COLUMNS)
    if frame.empty:
        return frame
    return normalize_silver_frame(frame)


def normalize_silver_frame(frame: pd.DataFrame) -> pd.DataFrame:
    if frame is None or frame.empty:
        return pd.DataFrame(columns=SILVER_COLUMNS)
    work = frame.copy()
    for column in SILVER_COLUMNS:
        if column not in work.columns:
            work[column] = pd.NA
    work = work[list(SILVER_COLUMNS)].copy()
    for column in ("symbol", "base_currency", "quote_currency", "provider_symbol", "interval", "source_run_id", "source_blob_name", "source_hash"):
        work[column] = work[column].astype("string").str.strip()
    work["symbol"] = work["symbol"].str.upper()
    work["base_currency"] = work["base_currency"].str.upper()
    work["quote_currency"] = work["quote_currency"].str.upper()
    work["provider_symbol"] = work["provider_symbol"].str.upper()
    work["interval"] = work["interval"].str.lower()
    for column in ("timestamp", "ingested_at"):
        work[column] = pd.to_datetime(work[column], utc=True, errors="coerce")
    for column in ("open", "high", "low", "close", "volume", "vwap"):
        work[column] = pd.to_numeric(work[column], errors="coerce")
    work["transactions"] = pd.to_numeric(work["transactions"], errors="coerce").round().astype("Int64")
    work["provider_timestamp_ms"] = pd.to_numeric(work["provider_timestamp_ms"], errors="coerce").round().astype("Int64")
    work = work.dropna(subset=["symbol", "base_currency", "quote_currency", "interval", "timestamp"])
    currency_key = ["base_currency", "quote_currency", "interval", "timestamp"]
    work = work.drop_duplicates(subset=currency_key, keep="last")
    return work.sort_values([*currency_key]).reset_index(drop=True)


def merge_silver_frames(existing: pd.DataFrame, incoming: pd.DataFrame) -> pd.DataFrame:
    frames = [frame for frame in (existing, incoming) if frame is not None and not frame.empty]
    if not frames:
        return pd.DataFrame(columns=SILVER_COLUMNS)
    return normalize_silver_frame(pd.concat(frames, ignore_index=True, sort=False))


def _bucket_for_frame(frame: pd.DataFrame) -> str:
    if frame.empty:
        return "X"
    return constants.normalize_bucket(str(frame["symbol"].iloc[0]))


def main() -> int:
    mdc.log_environment_diagnostics()
    config = CurrencyIntradayConfig.from_env()
    bronze_client = mdc.get_storage_client(config.bronze_container)
    silver_client = mdc.get_storage_client(config.silver_container)
    if bronze_client is None or silver_client is None:
        raise RuntimeError("Currency intraday silver requires both bronze and silver storage clients.")

    watermarks = load_watermarks(_WATERMARK_KEY)
    last_success = load_last_success("silver_currency_intraday")
    candidate_blobs, skipped = _candidate_blob_infos(client=bronze_client, watermarks=watermarks, last_success=last_success)
    if not candidate_blobs:
        mdc.write_line("Currency intraday silver skipped: no changed bronze raw blobs.")
        return 0

    tables: dict[str, pd.DataFrame] = {}
    batches = read_json_batches(client=bronze_client, blob_infos=candidate_blobs)
    for batch in batches:
        frame = normalize_bronze_batch(batch)
        if frame.empty:
            continue
        interval = str(frame["interval"].iloc[0])
        bucket = _bucket_for_frame(frame)
        path = constants.silver_table_path(interval, bucket)
        existing = load_parquet_snapshot(client=silver_client, path=path)
        merged = merge_silver_frames(existing, frame)
        write_parquet_snapshot(client=silver_client, path=path, frame=merged)
        tables[f"{interval}:{bucket}"] = merged

    for blob in candidate_blobs:
        blob_name = str(blob.get("name") or "")
        watermarks[normalize_watermark_blob_name(blob_name)] = build_blob_signature(blob)
    save_watermarks(_WATERMARK_KEY, watermarks)

    write_domain_artifact(
        client=silver_client,
        layer="silver",
        job_name=_runtime_job_name(constants.SILVER_JOB_NAME),
        run_id=str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip(),
        tables=tables,
        extra_metadata={"candidateBlobCount": len(candidate_blobs), "skippedBlobCount": skipped},
    )
    status, exit_code = resolve_job_run_status(failed_count=0, warning_count=0)
    save_last_success(
        "silver_currency_intraday",
        when=datetime.now(timezone.utc),
        metadata={"status": status, "output_tables": sorted(tables)},
    )
    mdc.write_line(
        "Silver currency intraday transform complete: "
        f"candidates={len(candidate_blobs)} outputs={len(tables)} status={status}"
    )
    return exit_code


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job
    from tasks.common.job_trigger import ensure_api_awake_from_env, trigger_next_job_from_env
    from tasks.common.system_health_markers import write_system_health_marker

    job_name = _runtime_job_name(constants.SILVER_JOB_NAME)
    with mdc.JobLock(job_name, conflict_policy="fail"):
        ensure_api_awake_from_env(required=True)
        raise SystemExit(
            run_logged_job(
                job_name=job_name,
                run=main,
                on_success=(
                    lambda: write_system_health_marker(
                        layer="silver",
                        domain=constants.DOMAIN_SLUG,
                        job_name=job_name,
                    ),
                    trigger_next_job_from_env,
                ),
            )
        )
