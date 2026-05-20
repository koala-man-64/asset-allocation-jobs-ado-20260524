from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Sequence

import pandas as pd
from asset_allocation_runtime_common.market_data import core as mdc

from tasks.common.job_status import resolve_job_run_status
from tasks.common.silver_processed_state import (
    build_processed_state_index,
    build_processed_state_record,
    load_processed_state,
    make_entity_key,
    merge_processed_state_updates,
    new_stats as new_processed_state_stats,
    processed_state_enabled,
    processed_state_force_rebuild,
    record_decision as record_processed_state_decision,
    save_processed_state,
    should_process_entity,
)
from tasks.common.watermarks import (
    load_last_success,
    load_watermarks,
    normalize_watermark_blob_name,
    save_last_success,
    save_watermarks,
    blob_last_modified_utc,
    should_process_blob_since_last_success,
)
from tasks.economic_catalyst_data import constants
from tasks.economic_catalyst_data.config import EconomicCatalystConfig
from tasks.economic_catalyst_data.manifest import manifest_batch_paths
from tasks.economic_catalyst_data.storage import (
    clear_staged_checkpoint_payloads,
    iter_json_batches,
    list_staged_checkpoint_blob_infos,
    load_blob_infos,
    load_parquet_snapshot,
    load_staged_checkpoint_frames_with_macro,
    write_staged_checkpoint,
    write_domain_artifact,
    write_parquet_snapshot,
)
from tasks.economic_catalyst_data.transform import (
    canonicalize_source_state,
    dedupe_macro_observations_with_quarantine,
    dedupe_source_frames,
    parse_macro_observation_batches,
    parse_raw_batches_to_source_frames,
)


_WATERMARK_KEY = "economic_catalyst_bronze_raw"
_PROCESSED_STATE_DOMAIN = "economic-catalyst"
_PROCESSED_STATE_PROCESSOR_VERSION = "silver-economic-catalyst-v1"
_DEFAULT_MAX_CANDIDATE_BLOBS = 25
_DEFAULT_MAX_CANDIDATE_BYTES = 256 * 1024 * 1024
_DEFAULT_MAX_BLOBS_PER_RUN = 100
_DEFAULT_RUN_BUDGET_SECONDS = 13_800
_RUN_CHECKPOINT_KEY = "silver_economic_catalyst_data"
_CANDIDATE_CACHE_KEY = "silver_economic_catalyst_candidate_cache"
_RUN_STATUS_PARTIAL_CHECKPOINT = "partial_checkpoint"
_RUN_STATUS_PUBLISHED = "published"
_CURRENT_RUN_OUTCOME: dict[str, Any] = {
    "status": _RUN_STATUS_PUBLISHED,
    "published_this_run": False,
    "downstream_trigger_allowed": False,
    "reason": "not_started",
    "metadata": {},
}


def _env_bool(name: str, *, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    value = str(raw).strip().lower()
    if value in {"1", "true", "t", "yes", "y", "on"}:
        return True
    if value in {"0", "false", "f", "no", "n", "off"}:
        return False
    return default


def _env_int(name: str, *, default: int, minimum: int) -> int:
    raw = str(os.environ.get(name) or "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return max(minimum, value)


def _parse_byte_limit(raw: str, *, default: int) -> int:
    text = str(raw or "").strip()
    if not text:
        return default
    units = {
        "gib": 1024**3,
        "gb": 1000**3,
        "mib": 1024**2,
        "mb": 1000**2,
        "kib": 1024,
        "kb": 1000,
        "b": 1,
    }
    lowered = text.lower()
    for suffix, multiplier in units.items():
        if lowered.endswith(suffix):
            number = lowered[: -len(suffix)].strip()
            try:
                return max(0, int(float(number) * multiplier))
            except ValueError:
                return default
    try:
        return max(0, int(float(lowered)))
    except ValueError:
        return default


def _max_candidate_blobs() -> int:
    return _env_int(
        "SILVER_ECONOMIC_CATALYST_MAX_CANDIDATE_BLOBS",
        default=_DEFAULT_MAX_CANDIDATE_BLOBS,
        minimum=1,
    )


def _max_candidate_bytes() -> int:
    return _parse_byte_limit(
        os.environ.get("SILVER_ECONOMIC_CATALYST_MAX_CANDIDATE_BYTES", "256MiB"),
        default=_DEFAULT_MAX_CANDIDATE_BYTES,
    )


def _max_blobs_per_run() -> int:
    return _env_int(
        "SILVER_ECONOMIC_CATALYST_MAX_BLOBS_PER_RUN",
        default=_DEFAULT_MAX_BLOBS_PER_RUN,
        minimum=1,
    )


def _run_budget_seconds() -> int:
    return _env_int(
        "SILVER_ECONOMIC_CATALYST_RUN_BUDGET_SECONDS",
        default=_DEFAULT_RUN_BUDGET_SECONDS,
        minimum=60,
    )


def _required_macro_max_lag_days() -> int:
    return _env_int(
        "SILVER_ECONOMIC_CATALYST_REQUIRED_FIELD_MAX_LAG_DAYS",
        default=5,
        minimum=0,
    )


def _force_full_rebuild_enabled() -> bool:
    return _env_bool("SILVER_ECONOMIC_CATALYST_FORCE_FULL_REBUILD", default=False)


def _macro_observation_columns() -> tuple[str, ...]:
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


def _summarize_macro_observation_freshness(
    frame: pd.DataFrame,
    *,
    observed_at: datetime,
) -> dict[str, Any]:
    required_fields = tuple(constants.FRED_MACRO_OBSERVATION_SERIES.values())
    if frame is None or frame.empty:
        return {
            "status": "empty",
            "requiredFieldMaxLagDays": _required_macro_max_lag_days(),
            "fieldFreshness": {},
            "missingFields": list(required_fields),
            "staleFields": [],
            "latestAsOfDate": None,
        }

    out = frame.copy()
    out["field_name"] = out.get("field_name").astype("string").str.strip()
    out["as_of_date"] = pd.to_datetime(out.get("as_of_date"), errors="coerce").dt.date
    out = out[out["field_name"].isin(required_fields) & out["as_of_date"].notna()].copy()
    max_lag_days = _required_macro_max_lag_days()
    field_freshness: dict[str, dict[str, Any]] = {}
    missing_fields: list[str] = []
    stale_fields: list[str] = []
    latest_dates: list[object] = []
    observed_date = observed_at.astimezone(timezone.utc).date()

    for field_name in required_fields:
        field_rows = out.loc[out["field_name"] == field_name, "as_of_date"]
        if field_rows.empty:
            field_freshness[field_name] = {
                "latestAsOfDate": None,
                "lagDays": None,
                "rowCount": 0,
            }
            missing_fields.append(field_name)
            continue
        latest_as_of_date = max(field_rows.tolist())
        lag_days = (observed_date - latest_as_of_date).days
        row_count = int(len(field_rows))
        field_freshness[field_name] = {
            "latestAsOfDate": latest_as_of_date.isoformat(),
            "lagDays": lag_days,
            "rowCount": row_count,
        }
        latest_dates.append(latest_as_of_date)
        if lag_days > max_lag_days:
            stale_fields.append(field_name)

    status = "ready" if not missing_fields and not stale_fields else "partial"
    latest_as_of_date = max(latest_dates).isoformat() if latest_dates else None
    return {
        "status": status,
        "requiredFieldMaxLagDays": max_lag_days,
        "fieldFreshness": field_freshness,
        "missingFields": missing_fields,
        "staleFields": stale_fields,
        "latestAsOfDate": latest_as_of_date,
    }


def _published_output_paths() -> list[str]:
    return [
        constants.silver_state_table_path("source_events_raw"),
        constants.silver_state_table_path("source_headlines_raw"),
        constants.silver_state_table_path("macro_observations_raw"),
        constants.silver_state_table_path("quarantine"),
        constants.silver_table_path("events"),
        constants.silver_table_path("event_versions"),
        constants.silver_table_path("headlines"),
        constants.silver_table_path("headline_versions"),
        constants.silver_table_path("mentions"),
        constants.silver_table_path("macro_observations"),
    ]


def _run_checkpoint_path(key: str) -> str:
    cleaned = (key or "").strip().replace(" ", "_")
    return f"system/watermarks/runs/{cleaned}.json"


def _load_run_checkpoint_payload(key: str) -> dict[str, Any]:
    if getattr(mdc, "common_storage_client", None) is None:
        return {}
    try:
        payload = mdc.get_common_json_content(_run_checkpoint_path(key))
    except Exception:
        return {}
    return dict(payload) if isinstance(payload, dict) else {}


def _load_run_checkpoint_metadata(key: str) -> dict[str, Any]:
    payload = _load_run_checkpoint_payload(key)
    metadata = payload.get("metadata") if isinstance(payload, dict) else None
    return dict(metadata) if isinstance(metadata, dict) else {}


def _candidate_cache_path() -> str:
    return _run_checkpoint_path(_CANDIDATE_CACHE_KEY)


def _candidate_cache_blob(blob: dict[str, Any]) -> dict[str, Any]:
    cached = {"name": _blob_name(blob)}
    blob_size = _blob_size_bytes(blob)
    if blob_size:
        cached["size"] = blob_size
    etag = blob.get("etag")
    if etag:
        cached["etag"] = etag
    last_modified = blob.get("last_modified")
    if last_modified:
        cached["last_modified"] = str(last_modified)
    return cached


def _load_candidate_blob_cache() -> list[dict[str, Any]]:
    if getattr(mdc, "common_storage_client", None) is None:
        return []
    try:
        payload = mdc.get_common_json_content(_candidate_cache_path())
    except Exception:
        return []
    items = payload.get("items") if isinstance(payload, dict) else None
    if not isinstance(items, list):
        return []
    cached: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in items:
        if not isinstance(item, dict):
            continue
        blob = _candidate_cache_blob(item)
        name = _blob_name(blob)
        if not name or name in seen:
            continue
        seen.add(name)
        cached.append(blob)
    return cached


def _save_candidate_blob_cache(blob_infos: Sequence[dict[str, Any]]) -> None:
    if getattr(mdc, "common_storage_client", None) is None:
        return
    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    for blob in blob_infos:
        cached = _candidate_cache_blob(blob)
        name = _blob_name(cached)
        if not name or name in seen:
            continue
        seen.add(name)
        items.append(cached)
    mdc.save_common_json_content(
        {
            "version": 1,
            "updated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "count": len(items),
            "items": items,
        },
        _candidate_cache_path(),
    )


def _clear_candidate_blob_cache() -> None:
    if getattr(mdc, "common_storage_client", None) is None:
        return
    mdc.save_common_json_content(
        {
            "version": 1,
            "updated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "count": 0,
            "items": [],
        },
        _candidate_cache_path(),
    )


def _set_current_run_outcome(metadata: dict[str, Any]) -> None:
    _CURRENT_RUN_OUTCOME.clear()
    _CURRENT_RUN_OUTCOME.update(
        {
            "status": str(metadata.get("status") or _RUN_STATUS_PUBLISHED).strip() or _RUN_STATUS_PUBLISHED,
            "published_this_run": bool(metadata.get("published_this_run")),
            "downstream_trigger_allowed": bool(metadata.get("downstream_trigger_allowed")),
            "reason": str(metadata.get("reason") or "none").strip() or "none",
            "metadata": dict(metadata),
        }
    )


def _current_run_outcome() -> dict[str, Any]:
    return {
        "status": _CURRENT_RUN_OUTCOME.get("status"),
        "published_this_run": bool(_CURRENT_RUN_OUTCOME.get("published_this_run")),
        "downstream_trigger_allowed": bool(_CURRENT_RUN_OUTCOME.get("downstream_trigger_allowed")),
        "reason": _CURRENT_RUN_OUTCOME.get("reason"),
        "metadata": dict(_CURRENT_RUN_OUTCOME.get("metadata") or {}),
    }


def _write_system_health_marker_for_current_run(write_marker_fn, *, job_name: str) -> bool:
    return bool(
        write_marker_fn(
            layer="silver",
            domain="economic-catalyst",
            job_name=job_name,
            metadata=dict(_current_run_outcome().get("metadata") or {}),
        )
    )


def _trigger_gold_if_current_run_published(trigger_fn) -> None:
    outcome = _current_run_outcome()
    metadata = dict(outcome.get("metadata") or {})
    if not outcome.get("downstream_trigger_allowed"):
        mdc.write_line(
            "silver_economic_catalyst_downstream_trigger_suppressed "
            f"status={metadata.get('status') or outcome.get('status') or _RUN_STATUS_PARTIAL_CHECKPOINT} "
            f"reason={metadata.get('reason') or outcome.get('reason') or 'none'} "
            f"staged_backlog_blob_count={int(metadata.get('staged_backlog_blob_count') or 0)} "
            f"remaining_candidate_blob_count={int(metadata.get('remaining_candidate_blob_count') or 0)} "
            f"published_this_run={str(bool(metadata.get('published_this_run'))).lower()}"
        )
        return
    trigger_fn()


def _blob_name(blob: dict[str, Any]) -> str:
    return str(blob.get("name") or "").strip()


def _blob_size_bytes(blob: dict[str, Any]) -> int:
    for key in ("size", "content_length", "contentLength", "Content-Length"):
        raw = blob.get(key)
        if raw is None:
            continue
        try:
            return max(0, int(raw))
        except (TypeError, ValueError):
            continue
    return 0


def _candidate_bytes(blob_infos: Sequence[dict[str, Any]]) -> int:
    return sum(_blob_size_bytes(blob) for blob in blob_infos)


def _classify_bronze_blobs(blob_infos: Sequence[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    raw_blobs: list[dict[str, Any]] = []
    manifest_blobs: list[dict[str, Any]] = []
    seen_raw: set[str] = set()
    seen_manifests: set[str] = set()
    for blob in blob_infos:
        item = dict(blob)
        name = _blob_name(item)
        if not name:
            continue
        if name.endswith("manifest.json"):
            if name in seen_manifests:
                continue
            seen_manifests.add(name)
            manifest_blobs.append(item)
        elif name.endswith(".json"):
            if name in seen_raw:
                continue
            seen_raw.add(name)
            raw_blobs.append(item)
    return raw_blobs, manifest_blobs


def _candidate_source_name(blob: dict[str, Any]) -> str:
    name = _blob_name(blob).replace("\\", "/")
    marker = "/raw/"
    if marker in name:
        tail = name.split(marker, 1)[1]
        source_name = tail.split("/", 1)[0].strip()
        if source_name:
            return source_name
    return "unknown"


def _candidate_source_counts(blob_infos: Sequence[dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for blob in blob_infos:
        source_name = _candidate_source_name(blob)
        counts[source_name] = counts.get(source_name, 0) + 1
    return counts


def _candidate_source_bytes(blob_infos: Sequence[dict[str, Any]]) -> dict[str, int]:
    sizes: dict[str, int] = {}
    for blob in blob_infos:
        source_name = _candidate_source_name(blob)
        sizes[source_name] = sizes.get(source_name, 0) + _blob_size_bytes(blob)
    return sizes


def _format_count_map(items: dict[str, int]) -> str:
    return ",".join(f"{key}={items[key]}" for key in sorted(items)) or "none"


def _candidate_replay_sort_key(blob: dict[str, Any]) -> tuple[int, datetime, str]:
    parsed = blob_last_modified_utc(blob)
    if parsed is None:
        parsed = datetime.min.replace(tzinfo=timezone.utc)
    return constants.SOURCE_PRIORITY.get(_candidate_source_name(blob), 999), parsed, _blob_name(blob)


def _select_run_candidate_blobs(
    candidate_blobs: Sequence[dict[str, Any]],
    *,
    max_blobs_per_run: int,
    max_bytes_per_run: int,
) -> tuple[list[dict[str, Any]], int, int]:
    ordered = sorted((dict(blob) for blob in candidate_blobs), key=_candidate_replay_sort_key)
    selected: list[dict[str, Any]] = []
    selected_bytes = 0
    max_blobs = max(1, int(max_blobs_per_run))
    for blob in ordered:
        if len(selected) >= max_blobs:
            break
        blob_size = _blob_size_bytes(blob)
        if selected and max_bytes_per_run > 0 and selected_bytes + blob_size > max_bytes_per_run:
            break
        selected.append(blob)
        selected_bytes += blob_size
    return selected, max(0, len(ordered) - len(selected)), selected_bytes


def _manifest_sort_key(blob: dict[str, Any]) -> tuple[datetime, str]:
    parsed = blob_last_modified_utc(blob)
    if parsed is None:
        parsed = datetime.min.replace(tzinfo=timezone.utc)
    return parsed, _blob_name(blob)


def _latest_manifest_batch_paths(*, client, manifest_blobs: Sequence[dict[str, Any]]) -> tuple[list[str], str | None]:
    for manifest_blob in sorted(manifest_blobs, key=_manifest_sort_key, reverse=True):
        manifest_path = _blob_name(manifest_blob)
        if not manifest_path:
            continue
        try:
            raw = mdc.read_raw_bytes(manifest_path, client=client)
            payload = json.loads(bytes(raw).decode("utf-8"))
        except Exception as exc:
            mdc.write_warning(
                "Economic catalyst silver bootstrap skipped unreadable bronze manifest: "
                f"path={manifest_path} error={type(exc).__name__}: {exc}"
            )
            continue
        if isinstance(payload, dict):
            paths = manifest_batch_paths(payload)
            if paths:
                return paths, manifest_path
    return [], None


def _load_bronze_candidate_feed() -> list[dict[str, Any]]:
    items = _load_run_checkpoint_payload(constants.SILVER_CANDIDATE_FEED_KEY).get("items")
    if not isinstance(items, list):
        return []
    feed: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in items:
        if not isinstance(item, dict):
            continue
        blob = _candidate_cache_blob(item)
        name = _blob_name(blob)
        if not name or name in seen:
            continue
        seen.add(name)
        feed.append(blob)
    return feed


def _candidate_blob_infos(
    *,
    client,
    watermarks: dict[str, object],
    last_success,
    force_full_rebuild: bool = False,
) -> tuple[list[dict], int, str]:
    if force_full_rebuild:
        all_blobs = load_blob_infos(client=client, prefix=constants.BRONZE_ROOT_PREFIX)
        raw_blobs, _manifest_blobs = _classify_bronze_blobs(all_blobs)
        return raw_blobs, 0, "force_full_rebuild"

    bootstrap_required = not watermarks or last_success is None
    if bootstrap_required:
        all_blobs = load_blob_infos(client=client, prefix=constants.BRONZE_ROOT_PREFIX)
        raw_blobs, manifest_blobs = _classify_bronze_blobs(all_blobs)
        batch_paths, manifest_path = _latest_manifest_batch_paths(client=client, manifest_blobs=manifest_blobs)
        if not batch_paths:
            return [], len(raw_blobs), "bootstrap_no_manifest"
        by_name = {_blob_name(blob): blob for blob in raw_blobs}
        candidates = [dict(by_name.get(path) or {"name": path}) for path in batch_paths]
        return candidates, max(0, len(raw_blobs) - len(candidates)), f"latest_manifest:{manifest_path}"

    cached_candidates = _load_candidate_blob_cache()
    bronze_feed_candidates = _load_bronze_candidate_feed()
    raw_blobs: list[dict[str, Any]]
    if cached_candidates or bronze_feed_candidates:
        raw_blobs, _manifest_blobs = _classify_bronze_blobs([*cached_candidates, *bronze_feed_candidates])
        mode = "candidate_cache"
        if bronze_feed_candidates:
            mode = f"{mode}+bronze_feed" if cached_candidates else "bronze_feed"
    else:
        all_blobs = load_blob_infos(client=client, prefix=constants.BRONZE_ROOT_PREFIX)
        raw_blobs, _manifest_blobs = _classify_bronze_blobs(all_blobs)
        mode = "watermark_full_scan"

    candidates: list[dict] = []
    skipped = 0
    for blob in raw_blobs:
        name = _blob_name(blob)
        watermark_key = normalize_watermark_blob_name(name)
        prior = watermarks.get(watermark_key)
        if should_process_blob_since_last_success(blob, prior_signature=prior, last_success_at=last_success):
            candidates.append(blob)
        else:
            skipped += 1
    return candidates, skipped, mode


def _pending_candidate_blob_infos(
    *,
    candidate_blobs: Sequence[dict[str, Any]],
    successful_blob_names: set[str],
) -> list[dict[str, Any]]:
    pending: list[dict[str, Any]] = []
    seen: set[str] = set()
    for blob in candidate_blobs:
        name = _blob_name(blob)
        if not name or name in seen or name in successful_blob_names:
            continue
        seen.add(name)
        pending.append(dict(blob))
    return pending


def _enforce_candidate_limits(
    *,
    candidate_blobs: Sequence[dict[str, Any]],
    force_full_rebuild: bool,
    candidate_bytes: int | None = None,
    max_blobs: int | None = None,
    max_bytes: int | None = None,
    candidate_source_counts: dict[str, int] | None = None,
) -> tuple[int, int, int]:
    candidate_bytes = _candidate_bytes(candidate_blobs) if candidate_bytes is None else candidate_bytes
    max_blobs = _max_candidate_blobs() if max_blobs is None else max_blobs
    max_bytes = _max_candidate_bytes() if max_bytes is None else max_bytes
    if force_full_rebuild:
        return candidate_bytes, max_blobs, max_bytes
    if len(candidate_blobs) > max_blobs or candidate_bytes > max_bytes:
        candidate_source_counts = candidate_source_counts or _candidate_source_counts(candidate_blobs)
        raise RuntimeError(
            "silver_economic_catalyst_candidate_limit_exceeded: "
            f"candidate_blobs={len(candidate_blobs)} candidate_bytes={candidate_bytes} "
            f"candidate_sources={_format_count_map(candidate_source_counts)} "
            f"max_candidate_blobs={max_blobs} max_candidate_bytes={max_bytes} "
            "set SILVER_ECONOMIC_CATALYST_FORCE_FULL_REBUILD=true for an explicit full rebuild"
        )
    return candidate_bytes, max_blobs, max_bytes


def _processed_state_record_for_batch(*, batch: dict[str, Any], output_paths: Sequence[str]) -> dict[str, Any]:
    source_name = str(batch.get("source_name") or "unknown").strip()
    dataset_name = str(batch.get("dataset_name") or "unknown").strip()
    source_blob_name = str(batch.get("__source_blob_name") or "").strip()
    entity_key = make_entity_key(
        domain=_PROCESSED_STATE_DOMAIN,
        bucket=source_name,
        entity_id=f"{source_name}:{dataset_name}",
    )
    payload = {
        key: value
        for key, value in batch.items()
        if key not in {"__source_blob_name", "fetched_at", "ingested_at", "run_id", "silver_run_id"}
    }
    return build_processed_state_record(
        domain=_PROCESSED_STATE_DOMAIN,
        bucket=source_name,
        entity_key=entity_key,
        sub_domain=dataset_name,
        processor_version=_PROCESSED_STATE_PROCESSOR_VERSION,
        source_frame=pd.DataFrame([{"payload_json": json.dumps(payload, sort_keys=True, default=str)}]),
        source_blob={"name": source_blob_name},
        output_paths=output_paths,
    )


def _mark_successful_blob_watermarks(
    *,
    watermarks: dict[str, object],
    blob_infos: Sequence[dict[str, Any]],
    successful_blob_names: set[str],
) -> int:
    updated = 0
    for blob in blob_infos:
        blob_name = str(blob.get("name") or "")
        if blob_name not in successful_blob_names:
            continue
        watermarks[normalize_watermark_blob_name(blob_name)] = {
            "etag": blob.get("etag"),
            "last_modified": str(blob.get("last_modified") or ""),
        }
        updated += 1
    return updated


def _checkpoint_successful_blobs(
    *,
    watermarks: dict[str, object],
    blob_infos: Sequence[dict[str, Any]],
    successful_blob_names: set[str],
    metadata: dict[str, Any],
) -> int:
    checkpointed_blob_count = _mark_successful_blob_watermarks(
        watermarks=watermarks,
        blob_infos=blob_infos,
        successful_blob_names=successful_blob_names,
    )
    if checkpointed_blob_count:
        save_watermarks(_WATERMARK_KEY, watermarks)
        save_last_success(
            _RUN_CHECKPOINT_KEY,
            when=datetime.now(timezone.utc),
            metadata=dict(metadata),
        )
    return checkpointed_blob_count


def _non_null_type_counts(frame: pd.DataFrame, columns: Sequence[str]) -> dict[str, dict[str, int]]:
    counts: dict[str, dict[str, int]] = {}
    if frame is None or frame.empty:
        return counts
    for column in columns:
        if column not in frame.columns:
            continue
        column_counts: dict[str, int] = {}
        for value in frame[column].tolist():
            try:
                if bool(pd.isna(value)):
                    continue
            except (TypeError, ValueError):
                pass
            type_name = type(value).__name__
            column_counts[type_name] = column_counts.get(type_name, 0) + 1
        counts[column] = column_counts
    return counts


def _write_source_events_raw_snapshot(*, silver_client: Any, source_events: pd.DataFrame) -> None:
    try:
        write_parquet_snapshot(
            client=silver_client,
            path=constants.silver_state_table_path("source_events_raw"),
            frame=source_events,
        )
    except Exception as exc:
        type_counts = _non_null_type_counts(
            source_events,
            ("effective_at", "published_at", "source_updated_at", "ingested_at"),
        )
        mdc.write_error(
            "silver_economic_catalyst_source_events_raw_write_failed "
            f"error={type(exc).__name__}: {exc} "
            f"datetime_column_type_counts={json.dumps(type_counts, sort_keys=True)}"
        )
        raise


def _write_silver_outputs(
    *,
    silver_client: Any,
    source_events: pd.DataFrame,
    source_headlines: pd.DataFrame,
    macro_observations: pd.DataFrame,
    quarantine: pd.DataFrame,
    extra_metadata: dict[str, Any],
) -> dict[str, pd.DataFrame]:
    canonical = canonicalize_source_state(
        source_events=source_events,
        source_headlines=source_headlines,
        existing_quarantine=quarantine,
    )

    _write_source_events_raw_snapshot(silver_client=silver_client, source_events=source_events)
    write_parquet_snapshot(
        client=silver_client,
        path=constants.silver_state_table_path("source_headlines_raw"),
        frame=source_headlines,
    )
    write_parquet_snapshot(
        client=silver_client,
        path=constants.silver_state_table_path("macro_observations_raw"),
        frame=macro_observations,
    )
    write_parquet_snapshot(
        client=silver_client,
        path=constants.silver_state_table_path("quarantine"),
        frame=quarantine,
    )

    for table_name in ("events", "event_versions", "headlines", "headline_versions", "mentions", "macro_observations", "quarantine"):
        if table_name == "macro_observations":
            frame = macro_observations
        else:
            frame = canonical[table_name] if table_name != "quarantine" else quarantine
        write_parquet_snapshot(client=silver_client, path=constants.silver_table_path(table_name), frame=frame)

    write_domain_artifact(
        client=silver_client,
        layer="silver",
        job_name=constants.SILVER_JOB_NAME,
        run_id=str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip(),
        tables={
            "source_events_raw": source_events,
            "source_headlines_raw": source_headlines,
            "events": canonical["events"],
            "event_versions": canonical["event_versions"],
            "headlines": canonical["headlines"],
            "headline_versions": canonical["headline_versions"],
            "mentions": canonical["mentions"],
            "macro_observations": macro_observations,
            "quarantine": quarantine,
        },
        extra_metadata=extra_metadata,
    )
    return canonical


def main() -> int:
    mdc.log_environment_diagnostics()
    config = EconomicCatalystConfig.from_env()
    bronze_client = mdc.get_storage_client(config.bronze_container)
    silver_client = mdc.get_storage_client(config.silver_container)
    if bronze_client is None or silver_client is None:
        raise RuntimeError("Economic catalyst silver requires both bronze and silver storage clients.")

    _set_current_run_outcome(
        {
            "status": _RUN_STATUS_PARTIAL_CHECKPOINT,
            "reason": "not_started",
            "published_this_run": False,
            "downstream_trigger_allowed": False,
        }
    )
    run_started = time.monotonic()
    run_budget_seconds = _run_budget_seconds()
    watermarks = load_watermarks(_WATERMARK_KEY)
    last_success = load_last_success(_RUN_CHECKPOINT_KEY)
    force_full_rebuild = _force_full_rebuild_enabled()
    staged_blob_infos_before = list_staged_checkpoint_blob_infos(client=silver_client)
    all_candidate_blobs, skipped, bootstrap_mode = _candidate_blob_infos(
        client=bronze_client,
        watermarks=watermarks,
        last_success=last_success,
        force_full_rebuild=force_full_rebuild,
    )
    total_candidate_bytes = _candidate_bytes(all_candidate_blobs)
    max_candidate_blobs = _max_candidate_blobs()
    max_candidate_bytes = _max_candidate_bytes()
    max_blobs_per_run = _max_blobs_per_run()
    total_candidate_source_counts = _candidate_source_counts(all_candidate_blobs)
    total_candidate_source_bytes = _candidate_source_bytes(all_candidate_blobs)
    mdc.write_line(
        "silver_economic_catalyst_candidate_precheck "
        f"candidate_blob_count={len(all_candidate_blobs)} candidate_bytes={total_candidate_bytes} "
        f"candidate_sources={_format_count_map(total_candidate_source_counts)} "
        f"candidate_source_bytes={_format_count_map(total_candidate_source_bytes)} "
        f"bootstrap_mode={bootstrap_mode} skipped_checkpoint={skipped} watermark_count={len(watermarks)} "
        f"last_success_present={str(last_success is not None).lower()} "
        f"staged_checkpoint_blob_count={len(staged_blob_infos_before)} "
        f"max_candidate_blobs={max_candidate_blobs} max_candidate_bytes={max_candidate_bytes} "
        f"max_blobs_per_run={max_blobs_per_run} run_budget_seconds={run_budget_seconds} "
        f"force_full_rebuild={str(force_full_rebuild).lower()}"
    )
    candidate_blobs, remaining_candidate_blobs, candidate_bytes = _select_run_candidate_blobs(
        all_candidate_blobs,
        max_blobs_per_run=max_blobs_per_run,
        max_bytes_per_run=max_candidate_bytes,
    )
    candidate_source_counts = _candidate_source_counts(candidate_blobs)
    candidate_source_bytes = _candidate_source_bytes(candidate_blobs)
    candidate_bytes, _max_selected_blobs, max_candidate_bytes = _enforce_candidate_limits(
        candidate_blobs=candidate_blobs,
        force_full_rebuild=force_full_rebuild,
        candidate_bytes=candidate_bytes,
        max_blobs=max_blobs_per_run,
        max_bytes=max_candidate_bytes,
        candidate_source_counts=candidate_source_counts,
    )
    mdc.write_line(
        "silver_economic_catalyst_candidates "
        f"candidate_blob_count={len(candidate_blobs)} candidate_bytes={candidate_bytes} "
        f"total_candidate_blob_count={len(all_candidate_blobs)} total_candidate_bytes={total_candidate_bytes} "
        f"remaining_candidate_blob_count={remaining_candidate_blobs} "
        f"candidate_sources={_format_count_map(candidate_source_counts)} "
        f"bootstrap_mode={bootstrap_mode} skipped_checkpoint={skipped} "
        f"staged_checkpoint_blob_count={len(staged_blob_infos_before)} "
        f"max_candidate_blobs={max_candidate_blobs} max_candidate_bytes={max_candidate_bytes} "
        f"max_blobs_per_run={max_blobs_per_run} run_budget_seconds={run_budget_seconds} "
        f"force_full_rebuild={str(force_full_rebuild).lower()}"
    )
    if not all_candidate_blobs and not staged_blob_infos_before:
        job_status, exit_code = resolve_job_run_status(failed_count=0, warning_count=0)
        metadata = {
            "status": _RUN_STATUS_PUBLISHED,
            "job_status": job_status,
            "reason": "no_candidates",
            "published_this_run": False,
            "downstream_trigger_allowed": False,
            "candidate_blob_count": 0,
            "candidate_bytes": 0,
            "total_candidate_blob_count": 0,
            "total_candidate_bytes": total_candidate_bytes,
            "remaining_candidate_blob_count": 0,
            "candidate_sources": {},
            "candidate_source_bytes": {},
            "bootstrap_mode": bootstrap_mode,
            "skipped_blob_count": skipped,
            "skipped_processed_state": 0,
            "changed_source_count": 0,
            "parsed_blob_count": 0,
            "max_blobs_per_run": max_blobs_per_run,
            "max_candidate_bytes": max_candidate_bytes,
            "force_full_rebuild": force_full_rebuild,
            "run_budget_seconds": run_budget_seconds,
            "run_budget_exhausted": False,
            "staged_blobs_committed": 0,
            "staged_checkpoint_blob_count": 0,
            "staged_backlog_blob_count": 0,
            "publication_duration_seconds": 0.0,
            "candidate_cache_blob_count": 0,
        }
        _set_current_run_outcome(metadata)
        _clear_candidate_blob_cache()
        save_last_success(_RUN_CHECKPOINT_KEY, when=datetime.now(timezone.utc), metadata=metadata)
        mdc.write_line("Economic catalyst silver skipped: no changed bronze raw blobs.")
        return 0
    if all_candidate_blobs and not candidate_blobs:
        raise RuntimeError(
            "silver_economic_catalyst_candidate_limit_exceeded: no Bronze blobs fit the configured "
            f"per-run limits max_blobs_per_run={max_blobs_per_run} max_candidate_bytes={max_candidate_bytes}"
        )

    processed_state_active = processed_state_enabled() and getattr(mdc, "common_storage_client", None) is not None
    processed_state = load_processed_state(_PROCESSED_STATE_DOMAIN) if processed_state_active else None
    processed_state_index = build_processed_state_index(processed_state) if processed_state_active else None
    processed_state_updates: list[dict] = []
    processed_state_stats = new_processed_state_stats()
    force_processed_state = processed_state_force_rebuild() or force_full_rebuild
    mdc.write_line(
        "silver_economic_catalyst_replay_guard "
        f"processed_state_active={str(processed_state_active).lower()} "
        f"processed_state_loaded={str(processed_state is not None).lower()} "
        f"force_processed_state={str(force_processed_state).lower()} "
        f"force_full_rebuild={str(force_full_rebuild).lower()}"
    )

    output_paths = _published_output_paths()
    staged_blob_paths_seen = {
        str(blob.get("name") or "").strip()
        for blob in staged_blob_infos_before
        if str(blob.get("name") or "").strip()
    }
    successful_blob_names: set[str] = set()
    parsed_blob_count = 0
    changed_source_count = 0
    completed_candidate_blob_count = 0
    run_budget_exhausted = False
    for blob_index, blob in enumerate(candidate_blobs, start=1):
        if time.monotonic() - run_started >= run_budget_seconds:
            run_budget_exhausted = True
            mdc.write_line(
                "silver_economic_catalyst_run_budget "
                f"status=stopping elapsed_seconds={time.monotonic() - run_started:.2f} "
                f"run_budget_seconds={run_budget_seconds} next_blob_index={blob_index}"
            )
            break

        blob_name = _blob_name(blob)
        batches = list(iter_json_batches(client=bronze_client, blob_infos=[blob]))
        if not batches:
            mdc.write_warning(
                "silver_economic_catalyst_blob_read_skipped "
                f"blob_name={blob_name or '-'} blob_index={blob_index} reason=empty_or_unreadable_payload"
            )
            continue

        batch = dict(batches[0])
        source_blob_name = str(batch.get("__source_blob_name") or blob_name).strip()
        if source_blob_name:
            batch["__source_blob_name"] = source_blob_name
        batch["silver_run_id"] = str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip()
        parsed_blob_count += 1
        current_state = _processed_state_record_for_batch(batch=batch, output_paths=output_paths)
        if processed_state_index is not None:
            should_process, reason = should_process_entity(
                current_state,
                processed_state_index.get(str(current_state.get("entity_key") or "")),
                force_reprocess=force_processed_state,
            )
            record_processed_state_decision(
                processed_state_stats,
                should_process=should_process,
                reason=reason,
            )
            if not should_process:
                completed_candidate_blob_count += 1
                remaining_after_checkpoint = remaining_candidate_blobs + max(
                    0,
                    len(candidate_blobs) - completed_candidate_blob_count,
                )
                checkpoint_metadata = {
                    "status": _RUN_STATUS_PARTIAL_CHECKPOINT,
                    "job_status": "succeeded",
                    "reason": "processed_state_skip",
                    "published_this_run": False,
                    "downstream_trigger_allowed": False,
                    "candidate_blob_count": len(candidate_blobs),
                    "candidate_bytes": candidate_bytes,
                    "total_candidate_blob_count": len(all_candidate_blobs),
                    "total_candidate_bytes": total_candidate_bytes,
                    "remaining_candidate_blob_count": remaining_after_checkpoint,
                    "candidate_sources": dict(candidate_source_counts),
                    "candidate_source_bytes": dict(candidate_source_bytes),
                    "bootstrap_mode": bootstrap_mode,
                    "skipped_blob_count": skipped,
                    "skipped_processed_state": processed_state_stats["entities_skipped_state"],
                    "changed_source_count": changed_source_count,
                    "parsed_blob_count": parsed_blob_count,
                    "max_blobs_per_run": max_blobs_per_run,
                    "max_candidate_bytes": max_candidate_bytes,
                    "force_full_rebuild": force_full_rebuild,
                    "run_budget_seconds": run_budget_seconds,
                    "run_budget_exhausted": False,
                    "staged_blobs_committed": changed_source_count,
                    "staged_checkpoint_blob_count": len(staged_blob_paths_seen),
                    "staged_backlog_blob_count": len(staged_blob_paths_seen),
                    "publication_duration_seconds": 0.0,
                }
                _checkpoint_successful_blobs(
                    watermarks=watermarks,
                    blob_infos=[blob],
                    successful_blob_names={source_blob_name} if source_blob_name else set(),
                    metadata=checkpoint_metadata,
                )
                if source_blob_name:
                    successful_blob_names.add(source_blob_name)
                continue

        new_source_events, new_source_headlines, new_quarantine = parse_raw_batches_to_source_frames([batch])
        new_macro_observations, macro_quarantine = parse_macro_observation_batches([batch])
        if not macro_quarantine.empty:
            new_quarantine = pd.concat([new_quarantine, macro_quarantine], ignore_index=True, sort=False)
        staged_path = write_staged_checkpoint(
            client=silver_client,
            source_blob_name=source_blob_name or blob_name,
            source_events=new_source_events,
            source_headlines=new_source_headlines,
            macro_observations=new_macro_observations,
            quarantine=new_quarantine,
        )
        staged_blob_paths_seen.add(staged_path)
        processed_state_updates.append(current_state)
        changed_source_count += 1
        completed_candidate_blob_count += 1

        if processed_state_active:
            processed_state = merge_processed_state_updates(processed_state, [current_state])
            save_processed_state(_PROCESSED_STATE_DOMAIN, processed_state)
            processed_state_index = build_processed_state_index(processed_state)

        remaining_after_checkpoint = remaining_candidate_blobs + max(
            0,
            len(candidate_blobs) - completed_candidate_blob_count,
        )
        checkpoint_metadata = {
            "status": _RUN_STATUS_PARTIAL_CHECKPOINT,
            "job_status": "succeeded",
            "reason": "staged_checkpoint",
            "published_this_run": False,
            "downstream_trigger_allowed": False,
            "candidate_blob_count": len(candidate_blobs),
            "candidate_bytes": candidate_bytes,
            "total_candidate_blob_count": len(all_candidate_blobs),
            "total_candidate_bytes": total_candidate_bytes,
            "remaining_candidate_blob_count": remaining_after_checkpoint,
            "candidate_sources": dict(candidate_source_counts),
            "candidate_source_bytes": dict(candidate_source_bytes),
            "bootstrap_mode": bootstrap_mode,
            "skipped_blob_count": skipped,
            "skipped_processed_state": processed_state_stats["entities_skipped_state"],
            "changed_source_count": changed_source_count,
            "parsed_blob_count": parsed_blob_count,
            "max_blobs_per_run": max_blobs_per_run,
            "max_candidate_bytes": max_candidate_bytes,
            "force_full_rebuild": force_full_rebuild,
            "run_budget_seconds": run_budget_seconds,
            "run_budget_exhausted": False,
            "staged_blobs_committed": changed_source_count,
            "staged_checkpoint_blob_count": len(staged_blob_paths_seen),
            "staged_backlog_blob_count": len(staged_blob_paths_seen),
            "publication_duration_seconds": 0.0,
        }
        checkpointed_blob_count = _checkpoint_successful_blobs(
            watermarks=watermarks,
            blob_infos=[blob],
            successful_blob_names={source_blob_name} if source_blob_name else set(),
            metadata=checkpoint_metadata,
        )
        if source_blob_name:
            successful_blob_names.add(source_blob_name)
        mdc.write_line(
            "silver_economic_catalyst_stage_commit "
            f"blob_index={blob_index} checkpointed_blob_count={checkpointed_blob_count} "
            f"parsed_blob_count={parsed_blob_count} staged_blobs_committed={changed_source_count} "
            f"staged_backlog_blob_count={len(staged_blob_paths_seen)} "
            f"remaining_candidate_blob_count={remaining_after_checkpoint} "
            f"source_event_rows={len(new_source_events)} source_headline_rows={len(new_source_headlines)} "
            f"macro_observation_rows={len(new_macro_observations)} "
            f"quarantine_rows={len(new_quarantine)}"
        )

    staged_blob_infos_after = list_staged_checkpoint_blob_infos(client=silver_client)
    remaining_candidate_after_run = remaining_candidate_blobs + max(
        0,
        len(candidate_blobs) - completed_candidate_blob_count,
    )
    publication_duration_seconds = 0.0
    published_this_run = False
    downstream_trigger_allowed = False
    source_events = pd.DataFrame(columns=list(constants.INTERNAL_SOURCE_EVENT_COLUMNS))
    source_headlines = pd.DataFrame(columns=list(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS))
    macro_observations = pd.DataFrame(columns=list(_macro_observation_columns()))
    quarantine = pd.DataFrame(columns=list(constants.QUARANTINE_COLUMNS))
    canonical: dict[str, pd.DataFrame] | None = None
    macro_observation_freshness: dict[str, Any] = _summarize_macro_observation_freshness(
        macro_observations,
        observed_at=datetime.now(timezone.utc),
    )
    publication_status = _RUN_STATUS_PUBLISHED if remaining_candidate_after_run == 0 else _RUN_STATUS_PARTIAL_CHECKPOINT
    publication_reason = (
        "none"
        if remaining_candidate_after_run == 0
        else "run_budget_exhausted" if run_budget_exhausted else "remaining_backlog"
    )

    if staged_blob_infos_after:
        publication_started = time.monotonic()
        source_events = load_parquet_snapshot(
            client=silver_client,
            path=constants.silver_state_table_path("source_events_raw"),
            columns=constants.INTERNAL_SOURCE_EVENT_COLUMNS,
        )
        source_headlines = load_parquet_snapshot(
            client=silver_client,
            path=constants.silver_state_table_path("source_headlines_raw"),
            columns=constants.INTERNAL_SOURCE_HEADLINE_COLUMNS,
        )
        macro_observations = load_parquet_snapshot(
            client=silver_client,
            path=constants.silver_state_table_path("macro_observations_raw"),
            columns=_macro_observation_columns(),
        )
        quarantine = load_parquet_snapshot(
            client=silver_client,
            path=constants.silver_state_table_path("quarantine"),
            columns=constants.QUARANTINE_COLUMNS,
        )
        staged_source_events, staged_source_headlines, staged_macro_observations, staged_quarantine, staged_paths = load_staged_checkpoint_frames_with_macro(
            client=silver_client,
            blob_infos=staged_blob_infos_after,
        )
        source_events, source_headlines, quarantine = dedupe_source_frames(
            existing_source_events=source_events,
            existing_source_headlines=source_headlines,
            existing_quarantine=quarantine,
            new_source_events=staged_source_events,
            new_source_headlines=staged_source_headlines,
            new_quarantine=staged_quarantine,
        )
        macro_observations, macro_conflict_quarantine = dedupe_macro_observations_with_quarantine(
            existing_macro_observations=macro_observations,
            new_macro_observations=staged_macro_observations,
        )
        if not macro_conflict_quarantine.empty:
            _events, _headlines, quarantine = dedupe_source_frames(
                existing_source_events=pd.DataFrame(columns=list(constants.INTERNAL_SOURCE_EVENT_COLUMNS)),
                existing_source_headlines=pd.DataFrame(columns=list(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS)),
                existing_quarantine=quarantine,
                new_source_events=pd.DataFrame(columns=list(constants.INTERNAL_SOURCE_EVENT_COLUMNS)),
                new_source_headlines=pd.DataFrame(columns=list(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS)),
                new_quarantine=macro_conflict_quarantine,
            )
        canonical = _write_silver_outputs(
            silver_client=silver_client,
            source_events=source_events,
            source_headlines=source_headlines,
            macro_observations=macro_observations,
            quarantine=quarantine,
            extra_metadata={
                "status": publication_status,
                "reason": publication_reason,
                "candidateBlobCount": len(candidate_blobs),
                "candidateBytes": candidate_bytes,
                "totalCandidateBlobCount": len(all_candidate_blobs),
                "totalCandidateBytes": total_candidate_bytes,
                "remainingCandidateBlobCount": remaining_candidate_after_run,
                "candidateSources": dict(candidate_source_counts),
                "candidateSourceBytes": dict(candidate_source_bytes),
                "bootstrapMode": bootstrap_mode,
                "parsedBlobCount": parsed_blob_count,
                "macroObservationRows": len(macro_observations),
                "macroObservationFreshness": macro_observation_freshness,
                "skippedBlobCount": skipped,
                "skippedProcessedState": processed_state_stats["entities_skipped_state"],
                "maxBlobsPerRun": max_blobs_per_run,
                "runBudgetSeconds": run_budget_seconds,
                "stagedBlobCount": len(staged_paths),
                "stagedBlobsCommitted": changed_source_count,
                "publishedThisRun": True,
                "downstreamTriggerAllowed": remaining_candidate_after_run == 0,
            },
        )
        macro_observation_freshness = _summarize_macro_observation_freshness(
            macro_observations,
            observed_at=datetime.now(timezone.utc),
        )
        deleted_staged_blob_count = 0
        if remaining_candidate_after_run == 0:
            deleted_staged_blob_count = clear_staged_checkpoint_payloads(client=silver_client)
        publication_duration_seconds = time.monotonic() - publication_started
        published_this_run = True
        downstream_trigger_allowed = remaining_candidate_after_run == 0
        mdc.write_line(
            "silver_economic_catalyst_publication "
            f"status={publication_status} reason={publication_reason} staged_blob_count={len(staged_paths)} "
            f"deleted_staged_blob_count={deleted_staged_blob_count} "
            f"publication_duration_seconds={publication_duration_seconds:.2f} "
            f"source_event_rows={len(source_events)} source_headline_rows={len(source_headlines)} "
            f"macro_observation_rows={len(macro_observations)} "
            f"macro_freshness_status={macro_observation_freshness.get('status') or 'unknown'} "
            f"event_rows={len(canonical['events'])} headline_rows={len(canonical['headlines'])} "
            f"quarantine_rows={len(quarantine)}"
        )

    warning_count = 0 if quarantine.empty else len(quarantine)
    job_status, exit_code = resolve_job_run_status(failed_count=0, warning_count=warning_count if published_this_run else 0)
    if published_this_run:
        status = publication_status
        reason = publication_reason
        staged_backlog_blob_count = 0 if remaining_candidate_after_run == 0 else len(staged_blob_infos_after)
    elif remaining_candidate_after_run > 0:
        status = _RUN_STATUS_PARTIAL_CHECKPOINT
        reason = "run_budget_exhausted" if run_budget_exhausted else "remaining_backlog"
        staged_backlog_blob_count = len(staged_blob_infos_after)
    else:
        status = _RUN_STATUS_PUBLISHED
        reason = "no_changes_to_publish"
        staged_backlog_blob_count = len(staged_blob_infos_after)

    metadata = {
        "status": status,
        "job_status": job_status,
        "reason": reason,
        "published_this_run": published_this_run,
        "downstream_trigger_allowed": downstream_trigger_allowed,
        "candidate_blob_count": len(candidate_blobs),
        "candidate_bytes": candidate_bytes,
        "total_candidate_blob_count": len(all_candidate_blobs),
        "total_candidate_bytes": total_candidate_bytes,
        "remaining_candidate_blob_count": remaining_candidate_after_run,
        "candidate_sources": dict(candidate_source_counts),
        "candidate_source_bytes": dict(candidate_source_bytes),
        "bootstrap_mode": bootstrap_mode,
        "skipped_blob_count": skipped,
        "skipped_processed_state": processed_state_stats["entities_skipped_state"],
        "changed_source_count": changed_source_count,
        "parsed_blob_count": parsed_blob_count,
        "max_blobs_per_run": max_blobs_per_run,
        "max_candidate_bytes": max_candidate_bytes,
        "force_full_rebuild": force_full_rebuild,
        "run_budget_seconds": run_budget_seconds,
        "run_budget_exhausted": run_budget_exhausted,
        "staged_blobs_committed": changed_source_count,
        "staged_checkpoint_blob_count": len(staged_blob_infos_before),
        "staged_backlog_blob_count": staged_backlog_blob_count,
        "publication_duration_seconds": round(publication_duration_seconds, 3),
        "macro_observation_freshness": macro_observation_freshness,
    }
    pending_candidate_blobs = _pending_candidate_blob_infos(
        candidate_blobs=all_candidate_blobs,
        successful_blob_names=successful_blob_names,
    )
    metadata["candidate_cache_blob_count"] = len(pending_candidate_blobs)
    if canonical is not None:
        metadata.update(
            {
                "source_event_rows": int(len(source_events)),
                "source_headline_rows": int(len(source_headlines)),
                "macro_observation_rows": int(len(macro_observations)),
                "event_rows": int(len(canonical["events"])),
                "headline_rows": int(len(canonical["headlines"])),
                "quarantine_rows": int(len(quarantine)),
            }
        )

    _set_current_run_outcome(metadata)
    if pending_candidate_blobs:
        _save_candidate_blob_cache(pending_candidate_blobs)
    else:
        _clear_candidate_blob_cache()
    save_last_success(_RUN_CHECKPOINT_KEY, when=datetime.now(timezone.utc), metadata=metadata)
    mdc.write_line(
        "silver_processed_state_summary layer=silver domain=economic-catalyst "
        f"entities_seen={processed_state_stats['entities_seen']} "
        f"entities_changed={processed_state_stats['entities_changed']} "
        f"entities_skipped_state={processed_state_stats['entities_skipped_state']} "
        f"entities_reprocessed_calendar={processed_state_stats['entities_reprocessed_calendar']} "
        f"output_buckets_touched={1 if published_this_run else 0} "
        f"processed_state_updates={len(processed_state_updates)}"
    )
    if not published_this_run:
        mdc.write_line(
            "silver_economic_catalyst_checkpoint_status "
            f"status={status} reason={reason} staged_blobs_committed={changed_source_count} "
            f"staged_backlog_blob_count={staged_backlog_blob_count} "
            f"remaining_candidate_blob_count={remaining_candidate_after_run} "
            f"run_budget_exhausted={str(run_budget_exhausted).lower()}"
        )
    mdc.write_line(
        "Economic catalyst silver complete: "
        f"status={status} reason={reason} candidate_blob_count={len(candidate_blobs)} candidate_bytes={candidate_bytes} "
        f"total_candidate_blob_count={len(all_candidate_blobs)} total_candidate_bytes={total_candidate_bytes} "
        f"remaining_candidate_blob_count={remaining_candidate_after_run} "
        f"bootstrap_mode={bootstrap_mode} max_blobs_per_run={max_blobs_per_run} "
        f"run_budget_seconds={run_budget_seconds} run_budget_exhausted={str(run_budget_exhausted).lower()} "
        f"parsed_blob_count={parsed_blob_count} skipped_checkpoint={skipped} "
        f"skipped_processed_state={processed_state_stats['entities_skipped_state']} "
        f"staged_blobs_committed={changed_source_count} staged_backlog_blob_count={staged_backlog_blob_count} "
        f"published_this_run={str(published_this_run).lower()}"
    )
    return exit_code


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job
    from tasks.common.job_trigger import ensure_api_awake_from_env, trigger_next_job_from_env
    from tasks.common.system_health_markers import write_system_health_marker

    job_name = constants.SILVER_JOB_NAME
    with mdc.JobLock(job_name, conflict_policy="fail"):
        ensure_api_awake_from_env(required=True)
        raise SystemExit(
            run_logged_job(
                job_name=job_name,
                run=main,
                on_success=(
                    lambda: _write_system_health_marker_for_current_run(write_system_health_marker, job_name=job_name),
                    lambda: _trigger_gold_if_current_run_published(trigger_next_job_from_env),
                ),
            )
        )
