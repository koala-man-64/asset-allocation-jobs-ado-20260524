from __future__ import annotations

import os
import json
from datetime import datetime, timezone
from typing import Any, Iterator, Sequence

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
    iter_json_batches,
    load_blob_infos,
    load_parquet_snapshot,
    write_domain_artifact,
    write_parquet_snapshot,
)
from tasks.economic_catalyst_data.transform import (
    canonicalize_source_state,
    dedupe_source_frames,
    parse_raw_batches_to_source_frames,
)


_WATERMARK_KEY = "economic_catalyst_bronze_raw"
_PROCESSED_STATE_DOMAIN = "economic-catalyst"
_PROCESSED_STATE_PROCESSOR_VERSION = "silver-economic-catalyst-v1"
_DEFAULT_MAX_CANDIDATE_BLOBS = 25
_DEFAULT_MAX_CANDIDATE_BYTES = 256 * 1024 * 1024
_DEFAULT_MAX_BLOBS_PER_RUN = 500
_PROCESSING_CHUNK_SIZE = 5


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


def _force_full_rebuild_enabled() -> bool:
    return _env_bool("SILVER_ECONOMIC_CATALYST_FORCE_FULL_REBUILD", default=False)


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


def _iter_chunks(items: Sequence[dict[str, Any]], chunk_size: int) -> Iterator[list[dict[str, Any]]]:
    size = max(1, int(chunk_size))
    for index in range(0, len(items), size):
        yield list(items[index : index + size])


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


def _candidate_blob_infos(
    *,
    client,
    watermarks: dict[str, object],
    last_success,
    force_full_rebuild: bool = False,
) -> tuple[list[dict], int, str]:
    all_blobs = load_blob_infos(client=client, prefix=constants.BRONZE_ROOT_PREFIX)
    raw_blobs: list[dict] = []
    manifest_blobs: list[dict] = []
    for blob in all_blobs:
        name = _blob_name(blob)
        if name.endswith("manifest.json"):
            manifest_blobs.append(blob)
        elif name.endswith(".json"):
            raw_blobs.append(blob)

    if force_full_rebuild:
        return raw_blobs, 0, "force_full_rebuild"

    bootstrap_required = not watermarks or last_success is None
    if bootstrap_required:
        batch_paths, manifest_path = _latest_manifest_batch_paths(client=client, manifest_blobs=manifest_blobs)
        if not batch_paths:
            return [], len(raw_blobs), "bootstrap_no_manifest"
        by_name = {_blob_name(blob): blob for blob in raw_blobs}
        candidates = [dict(by_name.get(path) or {"name": path}) for path in batch_paths]
        return candidates, max(0, len(raw_blobs) - len(candidates)), f"latest_manifest:{manifest_path}"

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
    return candidates, skipped, "watermark"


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
        if key not in {"__source_blob_name", "fetched_at", "ingested_at", "run_id"}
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


def _write_silver_outputs(
    *,
    silver_client: Any,
    source_events: pd.DataFrame,
    source_headlines: pd.DataFrame,
    quarantine: pd.DataFrame,
    extra_metadata: dict[str, Any],
) -> dict[str, pd.DataFrame]:
    canonical = canonicalize_source_state(
        source_events=source_events,
        source_headlines=source_headlines,
        existing_quarantine=quarantine,
    )

    write_parquet_snapshot(
        client=silver_client,
        path=constants.silver_state_table_path("source_events_raw"),
        frame=source_events,
    )
    write_parquet_snapshot(
        client=silver_client,
        path=constants.silver_state_table_path("source_headlines_raw"),
        frame=source_headlines,
    )
    write_parquet_snapshot(
        client=silver_client,
        path=constants.silver_state_table_path("quarantine"),
        frame=quarantine,
    )

    for table_name in ("events", "event_versions", "headlines", "headline_versions", "mentions", "quarantine"):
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

    watermarks = load_watermarks(_WATERMARK_KEY)
    last_success = load_last_success("silver_economic_catalyst_data")
    force_full_rebuild = _force_full_rebuild_enabled()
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
        f"max_candidate_blobs={max_candidate_blobs} max_candidate_bytes={max_candidate_bytes} "
        f"max_blobs_per_run={max_blobs_per_run} "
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
        f"max_candidate_blobs={max_candidate_blobs} max_candidate_bytes={max_candidate_bytes} "
        f"max_blobs_per_run={max_blobs_per_run} "
        f"force_full_rebuild={str(force_full_rebuild).lower()}"
    )
    if not all_candidate_blobs:
        mdc.write_line("Economic catalyst silver skipped: no changed bronze raw blobs.")
        return 0
    if not candidate_blobs:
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

    output_paths = [
        constants.silver_state_table_path("source_events_raw"),
        constants.silver_state_table_path("source_headlines_raw"),
        constants.silver_state_table_path("quarantine"),
        constants.silver_table_path("events"),
        constants.silver_table_path("event_versions"),
        constants.silver_table_path("headlines"),
        constants.silver_table_path("headline_versions"),
        constants.silver_table_path("mentions"),
    ]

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
    quarantine = load_parquet_snapshot(
        client=silver_client,
        path=constants.silver_state_table_path("quarantine"),
        columns=constants.QUARANTINE_COLUMNS,
    )

    successful_blob_names: set[str] = set()
    parsed_blob_count = 0
    changed_source_count = 0
    chunk_count = 0
    chunk_size = min(_PROCESSING_CHUNK_SIZE, len(candidate_blobs)) if candidate_blobs else 0
    canonical: dict[str, pd.DataFrame] | None = None
    for chunk in _iter_chunks(candidate_blobs, _PROCESSING_CHUNK_SIZE):
        chunk_count += 1
        chunk_batches: list[dict[str, Any]] = []
        chunk_successful_blob_names: set[str] = set()
        chunk_parsed = 0
        chunk_changed = 0
        for batch in iter_json_batches(client=bronze_client, blob_infos=chunk):
            source_blob_name = str(batch.get("__source_blob_name") or "").strip()
            if source_blob_name:
                successful_blob_names.add(source_blob_name)
                chunk_successful_blob_names.add(source_blob_name)
            parsed_blob_count += 1
            chunk_parsed += 1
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
                    continue
            chunk_batches.append(batch)
            processed_state_updates.append(current_state)
            chunk_changed += 1

        if chunk_batches:
            new_source_events, new_source_headlines, new_quarantine = parse_raw_batches_to_source_frames(chunk_batches)
            source_events, source_headlines, quarantine = dedupe_source_frames(
                existing_source_events=source_events,
                existing_source_headlines=source_headlines,
                existing_quarantine=quarantine,
                new_source_events=new_source_events,
                new_source_headlines=new_source_headlines,
                new_quarantine=new_quarantine,
            )
            changed_source_count += len(chunk_batches)
            del new_source_events, new_source_headlines, new_quarantine
        mdc.write_line(
            "silver_economic_catalyst_chunk "
            f"chunk_index={chunk_count} chunk_size={len(chunk)} parsed_blob_count={chunk_parsed} "
            f"changed_source_count={chunk_changed}"
        )
        checkpointed_blob_count = _mark_successful_blob_watermarks(
            watermarks=watermarks,
            blob_infos=chunk,
            successful_blob_names=chunk_successful_blob_names,
        )
        if chunk_batches:
            canonical = _write_silver_outputs(
                silver_client=silver_client,
                source_events=source_events,
                source_headlines=source_headlines,
                quarantine=quarantine,
                extra_metadata={
                    "checkpointKind": "chunk",
                    "candidateBlobCount": len(candidate_blobs),
                    "candidateBytes": candidate_bytes,
                    "totalCandidateBlobCount": len(all_candidate_blobs),
                    "totalCandidateBytes": total_candidate_bytes,
                    "remainingCandidateBlobCount": remaining_candidate_blobs,
                    "candidateSources": dict(candidate_source_counts),
                    "candidateSourceBytes": dict(candidate_source_bytes),
                    "bootstrapMode": bootstrap_mode,
                    "chunkCount": chunk_count,
                    "chunkSize": chunk_size,
                    "parsedBlobCount": parsed_blob_count,
                    "skippedBlobCount": skipped,
                    "skippedProcessedState": processed_state_stats["entities_skipped_state"],
                    "maxBlobsPerRun": max_blobs_per_run,
                },
            )
            if processed_state_updates and processed_state_active:
                processed_state = merge_processed_state_updates(processed_state, processed_state_updates)
                save_processed_state(_PROCESSED_STATE_DOMAIN, processed_state)
                processed_state_index = build_processed_state_index(processed_state)
        if checkpointed_blob_count:
            save_watermarks(_WATERMARK_KEY, watermarks)
            save_last_success(
                "silver_economic_catalyst_data",
                when=datetime.now(timezone.utc),
                metadata={
                    "status": "checkpointed",
                    "candidate_blob_count": len(candidate_blobs),
                    "candidate_bytes": candidate_bytes,
                    "total_candidate_blob_count": len(all_candidate_blobs),
                    "total_candidate_bytes": total_candidate_bytes,
                    "remaining_candidate_blob_count": remaining_candidate_blobs,
                    "candidate_sources": dict(candidate_source_counts),
                    "candidate_source_bytes": dict(candidate_source_bytes),
                    "bootstrap_mode": bootstrap_mode,
                    "chunk_count": chunk_count,
                    "chunk_size": chunk_size,
                    "parsed_blob_count": parsed_blob_count,
                    "checkpointed_blob_count": checkpointed_blob_count,
                    "skipped_blob_count": skipped,
                    "skipped_processed_state": processed_state_stats["entities_skipped_state"],
                    "changed_source_count": changed_source_count,
                    "max_blobs_per_run": max_blobs_per_run,
                },
            )
            mdc.write_line(
                "silver_economic_catalyst_checkpoint "
                f"chunk_index={chunk_count} checkpointed_blob_count={checkpointed_blob_count} "
                f"parsed_blob_count={parsed_blob_count} changed_source_count={changed_source_count} "
                f"remaining_candidate_blob_count={remaining_candidate_blobs}"
            )
        del chunk_batches

    if changed_source_count == 0:
        _mark_successful_blob_watermarks(
            watermarks=watermarks,
            blob_infos=candidate_blobs,
            successful_blob_names=successful_blob_names,
        )
        save_watermarks(_WATERMARK_KEY, watermarks)
        status, exit_code = resolve_job_run_status(failed_count=0, warning_count=0)
        mdc.write_line(
            "silver_processed_state_summary layer=silver domain=economic-catalyst "
            f"entities_seen={processed_state_stats['entities_seen']} "
            f"entities_changed={processed_state_stats['entities_changed']} "
            f"entities_skipped_state={processed_state_stats['entities_skipped_state']} "
            f"entities_reprocessed_calendar={processed_state_stats['entities_reprocessed_calendar']} "
            "output_buckets_touched=0 processed_state_updates=0"
        )
        save_last_success(
            "silver_economic_catalyst_data",
            when=datetime.now(timezone.utc),
            metadata={
                "status": status,
                "candidate_blob_count": len(candidate_blobs),
                "candidate_bytes": candidate_bytes,
                "total_candidate_blob_count": len(all_candidate_blobs),
                "total_candidate_bytes": total_candidate_bytes,
                "remaining_candidate_blob_count": remaining_candidate_blobs,
                "candidate_sources": dict(candidate_source_counts),
                "candidate_source_bytes": dict(candidate_source_bytes),
                "bootstrap_mode": bootstrap_mode,
                "chunk_count": chunk_count,
                "chunk_size": chunk_size,
                "parsed_blob_count": parsed_blob_count,
                "skipped_blob_count": skipped,
                "skipped_processed_state": processed_state_stats["entities_skipped_state"],
                "changed_source_count": 0,
                "max_blobs_per_run": max_blobs_per_run,
            },
        )
        return exit_code
    canonical = _write_silver_outputs(
        silver_client=silver_client,
        source_events=source_events,
        source_headlines=source_headlines,
        quarantine=quarantine,
        extra_metadata={
            "checkpointKind": "final",
            "candidateBlobCount": len(candidate_blobs),
            "candidateBytes": candidate_bytes,
            "totalCandidateBlobCount": len(all_candidate_blobs),
            "totalCandidateBytes": total_candidate_bytes,
            "remainingCandidateBlobCount": remaining_candidate_blobs,
            "candidateSources": dict(candidate_source_counts),
            "candidateSourceBytes": dict(candidate_source_bytes),
            "bootstrapMode": bootstrap_mode,
            "chunkCount": chunk_count,
            "chunkSize": chunk_size,
            "parsedBlobCount": parsed_blob_count,
            "skippedBlobCount": skipped,
            "skippedProcessedState": processed_state_stats["entities_skipped_state"],
            "maxBlobsPerRun": max_blobs_per_run,
        },
    )
    _mark_successful_blob_watermarks(
        watermarks=watermarks,
        blob_infos=candidate_blobs,
        successful_blob_names=successful_blob_names,
    )
    if processed_state_updates and processed_state_active:
        processed_state = merge_processed_state_updates(processed_state, processed_state_updates)
        save_processed_state(_PROCESSED_STATE_DOMAIN, processed_state)
    save_watermarks(_WATERMARK_KEY, watermarks)
    status, exit_code = resolve_job_run_status(failed_count=0, warning_count=0 if quarantine.empty else len(quarantine))
    mdc.write_line(
        "silver_processed_state_summary layer=silver domain=economic-catalyst "
        f"entities_seen={processed_state_stats['entities_seen']} "
        f"entities_changed={processed_state_stats['entities_changed']} "
        f"entities_skipped_state={processed_state_stats['entities_skipped_state']} "
        f"entities_reprocessed_calendar={processed_state_stats['entities_reprocessed_calendar']} "
        "output_buckets_touched=1 "
        f"processed_state_updates={len(processed_state_updates)}"
    )
    save_last_success(
        "silver_economic_catalyst_data",
        when=datetime.now(timezone.utc),
        metadata={
            "status": status,
            "candidate_blob_count": len(candidate_blobs),
            "candidate_bytes": candidate_bytes,
            "total_candidate_blob_count": len(all_candidate_blobs),
            "total_candidate_bytes": total_candidate_bytes,
            "remaining_candidate_blob_count": remaining_candidate_blobs,
            "candidate_sources": dict(candidate_source_counts),
            "candidate_source_bytes": dict(candidate_source_bytes),
            "bootstrap_mode": bootstrap_mode,
            "chunk_count": chunk_count,
            "chunk_size": chunk_size,
            "parsed_blob_count": parsed_blob_count,
            "skipped_blob_count": skipped,
            "skipped_processed_state": processed_state_stats["entities_skipped_state"],
            "changed_source_count": changed_source_count,
            "source_event_rows": int(len(source_events)),
            "source_headline_rows": int(len(source_headlines)),
            "event_rows": int(len(canonical["events"])),
            "headline_rows": int(len(canonical["headlines"])),
            "quarantine_rows": int(len(quarantine)),
            "max_blobs_per_run": max_blobs_per_run,
        },
    )
    mdc.write_line(
        "Economic catalyst silver complete: "
        f"candidate_blob_count={len(candidate_blobs)} candidate_bytes={candidate_bytes} "
        f"total_candidate_blob_count={len(all_candidate_blobs)} total_candidate_bytes={total_candidate_bytes} "
        f"remaining_candidate_blob_count={remaining_candidate_blobs} "
        f"bootstrap_mode={bootstrap_mode} chunk_count={chunk_count} chunk_size={chunk_size} "
        f"max_blobs_per_run={max_blobs_per_run} "
        f"parsed_blob_count={parsed_blob_count} skipped_checkpoint={skipped} "
        f"skipped_processed_state={processed_state_stats['entities_skipped_state']} "
        f"source_event_rows={len(source_events)} "
        f"source_headline_rows={len(source_headlines)} event_rows={len(canonical['events'])} "
        f"headline_rows={len(canonical['headlines'])} quarantine_rows={len(quarantine)}"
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
                    lambda: write_system_health_marker(layer="silver", domain="economic-catalyst", job_name=job_name),
                    trigger_next_job_from_env,
                ),
            )
        )
