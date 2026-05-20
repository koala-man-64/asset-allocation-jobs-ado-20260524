from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

from asset_allocation_runtime_common.market_data import core as mdc

from tasks.common.job_status import resolve_job_run_status
from tasks.common.watermarks import save_last_success
from tasks.economic_catalyst_data import constants
from tasks.economic_catalyst_data.config import EconomicCatalystConfig
from tasks.economic_catalyst_data.manifest import build_bronze_manifest_payload, manifest_batch_entry
from tasks.economic_catalyst_data.postgres_sync import load_source_state, upsert_source_state
from tasks.economic_catalyst_data.sources import RawSourceBatch, fetch_requested_sources, summarize_source_batches
from tasks.economic_catalyst_data.storage import computed_at_iso, write_domain_artifact

_RETRYABLE_SOURCE_FAILURE_TOKENS = (
    "ReadTimeout",
    "ConnectTimeout",
    "ConnectError",
    "NetworkError",
    "RemoteProtocolError",
)
_RETRYABLE_SOURCE_FAILURE_STATUS_CODES = ("429", "500", "502", "503", "504")
_OFFICIAL_SOURCE_RETRYABLE_STALE_GRACE_MINUTES = {
    # FRED release dates are a schedule feed. A wider grace window keeps Bronze
    # from flapping when the upstream endpoint is transiently unavailable.
    "fred_releases": 7 * 24 * 60,
}


_SOURCE_ATTEMPT_DATASET_NAME = "__source__"
_SOURCE_ATTEMPT_STATE_TYPE = "attempt"


def _run_id() -> str:
    execution_name = str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip()
    if execution_name:
        return execution_name
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return f"economic-catalyst-bronze-{stamp}-{os.getpid()}"


def _state_key(source_name: str, dataset_name: str) -> tuple[str, str]:
    return str(source_name or "").strip(), str(dataset_name or "").strip()


def _state_json_key(source_name: str, dataset_name: str) -> str:
    source, dataset = _state_key(source_name, dataset_name)
    return f"{source}/{dataset}"


def _parse_utc_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        text = str(value or "").strip()
        if not text:
            return None
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _source_state_from_domain_artifact(*, client: Any) -> dict[tuple[str, str], dict[str, Any]]:
    try:
        raw = mdc.read_raw_bytes(constants.DOMAIN_ARTIFACT_PATH, client=client)
        payload = json.loads(bytes(raw).decode("utf-8"))
    except Exception:
        return {}
    if not isinstance(payload, dict):
        return {}
    metadata = payload.get("metadata")
    if not isinstance(metadata, dict):
        return {}
    state: dict[tuple[str, str], dict[str, Any]] = {}
    source_state = metadata.get("sourceState")
    if isinstance(source_state, dict):
        for entry in source_state.values():
            if not isinstance(entry, dict):
                continue
            source = str(entry.get("source") or "").strip()
            dataset = str(entry.get("dataset") or "").strip()
            if source and dataset:
                state[_state_key(source, dataset)] = dict(entry)
    batches = metadata.get("batches")
    if isinstance(batches, list):
        updated_at = str(metadata.get("updatedAt") or payload.get("updatedAt") or "").strip()
        for entry in batches:
            if not isinstance(entry, dict):
                continue
            source = str(entry.get("source") or "").strip()
            dataset = str(entry.get("dataset") or "").strip()
            if not source or not dataset:
                continue
            state[_state_key(source, dataset)] = {
                "source": source,
                "dataset": dataset,
                "contentHash": str(entry.get("contentHash") or "").strip(),
                "canonicalPath": str(entry.get("canonicalPath") or "").strip(),
                "lastFetchedAt": updated_at,
                "lastSuccessAt": str(entry.get("lastSuccessAt") or updated_at).strip(),
                "lastAttemptedAt": str(entry.get("lastAttemptedAt") or updated_at).strip(),
                "lastFailure": str(entry.get("lastFailure") or "").strip(),
                "lastAttemptSucceeded": entry.get("lastAttemptSucceeded"),
            }
    return state


def _source_state_from_postgres(
    dsn: str,
    *,
    state_type: str = "cursor",
) -> dict[tuple[str, str], dict[str, Any]]:
    state: dict[tuple[str, str], dict[str, Any]] = {}
    for row in load_source_state(dsn, state_type=state_type):
        source = str(row.get("source_name") or "").strip()
        dataset = str(row.get("dataset_name") or "").strip()
        if not source or not dataset:
            continue
        metadata = row.get("metadata") if isinstance(row.get("metadata"), dict) else {}
        last_success_at = (
            str(metadata.get("last_success_at") or metadata.get("lastSuccessAt") or "").strip()
            or str(metadata.get("last_fetched_at") or "").strip()
            or str(row.get("last_ingested_at") or "").strip()
        )
        last_attempted_at = (
            str(metadata.get("last_attempt_at") or metadata.get("lastAttemptedAt") or "").strip()
            or str(row.get("updated_at") or "").strip()
            or str(row.get("last_ingested_at") or "").strip()
        )
        state[_state_key(source, dataset)] = {
            "source": source,
            "dataset": dataset,
            "contentHash": str(metadata.get("content_hash") or metadata.get("contentHash") or "").strip(),
            "canonicalPath": str(metadata.get("canonical_blob_path") or metadata.get("canonicalPath") or "").strip(),
            "lastFetchedAt": last_success_at,
            "lastSuccessAt": last_success_at,
            "lastAttemptedAt": last_attempted_at,
            "lastFailure": str(metadata.get("failure") or metadata.get("lastFailure") or "").strip(),
            "lastAttemptSucceeded": metadata.get("succeeded"),
        }
    return state


def _load_prior_source_state(*, client: Any, dsn: str) -> dict[tuple[str, str], dict[str, Any]]:
    state = _source_state_from_domain_artifact(client=client)
    if not dsn:
        return state
    try:
        state.update(_source_state_from_postgres(dsn, state_type="cursor"))
        state.update(_source_state_from_postgres(dsn, state_type=_SOURCE_ATTEMPT_STATE_TYPE))
    except Exception as exc:
        mdc.write_warning(f"bronze_economic_catalyst_source_state_load status=failed error={type(exc).__name__}: {exc}")
    return state


def _serializable_source_state(state: Mapping[tuple[str, str], Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    return {
        _state_json_key(source, dataset): {
            "source": source,
            "dataset": dataset,
            "contentHash": str(entry.get("contentHash") or "").strip(),
            "canonicalPath": str(entry.get("canonicalPath") or "").strip(),
            "lastFetchedAt": str(entry.get("lastFetchedAt") or "").strip(),
            "lastSuccessAt": str(entry.get("lastSuccessAt") or "").strip(),
            "lastAttemptedAt": str(entry.get("lastAttemptedAt") or "").strip(),
            "lastFailure": str(entry.get("lastFailure") or "").strip(),
            "lastAttemptSucceeded": entry.get("lastAttemptSucceeded"),
            "payloadFormat": str(entry.get("payloadFormat") or "").strip(),
            "requestUrl": str(entry.get("requestUrl") or "").strip(),
        }
        for (source, dataset), entry in sorted(state.items())
    }


def _source_last_success(state: Mapping[tuple[str, str], Mapping[str, Any]]) -> dict[str, datetime]:
    fetched: dict[str, datetime] = {}
    for (source_name, _dataset_name), entry in state.items():
        parsed = _parse_utc_datetime(entry.get("lastSuccessAt") or entry.get("lastFetchedAt"))
        if parsed is None:
            continue
        current = fetched.get(source_name)
        if current is None or parsed > current:
            fetched[source_name] = parsed
    return fetched


def _source_last_attempted(state: Mapping[tuple[str, str], Mapping[str, Any]]) -> dict[str, datetime]:
    attempted: dict[str, datetime] = {}
    for (source_name, _dataset_name), entry in state.items():
        parsed = _parse_utc_datetime(entry.get("lastAttemptedAt") or entry.get("lastFetchedAt"))
        if parsed is None:
            continue
        current = attempted.get(source_name)
        if current is None or parsed > current:
            attempted[source_name] = parsed
    return attempted


def _run_checkpoint_path(key: str) -> str:
    cleaned = (key or "").strip().replace(" ", "_")
    return f"system/watermarks/runs/{cleaned}.json"


def _candidate_feed_path() -> str:
    return _run_checkpoint_path(constants.SILVER_CANDIDATE_FEED_KEY)


def _candidate_feed_record(*, batch: RawSourceBatch, canonical_path: str) -> dict[str, Any]:
    payload = batch.to_payload()
    payload_bytes = len(json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8"))
    return {
        "name": str(canonical_path or "").strip(),
        "size": payload_bytes,
        "last_modified": batch.fetched_at,
        "content_hash": batch.content_hash,
    }


def _candidate_feed_records(
    *,
    batches: Sequence[RawSourceBatch],
    batch_entries: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    batches_by_key = {
        _state_key(batch.source_name, batch.dataset_name): batch
        for batch in batches
    }
    records: list[dict[str, Any]] = []
    for entry in batch_entries:
        if not bool(entry.get("changed", True)):
            continue
        key = _state_key(str(entry.get("source") or ""), str(entry.get("dataset") or ""))
        batch = batches_by_key.get(key)
        canonical_path = str(entry.get("canonicalPath") or "").strip()
        if batch is None or not canonical_path:
            continue
        records.append(_candidate_feed_record(batch=batch, canonical_path=canonical_path))
    return records


def _load_candidate_feed_records() -> list[dict[str, Any]]:
    if getattr(mdc, "common_storage_client", None) is None:
        return []
    try:
        payload = mdc.get_common_json_content(_candidate_feed_path())
    except Exception:
        return []
    items = payload.get("items") if isinstance(payload, dict) else None
    return [dict(item) for item in items] if isinstance(items, list) else []


def _save_candidate_feed_records(records: Sequence[Mapping[str, Any]]) -> None:
    if getattr(mdc, "common_storage_client", None) is None:
        return
    merged: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in [*_load_candidate_feed_records(), *[dict(record) for record in records]]:
        name = str(item.get("name") or "").strip()
        if not name:
            continue
        normalized = {
            "name": name,
            "size": int(item.get("size") or 0),
            "last_modified": str(item.get("last_modified") or ""),
            "content_hash": str(item.get("content_hash") or ""),
        }
        if name in seen:
            merged = [existing for existing in merged if str(existing.get("name") or "") != name]
        seen.add(name)
        merged.append(normalized)
    max_items = 25000
    if len(merged) > max_items:
        merged = merged[-max_items:]
    mdc.save_common_json_content(
        {
            "version": 1,
            "updated_at": computed_at_iso(),
            "count": len(merged),
            "items": merged,
        },
        _candidate_feed_path(),
    )


def _persist_source_batches(
    *,
    client: Any,
    run_id: str,
    batches: Sequence[RawSourceBatch],
    prior_state: Mapping[tuple[str, str], Mapping[str, Any]],
    disable_dedupe: bool,
) -> tuple[list[str], list[dict[str, Any]], dict[tuple[str, str], dict[str, Any]], int, int]:
    paths: list[str] = []
    entries: list[dict[str, Any]] = []
    next_state: dict[tuple[str, str], dict[str, Any]] = {
        key: dict(value) for key, value in prior_state.items()
    }
    changed_count = 0
    skipped_count = 0
    for batch in batches:
        key = _state_key(batch.source_name, batch.dataset_name)
        prior = prior_state.get(key) or {}
        planned_path = constants.bronze_raw_path(run_id, batch.source_name, batch.dataset_name)
        prior_hash = str(prior.get("contentHash") or "").strip()
        prior_path = str(prior.get("canonicalPath") or "").strip()
        changed = bool(disable_dedupe or not prior_hash or prior_hash != batch.content_hash or not prior_path)
        canonical_path = planned_path if changed else prior_path
        if changed:
            mdc.save_json_content(batch.to_payload(), planned_path, client=client)
            paths.append(planned_path)
            changed_count += 1
        else:
            skipped_count += 1
        entries.append(
            manifest_batch_entry(
                source=batch.source_name,
                dataset=batch.dataset_name,
                content_hash=batch.content_hash,
                canonical_path=canonical_path,
                changed=changed,
            )
        )
        next_state[key] = {
            "source": batch.source_name,
            "dataset": batch.dataset_name,
            "contentHash": batch.content_hash,
            "canonicalPath": canonical_path,
            "lastFetchedAt": batch.fetched_at,
            "payloadFormat": batch.payload_format,
            "requestUrl": batch.request_url,
        }
    return paths, entries, next_state, changed_count, skipped_count


def _persist_manifest(
    *,
    client: Any,
    run_id: str,
    batch_paths: list[str],
    batches: Sequence[RawSourceBatch],
    warnings: list[str],
    failures: list[str],
    selected_sources: tuple[str, ...],
    poll_mode: str,
    batch_entries: Sequence[Mapping[str, Any]],
    source_state: Mapping[tuple[str, str], Mapping[str, Any]],
) -> dict[str, Any]:
    payload = build_bronze_manifest_payload(
        run_id=run_id,
        domain=constants.DOMAIN_SLUG,
        updated_at=computed_at_iso(),
        batch_paths=batch_paths,
        batches=batches,
        selected_sources=selected_sources,
        poll_mode=poll_mode,
        warnings=warnings,
        failures=failures,
        batch_entries=batch_entries,
        source_state=_serializable_source_state(source_state),
    )
    mdc.save_json_content(payload, constants.bronze_manifest_path(run_id), client=client)
    return payload


def _legacy_selected_sources(config: EconomicCatalystConfig, *, now: datetime) -> tuple[str, tuple[str, ...]]:
    configured_sources = config.configured_sources()
    if not configured_sources:
        return "no_configured_sources", ()
    if config.job_mode == "historical_backfill":
        return "historical_backfill", configured_sources
    general_minutes = max(int(config.general_poll_minutes), 1)
    if now.minute % general_minutes == 0:
        return "general", configured_sources
    hot_sources = tuple(
        source_name
        for source_name in configured_sources
        if source_name in constants.STRUCTURED_VENDOR_SOURCES
        or source_name in constants.HEADLINE_SOURCES
        or source_name == "fred_releases"
    )
    return "hot_window", hot_sources or configured_sources


def _minute_of_day(now: datetime) -> int:
    current = now.astimezone(timezone.utc)
    return current.hour * 60 + current.minute


def _source_cadence_decisions(
    config: EconomicCatalystConfig,
    *,
    now: datetime,
    prior_state: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    last_success = _source_last_success(prior_state or {})
    last_attempted = _source_last_attempted(prior_state or {})
    minute_of_day = _minute_of_day(now)
    decisions: dict[str, dict[str, Any]] = {}
    for source_name in config.configured_sources():
        cadence = config.source_cadence_minutes_for(source_name)
        prior_success = last_success.get(source_name)
        prior_attempt = last_attempted.get(source_name)
        attempt_elapsed_minutes = None
        if prior_success is not None:
            elapsed_minutes = int((now.astimezone(timezone.utc) - prior_success).total_seconds() // 60)
            due = elapsed_minutes >= cadence
            reason = "elapsed" if due else "not_due"
            if due:
                retry_backoff_active, attempt_elapsed_minutes = _retryable_attempt_backoff_active(
                    config=config,
                    source_name=source_name,
                    now=now,
                    prior_success=prior_success,
                    prior_attempt=prior_attempt,
                    prior_state=prior_state,
                )
                if retry_backoff_active:
                    due = False
                    reason = "retry_backoff"
        else:
            elapsed_minutes = None
            if source_name in constants.OFFICIAL_SOURCES:
                due = True
                reason = "bootstrap_required"
            else:
                due = minute_of_day % cadence == 0
                reason = "bootstrap_slot" if due else "bootstrap_not_due"
        decisions[source_name] = {
            "source": source_name,
            "cadenceMinutes": cadence,
            "lastFetchedAt": prior_success.isoformat().replace("+00:00", "Z") if prior_success is not None else None,
            "lastSuccessAt": prior_success.isoformat().replace("+00:00", "Z") if prior_success is not None else None,
            "lastAttemptedAt": prior_attempt.isoformat().replace("+00:00", "Z") if prior_attempt is not None else None,
            "elapsedMinutes": elapsed_minutes,
            "attemptElapsedMinutes": attempt_elapsed_minutes,
            "due": due,
            "reason": reason,
        }
    return decisions


def _selected_sources(
    config: EconomicCatalystConfig,
    *,
    now: datetime,
    prior_state: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
) -> tuple[str, tuple[str, ...], dict[str, dict[str, Any]]]:
    configured_sources = config.configured_sources()
    if not configured_sources:
        return "no_configured_sources", (), {}
    if config.disable_cadence or config.job_mode == "historical_backfill":
        poll_mode, selected = _legacy_selected_sources(config, now=now)
        return poll_mode, selected, {
            source_name: {"source": source_name, "due": True, "reason": poll_mode}
            for source_name in selected
        }
    decisions = _source_cadence_decisions(config, now=now, prior_state=prior_state)
    selected = tuple(source for source in configured_sources if decisions.get(source, {}).get("due"))
    if not selected:
        return "cadence_skip", (), decisions
    if set(selected) == set(configured_sources):
        return "cadence_all", selected, decisions
    return "cadence_due", selected, decisions


def _failure_source_name(message: str) -> str:
    return str(message or "").split(":", 1)[0].strip()


def _failure_message_by_source(failures: Sequence[str]) -> dict[str, str]:
    messages: dict[str, str] = {}
    for failure in failures:
        source_name = _failure_source_name(failure)
        if source_name:
            messages[source_name] = str(failure or "").strip()
    return messages


def _is_retryable_source_failure(message: str) -> bool:
    text = str(message or "")
    if any(token in text for token in _RETRYABLE_SOURCE_FAILURE_TOKENS):
        return True
    if "HTTPStatusError" not in text:
        return False
    return any(code in text for code in _RETRYABLE_SOURCE_FAILURE_STATUS_CODES)


def _official_source_failure_stale_grace_minutes(config: EconomicCatalystConfig, source_name: str) -> int:
    override = _OFFICIAL_SOURCE_RETRYABLE_STALE_GRACE_MINUTES.get(source_name)
    if override is not None:
        return override
    cadence_minutes = config.source_cadence_minutes_for(source_name)
    if cadence_minutes <= 720:
        return 24 * 60
    return 48 * 60


def _can_tolerate_retryable_source_failure(
    *,
    config: EconomicCatalystConfig,
    source_name: str,
    now: datetime,
    prior_state: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
) -> bool:
    if source_name not in constants.OFFICIAL_SOURCES:
        return False
    last_success = _source_last_success(prior_state or {}).get(source_name)
    if last_success is None:
        return False
    age_minutes = int((now.astimezone(timezone.utc) - last_success).total_seconds() // 60)
    return age_minutes <= _official_source_failure_stale_grace_minutes(config, source_name)


def _format_csv(values: Sequence[str]) -> str:
    cleaned = [str(value or "").strip() for value in values if str(value or "").strip()]
    return ",".join(cleaned) or "none"


def _retryable_attempt_backoff_active(
    *,
    config: EconomicCatalystConfig,
    source_name: str,
    now: datetime,
    prior_success: datetime | None,
    prior_attempt: datetime | None,
    prior_state: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
) -> tuple[bool, int | None]:
    if prior_success is None or prior_attempt is None or prior_attempt <= prior_success:
        return False, None
    attempt_entry = (prior_state or {}).get(_state_key(source_name, _SOURCE_ATTEMPT_DATASET_NAME)) or {}
    failure_message = str(attempt_entry.get("lastFailure") or "").strip()
    if not failure_message or not _is_retryable_source_failure(failure_message):
        return False, None
    elapsed_attempt_minutes = int((now.astimezone(timezone.utc) - prior_attempt).total_seconds() // 60)
    return elapsed_attempt_minutes < config.source_cadence_minutes_for(source_name), elapsed_attempt_minutes


def _batch_summary_by_source(batches: Sequence[RawSourceBatch]) -> str:
    by_source: dict[str, list[RawSourceBatch]] = {}
    for batch in batches:
        by_source.setdefault(batch.source_name, []).append(batch)
    parts: list[str] = []
    for source_name in sorted(by_source):
        source_batches = by_source[source_name]
        record_count, payload_bytes, _datasets, _formats = summarize_source_batches(source_batches)
        parts.append(
            f"{source_name}:batches={len(source_batches)},records={record_count},payload_bytes={payload_bytes}"
        )
    return ";".join(parts) or "none"


def _cadence_decision_summary(decisions: Mapping[str, Mapping[str, Any]]) -> str:
    parts: list[str] = []
    for source_name in sorted(decisions):
        decision = decisions[source_name]
        due = "due" if decision.get("due") else "skip"
        cadence = decision.get("cadenceMinutes")
        reason = str(decision.get("reason") or "unknown")
        elapsed = decision.get("elapsedMinutes")
        elapsed_text = "none" if elapsed is None else str(elapsed)
        attempt_elapsed = decision.get("attemptElapsedMinutes")
        attempt_elapsed_text = "none" if attempt_elapsed is None else str(attempt_elapsed)
        parts.append(
            f"{source_name}:{due},cadence={cadence},elapsed={elapsed_text},"
            f"attempt_elapsed={attempt_elapsed_text},reason={reason}"
        )
    return ";".join(parts) or "none"


def _source_failure_decision(
    *,
    config: EconomicCatalystConfig,
    now: datetime,
    prior_state: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
    selected_sources: tuple[str, ...],
    failures: list[str],
) -> tuple[bool, str, set[str], set[str]]:
    selected = {str(source or "").strip() for source in selected_sources if str(source or "").strip()}
    failure_messages = _failure_message_by_source(failures)
    failed = set(failure_messages)
    failed.discard("")
    succeeded = selected - failed
    required = selected & set(constants.OFFICIAL_SOURCES)
    retryable_failed = {
        source_name
        for source_name, message in failure_messages.items()
        if _is_retryable_source_failure(message)
    }
    stale_grace_failed = {
        source_name
        for source_name in retryable_failed
        if _can_tolerate_retryable_source_failure(
            config=config,
            source_name=source_name,
            now=now,
            prior_state=prior_state,
        )
    }

    if not selected:
        return True, "no_configured_sources", failed, succeeded
    if selected and not succeeded:
        if selected <= stale_grace_failed:
            return False, "retryable_selected_sources_with_stale_grace", failed, succeeded
        return True, "all_selected_sources_failed", failed, succeeded
    if required and not (required - failed):
        if required <= stale_grace_failed:
            return False, "retryable_required_sources_with_stale_grace", failed, succeeded
        return True, "all_required_sources_failed", failed, succeeded
    return False, "partial_source_outage", failed, succeeded


def main() -> int:
    mdc.log_environment_diagnostics()
    config = EconomicCatalystConfig.from_env()
    bronze_client = mdc.get_storage_client(config.bronze_container)
    if bronze_client is None:
        raise RuntimeError(f"Storage client unavailable for container {config.bronze_container!r}.")

    run_id = _run_id()
    now = datetime.now(timezone.utc)
    dsn = str(os.environ.get("POSTGRES_DSN") or "").strip()
    prior_state = _load_prior_source_state(client=bronze_client, dsn=dsn)
    configured_sources = config.configured_sources()
    poll_mode, selected_sources, cadence_decisions = _selected_sources(config, now=now, prior_state=prior_state)
    mdc.write_line(
        "bronze_economic_catalyst_selection "
        f"run_id={run_id} job_mode={config.job_mode} poll_mode={poll_mode} "
        f"structured_window_start={config.structured_window_start(now=now).date().isoformat()} "
        f"headline_window_start={config.headline_window_start(now=now).date().isoformat()} "
        f"window_end={config.future_window_end(now=now).date().isoformat()} "
        f"configured_sources={_format_csv(configured_sources)} "
        f"selected_sources={_format_csv(selected_sources)} "
        f"disabled_sources={_format_csv(config.disabled_sources)} "
        f"enabled_sources={_format_csv(config.enabled_sources)} "
        f"cadence_disabled={str(config.disable_cadence).lower()} "
        f"dedupe_disabled={str(config.disable_dedupe).lower()}"
    )
    mdc.write_line(
        "bronze_economic_catalyst_cadence "
        f"run_id={run_id} decisions={_cadence_decision_summary(cadence_decisions)}"
    )

    if configured_sources and not selected_sources:
        manifest = _persist_manifest(
            client=bronze_client,
            run_id=run_id,
            batch_paths=[],
            batches=[],
            batch_entries=[],
            source_state=prior_state,
            warnings=[],
            failures=[],
            selected_sources=selected_sources,
            poll_mode=poll_mode,
        )
        write_domain_artifact(
            client=bronze_client,
            layer="bronze",
            job_name=constants.BRONZE_JOB_NAME,
            run_id=run_id,
            tables={},
            warnings=[],
            extra_metadata=manifest,
        )
        save_last_success(
            "bronze_economic_catalyst_data",
            metadata={
                "run_id": run_id,
                "status": "succeeded",
                "poll_mode": poll_mode,
                "batch_count": 0,
                "selected_sources": [],
                "warnings": [],
                "failures": [],
                "batch_paths": [],
                "changed_batch_count": 0,
                "skipped_unchanged_batch_count": 0,
            },
        )
        mdc.write_line(
            "Economic catalyst bronze complete: "
            f"run_id={run_id} poll_mode={poll_mode} batches=0 warnings=0 failures=0 status=succeeded"
        )
        return 0

    batches, warnings, source_failures = fetch_requested_sources(config, now=now, source_names=selected_sources)
    total_records, total_payload_bytes, _datasets, _formats = summarize_source_batches(batches)
    mdc.write_line(
        "bronze_economic_catalyst_batches "
        f"run_id={run_id} batch_count={len(batches)} total_records={total_records} "
        f"total_payload_bytes={total_payload_bytes} source_stats={_batch_summary_by_source(batches)}"
    )
    hard_source_failure, failure_reason, failed_sources, succeeded_sources = _source_failure_decision(
        config=config,
        now=now,
        prior_state=prior_state,
        selected_sources=selected_sources,
        failures=source_failures,
    )
    failures = list(source_failures)
    if source_failures and not hard_source_failure:
        warning_prefix = (
            "retryable_source_outage"
            if failure_reason.startswith("retryable_")
            else "optional_source_outage"
        )
        warnings.extend(f"{warning_prefix}: {failure}" for failure in source_failures)
        if failure_reason.startswith("retryable_"):
            mdc.write_warning(
                "Economic catalyst retryable source outage tolerated with prior state inside stale-grace window: "
                f"reason={failure_reason} selected_sources={_format_csv(selected_sources)} "
                f"failed_sources={','.join(sorted(failed_sources)) or 'none'} "
                f"succeeded_sources={','.join(sorted(succeeded_sources)) or 'none'}"
            )
        failures = []
    elif hard_source_failure:
        failures.append(f"source_run: {failure_reason}")
        mdc.write_error(
            "Economic catalyst source failure threshold reached: "
            f"reason={failure_reason} selected_sources={_format_csv(selected_sources)} "
            f"failed_sources={','.join(sorted(failed_sources)) or 'none'} "
            f"succeeded_sources={','.join(sorted(succeeded_sources)) or 'none'}"
        )
    batch_paths, batch_entries, source_state, changed_batch_count, skipped_unchanged_batch_count = _persist_source_batches(
        client=bronze_client,
        run_id=run_id,
        batches=batches,
        prior_state=prior_state,
        disable_dedupe=config.disable_dedupe,
    )
    manifest = _persist_manifest(
        client=bronze_client,
        run_id=run_id,
        batch_paths=batch_paths,
        batches=batches,
        batch_entries=batch_entries,
        source_state=source_state,
        warnings=warnings,
        failures=failures,
        selected_sources=selected_sources,
        poll_mode=poll_mode,
    )
    mdc.write_line(
        "bronze_economic_catalyst_manifest "
        f"run_id={run_id} manifest_path={constants.bronze_manifest_path(run_id)} "
        f"batch_path_count={len(batch_paths)} changed_batch_count={changed_batch_count} "
        f"skipped_unchanged_batch_count={skipped_unchanged_batch_count} "
        f"warnings={len(warnings)} failures={len(failures)}"
    )
    write_domain_artifact(
        client=bronze_client,
        layer="bronze",
        job_name=constants.BRONZE_JOB_NAME,
        run_id=run_id,
        tables={},
        warnings=warnings,
        extra_metadata=manifest,
    )

    source_state_attempted = 0
    source_state_succeeded = 0
    source_state_failed = 0
    if dsn:
        prior_success_by_source = _source_last_success(prior_state)
        entries_by_key = {
            _state_key(str(entry.get("source") or ""), str(entry.get("dataset") or "")): entry
            for entry in batch_entries
        }
        for batch in batches:
            entry = entries_by_key.get(_state_key(batch.source_name, batch.dataset_name), {})
            source_state_attempted += 1
            try:
                upsert_source_state(
                    dsn,
                    source_name=batch.source_name,
                    dataset_name=batch.dataset_name,
                    state_type="cursor",
                    cursor_value=batch.request_url,
                    source_commit=batch.content_hash,
                    last_ingested_at=_parse_utc_datetime(batch.fetched_at) or datetime.now(timezone.utc),
                    metadata={
                        "requestUrl": batch.request_url,
                        "payloadFormat": batch.payload_format,
                        "content_hash": batch.content_hash,
                        "canonical_blob_path": str(entry.get("canonicalPath") or ""),
                        "changed": bool(entry.get("changed")),
                        "last_fetched_at": batch.fetched_at,
                        "last_attempt_at": batch.fetched_at,
                        "last_success_at": batch.fetched_at,
                        "series_id": batch.metadata.get("series_id"),
                        "target_field": batch.metadata.get("target_field"),
                        "observation_start": batch.metadata.get("observation_start"),
                        "observation_end": batch.metadata.get("observation_end"),
                        "limit": batch.metadata.get("limit"),
                        "offset": batch.metadata.get("offset"),
                    },
                )
                source_state_succeeded += 1
            except Exception as exc:
                source_state_failed += 1
                mdc.write_warning(f"Failed to update economic catalyst source_state for {batch.source_name}: {exc}")
        source_failures_by_name = {
            _failure_source_name(message): str(message or "").strip()
            for message in source_failures
            if str(message or "").strip()
        }
        successful_attempt_sources = {
            str(batch.source_name or "").strip()
            for batch in batches
            if str(batch.source_name or "").strip()
        }
        for source_name in selected_sources:
            source_state_attempted += 1
            try:
                successful_at = max(
                    (
                        _parse_utc_datetime(batch.fetched_at)
                        for batch in batches
                        if str(batch.source_name or "").strip() == source_name
                    ),
                    default=prior_success_by_source.get(source_name),
                )
                upsert_source_state(
                    dsn,
                    source_name=source_name,
                    dataset_name=_SOURCE_ATTEMPT_DATASET_NAME,
                    state_type=_SOURCE_ATTEMPT_STATE_TYPE,
                    cursor_value=source_name,
                    source_commit=None,
                    last_ingested_at=now,
                    metadata={
                        "last_attempt_at": computed_at_iso(now),
                        "last_success_at": successful_at.isoformat().replace("+00:00", "Z")
                        if successful_at is not None
                        else None,
                        "succeeded": source_name in successful_attempt_sources,
                        "failure": source_failures_by_name.get(source_name),
                        "cadence_decision": cadence_decisions.get(source_name, {}),
                    },
                )
                source_state_succeeded += 1
            except Exception as exc:
                source_state_failed += 1
                mdc.write_warning(
                    f"Failed to update economic catalyst source attempt state for {source_name}: {exc}"
                )
    else:
        mdc.write_warning(
            "bronze_economic_catalyst_source_state status=skipped "
            "reason=POSTGRES_DSN_not_configured "
            f"batch_count={len(batches)}"
        )
    source_state_status = "skipped" if not dsn else "complete" if source_state_failed == 0 else "partial"
    mdc.write_line(
        "bronze_economic_catalyst_source_state "
        f"status={source_state_status} attempted={source_state_attempted} "
        f"succeeded={source_state_succeeded} failed={source_state_failed}"
    )

    status, exit_code = resolve_job_run_status(failed_count=len(failures), warning_count=len(warnings))
    if exit_code == 0:
        candidate_feed_records = _candidate_feed_records(
            batches=batches,
            batch_entries=batch_entries,
        )
        if candidate_feed_records:
            _save_candidate_feed_records(candidate_feed_records)
        save_last_success(
            "bronze_economic_catalyst_data",
            metadata={
                "run_id": run_id,
                "status": status,
                "poll_mode": poll_mode,
                "batch_count": len(batches),
                "selected_sources": list(selected_sources),
                "warnings": warnings,
                "failures": failures,
                "batch_paths": batch_paths,
                "changed_batch_count": changed_batch_count,
                "skipped_unchanged_batch_count": skipped_unchanged_batch_count,
            },
        )
    else:
        mdc.write_warning(
            "Economic catalyst bronze last_success not updated because run failed: "
            f"run_id={run_id} status={status} failures={len(failures)}"
        )
    mdc.write_line(
        "Economic catalyst bronze complete: "
        f"run_id={run_id} poll_mode={poll_mode} batches={len(batches)} "
        f"changed_batches={changed_batch_count} skipped_unchanged_batches={skipped_unchanged_batch_count} "
        f"warnings={len(warnings)} "
        f"failures={len(failures)} status={status}"
    )
    return exit_code


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job
    from tasks.common.job_trigger import ensure_api_awake_from_env, trigger_next_job_from_env
    from tasks.common.system_health_markers import write_system_health_marker

    job_name = constants.BRONZE_JOB_NAME
    with mdc.JobLock(job_name, conflict_policy="fail"):
        ensure_api_awake_from_env(required=True)
        raise SystemExit(
            run_logged_job(
                job_name=job_name,
                run=main,
                on_success=(
                    lambda: write_system_health_marker(layer="bronze", domain="economic-catalyst", job_name=job_name),
                    trigger_next_job_from_env,
                ),
            )
        )
