from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any, Sequence

from asset_allocation_runtime_common.market_data import core as mdc

from tasks.common.job_status import resolve_job_run_status
from tasks.common.watermarks import save_last_success
from tasks.economic_catalyst_data import constants
from tasks.economic_catalyst_data.config import EconomicCatalystConfig
from tasks.economic_catalyst_data.manifest import build_bronze_manifest_payload
from tasks.economic_catalyst_data.postgres_sync import upsert_source_state
from tasks.economic_catalyst_data.sources import RawSourceBatch, fetch_requested_sources, summarize_source_batches
from tasks.economic_catalyst_data.storage import computed_at_iso, write_domain_artifact


def _run_id() -> str:
    execution_name = str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip()
    if execution_name:
        return execution_name
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return f"economic-catalyst-bronze-{stamp}-{os.getpid()}"


def _persist_source_batches(*, client: Any, run_id: str, batches) -> list[str]:
    paths: list[str] = []
    for batch in batches:
        path = constants.bronze_raw_path(run_id, batch.source_name, batch.dataset_name)
        mdc.save_json_content(batch.to_payload(), path, client=client)
        paths.append(path)
    return paths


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
    )
    mdc.save_json_content(payload, constants.bronze_manifest_path(run_id), client=client)
    return payload


def _selected_sources(config: EconomicCatalystConfig, *, now: datetime) -> tuple[str, tuple[str, ...]]:
    configured_sources = config.configured_sources()
    if not configured_sources:
        return "general", ()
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


def _failure_source_name(message: str) -> str:
    return str(message or "").split(":", 1)[0].strip()


def _format_csv(values: Sequence[str]) -> str:
    cleaned = [str(value or "").strip() for value in values if str(value or "").strip()]
    return ",".join(cleaned) or "none"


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


def _source_failure_decision(
    *,
    selected_sources: tuple[str, ...],
    failures: list[str],
) -> tuple[bool, str, set[str], set[str]]:
    selected = {str(source or "").strip() for source in selected_sources if str(source or "").strip()}
    failed = {_failure_source_name(message) for message in failures}
    failed.discard("")
    succeeded = selected - failed
    required = selected & set(constants.OFFICIAL_SOURCES)

    if not selected:
        return True, "no_configured_sources", failed, succeeded
    if selected and not succeeded:
        return True, "all_selected_sources_failed", failed, succeeded
    if required and not (required - failed):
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
    configured_sources = config.configured_sources()
    poll_mode, selected_sources = _selected_sources(config, now=now)
    mdc.write_line(
        "bronze_economic_catalyst_selection "
        f"run_id={run_id} job_mode={config.job_mode} poll_mode={poll_mode} "
        f"structured_window_start={config.structured_window_start(now=now).date().isoformat()} "
        f"headline_window_start={config.headline_window_start(now=now).date().isoformat()} "
        f"window_end={config.future_window_end(now=now).date().isoformat()} "
        f"configured_sources={_format_csv(configured_sources)} "
        f"selected_sources={_format_csv(selected_sources)}"
    )
    batches, warnings, source_failures = fetch_requested_sources(config, now=now, source_names=selected_sources)
    total_records, total_payload_bytes, _datasets, _formats = summarize_source_batches(batches)
    mdc.write_line(
        "bronze_economic_catalyst_batches "
        f"run_id={run_id} batch_count={len(batches)} total_records={total_records} "
        f"total_payload_bytes={total_payload_bytes} source_stats={_batch_summary_by_source(batches)}"
    )
    hard_source_failure, failure_reason, failed_sources, succeeded_sources = _source_failure_decision(
        selected_sources=selected_sources,
        failures=source_failures,
    )
    failures = list(source_failures)
    if source_failures and not hard_source_failure:
        warnings.extend(f"optional_source_outage: {failure}" for failure in source_failures)
        failures = []
    elif hard_source_failure:
        failures.append(f"source_run: {failure_reason}")
        mdc.write_error(
            "Economic catalyst source failure threshold reached: "
            f"reason={failure_reason} selected_sources={_format_csv(selected_sources)} "
            f"failed_sources={','.join(sorted(failed_sources)) or 'none'} "
            f"succeeded_sources={','.join(sorted(succeeded_sources)) or 'none'}"
        )
    batch_paths = _persist_source_batches(client=bronze_client, run_id=run_id, batches=batches)
    manifest = _persist_manifest(
        client=bronze_client,
        run_id=run_id,
        batch_paths=batch_paths,
        batches=batches,
        warnings=warnings,
        failures=failures,
        selected_sources=selected_sources,
        poll_mode=poll_mode,
    )
    mdc.write_line(
        "bronze_economic_catalyst_manifest "
        f"run_id={run_id} manifest_path={constants.bronze_manifest_path(run_id)} "
        f"batch_path_count={len(batch_paths)} warnings={len(warnings)} failures={len(failures)}"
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

    dsn = str(os.environ.get("POSTGRES_DSN") or "").strip()
    source_state_attempted = 0
    source_state_succeeded = 0
    source_state_failed = 0
    if dsn:
        for batch in batches:
            source_state_attempted += 1
            try:
                upsert_source_state(
                    dsn,
                    source_name=batch.source_name,
                    dataset_name=batch.dataset_name,
                    state_type="cursor",
                    cursor_value=batch.request_url,
                    last_ingested_at=datetime.now(timezone.utc),
                    metadata={"requestUrl": batch.request_url, "payloadFormat": batch.payload_format},
                )
                source_state_succeeded += 1
            except Exception as exc:
                source_state_failed += 1
                mdc.write_warning(f"Failed to update economic catalyst source_state for {batch.source_name}: {exc}")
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
            },
        )
    else:
        mdc.write_warning(
            "Economic catalyst bronze last_success not updated because run failed: "
            f"run_id={run_id} status={status} failures={len(failures)}"
        )
    mdc.write_line(
        "Economic catalyst bronze complete: "
        f"run_id={run_id} poll_mode={poll_mode} batches={len(batches)} warnings={len(warnings)} "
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
