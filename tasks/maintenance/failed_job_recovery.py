from __future__ import annotations

import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Sequence

from asset_allocation_runtime_common.foundation.blob_storage import BlobStorageClient
from asset_allocation_runtime_common.market_data import core as mdc

from monitoring.arm_client import ArmConfig, AzureArmClient

logger = logging.getLogger("asset-allocation.tasks.maintenance.failed-job-recovery")

JOB_NAME = "failed-job-recovery-job"
LEDGER_BLOB_PATH = "system/failed_job_recovery/ledger.json"
DEFAULT_LEDGER_RETENTION_HOURS = 168
_JOB_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9-]{0,126}[A-Za-z0-9]?")
_FAILED_TERMINAL_STATUS_TOKENS = frozenset({"failed", "error", "failure", "terminated", "terminatedwitherror"})
_ACTIVE_OR_PENDING_STATUS_TOKENS = frozenset(
    {"running", "processing", "inprogress", "starting", "queued", "waiting", "scheduling", "pending"}
)


@dataclass(frozen=True)
class FailedJobRecoveryConfig:
    target_jobs: tuple[str, ...]
    excluded_jobs: tuple[str, ...]
    ledger_retention_hours: int
    arm_config: ArmConfig
    storage_account_name: str
    storage_connection_string: str
    storage_container: str
    job_name: str = JOB_NAME


@dataclass(frozen=True)
class RecoveryCandidate:
    job_name: str
    execution_key: str
    execution_name: str
    execution_id: str
    raw_status: str
    start_time: str
    end_time: str


@dataclass(frozen=True)
class RecoverySummary:
    inspected_count: int = 0
    excluded_count: int = 0
    empty_execution_count: int = 0
    skipped_not_ended_count: int = 0
    skipped_not_failed_count: int = 0
    already_handled_count: int = 0
    eligible_count: int = 0
    triggered_count: int = 0
    inspect_failure_count: int = 0
    start_failure_count: int = 0
    ledger_pruned_count: int = 0

    @property
    def exit_code(self) -> int:
        return 1 if self.inspect_failure_count or self.start_failure_count else 0


def load_config_from_env(environment: Mapping[str, str] | None = None) -> FailedJobRecoveryConfig:
    env = environment or os.environ
    target_jobs = _parse_job_csv(env.get("FAILED_JOB_RECOVERY_TARGET_JOBS"))
    if not target_jobs:
        raise RuntimeError("FAILED_JOB_RECOVERY_TARGET_JOBS must list at least one ACA job to inspect.")

    excluded = _parse_job_csv(env.get("FAILED_JOB_RECOVERY_EXCLUDED_JOBS"))
    excluded_jobs = _dedupe_jobs([JOB_NAME, *excluded])

    subscription_id = _first_nonempty(env, "SYSTEM_HEALTH_ARM_SUBSCRIPTION_ID", "AZURE_SUBSCRIPTION_ID")
    resource_group = _first_nonempty(env, "SYSTEM_HEALTH_ARM_RESOURCE_GROUP", "RESOURCE_GROUP")
    if not subscription_id or not resource_group:
        raise RuntimeError(
            "ARM config is required: set SYSTEM_HEALTH_ARM_SUBSCRIPTION_ID/AZURE_SUBSCRIPTION_ID and "
            "SYSTEM_HEALTH_ARM_RESOURCE_GROUP/RESOURCE_GROUP."
        )

    container = str(env.get("AZURE_CONTAINER_COMMON") or "").strip()
    if not container:
        raise RuntimeError("AZURE_CONTAINER_COMMON is required for the failed-job recovery ledger.")

    account_name = str(env.get("AZURE_STORAGE_ACCOUNT_NAME") or "").strip()
    connection_string = str(env.get("AZURE_STORAGE_CONNECTION_STRING") or "").strip()
    if not account_name and not connection_string:
        raise RuntimeError(
            "Storage auth is required for the failed-job recovery ledger: set AZURE_STORAGE_ACCOUNT_NAME "
            "or AZURE_STORAGE_CONNECTION_STRING."
        )

    api_version = str(env.get("SYSTEM_HEALTH_ARM_API_VERSION") or "").strip() or ArmConfig.api_version
    timeout_seconds = _parse_float(env.get("SYSTEM_HEALTH_ARM_TIMEOUT_SECONDS"), default=5.0, minimum=0.5)
    retention_hours = _parse_int(
        env.get("FAILED_JOB_RECOVERY_LEDGER_RETENTION_HOURS"),
        default=DEFAULT_LEDGER_RETENTION_HOURS,
        minimum=1,
    )

    return FailedJobRecoveryConfig(
        target_jobs=target_jobs,
        excluded_jobs=excluded_jobs,
        ledger_retention_hours=retention_hours,
        arm_config=ArmConfig(
            subscription_id=subscription_id,
            resource_group=resource_group,
            api_version=api_version,
            timeout_seconds=timeout_seconds,
        ),
        storage_account_name=account_name,
        storage_connection_string=connection_string,
        storage_container=container,
    )


def recover_failed_jobs(
    *,
    config: FailedJobRecoveryConfig,
    arm: AzureArmClient,
    ledger_client: BlobStorageClient,
    now: datetime | None = None,
) -> RecoverySummary:
    observed_at = _ensure_utc(now or datetime.now(timezone.utc))
    ledger, ledger_pruned_count = _load_ledger(
        ledger_client,
        retention_hours=config.ledger_retention_hours,
        now=observed_at,
    )
    handled = ledger["handledExecutions"]
    excluded_keys = {_job_key(job_name) for job_name in config.excluded_jobs}

    inspected_count = 0
    excluded_count = 0
    empty_execution_count = 0
    skipped_not_ended_count = 0
    skipped_not_failed_count = 0
    already_handled_count = 0
    eligible_count = 0
    triggered_count = 0
    inspect_failure_count = 0
    start_failure_count = 0
    ledger_dirty = ledger_pruned_count > 0

    for job_name in config.target_jobs:
        if _job_key(job_name) in excluded_keys:
            excluded_count += 1
            logger.info("failed_job_recovery skipped excluded job=%s", job_name)
            continue

        inspected_count += 1
        try:
            executions = _list_job_executions(arm, config=config, job_name=job_name)
        except Exception as exc:
            inspect_failure_count += 1
            logger.error("failed_job_recovery inspect_failed job=%s error=%s", job_name, exc)
            continue

        candidate, skip_reason = _eligible_candidate(
            job_name=job_name,
            executions=executions,
            handled_execution_keys=set(handled),
            now=observed_at,
        )
        if candidate is None:
            if skip_reason == "empty":
                empty_execution_count += 1
            elif skip_reason == "not_ended":
                skipped_not_ended_count += 1
            elif skip_reason == "already_handled":
                already_handled_count += 1
            else:
                skipped_not_failed_count += 1
            logger.info("failed_job_recovery skipped job=%s reason=%s", job_name, skip_reason)
            continue

        eligible_count += 1
        try:
            _start_job(arm, config=config, job_name=job_name)
        except Exception as exc:
            start_failure_count += 1
            logger.error(
                "failed_job_recovery start_failed job=%s execution=%s status=%s error=%s",
                job_name,
                candidate.execution_name or candidate.execution_id or candidate.execution_key,
                candidate.raw_status,
                exc,
            )
            continue

        triggered_count += 1
        handled[candidate.execution_key] = {
            "jobName": candidate.job_name,
            "executionName": candidate.execution_name,
            "executionId": candidate.execution_id,
            "status": candidate.raw_status,
            "startTime": candidate.start_time,
            "endTime": candidate.end_time,
            "handledAt": observed_at.isoformat(),
        }
        ledger_dirty = True
        logger.info(
            "failed_job_recovery triggered job=%s execution=%s status=%s",
            job_name,
            candidate.execution_name or candidate.execution_id,
            candidate.raw_status,
        )

    if ledger_dirty:
        _save_ledger(ledger_client, ledger, now=observed_at)

    summary = RecoverySummary(
        inspected_count=inspected_count,
        excluded_count=excluded_count,
        empty_execution_count=empty_execution_count,
        skipped_not_ended_count=skipped_not_ended_count,
        skipped_not_failed_count=skipped_not_failed_count,
        already_handled_count=already_handled_count,
        eligible_count=eligible_count,
        triggered_count=triggered_count,
        inspect_failure_count=inspect_failure_count,
        start_failure_count=start_failure_count,
        ledger_pruned_count=ledger_pruned_count,
    )
    logger.info(
        "failed_job_recovery summary inspected=%s excluded=%s eligible=%s triggered=%s "
        "already_handled=%s empty=%s skipped_not_ended=%s skipped_not_failed=%s inspect_failed=%s "
        "start_failed=%s ledger_pruned=%s exit_code=%s",
        summary.inspected_count,
        summary.excluded_count,
        summary.eligible_count,
        summary.triggered_count,
        summary.already_handled_count,
        summary.empty_execution_count,
        summary.skipped_not_ended_count,
        summary.skipped_not_failed_count,
        summary.inspect_failure_count,
        summary.start_failure_count,
        summary.ledger_pruned_count,
        summary.exit_code,
    )
    return summary


def main() -> int:
    config = load_config_from_env()
    with mdc.JobLock(config.job_name, conflict_policy="skip_success"):
        ledger_client = BlobStorageClient(
            account_name=config.storage_account_name or None,
            connection_string=config.storage_connection_string or None,
            container_name=config.storage_container,
            ensure_container_exists=False,
        )
        with AzureArmClient(config.arm_config) as arm:
            return recover_failed_jobs(config=config, arm=arm, ledger_client=ledger_client).exit_code


def _parse_job_csv(raw: str | None) -> tuple[str, ...]:
    return _dedupe_jobs(str(raw or "").split(","))


def _dedupe_jobs(raw_jobs: Sequence[str]) -> tuple[str, ...]:
    resolved: list[str] = []
    seen: set[str] = set()
    invalid: list[str] = []
    for raw in raw_jobs:
        job_name = str(raw or "").strip()
        if not job_name:
            continue
        if not _JOB_NAME_RE.fullmatch(job_name):
            invalid.append(job_name)
            continue
        key = _job_key(job_name)
        if key in seen:
            continue
        seen.add(key)
        resolved.append(job_name)
    if invalid:
        raise RuntimeError(f"Invalid ACA job name(s): {', '.join(invalid)}")
    return tuple(resolved)


def _first_nonempty(environment: Mapping[str, str], *names: str) -> str:
    for name in names:
        value = str(environment.get(name) or "").strip()
        if value:
            return value
    return ""


def _parse_int(raw: str | None, *, default: int, minimum: int) -> int:
    try:
        value = int(str(raw or "").strip()) if str(raw or "").strip() else default
    except ValueError:
        value = default
    return max(minimum, value)


def _parse_float(raw: str | None, *, default: float, minimum: float) -> float:
    try:
        value = float(str(raw or "").strip()) if str(raw or "").strip() else default
    except ValueError:
        value = default
    return max(minimum, value)


def _list_job_executions(
    arm: AzureArmClient,
    *,
    config: FailedJobRecoveryConfig,
    job_name: str,
) -> tuple[dict[str, Any], ...]:
    job_url = arm.resource_url(provider="Microsoft.App", resource_type="jobs", name=job_name)
    payload = arm.get_json(f"{job_url}/executions")
    values = payload.get("value") if isinstance(payload.get("value"), list) else []
    return tuple(item for item in values if isinstance(item, dict))


def _start_job(
    arm: AzureArmClient,
    *,
    config: FailedJobRecoveryConfig,
    job_name: str,
) -> None:
    job_url = arm.resource_url(provider="Microsoft.App", resource_type="jobs", name=job_name)
    arm.post_json(f"{job_url}/start")


def _eligible_candidate(
    *,
    job_name: str,
    executions: Sequence[dict[str, Any]],
    handled_execution_keys: set[str],
    now: datetime,
) -> tuple[RecoveryCandidate | None, str]:
    if not executions:
        return None, "empty"

    latest = _latest_execution(executions, now=now)
    props = _execution_props(latest)
    raw_status = str(props.get("status") or "").strip()
    status = _normalize_status_token(raw_status)
    end_time = str(props.get("endTime") or "").strip()
    if not end_time:
        return None, "not_ended"
    if status not in _FAILED_TERMINAL_STATUS_TOKENS:
        return None, f"latest_status_{status or 'unknown'}"

    execution_key = _execution_key(job_name, latest)
    if execution_key in handled_execution_keys:
        return None, "already_handled"

    return (
        RecoveryCandidate(
            job_name=job_name,
            execution_key=execution_key,
            execution_name=str(latest.get("name") or "").strip(),
            execution_id=str(latest.get("id") or "").strip(),
            raw_status=raw_status,
            start_time=str(props.get("startTime") or "").strip(),
            end_time=end_time,
        ),
        "eligible",
    )


def _latest_execution(executions: Sequence[dict[str, Any]], *, now: datetime) -> dict[str, Any]:
    return sorted(executions, key=lambda item: _execution_sort_key(item, now=now), reverse=True)[0]


def _execution_sort_key(execution: dict[str, Any], *, now: datetime) -> tuple[float, float, str]:
    props = _execution_props(execution)
    status = _normalize_status_token(str(props.get("status") or ""))
    start_dt = _parse_dt(str(props.get("startTime") or ""))
    end_dt = _parse_dt(str(props.get("endTime") or ""))
    effective_dt = start_dt or end_dt
    if effective_dt is None and status in _ACTIVE_OR_PENDING_STATUS_TOKENS:
        effective_dt = now
    effective_ts = effective_dt.timestamp() if effective_dt else 0.0
    end_ts = end_dt.timestamp() if end_dt else 0.0
    return effective_ts, end_ts, str(execution.get("name") or "")


def _load_ledger(
    client: BlobStorageClient,
    *,
    retention_hours: int,
    now: datetime,
) -> tuple[dict[str, Any], int]:
    raw = client.download_data(LEDGER_BLOB_PATH)
    if not raw:
        return {"version": 1, "handledExecutions": {}}, 0

    try:
        payload = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else str(raw))
    except Exception as exc:
        raise RuntimeError(f"Failed to parse failed-job recovery ledger {LEDGER_BLOB_PATH}: {exc}") from exc
    if not isinstance(payload, dict):
        raise RuntimeError(f"Failed-job recovery ledger {LEDGER_BLOB_PATH} must be a JSON object.")

    handled = payload.get("handledExecutions")
    if not isinstance(handled, dict):
        handled = {}

    cutoff = now - timedelta(hours=retention_hours)
    kept: dict[str, Any] = {}
    pruned = 0
    for key, value in handled.items():
        entry = value if isinstance(value, dict) else {}
        handled_at = _parse_dt(str(entry.get("handledAt") or ""))
        if handled_at is None or handled_at >= cutoff:
            kept[str(key)] = entry
        else:
            pruned += 1

    return {"version": 1, "handledExecutions": kept}, pruned


def _save_ledger(client: BlobStorageClient, ledger: dict[str, Any], *, now: datetime) -> None:
    payload = {
        "version": 1,
        "updatedAt": now.isoformat(),
        "handledExecutions": ledger.get("handledExecutions") or {},
    }
    client.upload_data(
        LEDGER_BLOB_PATH,
        json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"),
        overwrite=True,
    )


def _execution_key(job_name: str, execution: dict[str, Any]) -> str:
    raw = str(execution.get("id") or execution.get("name") or "").strip()
    if not raw:
        props = _execution_props(execution)
        raw = f"{job_name}:{props.get('startTime') or ''}:{props.get('endTime') or ''}:{props.get('status') or ''}"
    return f"{_job_key(job_name)}:{raw.lower()}"


def _job_key(job_name: str) -> str:
    return str(job_name or "").strip().lower()


def _execution_props(execution: dict[str, Any]) -> dict[str, Any]:
    props = execution.get("properties") if isinstance(execution.get("properties"), dict) else {}
    return props if isinstance(props, dict) else {}


def _normalize_status_token(raw: str) -> str:
    return "".join(ch for ch in str(raw or "").strip().lower() if ch.isalnum())


def _parse_dt(value: str) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return _ensure_utc(parsed)


def _ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job

    raise SystemExit(
        run_logged_job(
            job_name=JOB_NAME,
            run=main,
            log_info=logger.info,
            log_warning=logger.warning,
            log_error=logger.error,
            log_exception=logger.exception,
        )
    )
