from __future__ import annotations

import logging
import os

from asset_allocation_runtime_common.control_plane_transport import ControlPlaneTransport

from tasks.common.intraday_contracts_compat import IntradayOnDemandEnqueueSummary
from tasks.common.intraday_runtime import require_intraday_lock_prerequisites
from tasks.common.secret_redaction import safe_exception_message

logger = logging.getLogger("asset-allocation.tasks.intraday-on-demand-refresh")


def _execution_name() -> str | None:
    value = str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip()
    return value or None


def _log_lifecycle(phase: str, **fields: object) -> None:
    parts = [f"phase={phase}"]
    for key, value in fields.items():
        if value is None:
            continue
        text = str(value).strip()
        if not text:
            continue
        parts.append(f"{key}={text}")
    logger.info("intraday_on_demand_refresh_event %s", " ".join(parts))


def _log_metric(phase: str, **fields: object) -> None:
    parts = [f"phase={phase}"]
    for key, value in fields.items():
        if value is None:
            continue
        text = str(value).strip()
        if not text:
            continue
        parts.append(f"{key}={text}")
    logger.info("intraday_on_demand_refresh_metric %s", " ".join(parts))


def preflight_dependencies() -> None:
    transport = ControlPlaneTransport.from_env()
    try:
        transport.probe("/api/internal/intraday/ready")
    finally:
        transport.close()


def main() -> int:
    execution_name = _execution_name()
    try:
        preflight_dependencies()
    except Exception as exc:
        logger.error("Intraday on-demand refresh preflight failed: %s", safe_exception_message(exc, phase="preflight"))
        return 1

    with ControlPlaneTransport.from_env() as transport:
        try:
            summary = IntradayOnDemandEnqueueSummary.model_validate(
                transport.request_json("POST", "/api/internal/intraday/on-demand-refresh/enqueue")
            )
        except Exception as exc:
            logger.error("Intraday on-demand enqueue failed: %s", safe_exception_message(exc, phase="enqueue"))
            _log_metric("enqueue", status="failed", error_type=type(exc).__name__)
            return 1

    _log_lifecycle(
        "enqueue",
        execution_name=execution_name,
        enabled_symbol_count=summary.enabledSymbolCount,
        enqueued_symbol_count=summary.enqueuedSymbolCount,
        skipped_symbol_count=summary.skippedSymbolCount,
        batch_count=summary.batchCount,
    )
    _log_metric(
        "enqueue",
        status="ok",
        enabled_symbol_count=summary.enabledSymbolCount,
        enqueued_symbol_count=summary.enqueuedSymbolCount,
        skipped_symbol_count=summary.skippedSymbolCount,
        batch_count=summary.batchCount,
    )
    return 0


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job
    from tasks.common.job_trigger import ensure_api_awake_from_env
    from asset_allocation_runtime_common.market_data import core as mdc

    job_name = "intraday-on-demand-refresh-job"
    require_intraday_lock_prerequisites(job_name)
    with mdc.JobLock(job_name, conflict_policy="fail"):
        ensure_api_awake_from_env(required=True)
        raise SystemExit(
            run_logged_job(
                job_name=job_name,
                run=main,
                log_info=logger.info,
                log_warning=logger.warning,
                log_error=logger.error,
                log_exception=logger.exception,
            )
        )
