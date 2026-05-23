from __future__ import annotations

import logging
import os
import time
from contextlib import contextmanager
from typing import Callable

from asset_allocation_runtime_common.control_plane_transport import ControlPlaneTransport
from asset_allocation_runtime_common.market_data import core as mdc

from tasks.common.intraday_refresh_worker import IntradayRefreshWorkerConfig, run_intraday_refresh_worker
from tasks.common.intraday_runtime import (
    currency_intraday_layer_lock,
    require_intraday_lock_prerequisites,
)
from tasks.currency.intraday import (
    bronze_currency_intraday,
    constants,
    gold_currency_intraday,
    silver_currency_intraday,
)

logger = logging.getLogger("asset-allocation.tasks.intraday-currency-refresh")


def _execution_name() -> str | None:
    value = str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip()
    return value or None


def _log_metric(phase: str, **fields: object) -> None:
    parts = [f"phase={phase}"]
    for key, value in fields.items():
        if value is None:
            continue
        text = str(value).strip()
        if text:
            parts.append(f"{key}={text}")
    logger.info("intraday_currency_refresh_metric %s", " ".join(parts))


@contextmanager
def _scoped_currency_pairs(symbols: list[str]):
    normalized = [constants.normalize_pair(symbol) for symbol in symbols]
    prior_pairs = os.environ.get("CURRENCY_INTRADAY_PAIRS")
    os.environ["CURRENCY_INTRADAY_PAIRS"] = ",".join(normalized)
    try:
        yield normalized
    finally:
        if prior_pairs is None:
            os.environ.pop("CURRENCY_INTRADAY_PAIRS", None)
        else:
            os.environ["CURRENCY_INTRADAY_PAIRS"] = prior_pairs


def preflight_dependencies() -> None:
    transport = ControlPlaneTransport.from_env()
    try:
        transport.probe("/api/internal/intraday/ready")
    finally:
        transport.close()


def _run_stage(stage: str, run: Callable[[], int]) -> None:
    started = time.perf_counter()
    with currency_intraday_layer_lock(stage) as lock_outcome:
        exit_code = run()
    duration_ms = int((time.perf_counter() - started) * 1000)
    _log_metric(
        "stage",
        stage=stage,
        duration_ms=duration_ms,
        exit_code=exit_code,
        lock_outcome=lock_outcome,
    )
    if exit_code != 0:
        raise RuntimeError(f"{stage.title()} currency intraday refresh failed with exit code {exit_code}.")


def _run_currency_refresh_pipeline(pairs: list[str]) -> None:
    with _scoped_currency_pairs(pairs):
        _run_stage("bronze", bronze_currency_intraday.main)
        _run_stage("silver", silver_currency_intraday.main)
        _run_stage("gold", gold_currency_intraday.main)


def _normalize_currency_items(symbols: list[str]) -> list[str]:
    return sorted({constants.normalize_pair(symbol) for symbol in symbols})


def main() -> int:
    return run_intraday_refresh_worker(
        IntradayRefreshWorkerConfig(
            domain="currency",
            job_name=constants.REFRESH_JOB_NAME,
            item_label="pair",
            logger=logger,
            preflight=preflight_dependencies,
            execution_name=_execution_name,
            normalize_items=_normalize_currency_items,
            run_pipeline=_run_currency_refresh_pipeline,
            transport_factory=ControlPlaneTransport.from_env,
            worker_label="Intraday currency refresh",
            event_name="intraday_currency_refresh_event",
            metric_name="intraday_currency_refresh_metric",
        )
    )


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job
    from tasks.common.job_trigger import ensure_api_awake_from_env

    job_name = constants.REFRESH_JOB_NAME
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
