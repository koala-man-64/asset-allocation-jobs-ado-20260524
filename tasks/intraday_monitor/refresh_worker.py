from __future__ import annotations

import logging
import os
import time
from contextlib import contextmanager
from typing import Callable

from asset_allocation_runtime_common.control_plane_transport import ControlPlaneTransport
from asset_allocation_runtime_common.shared_core import config as runtime_config

from tasks.common.intraday_refresh_worker import IntradayRefreshWorkerConfig, run_intraday_refresh_worker
from tasks.common.intraday_runtime import market_layer_lock, require_intraday_lock_prerequisites
from tasks.common.market_refresh_scope import (
    SCOPE_MODE_ENV,
    SCOPE_SYMBOLS_ENV,
    normalize_scope_symbols,
)
from tasks.market_data import bronze_market_data, silver_market_data, gold_market_data

logger = logging.getLogger("asset-allocation.tasks.intraday-refresh")


def _execution_name() -> str | None:
    value = str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip()
    return value or None


def _log_metric(phase: str, **fields: object) -> None:
    parts = [f"phase={phase}"]
    for key, value in fields.items():
        if value is None:
            continue
        text = str(value).strip()
        if not text:
            continue
        parts.append(f"{key}={text}")
    logger.info("intraday_refresh_metric %s", " ".join(parts))


@contextmanager
def _scoped_market_refresh_symbols(symbols: list[str]):
    normalized = list(normalize_scope_symbols(symbols))
    prior_env = os.environ.get("DEBUG_SYMBOLS")
    prior_scope_mode = os.environ.get(SCOPE_MODE_ENV)
    prior_scope_symbols = os.environ.get(SCOPE_SYMBOLS_ENV)
    had_runtime_symbols = "DEBUG_SYMBOLS" in runtime_config.__dict__
    prior_runtime_symbols = list(getattr(runtime_config, "DEBUG_SYMBOLS", []) or [])
    prior_settings_symbols = list(getattr(runtime_config.settings, "DEBUG_SYMBOLS", []) or [])
    had_silver_symbols = "DEBUG_SYMBOLS" in silver_market_data.cfg.__dict__
    prior_silver_symbols = list(getattr(silver_market_data.cfg, "DEBUG_SYMBOLS", []) or [])
    had_bronze_symbols = "DEBUG_SYMBOLS" in bronze_market_data.cfg.__dict__
    prior_bronze_symbols = list(getattr(bronze_market_data.cfg, "DEBUG_SYMBOLS", []) or [])

    scoped_value = ",".join(normalized)
    os.environ[SCOPE_MODE_ENV] = "intraday"
    os.environ[SCOPE_SYMBOLS_ENV] = scoped_value
    os.environ["DEBUG_SYMBOLS"] = scoped_value
    runtime_config.settings.DEBUG_SYMBOLS = list(normalized)
    runtime_config.DEBUG_SYMBOLS = list(normalized)
    bronze_market_data.cfg.DEBUG_SYMBOLS = list(normalized)
    silver_market_data.cfg.DEBUG_SYMBOLS = list(normalized)
    try:
        yield normalized
    finally:
        if prior_scope_mode is None:
            os.environ.pop(SCOPE_MODE_ENV, None)
        else:
            os.environ[SCOPE_MODE_ENV] = prior_scope_mode
        if prior_scope_symbols is None:
            os.environ.pop(SCOPE_SYMBOLS_ENV, None)
        else:
            os.environ[SCOPE_SYMBOLS_ENV] = prior_scope_symbols
        if prior_env is None:
            os.environ.pop("DEBUG_SYMBOLS", None)
        else:
            os.environ["DEBUG_SYMBOLS"] = prior_env
        runtime_config.settings.DEBUG_SYMBOLS = list(prior_settings_symbols)
        if had_runtime_symbols:
            runtime_config.DEBUG_SYMBOLS = list(prior_runtime_symbols)
        else:
            runtime_config.__dict__.pop("DEBUG_SYMBOLS", None)
        if had_bronze_symbols:
            bronze_market_data.cfg.DEBUG_SYMBOLS = list(prior_bronze_symbols)
        else:
            bronze_market_data.cfg.__dict__.pop("DEBUG_SYMBOLS", None)
        if had_silver_symbols:
            silver_market_data.cfg.DEBUG_SYMBOLS = list(prior_silver_symbols)
        else:
            silver_market_data.cfg.__dict__.pop("DEBUG_SYMBOLS", None)


_scoped_debug_symbols = _scoped_market_refresh_symbols


def preflight_dependencies() -> None:
    transport = ControlPlaneTransport.from_env()
    try:
        transport.probe("/api/internal/intraday/ready")
    finally:
        transport.close()


def _run_stage(stage: str, run: Callable[[], int]) -> None:
    started = time.perf_counter()
    with market_layer_lock(stage) as lock_outcome:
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
        raise RuntimeError(f"{stage.title()} market refresh failed with exit code {exit_code}.")


def _run_market_refresh_pipeline(symbols: list[str]) -> None:
    with _scoped_market_refresh_symbols(symbols):
        _run_stage("bronze", bronze_market_data.main)
        _run_stage("silver", silver_market_data.main)
        _run_stage("gold", gold_market_data.main)


def _normalize_market_items(symbols: list[str]) -> list[str]:
    return list(normalize_scope_symbols(symbols))


def main() -> int:
    return run_intraday_refresh_worker(
        IntradayRefreshWorkerConfig(
            domain="market",
            job_name="intraday-market-refresh-job",
            item_label="symbol",
            logger=logger,
            preflight=preflight_dependencies,
            execution_name=_execution_name,
            normalize_items=_normalize_market_items,
            run_pipeline=_run_market_refresh_pipeline,
            transport_factory=ControlPlaneTransport.from_env,
            worker_label="Intraday refresh",
            event_name="intraday_refresh_event",
            metric_name="intraday_refresh_metric",
        )
    )


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job
    from tasks.common.job_trigger import ensure_api_awake_from_env
    from asset_allocation_runtime_common.market_data import core as mdc

    job_name = "intraday-market-refresh-job"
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
