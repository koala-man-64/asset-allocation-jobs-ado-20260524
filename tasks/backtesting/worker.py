from __future__ import annotations

import json
import logging
import os
import re
import time as monotonic_time
from pathlib import Path

from asset_allocation_contracts.options import OptionChainSnapshot
from asset_allocation_runtime_common.backtest_repository import BacktestRepository
from asset_allocation_runtime_common.control_plane_transport import ControlPlaneTransport
from asset_allocation_runtime_common.foundation.postgres import connect
from core.backtest_runtime import (
    BacktestCompletionUncertainError,
    BacktestRunNotExecutableError,
    execute_backtest_run,
)
from tasks.common.system_health_markers import write_system_health_marker

logger = logging.getLogger("asset-allocation.tasks.backtesting")

_TERMINAL_RUN_STATUSES = frozenset({"completed", "failed", "canceled", "cancelled"})
_EXECUTABLE_RUN_STATUSES = frozenset({"queued", "running"})
_SECRET_ASSIGNMENT_RE = re.compile(
    r"(?i)\b(token|secret|password|passwd|pwd|api[_-]?key|access[_-]?key|"
    r"connection[_-]?string|dsn)\s*=\s*[^\s,;]+"
)
_URL_CREDENTIAL_RE = re.compile(
    r"([a-z][a-z0-9+.-]*://)([^/\s:@]+):([^/\s@]+)@",
    re.IGNORECASE,
)
_AUTH_HEADER_RE = re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]+")
_MAX_FAILURE_TEXT_LENGTH = 512


def _require_env(name: str) -> str:
    value = str(os.environ.get(name) or "").strip()
    if not value:
        raise ValueError(f"{name} is required.")
    return value


def _sanitize_failure_text(value: object, *, limit: int = _MAX_FAILURE_TEXT_LENGTH) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    text = _URL_CREDENTIAL_RE.sub(r"\1<redacted>:<redacted>@", text)
    text = _SECRET_ASSIGNMENT_RE.sub(lambda match: f"{match.group(1)}=<redacted>", text)
    text = _AUTH_HEADER_RE.sub(lambda match: f"{match.group(1)} <redacted>", text)
    if len(text) > limit:
        text = text[: limit - 3].rstrip() + "..."
    return text


def _failure_summary(exc: Exception) -> str:
    message = _sanitize_failure_text(exc)
    if message:
        return f"{type(exc).__name__}: {message}"
    return type(exc).__name__


def _run_status(run: dict[str, object] | None) -> str:
    if not isinstance(run, dict):
        return ""
    return str(run.get("status") or "").strip().lower()


def _run_execution_name(run: dict[str, object] | None) -> str:
    if not isinstance(run, dict):
        return ""
    return str(run.get("execution_name") or run.get("executionName") or "").strip()


def _run_can_execute(run: dict[str, object], *, execution_name: str | None) -> tuple[bool, str]:
    status = _run_status(run)
    if status in _TERMINAL_RUN_STATUSES:
        return False, "terminal_state"
    if status not in _EXECUTABLE_RUN_STATUSES:
        return False, "unsupported_state"
    if status == "running" and execution_name:
        owner = _run_execution_name(run)
        if owner and owner != execution_name:
            return False, "foreign_execution_owner"
    return True, ""


def _log_lifecycle(phase: str, **fields: object) -> None:
    parts = [f"phase={phase}"]
    for key, value in fields.items():
        if value is None:
            continue
        text = _sanitize_failure_text(value)
        if not text:
            continue
        parts.append(f"{key}={text}")
    logger.info("backtest_lifecycle_event %s", " ".join(parts))


def _probe_postgres(dsn: str) -> None:
    with connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()


def _probe_control_plane(transport: ControlPlaneTransport) -> None:
    transport.probe("/api/internal/backtests/ready")


def validate_option_chain_fixture(path: str | Path, *, max_quote_age_seconds: int = 900) -> OptionChainSnapshot:
    fixture_path = Path(path)
    payload = json.loads(fixture_path.read_text(encoding="utf-8"))
    chain = OptionChainSnapshot.model_validate(payload)
    failures: list[str] = []
    if not chain.chainComplete:
        failures.append("chain_incomplete")
    if not chain.paginationComplete:
        failures.append("pagination_incomplete")
    if not chain.feed:
        failures.append("feed_missing")
    if chain.maxQuoteAgeSeconds is None:
        failures.append("max_quote_age_missing")
    elif chain.maxQuoteAgeSeconds > max_quote_age_seconds:
        failures.append("quote_stale")
    if chain.missingQuoteCount:
        failures.append("quotes_missing")
    if chain.missingGreeksCount:
        failures.append("greeks_missing")
    for quote in chain.quotes:
        if quote.bid is None or quote.ask is None:
            failures.append(f"quote_bid_ask_missing:{quote.contract.optionSymbol}")
        if quote.impliedVolatility is None:
            failures.append(f"iv_missing:{quote.contract.optionSymbol}")
        if None in {quote.delta, quote.gamma, quote.theta, quote.vega}:
            failures.append(f"greeks_missing:{quote.contract.optionSymbol}")
    if failures:
        raise ValueError(f"Option chain fixture failed data-quality gates: {', '.join(failures)}")
    return chain


def _preflight_option_fixture_from_env() -> OptionChainSnapshot | None:
    fixture_path = str(os.environ.get("BACKTEST_OPTION_CHAIN_FIXTURE_PATH") or "").strip()
    if not fixture_path:
        return None
    max_quote_age_seconds = int(os.environ.get("BACKTEST_OPTION_MAX_QUOTE_AGE_SECONDS") or "900")
    return validate_option_chain_fixture(fixture_path, max_quote_age_seconds=max_quote_age_seconds)


def _log_stage_timing(phase: str, started_at: float, **fields: object) -> None:
    duration = monotonic_time.monotonic() - started_at
    _log_lifecycle(phase, duration_sec=f"{duration:.2f}", **fields)


def preflight_dependencies(*, dsn: str, execution_name: str | None, explicit_run_id: str | None) -> None:
    transport: ControlPlaneTransport | None = None
    preflight_started_at = monotonic_time.monotonic()
    try:
        _log_lifecycle(
            "preflight_start",
            execution_name=execution_name,
            run_id=explicit_run_id,
        )
        transport = ControlPlaneTransport.from_env()
        _probe_postgres(dsn)
        _log_stage_timing(
            "preflight_postgres_ok",
            preflight_started_at,
            execution_name=execution_name,
            run_id=explicit_run_id,
        )
        _probe_control_plane(transport)
        _log_stage_timing(
            "preflight_control_plane_ok",
            preflight_started_at,
            execution_name=execution_name,
            run_id=explicit_run_id,
        )
        option_chain = _preflight_option_fixture_from_env()
        if option_chain is not None:
            _log_stage_timing(
                "preflight_option_chain_fixture_ok",
                preflight_started_at,
                execution_name=execution_name,
                run_id=explicit_run_id,
                underlying=option_chain.underlyingSymbol,
                contracts=option_chain.totalContractCount,
                feed=option_chain.feed,
                max_quote_age_seconds=option_chain.maxQuoteAgeSeconds,
            )
        _log_lifecycle("preflight_ok", execution_name=execution_name, run_id=explicit_run_id)
    except Exception as exc:
        logger.error(
            "backtest_preflight_failed phase=preflight execution_name=%s run_id=%s error=%s",
            execution_name or "-",
            explicit_run_id or "-",
            _failure_summary(exc),
        )
        raise
    finally:
        if transport is not None:
            transport.close()


def main() -> int:
    dsn = _require_env("POSTGRES_DSN")
    execution_name = str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip() or None
    explicit_run_id = str(os.environ.get("BACKTEST_RUN_ID") or "").strip() or None
    try:
        preflight_dependencies(dsn=dsn, execution_name=execution_name, explicit_run_id=explicit_run_id)
    except Exception:
        return 1

    repo = BacktestRepository(dsn)

    if explicit_run_id:
        run = repo.get_run(explicit_run_id)
        if not run:
            raise ValueError(f"Run '{explicit_run_id}' not found.")
        run_id = explicit_run_id
        can_execute, blocked_reason = _run_can_execute(run, execution_name=execution_name)
        if not can_execute:
            _log_lifecycle(
                "target_noop",
                run_id=run_id,
                execution_name=execution_name,
                status=_run_status(run),
                reason=blocked_reason,
                owner=_run_execution_name(run),
            )
            return 0 if blocked_reason in {"terminal_state", "foreign_execution_owner"} else 1
    else:
        claimed = repo.claim_next_run(execution_name=execution_name)
        if not claimed:
            logger.info("No queued backtest runs found.")
            return 0
        run_id = str(claimed.get("run_id") or "").strip()
        if not run_id:
            _log_lifecycle("claim_invalid", execution_name=execution_name, reason="missing_run_id")
            return 1
        if _run_status(claimed) != "running":
            _log_lifecycle(
                "claim_invalid",
                run_id=run_id,
                execution_name=execution_name,
                status=_run_status(claimed),
                reason="claim_not_running",
            )
            return 1
        if execution_name:
            owner = _run_execution_name(claimed)
            if owner and owner != execution_name:
                _log_lifecycle(
                    "claim_invalid",
                    run_id=run_id,
                    execution_name=execution_name,
                    owner=owner,
                    reason="claim_owner_mismatch",
                )
                return 1
        _log_lifecycle(
            "claim",
            run_id=run_id,
            execution_name=execution_name,
            attempt_count=claimed.get("attempt_count"),
            status=claimed.get("status"),
        )

    try:
        result = execute_backtest_run(dsn, run_id=run_id, execution_name=execution_name)
        _log_lifecycle(
            "complete",
            run_id=run_id,
            execution_name=execution_name,
            trades=result.get("summary", {}).get("trades"),
            final_equity=result.get("summary", {}).get("final_equity"),
        )
        logger.info(
            "Backtest run completed: run_id=%s trades=%s final_equity=%s",
            run_id,
            result.get("summary", {}).get("trades"),
            result.get("summary", {}).get("final_equity"),
        )
        completed_run = repo.get_run(run_id)
        if completed_run and str(completed_run.get("canonical_target_id") or "").strip():
            write_system_health_marker(
                layer="platinum",
                domain="backtests",
                job_name="backtesting-worker-job",
                metadata={"targetId": completed_run.get("canonical_target_id"), "runId": run_id},
            )
        return 0
    except BacktestRunNotExecutableError as exc:
        _log_lifecycle(
            "not_executable",
            run_id=run_id,
            execution_name=execution_name,
            status=exc.status,
            reason=exc.reason,
        )
        return 0 if exc.no_op else 1
    except BacktestCompletionUncertainError as exc:
        logger.error(
            "Backtest completion uncertain: run_id=%s status=%s error=%s",
            run_id,
            exc.status,
            _failure_summary(exc.cause),
        )
        _log_lifecycle(
            "completion_uncertain",
            run_id=run_id,
            execution_name=execution_name,
            status=exc.status,
            failure_reason=_failure_summary(exc.cause),
        )
        return 1
    except Exception as exc:
        failure_text = _failure_summary(exc)
        logger.error("Backtest run failed: run_id=%s error=%s", run_id, failure_text)
        _log_lifecycle(
            "fail",
            run_id=run_id,
            execution_name=execution_name,
            failure_reason=failure_text,
        )
        try:
            repo.fail_run(run_id, error=failure_text)
        except Exception as report_exc:
            logger.error(
                "Backtest failure reporting failed: run_id=%s error=%s",
                run_id,
                _failure_summary(report_exc),
            )
        return 1


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job

    raise SystemExit(
        run_logged_job(
            job_name="backtesting-worker-job",
            run=main,
            log_info=logger.info,
            log_warning=logger.warning,
            log_error=logger.error,
            log_exception=logger.exception,
        )
    )
