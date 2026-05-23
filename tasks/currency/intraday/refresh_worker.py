from __future__ import annotations

import json
import logging
import os
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Callable

from asset_allocation_runtime_common.control_plane_transport import ControlPlaneTransport
from asset_allocation_runtime_common.market_data import core as mdc

from tasks.common.intraday_contracts_compat import (
    IntradayRefreshClaimRequest,
    IntradayRefreshClaimResponse,
    IntradayRefreshCompleteRequest,
    IntradayRefreshFailRequest,
)
from tasks.common.intraday_runtime import (
    currency_intraday_layer_lock,
    require_intraday_lock_prerequisites,
)
from tasks.common.secret_redaction import safe_exception_message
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


def _log_lifecycle(phase: str, **fields: object) -> None:
    parts = [f"phase={phase}"]
    for key, value in fields.items():
        if value is None:
            continue
        text = str(value).strip()
        if text:
            parts.append(f"{key}={text}")
    logger.info("intraday_currency_refresh_event %s", " ".join(parts))


def _log_metric(phase: str, **fields: object) -> None:
    parts = [f"phase={phase}"]
    for key, value in fields.items():
        if value is None:
            continue
        text = str(value).strip()
        if text:
            parts.append(f"{key}={text}")
    logger.info("intraday_currency_refresh_metric %s", " ".join(parts))


def _age_seconds(value: datetime | None, *, now: datetime | None = None) -> int | None:
    if value is None:
        return None
    observed = now or datetime.now(UTC)
    timestamp = value.astimezone(UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
    return max(0, int((observed - timestamp).total_seconds()))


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


def _validate_refresh_claim(claim: IntradayRefreshClaimResponse):
    if claim.batch is None and claim.claimToken is None:
        return None
    if claim.batch is None or claim.claimToken is None:
        raise ValueError("Malformed intraday currency refresh claim: batch and claimToken must both be present.")

    batch = claim.batch
    domain = str(getattr(batch, "domain", "") or "").strip().lower()
    if domain != "currency":
        raise ValueError(f"Unsupported intraday currency refresh domain: {domain or 'missing'}.")
    if str(getattr(batch, "status", "") or "").strip().lower() != "claimed":
        raise ValueError(f"Malformed intraday currency refresh claim: batch status must be claimed for {batch.batchId}.")

    pairs = [constants.normalize_pair(symbol) for symbol in list(batch.symbols)]
    if not pairs:
        raise ValueError(f"Malformed intraday currency refresh claim: batch {batch.batchId} contains no symbols.")
    if int(batch.symbolCount or 0) != len(set(pairs)):
        raise ValueError(
            f"Malformed intraday currency refresh claim: batch {batch.batchId} symbolCount={batch.symbolCount} "
            f"does not match unique pairs={len(set(pairs))}."
        )

    bucket = str(batch.bucketLetter or "").strip().upper()
    if len(bucket) != 1:
        raise ValueError(f"Malformed intraday currency refresh claim: batch {batch.batchId} bucketLetter is invalid.")
    return batch, str(claim.claimToken), sorted(set(pairs))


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


def main() -> int:
    execution_name = _execution_name()
    try:
        preflight_dependencies()
    except Exception:
        logger.exception("Intraday currency refresh preflight failed.")
        return 1

    with ControlPlaneTransport.from_env() as transport:
        try:
            claim = IntradayRefreshClaimResponse.model_validate(
                transport.request_json(
                    "POST",
                    "/api/internal/intraday-refresh/claim",
                    json_body=IntradayRefreshClaimRequest(
                        executionName=execution_name,
                        domain="currency",
                    ).model_dump(mode="json", exclude_none=True),
                )
            )
        except Exception as exc:
            logger.error("Intraday currency refresh claim failed: %s", safe_exception_message(exc, phase="claim"))
            _log_metric("claim", status="failed", error_type=type(exc).__name__)
            return 1

        try:
            active_claim = _validate_refresh_claim(claim)
        except Exception as exc:
            logger.error("Malformed intraday currency refresh claim: %s", safe_exception_message(exc, phase="claim"))
            _log_metric("claim", status="malformed", error_type=type(exc).__name__)
            return 1

        if active_claim is None:
            logger.info("No queued intraday currency refresh batches found.")
            _log_metric("claim", status="no_work")
            return 0

        batch, claim_token, pairs = active_claim
        _log_lifecycle(
            "claim",
            batch_id=batch.batchId,
            watchlist_id=batch.watchlistId,
            bucket=batch.bucketLetter,
            pair_count=len(pairs),
            execution_name=execution_name,
        )
        _log_metric(
            "claim",
            status="claimed",
            pair_count=len(pairs),
            batch_age_seconds=_age_seconds(batch.createdAt),
        )

        try:
            pipeline_started = time.perf_counter()
            _run_currency_refresh_pipeline(pairs)
            _log_metric(
                "pipeline",
                status="ok",
                duration_ms=int((time.perf_counter() - pipeline_started) * 1000),
                pair_count=len(pairs),
            )
        except Exception as exc:
            error = safe_exception_message(exc, phase="pipeline")
            logger.error("Intraday currency refresh batch failed: batch_id=%s error=%s", batch.batchId, error)
            try:
                transport.request_json(
                    "POST",
                    f"/api/internal/intraday-refresh/batches/{batch.batchId}/fail",
                    json_body=IntradayRefreshFailRequest(
                        claimToken=claim_token,
                        error=error,
                    ).model_dump(mode="json"),
                )
            except Exception as fail_exc:
                logger.error(
                    "Intraday currency refresh failure reporting failed: batch_id=%s error=%s",
                    batch.batchId,
                    safe_exception_message(fail_exc, phase="fail_report"),
                )
            _log_metric("pipeline", status="failed", error_type=type(exc).__name__, pair_count=len(pairs))
            return 1

        try:
            complete_payload = IntradayRefreshCompleteRequest(claimToken=claim_token)
            complete_body = complete_payload.model_dump(mode="json")
            payload_bytes = len(json.dumps(complete_body, separators=(",", ":")).encode("utf-8"))
            transport.request_json(
                "POST",
                f"/api/internal/intraday-refresh/batches/{batch.batchId}/complete",
                json_body=complete_body,
            )
            _log_lifecycle(
                "complete",
                batch_id=batch.batchId,
                watchlist_id=batch.watchlistId,
                pair_count=len(pairs),
            )
            _log_metric("complete", status="ok", pair_count=len(pairs), payload_bytes=payload_bytes)
            return 0
        except Exception as exc:
            logger.error(
                "Intraday currency refresh completion status unknown: batch_id=%s error=%s",
                batch.batchId,
                safe_exception_message(exc, phase="complete"),
            )
            _log_lifecycle("completion_unknown", batch_id=batch.batchId, error_type=type(exc).__name__)
            _log_metric("complete", status="unknown", error_type=type(exc).__name__, pair_count=len(pairs))
            return 1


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
