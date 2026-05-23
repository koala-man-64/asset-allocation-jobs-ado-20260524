from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
import json
import logging
import time
from typing import Any, ContextManager, Protocol

from tasks.common.intraday_contracts_compat import (
    IntradayRefreshClaimRequest,
    IntradayRefreshClaimResponse,
    IntradayRefreshCompleteRequest,
    IntradayRefreshFailRequest,
)
from tasks.common.secret_redaction import safe_exception_message


class IntradayRefreshTransport(Protocol):
    def request_json(self, method: str, path: str, *, json_body: object | None = None) -> Any: ...


@dataclass(frozen=True)
class IntradayRefreshWorkerConfig:
    domain: str
    job_name: str
    item_label: str
    logger: logging.Logger
    preflight: Callable[[], None]
    execution_name: Callable[[], str | None]
    normalize_items: Callable[[list[str]], list[str]]
    run_pipeline: Callable[[list[str]], None]
    transport_factory: Callable[[], ContextManager[IntradayRefreshTransport]]
    worker_label: str
    event_name: str
    metric_name: str


def _plural_label(label: str) -> str:
    clean = str(label or "").strip()
    if clean.endswith("y"):
        return f"{clean[:-1]}ies"
    return f"{clean}s"


def _count_field(config: IntradayRefreshWorkerConfig) -> str:
    return f"{config.item_label}_count"


def _claim_label(config: IntradayRefreshWorkerConfig) -> str:
    return config.worker_label.strip().lower()


def _log_structured(
    logger: logging.Logger,
    event_name: str,
    phase: str,
    **fields: object,
) -> None:
    parts = [f"phase={phase}"]
    for key, value in fields.items():
        if value is None:
            continue
        text = str(value).strip()
        if text:
            parts.append(f"{key}={text}")
    logger.info("%s %s", event_name, " ".join(parts))


def _age_seconds(value: datetime | None, *, now: datetime | None = None) -> int | None:
    if value is None:
        return None
    observed = now or datetime.now(UTC)
    timestamp = value.astimezone(UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
    return max(0, int((observed - timestamp).total_seconds()))


def _validate_refresh_claim(
    claim: IntradayRefreshClaimResponse,
    config: IntradayRefreshWorkerConfig,
):
    claim_label = _claim_label(config)
    plural_label = _plural_label(config.item_label)

    if claim.batch is None and claim.claimToken is None:
        return None
    if claim.batch is None or claim.claimToken is None:
        raise ValueError(f"Malformed {claim_label} claim: batch and claimToken must both be present.")

    batch = claim.batch
    domain = str(getattr(batch, "domain", "") or "").strip().lower()
    if domain != config.domain:
        raise ValueError(f"Unsupported {claim_label} domain: {domain or 'missing'}.")
    if str(getattr(batch, "status", "") or "").strip().lower() != "claimed":
        raise ValueError(f"Malformed {claim_label} claim: batch status must be claimed for {batch.batchId}.")

    items = config.normalize_items(list(batch.symbols))
    if not items:
        raise ValueError(f"Malformed {claim_label} claim: batch {batch.batchId} contains no {plural_label}.")
    if int(batch.symbolCount or 0) != len(items):
        raise ValueError(
            f"Malformed {claim_label} claim: batch {batch.batchId} symbolCount={batch.symbolCount} "
            f"does not match unique {plural_label}={len(items)}."
        )

    bucket = str(batch.bucketLetter or "").strip().upper()
    if len(bucket) != 1:
        raise ValueError(f"Malformed {claim_label} claim: batch {batch.batchId} bucketLetter is invalid.")
    return batch, str(claim.claimToken), items


def run_intraday_refresh_worker(config: IntradayRefreshWorkerConfig) -> int:
    execution_name = config.execution_name()
    try:
        config.preflight()
    except Exception:
        config.logger.exception("%s preflight failed.", config.worker_label)
        return 1

    with config.transport_factory() as transport:
        try:
            claim = IntradayRefreshClaimResponse.model_validate(
                transport.request_json(
                    "POST",
                    "/api/internal/intraday-refresh/claim",
                    json_body=IntradayRefreshClaimRequest(
                        executionName=execution_name,
                        domain=config.domain,
                    ).model_dump(mode="json", exclude_none=True),
                )
            )
        except Exception as exc:
            config.logger.error(
                "%s claim failed: %s",
                config.worker_label,
                safe_exception_message(exc, phase="claim"),
            )
            _log_structured(config.logger, config.metric_name, "claim", status="failed", error_type=type(exc).__name__)
            return 1

        try:
            active_claim = _validate_refresh_claim(claim, config)
        except Exception as exc:
            config.logger.error(
                "Malformed %s claim: %s",
                _claim_label(config),
                safe_exception_message(exc, phase="claim"),
            )
            _log_structured(
                config.logger,
                config.metric_name,
                "claim",
                status="malformed",
                error_type=type(exc).__name__,
            )
            return 1

        if active_claim is None:
            config.logger.info("No queued %s batches found.", _claim_label(config))
            _log_structured(config.logger, config.metric_name, "claim", status="no_work")
            return 0

        batch, claim_token, items = active_claim
        count_field = _count_field(config)
        _log_structured(
            config.logger,
            config.event_name,
            "claim",
            batch_id=batch.batchId,
            watchlist_id=batch.watchlistId,
            bucket=batch.bucketLetter,
            execution_name=execution_name,
            **{count_field: len(items)},
        )
        _log_structured(
            config.logger,
            config.metric_name,
            "claim",
            status="claimed",
            batch_age_seconds=_age_seconds(batch.createdAt),
            **{count_field: len(items)},
        )

        try:
            pipeline_started = time.perf_counter()
            config.run_pipeline(items)
            _log_structured(
                config.logger,
                config.metric_name,
                "pipeline",
                status="ok",
                duration_ms=int((time.perf_counter() - pipeline_started) * 1000),
                **{count_field: len(items)},
            )
        except Exception as exc:
            error = safe_exception_message(exc, phase="pipeline")
            config.logger.error("%s batch failed: batch_id=%s error=%s", config.worker_label, batch.batchId, error)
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
                config.logger.error(
                    "%s failure reporting failed: batch_id=%s error=%s",
                    config.worker_label,
                    batch.batchId,
                    safe_exception_message(fail_exc, phase="fail_report"),
                )
            _log_structured(
                config.logger,
                config.metric_name,
                "pipeline",
                status="failed",
                error_type=type(exc).__name__,
                **{count_field: len(items)},
            )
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
            _log_structured(
                config.logger,
                config.event_name,
                "complete",
                batch_id=batch.batchId,
                watchlist_id=batch.watchlistId,
                **{count_field: len(items)},
            )
            _log_structured(
                config.logger,
                config.metric_name,
                "complete",
                status="ok",
                payload_bytes=payload_bytes,
                **{count_field: len(items)},
            )
            return 0
        except Exception as exc:
            config.logger.error(
                "%s completion status unknown: batch_id=%s error=%s",
                config.worker_label,
                batch.batchId,
                safe_exception_message(exc, phase="complete"),
            )
            _log_structured(
                config.logger,
                config.event_name,
                "completion_unknown",
                batch_id=batch.batchId,
                error_type=type(exc).__name__,
            )
            _log_structured(
                config.logger,
                config.metric_name,
                "complete",
                status="unknown",
                error_type=type(exc).__name__,
                **{count_field: len(items)},
            )
            return 1
