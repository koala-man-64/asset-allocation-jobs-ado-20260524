from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

import pandas as pd

from asset_allocation_runtime_common.market_data import core as mdc

try:
    from asset_allocation_runtime_common.providers.massive_gateway_client import MassiveGatewayClient
except Exception:  # pragma: no cover - local package pins can lag during cross-repo work
    MassiveGatewayClient = None  # type: ignore[assignment]

from tasks.common.job_status import resolve_provider_gated_job_run_status
from tasks.common.watermarks import load_watermarks, save_last_success, save_watermarks
from tasks.currency.intraday import constants
from tasks.currency.intraday.config import CurrencyIntradayConfig
from tasks.currency.intraday.storage import computed_at_iso, write_domain_artifact

_WATERMARK_KEY = "currency_intraday_bronze"


@dataclass(frozen=True)
class FetchWindow:
    from_timestamp: datetime
    to_timestamp: datetime
    source: str


def _run_id() -> str:
    execution_name = str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip()
    if execution_name:
        return execution_name
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return f"currency-intraday-bronze-{stamp}-{os.getpid()}"


def _runtime_job_name(default_name: str) -> str:
    configured = str(os.environ.get("CONTAINER_APP_JOB_NAME") or "").strip()
    return configured or default_name


def _parse_utc(value: object, *, field_name: str) -> datetime:
    raw = str(value or "").strip()
    if not raw:
        raise ValueError(f"{field_name} is required.")
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except Exception as exc:
        raise ValueError(f"{field_name} must be an ISO-8601 datetime.") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _watermark_item_key(pair: str, interval: str) -> str:
    return f"{constants.normalize_pair(pair)}:{constants.normalize_interval(interval)}"


def resolve_fetch_window(
    config: CurrencyIntradayConfig,
    *,
    pair: str,
    interval: str,
    watermarks: dict[str, Any],
    now: datetime | None = None,
) -> FetchWindow:
    current = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if config.backfill_from:
        start = _parse_utc(config.backfill_from, field_name="CURRENCY_INTRADAY_BACKFILL_FROM")
        end = (
            _parse_utc(config.backfill_to, field_name="CURRENCY_INTRADAY_BACKFILL_TO")
            if config.backfill_to
            else current
        )
        if start > end:
            raise ValueError("CURRENCY_INTRADAY_BACKFILL_FROM must be <= CURRENCY_INTRADAY_BACKFILL_TO.")
        return FetchWindow(from_timestamp=start, to_timestamp=end, source="backfill")

    item = watermarks.get(_watermark_item_key(pair, interval))
    if isinstance(item, dict):
        last_timestamp = item.get("last_provider_timestamp")
        if last_timestamp:
            last_dt = _parse_utc(last_timestamp, field_name="last_provider_timestamp")
            start = last_dt - timedelta(minutes=config.overlap_minutes)
            if start > current:
                start = current - timedelta(minutes=config.overlap_minutes)
            return FetchWindow(from_timestamp=start, to_timestamp=current, source="watermark")

    if config.backfill_start_date:
        start = _parse_utc(config.backfill_start_date, field_name="CURRENCY_INTRADAY_BACKFILL_START_DATE")
        if start > current:
            raise ValueError("CURRENCY_INTRADAY_BACKFILL_START_DATE must be <= the current runtime timestamp.")
        return FetchWindow(from_timestamp=start, to_timestamp=current, source="backfill_start_date")

    start = current - timedelta(days=config.bootstrap_lookback_days)
    return FetchWindow(from_timestamp=start, to_timestamp=current, source="bootstrap")


def _response_payload(response: Any) -> dict[str, Any]:
    if hasattr(response, "model_dump"):
        return dict(response.model_dump(mode="json", by_alias=True))
    if isinstance(response, dict):
        return dict(response)
    raise TypeError(f"Unexpected currency intraday response type: {type(response).__name__}")


def _max_row_timestamp(payload: dict[str, Any], fallback: datetime) -> str:
    max_timestamp: datetime | None = None
    for row in payload.get("rows") or []:
        if not isinstance(row, dict):
            continue
        raw = row.get("timestamp")
        if not raw:
            continue
        try:
            parsed = _parse_utc(raw, field_name="row.timestamp")
        except Exception:
            continue
        max_timestamp = parsed if max_timestamp is None or parsed > max_timestamp else max_timestamp
    return _iso(max_timestamp or fallback)


def _write_manifest(*, client: Any, run_id: str, entries: list[dict[str, Any]], config: CurrencyIntradayConfig) -> None:
    manifest = {
        "version": 1,
        "runId": run_id,
        "domain": constants.DOMAIN_SLUG,
        "layer": "bronze",
        "jobName": _runtime_job_name(constants.BRONZE_JOB_NAME),
        "createdAt": computed_at_iso(),
        "pairs": list(config.pairs),
        "intervals": list(config.intervals),
        "entryCount": len(entries),
        "rowCount": sum(int(entry.get("rowCount") or 0) for entry in entries),
        "entries": entries,
    }
    mdc.save_json_content(manifest, constants.bronze_manifest_path(run_id), client=client)


def main() -> int:
    mdc.log_environment_diagnostics()
    if MassiveGatewayClient is None:
        raise RuntimeError("asset-allocation-runtime-common with MassiveGatewayClient is required.")

    config = CurrencyIntradayConfig.from_env()
    bronze_client = mdc.get_storage_client(config.bronze_container)
    if bronze_client is None:
        raise RuntimeError("Currency intraday bronze requires a bronze storage client.")

    run_id = _run_id()
    watermarks = load_watermarks(_WATERMARK_KEY)
    entries: list[dict[str, Any]] = []
    failed_count = 0

    with MassiveGatewayClient.from_env() as gateway_client:
        for pair in config.pairs:
            for interval in config.intervals:
                window = resolve_fetch_window(config, pair=pair, interval=interval, watermarks=watermarks)
                response = gateway_client.get_currency_intraday_bars(
                    symbol=pair,
                    interval=interval,
                    from_timestamp=_iso(window.from_timestamp),
                    to_timestamp=_iso(window.to_timestamp),
                    adjusted=config.adjusted,
                    limit=config.limit,
                    pagination=config.pagination,
                )
                payload = _response_payload(response)
                payload["metadata"] = {
                    "domain": constants.DOMAIN_SLUG,
                    "layer": "bronze",
                    "runId": run_id,
                    "fetchWindowSource": window.source,
                    "ingestedAt": computed_at_iso(),
                }
                canonical_pair = constants.normalize_pair(payload.get("symbol") or pair)
                canonical_interval = constants.normalize_interval(payload.get("interval") or interval)
                path = constants.bronze_raw_path(run_id, canonical_pair, canonical_interval)
                mdc.save_json_content(payload, path, client=bronze_client)

                row_count = int(payload.get("rowCount") or 0)
                entries.append(
                    {
                        "pair": canonical_pair,
                        "interval": canonical_interval,
                        "providerSymbol": payload.get("providerSymbol"),
                        "path": path,
                        "rowCount": row_count,
                        "from": payload.get("from"),
                        "to": payload.get("to"),
                    }
                )
                watermarks[_watermark_item_key(canonical_pair, canonical_interval)] = {
                    "last_provider_timestamp": _max_row_timestamp(payload, window.to_timestamp),
                    "last_fetch_to": _iso(window.to_timestamp),
                    "row_count": row_count,
                    "run_id": run_id,
                    "updated_at": computed_at_iso(),
                }

    _write_manifest(client=bronze_client, run_id=run_id, entries=entries, config=config)
    save_watermarks(_WATERMARK_KEY, watermarks)
    write_domain_artifact(
        client=bronze_client,
        layer="bronze",
        job_name=_runtime_job_name(constants.BRONZE_JOB_NAME),
        run_id=run_id,
        tables={f"{entry['pair']}:{entry['interval']}": pd.DataFrame(index=range(int(entry["rowCount"]))) for entry in entries},
        extra_metadata={"manifestPath": constants.bronze_manifest_path(run_id)},
    )

    decision = resolve_provider_gated_job_run_status(
        fatal_failure_count=failed_count,
        provider_call_count=len(entries),
        retryable_provider_failure_count=0,
    )
    save_last_success(
        "bronze_currency_intraday",
        when=datetime.now(timezone.utc),
        metadata={"status": decision.job_status, "entries": len(entries), "failed_count": decision.failed_count},
    )
    mdc.write_line(
        "Bronze currency intraday ingest complete: "
        f"entries={len(entries)} rows={sum(int(entry['rowCount']) for entry in entries)} status={decision.job_status}"
    )
    return decision.exit_code


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job
    from tasks.common.job_trigger import ensure_api_awake_from_env, trigger_next_job_from_env
    from tasks.common.system_health_markers import write_system_health_marker

    job_name = _runtime_job_name(constants.BRONZE_JOB_NAME)
    with mdc.JobLock(job_name, conflict_policy="fail"):
        ensure_api_awake_from_env(required=True)
        raise SystemExit(
            run_logged_job(
                job_name=job_name,
                run=main,
                on_success=(
                    lambda: write_system_health_marker(
                        layer="bronze",
                        domain=constants.DOMAIN_SLUG,
                        job_name=job_name,
                    ),
                    trigger_next_job_from_env,
                ),
            )
        )
