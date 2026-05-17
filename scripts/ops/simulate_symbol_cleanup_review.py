from __future__ import annotations

import argparse
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

from asset_allocation_contracts.symbol_enrichment import (
    SymbolEnrichmentField,
    SymbolEnrichmentResolveResponse,
    SymbolProfileValues,
    SymbolProviderFacts,
)


DEFAULT_REQUESTED_FIELDS = (
    "security_type_norm",
    "exchange_mic",
    "country_of_risk",
    "sector_norm",
    "industry_group_norm",
    "industry_norm",
    "is_adr",
    "is_etf",
    "is_cef",
    "is_preferred",
    "listing_status_norm",
    "issuer_summary_short",
)
SCENARIOS = ("completed", "no-work", "validation-failure")
OVERWRITE_MODES = ("fill_missing", "full_reconcile")
_FAILURE_REASON_LIMIT = 500
_SECRET_ASSIGNMENT_PATTERN = re.compile(
    r"(?i)\b(password|secret|token|key|dsn|authorization|bearer)\b\s*[:=]\s*[^,\s;]+"
)
_URL_CREDENTIAL_PATTERN = re.compile(r"://[^/@\s]+@")
_MIC_BY_EXCHANGE = {
    "NASDAQ": "XNAS",
    "NYSE": "XNYS",
    "NYSE ARCA": "ARCX",
}


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _normalize_symbol(symbol: str) -> str:
    normalized = str(symbol or "").strip().upper()
    if not normalized:
        raise ValueError("symbol values must be non-empty.")
    return normalized


def _requested_fields(values: list[str] | None) -> tuple[SymbolEnrichmentField, ...]:
    raw_values = tuple(values or DEFAULT_REQUESTED_FIELDS)
    allowed = set(SymbolProfileValues.model_fields)
    invalid = sorted({value for value in raw_values if value not in allowed})
    if invalid:
        raise ValueError(f"Unsupported requested field(s): {', '.join(invalid)}.")
    return tuple(cast(SymbolEnrichmentField, value) for value in raw_values)


def _provider_facts(symbol: str) -> SymbolProviderFacts:
    symbol = _normalize_symbol(symbol)
    facts_by_symbol: dict[str, dict[str, object]] = {
        "MSFT": {
            "name": "Microsoft Corporation",
            "description": "Microsoft develops cloud, productivity, operating system, and enterprise software.",
            "sector": "Technology",
            "industry": "Software - Infrastructure",
            "industry2": "Software",
            "country": "US",
            "exchange": "NASDAQ",
            "assetType": "Stock",
            "status": "Active",
        },
        "AAPL": {
            "name": "Apple Inc.",
            "description": "Apple designs consumer devices, services, and software platforms.",
            "sector": "Technology",
            "industry": "Consumer Electronics",
            "industry2": "Hardware",
            "country": "US",
            "exchange": "NASDAQ",
            "assetType": "Stock",
            "status": "Active",
        },
        "SPY": {
            "name": "SPDR S&P 500 ETF Trust",
            "description": "Exchange traded fund tracking the S&P 500.",
            "sector": "Financial Services",
            "industry": "Asset Management",
            "industry2": "Asset Management",
            "country": "US",
            "exchange": "NYSE ARCA",
            "assetType": "ETF",
            "status": "Active",
        },
    }
    payload = {
        "symbol": symbol,
        "name": f"{symbol} Simulated Issuer",
        "description": f"{symbol} simulated issuer facts for symbol cleanup run-review validation.",
        "sector": "Technology",
        "industry": "Software - Application",
        "industry2": "Software",
        "country": "US",
        "exchange": "NASDAQ",
        "assetType": "Stock",
        "ipoDate": None,
        "delistingDate": None,
        "status": "Active",
        "isOptionable": True,
        "sourceNasdaq": True,
        "sourceMassive": True,
        "sourceAlphaVantage": False,
        **facts_by_symbol.get(symbol, {}),
    }
    return SymbolProviderFacts.model_validate(payload)


def _simulated_ai_profile(symbol: str, requested_fields: list[SymbolEnrichmentField]) -> SymbolProfileValues:
    symbol = _normalize_symbol(symbol)
    base_values: dict[str, object] = {
        "security_type_norm": "common_equity",
        "exchange_mic": "XNAS",
        "country_of_risk": "US",
        "sector_norm": "Information Technology",
        "industry_group_norm": "Software & Services",
        "industry_norm": "Systems Software",
        "is_adr": False,
        "is_etf": False,
        "is_cef": False,
        "is_preferred": False,
        "share_class": "Common",
        "listing_status_norm": "active",
        "issuer_summary_short": f"{symbol} is a simulated issuer used for symbol cleanup review validation.",
    }
    if symbol == "SPY":
        base_values.update(
            {
                "security_type_norm": "etf",
                "exchange_mic": "ARCX",
                "sector_norm": "Financial Services",
                "industry_group_norm": "Asset Management",
                "industry_norm": "Exchange Traded Funds",
                "is_etf": True,
                "issuer_summary_short": "SPY is a simulated ETF profile used for cleanup review validation.",
            }
        )
    return SymbolProfileValues.model_validate({field: base_values[str(field)] for field in requested_fields})


def _deterministic_profile_values(provider_facts: SymbolProviderFacts) -> dict[str, object]:
    exchange = str(provider_facts.exchange or "").strip().upper()
    asset_type = str(provider_facts.assetType or "").strip().lower()
    values: dict[str, object] = {
        "country_of_risk": provider_facts.country,
        "exchange_mic": _MIC_BY_EXCHANGE.get(exchange),
        "listing_status_norm": "active" if str(provider_facts.status or "").strip().lower() == "active" else None,
    }
    if "etf" in asset_type or "fund" in asset_type:
        values["security_type_norm"] = "etf"
        values["is_etf"] = True
    elif "stock" in asset_type or "equity" in asset_type:
        values["security_type_norm"] = "common_equity"
    return {key: value for key, value in values.items() if value is not None}


def _simulated_result(
    *,
    symbol: str,
    requested_fields: tuple[SymbolEnrichmentField, ...],
    locked_fields: set[str],
) -> SymbolEnrichmentResolveResponse:
    provider_facts = _provider_facts(symbol)
    deterministic_values = _deterministic_profile_values(provider_facts)
    ai_values = _simulated_ai_profile(symbol, list(requested_fields)).model_dump(mode="json")
    profile_values: dict[str, object] = {}
    deterministic_fields: list[str] = []
    for requested_field in requested_fields:
        field_name = str(requested_field)
        if field_name in locked_fields:
            continue
        if field_name in deterministic_values:
            profile_values[field_name] = deterministic_values[field_name]
            deterministic_fields.append(field_name)
        else:
            profile_values[field_name] = ai_values[field_name]

    warnings = ["simulation_only"]
    if deterministic_fields:
        warnings.append(f"deterministic_fields={','.join(sorted(deterministic_fields))}")
    return SymbolEnrichmentResolveResponse(
        symbol=_normalize_symbol(symbol),
        profile=SymbolProfileValues.model_validate(profile_values),
        model="simulated-symbol-cleanup-review",
        confidence=0.99,
        sourceFingerprint=f"sim-{_normalize_symbol(symbol).lower()}-valid",
        warnings=warnings,
    )


def _non_null_count(values: dict[str, object]) -> int:
    return len([value for value in values.values() if value is not None])


def _sanitize_failure_reason(error: Exception) -> str:
    reason = str(error).strip() or error.__class__.__name__
    reason = re.sub(r"\s+", " ", reason)
    reason = _URL_CREDENTIAL_PATTERN.sub("://<redacted>@", reason)
    reason = _SECRET_ASSIGNMENT_PATTERN.sub(lambda match: f"{match.group(1)}=<redacted>", reason)
    if len(reason) <= _FAILURE_REASON_LIMIT:
        return reason
    return f"{reason[: _FAILURE_REASON_LIMIT - 3]}..."


def _operator_steps(*, run_id: str, enqueue_payload: dict[str, object]) -> list[dict[str, object]]:
    return [
        {
            "step": "targeted_enqueue",
            "method": "POST",
            "path": "/api/system/symbol-enrichment/enqueue",
            "requiresAccess": "system-operate",
            "payload": enqueue_payload,
            "simulationEffect": f"created queued run {run_id}",
        },
        {
            "step": "manual_worker_start",
            "command": "python scripts\\ops\\trigger_job.py --job symbol-cleanup --resource-group AssetAllocationRG",
            "simulationEffect": "started symbol-cleanup-job execution",
        },
        {
            "step": "review_completed_work",
            "method": "GET",
            "path": f"/api/system/symbol-enrichment/runs/{run_id}/work?status=completed",
            "requiresAccess": "system-read",
            "simulationEffect": "returned completed Run Review rows with result_json and update counts",
        },
        {
            "step": "review_failed_work",
            "method": "GET",
            "path": f"/api/system/symbol-enrichment/runs/{run_id}/work?status=failed",
            "requiresAccess": "system-read",
            "simulationEffect": "returned failed Run Review rows with sanitized last_error",
        },
    ]


def simulate_symbol_cleanup_review(
    *,
    symbols: tuple[str, ...] = ("MSFT",),
    overwrite_mode: str = "fill_missing",
    max_symbols: int = 1,
    requested_fields: tuple[SymbolEnrichmentField, ...] = cast(
        tuple[SymbolEnrichmentField, ...], DEFAULT_REQUESTED_FIELDS
    ),
    locked_fields: tuple[str, ...] = (),
    scenario: str = "completed",
    execution_name: str = "symbol-cleanup-job-simulated",
    now: datetime | None = None,
) -> dict[str, object]:
    if overwrite_mode not in OVERWRITE_MODES:
        raise ValueError(f"overwrite_mode must be one of: {', '.join(OVERWRITE_MODES)}.")
    if scenario not in SCENARIOS:
        raise ValueError(f"scenario must be one of: {', '.join(SCENARIOS)}.")
    if max_symbols < 1:
        raise ValueError("max_symbols must be greater than zero.")

    effective_now = now or _utc_now()
    run_id = f"sim-run-{effective_now.strftime('%Y%m%dT%H%M%SZ')}"
    requested_symbols = tuple(_normalize_symbol(symbol) for symbol in symbols)
    selected_symbols = requested_symbols[:max_symbols] if scenario != "no-work" else ()
    enqueue_payload = {
        "fullScan": False,
        "symbols": list(requested_symbols),
        "overwriteMode": overwrite_mode,
        "maxSymbols": max_symbols,
    }
    lifecycle_events: list[dict[str, object]] = [
        {"phase": "preflight_start", "executionName": execution_name},
        {"phase": "preflight_postgres_ok", "executionName": execution_name},
        {"phase": "preflight_control_plane_ok", "executionName": execution_name},
        {"phase": "preflight_ok", "executionName": execution_name},
    ]
    completed_rows: list[dict[str, object]] = []
    failed_rows: list[dict[str, object]] = []
    claimed_count = 0
    completed_count = 0
    failed_count = 0
    accepted_update_count = 0
    rejected_update_count = 0
    locked_skip_count = 0
    overwrite_count = 0

    if not selected_symbols:
        lifecycle_events.extend(
            [
                {"phase": "no_work", "executionName": execution_name},
                {
                    "phase": "pass_complete",
                    "executionName": execution_name,
                    "claimedCount": 0,
                    "completedCount": 0,
                    "failedCount": 0,
                    "deferredToNextRun": False,
                },
            ]
        )

    for index, symbol in enumerate(selected_symbols, start=1):
        work_id = f"{run_id}-work-{index}"
        claimed_count += 1
        lifecycle_events.append(
            {
                "phase": "claim",
                "executionName": execution_name,
                "workId": work_id,
                "runId": run_id,
                "symbol": symbol,
                "attemptCount": 1,
                "claimedCount": claimed_count,
            }
        )
        locked_field_set = set(locked_fields)
        item_locked_skip_count = len([field for field in requested_fields if str(field) in locked_field_set])
        locked_skip_count += item_locked_skip_count

        try:
            if scenario == "validation-failure":
                failed_fields = [str(field) for field in requested_fields if str(field) not in locked_field_set]
                raise ValueError(
                    f"AI did not return requested fields for symbol '{symbol}': {', '.join(failed_fields)}."
                )
            result = _simulated_result(
                symbol=symbol,
                requested_fields=requested_fields,
                locked_fields=locked_field_set,
            )
            result_values = result.profile.model_dump(mode="json")
            item_accepted_count = _non_null_count(result_values)
            item_overwrite_count = item_accepted_count if overwrite_mode == "full_reconcile" else 0
            accepted_update_count += item_accepted_count
            overwrite_count += item_overwrite_count
            completed_count += 1
            completed_rows.append(
                {
                    "workId": work_id,
                    "runId": run_id,
                    "symbol": symbol,
                    "status": "completed",
                    "executionName": execution_name,
                    "requestedFields": list(requested_fields),
                    "acceptedUpdateCount": item_accepted_count,
                    "rejectedUpdateCount": 0,
                    "lockedSkipCount": item_locked_skip_count,
                    "overwriteCount": item_overwrite_count,
                    "resultJson": {
                        "symbol": symbol,
                        "profile": result_values,
                        "warnings": list(result.warnings),
                        "model": result.model,
                        "sourceFingerprint": result.sourceFingerprint,
                    },
                }
            )
            lifecycle_events.append(
                {
                    "phase": "complete",
                    "executionName": execution_name,
                    "workId": work_id,
                    "runId": run_id,
                    "symbol": symbol,
                    "resultApplied": True,
                    "completedCount": completed_count,
                }
            )
        except Exception as exc:
            failed_count += 1
            rejected_updates = len([field for field in requested_fields if str(field) not in locked_field_set])
            rejected_update_count += rejected_updates
            last_error = _sanitize_failure_reason(exc)
            failed_rows.append(
                {
                    "workId": work_id,
                    "runId": run_id,
                    "symbol": symbol,
                    "status": "failed",
                    "executionName": execution_name,
                    "requestedFields": list(requested_fields),
                    "acceptedUpdateCount": 0,
                    "rejectedUpdateCount": rejected_updates,
                    "lockedSkipCount": item_locked_skip_count,
                    "overwriteCount": 0,
                    "lastError": last_error,
                }
            )
            lifecycle_events.append(
                {
                    "phase": "fail_reported",
                    "executionName": execution_name,
                    "workId": work_id,
                    "runId": run_id,
                    "symbol": symbol,
                    "failureReason": last_error,
                    "failedCount": failed_count,
                }
            )

    if selected_symbols:
        lifecycle_events.append(
            {
                "phase": "pass_complete",
                "executionName": execution_name,
                "claimedCount": claimed_count,
                "completedCount": completed_count,
                "failedCount": failed_count,
                "deferredToNextRun": False,
            }
        )

    run_status = "failed" if failed_count else "completed"
    run_summary = None
    if selected_symbols:
        run_summary = {
            "runId": run_id,
            "status": run_status,
            "mode": overwrite_mode,
            "queuedCount": len(selected_symbols),
            "claimedCount": claimed_count,
            "completedCount": completed_count,
            "failedCount": failed_count,
            "acceptedUpdateCount": accepted_update_count,
            "rejectedUpdateCount": rejected_update_count,
            "lockedSkipCount": locked_skip_count,
            "overwriteCount": overwrite_count,
            "startedAt": effective_now.isoformat().replace("+00:00", "Z"),
            "completedAt": effective_now.isoformat().replace("+00:00", "Z"),
        }
    closeout_ready = bool(
        run_summary
        and run_summary["status"] == "completed"
        and run_summary["completedCount"] > 0
        and run_summary["failedCount"] == 0
        and run_summary["acceptedUpdateCount"] > 0
    )
    return {
        "simulationOnly": True,
        "createdAt": effective_now.isoformat().replace("+00:00", "Z"),
        "scenario": scenario,
        "operatorSteps": _operator_steps(run_id=run_id, enqueue_payload=enqueue_payload),
        "run": run_summary,
        "runReview": {
            "completedRows": completed_rows,
            "failedRows": failed_rows,
            "staleClaimedRows": [],
        },
        "lifecycleEvents": lifecycle_events,
        "dataQuality": {
            "closeoutReady": closeout_ready,
            "checks": [
                {
                    "name": "targeted_enqueue_created_work",
                    "passed": bool(selected_symbols),
                    "details": f"{len(selected_symbols)} queued work item(s) simulated.",
                },
                {
                    "name": "worker_pass_completed",
                    "passed": failed_count == 0 and any(event["phase"] == "pass_complete" for event in lifecycle_events),
                    "details": f"claimed={claimed_count}, completed={completed_count}, failed={failed_count}",
                },
                {
                    "name": "run_review_has_completed_counts",
                    "passed": bool(completed_rows) and accepted_update_count > 0,
                    "details": (
                        f"accepted={accepted_update_count}, rejected={rejected_update_count}, "
                        f"locked={locked_skip_count}, overwrite={overwrite_count}"
                    ),
                },
                {
                    "name": "no_stale_claimed_or_failed_work",
                    "passed": failed_count == 0,
                    "details": f"failedRows={len(failed_rows)}, staleClaimedRows=0",
                },
            ],
        },
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Simulate the symbol cleanup targeted rerun and Run Review evidence without external writes."
    )
    parser.add_argument("--symbol", action="append", dest="symbols", default=None, help="Symbol to include. Repeatable.")
    parser.add_argument("--overwrite-mode", default="fill_missing", choices=OVERWRITE_MODES)
    parser.add_argument("--max-symbols", type=int, default=1)
    parser.add_argument("--requested-field", action="append", default=None, help="Requested profile field. Repeatable.")
    parser.add_argument("--locked-field", action="append", default=None, help="Locked profile field to simulate. Repeatable.")
    parser.add_argument("--scenario", default="completed", choices=SCENARIOS)
    parser.add_argument("--execution-name", default="symbol-cleanup-job-simulated")
    parser.add_argument("--output-json", type=Path, default=None, help="Optional file path for the JSON evidence bundle.")
    parser.add_argument("--compact", action="store_true", help="Emit compact JSON instead of indented JSON.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    evidence = simulate_symbol_cleanup_review(
        symbols=tuple(args.symbols or ["MSFT"]),
        overwrite_mode=args.overwrite_mode,
        max_symbols=args.max_symbols,
        requested_fields=_requested_fields(args.requested_field),
        locked_fields=tuple(args.locked_field or ()),
        scenario=args.scenario,
        execution_name=args.execution_name,
    )
    indent = None if args.compact else 2
    payload = json.dumps(evidence, indent=indent, sort_keys=True)
    if args.output_json is not None:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(f"{payload}\n", encoding="utf-8")
    print(payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
