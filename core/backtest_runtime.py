from __future__ import annotations

import json
import logging
import math
import os
import re
import time as monotonic_time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time, timezone
from typing import Any, Iterable

import numpy as np
import pandas as pd
from asset_allocation_runtime_common import BACKTEST_RESULTS_SCHEMA_VERSION, persist_backtest_results

from asset_allocation_contracts.backtest import BacktestExecutionSettings
from asset_allocation_runtime_common.backtest_repository import BacktestRepository
from asset_allocation_runtime_common.foundation.postgres import connect
from asset_allocation_runtime_common.ranking_engine import service as ranking_service
from asset_allocation_runtime_common.ranking_engine.compat import (
    extract_legacy_ranking_universe_config_name,
    normalize_ranking_schema_config_payload,
)
from asset_allocation_runtime_common.ranking_engine.contracts import RankingSchemaConfig
from asset_allocation_runtime_common.domain.regime import (
    DEFAULT_REGIME_MODEL_NAME,
    evaluate_regime_gate,
)
from asset_allocation_runtime_common.regime_repository import RegimeRepository
from asset_allocation_runtime_common.ranking_repository import RankingRepository
from asset_allocation_runtime_common.strategy_engine import StrategyConfig, UniverseDefinition
from asset_allocation_runtime_common.strategy_engine.exit_rules import ExitRuleEvaluator
from asset_allocation_runtime_common.strategy_engine.position_state import PositionState, PriceBar
from asset_allocation_runtime_common.strategy_engine import universe as universe_service
from asset_allocation_runtime_common.strategy_repository import StrategyRepository
from asset_allocation_runtime_common.universe_repository import UniverseRepository
from core.strategy_repository import normalize_strategy_config_document
from core.backtest_rebalance_policy import (
    NormalizedRebalancePolicy,
    normalize_rebalance_frequency,
)
logger = logging.getLogger(__name__)

_BACKTEST_STATUS_QUEUED = "queued"
_BACKTEST_STATUS_RUNNING = "running"
_BACKTEST_STATUS_COMPLETED = "completed"
_TERMINAL_BACKTEST_STATUSES = frozenset({"completed", "failed", "canceled", "cancelled"})
_EXECUTABLE_BACKTEST_STATUSES = frozenset({_BACKTEST_STATUS_QUEUED, _BACKTEST_STATUS_RUNNING})


class BacktestRunNotExecutableError(RuntimeError):
    """Raised when a run is not in a lifecycle state this worker may compute."""

    def __init__(
        self,
        run_id: str,
        *,
        status: str,
        reason: str,
        no_op: bool = False,
    ) -> None:
        super().__init__(
            f"Backtest run '{run_id}' is not executable: status={status or '-'} reason={reason}."
        )
        self.run_id = run_id
        self.status = status
        self.reason = reason
        self.no_op = no_op


class BacktestCompletionUncertainError(RuntimeError):
    """Raised after result publish when terminal completion cannot be confirmed."""

    def __init__(self, run_id: str, *, status: str | None, cause: Exception) -> None:
        clean_status = status or "unknown"
        super().__init__(
            f"Backtest run '{run_id}' published results but completion could not be confirmed: status={clean_status}."
        )
        self.run_id = run_id
        self.status = clean_status
        self.cause = cause

_PRICE_TABLE = "market_data"
_PRICE_COLUMNS = {"open", "high", "low", "close", "volume"}
_DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 60.0
_TRADING_DAYS_PER_YEAR = 252.0
_TRADING_MINUTES_PER_DAY = 390.0
_DEFAULT_ROLLING_WINDOW_DAYS = 63
_RANKING_COLUMNS = ["rebalance_ts", "symbol", "score", "ordinal", "selected", "target_weight", "target_notional"]
_VIX_SYMBOL = "^VIX"
_RESEARCH_INTEGRITY_STRICT = "strict"
_RESEARCH_INTEGRITY_LEGACY = "legacy_replay"
_BENCHMARK_ATTRIBUTION_METHOD = "simple_total_return"
_BENCHMARK_ATTRIBUTION_INSUFFICIENT_DATA = "benchmark_attribution_insufficient_data"
_SLOW_AVAILABILITY_COLUMNS = (
    "available_at",
    "available_ts",
    "published_at",
    "published_ts",
    "accepted_at",
    "filed_at",
)


class BacktestDataQualityError(RuntimeError):
    def __init__(self, message: str, *, event: dict[str, Any]):
        super().__init__(message)
        self.event = event


@dataclass(frozen=True)
class RebalanceTarget:
    target_weight: float
    target_notional: float | None = None
    target_quantity: float | None = None


@dataclass(frozen=True)
class PendingRebalancePlan:
    targets: dict[str, RebalanceTarget]
    requested_weights: dict[str, float]
    requested_residual_cash_weight: float = 0.0
    residual_reason_code: str | None = None
    blocked_holding_period_symbols: dict[str, float] | None = None
    preserved_removed_symbols: dict[str, float] | None = None
    rank_decay_symbols: dict[str, dict[str, Any]] | None = None
    current_weights: dict[str, float] | None = None
    partial_rebalance_required: bool = False
    partial_reason_codes: tuple[str, ...] = ()


@dataclass(frozen=True)
class TargetExecutionPlan:
    target_quantities: dict[str, float]
    requested_weights: dict[str, float]
    executed_weights: dict[str, float]
    requested_residual_cash_weight: float
    executed_residual_cash_weight: float
    residual_reason_code: str | None = None
    policy_events: tuple[dict[str, Any], ...] = ()


@dataclass(frozen=True)
class ScheduledRebalancePlan:
    pending_plan: PendingRebalancePlan
    signal_ts: datetime
    signal_bar_index: int
    execute_bar_index: int


@dataclass(frozen=True)
class ResolvedBacktestDefinition:
    strategy_name: str
    strategy_version: int | None
    strategy_config: StrategyConfig
    strategy_config_raw: dict[str, Any]
    strategy_universe: UniverseDefinition
    ranking_schema_name: str
    ranking_schema_version: int | None
    ranking_schema: RankingSchemaConfig
    ranking_universe_name: str | None
    ranking_universe_version: int | None
    ranking_universe: UniverseDefinition
    regime_model_name: str | None = None
    regime_model_version: int | None = None
    regime_model_config: dict[str, Any] | None = None


@dataclass
class PolicyRuntimeState:
    strategy_nav_baseline: float | None = None
    strategy_nav_peak: float | None = None
    strategy_cooldown_until_index: int | None = None
    vix_spike_streak: int = 0
    vix_spike_halt_until_index: int | None = None
    vix_spike_missing_event_emitted: bool = False
    strategy_approval_required: bool = False
    strategy_approval_emitted: bool = False
    strategy_exposure_multiplier: float = 1.0
    strategy_freeze_buys: bool = False
    position_cooldown_until: dict[str, int] = field(default_factory=dict)
    position_approval_required: set[str] = field(default_factory=set)
    position_approval_emitted: set[str] = field(default_factory=set)


def _research_integrity_mode(run: dict[str, Any]) -> str:
    for source in (run, run.get("config"), run.get("effective_config")):
        if not isinstance(source, dict):
            continue
        raw = source.get("researchIntegrityMode") or source.get("research_integrity_mode")
        mode = str(raw or "").strip()
        if mode:
            if mode not in {_RESEARCH_INTEGRITY_STRICT, _RESEARCH_INTEGRITY_LEGACY}:
                raise ValueError(f"Unsupported researchIntegrityMode '{mode}'.")
            return mode
    return _RESEARCH_INTEGRITY_STRICT


def _execution_settings_from_run(run: dict[str, Any]) -> BacktestExecutionSettings | None:
    candidate_payloads: list[dict[str, Any]] = []
    for source in (run, run.get("config"), run.get("effective_config")):
        if not isinstance(source, dict):
            continue
        raw_settings = source.get("executionSettings") or source.get("assumptions")
        if isinstance(raw_settings, dict):
            candidate_payloads.append(raw_settings)
        nested_execution = source.get("execution")
        if isinstance(nested_execution, dict):
            nested_settings = nested_execution.get("executionSettings") or nested_execution.get("assumptions")
            if isinstance(nested_settings, dict):
                candidate_payloads.append(nested_settings)
    for payload in candidate_payloads:
        validated = BacktestExecutionSettings.model_validate(payload)
        if validated.model_dump(exclude_none=True):
            return validated
    return None


def _run_status(run: dict[str, Any] | None) -> str:
    if not isinstance(run, dict):
        return ""
    return str(run.get("status") or "").strip().lower()


def _run_execution_name(run: dict[str, Any] | None) -> str:
    if not isinstance(run, dict):
        return ""
    return str(run.get("execution_name") or run.get("executionName") or "").strip()


def _assert_backtest_run_executable(
    run: dict[str, Any],
    *,
    run_id: str,
    execution_name: str | None,
) -> None:
    status = _run_status(run)
    if status in _TERMINAL_BACKTEST_STATUSES:
        raise BacktestRunNotExecutableError(run_id, status=status, reason="terminal_state", no_op=True)
    if status not in _EXECUTABLE_BACKTEST_STATUSES:
        raise BacktestRunNotExecutableError(run_id, status=status, reason="unsupported_state")
    if status == _BACKTEST_STATUS_RUNNING and execution_name:
        owner = _run_execution_name(run)
        if owner and owner != execution_name:
            raise BacktestRunNotExecutableError(run_id, status=status, reason="foreign_execution_owner", no_op=True)


def _strict_research_integrity(mode: str) -> bool:
    return mode != _RESEARCH_INTEGRITY_LEGACY


def _record_data_quality_event(
    events: list[dict[str, Any]],
    *,
    run_id: str,
    bar_ts: datetime,
    severity: str,
    table_name: str,
    reason_code: str,
    action: str,
    symbol: str | None = None,
    field_name: str | None = None,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    event = {
        "run_id": run_id,
        "event_seq": len(events) + 1,
        "bar_ts": bar_ts.isoformat(),
        "severity": severity,
        "table_name": table_name,
        "symbol": symbol,
        "field_name": field_name,
        "reason_code": reason_code,
        "action": action,
        "details": dict(details or {}),
    }
    events.append(event)
    return event


def _fail_strict_data_quality(
    events: list[dict[str, Any]],
    *,
    run_id: str,
    bar_ts: datetime,
    table_name: str,
    reason_code: str,
    symbol: str | None = None,
    field_name: str | None = None,
    details: dict[str, Any] | None = None,
) -> None:
    event = _record_data_quality_event(
        events,
        run_id=run_id,
        bar_ts=bar_ts,
        severity="fatal",
        table_name=table_name,
        symbol=symbol,
        field_name=field_name,
        reason_code=reason_code,
        action="fail_strict_backtest",
        details=details,
    )
    raise BacktestDataQualityError(
        f"Strict backtest data-quality failure: {reason_code}"
        f"{f' symbol={symbol}' if symbol else ''}"
        f"{f' field={field_name}' if field_name else ''}",
        event=event,
    )


def _ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _assert_no_duplicate_snapshot_symbols(
    snapshot: pd.DataFrame,
    *,
    run_id: str,
    bar_ts: datetime,
    research_integrity_mode: str,
    data_quality_event_rows: list[dict[str, Any]],
) -> None:
    if not _strict_research_integrity(research_integrity_mode):
        return
    if snapshot.empty or "symbol" not in snapshot.columns:
        return
    normalized = snapshot["symbol"].astype(str).str.strip().str.upper()
    normalized = normalized[normalized != ""]
    duplicate_symbols = sorted({symbol for symbol in normalized[normalized.duplicated(keep=False)].tolist() if symbol})
    if not duplicate_symbols:
        return
    _fail_strict_data_quality(
        data_quality_event_rows,
        run_id=run_id,
        bar_ts=bar_ts,
        table_name="snapshot",
        symbol=duplicate_symbols[0],
        field_name="symbol",
        reason_code="duplicate_symbol_rows_same_bar",
        details={
            "researchIntegrityMode": research_integrity_mode,
            "duplicateSymbols": duplicate_symbols,
        },
    )


def _session_bounds(ts: datetime) -> tuple[datetime, datetime]:
    start = datetime.combine(ts.date(), time.min, tzinfo=timezone.utc)
    end = datetime.combine(ts.date(), time.max, tzinfo=timezone.utc)
    return start, end


def _normalize_timestamp_value(value: Any, *, kind: str) -> datetime:
    if isinstance(value, datetime):
        return _ensure_utc(value)
    parsed = pd.to_datetime(value, utc=True, errors="coerce")
    if pd.isna(parsed):
        raise ValueError(f"Unable to normalize timestamp value: {value!r}")
    if kind == "slower":
        parsed = parsed.normalize()
    return parsed.to_pydatetime()


def _normalize_benchmark_symbol(value: Any) -> str | None:
    if value is None:
        return None
    symbol = str(value).strip().upper()
    return symbol or None


def _benchmark_timestamp_key(value: Any) -> datetime | None:
    if value is None:
        return None
    parsed = pd.to_datetime(value, utc=True, errors="coerce")
    if pd.isna(parsed):
        return None
    return parsed.to_pydatetime()


def _bounds_for_spec(spec: universe_service.UniverseTableSpec, start_ts: datetime, end_ts: datetime) -> tuple[Any, Any]:
    if spec.as_of_kind == "intraday":
        return start_ts, end_ts
    return start_ts.date(), end_ts.date()


def _load_benchmark_close_by_timestamp(
    dsn: str,
    *,
    table_spec: universe_service.UniverseTableSpec,
    benchmark_symbol: str,
    start_ts: datetime,
    end_ts: datetime,
    bar_size: str | None,
) -> tuple[dict[datetime, float], set[datetime]]:
    if "close" not in table_spec.columns:
        return {}, set()

    start_bound, end_bound = _bounds_for_spec(table_spec, start_ts, end_ts)
    as_of_sql = universe_service._quote_identifier(table_spec.as_of_column)
    close_sql = universe_service._quote_identifier("close")
    symbol_sql = universe_service._quote_identifier("symbol")
    sql = f"""
        SELECT {as_of_sql} AS as_of_value, {close_sql} AS close_value
        FROM "gold".{universe_service._quote_identifier(_PRICE_TABLE)}
        WHERE {as_of_sql} >= %s
          AND {as_of_sql} <= %s
          AND UPPER({symbol_sql}) = %s
    """
    params: list[Any] = [start_bound, end_bound, benchmark_symbol]
    if bar_size and "bar_size" in table_spec.columns:
        sql += f" AND {universe_service._quote_identifier('bar_size')} = %s"
        params.append(bar_size)
    sql += " ORDER BY as_of_value"

    with connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()

    closes: dict[datetime, float] = {}
    seen_timestamps: set[datetime] = set()
    duplicate_timestamps: set[datetime] = set()
    for row in rows:
        if not row or row[0] is None:
            continue
        timestamp = _normalize_timestamp_value(row[0], kind=table_spec.as_of_kind)
        if timestamp in seen_timestamps:
            duplicate_timestamps.add(timestamp)
            closes.pop(timestamp, None)
            continue
        seen_timestamps.add(timestamp)
        close = _maybe_float(row[1])
        if close is None or close <= 0:
            continue
        closes[timestamp] = close
    return closes, duplicate_timestamps


def _load_run_schedule(
    dsn: str,
    *,
    table_name: str,
    table_spec: universe_service.UniverseTableSpec,
    start_ts: datetime,
    end_ts: datetime,
    bar_size: str | None,
) -> list[datetime]:
    start_bound, end_bound = _bounds_for_spec(table_spec, start_ts, end_ts)
    sql = f"""
        SELECT DISTINCT {universe_service._quote_identifier(table_spec.as_of_column)} AS as_of_value
        FROM "gold".{universe_service._quote_identifier(table_name)}
        WHERE {universe_service._quote_identifier(table_spec.as_of_column)} >= %s
          AND {universe_service._quote_identifier(table_spec.as_of_column)} <= %s
    """
    params: list[Any] = [start_bound, end_bound]
    if bar_size and "bar_size" in table_spec.columns:
        sql += f" AND {universe_service._quote_identifier('bar_size')} = %s"
        params.append(bar_size)
    sql += " ORDER BY as_of_value"

    with connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    return [_normalize_timestamp_value(row[0], kind=table_spec.as_of_kind) for row in rows if row and row[0] is not None]


def _load_exact_coverage(
    dsn: str,
    *,
    table_name: str,
    table_spec: universe_service.UniverseTableSpec,
    start_ts: datetime,
    end_ts: datetime,
    bar_size: str | None,
) -> set[datetime]:
    return set(
        _load_run_schedule(
            dsn,
            table_name=table_name,
            table_spec=table_spec,
            start_ts=start_ts,
            end_ts=end_ts,
            bar_size=bar_size,
        )
    )


def _value_series(
    raw: pd.Series,
    *,
    column_spec: universe_service.UniverseColumnSpec,
) -> pd.Series:
    if column_spec.value_kind == "number":
        return pd.to_numeric(raw, errors="coerce")
    if column_spec.value_kind == "boolean":
        return raw.astype("boolean")
    if column_spec.value_kind in {"date", "datetime"}:
        return pd.to_datetime(raw, utc=True, errors="coerce")
    return raw.astype("string")


def _prepare_loaded_frame(
    frame: pd.DataFrame,
    *,
    table_name: str,
    table_spec: universe_service.UniverseTableSpec,
    selected_columns: Iterable[str],
) -> pd.DataFrame:
    normalized_columns = list(selected_columns)
    if frame.empty:
        return pd.DataFrame(columns=["as_of", "symbol", *[f"{table_name}__{name}" for name in normalized_columns]])
    out = frame.copy()
    out["symbol"] = out["symbol"].astype("string").str.strip().str.upper()
    out["as_of"] = pd.to_datetime(out["as_of"], utc=True, errors="coerce")
    for column_name in normalized_columns:
        out[f"{table_name}__{column_name}"] = _value_series(out[column_name], column_spec=table_spec.columns[column_name])
    return out[["as_of", "symbol", *[f"{table_name}__{name}" for name in normalized_columns]]]


def _load_intraday_session_frames(
    dsn: str,
    *,
    table_specs: dict[str, universe_service.UniverseTableSpec],
    required_columns: dict[str, set[str]],
    session_start: datetime,
    session_end: datetime,
    bar_size: str | None,
) -> dict[str, pd.DataFrame]:
    frames: dict[str, pd.DataFrame] = {}
    with connect(dsn) as conn:
        for table_name, columns in required_columns.items():
            spec = table_specs[table_name]
            if spec.as_of_kind != "intraday":
                continue
            selected_columns = sorted(columns)
            select_parts = [
                f"{universe_service._quote_identifier(spec.as_of_column)} AS as_of",
                f'{universe_service._quote_identifier("symbol")} AS symbol',
            ]
            select_parts.extend(universe_service._quote_identifier(column) for column in selected_columns)
            sql = f"""
                SELECT {", ".join(select_parts)}
                FROM "gold".{universe_service._quote_identifier(table_name)}
                WHERE {universe_service._quote_identifier(spec.as_of_column)} >= %s
                  AND {universe_service._quote_identifier(spec.as_of_column)} <= %s
            """
            params: list[Any] = [session_start, session_end]
            if bar_size and "bar_size" in spec.columns:
                sql += f" AND {universe_service._quote_identifier('bar_size')} = %s"
                params.append(bar_size)
            with conn.cursor() as cur:
                cur.execute(sql, params)
                rows = cur.fetchall()
                columns_in_result = [desc.name for desc in cur.description]
            frame = pd.DataFrame(rows, columns=columns_in_result)
            frames[table_name] = _prepare_loaded_frame(
                frame,
                table_name=table_name,
                table_spec=spec,
                selected_columns=selected_columns,
            )
    return frames


def _column_is_datetime_like(spec: universe_service.UniverseTableSpec, column_name: str) -> bool:
    column_spec = spec.columns.get(column_name)
    if column_spec is None:
        return False
    if column_spec.value_kind == "datetime":
        return True
    return any(token in str(column_spec.data_type).lower() for token in ("timestamp", "timestamptz", "datetime"))


def _availability_column_for_spec(spec: universe_service.UniverseTableSpec) -> str | None:
    for column_name in _SLOW_AVAILABILITY_COLUMNS:
        if column_name in spec.columns and _column_is_datetime_like(spec, column_name):
            return column_name
    return None


def _slow_frame_requires_bar_timestamp(
    spec: universe_service.UniverseTableSpec,
    *,
    research_integrity_mode: str,
) -> bool:
    if not _strict_research_integrity(research_integrity_mode):
        return False
    return _availability_column_for_spec(spec) is not None or _column_is_datetime_like(spec, spec.as_of_column)


def _split_slow_required_columns(
    table_specs: dict[str, universe_service.UniverseTableSpec],
    required_columns: dict[str, set[str]],
    *,
    research_integrity_mode: str,
) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    stable_required: dict[str, set[str]] = {}
    dynamic_required: dict[str, set[str]] = {}
    for table_name, columns in required_columns.items():
        spec = table_specs[table_name]
        if spec.as_of_kind == "intraday":
            continue
        target = (
            dynamic_required
            if _slow_frame_requires_bar_timestamp(spec, research_integrity_mode=research_integrity_mode)
            else stable_required
        )
        target[table_name] = set(columns)
    return stable_required, dynamic_required


def _slow_frame_point_in_time_filter(
    spec: universe_service.UniverseTableSpec,
    *,
    as_of_ts: datetime,
    research_integrity_mode: str,
) -> tuple[str, list[Any], list[str]]:
    as_of_column_sql = universe_service._quote_identifier(spec.as_of_column)
    availability_column = _availability_column_for_spec(spec)
    if _strict_research_integrity(research_integrity_mode) and availability_column is not None:
        availability_column_sql = universe_service._quote_identifier(availability_column)
        return (
            f"{availability_column_sql} <= %s",
            [as_of_ts],
            [availability_column_sql, as_of_column_sql],
        )
    if _strict_research_integrity(research_integrity_mode) and _column_is_datetime_like(spec, spec.as_of_column):
        return (f"{as_of_column_sql} <= %s", [as_of_ts], [as_of_column_sql])
    if _strict_research_integrity(research_integrity_mode):
        return (f"{as_of_column_sql} < %s", [as_of_ts.date()], [as_of_column_sql])
    return (f"{as_of_column_sql} <= %s", [as_of_ts.date()], [as_of_column_sql])


def _load_slow_frames(
    dsn: str,
    *,
    table_specs: dict[str, universe_service.UniverseTableSpec],
    required_columns: dict[str, set[str]],
    as_of_ts: datetime,
    bar_size: str | None,
    research_integrity_mode: str = _RESEARCH_INTEGRITY_STRICT,
) -> dict[str, pd.DataFrame]:
    frames: dict[str, pd.DataFrame] = {}
    with connect(dsn) as conn:
        for table_name, columns in required_columns.items():
            spec = table_specs[table_name]
            if spec.as_of_kind == "intraday":
                continue
            selected_columns = sorted(columns)
            select_parts = [
                f"{universe_service._quote_identifier(spec.as_of_column)} AS as_of",
                f'{universe_service._quote_identifier("symbol")} AS symbol',
            ]
            select_parts.extend(universe_service._quote_identifier(column) for column in selected_columns)
            pit_filter_sql, pit_params, pit_order_columns = _slow_frame_point_in_time_filter(
                spec,
                as_of_ts=as_of_ts,
                research_integrity_mode=research_integrity_mode,
            )
            sql = f"""
                SELECT DISTINCT ON ({universe_service._quote_identifier('symbol')})
                    {", ".join(select_parts)}
                FROM "gold".{universe_service._quote_identifier(table_name)}
                WHERE {pit_filter_sql}
            """
            params: list[Any] = list(pit_params)
            if bar_size and "bar_size" in spec.columns:
                sql += f" AND {universe_service._quote_identifier('bar_size')} = %s"
                params.append(bar_size)
            order_columns_sql = ",\n                    ".join(f"{column} DESC NULLS LAST" for column in pit_order_columns)
            sql += f"""
                ORDER BY
                    {universe_service._quote_identifier('symbol')},
                    {order_columns_sql}
            """
            with conn.cursor() as cur:
                cur.execute(sql, params)
                rows = cur.fetchall()
                columns_in_result = [desc.name for desc in cur.description]
            frame = pd.DataFrame(rows, columns=columns_in_result)
            frames[table_name] = _prepare_loaded_frame(
                frame,
                table_name=table_name,
                table_spec=spec,
                selected_columns=selected_columns,
            )
    return frames


def _snapshot_for_timestamp(
    ts: datetime,
    *,
    intraday_frames: dict[str, pd.DataFrame] | None = None,
    slow_frames: dict[str, pd.DataFrame] | None = None,
    intraday_frames_by_ts: dict[pd.Timestamp, list[pd.DataFrame]] | None = None,
    prepared_slow_frames: list[pd.DataFrame] | None = None,
) -> pd.DataFrame:
    ts_key = pd.Timestamp(ts)
    frames: list[pd.DataFrame] = []
    if intraday_frames_by_ts is not None:
        frames.extend(frame.copy() for frame in intraday_frames_by_ts.get(ts_key, []))
    else:
        for frame in (intraday_frames or {}).values():
            if frame.empty:
                continue
            exact = frame[frame["as_of"] == ts_key]
            if exact.empty:
                continue
            frames.append(_prepare_snapshot_frame(exact))
    if prepared_slow_frames is not None:
        frames.extend(frame.copy() for frame in prepared_slow_frames)
    else:
        for frame in (slow_frames or {}).values():
            if frame.empty:
                continue
            frames.append(_prepare_snapshot_frame(frame))
    return _merge_snapshot_frames(ts_key, frames)


def _prepare_snapshot_frame(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return pd.DataFrame(columns=[column for column in frame.columns if column != "as_of"])
    prepared = frame.drop(columns=["as_of"], errors="ignore")
    if "symbol" not in prepared.columns:
        return prepared.reset_index(drop=True)
    return prepared.reset_index(drop=True)


def _build_intraday_frames_by_timestamp(
    intraday_frames: dict[str, pd.DataFrame],
) -> dict[pd.Timestamp, list[pd.DataFrame]]:
    frames_by_ts: dict[pd.Timestamp, list[pd.DataFrame]] = defaultdict(list)
    for frame in intraday_frames.values():
        if frame.empty or "as_of" not in frame.columns:
            continue
        working = frame.copy()
        working["as_of"] = pd.to_datetime(working["as_of"], utc=True, errors="coerce")
        working = working.dropna(subset=["as_of"])
        if working.empty:
            continue
        for as_of, exact in working.groupby("as_of", sort=False):
            prepared = _prepare_snapshot_frame(exact)
            if not prepared.empty:
                frames_by_ts[pd.Timestamp(as_of)].append(prepared)
    return frames_by_ts


def _prepare_slow_snapshot_frames(slow_frames: dict[str, pd.DataFrame]) -> list[pd.DataFrame]:
    prepared_frames: list[pd.DataFrame] = []
    for frame in slow_frames.values():
        if frame.empty:
            continue
        prepared = _prepare_snapshot_frame(frame)
        if not prepared.empty:
            prepared_frames.append(prepared)
    return prepared_frames


def _prepared_dynamic_slow_frames_for_timestamp(
    dsn: str,
    *,
    table_specs: dict[str, universe_service.UniverseTableSpec],
    dynamic_required_columns: dict[str, set[str]],
    as_of_ts: datetime,
    bar_size: str | None,
    research_integrity_mode: str,
    cache: dict[pd.Timestamp, list[pd.DataFrame]],
) -> list[pd.DataFrame]:
    if not dynamic_required_columns:
        return []
    cache_key = pd.Timestamp(as_of_ts)
    cached = cache.get(cache_key)
    if cached is None:
        dynamic_slow_frames = _load_slow_frames(
            dsn,
            table_specs=table_specs,
            required_columns=dynamic_required_columns,
            as_of_ts=as_of_ts,
            bar_size=bar_size,
            research_integrity_mode=research_integrity_mode,
        )
        cached = _prepare_slow_snapshot_frames(dynamic_slow_frames)
        cache[cache_key] = cached
    return [frame.copy() for frame in cached]


def _merge_snapshot_frames(ts: pd.Timestamp, frames: list[pd.DataFrame]) -> pd.DataFrame:
    merged: pd.DataFrame | None = None
    for frame in frames:
        if merged is None:
            merged = frame.copy()
        else:
            merged = merged.merge(frame, on="symbol", how="outer")
    if merged is None:
        return pd.DataFrame(columns=["date", "symbol"])
    merged["date"] = ts
    return merged.reset_index(drop=True)


def _resolve_strategy_universe(
    dsn: str,
    *,
    strategy_config: StrategyConfig,
    fallback_universe: UniverseDefinition,
) -> UniverseDefinition:
    if strategy_config.universe is not None:
        return strategy_config.universe
    universe_ref = strategy_config.componentRefs.universe if strategy_config.componentRefs else None
    if universe_ref is not None:
        record = UniverseRepository(dsn).get_universe_config_revision(universe_ref.name, universe_ref.version)
        if record:
            return UniverseDefinition.model_validate(record.get("config") or {})
    if strategy_config.universeConfigName:
        record = UniverseRepository(dsn).get_universe_config_revision(
            strategy_config.universeConfigName,
            strategy_config.universeConfigVersion,
        )
        if record:
            return UniverseDefinition.model_validate(record.get("config") or {})
    return fallback_universe


def resolve_backtest_definition_from_config(
    dsn: str,
    *,
    strategy_config_raw: dict[str, Any],
    strategy_name: str | None = None,
    strategy_version: int | None = None,
    ranking_schema_name: str | None = None,
    ranking_schema_version: int | None = None,
    universe_name: str | None = None,
    universe_version: int | None = None,
    regime_model_name: str | None = None,
    regime_model_version: int | None = None,
) -> ResolvedBacktestDefinition:
    ranking_repo = RankingRepository(dsn)
    universe_repo = UniverseRepository(dsn)

    normalized_strategy_config = normalize_strategy_config_document(strategy_config_raw)
    strategy_config = StrategyConfig.model_validate(normalized_strategy_config)
    component_refs = strategy_config.componentRefs
    ranking_ref = component_refs.ranking if component_refs else None
    universe_ref = component_refs.universe if component_refs else None
    resolved_ranking_schema_name = str(
        ranking_schema_name
        or (ranking_ref.name if ranking_ref else None)
        or strategy_config.rankingSchemaName
        or ""
    ).strip()
    resolved_ranking_schema_version = (
        ranking_schema_version
        or (ranking_ref.version if ranking_ref else None)
        or strategy_config.rankingSchemaVersion
    )
    strategy_subject = f"Strategy '{strategy_name}'" if strategy_name else "Strategy config"
    if not resolved_ranking_schema_name:
        raise ValueError(f"{strategy_subject} does not reference a ranking schema.")

    ranking_record = ranking_repo.get_ranking_schema_revision(
        resolved_ranking_schema_name,
        resolved_ranking_schema_version,
    )
    if not ranking_record:
        raise ValueError(f"Ranking schema '{resolved_ranking_schema_name}' not found.")
    ranking_schema_config = ranking_record.get("config") or {}
    ranking_schema = RankingSchemaConfig.model_validate(
        normalize_ranking_schema_config_payload(ranking_schema_config)
    )
    legacy_ranking_universe_name = extract_legacy_ranking_universe_config_name(ranking_schema_config)

    resolved_universe_name = str(
        universe_name
        or (universe_ref.name if universe_ref else None)
        or legacy_ranking_universe_name
        or strategy_config.universeConfigName
        or ""
    ).strip() or None
    resolved_universe_version = universe_version or (universe_ref.version if universe_ref else None)
    if not resolved_universe_name:
        raise ValueError(f"Ranking schema '{resolved_ranking_schema_name}' does not reference a universe config.")

    universe_record = universe_repo.get_universe_config_revision(
        resolved_universe_name,
        resolved_universe_version,
    )
    if not universe_record:
        raise ValueError(f"Universe config '{resolved_universe_name}' not found.")

    ranking_universe = UniverseDefinition.model_validate(universe_record.get("config") or {})
    strategy_universe = _resolve_strategy_universe(
        dsn,
        strategy_config=strategy_config,
        fallback_universe=ranking_universe,
    )
    resolved_regime_name, resolved_regime_version, resolved_regime_config = _resolve_regime_revision(
        dsn,
        strategy_config=strategy_config,
        regime_model_name=regime_model_name,
        regime_model_version=regime_model_version,
    )
    return ResolvedBacktestDefinition(
        strategy_name=strategy_name,
        strategy_version=strategy_version,
        strategy_config=strategy_config,
        strategy_config_raw=normalized_strategy_config,
        strategy_universe=strategy_universe,
        ranking_schema_name=resolved_ranking_schema_name,
        ranking_schema_version=int(ranking_record["version"]),
        ranking_schema=ranking_schema,
        ranking_universe_name=resolved_universe_name,
        ranking_universe_version=int(universe_record["version"]),
        ranking_universe=ranking_universe,
        regime_model_name=resolved_regime_name,
        regime_model_version=resolved_regime_version,
        regime_model_config=resolved_regime_config,
    )


def resolve_backtest_definition(
    dsn: str,
    *,
    strategy_name: str,
    strategy_version: int | None = None,
    regime_model_name: str | None = None,
    regime_model_version: int | None = None,
) -> ResolvedBacktestDefinition:
    strategy_repo = StrategyRepository(dsn)

    strategy_revision = strategy_repo.get_strategy_revision(strategy_name, strategy_version)
    if strategy_revision:
        strategy_config_raw = dict(strategy_revision.get("config") or {})
    else:
        strategy_record = strategy_repo.get_strategy(strategy_name)
        if not strategy_record:
            raise ValueError(f"Strategy '{strategy_name}' not found.")
        strategy_config_raw = dict(strategy_record.get("config") or {})

    return resolve_backtest_definition_from_config(
        dsn,
        strategy_name=strategy_name,
        strategy_version=(int(strategy_revision["version"]) if strategy_revision else None),
        strategy_config_raw=strategy_config_raw,
        ranking_schema_name=(strategy_revision or {}).get("ranking_schema_name"),
        ranking_schema_version=(
            int(strategy_revision["ranking_schema_version"])
            if strategy_revision and strategy_revision.get("ranking_schema_version") is not None
            else None
        ),
        universe_name=(strategy_revision or {}).get("universe_name"),
        universe_version=(
            int(strategy_revision["universe_version"])
            if strategy_revision and strategy_revision.get("universe_version") is not None
            else None
        ),
        regime_model_name=regime_model_name,
        regime_model_version=regime_model_version,
    )


def _normalized_text(value: Any) -> str | None:
    text = str(value or "").strip()
    return text or None


def _normalized_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def resolve_backtest_definition_for_run(
    dsn: str,
    *,
    run: dict[str, Any],
) -> ResolvedBacktestDefinition:
    effective_config = run.get("effective_config") if isinstance(run.get("effective_config"), dict) else {}
    input_mode = str(effective_config.get("inputMode") or "").strip().lower()
    if input_mode == "inline":
        strategy_payload = effective_config.get("strategy")
        if not isinstance(strategy_payload, dict) or not strategy_payload:
            raise ValueError(f"Run '{run.get('run_id')}' is missing inline strategy configuration.")
        pins = effective_config.get("pins") if isinstance(effective_config.get("pins"), dict) else {}
        return resolve_backtest_definition_from_config(
            dsn,
            strategy_config_raw=strategy_payload,
            ranking_schema_name=_normalized_text(pins.get("rankingSchemaName")),
            ranking_schema_version=_normalized_int(pins.get("rankingSchemaVersion")),
            universe_name=_normalized_text(pins.get("universeName")),
            universe_version=_normalized_int(pins.get("universeVersion")),
            regime_model_name=_normalized_text(pins.get("regimeModelName")),
            regime_model_version=_normalized_int(pins.get("regimeModelVersion")),
        )
    strategy_name = _normalized_text(run.get("strategy_name"))
    if not strategy_name:
        raise ValueError(f"Run '{run.get('run_id')}' does not have a saved strategy reference.")
    return resolve_backtest_definition(
        dsn,
        strategy_name=strategy_name,
        strategy_version=_normalized_int(run.get("strategy_version")),
        regime_model_name=_normalized_text(run.get("regime_model_name")),
        regime_model_version=_normalized_int(run.get("regime_model_version")),
    )


def _required_columns(definition: ResolvedBacktestDefinition) -> dict[str, set[str]]:
    required = ranking_service._collect_required_columns(
        definition.strategy_universe,
        definition.ranking_schema,
    )
    ranking_universe_required = ranking_service._collect_required_columns(
        definition.ranking_universe,
        definition.ranking_schema,
    )
    for table_name, columns in ranking_universe_required.items():
        required.setdefault(table_name, set()).update(columns)
    required.setdefault(_PRICE_TABLE, set()).update(_PRICE_COLUMNS)
    for rule in definition.strategy_config.exits:
        if rule.atrColumn:
            required[_PRICE_TABLE].add(str(rule.atrColumn))
    return required


def validate_backtest_submission(
    dsn: str,
    *,
    definition: ResolvedBacktestDefinition,
    start_ts: datetime,
    end_ts: datetime,
    bar_size: str | None,
) -> list[datetime]:
    _validate_strategy_execution_policy(definition)
    table_specs = universe_service._load_gold_table_specs(dsn)
    required = _required_columns(definition)
    missing_tables = [name for name in required if name not in table_specs]
    if missing_tables:
        raise ValueError(f"Missing required gold tables: {sorted(missing_tables)}")

    price_spec = table_specs[_PRICE_TABLE]
    intraday_tables = sorted(name for name, spec in table_specs.items() if name in required and spec.as_of_kind == "intraday")
    schedule_source_name = _PRICE_TABLE if price_spec.as_of_kind == "intraday" else (intraday_tables[0] if intraday_tables else _PRICE_TABLE)
    schedule_source = table_specs[schedule_source_name]
    schedule = _load_run_schedule(
        dsn,
        table_name=schedule_source_name,
        table_spec=schedule_source,
        start_ts=start_ts,
        end_ts=end_ts,
        bar_size=bar_size,
    )
    if len(schedule) < 2:
        raise ValueError("Backtest window must resolve to at least two bars.")
    if intraday_tables and price_spec.as_of_kind != "intraday":
        raise ValueError(
            "Execution price table 'market_data' is not intraday while intraday feature tables are required."
        )

    schedule_set = set(schedule)
    for table_name in intraday_tables:
        coverage = _load_exact_coverage(
            dsn,
            table_name=table_name,
            table_spec=table_specs[table_name],
            start_ts=start_ts,
            end_ts=end_ts,
            bar_size=bar_size,
        )
        missing = sorted(schedule_set.difference(coverage))
        if missing:
            sample = ", ".join(item.isoformat() for item in missing[:5])
            raise ValueError(
                f"Intraday feature coverage gap for gold.{table_name}; missing {len(missing)} rebalance bars, sample={sample}"
            )
    if definition.regime_model_name and definition.regime_model_version is not None:
        _validate_regime_history_coverage(
            dsn,
            model_name=definition.regime_model_name,
            model_version=definition.regime_model_version,
            schedule=schedule,
        )
    required_warmup_bars = max(int(definition.strategy_config.lookbackWindow or 0), 1)
    if len(schedule) < required_warmup_bars + 1:
        raise ValueError(
            "Backtest window does not satisfy strategy lookbackWindow warmup requirements."
        )
    return schedule


def _empty_ranking_frame() -> pd.DataFrame:
    return pd.DataFrame(columns=_RANKING_COLUMNS)


def _validate_strategy_execution_policy(definition: ResolvedBacktestDefinition) -> None:
    strategy_config = definition.strategy_config
    NormalizedRebalancePolicy.from_definition(definition)
    if not getattr(strategy_config, "longOnly", True):
        raise ValueError("Strategy backtests only support longOnly=true until short accounting is implemented.")

    policy = getattr(strategy_config, "positionPolicy", None)
    if policy is None:
        return

    allowed_asset_classes = set(getattr(policy, "allowedAssetClasses", None) or ["equity"])
    if "equity" not in allowed_asset_classes:
        raise ValueError(
            "Strategy backtests support equity execution only; "
            "positionPolicy.allowedAssetClasses must include 'equity'."
        )


def _position_policy(definition: ResolvedBacktestDefinition) -> Any | None:
    return getattr(definition.strategy_config, "positionPolicy", None)


def _target_selection_count(definition: ResolvedBacktestDefinition, available_count: int) -> int:
    policy = _position_policy(definition)
    top_n = min(int(definition.strategy_config.topN), int(available_count))
    max_open_positions = getattr(policy, "maxOpenPositions", None) if policy is not None else None
    if max_open_positions is not None:
        top_n = min(top_n, int(max_open_positions))
    return max(top_n, 0)


def _target_size_for_selection(
    definition: ResolvedBacktestDefinition,
    *,
    selected_count: int,
    target_weight_multiplier: float,
) -> tuple[float, float | None]:
    if selected_count <= 0:
        return 0.0, None

    policy = _position_policy(definition)
    if policy is None or getattr(policy, "targetPositionSize", None) is None:
        allocation_slots = max(int(definition.strategy_config.topN), 1)
        max_open_positions = getattr(policy, "maxOpenPositions", None) if policy is not None else None
        if max_open_positions is not None:
            allocation_slots = max(min(allocation_slots, int(max_open_positions)), 1)
        return float(target_weight_multiplier) / allocation_slots, None

    target_size = policy.targetPositionSize
    max_size = getattr(policy, "maxPositionSize", None)
    if target_size.mode == "pct_of_allocatable_capital":
        target_weight = float(target_weight_multiplier) * (float(target_size.value) / 100.0)
        if max_size is not None and max_size.mode == "pct_of_allocatable_capital":
            target_weight = min(target_weight, float(target_weight_multiplier) * (float(max_size.value) / 100.0))
        return target_weight, None

    target_notional = float(target_size.value)
    if max_size is not None and max_size.mode == "notional_base_ccy":
        target_notional = min(target_notional, float(max_size.value))
    return 0.0, target_notional


def _position_weight_map(
    positions: dict[str, PositionState],
    *,
    snapshot_index: dict[str, pd.Series],
    equity: float,
) -> dict[str, float]:
    if equity <= 1e-9:
        return {}
    weights: dict[str, float] = {}
    for symbol, position in positions.items():
        row = _market_row(snapshot_index, symbol)
        if row is None:
            continue
        close_price = _maybe_float(row.get(f"{_PRICE_TABLE}__close")) or _maybe_float(row.get(f"{_PRICE_TABLE}__open"))
        if close_price is None or close_price <= 0:
            continue
        weights[symbol] = float(position.quantity * close_price / equity)
    return weights


def _holding_period_bars(definition: ResolvedBacktestDefinition) -> int:
    return max(int(definition.strategy_config.holdingPeriod or 0), 0)


def _rebalance_frequency(value: str | None) -> str:
    return normalize_rebalance_frequency(value)


def _session_is_cadence_eligible(
    *,
    frequency: str,
    session_ts: datetime,
    last_signal_ts: datetime | None,
) -> bool:
    if frequency == "every_bar":
        return True
    if last_signal_ts is None:
        return True
    if frequency == "daily":
        return session_ts.date() != last_signal_ts.date()
    if frequency == "weekly":
        return session_ts.isocalendar()[:2] != last_signal_ts.isocalendar()[:2]
    if frequency == "monthly":
        return (session_ts.year, session_ts.month) != (last_signal_ts.year, last_signal_ts.month)
    if frequency == "quarterly":
        return (session_ts.year, (session_ts.month - 1) // 3) != (last_signal_ts.year, (last_signal_ts.month - 1) // 3)
    return False


def _period_key(ts: datetime, cadence: str) -> tuple[int, ...]:
    if cadence == "daily":
        return (ts.year, ts.month, ts.day)
    if cadence == "weekly":
        iso_year, iso_week, _ = ts.isocalendar()
        return (iso_year, iso_week)
    if cadence == "quarterly":
        return (ts.year, (ts.month - 1) // 3)
    return (ts.year, ts.month)


def _session_matches_reusable_day_rule(
    *,
    cadence: str,
    day_rule: str,
    session_offset: int,
    session_dates: list[date],
) -> bool:
    current_key = _period_key(
        datetime.combine(session_dates[session_offset], time.min, tzinfo=timezone.utc),
        cadence,
    )
    previous_key = None
    next_key = None
    if session_offset > 0:
        previous_key = _period_key(
            datetime.combine(session_dates[session_offset - 1], time.min, tzinfo=timezone.utc),
            cadence,
        )
    if session_offset < len(session_dates) - 1:
        next_key = _period_key(
            datetime.combine(session_dates[session_offset + 1], time.min, tzinfo=timezone.utc),
            cadence,
        )
    if day_rule == "first_trading_day":
        return previous_key != current_key
    return next_key != current_key


def _bar_is_signal_eligible(
    *,
    rebalance_policy: NormalizedRebalancePolicy,
    session_bar_index: int,
    session_bar_count: int = 1,
    session_offset: int = 0,
    session_dates: list[date] | None = None,
    global_bar_index: int,
    session_ts: datetime,
    last_signal_ts: datetime | None,
    last_signal_bar_index: int | None,
) -> bool:
    if rebalance_policy.frequency == "every_bar":
        return True
    if rebalance_policy.frequency == "every_n_bars":
        if last_signal_bar_index is None:
            return True
        return (global_bar_index - last_signal_bar_index) >= int(rebalance_policy.interval_bars or 1)
    if rebalance_policy.cadence and rebalance_policy.day_rule and rebalance_policy.anchor:
        usable_session_dates = session_dates or [session_ts.date()]
        if rebalance_policy.anchor == "close":
            if session_bar_index != max(session_bar_count - 1, 0):
                return False
            return _session_matches_reusable_day_rule(
                cadence=rebalance_policy.cadence,
                day_rule=rebalance_policy.day_rule,
                session_offset=session_offset,
                session_dates=usable_session_dates,
            )
        if session_bar_index != 0 or session_offset == 0:
            return False
        return _session_matches_reusable_day_rule(
            cadence=rebalance_policy.cadence,
            day_rule=rebalance_policy.day_rule,
            session_offset=session_offset - 1,
            session_dates=usable_session_dates,
        )
    if session_bar_index != 0:
        return False
    return _session_is_cadence_eligible(
        frequency=rebalance_policy.frequency,
        session_ts=session_ts,
        last_signal_ts=last_signal_ts,
    )


def _max_requested_weight_drift(pending_plan: PendingRebalancePlan) -> float:
    current_weights = pending_plan.current_weights or {}
    symbols = set(current_weights) | set(pending_plan.requested_weights)
    if not symbols:
        return 0.0
    return max(
        abs(float(pending_plan.requested_weights.get(symbol, 0.0)) - float(current_weights.get(symbol, 0.0)))
        for symbol in symbols
    )


def _record_pending_plan_policy_events(
    policy_event_rows: list[dict[str, Any]],
    *,
    ts: datetime,
    pending_plan: PendingRebalancePlan,
    positions: dict[str, PositionState],
    definition: ResolvedBacktestDefinition,
    rebalance_policy: NormalizedRebalancePolicy,
    signal_bar_index: int,
    execute_bar_index: int,
    record_delay_event: bool = True,
) -> None:
    if record_delay_event and rebalance_policy.trade_delay_bars > 0:
        _record_policy_event(
            policy_event_rows,
            ts=ts,
            scope="portfolio",
            policy_type="rebalance",
            decision="applied",
            reason_code="trade_delay_pending",
            observed_value=float(rebalance_policy.trade_delay_bars),
            action="delay_rebalance",
            details={
                "signalBarIndex": signal_bar_index,
                "executeBarIndex": execute_bar_index,
                "tradeDelayBars": rebalance_policy.trade_delay_bars,
            },
        )
    if pending_plan.blocked_holding_period_symbols:
        for symbol, preserved_weight in pending_plan.blocked_holding_period_symbols.items():
            position = positions.get(symbol)
            _record_policy_event(
                policy_event_rows,
                ts=ts,
                scope="position",
                policy_type="rebalance",
                decision="blocked",
                reason_code="holding_period_active",
                symbol=symbol,
                position_id=position.position_id if position is not None else None,
                action="hold_position",
                requested_target_weight=0.0,
                executed_target_weight=preserved_weight,
                details={
                    "barsHeld": int(position.bars_held) if position is not None else None,
                    "minimumHoldBars": _holding_period_bars(definition),
                },
            )
    if pending_plan.preserved_removed_symbols:
        for symbol, preserved_weight in pending_plan.preserved_removed_symbols.items():
            position = positions.get(symbol)
            _record_policy_event(
                policy_event_rows,
                ts=ts,
                scope="position",
                policy_type="rebalance",
                decision="applied",
                reason_code="close_removed_positions_disabled",
                symbol=symbol,
                position_id=position.position_id if position is not None else None,
                action="hold_position",
                requested_target_weight=0.0,
                executed_target_weight=preserved_weight,
                details={"closeRemovedPositions": False},
            )
    if pending_plan.rank_decay_symbols:
        for symbol, metadata in pending_plan.rank_decay_symbols.items():
            position = positions.get(symbol)
            blocked_by_hold = bool(
                pending_plan.blocked_holding_period_symbols
                and symbol in pending_plan.blocked_holding_period_symbols
            )
            _record_policy_event(
                policy_event_rows,
                ts=ts,
                scope="position",
                policy_type="position_exit",
                decision="blocked" if blocked_by_hold else "applied",
                reason_code="rank_decay",
                symbol=symbol,
                position_id=position.position_id if position is not None else None,
                policy_id=str(metadata.get("ruleId") or ""),
                observed_value=_maybe_float(metadata.get("ordinal")),
                threshold_value=_maybe_float(metadata.get("rankThreshold")),
                action="hold_position" if blocked_by_hold else "schedule_exit",
                requested_target_weight=0.0,
                executed_target_weight=(
                    float(pending_plan.requested_weights.get(symbol, 0.0))
                    if blocked_by_hold
                    else 0.0
                ),
                details={
                    "ordinal": metadata.get("ordinal"),
                    "rankThreshold": metadata.get("rankThreshold"),
                    "droppedOut": bool(metadata.get("droppedOut")),
                    "minimumHoldBars": _holding_period_bars(definition),
                },
            )


def _record_execution_plan_policy_events(
    policy_event_rows: list[dict[str, Any]],
    *,
    ts: datetime,
    execution_plan: TargetExecutionPlan,
) -> None:
    for event in execution_plan.policy_events:
        _record_policy_event(
            policy_event_rows,
            ts=ts,
            scope=str(event.get("scope") or "portfolio"),
            policy_type=str(event.get("policy_type") or "rebalance"),
            decision=str(event.get("decision") or "applied"),
            reason_code=str(event.get("reason_code") or "rebalance_policy_event"),
            symbol=event.get("symbol"),
            position_id=event.get("position_id"),
            policy_id=event.get("policy_id"),
            observed_value=_maybe_float(event.get("observed_value")),
            threshold_value=_maybe_float(event.get("threshold_value")),
            action=event.get("action"),
            requested_target_weight=_maybe_float(event.get("requested_target_weight")),
            executed_target_weight=_maybe_float(event.get("executed_target_weight")),
            requested_residual_cash_weight=_maybe_float(event.get("requested_residual_cash_weight")),
            executed_residual_cash_weight=_maybe_float(event.get("executed_residual_cash_weight")),
            details=dict(event.get("details") or {}),
        )


def _apply_position_regime_execution_plan(
    execution_plan: TargetExecutionPlan,
    *,
    positions: dict[str, PositionState],
    snapshot_index: dict[str, pd.Series],
    market_equity_open: float,
) -> TargetExecutionPlan:
    filtered_quantities: dict[str, float] = {}
    executed_weights: dict[str, float] = {}
    policy_events = list(execution_plan.policy_events)

    for symbol, target_quantity in execution_plan.target_quantities.items():
        current_position = positions.get(symbol)
        current_quantity = float(current_position.quantity) if current_position is not None else 0.0
        requested_weight = float(execution_plan.requested_weights.get(symbol, 0.0))
        row = _market_row(snapshot_index, symbol)
        open_price = (
            _maybe_float(row.get(f"{_PRICE_TABLE}__open")) or _maybe_float(row.get(f"{_PRICE_TABLE}__close"))
            if row is not None
            else None
        )
        current_weight = (
            float(current_quantity * open_price / market_equity_open)
            if open_price is not None and open_price > 0 and market_equity_open > 1e-9
            else 0.0
        )

        if current_quantity <= 1e-9:
            policy_events.append(
                {
                    "scope": "position",
                    "policy_type": "position_regime",
                    "decision": "blocked",
                    "reason_code": "position_policy_regime_gate",
                    "symbol": symbol,
                    "observed_value": requested_weight,
                    "threshold_value": 0.0,
                    "action": "block_new_orders",
                    "requested_target_weight": requested_weight,
                    "executed_target_weight": 0.0,
                }
            )
            continue

        capped_quantity = min(float(target_quantity), current_quantity)
        if float(target_quantity) > current_quantity + 1e-9:
            policy_events.append(
                {
                    "scope": "position",
                    "policy_type": "position_regime",
                    "decision": "blocked",
                    "reason_code": "position_policy_regime_gate",
                    "symbol": symbol,
                    "observed_value": requested_weight,
                    "threshold_value": current_weight,
                    "action": "reduce_only",
                    "requested_target_weight": requested_weight,
                    "executed_target_weight": current_weight,
                }
            )
        filtered_quantities[symbol] = capped_quantity
        if open_price is not None and open_price > 0 and market_equity_open > 1e-9:
            executed_weights[symbol] = float(capped_quantity * open_price / market_equity_open)

    executed_residual_cash_weight = max(0.0, 1.0 - sum(executed_weights.values()))
    residual_reason_code = execution_plan.residual_reason_code
    if residual_reason_code is None and executed_residual_cash_weight > execution_plan.executed_residual_cash_weight + 1e-9:
        residual_reason_code = "position_policy_regime_gate"

    return replace(
        execution_plan,
        target_quantities=filtered_quantities,
        executed_weights=executed_weights,
        executed_residual_cash_weight=float(executed_residual_cash_weight),
        residual_reason_code=residual_reason_code,
        policy_events=tuple(policy_events),
    )


def _pending_plan_from_records(
    records: Iterable[dict[str, Any]],
    *,
    positions: dict[str, PositionState],
    snapshot_index: dict[str, pd.Series],
    equity: float,
    definition: ResolvedBacktestDefinition,
    rebalance_policy: NormalizedRebalancePolicy | None = None,
) -> PendingRebalancePlan:
    normalized_policy = rebalance_policy or NormalizedRebalancePolicy.from_definition(definition)
    requested_weights: dict[str, float] = {}
    targets: dict[str, RebalanceTarget] = {}
    for row in records:
        if not bool(row.get("selected")):
            continue
        symbol = str(row.get("symbol") or "").strip().upper()
        if not symbol:
            continue
        requested_weight = max(0.0, float(row.get("target_weight") or 0.0))
        requested_weights[symbol] = requested_weight
        targets[symbol] = RebalanceTarget(
            target_weight=requested_weight,
            target_notional=_maybe_float(row.get("target_notional")),
        )

    rank_decay_symbols = _rank_decay_metadata_by_symbol(
        records,
        positions=positions,
        rule=_active_rank_decay_rule(definition),
    )
    for symbol in rank_decay_symbols:
        requested_weights.pop(symbol, None)
        targets.pop(symbol, None)

    current_weights = _position_weight_map(positions, snapshot_index=snapshot_index, equity=equity)
    locked_symbols: list[str] = []
    locked_weights: dict[str, float] = {}
    preserved_removed_weights: dict[str, float] = {}
    residual_reason_code: str | None = None
    partial_rebalance_required = False
    partial_reason_codes: list[str] = []
    minimum_hold_bars = _holding_period_bars(definition)
    if minimum_hold_bars > 0:
        for symbol, position in positions.items():
            if symbol in targets:
                continue
            if int(position.bars_held) >= minimum_hold_bars:
                continue
            locked_symbols.append(symbol)
            locked_weight = float(current_weights.get(symbol, 0.0))
            locked_weights[symbol] = locked_weight
            requested_weights[symbol] = locked_weight
            targets[symbol] = RebalanceTarget(
                target_weight=locked_weight,
                target_quantity=float(position.quantity),
            )

    if not normalized_policy.close_removed_positions:
        for symbol, position in positions.items():
            if symbol in targets or symbol in rank_decay_symbols:
                continue
            preserved_weight = float(current_weights.get(symbol, 0.0))
            preserved_removed_weights[symbol] = preserved_weight
            requested_weights[symbol] = preserved_weight
            targets[symbol] = RebalanceTarget(
                target_weight=preserved_weight,
                target_quantity=float(position.quantity),
            )

    preserved_symbols = set(locked_symbols) | set(preserved_removed_weights)
    preserved_weight = sum(current_weights.get(symbol, 0.0) for symbol in preserved_symbols)
    available_weight = max(0.0, 1.0 - normalized_policy.cash_buffer_ratio - preserved_weight)
    selected_symbols = [symbol for symbol in list(requested_weights) if symbol not in preserved_symbols]
    selected_weight_total = sum(requested_weights[symbol] for symbol in selected_symbols)
    if selected_weight_total > available_weight + 1e-9 and selected_weight_total > 0.0:
        scale = available_weight / selected_weight_total
        for symbol in selected_symbols:
            scaled_weight = requested_weights[symbol] * scale
            requested_weights[symbol] = scaled_weight
            target = targets[symbol]
            targets[symbol] = RebalanceTarget(
                target_weight=scaled_weight,
                target_notional=(
                    float(target.target_notional) * scale if target.target_notional is not None else None
                ),
                target_quantity=target.target_quantity,
            )
        if preserved_weight > 0.0:
            partial_rebalance_required = True
            if locked_weights:
                partial_reason_codes.append("holding_period_active")
            if preserved_removed_weights:
                partial_reason_codes.append("close_removed_positions_disabled")
            if locked_weights:
                residual_reason_code = "holding_period_active"
            elif preserved_removed_weights:
                residual_reason_code = "close_removed_positions_disabled"

    requested_residual_cash_weight = max(0.0, 1.0 - sum(requested_weights.values()))
    if residual_reason_code is None and requested_residual_cash_weight > 1e-9:
        available_after_preservation = max(0.0, 1.0 - normalized_policy.cash_buffer_ratio - preserved_weight)
        selected_invested_weight = sum(requested_weights.get(symbol, 0.0) for symbol in requested_weights if symbol not in preserved_symbols)
        if normalized_policy.cash_buffer_ratio > 1e-9 and selected_invested_weight >= available_after_preservation - 1e-9:
            residual_reason_code = "cash_buffer_applied"
        else:
            residual_reason_code = "insufficient_selected_names"
    return PendingRebalancePlan(
        targets=targets,
        requested_weights=requested_weights,
        requested_residual_cash_weight=requested_residual_cash_weight,
        residual_reason_code=residual_reason_code,
        blocked_holding_period_symbols=locked_weights or None,
        preserved_removed_symbols=preserved_removed_weights or None,
        rank_decay_symbols=rank_decay_symbols or None,
        current_weights=current_weights,
        partial_rebalance_required=partial_rebalance_required,
        partial_reason_codes=tuple(dict.fromkeys(partial_reason_codes)),
    )


def _apply_position_size_cap(
    target_notional: float,
    *,
    market_equity_open: float,
    definition: ResolvedBacktestDefinition,
) -> float:
    policy = _position_policy(definition)
    max_size = getattr(policy, "maxPositionSize", None) if policy is not None else None
    if max_size is None:
        return target_notional
    if max_size.mode == "pct_of_allocatable_capital":
        return min(target_notional, market_equity_open * (float(max_size.value) / 100.0))
    return min(target_notional, float(max_size.value))


def _score_snapshot(
    snapshot: pd.DataFrame,
    *,
    definition: ResolvedBacktestDefinition,
    rebalance_ts: datetime,
    target_weight_multiplier: float = 1.0,
) -> pd.DataFrame:
    if snapshot.empty:
        return _empty_ranking_frame()
    filtered = snapshot[
        ranking_service._evaluate_universe_mask(snapshot, definition.strategy_universe.root)
        & ranking_service._evaluate_universe_mask(snapshot, definition.ranking_universe.root)
    ].copy()
    if filtered.empty:
        return _empty_ranking_frame()

    group_scores: list[tuple[str, float, pd.Series]] = []
    required_masks: list[pd.Series] = []
    for group in definition.ranking_schema.groups:
        group_series, group_required_masks = ranking_service._score_group(filtered, group)
        group_scores.append((group.name, group.weight, group_series))
        required_masks.extend(group_required_masks)

    if required_masks:
        keep_mask = pd.concat(required_masks, axis=1).all(axis=1)
        filtered = filtered[keep_mask].copy()
        group_scores = [(name, weight, series.loc[filtered.index]) for name, weight, series in group_scores]
        if filtered.empty:
            return _empty_ranking_frame()

    weighted_total = pd.Series(0.0, index=filtered.index)
    total_weight = 0.0
    for _name, weight, series in group_scores:
        weighted_total = weighted_total.add(series * weight, fill_value=0.0)
        total_weight += weight
    if total_weight <= 0:
        raise ValueError("Ranking schema produced zero total group weight.")
    filtered["score"] = weighted_total / total_weight
    filtered["score"] = ranking_service._apply_transforms(
        filtered["score"],
        filtered["date"],
        definition.ranking_schema.overallTransforms,
    )
    filtered = filtered.dropna(subset=["score"]).copy()
    if filtered.empty:
        return _empty_ranking_frame()

    filtered = filtered.sort_values(["score", "symbol"], ascending=[False, True]).reset_index(drop=True)
    filtered["ordinal"] = np.arange(1, len(filtered) + 1)
    top_n = _target_selection_count(definition, len(filtered))
    filtered["selected"] = filtered["ordinal"] <= top_n
    target_weight, target_notional = _target_size_for_selection(
        definition,
        selected_count=top_n,
        target_weight_multiplier=target_weight_multiplier,
    )
    filtered["target_weight"] = np.where(filtered["selected"], target_weight, 0.0)
    filtered["target_notional"] = np.where(filtered["selected"] & (target_notional is not None), target_notional, None)
    filtered["rebalance_ts"] = pd.Timestamp(rebalance_ts)
    return filtered[_RANKING_COLUMNS]


def _market_row(snapshot: pd.DataFrame | dict[str, pd.Series], symbol: str) -> pd.Series | None:
    if isinstance(snapshot, dict):
        return snapshot.get(symbol)
    matches = snapshot[snapshot["symbol"] == symbol]
    if matches.empty:
        return None
    return matches.iloc[0]


def _build_snapshot_symbol_index(snapshot: pd.DataFrame) -> dict[str, pd.Series]:
    if snapshot.empty or "symbol" not in snapshot.columns:
        return {}
    indexed: dict[str, pd.Series] = {}
    deduped = snapshot.drop_duplicates(subset=["symbol"]).reset_index(drop=True)
    for _, row in deduped.iterrows():
        symbol = str(row.get("symbol") or "").strip().upper()
        if symbol:
            indexed[symbol] = row
    return indexed


def _price_bar(ts: datetime, row: pd.Series) -> PriceBar:
    features = {
        column.removeprefix(f"{_PRICE_TABLE}__"): row[column]
        for column in row.index
        if str(column).startswith(f"{_PRICE_TABLE}__")
    }
    return PriceBar(
        date=ts,
        open=_maybe_float(features.get("open")),
        high=_maybe_float(features.get("high")),
        low=_maybe_float(features.get("low")),
        close=_maybe_float(features.get("close")),
        features=features,
    )


def _maybe_float(value: Any) -> float | None:
    if value is None or pd.isna(value):
        return None
    if isinstance(value, bool):
        return float(int(value))
    try:
        return float(value)
    except Exception:
        return None


def _record_policy_event(
    policy_event_rows: list[dict[str, Any]],
    *,
    ts: datetime,
    scope: str,
    policy_type: str,
    decision: str,
    reason_code: str,
    symbol: str | None = None,
    position_id: str | None = None,
    policy_id: str | None = None,
    observed_value: float | None = None,
    threshold_value: float | None = None,
    action: str | None = None,
    requested_target_weight: float | None = None,
    executed_target_weight: float | None = None,
    requested_residual_cash_weight: float | None = None,
    executed_residual_cash_weight: float | None = None,
    details: dict[str, Any] | None = None,
) -> None:
    policy_event_rows.append(
        {
            "event_seq": len(policy_event_rows) + 1,
            "bar_ts": ts.isoformat(),
            "scope": scope,
            "policy_type": policy_type,
            "decision": decision,
            "reason_code": reason_code,
            "symbol": symbol,
            "position_id": position_id,
            "policy_id": policy_id,
            "observed_value": observed_value,
            "threshold_value": threshold_value,
            "action": action,
            "requested_target_weight": requested_target_weight,
            "executed_target_weight": executed_target_weight,
            "requested_residual_cash_weight": requested_residual_cash_weight,
            "executed_residual_cash_weight": executed_residual_cash_weight,
            "details": details or {},
        }
    )


def _vix_spike_halt_policy(policy: Any) -> Any | None:
    if policy is None or not bool(getattr(policy, "enabled", False)):
        return None
    return getattr(policy, "vixSpikeHalt", None)


def _vix_spike_halt_active(state: PolicyRuntimeState, *, bar_index: int) -> bool:
    return state.vix_spike_halt_until_index is not None and bar_index <= state.vix_spike_halt_until_index


def _maybe_clear_expired_vix_spike_halt(state: PolicyRuntimeState, *, bar_index: int) -> None:
    if state.vix_spike_halt_until_index is not None and bar_index > state.vix_spike_halt_until_index:
        state.vix_spike_halt_until_index = None


def _vix_close_from_snapshot(
    snapshot_index: dict[str, pd.Series],
    *,
    state: PolicyRuntimeState,
    run_id: str,
    current_ts: datetime,
    research_integrity_mode: str,
    data_quality_event_rows: list[dict[str, Any]],
    policy_event_rows: list[dict[str, Any]],
) -> float | None:
    row = _market_row(snapshot_index, _VIX_SYMBOL)
    raw_close = row.get(f"{_PRICE_TABLE}__close") if row is not None else None
    vix_close = _maybe_float(raw_close)
    reason_code = None
    if vix_close is None:
        reason_code = "vix_spike_halt_missing_vix_close"
    elif vix_close <= 0.0:
        reason_code = "vix_spike_halt_invalid_vix_close"
    if reason_code is None:
        state.vix_spike_missing_event_emitted = False
        return float(vix_close)

    details = {
        "researchIntegrityMode": research_integrity_mode,
        "sourceSymbol": _VIX_SYMBOL,
    }
    if _strict_research_integrity(research_integrity_mode):
        _fail_strict_data_quality(
            data_quality_event_rows,
            run_id=run_id,
            bar_ts=current_ts,
            table_name=_PRICE_TABLE,
            symbol=_VIX_SYMBOL,
            field_name="close",
            reason_code=reason_code,
            details=details,
        )
    if not state.vix_spike_missing_event_emitted:
        _record_policy_event(
            policy_event_rows,
            ts=current_ts,
            scope="strategy",
            policy_type="strategy_risk",
            decision="skipped",
            reason_code=reason_code,
            symbol=_VIX_SYMBOL,
            action="skip_vix_halt_evaluation",
            details=details,
        )
        state.vix_spike_missing_event_emitted = True
    return None


def _apply_vix_spike_halt_policy(
    policy: Any,
    *,
    state: PolicyRuntimeState,
    snapshot_index: dict[str, pd.Series],
    current_ts: datetime,
    bar_index: int,
    run_id: str,
    research_integrity_mode: str,
    data_quality_event_rows: list[dict[str, Any]],
    policy_event_rows: list[dict[str, Any]],
) -> None:
    vix_policy = _vix_spike_halt_policy(policy)
    if vix_policy is None:
        return

    _maybe_clear_expired_vix_spike_halt(state, bar_index=bar_index)
    vix_close = _vix_close_from_snapshot(
        snapshot_index,
        state=state,
        run_id=run_id,
        current_ts=current_ts,
        research_integrity_mode=research_integrity_mode,
        data_quality_event_rows=data_quality_event_rows,
        policy_event_rows=policy_event_rows,
    )
    if vix_close is None:
        return

    threshold = float(vix_policy.threshold)
    if vix_close <= threshold:
        state.vix_spike_streak = 0
        return

    state.vix_spike_streak += 1
    streak_bars = max(int(vix_policy.streakBars or 1), 1)
    if state.vix_spike_streak < streak_bars:
        return

    cooldown_bars = max(int(vix_policy.cooldownBars or 1), 1)
    cooldown_until_index = bar_index + cooldown_bars
    if state.vix_spike_halt_until_index is not None:
        cooldown_until_index = max(cooldown_until_index, int(state.vix_spike_halt_until_index))
    state.vix_spike_halt_until_index = cooldown_until_index
    _record_policy_event(
        policy_event_rows,
        ts=current_ts,
        scope="strategy",
        policy_type="strategy_risk",
        decision="applied",
        reason_code="vix_spike_halt",
        symbol=_VIX_SYMBOL,
        observed_value=float(vix_close),
        threshold_value=float(threshold),
        action="freeze_new_buys",
        details={
            "sourceSymbol": _VIX_SYMBOL,
            "streakBars": streak_bars,
            "observedStreakBars": int(state.vix_spike_streak),
            "cooldownBars": cooldown_bars,
            "cooldownUntilBarIndex": int(cooldown_until_index),
            "barIndex": int(bar_index),
        },
    )


def _cap_target_weights_reduce_only(
    target_weights: dict[str, float],
    *,
    current_weights: dict[str, float],
) -> tuple[dict[str, float], list[dict[str, Any]]]:
    capped: dict[str, float] = {}
    suppressed: list[dict[str, Any]] = []
    for symbol, target_weight in target_weights.items():
        current_weight = max(0.0, float(current_weights.get(symbol, 0.0)))
        requested_weight = max(0.0, float(target_weight))
        capped_weight = min(requested_weight, current_weight)
        if capped_weight > 1e-12:
            capped[symbol] = capped_weight
        if requested_weight > capped_weight + 1e-9:
            suppressed.append(
                {
                    "symbol": symbol,
                    "requestedTargetWeight": requested_weight,
                    "executedTargetWeight": capped_weight,
                    "currentWeight": current_weight,
                }
            )
    return capped, suppressed


def _apply_vix_spike_reduce_only_target_weights(
    target_weights: dict[str, float],
    *,
    state: PolicyRuntimeState,
    current_weights: dict[str, float],
    current_ts: datetime,
    bar_index: int,
    policy_event_rows: list[dict[str, Any]],
) -> dict[str, float]:
    if not _vix_spike_halt_active(state, bar_index=bar_index):
        return target_weights
    capped, suppressed = _cap_target_weights_reduce_only(
        target_weights,
        current_weights=current_weights,
    )
    if suppressed:
        _record_policy_event(
            policy_event_rows,
            ts=current_ts,
            scope="strategy",
            policy_type="strategy_risk",
            decision="blocked",
            reason_code="vix_spike_halt",
            action="block_positive_delta",
            details={
                "barIndex": int(bar_index),
                "cooldownUntilBarIndex": int(state.vix_spike_halt_until_index or bar_index),
                "suppressedSymbols": suppressed,
            },
        )
    return capped


def _apply_vix_spike_reduce_only_execution_plan(
    execution_plan: TargetExecutionPlan,
    *,
    state: PolicyRuntimeState,
    positions: dict[str, PositionState],
    snapshot_index: dict[str, pd.Series],
    market_equity_open: float,
    current_ts: datetime,
    bar_index: int,
    policy_event_rows: list[dict[str, Any]],
) -> TargetExecutionPlan:
    if not _vix_spike_halt_active(state, bar_index=bar_index):
        return execution_plan

    capped_quantities: dict[str, float] = {}
    executed_weights: dict[str, float] = {}
    suppressed: list[dict[str, Any]] = []
    for symbol, target_quantity in execution_plan.target_quantities.items():
        requested_quantity = max(0.0, float(target_quantity))
        current_quantity = max(0.0, float(positions[symbol].quantity)) if symbol in positions else 0.0
        capped_quantity = min(requested_quantity, current_quantity)
        capped_quantities[symbol] = capped_quantity
        row = _market_row(snapshot_index, symbol)
        open_price = _maybe_float(row.get(f"{_PRICE_TABLE}__open")) if row is not None else None
        executed_weights[symbol] = (
            float(capped_quantity * open_price / market_equity_open)
            if open_price is not None and market_equity_open > 1e-9
            else 0.0
        )
        if requested_quantity > capped_quantity + 1e-9:
            suppressed.append(
                {
                    "symbol": symbol,
                    "requestedQuantity": requested_quantity,
                    "executedQuantity": capped_quantity,
                    "currentQuantity": current_quantity,
                }
            )

    if suppressed:
        _record_policy_event(
            policy_event_rows,
            ts=current_ts,
            scope="strategy",
            policy_type="strategy_risk",
            decision="blocked",
            reason_code="vix_spike_halt",
            action="block_positive_delta",
            details={
                "barIndex": int(bar_index),
                "cooldownUntilBarIndex": int(state.vix_spike_halt_until_index or bar_index),
                "suppressedSymbols": suppressed,
            },
        )
    return replace(
        execution_plan,
        target_quantities=capped_quantities,
        executed_weights=executed_weights,
        executed_residual_cash_weight=max(0.0, 1.0 - sum(executed_weights.values())),
    )


def _strategy_risk_active(state: PolicyRuntimeState, *, bar_index: int) -> bool:
    if state.strategy_approval_required:
        return True
    return state.strategy_cooldown_until_index is not None and bar_index <= state.strategy_cooldown_until_index


def _active_strategy_exposure_multiplier(
    state: PolicyRuntimeState,
    *,
    policy: Any,
    bar_index: int,
    current_ts: datetime,
    policy_event_rows: list[dict[str, Any]],
) -> float:
    if policy is None or not bool(policy.enabled):
        return 1.0
    if state.strategy_approval_required:
        if (
            state.strategy_cooldown_until_index is not None
            and bar_index > state.strategy_cooldown_until_index
            and not state.strategy_approval_emitted
        ):
            _record_policy_event(
                policy_event_rows,
                ts=current_ts,
                scope="strategy",
                policy_type="reentry",
                decision="blocked",
                reason_code="approval_required",
                action="hold_reduced_exposure",
            )
            state.strategy_approval_emitted = True
        return float(state.strategy_exposure_multiplier)
    if state.strategy_cooldown_until_index is not None and bar_index > state.strategy_cooldown_until_index:
        state.strategy_cooldown_until_index = None
        state.strategy_exposure_multiplier = 1.0
        state.strategy_freeze_buys = False
    return float(state.strategy_exposure_multiplier)


def _filter_targets_for_position_reentry(
    target_weights: dict[str, float],
    *,
    state: PolicyRuntimeState,
    policy: Any,
    current_ts: datetime,
    bar_index: int,
    policy_event_rows: list[dict[str, Any]],
) -> dict[str, float]:
    if policy is None or not bool(policy.enabled):
        return target_weights

    filtered: dict[str, float] = {}
    for symbol, target_weight in target_weights.items():
        approval_required = symbol in state.position_approval_required
        cooldown_until = state.position_cooldown_until.get(symbol)
        cooldown_active = cooldown_until is not None and bar_index <= cooldown_until
        if approval_required and not cooldown_active:
            if symbol not in state.position_approval_emitted:
                _record_policy_event(
                    policy_event_rows,
                    ts=current_ts,
                    scope="position",
                    policy_type="reentry",
                    decision="blocked",
                    reason_code="approval_required",
                    symbol=symbol,
                    action="block_reentry",
                )
                state.position_approval_emitted.add(symbol)
            continue
        if cooldown_active:
            _record_policy_event(
                policy_event_rows,
                ts=current_ts,
                scope="position",
                policy_type="reentry",
                decision="blocked",
                reason_code="cooldown",
                symbol=symbol,
                observed_value=float(max(0, int(cooldown_until) - bar_index)),
                action="block_reentry",
            )
            continue
        if cooldown_until is not None and bar_index > cooldown_until:
            state.position_cooldown_until.pop(symbol, None)
            state.position_approval_emitted.discard(symbol)
        filtered[symbol] = target_weight
    return filtered


def _active_rank_decay_rule(definition: ResolvedBacktestDefinition) -> Any | None:
    ranked_rules: list[tuple[int, int, Any]] = []
    for ordinal, rule in enumerate(definition.strategy_config.exits):
        if str(rule.type) != "rank_decay":
            continue
        ranked_rules.append((int(rule.priority if rule.priority is not None else ordinal), ordinal, rule))
    if not ranked_rules:
        return None
    return sorted(ranked_rules)[0][2]


def _rank_decay_metadata_by_symbol(
    records: Iterable[dict[str, Any]],
    *,
    positions: dict[str, PositionState],
    rule: Any | None,
) -> dict[str, dict[str, Any]]:
    if rule is None:
        return {}
    threshold = int(rule.rankThreshold or 0)
    ordinals: dict[str, int] = {}
    for row in records:
        symbol = str(row.get("symbol") or "").strip().upper()
        if not symbol:
            continue
        ordinal = row.get("ordinal")
        if ordinal is None:
            continue
        ordinals[symbol] = int(ordinal)
    metadata: dict[str, dict[str, Any]] = {}
    for symbol in positions:
        ordinal = ordinals.get(symbol)
        if ordinal is None or ordinal > threshold:
            metadata[symbol] = {
                "ruleId": str(rule.id),
                "rankThreshold": threshold,
                "ordinal": ordinal,
                "droppedOut": ordinal is None,
            }
    return metadata


def _apply_strategy_risk_policy(
    policy: Any,
    *,
    state: PolicyRuntimeState,
    close_equity: float,
    current_ts: datetime,
    bar_index: int,
    policy_event_rows: list[dict[str, Any]],
) -> None:
    if policy is None or not bool(policy.enabled) or close_equity <= 0:
        return
    if state.strategy_nav_baseline is None:
        state.strategy_nav_baseline = close_equity
    if state.strategy_nav_peak is None:
        state.strategy_nav_peak = close_equity
    state.strategy_nav_peak = max(float(state.strategy_nav_peak), close_equity)

    if _strategy_risk_active(state, bar_index=bar_index):
        return

    stop_loss = policy.stopLoss
    if stop_loss is not None and bool(stop_loss.enabled) and state.strategy_nav_peak > 0:
        drawdown_pct = (float(state.strategy_nav_peak) - close_equity) / float(state.strategy_nav_peak) * 100.0
        if drawdown_pct >= float(stop_loss.thresholdPct):
            if stop_loss.action == "liquidate":
                state.strategy_exposure_multiplier = 0.0
            elif stop_loss.action == "freeze_buys":
                state.strategy_freeze_buys = True
            else:
                reduction = float(stop_loss.reductionPct or 0.0) / 100.0
                state.strategy_exposure_multiplier = max(0.0, state.strategy_exposure_multiplier * (1.0 - reduction))
            state.strategy_cooldown_until_index = bar_index + int(policy.reentry.cooldownBars or 0)
            state.strategy_approval_required = bool(policy.reentry.requireApproval)
            state.strategy_approval_emitted = False
            state.strategy_nav_baseline = close_equity
            state.strategy_nav_peak = close_equity
            _record_policy_event(
                policy_event_rows,
                ts=current_ts,
                scope=str(policy.scope),
                policy_type="strategy_risk",
                decision="applied",
                reason_code="nav_drawdown_stop_loss",
                policy_id=str(stop_loss.id),
                observed_value=float(drawdown_pct),
                threshold_value=float(stop_loss.thresholdPct),
                action=str(stop_loss.action),
                details={"cooldownBars": int(policy.reentry.cooldownBars or 0)},
            )
            return

    take_profit = policy.takeProfit
    if take_profit is not None and bool(take_profit.enabled) and state.strategy_nav_baseline > 0:
        gain_pct = (close_equity / float(state.strategy_nav_baseline) - 1.0) * 100.0
        if gain_pct >= float(take_profit.thresholdPct):
            if take_profit.action == "reduce_exposure":
                reduction = float(take_profit.reductionPct or 0.0) / 100.0
                state.strategy_exposure_multiplier = max(0.0, state.strategy_exposure_multiplier * (1.0 - reduction))
                state.strategy_cooldown_until_index = bar_index + int(policy.reentry.cooldownBars or 0)
                state.strategy_approval_required = bool(policy.reentry.requireApproval)
                state.strategy_approval_emitted = False
            else:
                state.strategy_exposure_multiplier = 1.0
                state.strategy_freeze_buys = False
                state.strategy_cooldown_until_index = None
                state.strategy_approval_required = False
            state.strategy_nav_baseline = close_equity
            state.strategy_nav_peak = close_equity
            _record_policy_event(
                policy_event_rows,
                ts=current_ts,
                scope=str(policy.scope),
                policy_type="strategy_risk",
                decision="applied",
                reason_code="nav_gain_take_profit",
                policy_id=str(take_profit.id),
                observed_value=float(gain_pct),
                threshold_value=float(take_profit.thresholdPct),
                action=str(take_profit.action),
                details={"cooldownBars": int(policy.reentry.cooldownBars or 0)},
            )


def _target_quantities_for_pending_targets(
    pending_plan: PendingRebalancePlan,
    *,
    snapshot_index: dict[str, pd.Series],
    market_equity_open: float,
    positions: dict[str, PositionState],
    definition: ResolvedBacktestDefinition,
    run_id: str,
    bar_ts: datetime,
    research_integrity_mode: str,
    data_quality_event_rows: list[dict[str, Any]],
    commission_bps: float,
    slippage_bps: float,
    rebalance_policy: NormalizedRebalancePolicy | None = None,
) -> TargetExecutionPlan:
    normalized_policy = rebalance_policy or NormalizedRebalancePolicy.from_definition(definition)
    target_notional_by_symbol: dict[str, float] = {}
    open_prices: dict[str, float] = {}
    strict_mode = _strict_research_integrity(research_integrity_mode)
    current_notional_by_symbol: dict[str, float] = {}
    current_target_quantities = {symbol: float(position.quantity) for symbol, position in positions.items()}
    current_weights = pending_plan.current_weights or _position_weight_map(
        positions,
        snapshot_index=snapshot_index,
        equity=market_equity_open,
    )
    policy_events: list[dict[str, Any]] = []
    allocatable_equity = market_equity_open * max(0.0, 1.0 - normalized_policy.cash_buffer_ratio)

    def _turnover_notional(target_notionals: dict[str, float]) -> float:
        all_symbols = set(target_notionals) | set(current_notional_by_symbol)
        return float(
            sum(abs(target_notionals.get(symbol, 0.0) - current_notional_by_symbol.get(symbol, 0.0)) for symbol in all_symbols)
        )

    def _scaled_toward_current(desired_targets: dict[str, float], scale: float, adjustable_symbols: list[str]) -> dict[str, float]:
        scaled = dict(desired_targets)
        for symbol in adjustable_symbols:
            current_notional = current_notional_by_symbol.get(symbol, 0.0)
            desired_notional = desired_targets.get(symbol, 0.0)
            scaled[symbol] = current_notional + ((desired_notional - current_notional) * scale)
        return scaled

    def _final_cash(target_notionals: dict[str, float]) -> float:
        turnover_notional = _turnover_notional(target_notionals)
        return market_equity_open - sum(target_notionals.values()) - (turnover_notional * cost_rate)

    def _skip_execution_plan(
        reason_code: str,
        *,
        observed_value: float | None = None,
        threshold_value: float | None = None,
        details: dict[str, Any] | None = None,
    ) -> TargetExecutionPlan:
        skipped_events = list(policy_events)
        skipped_events.append(
            {
                "scope": "portfolio",
                "policy_type": "rebalance",
                "decision": "blocked",
                "reason_code": reason_code,
                "observed_value": observed_value,
                "threshold_value": threshold_value,
                "action": "skip_rebalance",
                "details": details or {},
            }
        )
        return TargetExecutionPlan(
            target_quantities=current_target_quantities,
            requested_weights=dict(pending_plan.requested_weights),
            executed_weights=dict(current_weights),
            requested_residual_cash_weight=float(pending_plan.requested_residual_cash_weight),
            executed_residual_cash_weight=max(0.0, 1.0 - sum(current_weights.values())),
            residual_reason_code=pending_plan.residual_reason_code,
            policy_events=tuple(skipped_events),
        )

    for symbol, position in positions.items():
        row = _market_row(snapshot_index, symbol)
        if row is None:
            continue
        open_price = _maybe_float(row.get(f"{_PRICE_TABLE}__open")) or _maybe_float(row.get(f"{_PRICE_TABLE}__close"))
        if open_price is None or open_price <= 0:
            continue
        current_notional_by_symbol[symbol] = float(position.quantity * open_price)
        if symbol not in pending_plan.targets:
            target_notional_by_symbol[symbol] = 0.0
            open_prices[symbol] = open_price

    for symbol, target in pending_plan.targets.items():
        row = _market_row(snapshot_index, symbol)
        if row is None:
            if strict_mode:
                _fail_strict_data_quality(
                    data_quality_event_rows,
                    run_id=run_id,
                    bar_ts=bar_ts,
                    table_name=_PRICE_TABLE,
                    symbol=symbol,
                    reason_code="pending_symbol_missing_execution_snapshot",
                    field_name="open",
                    details={"researchIntegrityMode": research_integrity_mode},
                )
            continue
        open_price = _maybe_float(row.get(f"{_PRICE_TABLE}__open")) or _maybe_float(row.get(f"{_PRICE_TABLE}__close"))
        if open_price is None or open_price <= 0:
            if strict_mode:
                _fail_strict_data_quality(
                    data_quality_event_rows,
                    run_id=run_id,
                    bar_ts=bar_ts,
                    table_name=_PRICE_TABLE,
                    symbol=symbol,
                    reason_code="pending_symbol_invalid_execution_price",
                    field_name="open",
                    details={"researchIntegrityMode": research_integrity_mode},
                )
            continue
        if target.target_weight < -1e-9:
            raise ValueError(f"Negative target weight is not supported for long-only backtests: {symbol}")
        if target.target_notional is not None and float(target.target_notional) < -1e-9:
            raise ValueError(f"Negative target notional is not supported for long-only backtests: {symbol}")
        if target.target_quantity is not None and float(target.target_quantity) < -1e-9:
            raise ValueError(f"Negative target quantity is not supported for long-only backtests: {symbol}")

        if target.target_quantity is not None:
            target_notional = float(target.target_quantity) * open_price
        elif target.target_notional is not None:
            target_notional = _apply_position_size_cap(
                float(target.target_notional),
                market_equity_open=allocatable_equity,
                definition=definition,
            )
        else:
            target_notional = _apply_position_size_cap(
                allocatable_equity * float(target.target_weight),
                market_equity_open=allocatable_equity,
                definition=definition,
            )
        target_notional_by_symbol[symbol] = target_notional
        open_prices[symbol] = open_price

    if normalized_policy.drift_threshold_ratio is not None:
        drift_filtered_symbols: list[dict[str, Any]] = []
        candidate_targets = dict(target_notional_by_symbol)
        for symbol in sorted(set(candidate_targets) | set(current_notional_by_symbol)):
            requested_target_weight = (
                candidate_targets.get(symbol, 0.0) / market_equity_open if market_equity_open > 1e-9 else 0.0
            )
            current_weight = (
                current_notional_by_symbol.get(symbol, 0.0) / market_equity_open if market_equity_open > 1e-9 else 0.0
            )
            drift = abs(requested_target_weight - current_weight)
            if drift > normalized_policy.drift_threshold_ratio + 1e-12:
                continue
            if abs(candidate_targets.get(symbol, 0.0) - current_notional_by_symbol.get(symbol, 0.0)) <= 1e-9:
                continue
            drift_filtered_symbols.append(
                {
                    "symbol": symbol,
                    "driftRatio": drift,
                    "requestedTargetWeight": requested_target_weight,
                    "executedTargetWeight": current_weight,
                    "positionId": positions.get(symbol).position_id if positions.get(symbol) is not None else None,
                }
            )
            candidate_targets[symbol] = current_notional_by_symbol.get(symbol, 0.0)
        if drift_filtered_symbols:
            if not normalized_policy.allow_partial_rebalance:
                blocked_events = list(policy_events)
                for item in drift_filtered_symbols:
                    blocked_events.append(
                        {
                            "scope": "position",
                            "policy_type": "rebalance",
                            "decision": "blocked",
                            "reason_code": "drift_threshold_not_met",
                            "symbol": item["symbol"],
                            "position_id": item["positionId"],
                            "observed_value": item["driftRatio"],
                            "threshold_value": normalized_policy.drift_threshold_ratio,
                            "action": "hold_position",
                            "requested_target_weight": item["requestedTargetWeight"],
                            "executed_target_weight": item["executedTargetWeight"],
                            "details": {
                                "driftRatio": item["driftRatio"],
                                "driftThresholdRatio": normalized_policy.drift_threshold_ratio,
                            },
                        }
                    )
                policy_events = blocked_events
                return _skip_execution_plan(
                    "drift_threshold_not_met",
                    observed_value=max(item["driftRatio"] for item in drift_filtered_symbols),
                    threshold_value=normalized_policy.drift_threshold_ratio,
                    details={
                        "driftThresholdRatio": normalized_policy.drift_threshold_ratio,
                        "suppressedSymbols": drift_filtered_symbols,
                    },
                )
            executed_target_notional_by_symbol = candidate_targets
            for item in drift_filtered_symbols:
                policy_events.append(
                    {
                        "scope": "position",
                        "policy_type": "rebalance",
                        "decision": "blocked",
                        "reason_code": "drift_threshold_not_met",
                        "symbol": item["symbol"],
                        "position_id": item["positionId"],
                        "observed_value": item["driftRatio"],
                        "threshold_value": normalized_policy.drift_threshold_ratio,
                        "action": "hold_position",
                        "requested_target_weight": item["requestedTargetWeight"],
                        "executed_target_weight": item["executedTargetWeight"],
                        "details": {
                            "driftRatio": item["driftRatio"],
                            "driftThresholdRatio": normalized_policy.drift_threshold_ratio,
                        },
                    }
                )
        else:
            executed_target_notional_by_symbol = dict(target_notional_by_symbol)

    if normalized_policy.drift_threshold_ratio is None:
        executed_target_notional_by_symbol = dict(target_notional_by_symbol)

    total_target_notional = sum(executed_target_notional_by_symbol.values())
    if total_target_notional > allocatable_equity + 1e-6:
        raise ValueError("Long-only position policy target exposure exceeds available strategy capital.")

    cost_rate = max(0.0, float(commission_bps + slippage_bps) / 10000.0)
    exact_quantity_symbols = {
        symbol for symbol, target in pending_plan.targets.items() if target.target_quantity is not None and symbol in target_notional_by_symbol
    }
    adjustable_symbols = [symbol for symbol in target_notional_by_symbol if symbol not in exact_quantity_symbols]

    execution_scale = 1.0

    if normalized_policy.turnover_cap_ratio is not None:
        requested_turnover_notional = _turnover_notional(executed_target_notional_by_symbol)
        turnover_cap_notional = normalized_policy.turnover_cap_ratio * market_equity_open
        if requested_turnover_notional > turnover_cap_notional + 1e-9:
            requested_turnover_ratio = (
                requested_turnover_notional / market_equity_open if market_equity_open > 1e-9 else 0.0
            )
            if not normalized_policy.allow_partial_rebalance:
                return _skip_execution_plan(
                    "turnover_cap_applied",
                    observed_value=requested_turnover_ratio,
                    threshold_value=normalized_policy.turnover_cap_ratio,
                    details={
                        "requestedTurnoverRatio": requested_turnover_ratio,
                        "maxTurnoverRatio": normalized_policy.turnover_cap_ratio,
                    },
                )
            low = 0.0
            high = 1.0
            best_candidate = _scaled_toward_current(executed_target_notional_by_symbol, 0.0, adjustable_symbols)
            if _turnover_notional(best_candidate) > turnover_cap_notional + 1e-9:
                return _skip_execution_plan(
                    "turnover_cap_applied",
                    observed_value=requested_turnover_ratio,
                    threshold_value=normalized_policy.turnover_cap_ratio,
                    details={
                        "requestedTurnoverRatio": requested_turnover_ratio,
                        "maxTurnoverRatio": normalized_policy.turnover_cap_ratio,
                    },
                )
            for _ in range(60):
                scale = (low + high) / 2.0
                candidate = _scaled_toward_current(executed_target_notional_by_symbol, scale, adjustable_symbols)
                if _turnover_notional(candidate) <= turnover_cap_notional + 1e-9:
                    low = scale
                    best_candidate = candidate
                else:
                    high = scale
            executed_target_notional_by_symbol = best_candidate
            policy_events.append(
                {
                    "scope": "portfolio",
                    "policy_type": "rebalance",
                    "decision": "applied",
                    "reason_code": "turnover_cap_applied",
                    "observed_value": (
                        _turnover_notional(executed_target_notional_by_symbol) / market_equity_open
                        if market_equity_open > 1e-9
                        else 0.0
                    ),
                    "threshold_value": normalized_policy.turnover_cap_ratio,
                    "action": "scale_targets",
                    "details": {
                        "requestedTurnoverRatio": requested_turnover_ratio,
                        "maxTurnoverRatio": normalized_policy.turnover_cap_ratio,
                    },
                }
            )

    if _final_cash(executed_target_notional_by_symbol) < -1e-9:
        if cost_rate <= 0.0 or not adjustable_symbols:
            raise ValueError("Fixed rebalance targets exceed available capital after transaction costs.")
        if not normalized_policy.allow_partial_rebalance:
            shortfall = abs(_final_cash(executed_target_notional_by_symbol))
            return _skip_execution_plan(
                "cost_reserve_applied",
                observed_value=shortfall,
                details={"cashShortfall": shortfall},
            )
        low = 0.0
        high = 1.0
        best_candidate = _scaled_toward_current(executed_target_notional_by_symbol, 0.0, adjustable_symbols)
        if _final_cash(best_candidate) < -1e-9:
            raise ValueError("Fixed rebalance targets exceed available capital after transaction costs.")
        for _ in range(60):
            execution_scale = (low + high) / 2.0
            candidate = _scaled_toward_current(executed_target_notional_by_symbol, execution_scale, adjustable_symbols)
            if _final_cash(candidate) >= -1e-9:
                low = execution_scale
                best_candidate = candidate
            else:
                high = execution_scale
        execution_scale = low
        executed_target_notional_by_symbol = best_candidate
    if normalized_policy.min_trade_notional > 0.0:
        suppressed_symbols: list[dict[str, Any]] = []
        candidate_targets = dict(executed_target_notional_by_symbol)
        for symbol in sorted(set(candidate_targets) | set(current_notional_by_symbol)):
            trade_notional = abs(candidate_targets.get(symbol, 0.0) - current_notional_by_symbol.get(symbol, 0.0))
            if trade_notional <= 1e-9 or trade_notional + 1e-9 >= normalized_policy.min_trade_notional:
                continue
            suppressed_symbols.append(
                {
                    "symbol": symbol,
                    "tradeNotional": trade_notional,
                }
            )
            candidate_targets[symbol] = current_notional_by_symbol.get(symbol, 0.0)
        if suppressed_symbols:
            if not normalized_policy.allow_partial_rebalance:
                return _skip_execution_plan(
                    "min_trade_suppressed",
                    observed_value=min(item["tradeNotional"] for item in suppressed_symbols),
                    threshold_value=normalized_policy.min_trade_notional,
                    details={
                        "minTradeNotional": normalized_policy.min_trade_notional,
                        "suppressedSymbols": suppressed_symbols,
                    },
                )
            executed_target_notional_by_symbol = candidate_targets
            policy_events.append(
                {
                    "scope": "portfolio",
                    "policy_type": "rebalance",
                    "decision": "applied",
                    "reason_code": "min_trade_suppressed",
                    "threshold_value": normalized_policy.min_trade_notional,
                    "action": "suppress_trade",
                    "details": {
                        "minTradeNotional": normalized_policy.min_trade_notional,
                        "suppressedSymbols": suppressed_symbols,
                    },
                }
            )

    executed_weights = {
        symbol: (target_notional / market_equity_open) if market_equity_open > 1e-9 else 0.0
        for symbol, target_notional in executed_target_notional_by_symbol.items()
    }
    executed_residual_cash_weight = max(0.0, 1.0 - sum(executed_weights.values()))
    residual_reason_code = pending_plan.residual_reason_code
    if residual_reason_code is None and normalized_policy.cash_buffer_ratio > 1e-9:
        residual_reason_code = "cash_buffer_applied"
    if residual_reason_code is None and execution_scale < 1.0 - 1e-9:
        residual_reason_code = "cost_reserve_applied"

    return TargetExecutionPlan(
        target_quantities={
            symbol: (
                float(pending_plan.targets[symbol].target_quantity)
                if symbol in pending_plan.targets and pending_plan.targets[symbol].target_quantity is not None
                else target_notional / open_prices[symbol]
            )
            for symbol, target_notional in executed_target_notional_by_symbol.items()
        },
        requested_weights=dict(pending_plan.requested_weights),
        executed_weights=executed_weights,
        requested_residual_cash_weight=float(pending_plan.requested_residual_cash_weight),
        executed_residual_cash_weight=float(executed_residual_cash_weight),
        residual_reason_code=residual_reason_code,
        policy_events=tuple(policy_events),
    )


def _apply_rebalance_target(
    position: PositionState | None,
    *,
    symbol: str,
    entry_date: datetime,
    entry_price: float,
    target_quantity: float,
) -> PositionState | None:
    if target_quantity <= 1e-9:
        return None
    if position is None:
        return PositionState(
            symbol=symbol,
            entry_date=entry_date,
            entry_price=entry_price,
            quantity=float(target_quantity),
        )
    return replace(position, quantity=float(target_quantity))


def _new_position_id() -> str:
    return uuid.uuid4().hex


def _trade_role_for_target(*, current_quantity: float, target_quantity: float) -> str:
    if current_quantity <= 1e-9:
        return "entry"
    if target_quantity <= 1e-9:
        return "exit"
    if target_quantity > current_quantity:
        return "rebalance_increase"
    return "rebalance_decrease"


def _apply_trade_to_position(
    position: PositionState | None,
    *,
    symbol: str,
    ts: datetime,
    quantity_delta: float,
    trade_price: float,
    commission: float,
    slippage: float,
    position_id: str | None = None,
    exit_reason: str | None = None,
    exit_rule_id: str | None = None,
) -> tuple[PositionState | None, dict[str, Any] | None]:
    if math.isclose(quantity_delta, 0.0, abs_tol=1e-12):
        return position, None

    trade_cost = float(commission + slippage)
    if position is None:
        if quantity_delta <= 0.0:
            return None, None
        created = PositionState(
            position_id=position_id or _new_position_id(),
            symbol=symbol,
            entry_date=ts,
            entry_price=float(trade_price),
            quantity=float(quantity_delta),
            opened_at=ts,
            average_cost=float(trade_price),
            commission_accrued=float(commission),
            slippage_accrued=float(slippage),
            max_quantity=float(abs(quantity_delta)),
            realized_pnl_accrued=float(-trade_cost),
        )
        return created, None

    current_quantity = float(position.quantity)
    average_cost = float(position.average_cost or position.entry_price)
    new_quantity = float(current_quantity + quantity_delta)
    total_commission = float(position.commission_accrued + commission)
    total_slippage = float(position.slippage_accrued + slippage)
    max_quantity = float(max(position.max_quantity or abs(current_quantity), abs(new_quantity)))

    if quantity_delta > 0.0:
        weighted_cost = (current_quantity * average_cost) + (float(quantity_delta) * float(trade_price))
        updated = replace(
            position,
            quantity=float(new_quantity),
            average_cost=float(weighted_cost / new_quantity),
            commission_accrued=total_commission,
            slippage_accrued=total_slippage,
            max_quantity=max_quantity,
            resize_count=position.resize_count + 1,
            realized_pnl_accrued=float(position.realized_pnl_accrued - trade_cost),
        )
        return updated, None

    sell_quantity = float(min(current_quantity, abs(quantity_delta)))
    realized_basis_increment = float(sell_quantity * average_cost)
    realized_pnl_accrued = float(
        position.realized_pnl_accrued + (sell_quantity * (float(trade_price) - average_cost)) - trade_cost
    )
    realized_basis_accrued = float(position.realized_basis_accrued + realized_basis_increment)

    if new_quantity <= 1e-9:
        total_transaction_cost = float(total_commission + total_slippage)
        realized_return = float(realized_pnl_accrued / realized_basis_accrued) if realized_basis_accrued > 0 else 0.0
        closed_position = {
            "position_id": position.position_id,
            "symbol": position.symbol,
            "opened_at": (
                position.opened_at.isoformat()
                if isinstance(position.opened_at, datetime)
                else str(position.opened_at)
            ),
            "closed_at": ts.isoformat(),
            "holding_period_bars": int(position.bars_held),
            "average_cost": float(average_cost),
            "exit_price": float(trade_price),
            "max_quantity": float(position.max_quantity or abs(current_quantity)),
            "resize_count": int(position.resize_count),
            "realized_pnl": realized_pnl_accrued,
            "realized_return": realized_return,
            "total_commission": total_commission,
            "total_slippage_cost": total_slippage,
            "total_transaction_cost": total_transaction_cost,
            "exit_reason": exit_reason,
            "exit_rule_id": exit_rule_id,
        }
        return None, closed_position

    updated = replace(
        position,
        quantity=float(new_quantity),
        commission_accrued=total_commission,
        slippage_accrued=total_slippage,
        max_quantity=max_quantity,
        resize_count=position.resize_count + 1,
        realized_pnl_accrued=realized_pnl_accrued,
        realized_basis_accrued=realized_basis_accrued,
    )
    return updated, None


def _heartbeat_interval_seconds() -> float:
    raw_value = str(os.environ.get("BACKTEST_HEARTBEAT_INTERVAL_SECONDS") or "").strip()
    if not raw_value:
        return _DEFAULT_HEARTBEAT_INTERVAL_SECONDS
    try:
        return max(5.0, float(raw_value))
    except Exception:
        return _DEFAULT_HEARTBEAT_INTERVAL_SECONDS


def _normalize_bar_size(bar_size: str | None) -> str | None:
    normalized = str(bar_size or "").strip().lower()
    return normalized or None


def _periods_per_year_from_bar_size(bar_size: str | None) -> float:
    normalized = _normalize_bar_size(bar_size)
    if normalized is None or normalized in {"1d", "d", "day", "days", "daily"}:
        return _TRADING_DAYS_PER_YEAR

    match = re.fullmatch(r"(?P<value>\d+(?:\.\d+)?)(?P<unit>[a-z]+)", normalized)
    if not match:
        raise ValueError(f"Unsupported bar_size '{bar_size}'.")

    value = float(match.group("value"))
    if value <= 0:
        raise ValueError(f"Unsupported bar_size '{bar_size}'.")

    unit = match.group("unit")
    if unit in {"m", "min", "mins", "minute", "minutes"}:
        return _TRADING_DAYS_PER_YEAR * (_TRADING_MINUTES_PER_DAY / value)
    if unit in {"h", "hr", "hrs", "hour", "hours"}:
        return _TRADING_DAYS_PER_YEAR * (6.5 / value)
    if unit in {"w", "wk", "wks", "week", "weeks"}:
        return _TRADING_DAYS_PER_YEAR / (5.0 * value)
    if unit in {"mo", "mon", "month", "months"}:
        return _TRADING_DAYS_PER_YEAR / (21.0 * value)

    raise ValueError(f"Unsupported bar_size '{bar_size}'.")


def _rolling_window_periods(*, periods_per_year: float, window_days: int = _DEFAULT_ROLLING_WINDOW_DAYS) -> int:
    return max(1, int(round(window_days * periods_per_year / _TRADING_DAYS_PER_YEAR)))


def _log_stage_timing(phase: str, started_at: float, **fields: object) -> None:
    parts = [f"phase={phase}", f"duration_sec={monotonic_time.monotonic() - started_at:.2f}"]
    for key, value in fields.items():
        if value is None:
            continue
        text = str(value).strip()
        if not text:
            continue
        parts.append(f"{key}={text}")
    logger.info("backtest_stage_timing %s", " ".join(parts))


def _maybe_update_heartbeat(
    repo: BacktestRepository,
    *,
    run_id: str,
    state: dict[str, Any],
    phase: str,
    force: bool = False,
) -> bool:
    interval_seconds = float(state["interval_seconds"])
    now_monotonic = monotonic_time.monotonic()
    last_heartbeat_at = state.get("last_heartbeat_at")
    if not force and last_heartbeat_at is not None and (now_monotonic - float(last_heartbeat_at)) < interval_seconds:
        return False
    if last_heartbeat_at is not None and (now_monotonic - float(last_heartbeat_at)) > (interval_seconds * 1.5):
        logger.warning(
            "backtest_lifecycle_event phase=heartbeat_delay run_id=%s delay_sec=%.2f threshold_sec=%.2f",
            run_id,
            now_monotonic - float(last_heartbeat_at),
            interval_seconds,
        )
    repo.update_heartbeat(run_id)
    state["last_heartbeat_at"] = now_monotonic
    logger.info("backtest_lifecycle_event phase=heartbeat run_id=%s heartbeat_phase=%s", run_id, phase)
    return True


def _costs_from_raw_config(raw: dict[str, Any]) -> tuple[float, float]:
    costs = raw.get("costs") if isinstance(raw, dict) else None
    if not isinstance(costs, dict):
        return 0.0, 0.0
    commission_bps = float(costs.get("commissionBps") or costs.get("commission_bps") or 0.0)
    slippage_bps = float(costs.get("slippageBps") or costs.get("slippage_bps") or 0.0)
    return commission_bps, slippage_bps


def _resolve_regime_revision(
    dsn: str,
    *,
    strategy_config: StrategyConfig,
    regime_model_name: str | None = None,
    regime_model_version: int | None = None,
) -> tuple[str | None, int | None, dict[str, Any] | None]:
    source = strategy_config.regimeSource
    legacy_policy = strategy_config.regimePolicy
    if source is None and legacy_policy is None:
        return None, None, None

    resolved_name = str(
        regime_model_name
        or getattr(source, "modelName", None)
        or getattr(legacy_policy, "modelName", None)
        or DEFAULT_REGIME_MODEL_NAME
    ).strip()
    if not resolved_name:
        resolved_name = DEFAULT_REGIME_MODEL_NAME

    repo = RegimeRepository(dsn)
    resolved_version = (
        regime_model_version
        if regime_model_version is not None
        else getattr(source, "modelVersion", None)
        if source is not None
        else getattr(legacy_policy, "modelVersion", None)
    )
    revision = (
        repo.get_regime_model_revision(resolved_name, version=resolved_version)
        if resolved_version is not None
        else repo.get_active_regime_model_revision(resolved_name)
    )
    if not revision:
        if resolved_version is not None:
            raise ValueError(f"Regime model '{resolved_name}' version '{resolved_version}' not found.")
        raise ValueError(f"Regime model '{resolved_name}' does not have an active revision.")
    return resolved_name, int(revision["version"]), dict(revision.get("config") or {})


def _load_regime_history_frame(
    dsn: str,
    *,
    model_name: str,
    model_version: int,
    max_effective_from_date: date,
) -> pd.DataFrame:
    sql = """
        SELECT
            as_of_date,
            effective_from_date,
            model_name,
            model_version,
            regime_code,
            display_name,
            signal_state,
            score,
            activation_threshold,
            is_active,
            matched_rule_id,
            halt_flag,
            halt_reason,
            evidence_json,
            computed_at
        FROM gold.regime_history
        WHERE model_name = %s
          AND model_version = %s
          AND effective_from_date <= %s
        ORDER BY effective_from_date ASC, as_of_date ASC, regime_code ASC
    """
    with connect(dsn) as conn:
        frame = pd.read_sql_query(
            sql,
            conn,
            params=(model_name, int(model_version), max_effective_from_date),
        )
    if frame.empty:
        return frame
    frame["as_of_date"] = pd.to_datetime(frame["as_of_date"], errors="coerce").dt.date
    frame["effective_from_date"] = pd.to_datetime(frame["effective_from_date"], errors="coerce").dt.date
    frame = frame.dropna(subset=["as_of_date", "effective_from_date"]).reset_index(drop=True)
    return frame


def _snapshot_records_from_regime_history(regime_history: pd.DataFrame) -> pd.DataFrame:
    if regime_history.empty:
        return pd.DataFrame(
            columns=[
                "as_of_date",
                "effective_from_date",
                "model_name",
                "model_version",
                "signals",
                "active_regimes",
                "halt_flag",
                "halt_reason",
                "computed_at",
            ]
        )

    snapshot_rows: list[dict[str, Any]] = []
    group_columns = ["as_of_date", "effective_from_date", "model_name", "model_version"]
    for group_key, group in regime_history.groupby(group_columns, sort=True, dropna=False):
        ordered_group = group.sort_values("regime_code").reset_index(drop=True)
        signals: list[dict[str, Any]] = []
        active_regimes: list[str] = []
        for row in ordered_group.to_dict("records"):
            evidence = row.get("evidence_json")
            if isinstance(evidence, str):
                try:
                    evidence = json.loads(evidence)
                except json.JSONDecodeError:
                    evidence = {"raw": evidence}
            signal = {
                "regime_code": row.get("regime_code"),
                "display_name": row.get("display_name"),
                "signal_state": row.get("signal_state"),
                "score": row.get("score"),
                "activation_threshold": row.get("activation_threshold"),
                "is_active": bool(row.get("is_active")),
                "matched_rule_id": row.get("matched_rule_id"),
                "evidence": evidence or {},
            }
            signals.append(signal)
            if bool(row.get("is_active")):
                active_regimes.append(str(row.get("regime_code")))
        first = ordered_group.iloc[0].to_dict()
        as_of_date, effective_from_date, grouped_model_name, grouped_model_version = group_key
        snapshot_rows.append(
            {
                "as_of_date": as_of_date,
                "effective_from_date": effective_from_date,
                "model_name": grouped_model_name,
                "model_version": grouped_model_version,
                "signals": signals,
                "active_regimes": active_regimes,
                "halt_flag": bool(first.get("halt_flag")),
                "halt_reason": first.get("halt_reason"),
                "computed_at": first.get("computed_at"),
            }
        )
    return pd.DataFrame(snapshot_rows)


def _materialize_regime_schedule(
    regime_history: pd.DataFrame,
    *,
    session_dates: list[date],
) -> pd.DataFrame:
    schedule_frame = pd.DataFrame({"session_date": sorted(set(session_dates))})
    if schedule_frame.empty:
        return schedule_frame
    schedule_frame["session_date"] = pd.to_datetime(schedule_frame["session_date"], errors="coerce")
    if regime_history.empty:
        schedule_frame["effective_from_date"] = pd.NaT
        return schedule_frame

    history = _snapshot_records_from_regime_history(regime_history)
    history["effective_from_date"] = pd.to_datetime(history["effective_from_date"], errors="coerce")
    history = history.dropna(subset=["effective_from_date"]).sort_values(["effective_from_date", "as_of_date"])
    schedule_frame = schedule_frame.dropna(subset=["session_date"]).sort_values("session_date")
    merged = pd.merge_asof(
        schedule_frame,
        history,
        left_on="session_date",
        right_on="effective_from_date",
        direction="backward",
    )
    merged["session_date"] = pd.to_datetime(merged["session_date"], errors="coerce").dt.date
    return merged


def _validate_regime_history_coverage(
    dsn: str,
    *,
    model_name: str,
    model_version: int,
    schedule: list[datetime],
) -> None:
    session_dates = sorted({ts.date() for ts in schedule})
    if not session_dates:
        return
    history = _load_regime_history_frame(
        dsn,
        model_name=model_name,
        model_version=model_version,
        max_effective_from_date=max(session_dates),
    )
    merged = _materialize_regime_schedule(history, session_dates=session_dates)
    if merged.empty:
        raise ValueError(
            f"Regime history coverage gap for {model_name}@v{model_version}; no rows found for requested backtest window."
        )
    missing = merged[merged["effective_from_date"].isna()]
    if not missing.empty:
        sample = ", ".join(str(value) for value in missing["session_date"].astype(str).tolist()[:5])
        raise ValueError(
            f"Regime history coverage gap for {model_name}@v{model_version}; missing {len(missing)} session dates, sample={sample}"
        )


def _load_regime_schedule_map(
    dsn: str,
    *,
    definition: ResolvedBacktestDefinition,
    schedule: list[datetime],
) -> dict[date, dict[str, Any]]:
    if not definition.regime_model_name or definition.regime_model_version is None:
        return {}
    session_dates = sorted({ts.date() for ts in schedule})
    if not session_dates:
        return {}
    history = _load_regime_history_frame(
        dsn,
        model_name=definition.regime_model_name,
        model_version=definition.regime_model_version,
        max_effective_from_date=max(session_dates),
    )
    merged = _materialize_regime_schedule(history, session_dates=session_dates)
    regime_map: dict[date, dict[str, Any]] = {}
    for row in merged.to_dict("records"):
        session_date = row.get("session_date")
        if isinstance(session_date, date):
            regime_map[session_date] = row
    return regime_map


def _regime_context_for_session(
    regime_source: Any,
    regime_row: dict[str, Any] | None,
) -> dict[str, Any]:
    if regime_source is None or not regime_row:
        return {
            "primary_regime_code": None,
            "halt_flag": False,
            "halt_reason": None,
            "as_of_date": None,
            "effective_from_date": None,
            "active_regimes": [],
            "signals": [],
        }
    active_regimes = [str(value) for value in (regime_row.get("active_regimes") or []) if str(value or "").strip()]
    primary_regime = active_regimes[0] if active_regimes else None
    signals = list(regime_row.get("signals") or [])
    halt_flag = bool(regime_row.get("halt_flag"))
    halt_reason = regime_row.get("halt_reason")
    regime_code = primary_regime
    regime_status = "confirmed" if primary_regime else "unclassified"

    return {
        "blocked": False,
        "blocked_reason": None,
        "blocked_action": None,
        "exposure_multiplier": 1.0,
        "regime_code": regime_code,
        "regime_status": regime_status,
        "primary_regime_code": primary_regime,
        "halt_flag": halt_flag,
        "halt_reason": halt_reason,
        "as_of_date": regime_row.get("as_of_date"),
        "effective_from_date": regime_row.get("effective_from_date"),
        "active_regimes": active_regimes,
        "signals": signals,
    }


def _decision_payload(decision: Any) -> dict[str, Any]:
    dump = getattr(decision, "model_dump", None)
    if callable(dump):
        return dict(dump(mode="json"))
    if isinstance(decision, dict):
        return dict(decision)
    return {}


def _gate_decision(
    gate: Any,
    regime_row: dict[str, Any] | None,
    *,
    model_name: str | None,
    model_version: int | None,
) -> dict[str, Any]:
    return _decision_payload(
        evaluate_regime_gate(
            gate,
            regime_row,
            model_name=model_name,
            model_version=model_version,
        )
    )


def _gate_is_active(decision: dict[str, Any]) -> bool:
    return str(decision.get("state") or "").strip() == "active"


def _regime_code(value: Any) -> str:
    raw = getattr(value, "value", value)
    return str(raw or "").strip()


def _regime_strategy_predicate_decision(
    predicate: Any,
    regime_row: dict[str, Any] | None,
    *,
    gate_name: str,
    model_name: str | None,
    model_version: int | None,
) -> dict[str, Any]:
    active_regimes = {
        _regime_code(value)
        for value in (
            (regime_row or {}).get("active_regimes")
            or (regime_row or {}).get("activeRegimes")
            or []
        )
        if _regime_code(value)
    }
    required_regimes = {
        _regime_code(value)
        for value in getattr(predicate, "requiredRegimes", []) or []
        if _regime_code(value)
    }
    blocked_regimes = {
        _regime_code(value)
        for value in getattr(predicate, "blockedRegimes", []) or []
        if _regime_code(value)
    }
    reason_code = "matched_predicate"
    state = "active"
    if not regime_row:
        reason_code = "missing_regime_snapshot"
    elif bool(getattr(predicate, "honorModelHalt", True)) and bool(regime_row.get("halt_flag") or regime_row.get("haltFlag")):
        reason_code = "model_halt"
    elif bool(getattr(predicate, "blockWhenUnclassified", True)) and (
        not active_regimes or "unclassified" in active_regimes
    ):
        reason_code = "unclassified" if "unclassified" in active_regimes else "missing_active_regimes"
    elif blocked_regimes.intersection(active_regimes):
        reason_code = "blocked_regime"
    elif required_regimes and bool(getattr(predicate, "requireAllRequired", False)):
        if not required_regimes.issubset(active_regimes):
            reason_code = "missing_required_regime"
    elif required_regimes and not required_regimes.intersection(active_regimes):
        reason_code = "missing_required_regime"

    if reason_code != "matched_predicate":
        state = "inactive"

    return {
        "gateName": gate_name,
        "state": state,
        "reasonCode": reason_code,
        "modelName": model_name,
        "modelVersion": model_version,
        "activeRegimes": sorted(active_regimes),
        "requiredRegimes": sorted(required_regimes),
        "blockedRegimes": sorted(blocked_regimes),
        "haltFlag": bool((regime_row or {}).get("halt_flag") or (regime_row or {}).get("haltFlag")),
    }


def _strategy_regime_playbook_decision(
    strategy_config: StrategyConfig,
    regime_row: dict[str, Any] | None,
    *,
    model_name: str | None,
    model_version: int | None,
) -> dict[str, Any]:
    gate_plans = getattr(strategy_config, "regimeGates", None) or {}
    if not gate_plans:
        return {
            "state": "active",
            "reasonCode": "no_strategy_regime_gates",
            "targetWeightMultiplier": 1.0,
            "allocations": [],
            "gates": [],
        }

    raw_weights: dict[tuple[str, int], float] = {}
    gate_decisions: list[dict[str, Any]] = []
    for gate_name, gate_plan in sorted(gate_plans.items(), key=lambda item: str(item[0])):
        decision = _regime_strategy_predicate_decision(
            getattr(gate_plan, "when", None),
            regime_row,
            gate_name=str(gate_name),
            model_name=model_name,
            model_version=model_version,
        )
        gate_decisions.append(decision)
        if not _gate_is_active(decision):
            continue
        for allocation in getattr(gate_plan, "allocations", []) or []:
            strategy_ref = getattr(allocation, "strategyRef", None)
            ref_name = str(getattr(strategy_ref, "name", "") or "").strip()
            ref_version = int(getattr(strategy_ref, "version", 0) or 0)
            if not ref_name or ref_version <= 0:
                continue
            key = (ref_name, ref_version)
            raw_weights[key] = raw_weights.get(key, 0.0) + float(getattr(allocation, "weight", 0.0) or 0.0)

    total_weight = sum(weight for weight in raw_weights.values() if weight > 0)
    if total_weight <= 0:
        return {
            "state": "inactive",
            "reasonCode": "no_active_strategy_regime_gate",
            "targetWeightMultiplier": 0.0,
            "allocations": [],
            "gates": gate_decisions,
        }

    allocations = [
        {
            "strategyName": strategy_name,
            "strategyVersion": strategy_version,
            "rawWeight": float(raw_weight),
            "normalizedWeight": float(raw_weight / total_weight),
            "normalizedWeightPct": float(raw_weight / total_weight * 100.0),
        }
        for (strategy_name, strategy_version), raw_weight in sorted(raw_weights.items())
        if raw_weight > 0
    ]
    return {
        "state": "active",
        "reasonCode": "active_strategy_regime_gate",
        "targetWeightMultiplier": 1.0,
        "allocations": allocations,
        "gates": gate_decisions,
    }


def _playbook_should_target_zero(decision: dict[str, Any]) -> bool:
    return bool(decision.get("gates")) and not _gate_is_active(decision)


def _execute_trade(
    *,
    trades: list[dict[str, Any]],
    ts: datetime,
    symbol: str,
    quantity_delta: float,
    price: float,
    cash: float,
    commission_bps: float,
    slippage_bps: float,
    position_id: str | None,
    trade_role: str | None,
    requested_target_weight: float | None = None,
    executed_target_weight: float | None = None,
) -> tuple[float, float, float]:
    if math.isclose(quantity_delta, 0.0, abs_tol=1e-12):
        return cash, 0.0, 0.0
    notional = float(quantity_delta * price)
    abs_notional = abs(notional)
    commission = abs_notional * commission_bps / 10000.0
    slippage = abs_notional * slippage_bps / 10000.0
    cash_after = cash - notional - commission - slippage
    trades.append(
        {
            "execution_date": ts.isoformat(),
            "symbol": symbol,
            "quantity": float(quantity_delta),
            "price": float(price),
            "notional": float(notional),
            "commission": float(commission),
            "slippage_cost": float(slippage),
            "cash_after": float(cash_after),
            "position_id": position_id,
            "trade_role": trade_role,
            "requested_target_weight": requested_target_weight,
            "executed_target_weight": executed_target_weight,
        }
    )
    return cash_after, commission, slippage


def _compute_summary(
    timeseries: pd.DataFrame,
    trades: pd.DataFrame,
    closed_positions: pd.DataFrame,
    *,
    run_id: str,
    run_name: str | None,
    periods_per_year: float,
    initial_cash_override: float | None = None,
) -> dict[str, Any]:
    def _empty_summary() -> dict[str, Any]:
        return {
            "run_id": run_id,
            "run_name": run_name,
            "total_return": 0.0,
            "annualized_return": 0.0,
            "annualized_volatility": 0.0,
            "sharpe_ratio": 0.0,
            "max_drawdown": 0.0,
            "trades": int(len(trades)),
            "initial_cash": float(initial_cash_override or 0.0),
            "final_equity": 0.0,
            "gross_total_return": 0.0,
            "gross_annualized_return": 0.0,
            "total_commission": 0.0,
            "total_slippage_cost": 0.0,
            "total_transaction_cost": 0.0,
            "cost_drag_bps": 0.0,
            "avg_gross_exposure": 0.0,
            "avg_net_exposure": 0.0,
            "sortino_ratio": 0.0,
            "calmar_ratio": 0.0,
            "closed_positions": 0,
            "winning_positions": 0,
            "losing_positions": 0,
            "hit_rate": 0.0,
            "avg_win_pnl": 0.0,
            "avg_loss_pnl": 0.0,
            "avg_win_return": 0.0,
            "avg_loss_return": 0.0,
            "payoff_ratio": 0.0,
            "profit_factor": 0.0,
            "expectancy_pnl": 0.0,
            "expectancy_return": 0.0,
        }

    if timeseries.empty:
        return _empty_summary()

    initial_cash = float(initial_cash_override if initial_cash_override is not None else timeseries["portfolio_value"].iloc[0])
    final_equity = float(timeseries["portfolio_value"].iloc[-1])
    gross_final_equity = float(timeseries.get("gross_portfolio_value", timeseries["portfolio_value"]).iloc[-1])
    total_return = (final_equity / initial_cash - 1.0) if initial_cash else 0.0
    gross_total_return = (gross_final_equity / initial_cash - 1.0) if initial_cash else 0.0
    returns = pd.to_numeric(timeseries["period_return"], errors="coerce").fillna(0.0)
    periods = max(len(returns), 1)
    annualization = float(periods_per_year)
    annualized_return = (1.0 + total_return) ** (annualization / periods) - 1.0 if periods > 0 else 0.0
    gross_annualized_return = (1.0 + gross_total_return) ** (annualization / periods) - 1.0 if periods > 0 else 0.0
    annualized_volatility = float(returns.std(ddof=0) * math.sqrt(annualization)) if len(returns) > 1 else 0.0
    sharpe_ratio = annualized_return / annualized_volatility if annualized_volatility > 0 else 0.0
    max_drawdown = float(pd.to_numeric(timeseries["drawdown"], errors="coerce").min() or 0.0)
    downside_returns = returns.where(returns < 0.0, 0.0)
    downside_deviation = float(np.sqrt(np.square(downside_returns).mean()) * math.sqrt(annualization)) if len(returns) else 0.0
    sortino_ratio = annualized_return / downside_deviation if downside_deviation > 0 else 0.0
    calmar_ratio = annualized_return / abs(max_drawdown) if max_drawdown < 0 else 0.0
    total_commission = float(pd.to_numeric(trades.get("commission"), errors="coerce").fillna(0.0).sum()) if not trades.empty else 0.0
    total_slippage_cost = float(pd.to_numeric(trades.get("slippage_cost"), errors="coerce").fillna(0.0).sum()) if not trades.empty else 0.0
    total_transaction_cost = float(total_commission + total_slippage_cost)
    cost_drag_bps = float(((gross_final_equity - final_equity) / initial_cash) * 10000.0) if initial_cash else 0.0
    avg_gross_exposure = float(pd.to_numeric(timeseries.get("gross_exposure"), errors="coerce").fillna(0.0).mean())
    avg_net_exposure = float(pd.to_numeric(timeseries.get("net_exposure"), errors="coerce").fillna(0.0).mean())

    if closed_positions.empty:
        closed_positions_summary = {
            "closed_positions": 0,
            "winning_positions": 0,
            "losing_positions": 0,
            "hit_rate": 0.0,
            "avg_win_pnl": 0.0,
            "avg_loss_pnl": 0.0,
            "avg_win_return": 0.0,
            "avg_loss_return": 0.0,
            "payoff_ratio": 0.0,
            "profit_factor": 0.0,
            "expectancy_pnl": 0.0,
            "expectancy_return": 0.0,
        }
    else:
        realized_pnl = pd.to_numeric(closed_positions["realized_pnl"], errors="coerce").fillna(0.0)
        realized_return = pd.to_numeric(closed_positions["realized_return"], errors="coerce").fillna(0.0)
        winners = closed_positions[realized_pnl > 0.0]
        losers = closed_positions[realized_pnl < 0.0]
        winner_pnl = pd.to_numeric(winners.get("realized_pnl"), errors="coerce").fillna(0.0)
        loser_pnl = pd.to_numeric(losers.get("realized_pnl"), errors="coerce").fillna(0.0)
        winner_returns = pd.to_numeric(winners.get("realized_return"), errors="coerce").fillna(0.0)
        loser_returns = pd.to_numeric(losers.get("realized_return"), errors="coerce").fillna(0.0)
        gross_profit = float(winner_pnl.sum())
        gross_loss = float(abs(loser_pnl.sum()))
        avg_win_pnl = float(winner_pnl.mean()) if not winner_pnl.empty else 0.0
        avg_loss_pnl = float(loser_pnl.mean()) if not loser_pnl.empty else 0.0
        closed_positions_summary = {
            "closed_positions": int(len(closed_positions)),
            "winning_positions": int(len(winners)),
            "losing_positions": int(len(losers)),
            "hit_rate": float(len(winners) / len(closed_positions)) if len(closed_positions) else 0.0,
            "avg_win_pnl": avg_win_pnl,
            "avg_loss_pnl": avg_loss_pnl,
            "avg_win_return": float(winner_returns.mean()) if not winner_returns.empty else 0.0,
            "avg_loss_return": float(loser_returns.mean()) if not loser_returns.empty else 0.0,
            "payoff_ratio": float(abs(avg_win_pnl / avg_loss_pnl)) if avg_loss_pnl < 0 else 0.0,
            "profit_factor": float(gross_profit / gross_loss) if gross_loss > 0 else 0.0,
            "expectancy_pnl": float(realized_pnl.mean()) if not realized_pnl.empty else 0.0,
            "expectancy_return": float(realized_return.mean()) if not realized_return.empty else 0.0,
        }

    return {
        "run_id": run_id,
        "run_name": run_name,
        "start_date": str(timeseries["date"].iloc[0]),
        "end_date": str(timeseries["date"].iloc[-1]),
        "total_return": float(total_return),
        "annualized_return": float(annualized_return),
        "annualized_volatility": float(annualized_volatility),
        "sharpe_ratio": float(sharpe_ratio),
        "max_drawdown": float(max_drawdown),
        "trades": int(len(trades)),
        "initial_cash": float(initial_cash),
        "final_equity": float(final_equity),
        "gross_total_return": float(gross_total_return),
        "gross_annualized_return": float(gross_annualized_return),
        "total_commission": total_commission,
        "total_slippage_cost": total_slippage_cost,
        "total_transaction_cost": total_transaction_cost,
        "cost_drag_bps": cost_drag_bps,
        "avg_gross_exposure": avg_gross_exposure,
        "avg_net_exposure": avg_net_exposure,
        "sortino_ratio": float(sortino_ratio),
        "calmar_ratio": float(calmar_ratio),
        **closed_positions_summary,
    }


def _compute_benchmark_attribution(
    timeseries: pd.DataFrame,
    summary: dict[str, Any],
    *,
    run_id: str,
    benchmark_symbol: str | None,
    benchmark_close_by_timestamp: dict[datetime, float],
    benchmark_duplicate_timestamps: set[datetime] | None = None,
    periods_per_year: float,
    data_quality_event_rows: list[dict[str, Any]],
    fallback_start_ts: datetime,
    fallback_end_ts: datetime,
) -> dict[str, Any] | None:
    symbol = _normalize_benchmark_symbol(benchmark_symbol)
    if symbol is None:
        return None

    if timeseries.empty or "date" not in timeseries.columns:
        required_timestamps: list[datetime] = []
    else:
        required_timestamps = [
            ts
            for ts in (_benchmark_timestamp_key(value) for value in timeseries["date"].tolist())
            if ts is not None
        ]

    observed_closes = [benchmark_close_by_timestamp.get(ts) for ts in required_timestamps]
    observed_count = sum(1 for close in observed_closes if close is not None and close > 0)
    duplicate_timestamps = benchmark_duplicate_timestamps or set()
    duplicate_required_timestamps = sorted(ts for ts in required_timestamps if ts in duplicate_timestamps)
    complete = (
        len(required_timestamps) >= 2
        and observed_count == len(required_timestamps)
        and not duplicate_required_timestamps
    )
    if not complete:
        detail_start_ts = required_timestamps[0] if required_timestamps else _ensure_utc(fallback_start_ts)
        detail_end_ts = required_timestamps[-1] if required_timestamps else _ensure_utc(fallback_end_ts)
        _record_data_quality_event(
            data_quality_event_rows,
            run_id=run_id,
            bar_ts=detail_end_ts,
            severity="warning",
            table_name=_PRICE_TABLE,
            symbol=symbol,
            field_name="close",
            reason_code=_BENCHMARK_ATTRIBUTION_INSUFFICIENT_DATA,
            action="benchmark_attribution_null",
            details={
                "benchmarkSymbol": symbol,
                "requiredObservationCount": len(required_timestamps),
                "observedObservationCount": observed_count,
                "duplicateObservationCount": len(duplicate_required_timestamps),
                "duplicateObservationTimestamps": [
                    ts.isoformat() for ts in duplicate_required_timestamps[:10]
                ],
                "startTs": detail_start_ts.isoformat(),
                "endTs": detail_end_ts.isoformat(),
                "attributionMethod": _BENCHMARK_ATTRIBUTION_METHOD,
            },
        )
        return None

    start_close = float(observed_closes[0])
    end_close = float(observed_closes[-1])
    benchmark_total_return = end_close / start_close - 1.0
    strategy_total_return = float(_maybe_float(summary.get("total_return")) or 0.0)
    strategy_annualized_return = _maybe_float(summary.get("annualized_return"))
    observation_count = len(required_timestamps)
    benchmark_annualized_return = (
        (1.0 + benchmark_total_return) ** (float(periods_per_year) / max(observation_count, 1)) - 1.0
    )
    excess_annualized_return = (
        None
        if strategy_annualized_return is None
        else float(strategy_annualized_return - benchmark_annualized_return)
    )
    return {
        "benchmarkSymbol": symbol,
        "attributionMethod": _BENCHMARK_ATTRIBUTION_METHOD,
        "dataQualityStatus": "complete",
        "strategyTotalReturn": strategy_total_return,
        "benchmarkTotalReturn": float(benchmark_total_return),
        "excessTotalReturn": float(strategy_total_return - benchmark_total_return),
        "strategyAnnualizedReturn": strategy_annualized_return,
        "benchmarkAnnualizedReturn": float(benchmark_annualized_return),
        "excessAnnualizedReturn": excess_annualized_return,
        "startTs": required_timestamps[0].isoformat(),
        "endTs": required_timestamps[-1].isoformat(),
        "observationCount": observation_count,
    }


def _compute_rolling_metrics(
    timeseries: pd.DataFrame,
    *,
    periods_per_year: float,
    window_periods: int,
) -> pd.DataFrame:
    if timeseries.empty:
        return pd.DataFrame(
            columns=[
                "date",
                "window_days",
                "window_periods",
                "rolling_return",
                "rolling_volatility",
                "rolling_sharpe",
                "rolling_max_drawdown",
                "turnover_sum",
                "commission_sum",
                "slippage_cost_sum",
                "n_trades_sum",
                "gross_exposure_avg",
                "net_exposure_avg",
            ]
        )
    frame = timeseries.copy()
    returns = pd.to_numeric(frame["period_return"], errors="coerce").fillna(0.0)
    frame["rolling_return"] = (1.0 + returns).rolling(window_periods).apply(lambda values: float(np.prod(values) - 1.0), raw=True)
    frame["rolling_volatility"] = returns.rolling(window_periods).std(ddof=0) * math.sqrt(periods_per_year)
    annualized_rolling_return = (1.0 + frame["rolling_return"]).pow(periods_per_year / max(window_periods, 1)) - 1.0
    safe_volatility = frame["rolling_volatility"].replace(0.0, np.nan)
    frame["rolling_sharpe"] = (annualized_rolling_return / safe_volatility).fillna(0.0)
    frame["rolling_max_drawdown"] = frame["drawdown"].rolling(window_periods).min()
    frame["turnover_sum"] = pd.to_numeric(frame["turnover"], errors="coerce").fillna(0.0).rolling(window_periods).sum()
    frame["commission_sum"] = pd.to_numeric(frame["commission"], errors="coerce").fillna(0.0).rolling(window_periods).sum()
    frame["slippage_cost_sum"] = pd.to_numeric(frame["slippage_cost"], errors="coerce").fillna(0.0).rolling(window_periods).sum()
    frame["n_trades_sum"] = pd.to_numeric(frame["trade_count"], errors="coerce").fillna(0.0).rolling(window_periods).sum()
    frame["gross_exposure_avg"] = pd.to_numeric(frame["gross_exposure"], errors="coerce").fillna(0.0).rolling(window_periods).mean()
    frame["net_exposure_avg"] = pd.to_numeric(frame["net_exposure"], errors="coerce").fillna(0.0).rolling(window_periods).mean()
    frame["window_days"] = _DEFAULT_ROLLING_WINDOW_DAYS
    frame["window_periods"] = window_periods
    return frame[
        [
            "date",
            "window_days",
            "window_periods",
            "rolling_return",
            "rolling_volatility",
            "rolling_sharpe",
            "rolling_max_drawdown",
            "turnover_sum",
            "commission_sum",
            "slippage_cost_sum",
            "n_trades_sum",
            "gross_exposure_avg",
            "net_exposure_avg",
        ]
    ].copy()


def execute_backtest_run(
    dsn: str,
    *,
    run_id: str,
    execution_name: str | None = None,
) -> dict[str, Any]:
    runtime_started_at = monotonic_time.monotonic()
    repo = BacktestRepository(dsn)
    run = repo.get_run(run_id)
    if not run:
        raise ValueError(f"Run '{run_id}' not found.")
    _assert_backtest_run_executable(run, run_id=run_id, execution_name=execution_name)
    if _run_status(run) == _BACKTEST_STATUS_QUEUED:
        repo.start_run(run_id, execution_name=execution_name)
        run = repo.get_run(run_id)
    if not run:
        raise ValueError(f"Run '{run_id}' not found after start.")
    _assert_backtest_run_executable(run, run_id=run_id, execution_name=execution_name)

    start_ts = _ensure_utc(run["start_ts"])
    end_ts = _ensure_utc(run["end_ts"])
    bar_size = str(run.get("bar_size") or "").strip() or None
    research_integrity_mode = _research_integrity_mode(run)
    strict_research_integrity = _strict_research_integrity(research_integrity_mode)
    periods_per_year = _periods_per_year_from_bar_size(bar_size)
    rolling_window_periods = _rolling_window_periods(periods_per_year=periods_per_year)
    _log_stage_timing(
        "run_context_ready",
        runtime_started_at,
        run_id=run_id,
        execution_name=execution_name,
        bar_size=bar_size,
        research_integrity_mode=research_integrity_mode,
        periods_per_year=f"{periods_per_year:.2f}",
        rolling_window_periods=rolling_window_periods,
    )
    definition = resolve_backtest_definition_for_run(dsn, run=run)
    rebalance_policy = NormalizedRebalancePolicy.from_definition(definition)
    schedule = validate_backtest_submission(
        dsn,
        definition=definition,
        start_ts=start_ts,
        end_ts=end_ts,
        bar_size=bar_size,
    )
    _log_stage_timing(
        "validation_complete",
        runtime_started_at,
        run_id=run_id,
        schedule_bars=len(schedule),
    )

    table_specs = universe_service._load_gold_table_specs(dsn)
    required_columns = _required_columns(definition)
    grouped_schedule: dict[date, list[datetime]] = defaultdict(list)
    for ts in schedule:
        grouped_schedule[ts.date()].append(ts)
    grouped_schedule_items = list(grouped_schedule.items())
    regime_schedule_map = _load_regime_schedule_map(dsn, definition=definition, schedule=schedule)
    _log_stage_timing(
        "schedule_materialized",
        runtime_started_at,
        run_id=run_id,
        sessions=len(grouped_schedule),
        schedule_bars=len(schedule),
    )

    evaluator = ExitRuleEvaluator()
    execution_settings = _execution_settings_from_run(run)
    commission_bps, slippage_bps = _costs_from_raw_config(definition.strategy_config_raw)
    if execution_settings is not None:
        commission_bps = float(execution_settings.commissionBps or commission_bps)
        slippage_bps = float(execution_settings.slippageBps or slippage_bps)
    cash = float(execution_settings.initialCapital) if execution_settings and execution_settings.initialCapital is not None else float(definition.strategy_config_raw.get("initialCash") or 100000.0)
    gross_cash = float(cash)
    positions: dict[str, PositionState] = {}
    pending_plans: list[ScheduledRebalancePlan] = []
    selection_trace_rows: list[dict[str, Any]] = []
    regime_trace_rows: list[dict[str, Any]] = []
    policy_event_rows: list[dict[str, Any]] = []
    data_quality_event_rows: list[dict[str, Any]] = []
    trade_rows: list[dict[str, Any]] = []
    closed_position_rows: list[dict[str, Any]] = []
    timeseries_rows: list[dict[str, Any]] = []
    previous_equity = cash
    initial_equity = cash
    running_peak = cash
    previous_close_by_symbol: dict[str, float] = {}
    last_signal_ts: datetime | None = None
    last_signal_bar_index: int | None = None
    global_bar_index = 0
    first_signal_computed = False
    latest_requested_residual_cash_weight = 0.0
    latest_executed_residual_cash_weight = 0.0
    policy_state = PolicyRuntimeState()
    configured_warmup_bars = max(int(definition.strategy_config.lookbackWindow or 1), 1)
    if len(schedule) < configured_warmup_bars + 1:
        warmup_signal_start_index = 0
    else:
        last_signalable_index = max(len(schedule) - 2 - rebalance_policy.trade_delay_bars, 0)
        warmup_signal_start_index = min(
            max(configured_warmup_bars - 1, 0),
            last_signalable_index,
        )
    heartbeat_state: dict[str, Any] = {
        "interval_seconds": _heartbeat_interval_seconds(),
        "last_heartbeat_at": None,
    }

    session_dates = [session_date for session_date, _session_schedule in grouped_schedule_items]

    def _enqueue_rebalance_signal(
        *,
        current_ts: datetime,
        snapshot: pd.DataFrame,
        snapshot_index: dict[str, pd.Series],
        equity: float,
        signal_bar_index: int,
        risk_policy: Any | None,
    ) -> None:
        nonlocal last_signal_ts, last_signal_bar_index
        target_multiplier = _active_strategy_exposure_multiplier(
            policy_state,
            policy=risk_policy,
            bar_index=signal_bar_index,
            current_ts=current_ts,
            policy_event_rows=policy_event_rows,
        )
        ranking = _score_snapshot(
            snapshot,
            definition=definition,
            rebalance_ts=current_ts,
            target_weight_multiplier=target_multiplier,
        )
        ranking_records = ranking.to_dict("records")
        if risk_policy is not None and bool(risk_policy.enabled):
            current_weights = _position_weight_map(
                positions,
                snapshot_index=snapshot_index,
                equity=equity,
            )
            filtered_targets = _filter_targets_for_position_reentry(
                {
                    str(row["symbol"]): float(row["target_weight"])
                    for row in ranking_records
                    if bool(row.get("selected"))
                },
                state=policy_state,
                policy=risk_policy,
                current_ts=current_ts,
                bar_index=signal_bar_index,
                policy_event_rows=policy_event_rows,
            )
            if policy_state.strategy_freeze_buys:
                filtered_targets = {
                    symbol: min(target_weight, current_weights.get(symbol, 0.0))
                    for symbol, target_weight in filtered_targets.items()
                    if symbol in current_weights
                }
            filtered_targets = _apply_vix_spike_reduce_only_target_weights(
                filtered_targets,
                state=policy_state,
                current_weights=current_weights,
                current_ts=current_ts,
                bar_index=signal_bar_index,
                policy_event_rows=policy_event_rows,
            )
            normalized_records: list[dict[str, Any]] = []
            for row in ranking_records:
                updated_row = dict(row)
                symbol = str(updated_row.get("symbol") or "")
                if symbol in filtered_targets:
                    updated_row["selected"] = True
                    updated_row["target_weight"] = float(filtered_targets[symbol])
                else:
                    updated_row["selected"] = False
                    updated_row["target_weight"] = 0.0
                    updated_row["target_notional"] = None
                normalized_records.append(updated_row)
            ranking_records = normalized_records
        selection_trace_rows.extend(ranking_records)
        pending_plan = _pending_plan_from_records(
            ranking_records,
            positions=positions,
            snapshot_index=snapshot_index,
            equity=equity,
            definition=definition,
            rebalance_policy=rebalance_policy,
        )
        execute_bar_index = signal_bar_index + 1 + rebalance_policy.trade_delay_bars
        if pending_plan.partial_rebalance_required and not rebalance_policy.allow_partial_rebalance:
            _record_pending_plan_policy_events(
                policy_event_rows,
                ts=current_ts,
                pending_plan=pending_plan,
                positions=positions,
                definition=definition,
                rebalance_policy=rebalance_policy,
                signal_bar_index=signal_bar_index,
                execute_bar_index=execute_bar_index,
                record_delay_event=False,
            )
            _record_policy_event(
                policy_event_rows,
                ts=current_ts,
                scope="portfolio",
                policy_type="rebalance",
                decision="blocked",
                reason_code="partial_rebalance_disallowed",
                action="skip_rebalance",
                observed_value=_max_requested_weight_drift(pending_plan),
                details={
                    "triggerReasonCodes": list(pending_plan.partial_reason_codes),
                    "allowPartialRebalance": rebalance_policy.allow_partial_rebalance,
                },
            )
            last_signal_ts = current_ts
            last_signal_bar_index = signal_bar_index
            return

        pending_plans.append(
            ScheduledRebalancePlan(
                pending_plan=pending_plan,
                signal_ts=current_ts,
                signal_bar_index=signal_bar_index,
                execute_bar_index=execute_bar_index,
            )
        )
        _record_pending_plan_policy_events(
            policy_event_rows,
            ts=current_ts,
            pending_plan=pending_plan,
            positions=positions,
            definition=definition,
            rebalance_policy=rebalance_policy,
            signal_bar_index=signal_bar_index,
            execute_bar_index=execute_bar_index,
        )
        last_signal_ts = current_ts
        last_signal_bar_index = signal_bar_index

    _maybe_update_heartbeat(repo, run_id=run_id, state=heartbeat_state, phase="run_initialized", force=True)

    for session_offset, (session_date, session_schedule) in enumerate(grouped_schedule_items):
        session_start, session_end = _session_bounds(session_schedule[0])
        session_started_at = monotonic_time.monotonic()
        _maybe_update_heartbeat(repo, run_id=run_id, state=heartbeat_state, phase="session_frame_load_start")
        intraday_frames = _load_intraday_session_frames(
            dsn,
            table_specs=table_specs,
            required_columns=required_columns,
            session_start=session_start,
            session_end=session_end,
            bar_size=bar_size,
        )
        _maybe_update_heartbeat(repo, run_id=run_id, state=heartbeat_state, phase="session_intraday_loaded")
        stable_slow_required, dynamic_slow_required = _split_slow_required_columns(
            table_specs,
            required_columns,
            research_integrity_mode=research_integrity_mode,
        )
        stable_slow_frames = _load_slow_frames(
            dsn,
            table_specs=table_specs,
            required_columns=stable_slow_required,
            as_of_ts=session_schedule[0] if strict_research_integrity else session_schedule[-1],
            bar_size=bar_size,
            research_integrity_mode=research_integrity_mode,
        )
        _maybe_update_heartbeat(repo, run_id=run_id, state=heartbeat_state, phase="session_slow_frames_loaded")
        intraday_frames_by_ts = _build_intraday_frames_by_timestamp(intraday_frames)
        prepared_stable_slow_frames = _prepare_slow_snapshot_frames(stable_slow_frames)
        dynamic_slow_snapshot_cache: dict[pd.Timestamp, list[pd.DataFrame]] = {}
        snapshot_cache: dict[pd.Timestamp, tuple[pd.DataFrame, dict[str, pd.Series]]] = {}
        _maybe_update_heartbeat(repo, run_id=run_id, state=heartbeat_state, phase="session_frames_loaded")
        intraday_row_count = sum(len(frame) for frame in intraday_frames.values())
        stable_slow_row_count = sum(len(frame) for frame in stable_slow_frames.values())
        _log_stage_timing(
            "session_frames_loaded",
            session_started_at,
            run_id=run_id,
            session_date=session_date.isoformat(),
            session_bars=len(session_schedule),
            intraday_rows=intraday_row_count,
            stable_slow_rows=stable_slow_row_count,
            dynamic_slow_tables=len(dynamic_slow_required),
        )

        def _dynamic_slow_snapshot_frames(ts: datetime) -> list[pd.DataFrame]:
            return _prepared_dynamic_slow_frames_for_timestamp(
                dsn,
                table_specs=table_specs,
                dynamic_required_columns=dynamic_slow_required,
                as_of_ts=ts,
                bar_size=bar_size,
                research_integrity_mode=research_integrity_mode,
                cache=dynamic_slow_snapshot_cache,
            )

        def _session_snapshot_context(ts: datetime) -> tuple[pd.DataFrame, dict[str, pd.Series]]:
            cache_key = pd.Timestamp(ts)
            cached = snapshot_cache.get(cache_key)
            if cached is not None:
                return cached
            snapshot = _snapshot_for_timestamp(
                ts,
                intraday_frames_by_ts=intraday_frames_by_ts,
                prepared_slow_frames=prepared_stable_slow_frames + _dynamic_slow_snapshot_frames(ts),
            )
            cached = (snapshot, _build_snapshot_symbol_index(snapshot))
            snapshot_cache[cache_key] = cached
            return cached

        for index, current_ts in enumerate(session_schedule):
            snapshot, snapshot_index = _session_snapshot_context(current_ts)
            _assert_no_duplicate_snapshot_symbols(
                snapshot,
                run_id=run_id,
                bar_ts=current_ts,
                research_integrity_mode=research_integrity_mode,
                data_quality_event_rows=data_quality_event_rows,
            )
            price_bar_cache: dict[str, PriceBar] = {}
            _maybe_update_heartbeat(repo, run_id=run_id, state=heartbeat_state, phase="bar_loop")
            regime_row = regime_schedule_map.get(session_date)
            regime_context = _regime_context_for_session(definition.strategy_config.regimeSource, regime_row)
            ranking_gate_decision = {
                "state": "active",
                "reasonCode": "ranking_schema_has_no_regime_gate",
                "targetWeightMultiplier": 1.0,
                "modelName": definition.regime_model_name,
                "modelVersion": definition.regime_model_version,
            }
            strategy_playbook_decision = _strategy_regime_playbook_decision(
                definition.strategy_config,
                regime_row,
                model_name=definition.regime_model_name,
                model_version=definition.regime_model_version,
            )
            strategy_playbook_active = _gate_is_active(strategy_playbook_decision)
            strategy_playbook_target_zero = _playbook_should_target_zero(strategy_playbook_decision)
            rebalance_gate_decision = _gate_decision(
                rebalance_policy.regime_gate,
                regime_row,
                model_name=definition.regime_model_name,
                model_version=definition.regime_model_version,
            )
            risk_gate_decision = _gate_decision(
                definition.strategy_config.riskRegimeGate,
                regime_row,
                model_name=definition.regime_model_name,
                model_version=definition.regime_model_version,
            )
            active_risk_policy = definition.strategy_config.strategyRiskPolicy if _gate_is_active(risk_gate_decision) else None
            exit_gate_decision = _gate_decision(
                definition.strategy_config.exitRegimeGate,
                regime_row,
                model_name=definition.regime_model_name,
                model_version=definition.regime_model_version,
            )
            position_policy = getattr(definition.strategy_config, "positionPolicy", None)
            position_gate_decision = _gate_decision(
                getattr(position_policy, "regimeGate", None),
                regime_row,
                model_name=definition.regime_model_name,
                model_version=definition.regime_model_version,
            )
            regime_trace_rows.append(
                {
                    "date": current_ts.isoformat(),
                    "session_date": session_date.isoformat(),
                    "model_name": definition.regime_model_name,
                    "model_version": definition.regime_model_version,
                    "as_of_date": (
                        regime_context["as_of_date"].isoformat()
                        if isinstance(regime_context["as_of_date"], date)
                        else regime_context["as_of_date"]
                    ),
                    "effective_from_date": (
                        regime_context["effective_from_date"].isoformat()
                        if isinstance(regime_context["effective_from_date"], date)
                        else regime_context["effective_from_date"]
                    ),
                    "primary_regime_code": regime_context["primary_regime_code"],
                    "halt_flag": bool(regime_context["halt_flag"]),
                    "halt_reason": regime_context["halt_reason"],
                    "active_regimes": list(regime_context["active_regimes"]),
                    "signals": list(regime_context["signals"]),
                    "component_gates": {
                        "ranking": ranking_gate_decision,
                        "strategyRegimePlaybook": strategy_playbook_decision,
                        "rebalance": rebalance_gate_decision,
                        "risk": risk_gate_decision,
                        "exit": exit_gate_decision,
                        "position": position_gate_decision,
                    },
                }
            )
            if not first_signal_computed:
                if active_risk_policy is not None:
                    _apply_vix_spike_halt_policy(
                        active_risk_policy,
                        state=policy_state,
                        snapshot_index=snapshot_index,
                        current_ts=current_ts,
                        bar_index=global_bar_index,
                        run_id=run_id,
                        research_integrity_mode=research_integrity_mode,
                        data_quality_event_rows=data_quality_event_rows,
                        policy_event_rows=policy_event_rows,
                    )
                if (
                    strategy_playbook_active
                    and global_bar_index >= warmup_signal_start_index
                    and (global_bar_index + 1 + rebalance_policy.trade_delay_bars) < len(schedule)
                ):
                    _enqueue_rebalance_signal(
                        current_ts=current_ts,
                        snapshot=snapshot,
                        snapshot_index=snapshot_index,
                        equity=cash,
                        signal_bar_index=global_bar_index,
                        risk_policy=active_risk_policy,
                    )
                first_signal_computed = True
                global_bar_index += 1
                continue
            total_commission = 0.0
            total_slippage = 0.0
            trade_count = 0
            market_equity_open = cash

            for symbol, position in list(positions.items()):
                row = _market_row(snapshot_index, symbol)
                if row is None:
                    if strict_research_integrity:
                        _fail_strict_data_quality(
                            data_quality_event_rows,
                            run_id=run_id,
                            bar_ts=current_ts,
                            table_name=_PRICE_TABLE,
                            symbol=symbol,
                            reason_code="held_symbol_missing_open_snapshot",
                            field_name="open",
                            details={"researchIntegrityMode": research_integrity_mode},
                        )
                    market_equity_open += position.quantity * previous_close_by_symbol.get(symbol, position.entry_price)
                    continue
                open_price = _maybe_float(row.get(f"{_PRICE_TABLE}__open")) or _maybe_float(row.get(f"{_PRICE_TABLE}__close"))
                if open_price is None or open_price <= 0:
                    if strict_research_integrity:
                        _fail_strict_data_quality(
                            data_quality_event_rows,
                            run_id=run_id,
                            bar_ts=current_ts,
                            table_name=_PRICE_TABLE,
                            symbol=symbol,
                            reason_code="held_symbol_invalid_open_price",
                            field_name="open",
                            details={"researchIntegrityMode": research_integrity_mode},
                        )
                    open_price = position.entry_price
                market_equity_open += position.quantity * open_price

            due_plan_index = next(
                (
                    idx
                    for idx, scheduled_plan in enumerate(pending_plans)
                    if scheduled_plan.execute_bar_index <= global_bar_index
                ),
                None,
            )
            scheduled_plan = pending_plans.pop(due_plan_index) if due_plan_index is not None else None
            execution_plan: TargetExecutionPlan | None = None
            target_qty_by_symbol: dict[str, float] = {
                symbol: float(position.quantity) for symbol, position in positions.items()
            }
            if strategy_playbook_target_zero and _gate_is_active(rebalance_gate_decision):
                pending_plans.clear()
                target_qty_by_symbol = {}
                if scheduled_plan is not None:
                    _record_policy_event(
                        policy_event_rows,
                        ts=current_ts,
                        scope="portfolio",
                        policy_type="rebalance",
                        decision="blocked",
                        reason_code=str(strategy_playbook_decision.get("reasonCode") or "strategy_playbook_inactive"),
                        action="target_zero",
                        details={
                            "gateDecision": dict(strategy_playbook_decision),
                            "signalBarIndex": scheduled_plan.signal_bar_index,
                            "executeBarIndex": scheduled_plan.execute_bar_index,
                        },
                    )
            elif scheduled_plan is not None and strategy_playbook_active and _gate_is_active(rebalance_gate_decision):
                execution_plan = _target_quantities_for_pending_targets(
                    scheduled_plan.pending_plan,
                    snapshot_index=snapshot_index,
                    market_equity_open=market_equity_open,
                    positions=positions,
                    definition=definition,
                    run_id=run_id,
                    bar_ts=current_ts,
                    research_integrity_mode=research_integrity_mode,
                    data_quality_event_rows=data_quality_event_rows,
                    commission_bps=commission_bps,
                    slippage_bps=slippage_bps,
                    rebalance_policy=rebalance_policy,
                )
                if position_policy is not None and not _gate_is_active(position_gate_decision):
                    execution_plan = _apply_position_regime_execution_plan(
                        execution_plan,
                        positions=positions,
                        snapshot_index=snapshot_index,
                        market_equity_open=market_equity_open,
                    )
                execution_plan = _apply_vix_spike_reduce_only_execution_plan(
                    execution_plan,
                    state=policy_state,
                    positions=positions,
                    snapshot_index=snapshot_index,
                    market_equity_open=market_equity_open,
                    current_ts=current_ts,
                    bar_index=global_bar_index,
                    policy_event_rows=policy_event_rows,
                )
                target_qty_by_symbol = execution_plan.target_quantities
                latest_requested_residual_cash_weight = execution_plan.requested_residual_cash_weight
                latest_executed_residual_cash_weight = execution_plan.executed_residual_cash_weight
                _record_execution_plan_policy_events(
                    policy_event_rows,
                    ts=current_ts,
                    execution_plan=execution_plan,
                )
                if execution_plan.residual_reason_code is not None and (
                    execution_plan.requested_residual_cash_weight > 1e-9
                    or execution_plan.executed_residual_cash_weight > 1e-9
                ):
                    _record_policy_event(
                        policy_event_rows,
                        ts=current_ts,
                        scope="portfolio",
                        policy_type="rebalance",
                        decision="applied",
                        reason_code=execution_plan.residual_reason_code,
                        action="reserve_cash",
                        observed_value=execution_plan.executed_residual_cash_weight,
                        requested_residual_cash_weight=execution_plan.requested_residual_cash_weight,
                        executed_residual_cash_weight=execution_plan.executed_residual_cash_weight,
                        details={
                            "requestedResidualCashWeight": execution_plan.requested_residual_cash_weight,
                            "executedResidualCashWeight": execution_plan.executed_residual_cash_weight,
                        },
                    )
            elif scheduled_plan is not None:
                blocked_decision = (
                    strategy_playbook_decision
                    if not strategy_playbook_active
                    else rebalance_gate_decision
                )
                _record_policy_event(
                    policy_event_rows,
                    ts=current_ts,
                    scope="portfolio",
                    policy_type="rebalance",
                    decision="blocked",
                    reason_code=str(blocked_decision.get("reasonCode") or "rebalance_gate_inactive"),
                    action="skip_rebalance",
                    details={
                        "gateDecision": dict(blocked_decision),
                        "signalBarIndex": scheduled_plan.signal_bar_index,
                        "executeBarIndex": scheduled_plan.execute_bar_index,
                    },
                )

            all_symbols = sorted(set(positions.keys()) | set(target_qty_by_symbol.keys()))
            planned_trades: list[tuple[str, float, float, float, str | None, str, float | None, float | None]] = []
            for symbol in all_symbols:
                row = _market_row(snapshot_index, symbol)
                if row is None:
                    if strict_research_integrity:
                        _fail_strict_data_quality(
                            data_quality_event_rows,
                            run_id=run_id,
                            bar_ts=current_ts,
                            table_name=_PRICE_TABLE,
                            symbol=symbol,
                            reason_code="rebalance_symbol_missing_execution_snapshot",
                            field_name="open",
                            details={"researchIntegrityMode": research_integrity_mode},
                        )
                    continue
                open_price = _maybe_float(row.get(f"{_PRICE_TABLE}__open")) or _maybe_float(
                    row.get(f"{_PRICE_TABLE}__close")
                )
                if open_price is None or open_price <= 0:
                    if strict_research_integrity:
                        _fail_strict_data_quality(
                            data_quality_event_rows,
                            run_id=run_id,
                            bar_ts=current_ts,
                            table_name=_PRICE_TABLE,
                            symbol=symbol,
                            reason_code="rebalance_symbol_invalid_execution_price",
                            field_name="open",
                            details={"researchIntegrityMode": research_integrity_mode},
                        )
                    continue
                current_qty = positions[symbol].quantity if symbol in positions else 0.0
                target_qty = target_qty_by_symbol.get(symbol, 0.0)
                delta_qty = target_qty - current_qty
                if math.isclose(delta_qty, 0.0, abs_tol=1e-9):
                    continue
                existing_position = positions.get(symbol)
                position_id = existing_position.position_id if existing_position is not None else _new_position_id()
                trade_role = _trade_role_for_target(current_quantity=float(current_qty), target_quantity=float(target_qty))
                requested_target_weight = (
                    execution_plan.requested_weights.get(symbol, 0.0) if execution_plan is not None else None
                )
                executed_target_weight = (
                    execution_plan.executed_weights.get(symbol, 0.0) if execution_plan is not None else None
                )
                planned_trades.append(
                    (
                        symbol,
                        float(delta_qty),
                        float(open_price),
                        float(target_qty),
                        position_id,
                        trade_role,
                        requested_target_weight,
                        executed_target_weight,
                    )
                )

            for symbol, delta_qty, open_price, target_qty, position_id, trade_role, requested_target_weight, executed_target_weight in sorted(
                planned_trades,
                key=lambda item: (item[1] > 0.0, item[0]),
            ):
                existing_position = positions.get(symbol)
                cash, commission, slippage = _execute_trade(
                    trades=trade_rows,
                    ts=current_ts,
                    symbol=symbol,
                    quantity_delta=delta_qty,
                    price=open_price,
                    cash=cash,
                    commission_bps=commission_bps,
                    slippage_bps=slippage_bps,
                    position_id=position_id,
                    trade_role=trade_role,
                    requested_target_weight=requested_target_weight,
                    executed_target_weight=executed_target_weight,
                )
                if strict_research_integrity and cash < -1e-6:
                    _fail_strict_data_quality(
                        data_quality_event_rows,
                        run_id=run_id,
                        bar_ts=current_ts,
                        table_name="portfolio",
                        reason_code="negative_cash_after_rebalance_trade",
                        field_name="cash",
                        details={
                            "researchIntegrityMode": research_integrity_mode,
                            "symbol": symbol,
                            "cash_after": cash,
                        },
                    )
                gross_cash -= float(delta_qty * open_price)
                total_commission += commission
                total_slippage += slippage
                trade_count += 1
                updated_position, closed_position = _apply_trade_to_position(
                    existing_position,
                    symbol=symbol,
                    ts=current_ts,
                    quantity_delta=float(delta_qty),
                    trade_price=float(open_price),
                    commission=float(commission),
                    slippage=float(slippage),
                    position_id=position_id,
                    exit_reason="rebalance_exit" if target_qty <= 1e-9 else None,
                )
                if closed_position is not None:
                    closed_position_rows.append(closed_position)
                if updated_position is None:
                    positions.pop(symbol, None)
                    previous_close_by_symbol.pop(symbol, None)
                else:
                    positions[symbol] = updated_position

            for symbol, position in list(positions.items()):
                row = _market_row(snapshot_index, symbol)
                if row is None:
                    if strict_research_integrity:
                        _fail_strict_data_quality(
                            data_quality_event_rows,
                            run_id=run_id,
                            bar_ts=current_ts,
                            table_name=_PRICE_TABLE,
                            symbol=symbol,
                            reason_code="held_symbol_missing_exit_snapshot",
                            field_name="close",
                            details={"researchIntegrityMode": research_integrity_mode},
                        )
                    continue
                bar = price_bar_cache.get(symbol)
                if bar is None:
                    bar = _price_bar(current_ts, row)
                    price_bar_cache[symbol] = bar
                if strict_research_integrity and any(
                    value is None or value <= 0 for value in (bar.open, bar.high, bar.low, bar.close)
                ):
                    _fail_strict_data_quality(
                        data_quality_event_rows,
                        run_id=run_id,
                        bar_ts=current_ts,
                        table_name=_PRICE_TABLE,
                        symbol=symbol,
                        reason_code="held_symbol_invalid_ohlc_for_exit",
                        field_name="ohlc",
                        details={"researchIntegrityMode": research_integrity_mode},
                    )
                if not _gate_is_active(exit_gate_decision):
                    previous_close_by_symbol[symbol] = bar.close or previous_close_by_symbol.get(symbol, position.entry_price)
                    continue
                evaluation = evaluator.evaluate_bar(definition.strategy_config, position, bar)
                advanced_position = evaluation.position_state
                positions[symbol] = advanced_position
                if evaluation.decision is None:
                    previous_close_by_symbol[symbol] = bar.close or previous_close_by_symbol.get(symbol, position.entry_price)
                    continue
                cash, commission, slippage = _execute_trade(
                    trades=trade_rows,
                    ts=current_ts,
                    symbol=symbol,
                    quantity_delta=-advanced_position.quantity,
                    price=float(evaluation.decision.exit_price),
                    cash=cash,
                    commission_bps=commission_bps,
                    slippage_bps=slippage_bps,
                    position_id=advanced_position.position_id,
                    trade_role="exit",
                )
                if strict_research_integrity and cash < -1e-6:
                    _fail_strict_data_quality(
                        data_quality_event_rows,
                        run_id=run_id,
                        bar_ts=current_ts,
                        table_name="portfolio",
                        reason_code="negative_cash_after_exit_trade",
                        field_name="cash",
                        details={
                            "researchIntegrityMode": research_integrity_mode,
                            "symbol": symbol,
                            "cash_after": cash,
                        },
                    )
                gross_cash += float(advanced_position.quantity * float(evaluation.decision.exit_price))
                total_commission += commission
                total_slippage += slippage
                trade_count += 1
                updated_position, closed_position = _apply_trade_to_position(
                    advanced_position,
                    symbol=symbol,
                    ts=current_ts,
                    quantity_delta=float(-advanced_position.quantity),
                    trade_price=float(evaluation.decision.exit_price),
                    commission=float(commission),
                    slippage=float(slippage),
                    position_id=advanced_position.position_id,
                    exit_reason=evaluation.decision.exit_reason,
                    exit_rule_id=evaluation.decision.rule_id,
                )
                if closed_position is not None:
                    closed_position_rows.append(closed_position)
                if active_risk_policy is not None and bool(active_risk_policy.enabled):
                    cooldown_bars = int(active_risk_policy.reentry.cooldownBars or 0)
                    if cooldown_bars > 0:
                        policy_state.position_cooldown_until[symbol] = global_bar_index + cooldown_bars
                    if bool(active_risk_policy.reentry.requireApproval):
                        policy_state.position_approval_required.add(symbol)
                    _record_policy_event(
                        policy_event_rows,
                        ts=current_ts,
                        scope="position",
                        policy_type="position_exit",
                        decision="applied",
                        reason_code=str(evaluation.decision.exit_reason),
                        symbol=symbol,
                        position_id=advanced_position.position_id,
                        policy_id=str(evaluation.decision.rule_id),
                        action="exit_position",
                    )
                if updated_position is not None:
                    positions[symbol] = updated_position
                    continue
                positions.pop(symbol, None)
                previous_close_by_symbol.pop(symbol, None)

            close_equity = cash
            gross_close_equity = gross_cash
            gross_exposure = 0.0
            net_market_value = 0.0
            for symbol, position in positions.items():
                row = _market_row(snapshot_index, symbol)
                close_price = None
                if row is not None:
                    close_price = _maybe_float(row.get(f"{_PRICE_TABLE}__close")) or _maybe_float(row.get(f"{_PRICE_TABLE}__open"))
                if close_price is None:
                    if strict_research_integrity:
                        _fail_strict_data_quality(
                            data_quality_event_rows,
                            run_id=run_id,
                            bar_ts=current_ts,
                            table_name=_PRICE_TABLE,
                            symbol=symbol,
                            reason_code="held_symbol_missing_close_price",
                            field_name="close",
                            details={"researchIntegrityMode": research_integrity_mode},
                        )
                    close_price = previous_close_by_symbol.get(symbol, position.entry_price)
                if strict_research_integrity and close_price <= 0:
                    _fail_strict_data_quality(
                        data_quality_event_rows,
                        run_id=run_id,
                        bar_ts=current_ts,
                        table_name=_PRICE_TABLE,
                        symbol=symbol,
                        reason_code="held_symbol_invalid_close_price",
                        field_name="close",
                        details={"researchIntegrityMode": research_integrity_mode},
                    )
                previous_close_by_symbol[symbol] = float(close_price)
                position_value = float(position.quantity * close_price)
                close_equity += position_value
                gross_close_equity += position_value
                gross_exposure += abs(position_value)
                net_market_value += position_value

            period_return = (close_equity / previous_equity - 1.0) if previous_equity else 0.0
            running_peak = max(running_peak, close_equity)
            drawdown = (close_equity / running_peak - 1.0) if running_peak else 0.0
            timeseries_rows.append(
                {
                    "date": current_ts.isoformat(),
                    "portfolio_value": float(close_equity),
                    "drawdown": float(drawdown),
                    "period_return": float(period_return),
                    "daily_return": float(period_return),
                    "cumulative_return": float(close_equity / initial_equity - 1.0) if initial_equity else 0.0,
                    "gross_portfolio_value": float(gross_close_equity),
                    "cash": float(cash),
                    "gross_exposure": float(gross_exposure / close_equity) if close_equity else 0.0,
                    "net_exposure": float(net_market_value / close_equity) if close_equity else 0.0,
                    "turnover": float(
                        sum(abs(trade["notional"]) for trade in trade_rows[-trade_count:]) / previous_equity
                    ) if previous_equity and trade_count else 0.0,
                    "commission": float(total_commission),
                    "slippage_cost": float(total_slippage),
                    "trade_count": int(trade_count),
                }
            )
            previous_equity = close_equity
            if strict_research_integrity and close_equity < -1e-6:
                _fail_strict_data_quality(
                    data_quality_event_rows,
                    run_id=run_id,
                    bar_ts=current_ts,
                    table_name="portfolio",
                    reason_code="negative_portfolio_equity",
                    field_name="portfolio_value",
                    details={"researchIntegrityMode": research_integrity_mode, "portfolio_value": close_equity},
                )
            if active_risk_policy is not None:
                _apply_vix_spike_halt_policy(
                    active_risk_policy,
                    state=policy_state,
                    snapshot_index=snapshot_index,
                    current_ts=current_ts,
                    bar_index=global_bar_index,
                    run_id=run_id,
                    research_integrity_mode=research_integrity_mode,
                    data_quality_event_rows=data_quality_event_rows,
                    policy_event_rows=policy_event_rows,
                )
                _apply_strategy_risk_policy(
                    active_risk_policy,
                    state=policy_state,
                    close_equity=close_equity,
                    current_ts=current_ts,
                    bar_index=global_bar_index,
                    policy_event_rows=policy_event_rows,
                )

            has_future_execution_slot = (global_bar_index + 1 + rebalance_policy.trade_delay_bars) < len(schedule)
            should_schedule_signal = (
                has_future_execution_slot
                and global_bar_index >= warmup_signal_start_index
                and _bar_is_signal_eligible(
                rebalance_policy=rebalance_policy,
                session_bar_index=index,
                session_bar_count=len(session_schedule),
                session_offset=session_offset,
                session_dates=session_dates,
                global_bar_index=global_bar_index,
                session_ts=current_ts,
                last_signal_ts=last_signal_ts,
                last_signal_bar_index=last_signal_bar_index,
                )
            )
            if should_schedule_signal:
                if strategy_playbook_active:
                    _enqueue_rebalance_signal(
                        current_ts=current_ts,
                        snapshot=snapshot,
                        snapshot_index=snapshot_index,
                        equity=close_equity,
                        signal_bar_index=global_bar_index,
                        risk_policy=active_risk_policy,
                    )
            global_bar_index += 1

    timeseries = pd.DataFrame(timeseries_rows)
    trades = pd.DataFrame(trade_rows)
    closed_positions = pd.DataFrame(closed_position_rows)
    rolling_metrics = _compute_rolling_metrics(
        timeseries,
        periods_per_year=periods_per_year,
        window_periods=rolling_window_periods,
    )
    summary = _compute_summary(
        timeseries,
        trades,
        closed_positions,
        run_id=run_id,
        run_name=run.get("run_name"),
        periods_per_year=periods_per_year,
        initial_cash_override=initial_equity,
    )
    benchmark_symbol = _normalize_benchmark_symbol(
        execution_settings.benchmarkSymbol if execution_settings is not None else None
    )
    benchmark_close_by_timestamp, benchmark_duplicate_timestamps = (
        _load_benchmark_close_by_timestamp(
            dsn,
            table_spec=table_specs[_PRICE_TABLE],
            benchmark_symbol=benchmark_symbol,
            start_ts=start_ts,
            end_ts=end_ts,
            bar_size=bar_size,
        )
        if benchmark_symbol
        else ({}, set())
    )
    summary["benchmarkAttribution"] = _compute_benchmark_attribution(
        timeseries,
        summary,
        run_id=run_id,
        benchmark_symbol=benchmark_symbol,
        benchmark_close_by_timestamp=benchmark_close_by_timestamp,
        benchmark_duplicate_timestamps=benchmark_duplicate_timestamps,
        periods_per_year=periods_per_year,
        data_quality_event_rows=data_quality_event_rows,
        fallback_start_ts=start_ts,
        fallback_end_ts=end_ts,
    )
    summary.update(
        {
            "research_integrity_status": (
                "strict_passed" if strict_research_integrity else "legacy_uncontrolled"
            ),
            "execution_model": "simple_bps",
            "execution_model_quality": "not_tca_grade",
            "approval_readiness": "research_only",
            "data_quality_event_count": len(data_quality_event_rows),
            "policy_event_count": len(policy_event_rows),
            "requested_residual_cash_weight": latest_requested_residual_cash_weight,
            "executed_residual_cash_weight": latest_executed_residual_cash_weight,
        }
    )

    _maybe_update_heartbeat(repo, run_id=run_id, state=heartbeat_state, phase="postgres_publish_start")
    _log_stage_timing(
        "publish_start",
        runtime_started_at,
        run_id=run_id,
        timeseries_rows=len(timeseries_rows),
        rolling_rows=len(rolling_metrics),
        trade_rows=len(trade_rows),
        closed_position_rows=len(closed_position_rows),
        selection_rows=len(selection_trace_rows),
        regime_rows=len(regime_trace_rows),
        data_quality_rows=len(data_quality_event_rows),
        policy_event_rows=len(policy_event_rows),
    )
    persist_backtest_results(
        dsn,
        run_id=run_id,
        summary=summary,
        timeseries_rows=timeseries_rows,
        rolling_metric_rows=rolling_metrics.to_dict("records"),
        trade_rows=trade_rows,
        closed_position_rows=closed_position_rows,
        selection_trace_rows=selection_trace_rows,
        regime_trace_rows=regime_trace_rows,
        policy_event_rows=policy_event_rows,
        data_quality_event_rows=data_quality_event_rows,
        results_schema_version=BACKTEST_RESULTS_SCHEMA_VERSION,
    )
    _maybe_update_heartbeat(repo, run_id=run_id, state=heartbeat_state, phase="postgres_publish_complete", force=True)
    _log_stage_timing(
        "publish_complete",
        runtime_started_at,
        run_id=run_id,
        timeseries_rows=len(timeseries_rows),
        rolling_rows=len(rolling_metrics),
        trade_rows=len(trade_rows),
        closed_position_rows=len(closed_position_rows),
        selection_rows=len(selection_trace_rows),
        regime_rows=len(regime_trace_rows),
        data_quality_rows=len(data_quality_event_rows),
        policy_event_rows=len(policy_event_rows),
    )
    try:
        repo.complete_run(run_id, summary=summary)
    except Exception as exc:
        current_status: str | None = None
        try:
            current_status = _run_status(repo.get_run(run_id))
        except Exception:
            current_status = None
        if current_status == _BACKTEST_STATUS_COMPLETED:
            _log_stage_timing(
                "complete_confirmed_after_error",
                runtime_started_at,
                run_id=run_id,
            )
            return {"summary": summary}
        raise BacktestCompletionUncertainError(run_id, status=current_status, cause=exc) from exc
    return {"summary": summary}
