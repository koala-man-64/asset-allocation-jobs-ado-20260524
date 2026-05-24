from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pandas as pd
import pytest
from pydantic import ValidationError

from core.backtest_runtime import (
    BacktestDataQualityError,
    BacktestRunNotExecutableError,
    PendingRebalancePlan,
    PolicyRuntimeState,
    RebalanceTarget,
    ResolvedBacktestDefinition,
    TargetExecutionPlan,
    _apply_position_regime_execution_plan,
    _apply_strategy_risk_policy,
    _apply_vix_spike_halt_policy,
    _apply_vix_spike_reduce_only_execution_plan,
    _assert_no_duplicate_snapshot_symbols,
    _apply_rebalance_target,
    _apply_trade_to_position,
    _bar_is_signal_eligible,
    _build_intraday_frames_by_timestamp,
    _build_snapshot_symbol_index,
    _compute_benchmark_attribution,
    _execution_settings_from_run,
    _gate_decision,
    _load_benchmark_close_by_timestamp,
    _pending_plan_from_records,
    _prepare_slow_snapshot_frames,
    _snapshot_for_timestamp,
    execute_backtest_run,
    _market_row,
    _maybe_update_heartbeat,
    _regime_context_for_session,
    _periods_per_year_from_bar_size,
    _playbook_should_target_zero,
    _prepared_dynamic_slow_frames_for_timestamp,
    _rolling_window_periods,
    _score_snapshot,
    _split_slow_required_columns,
    _slow_frame_point_in_time_filter,
    _strategy_regime_playbook_decision,
    _compute_rolling_metrics,
    _compute_summary,
    _target_quantities_for_pending_targets,
    validate_backtest_submission,
)
from core.backtest_rebalance_policy import NormalizedRebalancePolicy
from asset_allocation_runtime_common import BACKTEST_RESULTS_SCHEMA_VERSION
from asset_allocation_runtime_common.ranking_engine.contracts import RankingSchemaConfig
from asset_allocation_runtime_common.strategy_engine.position_state import PositionState
from asset_allocation_runtime_common.strategy_engine.contracts import StrategyConfig
from asset_allocation_runtime_common.strategy_engine import universe as universe_service


def _sample_universe() -> SimpleNamespace:
    return SimpleNamespace(
        source="postgres_gold",
        root={
            "kind": "group",
            "operator": "and",
            "clauses": [
                {
                    "kind": "condition",
                    "field": "market.close",
                    "operator": "gt",
                    "value": 1,
                }
            ],
        },
    )


def _sample_definition() -> ResolvedBacktestDefinition:
    universe = _sample_universe()
    return ResolvedBacktestDefinition(
        strategy_name="mom-spy-res",
        strategy_version=3,
        strategy_config=StrategyConfig.model_validate(
            {
                "universeConfigName": "large-cap-quality",
                "rebalance": "weekly",
                "longOnly": True,
                "topN": 2,
                "lookbackWindow": 20,
                "holdingPeriod": 5,
                "costModel": "default",
                "rankingSchemaName": "quality",
                "intrabarConflictPolicy": "stop_first",
                "exits": [],
            }
        ),
        strategy_config_raw={
            "universeConfigName": "large-cap-quality",
            "rebalance": "weekly",
            "longOnly": True,
            "topN": 2,
            "lookbackWindow": 20,
            "holdingPeriod": 5,
            "costModel": "default",
            "rankingSchemaName": "quality",
            "intrabarConflictPolicy": "stop_first",
            "exits": [],
        },
        strategy_universe=universe,
        ranking_schema_name="quality",
        ranking_schema_version=7,
        ranking_schema=RankingSchemaConfig.model_validate(
            {
                "groups": [
                    {
                        "name": "quality",
                        "weight": 1,
                        "factors": [
                            {
                                "name": "f1",
                                "table": "market_data",
                                "column": "return_20d",
                                "weight": 1,
                                "direction": "desc",
                                "missingValuePolicy": "exclude",
                                "transforms": [],
                            }
                        ],
                        "transforms": [],
                    }
                ],
                "overallTransforms": [],
            }
        ),
        ranking_universe_name="large-cap-quality",
        ranking_universe_version=5,
        ranking_universe=universe,
    )


def _definition_with_position_policy(
    position_policy: dict[str, object],
    *,
    top_n: int = 3,
    risk_profile_name: str | None = None,
) -> ResolvedBacktestDefinition:
    base = _sample_definition()
    strategy_config_raw = {
        **base.strategy_config_raw,
        "topN": top_n,
        "positionPolicy": position_policy,
    }
    if risk_profile_name is not None:
        strategy_config_raw["riskProfileName"] = risk_profile_name

    return ResolvedBacktestDefinition(
        **(
            base.__dict__
            | {
                "strategy_config": StrategyConfig.model_validate(strategy_config_raw),
                "strategy_config_raw": strategy_config_raw,
            }
        )
    )


def _definition_with_rebalance_policy(
    rebalance_policy: dict[str, object],
    *,
    rebalance: str = "weekly",
    include_legacy_rebalance: bool = True,
) -> ResolvedBacktestDefinition:
    base = _sample_definition()
    strategy_config_raw = {
        key: value
        for key, value in base.strategy_config_raw.items()
        if include_legacy_rebalance or key != "rebalance"
    }
    if include_legacy_rebalance:
        strategy_config_raw["rebalance"] = rebalance
    strategy_config_raw["rebalancePolicy"] = rebalance_policy

    return ResolvedBacktestDefinition(
        **(
            base.__dict__
            | {
                "strategy_config": StrategyConfig.model_validate(strategy_config_raw),
                "strategy_config_raw": strategy_config_raw,
            }
        )
    )


def _ranking_snapshot() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "date": [pd.Timestamp("2026-03-03T14:30:00Z")] * 4,
            "symbol": ["MSFT", "AAPL", "NVDA", "GOOG"],
            "market_data__close": [10.0, 10.0, 10.0, 10.0],
            "market_data__return_20d": [0.5, 0.6, 0.2, 0.4],
        }
    )


def test_score_snapshot_breaks_ties_by_symbol() -> None:
    ranked = _score_snapshot(
        pd.DataFrame(
            {
                "date": [pd.Timestamp("2026-03-03T14:30:00Z")] * 3,
                "symbol": ["MSFT", "AAPL", "NVDA"],
                "market_data__close": [10.0, 10.0, 10.0],
                "market_data__return_20d": [0.5, 0.5, 0.2],
            }
        ),
        definition=_sample_definition(),
        rebalance_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
    )

    assert ranked["symbol"].tolist()[:2] == ["AAPL", "MSFT"]
    assert ranked["ordinal"].tolist()[:2] == [1, 2]


def test_score_snapshot_leaves_cash_when_universe_shrinks_below_top_n() -> None:
    ranked = _score_snapshot(
        pd.DataFrame(
            {
                "date": [pd.Timestamp("2026-03-03T14:30:00Z")],
                "symbol": ["AAPL"],
                "market_data__close": [10.0],
                "market_data__return_20d": [0.5],
            }
        ),
        definition=_sample_definition(),
        rebalance_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
    )

    assert ranked["selected"].tolist() == [True]
    assert ranked.iloc[0]["target_weight"] == pytest.approx(0.5)


def test_slow_frame_point_in_time_filter_blocks_same_day_date_rows_in_strict_mode() -> None:
    spec = universe_service.UniverseTableSpec(
        name="fundamentals",
        as_of_column="as_of_date",
        as_of_kind="daily",
        columns={
            "as_of_date": universe_service.UniverseColumnSpec("as_of_date", "date", "date", []),
            "metric": universe_service.UniverseColumnSpec("metric", "double precision", "number", []),
        },
    )

    where_sql, params, order_columns = _slow_frame_point_in_time_filter(
        spec,
        as_of_ts=datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        research_integrity_mode="strict",
    )

    assert where_sql == '"as_of_date" < %s'
    assert params == [datetime(2026, 3, 3, tzinfo=timezone.utc).date()]
    assert order_columns == ['"as_of_date"']


def test_slow_frame_point_in_time_filter_allows_timestamped_availability_only_when_published() -> None:
    spec = universe_service.UniverseTableSpec(
        name="fundamentals",
        as_of_column="as_of_date",
        as_of_kind="daily",
        columns={
            "as_of_date": universe_service.UniverseColumnSpec("as_of_date", "date", "date", []),
            "available_at": universe_service.UniverseColumnSpec(
                "available_at",
                "timestamp with time zone",
                "datetime",
                [],
            ),
            "metric": universe_service.UniverseColumnSpec("metric", "double precision", "number", []),
        },
    )
    as_of_ts = datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc)

    where_sql, params, order_columns = _slow_frame_point_in_time_filter(
        spec,
        as_of_ts=as_of_ts,
        research_integrity_mode="strict",
    )

    assert where_sql == '"available_at" <= %s'
    assert params == [as_of_ts]
    assert order_columns == ['"available_at"', '"as_of_date"']


def test_split_slow_required_columns_keeps_date_only_tables_stable_and_timestamped_tables_dynamic() -> None:
    table_specs = {
        "market_data": universe_service.UniverseTableSpec(
            name="market_data",
            as_of_column="as_of_ts",
            as_of_kind="intraday",
            columns={
                "as_of_ts": universe_service.UniverseColumnSpec("as_of_ts", "timestamp with time zone", "datetime", []),
                "close": universe_service.UniverseColumnSpec("close", "double precision", "number", []),
            },
        ),
        "fundamentals_daily": universe_service.UniverseTableSpec(
            name="fundamentals_daily",
            as_of_column="as_of_date",
            as_of_kind="daily",
            columns={
                "as_of_date": universe_service.UniverseColumnSpec("as_of_date", "date", "date", []),
                "metric": universe_service.UniverseColumnSpec("metric", "double precision", "number", []),
            },
        ),
        "filings_daily": universe_service.UniverseTableSpec(
            name="filings_daily",
            as_of_column="as_of_date",
            as_of_kind="daily",
            columns={
                "as_of_date": universe_service.UniverseColumnSpec("as_of_date", "date", "date", []),
                "available_at": universe_service.UniverseColumnSpec(
                    "available_at",
                    "timestamp with time zone",
                    "datetime",
                    [],
                ),
                "filing_score": universe_service.UniverseColumnSpec("filing_score", "double precision", "number", []),
            },
        ),
        "news_features": universe_service.UniverseTableSpec(
            name="news_features",
            as_of_column="published_at",
            as_of_kind="daily",
            columns={
                "published_at": universe_service.UniverseColumnSpec(
                    "published_at",
                    "timestamp with time zone",
                    "datetime",
                    [],
                ),
                "sentiment": universe_service.UniverseColumnSpec("sentiment", "double precision", "number", []),
            },
        ),
    }
    required = {
        "market_data": {"close"},
        "fundamentals_daily": {"metric"},
        "filings_daily": {"filing_score"},
        "news_features": {"sentiment"},
    }

    stable, dynamic = _split_slow_required_columns(table_specs, required, research_integrity_mode="strict")

    assert stable == {"fundamentals_daily": {"metric"}}
    assert dynamic == {"filings_daily": {"filing_score"}, "news_features": {"sentiment"}}


def test_split_slow_required_columns_preserves_legacy_session_level_replay() -> None:
    table_specs = {
        "filings_daily": universe_service.UniverseTableSpec(
            name="filings_daily",
            as_of_column="as_of_date",
            as_of_kind="daily",
            columns={
                "as_of_date": universe_service.UniverseColumnSpec("as_of_date", "date", "date", []),
                "available_at": universe_service.UniverseColumnSpec(
                    "available_at",
                    "timestamp with time zone",
                    "datetime",
                    [],
                ),
                "filing_score": universe_service.UniverseColumnSpec("filing_score", "double precision", "number", []),
            },
        )
    }

    stable, dynamic = _split_slow_required_columns(
        table_specs,
        {"filings_daily": {"filing_score"}},
        research_integrity_mode="legacy_replay",
    )

    assert stable == {"filings_daily": {"filing_score"}}
    assert dynamic == {}


def test_dynamic_slow_frames_are_loaded_by_current_bar_timestamp(monkeypatch: pytest.MonkeyPatch) -> None:
    table_specs = {
        "filings_daily": universe_service.UniverseTableSpec(
            name="filings_daily",
            as_of_column="as_of_date",
            as_of_kind="daily",
            columns={
                "as_of_date": universe_service.UniverseColumnSpec("as_of_date", "date", "date", []),
                "available_at": universe_service.UniverseColumnSpec(
                    "available_at",
                    "timestamp with time zone",
                    "datetime",
                    [],
                ),
                "filing_score": universe_service.UniverseColumnSpec("filing_score", "double precision", "number", []),
            },
        )
    }
    requested_as_of: list[datetime] = []

    def _fake_load_slow_frames(*_args, as_of_ts: datetime, **_kwargs) -> dict[str, pd.DataFrame]:
        requested_as_of.append(as_of_ts)
        if as_of_ts < datetime(2026, 3, 3, 14, 37, tzinfo=timezone.utc):
            return {"filings_daily": pd.DataFrame(columns=["as_of", "symbol", "filings_daily__filing_score"])}
        return {
            "filings_daily": pd.DataFrame(
                [
                    {
                        "as_of": pd.Timestamp("2026-03-02"),
                        "symbol": "AAPL",
                        "filings_daily__filing_score": 0.88,
                    }
                ]
            )
        }

    monkeypatch.setattr("core.backtest_runtime._load_slow_frames", _fake_load_slow_frames)
    cache: dict[pd.Timestamp, list[pd.DataFrame]] = {}

    early_frames = _prepared_dynamic_slow_frames_for_timestamp(
        "postgresql://test",
        table_specs=table_specs,
        dynamic_required_columns={"filings_daily": {"filing_score"}},
        as_of_ts=datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        bar_size="5m",
        research_integrity_mode="strict",
        cache=cache,
    )
    late_frames = _prepared_dynamic_slow_frames_for_timestamp(
        "postgresql://test",
        table_specs=table_specs,
        dynamic_required_columns={"filings_daily": {"filing_score"}},
        as_of_ts=datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
        bar_size="5m",
        research_integrity_mode="strict",
        cache=cache,
    )
    cached_late_frames = _prepared_dynamic_slow_frames_for_timestamp(
        "postgresql://test",
        table_specs=table_specs,
        dynamic_required_columns={"filings_daily": {"filing_score"}},
        as_of_ts=datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
        bar_size="5m",
        research_integrity_mode="strict",
        cache=cache,
    )

    assert requested_as_of == [
        datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
    ]
    assert early_frames == []
    assert late_frames[0]["filings_daily__filing_score"].tolist() == [0.88]
    assert cached_late_frames[0]["filings_daily__filing_score"].tolist() == [0.88]


def test_strict_intraday_snapshot_does_not_see_slow_value_before_available_at() -> None:
    early_snapshot = _snapshot_for_timestamp(
        datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        prepared_slow_frames=[],
    )
    late_snapshot = _snapshot_for_timestamp(
        datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
        prepared_slow_frames=[
            pd.DataFrame(
                [
                    {
                        "symbol": "AAPL",
                        "filings_daily__filing_score": 0.88,
                    }
                ]
            )
        ],
    )

    assert "filings_daily__filing_score" not in early_snapshot.columns
    assert late_snapshot.loc[0, "filings_daily__filing_score"] == 0.88


def test_score_snapshot_applies_position_policy_max_open_positions() -> None:
    ranked = _score_snapshot(
        _ranking_snapshot(),
        definition=_definition_with_position_policy({"maxOpenPositions": 2}),
        rebalance_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
    )

    selected = ranked[ranked["selected"]]
    assert selected["symbol"].tolist() == ["AAPL", "MSFT"]
    assert selected["target_weight"].tolist() == pytest.approx([0.5, 0.5])


def test_score_snapshot_applies_percent_target_and_cap() -> None:
    ranked = _score_snapshot(
        _ranking_snapshot(),
        definition=_definition_with_position_policy(
            {
                "targetPositionSize": {"mode": "pct_of_allocatable_capital", "value": 30},
                "maxPositionSize": {"mode": "pct_of_allocatable_capital", "value": 20},
                "maxOpenPositions": 3,
            }
        ),
        rebalance_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
    )

    selected = ranked[ranked["selected"]]
    assert selected["target_weight"].tolist() == pytest.approx([0.2, 0.2, 0.2])


def test_score_snapshot_carries_notional_target_and_cap() -> None:
    ranked = _score_snapshot(
        _ranking_snapshot(),
        definition=_definition_with_position_policy(
            {
                "targetPositionSize": {"mode": "notional_base_ccy", "value": 25_000},
                "maxPositionSize": {"mode": "notional_base_ccy", "value": 10_000},
                "maxOpenPositions": 2,
            }
        ),
        rebalance_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
    )

    selected = ranked[ranked["selected"]]
    assert selected["target_weight"].tolist() == pytest.approx([0.0, 0.0])
    assert selected["target_notional"].tolist() == pytest.approx([10_000, 10_000])


def test_score_snapshot_uses_embedded_policy_snapshot_when_risk_profile_name_is_present() -> None:
    ranked = _score_snapshot(
        _ranking_snapshot(),
        definition=_definition_with_position_policy(
            {
                "targetPositionSize": {"mode": "pct_of_allocatable_capital", "value": 8},
                "maxPositionSize": {"mode": "pct_of_allocatable_capital", "value": 12},
                "maxOpenPositions": 1,
            },
            top_n=4,
            risk_profile_name="aggressive",
        ),
        rebalance_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
    )

    selected = ranked[ranked["selected"]]
    assert selected["symbol"].tolist() == ["AAPL"]
    assert selected["target_weight"].tolist() == pytest.approx([0.08])


def test_target_quantities_reject_long_only_overallocation() -> None:
    snapshot_index = _build_snapshot_symbol_index(
        pd.DataFrame(
            [
                {"symbol": "AAPL", "market_data__open": 100.0},
                {"symbol": "MSFT", "market_data__open": 100.0},
            ]
        )
    )

    with pytest.raises(ValueError, match="exceeds available strategy capital"):
        _target_quantities_for_pending_targets(
            PendingRebalancePlan(
                targets={
                    "AAPL": RebalanceTarget(target_weight=0.0, target_notional=60_000.0),
                    "MSFT": RebalanceTarget(target_weight=0.0, target_notional=50_000.0),
                },
                requested_weights={"AAPL": 0.0, "MSFT": 0.0},
            ),
            snapshot_index=snapshot_index,
            market_equity_open=100_000.0,
            positions={},
            definition=_definition_with_position_policy(
                {
                    "targetPositionSize": {"mode": "notional_base_ccy", "value": 60_000},
                    "allowedAssetClasses": ["equity"],
                },
                top_n=2,
            ),
            run_id="run-123",
            bar_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            research_integrity_mode="strict",
            data_quality_event_rows=[],
            commission_bps=0.0,
            slippage_bps=0.0,
        )


def test_position_regime_gate_execution_plan_is_reduce_only() -> None:
    snapshot_index = _build_snapshot_symbol_index(
        pd.DataFrame(
            [
                {"symbol": "MSFT", "market_data__open": 100.0},
                {"symbol": "AAPL", "market_data__open": 100.0},
                {"symbol": "NVDA", "market_data__open": 100.0},
            ]
        )
    )
    positions = {
        "MSFT": PositionState(
            symbol="MSFT",
            entry_date=datetime(2026, 3, 2, 14, 30, tzinfo=timezone.utc),
            entry_price=100.0,
            quantity=200.0,
        ),
        "NVDA": PositionState(
            symbol="NVDA",
            entry_date=datetime(2026, 3, 2, 14, 30, tzinfo=timezone.utc),
            entry_price=100.0,
            quantity=400.0,
        ),
    }
    plan = TargetExecutionPlan(
        target_quantities={"MSFT": 500.0, "AAPL": 300.0, "NVDA": 100.0},
        requested_weights={"MSFT": 0.5, "AAPL": 0.3, "NVDA": 0.1},
        executed_weights={"MSFT": 0.5, "AAPL": 0.3, "NVDA": 0.1},
        requested_residual_cash_weight=0.1,
        executed_residual_cash_weight=0.1,
    )

    filtered = _apply_position_regime_execution_plan(
        plan,
        positions=positions,
        snapshot_index=snapshot_index,
        market_equity_open=100000.0,
    )

    assert filtered.target_quantities == {"MSFT": 200.0, "NVDA": 100.0}
    assert filtered.executed_weights == {"MSFT": pytest.approx(0.2), "NVDA": pytest.approx(0.1)}
    assert filtered.residual_reason_code == "position_policy_regime_gate"
    assert any(
        event["reason_code"] == "position_policy_regime_gate"
        and event["symbol"] == "AAPL"
        and event["action"] == "block_new_orders"
        for event in filtered.policy_events
    )
    assert any(
        event["reason_code"] == "position_policy_regime_gate"
        and event["symbol"] == "MSFT"
        and event["action"] == "reduce_only"
        for event in filtered.policy_events
    )


def test_pending_plan_preserves_holding_period_locked_positions() -> None:
    snapshot_index = _build_snapshot_symbol_index(
        pd.DataFrame(
            [
                {"symbol": "AAPL", "market_data__open": 100.0},
                {"symbol": "MSFT", "market_data__open": 100.0},
            ]
        )
    )
    positions = {
        "AAPL": PositionState(
            symbol="AAPL",
            entry_date=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            entry_price=100.0,
            quantity=100.0,
            bars_held=2,
        )
    }

    pending_plan = _pending_plan_from_records(
        [{"symbol": "MSFT", "selected": True, "target_weight": 1.0}],
        positions=positions,
        snapshot_index=snapshot_index,
        equity=20_000.0,
        definition=_sample_definition(),
    )

    assert pending_plan.residual_reason_code == "holding_period_active"
    assert pending_plan.blocked_holding_period_symbols == {"AAPL": pytest.approx(0.5)}
    assert pending_plan.requested_weights == {"MSFT": pytest.approx(0.5), "AAPL": pytest.approx(0.5)}
    assert pending_plan.targets["AAPL"].target_quantity == pytest.approx(100.0)
    assert pending_plan.targets["MSFT"].target_weight == pytest.approx(0.5)


def test_target_quantities_reserve_two_sided_costs_and_report_residual_cash() -> None:
    snapshot_index = _build_snapshot_symbol_index(pd.DataFrame([{"symbol": "AAPL", "market_data__open": 100.0}]))

    execution_plan = _target_quantities_for_pending_targets(
        PendingRebalancePlan(
            targets={"AAPL": RebalanceTarget(target_weight=1.0)},
            requested_weights={"AAPL": 1.0},
        ),
        snapshot_index=snapshot_index,
        market_equity_open=100_000.0,
        positions={},
        definition=_sample_definition(),
        run_id="run-123",
        bar_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        research_integrity_mode="strict",
        data_quality_event_rows=[],
        commission_bps=10.0,
        slippage_bps=5.0,
    )

    assert execution_plan.requested_weights == {"AAPL": 1.0}
    assert execution_plan.executed_weights["AAPL"] < 1.0
    assert execution_plan.executed_residual_cash_weight > 0.0
    assert execution_plan.residual_reason_code == "cost_reserve_applied"
    assert execution_plan.target_quantities["AAPL"] == pytest.approx(
        (execution_plan.executed_weights["AAPL"] * 100_000.0) / 100.0
    )


def test_normalized_rebalance_policy_prefers_legacy_frequency_when_raw_policy_frequency_missing() -> None:
    policy = NormalizedRebalancePolicy.from_definition(_definition_with_rebalance_policy({"tradeDelayBars": 2}))

    assert policy.frequency == "weekly"
    assert policy.trade_delay_bars == 2


def test_normalized_rebalance_policy_rejects_conflicting_frequency_sources() -> None:
    with pytest.raises(ValueError, match="Conflicting rebalance cadence"):
        NormalizedRebalancePolicy.from_definition(
            _definition_with_rebalance_policy({"frequency": "daily"}, rebalance="weekly")
        )


def test_normalized_rebalance_policy_accepts_reusable_cadence_fields() -> None:
    policy = NormalizedRebalancePolicy.from_definition(
        _definition_with_rebalance_policy(
            {"cadence": "monthly", "dayRule": "last_trading_day", "anchor": "close"},
            include_legacy_rebalance=False,
        )
    )

    assert policy.frequency == "monthly"
    assert policy.cadence == "monthly"
    assert policy.day_rule == "last_trading_day"
    assert policy.anchor == "close"


def test_every_n_bars_signal_eligibility_uses_bar_spacing() -> None:
    policy = NormalizedRebalancePolicy.from_definition(
        _definition_with_rebalance_policy(
            {"frequency": "every_n_bars", "intervalBars": 2},
            include_legacy_rebalance=False,
        )
    )

    assert _bar_is_signal_eligible(
        rebalance_policy=policy,
        session_bar_index=0,
        global_bar_index=0,
        session_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        last_signal_ts=None,
        last_signal_bar_index=None,
    )
    assert not _bar_is_signal_eligible(
        rebalance_policy=policy,
        session_bar_index=1,
        global_bar_index=1,
        session_ts=datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        last_signal_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        last_signal_bar_index=0,
    )
    assert _bar_is_signal_eligible(
        rebalance_policy=policy,
        session_bar_index=2,
        global_bar_index=2,
        session_ts=datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
        last_signal_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        last_signal_bar_index=0,
    )


def test_reusable_cadence_signal_eligibility_honors_close_and_next_open_anchors() -> None:
    close_policy = NormalizedRebalancePolicy.from_definition(
        _definition_with_rebalance_policy(
            {"cadence": "monthly", "dayRule": "last_trading_day", "anchor": "close"},
            include_legacy_rebalance=False,
        )
    )
    next_open_policy = NormalizedRebalancePolicy.from_definition(
        _definition_with_rebalance_policy(
            {"cadence": "monthly", "dayRule": "last_trading_day", "anchor": "next_open"},
            include_legacy_rebalance=False,
        )
    )
    session_dates = [
        datetime(2026, 3, 30, tzinfo=timezone.utc).date(),
        datetime(2026, 3, 31, tzinfo=timezone.utc).date(),
        datetime(2026, 4, 1, tzinfo=timezone.utc).date(),
    ]

    assert _bar_is_signal_eligible(
        rebalance_policy=close_policy,
        session_bar_index=2,
        session_bar_count=3,
        session_offset=1,
        session_dates=session_dates,
        global_bar_index=5,
        session_ts=datetime(2026, 3, 31, 20, 55, tzinfo=timezone.utc),
        last_signal_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        last_signal_bar_index=0,
    )
    assert _bar_is_signal_eligible(
        rebalance_policy=next_open_policy,
        session_bar_index=0,
        session_bar_count=3,
        session_offset=2,
        session_dates=session_dates,
        global_bar_index=6,
        session_ts=datetime(2026, 4, 1, 14, 30, tzinfo=timezone.utc),
        last_signal_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        last_signal_bar_index=0,
    )


def test_execution_settings_from_run_accepts_legacy_assumptions_payload() -> None:
    settings = _execution_settings_from_run(
        {
            "config": {
                "assumptions": {
                    "initialCapital": 250_000,
                    "costModel": "default",
                    "commissionBps": 2.0,
                    "slippageBps": 3.0,
                }
            }
        }
    )

    assert settings is not None
    assert settings.initialCapital == pytest.approx(250_000)
    assert settings.executionModel == "simple_bps"
    assert settings.commissionBps == pytest.approx(2.0)


def test_execute_backtest_run_rejects_terminal_run_without_starting(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeRepo:
        def __init__(self, _dsn: str) -> None:
            self.started = False

        def get_run(self, run_id: str):  # type: ignore[no-untyped-def]
            return {"run_id": run_id, "status": "completed"}

        def start_run(self, run_id: str, execution_name: str | None = None) -> None:
            self.started = True
            raise AssertionError("terminal runs must not be started")

    monkeypatch.setattr("core.backtest_runtime.BacktestRepository", _FakeRepo)

    with pytest.raises(BacktestRunNotExecutableError) as exc:
        execute_backtest_run("postgresql://test", run_id="run-123", execution_name="worker-1")

    assert exc.value.no_op is True
    assert exc.value.reason == "terminal_state"


def test_execute_backtest_run_rejects_foreign_running_owner(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeRepo:
        def __init__(self, _dsn: str) -> None:
            return None

        def get_run(self, run_id: str):  # type: ignore[no-untyped-def]
            return {"run_id": run_id, "status": "running", "execution_name": "other-worker"}

    monkeypatch.setattr("core.backtest_runtime.BacktestRepository", _FakeRepo)

    with pytest.raises(BacktestRunNotExecutableError) as exc:
        execute_backtest_run("postgresql://test", run_id="run-123", execution_name="worker-1")

    assert exc.value.no_op is True
    assert exc.value.reason == "foreign_execution_owner"


def test_pending_plan_preserves_removed_positions_when_close_removed_positions_disabled() -> None:
    snapshot_index = _build_snapshot_symbol_index(
        pd.DataFrame(
            [
                {"symbol": "AAPL", "market_data__open": 100.0},
                {"symbol": "MSFT", "market_data__open": 100.0},
            ]
        )
    )
    positions = {
        "AAPL": PositionState(
            symbol="AAPL",
            entry_date=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            entry_price=100.0,
            quantity=100.0,
            bars_held=10,
        )
    }

    pending_plan = _pending_plan_from_records(
        [{"symbol": "MSFT", "selected": True, "target_weight": 1.0}],
        positions=positions,
        snapshot_index=snapshot_index,
        equity=20_000.0,
        definition=_definition_with_rebalance_policy({"closeRemovedPositions": False}),
    )

    assert pending_plan.preserved_removed_symbols == {"AAPL": pytest.approx(0.5)}
    assert pending_plan.requested_weights == {"MSFT": pytest.approx(0.5), "AAPL": pytest.approx(0.5)}
    assert pending_plan.targets["AAPL"].target_quantity == pytest.approx(100.0)
    assert pending_plan.targets["MSFT"].target_weight == pytest.approx(0.5)


def test_pending_plan_marks_rank_decay_positions_for_exit() -> None:
    definition = _definition_with_rebalance_policy({}, rebalance="weekly")
    strategy_config_raw = {
        **definition.strategy_config_raw,
        "topN": 2,
        "exits": [{"id": "rank-decay-1", "type": "rank_decay", "rankThreshold": 1}],
    }
    definition = ResolvedBacktestDefinition(
        **(
            definition.__dict__
            | {
                "strategy_config": StrategyConfig.model_validate(strategy_config_raw),
                "strategy_config_raw": strategy_config_raw,
            }
        )
    )
    snapshot_index = _build_snapshot_symbol_index(
        pd.DataFrame(
            [
                {"symbol": "AAPL", "market_data__open": 100.0, "market_data__close": 100.0},
                {"symbol": "MSFT", "market_data__open": 100.0, "market_data__close": 100.0},
            ]
        )
    )
    positions = {
        "AAPL": PositionState(
            symbol="AAPL",
            entry_date=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            entry_price=100.0,
            quantity=10.0,
            bars_held=10,
        )
    }
    pending_plan = _pending_plan_from_records(
        [
            {"symbol": "MSFT", "selected": True, "ordinal": 1, "target_weight": 0.5, "target_notional": None},
            {"symbol": "AAPL", "selected": True, "ordinal": 2, "target_weight": 0.5, "target_notional": None},
        ],
        positions=positions,
        snapshot_index=snapshot_index,
        equity=1_000.0,
        definition=definition,
    )

    assert pending_plan.rank_decay_symbols is not None
    assert pending_plan.rank_decay_symbols["AAPL"]["ordinal"] == 2
    assert "AAPL" not in pending_plan.requested_weights
    assert "AAPL" not in pending_plan.targets


def test_apply_strategy_risk_policy_reduces_exposure_and_sets_cooldown() -> None:
    policy = StrategyConfig.model_validate(
        {
            "universeConfigName": "large-cap-quality",
            "rankingSchemaName": "quality",
            "strategyRiskPolicy": {
                "scope": "strategy",
                "enabled": True,
                "stopLoss": {
                    "thresholdPct": 5.0,
                    "action": "reduce_exposure",
                    "reductionPct": 50.0,
                },
                "reentry": {"cooldownBars": 3, "requireApproval": True},
            },
            "exits": [],
        }
    ).strategyRiskPolicy
    assert policy is not None

    state = PolicyRuntimeState(strategy_nav_baseline=100.0, strategy_nav_peak=110.0)
    policy_event_rows: list[dict[str, object]] = []

    _apply_strategy_risk_policy(
        policy,
        state=state,
        close_equity=100.0,
        current_ts=datetime(2026, 3, 4, 20, 0, tzinfo=timezone.utc),
        bar_index=12,
        policy_event_rows=policy_event_rows,
    )

    assert state.strategy_exposure_multiplier == pytest.approx(0.5)
    assert state.strategy_cooldown_until_index == 15
    assert state.strategy_approval_required is True
    assert policy_event_rows[0]["reason_code"] == "nav_drawdown_stop_loss"


def test_apply_vix_spike_halt_policy_requires_streak_and_sets_cooldown() -> None:
    policy = StrategyConfig.model_validate(
        {
            "universeConfigName": "large-cap-quality",
            "rankingSchemaName": "quality",
            "strategyRiskPolicy": {
                "scope": "strategy",
                "enabled": True,
                "vixSpikeHalt": {"threshold": 32.0, "streakBars": 2, "cooldownBars": 2},
            },
            "exits": [],
        }
    ).strategyRiskPolicy
    assert policy is not None
    state = PolicyRuntimeState()
    policy_event_rows: list[dict[str, object]] = []
    data_quality_event_rows: list[dict[str, object]] = []

    for bar_index in (4, 5):
        snapshot_index = _build_snapshot_symbol_index(
            pd.DataFrame([{"symbol": "^VIX", "market_data__close": 33.0}])
        )
        _apply_vix_spike_halt_policy(
            policy,
            state=state,
            snapshot_index=snapshot_index,
            current_ts=datetime(2026, 3, 4, 20, bar_index, tzinfo=timezone.utc),
            bar_index=bar_index,
            run_id="run-vix",
            research_integrity_mode="strict",
            data_quality_event_rows=data_quality_event_rows,
            policy_event_rows=policy_event_rows,
        )

    assert state.vix_spike_streak == 2
    assert state.vix_spike_halt_until_index == 7
    assert len(policy_event_rows) == 1
    assert policy_event_rows[0]["reason_code"] == "vix_spike_halt"
    assert policy_event_rows[0]["observed_value"] == pytest.approx(33.0)
    assert policy_event_rows[0]["threshold_value"] == pytest.approx(32.0)
    assert policy_event_rows[0]["details"]["cooldownUntilBarIndex"] == 7
    assert data_quality_event_rows == []


def test_apply_vix_spike_halt_policy_resets_streak_below_threshold() -> None:
    policy = StrategyConfig.model_validate(
        {
            "universeConfigName": "large-cap-quality",
            "rankingSchemaName": "quality",
            "strategyRiskPolicy": {
                "scope": "strategy",
                "enabled": True,
                "vixSpikeHalt": {"threshold": 32.0, "streakBars": 2, "cooldownBars": 2},
            },
            "exits": [],
        }
    ).strategyRiskPolicy
    assert policy is not None
    state = PolicyRuntimeState(vix_spike_streak=1)
    policy_event_rows: list[dict[str, object]] = []

    _apply_vix_spike_halt_policy(
        policy,
        state=state,
        snapshot_index=_build_snapshot_symbol_index(pd.DataFrame([{"symbol": "^VIX", "market_data__close": 31.0}])),
        current_ts=datetime(2026, 3, 4, 20, 0, tzinfo=timezone.utc),
        bar_index=6,
        run_id="run-vix",
        research_integrity_mode="strict",
        data_quality_event_rows=[],
        policy_event_rows=policy_event_rows,
    )

    assert state.vix_spike_streak == 0
    assert state.vix_spike_halt_until_index is None
    assert policy_event_rows == []


def test_apply_vix_spike_halt_policy_fails_strict_when_vix_missing() -> None:
    policy = StrategyConfig.model_validate(
        {
            "universeConfigName": "large-cap-quality",
            "rankingSchemaName": "quality",
            "strategyRiskPolicy": {
                "scope": "strategy",
                "enabled": True,
                "vixSpikeHalt": {"threshold": 32.0, "streakBars": 1, "cooldownBars": 2},
            },
            "exits": [],
        }
    ).strategyRiskPolicy
    assert policy is not None
    data_quality_event_rows: list[dict[str, object]] = []

    with pytest.raises(BacktestDataQualityError) as exc:
        _apply_vix_spike_halt_policy(
            policy,
            state=PolicyRuntimeState(),
            snapshot_index=_build_snapshot_symbol_index(pd.DataFrame([{"symbol": "AAPL", "market_data__close": 100.0}])),
            current_ts=datetime(2026, 3, 4, 20, 0, tzinfo=timezone.utc),
            bar_index=1,
            run_id="run-vix",
            research_integrity_mode="strict",
            data_quality_event_rows=data_quality_event_rows,
            policy_event_rows=[],
        )

    assert exc.value.event["reason_code"] == "vix_spike_halt_missing_vix_close"
    assert data_quality_event_rows[0]["symbol"] == "^VIX"


def test_apply_vix_spike_halt_policy_records_legacy_missing_vix_skip() -> None:
    policy = StrategyConfig.model_validate(
        {
            "universeConfigName": "large-cap-quality",
            "rankingSchemaName": "quality",
            "strategyRiskPolicy": {
                "scope": "strategy",
                "enabled": True,
                "vixSpikeHalt": {"threshold": 32.0, "streakBars": 1, "cooldownBars": 2},
            },
            "exits": [],
        }
    ).strategyRiskPolicy
    assert policy is not None
    policy_event_rows: list[dict[str, object]] = []
    data_quality_event_rows: list[dict[str, object]] = []

    _apply_vix_spike_halt_policy(
        policy,
        state=PolicyRuntimeState(),
        snapshot_index=_build_snapshot_symbol_index(pd.DataFrame([{"symbol": "AAPL", "market_data__close": 100.0}])),
        current_ts=datetime(2026, 3, 4, 20, 0, tzinfo=timezone.utc),
        bar_index=1,
        run_id="run-vix",
        research_integrity_mode="legacy_replay",
        data_quality_event_rows=data_quality_event_rows,
        policy_event_rows=policy_event_rows,
    )

    assert data_quality_event_rows == []
    assert policy_event_rows[0]["decision"] == "skipped"
    assert policy_event_rows[0]["reason_code"] == "vix_spike_halt_missing_vix_close"


def test_vix_spike_reduce_only_execution_plan_blocks_positive_delta_only() -> None:
    positions = {
        "AAPL": PositionState(
            symbol="AAPL",
            entry_date=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            entry_price=100.0,
            quantity=10.0,
        ),
        "GOOG": PositionState(
            symbol="GOOG",
            entry_date=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            entry_price=20.0,
            quantity=10.0,
        ),
    }
    snapshot_index = _build_snapshot_symbol_index(
        pd.DataFrame(
            [
                {"symbol": "AAPL", "market_data__open": 100.0},
                {"symbol": "GOOG", "market_data__open": 20.0},
                {"symbol": "MSFT", "market_data__open": 50.0},
            ]
        )
    )
    execution_plan = TargetExecutionPlan(
        target_quantities={"AAPL": 12.0, "GOOG": 5.0, "MSFT": 4.0},
        requested_weights={"AAPL": 0.6, "GOOG": 0.1, "MSFT": 0.2},
        executed_weights={"AAPL": 0.6, "GOOG": 0.1, "MSFT": 0.2},
        requested_residual_cash_weight=0.1,
        executed_residual_cash_weight=0.1,
    )
    policy_event_rows: list[dict[str, object]] = []

    reduced = _apply_vix_spike_reduce_only_execution_plan(
        execution_plan,
        state=PolicyRuntimeState(vix_spike_halt_until_index=5),
        positions=positions,
        snapshot_index=snapshot_index,
        market_equity_open=2_000.0,
        current_ts=datetime(2026, 3, 4, 14, 35, tzinfo=timezone.utc),
        bar_index=4,
        policy_event_rows=policy_event_rows,
    )

    assert reduced.target_quantities == {"AAPL": 10.0, "GOOG": 5.0, "MSFT": 0.0}
    assert reduced.executed_weights["AAPL"] == pytest.approx(0.5)
    assert reduced.executed_weights["GOOG"] == pytest.approx(0.05)
    assert reduced.executed_weights["MSFT"] == pytest.approx(0.0)
    assert policy_event_rows[0]["reason_code"] == "vix_spike_halt"
    assert policy_event_rows[0]["action"] == "block_positive_delta"
    suppressed = policy_event_rows[0]["details"]["suppressedSymbols"]
    assert [item["symbol"] for item in suppressed] == ["AAPL", "MSFT"]


def test_target_quantities_apply_turnover_cap_with_partial_rebalance() -> None:
    snapshot_index = _build_snapshot_symbol_index(
        pd.DataFrame(
            [
                {"symbol": "AAPL", "market_data__open": 100.0},
                {"symbol": "MSFT", "market_data__open": 100.0},
            ]
        )
    )
    positions = {
        "AAPL": PositionState(
            symbol="AAPL",
            entry_date=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            entry_price=100.0,
            quantity=100.0,
        )
    }

    execution_plan = _target_quantities_for_pending_targets(
        PendingRebalancePlan(
            targets={"MSFT": RebalanceTarget(target_weight=1.0)},
            requested_weights={"MSFT": 1.0},
        ),
        snapshot_index=snapshot_index,
        market_equity_open=10_000.0,
        positions=positions,
        definition=_definition_with_rebalance_policy({"maxTurnoverPct": 50.0, "allowPartialRebalance": True}),
        run_id="run-123",
        bar_ts=datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        research_integrity_mode="strict",
        data_quality_event_rows=[],
        commission_bps=0.0,
        slippage_bps=0.0,
    )

    assert execution_plan.target_quantities["AAPL"] == pytest.approx(75.0)
    assert execution_plan.target_quantities["MSFT"] == pytest.approx(25.0)
    assert execution_plan.executed_weights == {"AAPL": pytest.approx(0.75), "MSFT": pytest.approx(0.25)}
    assert any(event["reason_code"] == "turnover_cap_applied" for event in execution_plan.policy_events)


def test_target_quantities_skip_rebalance_when_turnover_cap_blocks_and_partial_is_disabled() -> None:
    snapshot_index = _build_snapshot_symbol_index(
        pd.DataFrame(
            [
                {"symbol": "AAPL", "market_data__open": 100.0},
                {"symbol": "MSFT", "market_data__open": 100.0},
            ]
        )
    )
    positions = {
        "AAPL": PositionState(
            symbol="AAPL",
            entry_date=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            entry_price=100.0,
            quantity=100.0,
        )
    }

    execution_plan = _target_quantities_for_pending_targets(
        PendingRebalancePlan(
            targets={"MSFT": RebalanceTarget(target_weight=1.0)},
            requested_weights={"MSFT": 1.0},
        ),
        snapshot_index=snapshot_index,
        market_equity_open=10_000.0,
        positions=positions,
        definition=_definition_with_rebalance_policy({"maxTurnoverPct": 50.0, "allowPartialRebalance": False}),
        run_id="run-123",
        bar_ts=datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        research_integrity_mode="strict",
        data_quality_event_rows=[],
        commission_bps=0.0,
        slippage_bps=0.0,
    )

    assert execution_plan.target_quantities == {"AAPL": pytest.approx(100.0)}
    assert execution_plan.executed_weights == {"AAPL": pytest.approx(1.0)}
    assert execution_plan.policy_events[-1]["reason_code"] == "turnover_cap_applied"
    assert execution_plan.policy_events[-1]["decision"] == "blocked"


def test_target_quantities_apply_cash_buffer_pct() -> None:
    snapshot_index = _build_snapshot_symbol_index(pd.DataFrame([{"symbol": "AAPL", "market_data__open": 100.0}]))

    execution_plan = _target_quantities_for_pending_targets(
        PendingRebalancePlan(
            targets={"AAPL": RebalanceTarget(target_weight=1.0)},
            requested_weights={"AAPL": 1.0},
        ),
        snapshot_index=snapshot_index,
        market_equity_open=100_000.0,
        positions={},
        definition=_definition_with_rebalance_policy({"cashBufferPct": 10.0}),
        run_id="run-123",
        bar_ts=datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        research_integrity_mode="strict",
        data_quality_event_rows=[],
        commission_bps=0.0,
        slippage_bps=0.0,
    )

    assert execution_plan.target_quantities["AAPL"] == pytest.approx(900.0)
    assert execution_plan.executed_residual_cash_weight == pytest.approx(0.1)
    assert execution_plan.residual_reason_code == "cash_buffer_applied"


def test_target_quantities_suppress_min_trade_notional() -> None:
    snapshot_index = _build_snapshot_symbol_index(pd.DataFrame([{"symbol": "AAPL", "market_data__open": 100.0}]))

    execution_plan = _target_quantities_for_pending_targets(
        PendingRebalancePlan(
            targets={"AAPL": RebalanceTarget(target_weight=0.04)},
            requested_weights={"AAPL": 0.04},
        ),
        snapshot_index=snapshot_index,
        market_equity_open=10_000.0,
        positions={},
        definition=_definition_with_rebalance_policy(
            {"minTradeNotional": 500.0, "allowPartialRebalance": True}
        ),
        run_id="run-123",
        bar_ts=datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        research_integrity_mode="strict",
        data_quality_event_rows=[],
        commission_bps=0.0,
        slippage_bps=0.0,
    )

    assert execution_plan.target_quantities["AAPL"] == pytest.approx(0.0)
    assert execution_plan.executed_weights["AAPL"] == pytest.approx(0.0)
    assert any(event["reason_code"] == "min_trade_suppressed" for event in execution_plan.policy_events)


def test_duplicate_snapshot_symbols_fail_strict_mode() -> None:
    data_quality_event_rows: list[dict[str, object]] = []

    with pytest.raises(BacktestDataQualityError) as exc:
        _assert_no_duplicate_snapshot_symbols(
            pd.DataFrame([{"symbol": "AAPL"}, {"symbol": " aapl "}]),
            run_id="run-123",
            bar_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            research_integrity_mode="strict",
            data_quality_event_rows=data_quality_event_rows,
        )

    assert exc.value.event["reason_code"] == "duplicate_symbol_rows_same_bar"
    assert data_quality_event_rows[0]["details"]["duplicateSymbols"] == ["AAPL"]


def test_validate_backtest_submission_rejects_option_only_policy() -> None:
    with pytest.raises(ValueError, match="equity execution only"):
        validate_backtest_submission(
            "postgresql://test:test@localhost:5432/asset_allocation",
            definition=_definition_with_position_policy({"allowedAssetClasses": ["option"]}),
            start_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            end_ts=datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
            bar_size="5m",
        )


def test_validate_backtest_submission_rejects_intraday_coverage_gaps(monkeypatch: pytest.MonkeyPatch) -> None:
    specs = {
        "market_data": universe_service.UniverseTableSpec(
            name="market_data",
            as_of_column="as_of_ts",
            as_of_kind="intraday",
            columns={
                "open": universe_service.UniverseColumnSpec("open", "double precision", "number", universe_service._NUMBER_OPERATORS),
                "high": universe_service.UniverseColumnSpec("high", "double precision", "number", universe_service._NUMBER_OPERATORS),
                "low": universe_service.UniverseColumnSpec("low", "double precision", "number", universe_service._NUMBER_OPERATORS),
                "close": universe_service.UniverseColumnSpec("close", "double precision", "number", universe_service._NUMBER_OPERATORS),
                "volume": universe_service.UniverseColumnSpec("volume", "double precision", "number", universe_service._NUMBER_OPERATORS),
                "return_20d": universe_service.UniverseColumnSpec("return_20d", "double precision", "number", universe_service._NUMBER_OPERATORS),
            },
        )
    }
    monkeypatch.setattr(universe_service, "_load_gold_table_specs", lambda _dsn: specs)
    monkeypatch.setattr(
        "core.backtest_runtime._load_run_schedule",
        lambda *args, **kwargs: [
            datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        ],
    )
    monkeypatch.setattr(
        "core.backtest_runtime._load_exact_coverage",
        lambda *args, **kwargs: {datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc)},
    )

    with pytest.raises(ValueError) as exc:
        validate_backtest_submission(
            "postgresql://test:test@localhost:5432/asset_allocation",
            definition=_sample_definition(),
            start_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            end_ts=datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
            bar_size="5m",
        )

    assert "Intraday feature coverage gap" in str(exc.value)


def test_validate_backtest_submission_rejects_regime_coverage_gaps(monkeypatch: pytest.MonkeyPatch) -> None:
    definition = ResolvedBacktestDefinition(
        **(_sample_definition().__dict__ | {"regime_model_name": "default-regime", "regime_model_version": 1})
    )
    specs = {
        "market_data": universe_service.UniverseTableSpec(
            name="market_data",
            as_of_column="as_of_ts",
            as_of_kind="intraday",
            columns={
                "open": universe_service.UniverseColumnSpec("open", "double precision", "number", universe_service._NUMBER_OPERATORS),
                "high": universe_service.UniverseColumnSpec("high", "double precision", "number", universe_service._NUMBER_OPERATORS),
                "low": universe_service.UniverseColumnSpec("low", "double precision", "number", universe_service._NUMBER_OPERATORS),
                "close": universe_service.UniverseColumnSpec("close", "double precision", "number", universe_service._NUMBER_OPERATORS),
                "volume": universe_service.UniverseColumnSpec("volume", "double precision", "number", universe_service._NUMBER_OPERATORS),
                "return_20d": universe_service.UniverseColumnSpec("return_20d", "double precision", "number", universe_service._NUMBER_OPERATORS),
            },
        )
    }
    monkeypatch.setattr(universe_service, "_load_gold_table_specs", lambda _dsn: specs)
    monkeypatch.setattr(
        "core.backtest_runtime._load_run_schedule",
        lambda *args, **kwargs: [
            datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        ],
    )
    monkeypatch.setattr(
        "core.backtest_runtime._load_exact_coverage",
        lambda *args, **kwargs: {
            datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        },
    )
    monkeypatch.setattr(
        "core.backtest_runtime._validate_regime_history_coverage",
        lambda *args, **kwargs: (_ for _ in ()).throw(ValueError("Regime history coverage gap")),
    )

    with pytest.raises(ValueError) as exc:
        validate_backtest_submission(
            "postgresql://test:test@localhost:5432/asset_allocation",
            definition=definition,
            start_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
            end_ts=datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
            bar_size="5m",
        )

    assert "Regime history coverage gap" in str(exc.value)


def test_regime_context_surfaces_primary_regime_and_signals_observationally() -> None:
    confirmed = _regime_context_for_session(
        {"modelName": "default-regime", "modelVersion": 1},
        {
            "active_regimes": ["trending_down", "high_volatility"],
            "signals": [
                {"regime_code": "trending_down", "signal_state": "active", "score": 1.0},
                {"regime_code": "high_volatility", "signal_state": "active", "score": 0.67},
            ],
            "halt_flag": False,
        },
    )
    assert confirmed["regime_code"] == "trending_down"
    assert confirmed["regime_status"] == "confirmed"
    assert confirmed["primary_regime_code"] == "trending_down"
    assert confirmed["active_regimes"] == ["trending_down", "high_volatility"]
    assert confirmed["signals"][0]["regime_code"] == "trending_down"
    assert confirmed["halt_flag"] is False


def test_regime_gate_decision_activates_and_blocks_expected_regimes() -> None:
    gate = {"blockedRegimes": ["liquidity_stress"]}

    active_decision = _gate_decision(
        gate,
        {"active_regimes": ["trending_up"], "halt_flag": False},
        model_name="default-regime",
        model_version=1,
    )
    blocked_decision = _gate_decision(
        gate,
        {"active_regimes": ["liquidity_stress"], "halt_flag": False},
        model_name="default-regime",
        model_version=1,
    )

    assert active_decision["state"] == "active"
    assert active_decision["reasonCode"] == "allowed_regime"
    assert active_decision["targetWeightMultiplier"] == pytest.approx(1.0)
    assert blocked_decision["state"] == "inactive"
    assert blocked_decision["reasonCode"] == "blocked_regime"
    assert blocked_decision["targetWeightMultiplier"] == pytest.approx(0.0)


def test_regime_gate_decision_blocks_missing_backtest_snapshot() -> None:
    with pytest.raises(ValueError, match="regime snapshot is required"):
        _gate_decision(
            {"blockedRegimes": ["liquidity_stress"]},
            None,
            model_name="default-regime",
            model_version=1,
        )


def test_regime_gate_decision_empty_block_list_stays_active_without_snapshot() -> None:
    decision = _gate_decision(
        {"blockedRegimes": []},
        None,
        model_name="default-regime",
        model_version=1,
    )

    assert decision["state"] == "active"
    assert decision["reasonCode"] == "allowed_regime"
    assert decision["targetWeightMultiplier"] == pytest.approx(1.0)


def test_strategy_regime_playbook_combines_active_gate_allocations() -> None:
    strategy_config = StrategyConfig.model_validate(
        {
            "universeConfigName": "large-cap-quality",
            "rankingSchemaName": "quality",
            "regimeSource": {"modelName": "default-regime", "modelVersion": 1},
            "regimeGates": {
                "macro": {
                    "when": {"requiredRegimes": ["macro_alignment"]},
                    "allocations": [
                        {
                            "strategyRef": {"name": "quality-reversion", "version": 4},
                            "weight": 2,
                        }
                    ],
                },
                "stress": {
                    "when": {"requiredRegimes": ["liquidity_stress"]},
                    "allocations": [
                        {
                            "strategyRef": {"name": "cash-defense", "version": 1},
                            "weight": 1,
                        }
                    ],
                },
                "trend": {
                    "when": {"requiredRegimes": ["trending_up"]},
                    "allocations": [
                        {
                            "strategyRef": {"name": "trend-follow", "version": 2},
                            "weight": 1,
                        },
                        {
                            "strategyRef": {"name": "quality-reversion", "version": 4},
                            "weight": 1,
                        },
                    ],
                },
            },
            "exits": [],
        }
    )

    decision = _strategy_regime_playbook_decision(
        strategy_config,
        {"active_regimes": ["trending_up", "macro_alignment"], "halt_flag": False},
        model_name="default-regime",
        model_version=1,
    )

    assert decision["state"] == "active"
    assert decision["reasonCode"] == "active_strategy_regime_gate"
    allocations = {row["strategyName"]: row for row in decision["allocations"]}
    assert allocations["quality-reversion"]["rawWeight"] == pytest.approx(3.0)
    assert allocations["quality-reversion"]["normalizedWeight"] == pytest.approx(0.75)
    assert allocations["trend-follow"]["rawWeight"] == pytest.approx(1.0)
    assert allocations["trend-follow"]["normalizedWeight"] == pytest.approx(0.25)
    assert {gate["gateName"]: gate["state"] for gate in decision["gates"]} == {
        "macro": "active",
        "stress": "inactive",
        "trend": "active",
    }


def test_strategy_regime_playbook_targets_zero_when_no_gate_is_active() -> None:
    strategy_config = StrategyConfig.model_validate(
        {
            "universeConfigName": "large-cap-quality",
            "rankingSchemaName": "quality",
            "regimeSource": {"modelName": "default-regime", "modelVersion": 1},
            "regimeGates": {
                "macro": {
                    "when": {"requiredRegimes": ["macro_alignment"]},
                    "allocations": [
                        {
                            "strategyRef": {"name": "quality-reversion", "version": 4},
                            "weight": 1,
                        }
                    ],
                }
            },
            "exits": [],
        }
    )

    decision = _strategy_regime_playbook_decision(
        strategy_config,
        {"active_regimes": ["trending_up"], "halt_flag": False},
        model_name="default-regime",
        model_version=1,
    )

    assert decision["state"] == "inactive"
    assert decision["reasonCode"] == "no_active_strategy_regime_gate"
    assert decision["targetWeightMultiplier"] == pytest.approx(0.0)
    assert decision["allocations"] == []
    assert decision["gates"][0]["reasonCode"] == "missing_required_regime"
    assert _playbook_should_target_zero(decision) is True


def test_strategy_config_rejects_legacy_default_regime_policy() -> None:
    with pytest.raises(ValidationError, match="observe_only"):
        StrategyConfig.model_validate(
            {
                "universeConfigName": "large-cap-quality",
                "rebalance": "weekly",
                "longOnly": True,
                "topN": 2,
                "lookbackWindow": 20,
                "holdingPeriod": 5,
                "costModel": "default",
                "rankingSchemaName": "quality",
                "intrabarConflictPolicy": "stop_first",
                "regimePolicy": {
                    "modelName": "default-regime",
                    "targetGrossExposureByRegime": {
                        "trending_up": 1.0,
                        "trending_down": 0.5,
                        "mean_reverting": 0.75,
                        "low_volatility": 1.0,
                        "high_volatility": 0.0,
                        "liquidity_stress": 0.0,
                        "macro_alignment": 1.0,
                        "unclassified": 0.0,
                    },
                    "blockOnTransition": True,
                    "blockOnUnclassified": True,
                    "honorHaltFlag": True,
                },
                "exits": [],
            }
        )


def test_snapshot_symbol_index_reuses_preindexed_rows() -> None:
    snapshot = pd.DataFrame(
        {
            "symbol": ["MSFT", "AAPL", "AAPL"],
            "market_data__close": [10.0, 20.0, 21.0],
        }
    )

    index = _build_snapshot_symbol_index(snapshot)

    assert sorted(index) == ["AAPL", "MSFT"]
    assert _market_row(index, "AAPL")["market_data__close"] == 20.0
    assert _market_row(index, "NVDA") is None


def test_snapshot_for_timestamp_matches_preindexed_session_cache() -> None:
    ts = datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc)
    intraday_frames = {
        "market_data": pd.DataFrame(
            {
                "as_of": [ts, ts, datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc)],
                "symbol": ["AAPL", "MSFT", "AAPL"],
                "market_data__close": [100.0, 200.0, 101.0],
            }
        ),
        "signals": pd.DataFrame(
            {
                "as_of": [ts],
                "symbol": ["AAPL"],
                "signals__momentum": [1.5],
            }
        ),
    }
    slow_frames = {
        "fundamentals": pd.DataFrame(
            {
                "as_of": [datetime(2026, 3, 2, tzinfo=timezone.utc), datetime(2026, 3, 2, tzinfo=timezone.utc)],
                "symbol": ["AAPL", "MSFT"],
                "fundamentals__pe": [20.0, 25.0],
            }
        )
    }

    baseline = _snapshot_for_timestamp(ts, intraday_frames=intraday_frames, slow_frames=slow_frames)
    optimized = _snapshot_for_timestamp(
        ts,
        intraday_frames_by_ts=_build_intraday_frames_by_timestamp(intraday_frames),
        prepared_slow_frames=_prepare_slow_snapshot_frames(slow_frames),
    )

    baseline = baseline.sort_values("symbol").reset_index(drop=True)
    optimized = optimized.sort_values("symbol").reset_index(drop=True)
    pd.testing.assert_frame_equal(optimized, baseline)


def test_maybe_update_heartbeat_throttles_until_interval_elapses(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    moments = iter([0.0, 10.0, 75.0])

    class _FakeRepo:
        def update_heartbeat(self, run_id: str) -> None:
            calls.append(run_id)

    monkeypatch.setattr("core.backtest_runtime.monotonic_time.monotonic", lambda: next(moments))

    state = {"interval_seconds": 60.0, "last_heartbeat_at": None}

    assert _maybe_update_heartbeat(_FakeRepo(), run_id="run-123", state=state, phase="start", force=False) is True
    assert _maybe_update_heartbeat(_FakeRepo(), run_id="run-123", state=state, phase="loop", force=False) is False
    assert _maybe_update_heartbeat(_FakeRepo(), run_id="run-123", state=state, phase="loop", force=False) is True
    assert calls == ["run-123", "run-123"]


def test_apply_rebalance_target_preserves_existing_position_state() -> None:
    original = PositionState(
        symbol="AAPL",
        entry_date=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        entry_price=100.0,
        quantity=10.0,
        bars_held=7,
        highest_since_entry=125.0,
        lowest_since_entry=94.0,
    )

    resized = _apply_rebalance_target(
        original,
        symbol="AAPL",
        entry_date=datetime(2026, 3, 3, 15, 0, tzinfo=timezone.utc),
        entry_price=110.0,
        target_quantity=15.0,
    )

    assert resized is not None
    assert resized.quantity == 15.0
    assert resized.entry_date == original.entry_date
    assert resized.entry_price == original.entry_price
    assert resized.bars_held == original.bars_held
    assert resized.highest_since_entry == original.highest_since_entry
    assert resized.lowest_since_entry == original.lowest_since_entry


def test_cadence_aware_metrics_scale_from_intraday_bar_size() -> None:
    periods_per_year = _periods_per_year_from_bar_size("5m")
    window_periods = _rolling_window_periods(periods_per_year=periods_per_year)
    timeseries = pd.DataFrame(
        {
            "date": [
                "2026-03-03T14:30:00Z",
                "2026-03-03T14:35:00Z",
            ],
            "portfolio_value": [100.0, 100.0003000002],
            "drawdown": [0.0, 0.0],
            "period_return": [0.000001, 0.000002],
            "daily_return": [0.000001, 0.000002],
            "cumulative_return": [0.000001, 0.000003000002],
            "cash": [0.0, 0.0],
            "gross_exposure": [1.0, 1.0],
            "net_exposure": [1.0, 1.0],
            "turnover": [0.0, 0.0],
            "commission": [0.0, 0.0],
            "slippage_cost": [0.0, 0.0],
            "trade_count": [0, 0],
        }
    )
    trades = pd.DataFrame(
        columns=[
            "execution_date",
            "symbol",
            "quantity",
            "price",
            "notional",
            "commission",
            "slippage_cost",
            "cash_after",
        ]
    )

    summary = _compute_summary(
        timeseries,
        trades,
        pd.DataFrame(columns=["realized_pnl", "realized_return"]),
        run_id="run-123",
        run_name="intraday-test",
        periods_per_year=periods_per_year,
    )
    rolling = _compute_rolling_metrics(
        timeseries,
        periods_per_year=periods_per_year,
        window_periods=2,
    )

    assert periods_per_year == pytest.approx(19656.0)
    assert window_periods == 4914
    assert summary["annualized_return"] == pytest.approx(((1.000003000002) ** (periods_per_year / 2.0)) - 1.0)
    assert summary["annualized_volatility"] == pytest.approx(
        pd.Series([0.000001, 0.000002]).std(ddof=0) * (periods_per_year ** 0.5)
    )
    assert rolling["window_days"].tolist() == [63, 63]
    assert rolling["window_periods"].tolist() == [2, 2]
    assert rolling["rolling_return"].iloc[-1] == pytest.approx((1.000001 * 1.000002) - 1.0)


def test_compute_summary_reports_cost_drag_and_closed_position_stats() -> None:
    timeseries = pd.DataFrame(
        {
            "date": [
                "2026-03-03T14:30:00Z",
                "2026-03-03T14:35:00Z",
                "2026-03-03T14:40:00Z",
            ],
            "portfolio_value": [100000.0, 102000.0, 101000.0],
            "gross_portfolio_value": [100000.0, 102500.0, 101500.0],
            "drawdown": [0.0, 0.0, -0.009803921568627416],
            "period_return": [0.0, 0.02, -0.009803921568627416],
            "daily_return": [0.0, 0.02, -0.009803921568627416],
            "cumulative_return": [0.0, 0.02, 0.01],
            "cash": [100000.0, 2000.0, 101000.0],
            "gross_exposure": [0.0, 0.98, 0.0],
            "net_exposure": [0.0, 0.94, 0.0],
            "turnover": [0.0, 0.98, 0.99],
            "commission": [0.0, 20.0, 5.0],
            "slippage_cost": [0.0, 8.0, 2.0],
            "trade_count": [0, 1, 1],
        }
    )
    trades = pd.DataFrame(
        {
            "commission": [20.0, 5.0],
            "slippage_cost": [8.0, 2.0],
        }
    )
    closed_positions = pd.DataFrame(
        {
            "realized_pnl": [200.0, -100.0],
            "realized_return": [0.05, -0.02],
        }
    )

    summary = _compute_summary(
        timeseries,
        trades,
        closed_positions,
        run_id="run-123",
        run_name="cost-drag-test",
        periods_per_year=252.0,
        initial_cash_override=100000.0,
    )

    assert summary["total_return"] == pytest.approx(0.01)
    assert summary["gross_total_return"] == pytest.approx(0.015)
    assert summary["total_commission"] == pytest.approx(25.0)
    assert summary["total_slippage_cost"] == pytest.approx(10.0)
    assert summary["total_transaction_cost"] == pytest.approx(35.0)
    assert summary["cost_drag_bps"] == pytest.approx(50.0)
    assert summary["avg_gross_exposure"] == pytest.approx((0.0 + 0.98 + 0.0) / 3.0)
    assert summary["avg_net_exposure"] == pytest.approx((0.0 + 0.94 + 0.0) / 3.0)
    assert summary["closed_positions"] == 2
    assert summary["winning_positions"] == 1
    assert summary["losing_positions"] == 1
    assert summary["hit_rate"] == pytest.approx(0.5)
    assert summary["avg_win_pnl"] == pytest.approx(200.0)
    assert summary["avg_loss_pnl"] == pytest.approx(-100.0)
    assert summary["payoff_ratio"] == pytest.approx(2.0)
    assert summary["profit_factor"] == pytest.approx(2.0)
    assert summary["expectancy_pnl"] == pytest.approx(50.0)
    assert summary["expectancy_return"] == pytest.approx(0.015)
    assert summary["sortino_ratio"] > 0.0
    assert summary["calmar_ratio"] > 0.0


def test_compute_summary_handles_empty_and_single_row_inputs() -> None:
    empty_summary = _compute_summary(
        pd.DataFrame(),
        pd.DataFrame(),
        pd.DataFrame(),
        run_id="run-empty",
        run_name=None,
        periods_per_year=252.0,
    )
    single_row_timeseries = pd.DataFrame(
        {
            "date": ["2026-03-03T14:30:00Z"],
            "portfolio_value": [100000.0],
            "gross_portfolio_value": [100100.0],
            "drawdown": [0.0],
            "period_return": [0.0],
            "daily_return": [0.0],
            "cumulative_return": [0.0],
            "cash": [40000.0],
            "gross_exposure": [1.2],
            "net_exposure": [0.6],
            "turnover": [0.0],
            "commission": [0.0],
            "slippage_cost": [0.0],
            "trade_count": [0],
        }
    )
    single_row_summary = _compute_summary(
        single_row_timeseries,
        pd.DataFrame(columns=["commission", "slippage_cost"]),
        pd.DataFrame(columns=["realized_pnl", "realized_return"]),
        run_id="run-single",
        run_name="single-row",
        periods_per_year=252.0,
        initial_cash_override=100000.0,
    )
    rolling = _compute_rolling_metrics(single_row_timeseries, periods_per_year=252.0, window_periods=1)

    assert empty_summary["final_equity"] == 0.0
    assert empty_summary["gross_total_return"] == 0.0
    assert single_row_summary["annualized_volatility"] == 0.0
    assert single_row_summary["sharpe_ratio"] == 0.0
    assert single_row_summary["gross_total_return"] == pytest.approx(0.001)
    assert single_row_summary["avg_net_exposure"] == pytest.approx(0.6)
    assert rolling["gross_exposure_avg"].iloc[0] == pytest.approx(1.2)
    assert rolling["net_exposure_avg"].iloc[0] == pytest.approx(0.6)


def test_compute_benchmark_attribution_returns_contract_payload_for_aligned_data() -> None:
    timeseries = pd.DataFrame(
        {
            "date": [
                "2026-03-03T14:30:00+00:00",
                "2026-03-03T14:35:00+00:00",
                "2026-03-03T14:40:00+00:00",
            ],
        }
    )
    summary = {"total_return": 0.12, "annualized_return": 0.24}
    closes = {
        datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc): 100.0,
        datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc): 103.0,
        datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc): 110.0,
    }
    events: list[dict[str, object]] = []

    attribution = _compute_benchmark_attribution(
        timeseries,
        summary,
        run_id="run-123",
        benchmark_symbol=" spy ",
        benchmark_close_by_timestamp=closes,
        periods_per_year=252.0,
        data_quality_event_rows=events,
        fallback_start_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        fallback_end_ts=datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
    )

    assert events == []
    assert attribution is not None
    assert attribution["benchmarkSymbol"] == "SPY"
    assert attribution["attributionMethod"] == "simple_total_return"
    assert attribution["dataQualityStatus"] == "complete"
    assert attribution["strategyTotalReturn"] == pytest.approx(0.12)
    assert attribution["benchmarkTotalReturn"] == pytest.approx(0.10)
    assert attribution["excessTotalReturn"] == pytest.approx(0.02)
    assert attribution["observationCount"] == 3
    assert attribution["excessAnnualizedReturn"] == pytest.approx(
        0.24 - (((1.10) ** (252.0 / 3.0)) - 1.0)
    )


def test_compute_benchmark_attribution_warns_and_returns_null_for_missing_data() -> None:
    timeseries = pd.DataFrame(
        {
            "date": [
                "2026-03-03T14:30:00+00:00",
                "2026-03-03T14:35:00+00:00",
                "2026-03-03T14:40:00+00:00",
            ],
        }
    )
    events: list[dict[str, object]] = []

    attribution = _compute_benchmark_attribution(
        timeseries,
        {"total_return": 0.12, "annualized_return": 0.24},
        run_id="run-123",
        benchmark_symbol="SPY",
        benchmark_close_by_timestamp={
            datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc): 100.0,
            datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc): 110.0,
        },
        periods_per_year=252.0,
        data_quality_event_rows=events,
        fallback_start_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        fallback_end_ts=datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
    )

    assert attribution is None
    assert events[0]["severity"] == "warning"
    assert events[0]["reason_code"] == "benchmark_attribution_insufficient_data"
    assert events[0]["action"] == "benchmark_attribution_null"
    assert events[0]["details"]["benchmarkSymbol"] == "SPY"
    assert events[0]["details"]["requiredObservationCount"] == 3
    assert events[0]["details"]["observedObservationCount"] == 2


def test_compute_benchmark_attribution_warns_and_returns_null_for_duplicate_data() -> None:
    duplicate_ts = datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc)
    events: list[dict[str, object]] = []

    attribution = _compute_benchmark_attribution(
        pd.DataFrame(
            {
                "date": [
                    "2026-03-03T14:30:00+00:00",
                    "2026-03-03T14:35:00+00:00",
                    "2026-03-03T14:40:00+00:00",
                ],
            }
        ),
        {"total_return": 0.12, "annualized_return": 0.24},
        run_id="run-123",
        benchmark_symbol="SPY",
        benchmark_close_by_timestamp={
            datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc): 100.0,
            datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc): 110.0,
        },
        benchmark_duplicate_timestamps={duplicate_ts},
        periods_per_year=252.0,
        data_quality_event_rows=events,
        fallback_start_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        fallback_end_ts=datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
    )

    assert attribution is None
    assert events[0]["details"]["duplicateObservationCount"] == 1
    assert events[0]["details"]["duplicateObservationTimestamps"] == [duplicate_ts.isoformat()]


def test_load_benchmark_close_by_timestamp_drops_duplicate_timestamps(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCursor:
        def __enter__(self) -> "_FakeCursor":
            return self

        def __exit__(self, exc_type, exc, tb) -> None:
            return None

        def execute(self, sql: str, params: list[object]) -> None:
            self.sql = sql
            self.params = params

        def fetchall(self) -> list[tuple[datetime, float]]:
            return [
                (datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc), 100.0),
                (datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc), 103.0),
                (datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc), 104.0),
                (datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc), 110.0),
            ]

    class _FakeConnection:
        def __init__(self) -> None:
            self.cursor_instance = _FakeCursor()

        def __enter__(self) -> "_FakeConnection":
            return self

        def __exit__(self, exc_type, exc, tb) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return self.cursor_instance

    monkeypatch.setattr("core.backtest_runtime.connect", lambda _dsn: _FakeConnection())
    spec = universe_service.UniverseTableSpec(
        name="market_data",
        as_of_column="as_of_ts",
        as_of_kind="intraday",
        columns={
            "as_of_ts": universe_service.UniverseColumnSpec("as_of_ts", "timestamp with time zone", "datetime", []),
            "symbol": universe_service.UniverseColumnSpec("symbol", "text", "string", []),
            "close": universe_service.UniverseColumnSpec("close", "double precision", "number", []),
            "bar_size": universe_service.UniverseColumnSpec("bar_size", "text", "string", []),
        },
    )

    closes, duplicates = _load_benchmark_close_by_timestamp(
        "postgresql://test",
        table_spec=spec,
        benchmark_symbol="SPY",
        start_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        end_ts=datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
        bar_size="5m",
    )

    duplicate_ts = datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc)
    assert duplicate_ts not in closes
    assert duplicates == {duplicate_ts}
    assert closes == {
        datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc): 100.0,
        datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc): 110.0,
    }


def test_compute_benchmark_attribution_skips_without_requested_benchmark() -> None:
    events: list[dict[str, object]] = []

    attribution = _compute_benchmark_attribution(
        pd.DataFrame({"date": ["2026-03-03T14:30:00+00:00", "2026-03-03T14:35:00+00:00"]}),
        {"total_return": 0.12, "annualized_return": 0.24},
        run_id="run-123",
        benchmark_symbol=None,
        benchmark_close_by_timestamp={},
        periods_per_year=252.0,
        data_quality_event_rows=events,
        fallback_start_ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        fallback_end_ts=datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
    )

    assert attribution is None
    assert events == []


def test_apply_trade_to_position_tracks_partial_reductions_until_flat() -> None:
    opened, closed_position = _apply_trade_to_position(
        None,
        symbol="AAPL",
        ts=datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        quantity_delta=10.0,
        trade_price=100.0,
        commission=1.0,
        slippage=0.5,
        position_id="pos-1",
    )
    assert opened is not None
    assert closed_position is None
    assert opened.position_id == "pos-1"
    assert opened.average_cost == pytest.approx(100.0)

    resized, closed_position = _apply_trade_to_position(
        opened,
        symbol="AAPL",
        ts=datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        quantity_delta=5.0,
        trade_price=110.0,
        commission=1.0,
        slippage=0.0,
    )
    assert resized is not None
    assert closed_position is None
    assert resized.quantity == pytest.approx(15.0)
    assert resized.average_cost == pytest.approx((10.0 * 100.0 + 5.0 * 110.0) / 15.0)
    assert resized.resize_count == 1

    reduced, closed_position = _apply_trade_to_position(
        resized,
        symbol="AAPL",
        ts=datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
        quantity_delta=-6.0,
        trade_price=120.0,
        commission=0.5,
        slippage=0.0,
    )
    assert reduced is not None
    assert closed_position is None
    assert reduced.quantity == pytest.approx(9.0)
    assert reduced.resize_count == 2

    flattened, closed_position = _apply_trade_to_position(
        reduced,
        symbol="AAPL",
        ts=datetime(2026, 3, 3, 14, 45, tzinfo=timezone.utc),
        quantity_delta=-9.0,
        trade_price=115.0,
        commission=0.5,
        slippage=0.0,
        exit_reason="rebalance_exit",
    )
    assert flattened is None
    assert closed_position is not None
    assert closed_position["position_id"] == "pos-1"
    assert closed_position["resize_count"] == 2
    assert closed_position["exit_reason"] == "rebalance_exit"
    assert closed_position["realized_pnl"] > 0.0
    assert closed_position["realized_return"] > 0.0


def test_execute_backtest_run_publishes_full_results_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    schedule = [
        datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
    ]
    run_state = {
        "run_id": "run-123",
        "status": "queued",
        "start_ts": schedule[0],
        "end_ts": schedule[-1],
        "bar_size": "5m",
        "strategy_name": "mom-spy-res",
        "strategy_version": 3,
        "run_name": "Publish path",
        "regime_model_name": None,
        "regime_model_version": None,
    }
    captured: dict[str, object] = {}
    heartbeats: list[str] = []

    class _FakeRepo:
        def __init__(self, _dsn: str) -> None:
            self._state = run_state

        def get_run(self, run_id: str):  # type: ignore[no-untyped-def]
            if run_id != self._state["run_id"]:
                return None
            return dict(self._state)

        def start_run(self, run_id: str, execution_name: str | None = None) -> None:
            assert run_id == self._state["run_id"]
            self._state["status"] = "running"
            self._state["execution_name"] = execution_name

        def update_heartbeat(self, run_id: str) -> None:
            heartbeats.append(run_id)

        def complete_run(self, run_id: str, summary: dict[str, object]) -> None:
            assert run_id == self._state["run_id"]
            captured["completed_summary"] = dict(summary)
            self._state["status"] = "completed"
            raise RuntimeError("completion response lost after server commit")

    def _definition() -> ResolvedBacktestDefinition:
        base = _sample_definition()
        return ResolvedBacktestDefinition(
            **(
                base.__dict__
                | {
                    "strategy_config_raw": {
                        **base.strategy_config_raw,
                        "initialCash": 100000.0,
                        "costs": {"commissionBps": 10.0, "slippageBps": 5.0},
                    }
                }
            )
        )

    def _snapshot_for_ts(current_ts: datetime, **_: object) -> pd.DataFrame:
        prices = {
            schedule[0]: {"open": 100.0, "high": 100.0, "low": 100.0, "close": 100.0},
            schedule[1]: {"open": 100.0, "high": 101.0, "low": 99.5, "close": 101.0},
            schedule[2]: {"open": 102.0, "high": 102.5, "low": 101.5, "close": 102.0},
        }[current_ts]
        return pd.DataFrame(
            [
                {
                    "symbol": "AAPL",
                    "market_data__open": prices["open"],
                    "market_data__high": prices["high"],
                    "market_data__low": prices["low"],
                    "market_data__close": prices["close"],
                }
            ]
        )

    def _ranking_for_ts(
        _snapshot: pd.DataFrame,
        *,
        definition: ResolvedBacktestDefinition,
        rebalance_ts: datetime,
        target_weight_multiplier: float = 1.0,
    ) -> pd.DataFrame:
        assert definition.strategy_name == "mom-spy-res"
        assert target_weight_multiplier == pytest.approx(1.0)
        if rebalance_ts == schedule[0]:
            rows = [
                {
                    "rebalance_ts": rebalance_ts.isoformat(),
                    "ordinal": 1,
                    "symbol": "AAPL",
                    "score": 1.0,
                    "selected": True,
                    "target_weight": 1.0,
                }
            ]
        else:
            rows = [
                {
                    "rebalance_ts": rebalance_ts.isoformat(),
                    "ordinal": 1,
                    "symbol": "AAPL",
                    "score": 0.2,
                    "selected": False,
                    "target_weight": 0.0,
                }
            ]
        return pd.DataFrame(rows)

    def _capture_persist(
        dsn: str,
        *,
        run_id: str,
        summary: dict[str, object],
        timeseries_rows,
        rolling_metric_rows,
        trade_rows,
        closed_position_rows,
        selection_trace_rows,
        regime_trace_rows,
        policy_event_rows,
        data_quality_event_rows,
        results_schema_version: int,
    ) -> None:
        captured["dsn"] = dsn
        captured["run_id"] = run_id
        captured["summary"] = dict(summary)
        captured["timeseries_rows"] = list(timeseries_rows)
        captured["rolling_metric_rows"] = list(rolling_metric_rows)
        captured["trade_rows"] = list(trade_rows)
        captured["closed_position_rows"] = list(closed_position_rows)
        captured["selection_trace_rows"] = list(selection_trace_rows)
        captured["regime_trace_rows"] = list(regime_trace_rows)
        captured["policy_event_rows"] = list(policy_event_rows)
        captured["data_quality_event_rows"] = list(data_quality_event_rows)
        captured["results_schema_version"] = results_schema_version

    monkeypatch.setattr("core.backtest_runtime.BacktestRepository", _FakeRepo)
    monkeypatch.setattr("core.backtest_runtime.resolve_backtest_definition", lambda *args, **kwargs: _definition())
    monkeypatch.setattr("core.backtest_runtime.validate_backtest_submission", lambda *args, **kwargs: schedule)
    monkeypatch.setattr("core.backtest_runtime._load_regime_schedule_map", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._required_columns", lambda definition: {})
    monkeypatch.setattr("core.backtest_runtime._load_intraday_session_frames", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._load_slow_frames", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._snapshot_for_timestamp", _snapshot_for_ts)
    monkeypatch.setattr("core.backtest_runtime._score_snapshot", _ranking_for_ts)
    monkeypatch.setattr(universe_service, "_load_gold_table_specs", lambda _dsn: {})
    monkeypatch.setattr("core.backtest_runtime.persist_backtest_results", _capture_persist)

    result = execute_backtest_run("postgresql://test", run_id="run-123")

    summary = result["summary"]
    assert summary["gross_total_return"] > 0.0
    assert summary["total_transaction_cost"] > 0.0
    assert summary["cost_drag_bps"] > 0.0
    assert summary["closed_positions"] == 0
    assert captured["summary"] == captured["completed_summary"]
    assert captured["results_schema_version"] == BACKTEST_RESULTS_SCHEMA_VERSION
    assert captured["results_schema_version"] == BACKTEST_RESULTS_SCHEMA_VERSION
    assert len(captured["timeseries_rows"]) == 2
    assert len(captured["rolling_metric_rows"]) == 2
    assert len(captured["trade_rows"]) == 1
    assert captured["closed_position_rows"] == []
    assert len(captured["selection_trace_rows"]) == 1
    assert len(captured["regime_trace_rows"]) == 3
    assert captured["summary"]["research_integrity_status"] == "strict_passed"
    assert captured["summary"]["execution_model"] == "simple_bps"
    assert captured["summary"]["execution_model_quality"] == "not_tca_grade"
    assert captured["summary"]["approval_readiness"] == "research_only"
    assert captured["summary"]["data_quality_event_count"] == 0
    assert captured["summary"]["policy_event_count"] == 1
    assert captured["summary"]["requested_residual_cash_weight"] == pytest.approx(0.0)
    assert captured["summary"]["executed_residual_cash_weight"] == pytest.approx(0.0014977533699351842)
    assert len(captured["policy_event_rows"]) == 1
    assert captured["data_quality_event_rows"] == []
    first_trade = captured["trade_rows"][0]
    assert first_trade["trade_role"] == "entry"
    assert first_trade["requested_target_weight"] == pytest.approx(1.0)
    assert first_trade["executed_target_weight"] == pytest.approx(0.9985022466300648)
    assert captured["policy_event_rows"][0]["reason_code"] == "cost_reserve_applied"
    assert captured["policy_event_rows"][0]["action"] == "reserve_cash"
    assert heartbeats


def test_execute_backtest_run_delays_trade_execution_by_configured_bars(monkeypatch: pytest.MonkeyPatch) -> None:
    schedule = [
        datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
    ]
    run_state = {
        "run_id": "run-123",
        "status": "queued",
        "start_ts": schedule[0],
        "end_ts": schedule[-1],
        "bar_size": "5m",
        "strategy_name": "mom-spy-res",
        "strategy_version": 3,
        "run_name": "Trade delay",
        "regime_model_name": None,
        "regime_model_version": None,
    }
    captured: dict[str, object] = {}

    class _FakeRepo:
        def __init__(self, _dsn: str) -> None:
            self._state = run_state

        def get_run(self, run_id: str):  # type: ignore[no-untyped-def]
            return dict(self._state) if run_id == self._state["run_id"] else None

        def start_run(self, run_id: str, execution_name: str | None = None) -> None:
            assert run_id == self._state["run_id"]
            self._state["status"] = "running"
            self._state["execution_name"] = execution_name

        def update_heartbeat(self, _run_id: str) -> None:
            return None

        def complete_run(self, run_id: str, summary: dict[str, object]) -> None:
            assert run_id == self._state["run_id"]
            captured["summary"] = dict(summary)

    def _definition() -> ResolvedBacktestDefinition:
        return _definition_with_rebalance_policy(
            {"frequency": "every_bar", "tradeDelayBars": 1},
            rebalance="every_bar",
        )

    def _snapshot_for_ts(current_ts: datetime, **_: object) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {
                    "symbol": "AAPL",
                    "market_data__open": 100.0,
                    "market_data__high": 100.0,
                    "market_data__low": 100.0,
                    "market_data__close": 100.0,
                }
            ]
        )

    def _ranking_for_ts(
        _snapshot: pd.DataFrame,
        *,
        definition: ResolvedBacktestDefinition,
        rebalance_ts: datetime,
        target_weight_multiplier: float = 1.0,
    ) -> pd.DataFrame:
        assert definition.strategy_name == "mom-spy-res"
        assert target_weight_multiplier == pytest.approx(1.0)
        return pd.DataFrame(
            [
                {
                    "rebalance_ts": rebalance_ts.isoformat(),
                    "ordinal": 1,
                    "symbol": "AAPL",
                    "score": 1.0,
                    "selected": True,
                    "target_weight": 1.0,
                }
            ]
        )

    def _capture_persist(
        dsn: str,
        *,
        run_id: str,
        summary: dict[str, object],
        timeseries_rows,
        rolling_metric_rows,
        trade_rows,
        closed_position_rows,
        selection_trace_rows,
        regime_trace_rows,
        policy_event_rows,
        data_quality_event_rows,
        results_schema_version: int,
    ) -> None:
        captured["dsn"] = dsn
        captured["run_id"] = run_id
        captured["summary"] = dict(summary)
        captured["timeseries_rows"] = list(timeseries_rows)
        captured["rolling_metric_rows"] = list(rolling_metric_rows)
        captured["trade_rows"] = list(trade_rows)
        captured["closed_position_rows"] = list(closed_position_rows)
        captured["selection_trace_rows"] = list(selection_trace_rows)
        captured["regime_trace_rows"] = list(regime_trace_rows)
        captured["policy_event_rows"] = list(policy_event_rows)
        captured["data_quality_event_rows"] = list(data_quality_event_rows)
        captured["results_schema_version"] = results_schema_version

    monkeypatch.setattr("core.backtest_runtime.BacktestRepository", _FakeRepo)
    monkeypatch.setattr("core.backtest_runtime.resolve_backtest_definition", lambda *args, **kwargs: _definition())
    monkeypatch.setattr("core.backtest_runtime.validate_backtest_submission", lambda *args, **kwargs: schedule)
    monkeypatch.setattr("core.backtest_runtime._load_regime_schedule_map", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._required_columns", lambda definition: {})
    monkeypatch.setattr("core.backtest_runtime._load_intraday_session_frames", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._load_slow_frames", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._snapshot_for_timestamp", _snapshot_for_ts)
    monkeypatch.setattr("core.backtest_runtime._score_snapshot", _ranking_for_ts)
    monkeypatch.setattr(universe_service, "_load_gold_table_specs", lambda _dsn: {})
    monkeypatch.setattr("core.backtest_runtime.persist_backtest_results", _capture_persist)

    execute_backtest_run("postgresql://test", run_id="run-123")

    assert len(captured["trade_rows"]) == 1
    assert captured["trade_rows"][0]["execution_date"] == schedule[2].isoformat()
    assert any(row["reason_code"] == "trade_delay_pending" for row in captured["policy_event_rows"])


def test_execute_backtest_run_skips_rebalance_when_drift_threshold_is_not_met(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schedule = [
        datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
    ]
    run_state = {
        "run_id": "run-123",
        "status": "queued",
        "start_ts": schedule[0],
        "end_ts": schedule[-1],
        "bar_size": "5m",
        "strategy_name": "mom-spy-res",
        "strategy_version": 3,
        "run_name": "Drift threshold",
        "regime_model_name": None,
        "regime_model_version": None,
    }
    captured: dict[str, object] = {}

    class _FakeRepo:
        def __init__(self, _dsn: str) -> None:
            self._state = run_state

        def get_run(self, run_id: str):  # type: ignore[no-untyped-def]
            return dict(self._state) if run_id == self._state["run_id"] else None

        def start_run(self, run_id: str, execution_name: str | None = None) -> None:
            assert run_id == self._state["run_id"]
            self._state["status"] = "running"
            self._state["execution_name"] = execution_name

        def update_heartbeat(self, _run_id: str) -> None:
            return None

        def complete_run(self, run_id: str, summary: dict[str, object]) -> None:
            assert run_id == self._state["run_id"]
            captured["summary"] = dict(summary)

    def _definition() -> ResolvedBacktestDefinition:
        return _definition_with_rebalance_policy(
            {"frequency": "every_bar", "driftThresholdPct": 90.0},
            rebalance="every_bar",
        )

    def _snapshot_for_ts(current_ts: datetime, **_: object) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {
                    "symbol": "AAPL",
                    "market_data__open": 100.0,
                    "market_data__high": 100.0,
                    "market_data__low": 100.0,
                    "market_data__close": 100.0,
                }
            ]
        )

    def _ranking_for_ts(
        _snapshot: pd.DataFrame,
        *,
        definition: ResolvedBacktestDefinition,
        rebalance_ts: datetime,
        target_weight_multiplier: float = 1.0,
    ) -> pd.DataFrame:
        assert definition.strategy_name == "mom-spy-res"
        assert target_weight_multiplier == pytest.approx(1.0)
        if rebalance_ts == schedule[0]:
            return pd.DataFrame(
                [
                    {
                        "rebalance_ts": rebalance_ts.isoformat(),
                        "ordinal": 1,
                        "symbol": "AAPL",
                        "score": 1.0,
                        "selected": True,
                        "target_weight": 1.0,
                    }
                ]
            )
        return pd.DataFrame(
            [
                {
                    "rebalance_ts": rebalance_ts.isoformat(),
                    "ordinal": 1,
                    "symbol": "AAPL",
                    "score": 0.2,
                    "selected": True,
                    "target_weight": 0.2,
                }
            ]
        )

    def _capture_persist(
        dsn: str,
        *,
        run_id: str,
        summary: dict[str, object],
        timeseries_rows,
        rolling_metric_rows,
        trade_rows,
        closed_position_rows,
        selection_trace_rows,
        regime_trace_rows,
        policy_event_rows,
        data_quality_event_rows,
        results_schema_version: int,
    ) -> None:
        captured["dsn"] = dsn
        captured["run_id"] = run_id
        captured["summary"] = dict(summary)
        captured["timeseries_rows"] = list(timeseries_rows)
        captured["rolling_metric_rows"] = list(rolling_metric_rows)
        captured["trade_rows"] = list(trade_rows)
        captured["closed_position_rows"] = list(closed_position_rows)
        captured["selection_trace_rows"] = list(selection_trace_rows)
        captured["regime_trace_rows"] = list(regime_trace_rows)
        captured["policy_event_rows"] = list(policy_event_rows)
        captured["data_quality_event_rows"] = list(data_quality_event_rows)
        captured["results_schema_version"] = results_schema_version

    monkeypatch.setattr("core.backtest_runtime.BacktestRepository", _FakeRepo)
    monkeypatch.setattr("core.backtest_runtime.resolve_backtest_definition", lambda *args, **kwargs: _definition())
    monkeypatch.setattr("core.backtest_runtime.validate_backtest_submission", lambda *args, **kwargs: schedule)
    monkeypatch.setattr("core.backtest_runtime._load_regime_schedule_map", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._required_columns", lambda definition: {})
    monkeypatch.setattr("core.backtest_runtime._load_intraday_session_frames", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._load_slow_frames", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._snapshot_for_timestamp", _snapshot_for_ts)
    monkeypatch.setattr("core.backtest_runtime._score_snapshot", _ranking_for_ts)
    monkeypatch.setattr(universe_service, "_load_gold_table_specs", lambda _dsn: {})
    monkeypatch.setattr("core.backtest_runtime.persist_backtest_results", _capture_persist)

    execute_backtest_run("postgresql://test", run_id="run-123")

    assert len(captured["trade_rows"]) == 1
    assert captured["trade_rows"][0]["trade_role"] == "entry"
    assert captured["closed_position_rows"] == []
    assert any(row["reason_code"] == "drift_threshold_not_met" for row in captured["policy_event_rows"])


def test_execute_backtest_run_persists_min_trade_suppressed_policy_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schedule = [
        datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
    ]
    run_state = {
        "run_id": "run-123",
        "status": "queued",
        "start_ts": schedule[0],
        "end_ts": schedule[-1],
        "bar_size": "5m",
        "strategy_name": "mom-spy-res",
        "strategy_version": 3,
        "run_name": "Min trade suppressed",
        "regime_model_name": None,
        "regime_model_version": None,
    }
    captured: dict[str, object] = {}

    class _FakeRepo:
        def __init__(self, _dsn: str) -> None:
            self._state = run_state

        def get_run(self, run_id: str):  # type: ignore[no-untyped-def]
            return dict(self._state) if run_id == self._state["run_id"] else None

        def start_run(self, run_id: str, execution_name: str | None = None) -> None:
            assert run_id == self._state["run_id"]
            self._state["status"] = "running"
            self._state["execution_name"] = execution_name

        def update_heartbeat(self, _run_id: str) -> None:
            return None

        def complete_run(self, run_id: str, summary: dict[str, object]) -> None:
            assert run_id == self._state["run_id"]
            captured["summary"] = dict(summary)

    def _definition() -> ResolvedBacktestDefinition:
        base = _definition_with_rebalance_policy(
            {"frequency": "every_bar", "minTradeNotional": 500.0, "allowPartialRebalance": True},
            rebalance="every_bar",
        )
        strategy_config_raw = {
            **base.strategy_config_raw,
            "initialCash": 10_000.0,
            "costs": {"commissionBps": 0.0, "slippageBps": 0.0},
        }
        return ResolvedBacktestDefinition(
            **(
                base.__dict__
                | {
                    "strategy_config_raw": strategy_config_raw,
                }
            )
        )

    def _snapshot_for_ts(current_ts: datetime, **_: object) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {
                    "symbol": "AAPL",
                    "market_data__open": 100.0,
                    "market_data__high": 100.0,
                    "market_data__low": 100.0,
                    "market_data__close": 100.0,
                }
            ]
        )

    def _ranking_for_ts(
        _snapshot: pd.DataFrame,
        *,
        definition: ResolvedBacktestDefinition,
        rebalance_ts: datetime,
        target_weight_multiplier: float = 1.0,
    ) -> pd.DataFrame:
        assert definition.strategy_name == "mom-spy-res"
        assert target_weight_multiplier == pytest.approx(1.0)
        if rebalance_ts == schedule[0]:
            return pd.DataFrame(
                [
                    {
                        "rebalance_ts": rebalance_ts.isoformat(),
                        "ordinal": 1,
                        "symbol": "AAPL",
                        "score": 1.0,
                        "selected": True,
                        "target_weight": 0.04,
                    }
                ]
            )
        return pd.DataFrame(
            [
                {
                    "rebalance_ts": rebalance_ts.isoformat(),
                    "ordinal": 1,
                    "symbol": "AAPL",
                    "score": 0.0,
                    "selected": False,
                    "target_weight": 0.0,
                }
            ]
        )

    def _capture_persist(
        dsn: str,
        *,
        run_id: str,
        summary: dict[str, object],
        timeseries_rows,
        rolling_metric_rows,
        trade_rows,
        closed_position_rows,
        selection_trace_rows,
        regime_trace_rows,
        policy_event_rows,
        data_quality_event_rows,
        results_schema_version: int,
    ) -> None:
        captured["dsn"] = dsn
        captured["run_id"] = run_id
        captured["summary"] = dict(summary)
        captured["timeseries_rows"] = list(timeseries_rows)
        captured["rolling_metric_rows"] = list(rolling_metric_rows)
        captured["trade_rows"] = list(trade_rows)
        captured["closed_position_rows"] = list(closed_position_rows)
        captured["selection_trace_rows"] = list(selection_trace_rows)
        captured["regime_trace_rows"] = list(regime_trace_rows)
        captured["policy_event_rows"] = list(policy_event_rows)
        captured["data_quality_event_rows"] = list(data_quality_event_rows)
        captured["results_schema_version"] = results_schema_version

    monkeypatch.setattr("core.backtest_runtime.BacktestRepository", _FakeRepo)
    monkeypatch.setattr("core.backtest_runtime.resolve_backtest_definition", lambda *args, **kwargs: _definition())
    monkeypatch.setattr("core.backtest_runtime.validate_backtest_submission", lambda *args, **kwargs: schedule)
    monkeypatch.setattr("core.backtest_runtime._load_regime_schedule_map", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._required_columns", lambda definition: {})
    monkeypatch.setattr("core.backtest_runtime._load_intraday_session_frames", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._load_slow_frames", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._snapshot_for_timestamp", _snapshot_for_ts)
    monkeypatch.setattr("core.backtest_runtime._score_snapshot", _ranking_for_ts)
    monkeypatch.setattr(universe_service, "_load_gold_table_specs", lambda _dsn: {})
    monkeypatch.setattr("core.backtest_runtime.persist_backtest_results", _capture_persist)

    execute_backtest_run("postgresql://test", run_id="run-123")

    assert captured["trade_rows"] == []
    assert captured["closed_position_rows"] == []
    assert captured["summary"]["policy_event_count"] == len(captured["policy_event_rows"])
    assert captured["summary"]["requested_residual_cash_weight"] == pytest.approx(1.0)
    assert captured["summary"]["executed_residual_cash_weight"] == pytest.approx(1.0)
    assert any(row["reason_code"] == "min_trade_suppressed" for row in captured["policy_event_rows"])
    assert any(row["action"] == "suppress_trade" for row in captured["policy_event_rows"])


def test_execute_backtest_run_fails_strict_when_pending_symbol_lacks_execution_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schedule = [
        datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
    ]
    run_state = {
        "run_id": "run-123",
        "status": "queued",
        "start_ts": schedule[0],
        "end_ts": schedule[-1],
        "bar_size": "5m",
        "strategy_name": "mom-spy-res",
        "strategy_version": 3,
        "run_name": "Strict data gap",
        "regime_model_name": None,
        "regime_model_version": None,
    }
    completed = False

    class _FakeRepo:
        def __init__(self, _dsn: str) -> None:
            self._state = run_state

        def get_run(self, run_id: str):  # type: ignore[no-untyped-def]
            return dict(self._state) if run_id == self._state["run_id"] else None

        def start_run(self, run_id: str, execution_name: str | None = None) -> None:
            self._state["status"] = "running"

        def update_heartbeat(self, run_id: str) -> None:
            return None

        def complete_run(self, run_id: str, summary: dict[str, object]) -> None:
            nonlocal completed
            completed = True

    def _snapshot_for_ts(current_ts: datetime, **_: object) -> pd.DataFrame:
        if current_ts == schedule[0]:
            return pd.DataFrame(
                [
                    {
                        "symbol": "AAPL",
                        "market_data__open": 100.0,
                        "market_data__high": 100.0,
                        "market_data__low": 100.0,
                        "market_data__close": 100.0,
                    }
                ]
            )
        return pd.DataFrame(columns=["symbol", "market_data__open", "market_data__close"])

    def _ranking_for_ts(*args: object, **kwargs: object) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {
                    "rebalance_ts": schedule[0].isoformat(),
                    "ordinal": 1,
                    "symbol": "AAPL",
                    "score": 1.0,
                    "selected": True,
                    "target_weight": 0.5,
                }
            ]
        )

    monkeypatch.setattr("core.backtest_runtime.BacktestRepository", _FakeRepo)
    monkeypatch.setattr("core.backtest_runtime.resolve_backtest_definition", lambda *args, **kwargs: _sample_definition())
    monkeypatch.setattr("core.backtest_runtime.validate_backtest_submission", lambda *args, **kwargs: schedule)
    monkeypatch.setattr("core.backtest_runtime._load_regime_schedule_map", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._required_columns", lambda definition: {})
    monkeypatch.setattr("core.backtest_runtime._load_intraday_session_frames", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._load_slow_frames", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._snapshot_for_timestamp", _snapshot_for_ts)
    monkeypatch.setattr("core.backtest_runtime._score_snapshot", _ranking_for_ts)
    monkeypatch.setattr(universe_service, "_load_gold_table_specs", lambda _dsn: {})
    monkeypatch.setattr(
        "core.backtest_runtime.persist_backtest_results",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("result persistence should not run")),
    )

    with pytest.raises(BacktestDataQualityError) as exc:
        execute_backtest_run("postgresql://test", run_id="run-123")

    assert exc.value.event["reason_code"] == "pending_symbol_missing_execution_snapshot"
    assert exc.value.event["severity"] == "fatal"
    assert completed is False


def test_execute_backtest_run_fails_strict_when_held_symbol_lacks_market_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schedule = [
        datetime(2026, 3, 3, 14, 30, tzinfo=timezone.utc),
        datetime(2026, 3, 3, 14, 35, tzinfo=timezone.utc),
        datetime(2026, 3, 3, 14, 40, tzinfo=timezone.utc),
    ]
    run_state = {
        "run_id": "run-123",
        "status": "queued",
        "start_ts": schedule[0],
        "end_ts": schedule[-1],
        "bar_size": "5m",
        "strategy_name": "mom-spy-res",
        "strategy_version": 3,
        "run_name": "Strict held gap",
        "regime_model_name": None,
        "regime_model_version": None,
    }
    completed = False

    class _FakeRepo:
        def __init__(self, _dsn: str) -> None:
            self._state = run_state

        def get_run(self, run_id: str):  # type: ignore[no-untyped-def]
            return dict(self._state) if run_id == self._state["run_id"] else None

        def start_run(self, run_id: str, execution_name: str | None = None) -> None:
            self._state["status"] = "running"

        def update_heartbeat(self, run_id: str) -> None:
            return None

        def complete_run(self, run_id: str, summary: dict[str, object]) -> None:
            nonlocal completed
            completed = True

    def _snapshot_for_ts(current_ts: datetime, **_: object) -> pd.DataFrame:
        if current_ts == schedule[-1]:
            return pd.DataFrame(columns=["symbol", "market_data__open", "market_data__close"])
        return pd.DataFrame(
            [
                {
                    "symbol": "AAPL",
                    "market_data__open": 100.0,
                    "market_data__high": 101.0,
                    "market_data__low": 99.0,
                    "market_data__close": 100.5,
                }
            ]
        )

    def _ranking_for_ts(*args: object, **kwargs: object) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {
                    "rebalance_ts": schedule[0].isoformat(),
                    "ordinal": 1,
                    "symbol": "AAPL",
                    "score": 1.0,
                    "selected": True,
                    "target_weight": 0.5,
                }
            ]
        )

    monkeypatch.setattr("core.backtest_runtime.BacktestRepository", _FakeRepo)
    monkeypatch.setattr("core.backtest_runtime.resolve_backtest_definition", lambda *args, **kwargs: _sample_definition())
    monkeypatch.setattr("core.backtest_runtime.validate_backtest_submission", lambda *args, **kwargs: schedule)
    monkeypatch.setattr("core.backtest_runtime._load_regime_schedule_map", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._required_columns", lambda definition: {})
    monkeypatch.setattr("core.backtest_runtime._load_intraday_session_frames", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._load_slow_frames", lambda *args, **kwargs: {})
    monkeypatch.setattr("core.backtest_runtime._snapshot_for_timestamp", _snapshot_for_ts)
    monkeypatch.setattr("core.backtest_runtime._score_snapshot", _ranking_for_ts)
    monkeypatch.setattr(universe_service, "_load_gold_table_specs", lambda _dsn: {})
    monkeypatch.setattr(
        "core.backtest_runtime.persist_backtest_results",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("result persistence should not run")),
    )

    with pytest.raises(BacktestDataQualityError) as exc:
        execute_backtest_run("postgresql://test", run_id="run-123")

    assert exc.value.event["reason_code"] == "held_symbol_missing_open_snapshot"
    assert completed is False
