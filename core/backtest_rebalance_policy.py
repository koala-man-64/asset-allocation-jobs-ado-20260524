from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Mapping

if TYPE_CHECKING:
    from core.backtest_runtime import ResolvedBacktestDefinition

_FREQUENCY_ALIASES = {
    "": "monthly",
    "d": "daily",
    "1d": "daily",
    "day": "daily",
    "daily": "daily",
    "w": "weekly",
    "1w": "weekly",
    "1wk": "weekly",
    "week": "weekly",
    "weekly": "weekly",
    "mo": "monthly",
    "1mo": "monthly",
    "month": "monthly",
    "monthly": "monthly",
    "q": "quarterly",
    "1q": "quarterly",
    "quarter": "quarterly",
    "quarterly": "quarterly",
    "every_bar": "every_bar",
    "bar": "every_bar",
    "1bar": "every_bar",
    "every_n_bars": "every_n_bars",
    "every-n-bars": "every_n_bars",
    "n_bars": "every_n_bars",
    "manual": "manual",
}
_SUPPORTED_FREQUENCIES = {"every_bar", "daily", "weekly", "monthly", "quarterly", "every_n_bars"}


def normalize_rebalance_frequency(value: str | None) -> str:
    raw = str(value or "").strip().lower()
    if raw == "":
        return "monthly"
    return _FREQUENCY_ALIASES.get(raw, raw)


def _mapping(value: Any) -> Mapping[str, Any]:
    if isinstance(value, Mapping):
        return value
    return {}


def _explicit_value(mapping: Mapping[str, Any], key: str) -> Any | None:
    if key not in mapping:
        return None
    value = mapping.get(key)
    if value is None:
        return None
    if isinstance(value, str) and not value.strip():
        return None
    return value


def _policy_value(
    raw_policy: Mapping[str, Any],
    validated_policy: Any,
    key: str,
    *,
    default: Any = None,
) -> Any:
    raw_value = _explicit_value(raw_policy, key)
    if raw_value is not None:
        return raw_value
    validated_value = getattr(validated_policy, key, None) if validated_policy is not None else None
    if validated_value is not None:
        return validated_value
    return default


def _resolve_bps_pct_alias(
    raw_policy: Mapping[str, Any],
    validated_policy: Any,
    *,
    bps_key: str,
    pct_key: str,
) -> float | None:
    raw_bps = _explicit_value(raw_policy, bps_key)
    raw_pct = _explicit_value(raw_policy, pct_key)
    if raw_bps is not None or raw_pct is not None:
        bps_value = float(raw_bps) / 10000.0 if raw_bps is not None else None
        pct_value = float(raw_pct) / 100.0 if raw_pct is not None else None
        if bps_value is not None and pct_value is not None and not math.isclose(
            bps_value,
            pct_value,
            rel_tol=0.0,
            abs_tol=1e-12,
        ):
            raise ValueError(f"Conflicting rebalance policy fields '{bps_key}' and '{pct_key}'.")
        return bps_value if bps_value is not None else pct_value

    validated_bps = getattr(validated_policy, bps_key, None) if validated_policy is not None else None
    validated_pct = getattr(validated_policy, pct_key, None) if validated_policy is not None else None
    if validated_bps is not None and validated_pct is not None and not math.isclose(
        float(validated_bps) / 10000.0,
        float(validated_pct) / 100.0,
        rel_tol=0.0,
        abs_tol=1e-12,
    ):
        raise ValueError(f"Conflicting rebalance policy fields '{bps_key}' and '{pct_key}'.")
    if validated_bps is not None:
        return float(validated_bps) / 10000.0
    if validated_pct is not None:
        return float(validated_pct) / 100.0
    return None


def _resolve_fraction_pct_alias(
    raw_policy: Mapping[str, Any],
    validated_policy: Any,
    *,
    fraction_key: str,
    pct_key: str,
) -> float | None:
    raw_fraction = _explicit_value(raw_policy, fraction_key)
    raw_pct = _explicit_value(raw_policy, pct_key)
    if raw_fraction is not None or raw_pct is not None:
        fraction_value = float(raw_fraction) if raw_fraction is not None else None
        pct_value = float(raw_pct) / 100.0 if raw_pct is not None else None
        if fraction_value is not None and pct_value is not None and not math.isclose(
            fraction_value,
            pct_value,
            rel_tol=0.0,
            abs_tol=1e-12,
        ):
            raise ValueError(f"Conflicting rebalance policy fields '{fraction_key}' and '{pct_key}'.")
        return fraction_value if fraction_value is not None else pct_value

    validated_fraction = getattr(validated_policy, fraction_key, None) if validated_policy is not None else None
    validated_pct = getattr(validated_policy, pct_key, None) if validated_policy is not None else None
    if validated_fraction is not None and validated_pct is not None and not math.isclose(
        float(validated_fraction),
        float(validated_pct) / 100.0,
        rel_tol=0.0,
        abs_tol=1e-12,
    ):
        raise ValueError(f"Conflicting rebalance policy fields '{fraction_key}' and '{pct_key}'.")
    if validated_fraction is not None:
        return float(validated_fraction)
    if validated_pct is not None:
        return float(validated_pct) / 100.0
    return None


@dataclass(frozen=True)
class NormalizedRebalancePolicy:
    frequency: str
    interval_bars: int | None
    execution_timing: str
    cadence: str | None
    day_rule: str | None
    anchor: str | None
    trade_delay_bars: int
    drift_threshold_ratio: float | None
    turnover_cap_ratio: float | None
    min_trade_notional: float
    cash_buffer_ratio: float
    allow_partial_rebalance: bool
    close_removed_positions: bool
    regime_gate: Any = None

    @classmethod
    def from_definition(cls, definition: "ResolvedBacktestDefinition") -> "NormalizedRebalancePolicy":
        raw_config = _mapping(getattr(definition, "strategy_config_raw", None))
        raw_policy = _mapping(raw_config.get("rebalancePolicy"))
        strategy_config = getattr(definition, "strategy_config", None)
        validated_policy = getattr(strategy_config, "rebalancePolicy", None)

        raw_frequency = normalize_rebalance_frequency(_explicit_value(raw_policy, "frequency"))
        raw_frequency = raw_frequency if _explicit_value(raw_policy, "frequency") is not None else None
        raw_legacy_frequency = normalize_rebalance_frequency(_explicit_value(raw_config, "rebalance"))
        raw_legacy_frequency = raw_legacy_frequency if _explicit_value(raw_config, "rebalance") is not None else None
        if raw_frequency is not None and raw_legacy_frequency is not None and raw_frequency != raw_legacy_frequency:
            raise ValueError(
                "Conflicting rebalance cadence requested via legacy 'rebalance' and "
                "'rebalancePolicy.frequency'."
            )

        cadence = _policy_value(raw_policy, validated_policy, "cadence")
        cadence = normalize_rebalance_frequency(cadence) if cadence is not None else None
        day_rule = _policy_value(raw_policy, validated_policy, "dayRule")
        anchor = _policy_value(raw_policy, validated_policy, "anchor")
        reusable_fields_present = any(value is not None for value in (cadence, day_rule, anchor))
        if reusable_fields_present and not all(value is not None for value in (cadence, day_rule, anchor)):
            raise ValueError("Reusable rebalance policies require cadence, dayRule, and anchor together.")

        frequency = raw_frequency or raw_legacy_frequency
        if cadence is not None:
            if frequency is not None and frequency != cadence:
                raise ValueError(
                    "Conflicting rebalance cadence requested via rebalancePolicy.frequency and "
                    "rebalancePolicy.cadence."
                )
            frequency = cadence
        if frequency is None:
            frequency = normalize_rebalance_frequency(getattr(strategy_config, "rebalance", None))
        if frequency is None:
            frequency = normalize_rebalance_frequency(getattr(validated_policy, "frequency", None))
        if frequency not in _SUPPORTED_FREQUENCIES:
            raise ValueError(f"Unsupported rebalance policy frequency '{frequency}'.")
        if day_rule is not None and str(day_rule) not in {"first_trading_day", "last_trading_day"}:
            raise ValueError(f"Unsupported rebalance policy dayRule '{day_rule}'.")
        if anchor is not None and str(anchor) not in {"close", "next_open"}:
            raise ValueError(f"Unsupported rebalance policy anchor '{anchor}'.")

        execution_timing = str(
            _policy_value(raw_policy, validated_policy, "executionTiming", default="next_bar_open")
        ).strip()
        if execution_timing != "next_bar_open":
            raise ValueError(
                f"Unsupported rebalance execution timing '{execution_timing}'; only 'next_bar_open' is supported."
            )

        interval_bars = _policy_value(raw_policy, validated_policy, "intervalBars")
        if frequency == "every_n_bars":
            if interval_bars is None:
                raise ValueError("rebalancePolicy.intervalBars is required when frequency='every_n_bars'.")
            interval_bars = int(interval_bars)
            if interval_bars < 1:
                raise ValueError("rebalancePolicy.intervalBars must be >= 1.")
        else:
            interval_bars = None

        trade_delay_bars = int(_policy_value(raw_policy, validated_policy, "tradeDelayBars", default=0) or 0)
        if trade_delay_bars < 0:
            raise ValueError("rebalancePolicy.tradeDelayBars must be >= 0.")

        min_trade_notional = float(_policy_value(raw_policy, validated_policy, "minTradeNotional", default=0.0) or 0.0)
        if min_trade_notional < 0.0:
            raise ValueError("rebalancePolicy.minTradeNotional must be >= 0.")

        cash_buffer_pct = float(_policy_value(raw_policy, validated_policy, "cashBufferPct", default=0.0) or 0.0)
        if cash_buffer_pct < 0.0 or cash_buffer_pct >= 100.0:
            raise ValueError("rebalancePolicy.cashBufferPct must be in the range [0, 100).")

        return cls(
            frequency=frequency,
            interval_bars=interval_bars,
            execution_timing=execution_timing,
            cadence=cadence,
            day_rule=str(day_rule) if day_rule is not None else None,
            anchor=str(anchor) if anchor is not None else None,
            trade_delay_bars=trade_delay_bars,
            drift_threshold_ratio=_resolve_bps_pct_alias(
                raw_policy,
                validated_policy,
                bps_key="driftThresholdBps",
                pct_key="driftThresholdPct",
            ),
            turnover_cap_ratio=_resolve_fraction_pct_alias(
                raw_policy,
                validated_policy,
                fraction_key="maxTurnoverPerRebalance",
                pct_key="maxTurnoverPct",
            ),
            min_trade_notional=min_trade_notional,
            cash_buffer_ratio=cash_buffer_pct / 100.0,
            allow_partial_rebalance=bool(
                _policy_value(raw_policy, validated_policy, "allowPartialRebalance", default=True)
            ),
            close_removed_positions=bool(
                _policy_value(raw_policy, validated_policy, "closeRemovedPositions", default=True)
            ),
            regime_gate=getattr(validated_policy, "regimeGate", None),
        )
