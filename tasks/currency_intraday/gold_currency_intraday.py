from __future__ import annotations

import math
import os
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import psycopg
from asset_allocation_runtime_common.market_data import core as mdc

from tasks.common.watermarks import save_last_success
from tasks.currency_intraday import constants
from tasks.currency_intraday.config import CurrencyIntradayConfig
from tasks.currency_intraday.storage import (
    computed_at_iso,
    load_parquet_snapshot,
    write_domain_artifact,
    write_parquet_snapshot,
)

_BUCKETS: tuple[str, ...] = tuple("ABCDEFGHIJKLMNOPQRSTUVWXYZ") + ("X",)
_POSTGRES_TABLE = "gold.currency_intraday_features"

GOLD_COLUMNS = (
    "symbol",
    "base_currency",
    "quote_currency",
    "provider_symbol",
    "interval",
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "transactions",
    "return_1_bar",
    "return_5_bar",
    "return_20_bar",
    "return_60_bar",
    "realized_vol_20_bar",
    "realized_vol_60_bar",
    "true_range",
    "atr_14_bar",
    "hl_range_pct",
    "sma_20_bar",
    "sma_50_bar",
    "sma_200_bar",
    "sma_20_gt_sma_50",
    "sma_50_gt_sma_200",
    "above_sma_50",
    "rsi_14_bar",
    "dollar_volume",
    "dollar_volume_20_bar",
    "volume_z_20_bar",
    "vwap_deviation_pct",
    "computed_at",
    "source_hash",
)


def _runtime_job_name(default_name: str) -> str:
    configured = str(os.environ.get("CONTAINER_APP_JOB_NAME") or "").strip()
    return configured or default_name


def _load_interval_source(*, client: Any, interval: str) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    for bucket in _BUCKETS:
        frame = load_parquet_snapshot(client=client, path=constants.silver_table_path(interval, bucket))
        if frame is not None and not frame.empty:
            frames.append(frame)
    return pd.concat(frames, ignore_index=True, sort=False) if frames else pd.DataFrame()


def _to_numeric(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce")


def _rsi(close: pd.Series, period: int = 14) -> pd.Series:
    delta = close.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.rolling(period, min_periods=period).mean()
    avg_loss = loss.rolling(period, min_periods=period).mean()
    rs = avg_gain / avg_loss.replace(0, math.nan)
    return 100.0 - (100.0 / (1.0 + rs))


def _feature_group(frame: pd.DataFrame) -> pd.DataFrame:
    work = frame.sort_values("timestamp").copy()
    for column in ("open", "high", "low", "close", "volume", "vwap"):
        work[column] = _to_numeric(work[column])
    close = work["close"]
    high = work["high"]
    low = work["low"]
    volume = work["volume"]
    prev_close = close.shift(1)
    one_bar_return = close.pct_change()

    work["return_1_bar"] = one_bar_return
    work["return_5_bar"] = close.pct_change(5)
    work["return_20_bar"] = close.pct_change(20)
    work["return_60_bar"] = close.pct_change(60)
    work["realized_vol_20_bar"] = one_bar_return.rolling(20, min_periods=2).std()
    work["realized_vol_60_bar"] = one_bar_return.rolling(60, min_periods=2).std()
    true_range = pd.concat(
        [
            high - low,
            (high - prev_close).abs(),
            (low - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    work["true_range"] = true_range
    work["atr_14_bar"] = true_range.rolling(14, min_periods=1).mean()
    work["hl_range_pct"] = (high - low) / close.replace(0, math.nan)
    work["sma_20_bar"] = close.rolling(20, min_periods=1).mean()
    work["sma_50_bar"] = close.rolling(50, min_periods=1).mean()
    work["sma_200_bar"] = close.rolling(200, min_periods=1).mean()
    work["sma_20_gt_sma_50"] = (work["sma_20_bar"] > work["sma_50_bar"]).astype("Int64")
    work["sma_50_gt_sma_200"] = (work["sma_50_bar"] > work["sma_200_bar"]).astype("Int64")
    work["above_sma_50"] = (close > work["sma_50_bar"]).astype("Int64")
    work["rsi_14_bar"] = _rsi(close)
    work["dollar_volume"] = close * volume
    work["dollar_volume_20_bar"] = work["dollar_volume"].rolling(20, min_periods=1).mean()
    volume_mean_20 = volume.rolling(20, min_periods=2).mean()
    volume_std_20 = volume.rolling(20, min_periods=2).std()
    work["volume_z_20_bar"] = (volume - volume_mean_20) / volume_std_20.replace(0, math.nan)
    work["vwap_deviation_pct"] = (close - work["vwap"]) / work["vwap"].replace(0, math.nan)
    return work


def build_feature_frame(source: pd.DataFrame, *, computed_at: str | None = None) -> pd.DataFrame:
    if source is None or source.empty:
        return pd.DataFrame(columns=list(GOLD_COLUMNS))
    work = source.copy()
    for column in ("timestamp", "ingested_at"):
        if column in work.columns:
            work[column] = pd.to_datetime(work[column], utc=True, errors="coerce")
    currency_key = ["base_currency", "quote_currency", "interval", "timestamp"]
    work = work.dropna(subset=[*currency_key, "symbol", "close"]).copy()
    if work.empty:
        return pd.DataFrame(columns=list(GOLD_COLUMNS))
    work = work.drop_duplicates(subset=currency_key, keep="last")
    frames = [
        _feature_group(group.reset_index(drop=True))
        for _, group in work.groupby(["symbol", "interval"], sort=False, dropna=True)
    ]
    features = pd.concat(frames, ignore_index=True, sort=False) if frames else pd.DataFrame()
    features["computed_at"] = computed_at or computed_at_iso()
    for column in GOLD_COLUMNS:
        if column not in features.columns:
            features[column] = pd.NA
    features = features[list(GOLD_COLUMNS)].copy()
    return features.sort_values(["symbol", "interval", "timestamp"]).reset_index(drop=True)


def _bucket_feature_frames(frame: pd.DataFrame) -> dict[str, pd.DataFrame]:
    if frame is None or frame.empty:
        return {}
    grouped = frame.groupby(frame["symbol"].fillna("").map(constants.normalize_bucket), sort=False)
    return {str(bucket): bucket_frame.reset_index(drop=True) for bucket, bucket_frame in grouped}


def _python_value(value: Any) -> Any:
    if pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    scalar_item = getattr(value, "item", None)
    if callable(scalar_item):
        try:
            return scalar_item()
        except Exception:
            return value
    return value


def _postgres_rows(frame: pd.DataFrame) -> list[tuple[Any, ...]]:
    rows: list[tuple[Any, ...]] = []
    for _, row in frame.iterrows():
        rows.append(tuple(_python_value(row[column]) for column in GOLD_COLUMNS))
    return rows


def _pg_column(column: str) -> str:
    return f'"{column}"' if column == "timestamp" else column


def _validate_postgres_target(dsn: str) -> None:
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)", (_POSTGRES_TABLE,))
            record = cur.fetchone()
            if not record or record[0] is None:
                raise RuntimeError(
                    "Gold Postgres sync schema drift for domain=currency-intraday "
                    f"table={_POSTGRES_TABLE}: target table does not exist. "
                    "Run jobs Postgres migration 0049_currency_intraday_features.sql."
                )


def sync_postgres_features(*, dsn: str, frame: pd.DataFrame) -> dict[str, object]:
    if frame is None or frame.empty:
        return {"status": "skipped", "rowCount": 0, "symbolCount": 0}
    rows = _postgres_rows(frame)
    symbols = sorted({str(symbol) for symbol in frame["symbol"].dropna().astype(str).tolist() if str(symbol).strip()})
    intervals = sorted({str(interval) for interval in frame["interval"].dropna().astype(str).tolist() if str(interval).strip()})
    placeholders = ",".join(["%s"] * len(GOLD_COLUMNS))
    insert_columns = ",".join(_pg_column(column) for column in GOLD_COLUMNS)
    update_columns = [column for column in GOLD_COLUMNS if column not in {"symbol", "interval", "timestamp"}]
    update_clause = ", ".join(f"{_pg_column(column)}=EXCLUDED.{_pg_column(column)}" for column in update_columns)

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)", (_POSTGRES_TABLE,))
            record = cur.fetchone()
            if not record or record[0] is None:
                raise RuntimeError(f"Postgres target table {_POSTGRES_TABLE} does not exist.")
            for interval in intervals:
                cur.execute(
                    f"DELETE FROM {_POSTGRES_TABLE} WHERE interval = %s AND symbol = ANY(%s)",
                    (interval, symbols),
                )
            cur.executemany(
                f"""
                INSERT INTO {_POSTGRES_TABLE} ({insert_columns})
                VALUES ({placeholders})
                ON CONFLICT (symbol, interval, "timestamp") DO UPDATE SET {update_clause}
                """,
                rows,
            )
        conn.commit()
    return {"status": "success", "rowCount": len(rows), "symbolCount": len(symbols), "intervals": intervals}


def main() -> int:
    mdc.log_environment_diagnostics()
    config = CurrencyIntradayConfig.from_env()
    silver_client = mdc.get_storage_client(config.silver_container)
    gold_client = mdc.get_storage_client(config.gold_container)
    if silver_client is None or gold_client is None:
        raise RuntimeError("Currency intraday gold requires both silver and gold storage clients.")

    if config.postgres_dsn:
        _validate_postgres_target(config.postgres_dsn)

    table_payloads: dict[str, pd.DataFrame] = {}
    postgres_sync_results: dict[str, dict[str, object]] = {}

    for interval in config.intervals:
        source = _load_interval_source(client=silver_client, interval=interval)
        feature_frame = build_feature_frame(source)
        bucket_frames = _bucket_feature_frames(feature_frame)
        for bucket, bucket_frame in bucket_frames.items():
            path = constants.gold_feature_table_path(interval, bucket)
            write_parquet_snapshot(client=gold_client, path=path, frame=bucket_frame)
            table_payloads[f"{interval}:{bucket}"] = bucket_frame

            if config.postgres_dsn:
                result = sync_postgres_features(dsn=config.postgres_dsn, frame=bucket_frame)
                postgres_sync_results[f"{interval}:{bucket}"] = result
                mdc.write_line(
                    "postgres_gold_sync_status phase=postgres_sync domain=currency-intraday "
                    f"interval={interval} bucket={bucket} status={result['status']} rows_out={result['rowCount']}"
                )

    write_domain_artifact(
        client=gold_client,
        layer="gold",
        job_name=_runtime_job_name(constants.GOLD_JOB_NAME),
        run_id=str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip(),
        tables=table_payloads,
        extra_metadata={
            "featureTables": sorted(table_payloads),
            "postgresSyncTable": _POSTGRES_TABLE,
            "postgresSyncResults": postgres_sync_results,
        },
    )
    save_last_success(
        "gold_currency_intraday",
        when=datetime.now(timezone.utc),
        metadata={"feature_tables": sorted(table_payloads), "postgres_sync_results": postgres_sync_results},
    )
    mdc.write_line(f"Gold currency intraday publish complete: feature_tables={len(table_payloads)}")
    return 0


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job
    from tasks.common.job_trigger import ensure_api_awake_from_env
    from tasks.common.system_health_markers import write_system_health_marker

    job_name = _runtime_job_name(constants.GOLD_JOB_NAME)
    with mdc.JobLock(job_name, conflict_policy="fail"):
        ensure_api_awake_from_env(required=True)
        raise SystemExit(
            run_logged_job(
                job_name=job_name,
                run=main,
                on_success=(
                    lambda: write_system_health_marker(
                        layer="gold",
                        domain=constants.DOMAIN_SLUG,
                        job_name=job_name,
                    ),
                ),
            )
        )
