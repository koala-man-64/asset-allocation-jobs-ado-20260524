from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

import pandas as pd

from asset_allocation_runtime_common.market_data import core as mdc
from asset_allocation_runtime_common.market_data.gold_sync_contracts import (
    sync_gold_bucket,
    sync_state_cache_entry,
    validate_sync_target_schema,
)

from tasks.common.watermarks import save_last_success
from tasks.quiver_data import constants
from tasks.quiver_data.config import QuiverDataConfig
from tasks.quiver_data.storage import load_parquet_snapshot, write_domain_artifact, write_parquet_snapshot
from tasks.quiver_data.transform import (
    build_congress_holdings_features,
    build_government_contract_features,
    build_insider_trading_features,
    build_institutional_holding_change_features,
    build_patent_features,
    build_political_trading_features,
    build_wall_street_bets_features,
)

_BUCKETS: tuple[str, ...] = tuple("ABCDEFGHIJKLMNOPQRSTUVWXYZ") + ("X",)


@dataclass(frozen=True)
class QuiverGoldDatasetSpec:
    dataset_family: str
    postgres_domain: str
    builder: Callable[[pd.DataFrame], pd.DataFrame]


def _dataset_specs() -> tuple[QuiverGoldDatasetSpec, ...]:
    return (
        QuiverGoldDatasetSpec(
            dataset_family="insider_trading",
            postgres_domain="quiver-insider-trading",
            builder=build_insider_trading_features,
        ),
        QuiverGoldDatasetSpec(
            dataset_family="institutional_holding_changes",
            postgres_domain="quiver-institutional-holding-changes",
            builder=build_institutional_holding_change_features,
        ),
        QuiverGoldDatasetSpec(
            dataset_family="political_trading",
            postgres_domain="quiver-political-trading",
            builder=build_political_trading_features,
        ),
        QuiverGoldDatasetSpec(
            dataset_family="government_contracts",
            postgres_domain="quiver-government-contracts",
            builder=build_government_contract_features,
        ),
        QuiverGoldDatasetSpec(
            dataset_family="wall_street_bets",
            postgres_domain="quiver-wall-street-bets",
            builder=build_wall_street_bets_features,
        ),
        QuiverGoldDatasetSpec(
            dataset_family="patents",
            postgres_domain="quiver-patents",
            builder=build_patent_features,
        ),
        QuiverGoldDatasetSpec(
            dataset_family="congress_holdings",
            postgres_domain="quiver-congress-holdings",
            builder=build_congress_holdings_features,
        ),
    )


def _load_feature_source(*, client, dataset_family: str) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    for bucket in _BUCKETS:
        path = constants.silver_table_path(dataset_family, bucket)
        frame = load_parquet_snapshot(client=client, path=path)
        if frame is not None and not frame.empty:
            frames.append(frame)
    return pd.concat(frames, ignore_index=True, sort=False) if frames else pd.DataFrame()


def _dataset_source_commit(frame: pd.DataFrame) -> float | None:
    if frame is None or frame.empty:
        return None
    for column in ("ingested_at", "public_availability_time", "vendor_event_time"):
        if column not in frame.columns:
            continue
        values = pd.to_datetime(frame[column], utc=True, errors="coerce").dropna()
        if not values.empty:
            return float(values.max().timestamp())
    return None


def _bucket_feature_frames(frame: pd.DataFrame) -> dict[str, pd.DataFrame]:
    if frame is None or frame.empty or "symbol" not in frame.columns:
        return {}
    grouped = frame.groupby(frame["symbol"].fillna("").map(constants.normalize_bucket), sort=False)
    return {str(bucket): bucket_frame.reset_index(drop=True) for bucket, bucket_frame in grouped}


def _symbols(frame: pd.DataFrame) -> list[str]:
    if frame is None or frame.empty or "symbol" not in frame.columns:
        return []
    series = frame["symbol"].astype("string").str.strip().str.upper()
    return sorted({str(value) for value in series.dropna().tolist() if str(value)})


def _empty_feature_frame(columns: pd.Index | list[str] | tuple[str, ...]) -> pd.DataFrame:
    return pd.DataFrame(columns=list(columns))


def _validate_postgres_targets(dsn: str, specs: tuple[QuiverGoldDatasetSpec, ...]) -> None:
    for spec in specs:
        validate_sync_target_schema(
            dsn,
            domain=spec.postgres_domain,
            remediation_hint="Run Quiver gold Postgres migrations before enabling Quiver gold serving sync.",
        )


def main() -> int:
    mdc.log_environment_diagnostics()
    config = QuiverDataConfig.from_env()
    silver_client = mdc.get_storage_client(config.silver_container)
    gold_client = mdc.get_storage_client(config.gold_container)
    if silver_client is None or gold_client is None:
        raise RuntimeError("Quiver gold requires both silver and gold storage clients.")

    specs = _dataset_specs()
    postgres_dsn = config.postgres_dsn
    if postgres_dsn:
        _validate_postgres_targets(postgres_dsn, specs)

    table_payloads: dict[str, pd.DataFrame] = {}
    blocked_feature_datasets: dict[str, str] = {}
    postgres_sync_results: dict[str, dict[str, object]] = {}

    for spec in specs:
        source_frame = _load_feature_source(client=silver_client, dataset_family=spec.dataset_family)
        source_commit = _dataset_source_commit(source_frame)
        blocker = constants.gold_dataset_blocker(spec.dataset_family)
        if blocker:
            blocked_feature_datasets[spec.dataset_family] = blocker
            if not source_frame.empty:
                mdc.write_warning(
                    f"Skipping Quiver gold dataset {spec.dataset_family}: {blocker}"
                )
            continue

        feature_frame = spec.builder(source_frame)
        feature_columns = list(feature_frame.columns)
        bucket_frames = _bucket_feature_frames(feature_frame)

        for bucket in _BUCKETS:
            path = constants.feature_table_path(spec.dataset_family, bucket)
            current_frame = bucket_frames.get(bucket)
            if current_frame is None:
                current_frame = _empty_feature_frame(feature_columns or ["as_of_date", "symbol"])
            previous_frame = load_parquet_snapshot(client=gold_client, path=path)
            previous_symbols = _symbols(previous_frame)
            current_symbols = _symbols(current_frame)
            scope_symbols = sorted(set(previous_symbols).union(current_symbols))

            if current_frame.empty and (previous_frame is None or previous_frame.empty):
                continue

            write_parquet_snapshot(client=gold_client, path=path, frame=current_frame.reset_index(drop=True))
            table_key = f"{spec.dataset_family}:{bucket}"
            table_payloads[table_key] = current_frame.reset_index(drop=True)

            if postgres_dsn:
                sync_result = sync_gold_bucket(
                    domain=spec.postgres_domain,
                    bucket=bucket,
                    frame=current_frame.reset_index(drop=True),
                    scope_symbols=scope_symbols,
                    source_commit=source_commit,
                    dsn=postgres_dsn,
                )
                postgres_sync_results[f"{spec.postgres_domain}:{bucket}"] = sync_state_cache_entry(sync_result)
                mdc.write_line(
                    "postgres_gold_sync_status phase=postgres_sync "
                    f"domain={spec.postgres_domain} bucket={bucket} status={sync_result.status} "
                    f"rows_out={sync_result.row_count} symbols_out={sync_result.symbol_count} "
                    f"scope_symbols={sync_result.scope_symbol_count} source_commit={source_commit}"
                )

    metadata = {
        "featureDatasets": list(table_payloads.keys()),
        "blockedFeatureDatasets": blocked_feature_datasets,
        "postgresSyncDomains": sorted({spec.postgres_domain for spec in specs if not constants.gold_dataset_blocker(spec.dataset_family)}),
        "postgresSyncResults": postgres_sync_results,
    }
    write_domain_artifact(
        client=gold_client,
        layer="gold",
        job_name=constants.GOLD_JOB_NAME,
        run_id=str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip(),
        tables=table_payloads,
        extra_metadata=metadata,
    )
    save_last_success(
        "gold_quiver_data",
        when=datetime.now(timezone.utc),
        metadata={
            "feature_datasets": list(table_payloads.keys()),
            "blocked_feature_datasets": blocked_feature_datasets,
            "postgres_sync_domains": metadata["postgresSyncDomains"],
        },
    )
    return 0


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job
    from tasks.common.job_trigger import ensure_api_awake_from_env, trigger_next_job_from_env
    from tasks.common.system_health_markers import write_system_health_marker

    job_name = constants.GOLD_JOB_NAME
    with mdc.JobLock(job_name, conflict_policy="fail"):
        ensure_api_awake_from_env(required=True)
        raise SystemExit(
            run_logged_job(
                job_name=job_name,
                run=main,
                on_success=(
                    lambda: write_system_health_marker(
                        layer="gold",
                        domain=constants.domain_slug_for_layer("gold"),
                        job_name=job_name,
                    ),
                    trigger_next_job_from_env,
                ),
            )
        )
