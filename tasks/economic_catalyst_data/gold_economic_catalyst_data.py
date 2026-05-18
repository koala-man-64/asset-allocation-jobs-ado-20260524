from __future__ import annotations

import hashlib
import os
from datetime import datetime, timezone

import pandas as pd

from asset_allocation_runtime_common.market_data import core as mdc

from tasks.common.watermarks import save_last_success
from tasks.economic_catalyst_data import constants
from tasks.economic_catalyst_data.config import EconomicCatalystConfig
from tasks.economic_catalyst_data.postgres_sync import (
    postgres_target_fingerprint,
    replace_postgres_tables,
    upsert_source_state,
)
from tasks.economic_catalyst_data.storage import load_parquet_snapshot, write_domain_artifact, write_parquet_snapshot
from tasks.economic_catalyst_data.transform import build_entity_daily


def _source_commit(*frames: pd.DataFrame) -> str:
    digest = hashlib.md5()
    for frame in frames:
        digest.update(str(frame.shape).encode("utf-8"))
        if not frame.empty:
            digest.update(frame.head(250).to_json(date_format="iso", orient="records").encode("utf-8"))
    return digest.hexdigest()


def _format_counts(counts: dict[str, int]) -> str:
    return ",".join(f"{key}={counts[key]}" for key in sorted(counts)) or "none"


def _format_optional(value: object) -> str:
    text = str(value or "").strip()
    return text or "none"


def _empty_regime_macro_inputs() -> pd.DataFrame:
    return pd.DataFrame(columns=list(constants.REGIME_MACRO_INPUT_COLUMNS))


def _numeric_series(frame: pd.DataFrame, column: str) -> pd.Series:
    if column not in frame.columns:
        return pd.Series(0.0, index=frame.index, dtype="float64")
    return pd.to_numeric(frame[column], errors="coerce").fillna(0.0)


def _latest_macro_observations(macro_observations: pd.DataFrame) -> pd.DataFrame:
    if macro_observations is None or macro_observations.empty:
        return pd.DataFrame(columns=list(constants.MACRO_OBSERVATION_COLUMNS))

    frame = macro_observations.copy()
    allowed_fields = set(constants.FRED_MACRO_OBSERVATION_SERIES.values())
    frame["as_of_date"] = pd.to_datetime(frame.get("as_of_date"), errors="coerce").dt.date
    frame["field_name"] = frame.get("field_name").astype("string").str.strip()
    frame["value"] = pd.to_numeric(frame.get("value"), errors="coerce")
    frame = frame[
        frame["as_of_date"].notna()
        & frame["field_name"].isin(allowed_fields)
        & frame["value"].notna()
    ].copy()
    if frame.empty:
        return frame

    frame["_realtime_end_sort"] = pd.to_datetime(frame.get("realtime_end"), errors="coerce")
    frame["_source_updated_sort"] = pd.to_datetime(frame.get("source_updated_at"), errors="coerce", utc=True)
    frame["_ingested_sort"] = pd.to_datetime(frame.get("ingested_at"), errors="coerce", utc=True)
    frame = (
        frame.sort_values(
            [
                "as_of_date",
                "field_name",
                "_realtime_end_sort",
                "_source_updated_sort",
                "_ingested_sort",
                "source_blob_name",
                "source_hash",
            ],
            kind="mergesort",
        )
        .drop_duplicates(subset=["as_of_date", "field_name"], keep="last")
        .drop(columns=["_realtime_end_sort", "_source_updated_sort", "_ingested_sort"], errors="ignore")
    )
    return frame


def _rates_event_flags(entity_daily: pd.DataFrame) -> pd.DataFrame:
    if entity_daily is None or entity_daily.empty:
        return pd.DataFrame(columns=["as_of_date", "rates_event_flag"])

    frame = entity_daily.copy()
    frame["as_of_date"] = pd.to_datetime(frame.get("as_of_date"), errors="coerce").dt.date
    frame = frame.dropna(subset=["as_of_date"])
    if frame.empty:
        return pd.DataFrame(columns=["as_of_date", "rates_event_flag"])

    rates_events = _numeric_series(frame, "rates_event_count") > 0
    policy_events = _numeric_series(frame, "policy_event_count") > 0
    frame["rates_event_flag"] = rates_events | policy_events
    return (
        frame.groupby("as_of_date", as_index=False)["rates_event_flag"]
        .max()
        .loc[:, ["as_of_date", "rates_event_flag"]]
    )


def _regime_required_field_freshness(
    latest_macro_observations: pd.DataFrame,
    *,
    observed_at: datetime,
) -> dict[str, dict[str, object]]:
    observed_date = observed_at.astimezone(timezone.utc).date()
    field_freshness: dict[str, dict[str, object]] = {}
    required_fields = tuple(constants.FRED_MACRO_OBSERVATION_SERIES.values())
    for field_name in required_fields:
        field_rows = latest_macro_observations.loc[
            latest_macro_observations.get("field_name").astype("string").str.strip() == field_name
        ].copy()
        if field_rows.empty:
            field_freshness[field_name] = {
                "latestAsOfDate": None,
                "lagDays": None,
                "rowCount": 0,
            }
            continue
        latest_as_of_date = max(field_rows["as_of_date"].tolist())
        field_freshness[field_name] = {
            "latestAsOfDate": latest_as_of_date.isoformat(),
            "lagDays": int((observed_date - latest_as_of_date).days),
            "rowCount": int(len(field_rows)),
        }
    return field_freshness


def _regime_macro_max_staleness_days() -> int:
    raw = str(os.environ.get("GOLD_ECONOMIC_CATALYST_REGIME_MAX_STALENESS_DAYS") or "").strip()
    if not raw:
        return 5
    try:
        return max(0, int(raw))
    except ValueError:
        return 5


def summarize_regime_macro_inputs(
    frame: pd.DataFrame,
    *,
    computed_at: datetime | None = None,
) -> dict[str, object]:
    monitored_columns = (
        "rate_2y",
        "rate_10y",
        "curve_2s10s",
        "hy_oas",
        "hy_oas_z_20d",
        "rates_event_flag",
    )
    if frame is None:
        frame = _empty_regime_macro_inputs()
    observed_at = computed_at or datetime.now(timezone.utc)
    observed_date = observed_at.astimezone(timezone.utc).date()
    field_freshness = (
        dict(frame.attrs.get("field_freshness") or {})
        if hasattr(frame, "attrs")
        else {}
    )
    future_row_count = (
        int(frame.attrs.get("future_row_count") or 0)
        if hasattr(frame, "attrs")
        else 0
    )

    missing_columns = [column for column in monitored_columns if column not in frame.columns]
    non_null_rows: dict[str, int] = {}
    for column in monitored_columns:
        if column in frame.columns:
            non_null_rows[column] = int(frame[column].notna().sum())
        else:
            non_null_rows[column] = 0

    rows = int(len(frame))
    if rows == 0:
        status = "empty"
        complete_rows = 0
        date_min = None
        date_max = None
        rates_event_days = 0
        latest_complete_as_of_date = None
        latest_complete_lag_days = None
    else:
        required_present = [column for column in monitored_columns if column in frame.columns]
        complete_mask = (
            frame.loc[:, required_present].notna().all(axis=1)
            if required_present
            else pd.Series(False, index=frame.index, dtype="bool")
        )
        if required_present:
            complete_rows = int(complete_mask.sum())
        else:
            complete_rows = 0

        dates = pd.to_datetime(frame.get("as_of_date"), errors="coerce").dropna()
        date_min = dates.min().date().isoformat() if not dates.empty else None
        date_max = dates.max().date().isoformat() if not dates.empty else None
        complete_dates = pd.to_datetime(frame.loc[complete_mask, "as_of_date"], errors="coerce").dropna()
        latest_complete_as_of_date = (
            complete_dates.max().date().isoformat()
            if not complete_dates.empty
            else None
        )
        latest_complete_lag_days = (
            int((observed_date - complete_dates.max().date()).days)
            if not complete_dates.empty
            else None
        )
        if "rates_event_flag" in frame.columns:
            rates_event_days = int(frame["rates_event_flag"].astype("boolean").fillna(False).sum())
        else:
            rates_event_days = 0
        status = "ready" if complete_rows > 0 and not missing_columns else "partial"

    return {
        "status": status,
        "rows": rows,
        "completeRows": complete_rows,
        "dateMin": date_min,
        "dateMax": date_max,
        "latestCompleteAsOfDate": latest_complete_as_of_date,
        "latestCompleteLagDays": latest_complete_lag_days,
        "ratesEventDays": rates_event_days,
        "futureRowCount": future_row_count,
        "missingColumns": missing_columns,
        "nonNullRows": non_null_rows,
        "fieldFreshness": field_freshness,
    }


def _format_regime_macro_coverage(coverage: dict[str, object]) -> str:
    non_null_rows = coverage.get("nonNullRows")
    non_null_text = (
        _format_counts({str(key): int(value) for key, value in non_null_rows.items()})
        if isinstance(non_null_rows, dict)
        else "none"
    )
    missing_columns = coverage.get("missingColumns")
    missing_text = ",".join(str(item) for item in missing_columns) if isinstance(missing_columns, list) else ""
    return (
        f"status={_format_optional(coverage.get('status'))} "
        f"rows={int(coverage.get('rows') or 0)} "
        f"complete_rows={int(coverage.get('completeRows') or 0)} "
        f"date_min={_format_optional(coverage.get('dateMin'))} "
        f"date_max={_format_optional(coverage.get('dateMax'))} "
        f"latest_complete_as_of_date={_format_optional(coverage.get('latestCompleteAsOfDate'))} "
        f"latest_complete_lag_days={_format_optional(coverage.get('latestCompleteLagDays'))} "
        f"rates_event_days={int(coverage.get('ratesEventDays') or 0)} "
        f"future_row_count={int(coverage.get('futureRowCount') or 0)} "
        f"non_null={non_null_text} "
        f"missing_columns={missing_text or 'none'}"
    )


def _format_regime_macro_readiness(readiness: dict[str, object]) -> str:
    stale_fields = readiness.get("staleRequiredFields")
    stale_text = ",".join(str(item) for item in stale_fields) if isinstance(stale_fields, list) else "none"
    return (
        f"ready={str(bool(readiness.get('ready'))).lower()} "
        f"reason={_format_optional(readiness.get('reason'))} "
        f"max_staleness_days={int(readiness.get('maxStalenessDays') or 0)} "
        f"stale_required_fields={stale_text or 'none'}"
    )


def build_regime_macro_inputs_daily(
    *,
    macro_observations: pd.DataFrame,
    entity_daily: pd.DataFrame,
    computed_at: datetime | None = None,
) -> pd.DataFrame:
    observed_at = computed_at or datetime.now(timezone.utc)
    latest = _latest_macro_observations(macro_observations)
    field_freshness = _regime_required_field_freshness(latest, observed_at=observed_at)
    future_row_count = 0
    if not latest.empty:
        cutoff_date = observed_at.astimezone(timezone.utc).date()
        future_mask = latest["as_of_date"] > cutoff_date
        future_row_count = int(future_mask.sum())
        latest = latest.loc[~future_mask].copy()
    if latest.empty:
        macro_frame = pd.DataFrame(columns=["as_of_date", *constants.FRED_MACRO_OBSERVATION_SERIES.values()])
    else:
        macro_frame = (
            latest.pivot_table(
                index="as_of_date",
                columns="field_name",
                values="value",
                aggfunc="last",
            )
            .reset_index()
            .rename_axis(columns=None)
        )

    for column in constants.FRED_MACRO_OBSERVATION_SERIES.values():
        if column not in macro_frame.columns:
            macro_frame[column] = pd.NA

    if macro_frame.empty:
        out = _empty_regime_macro_inputs()
        out.attrs["future_row_count"] = future_row_count
        out.attrs["field_freshness"] = field_freshness
        return out

    macro_frame["rate_2y"] = pd.to_numeric(macro_frame["rate_2y"], errors="coerce")
    macro_frame["rate_10y"] = pd.to_numeric(macro_frame["rate_10y"], errors="coerce")
    macro_frame["hy_oas"] = pd.to_numeric(macro_frame["hy_oas"], errors="coerce")
    macro_frame["curve_2s10s"] = macro_frame["rate_10y"] - macro_frame["rate_2y"]
    macro_frame = macro_frame.sort_values("as_of_date").reset_index(drop=True)

    hy_oas = pd.to_numeric(macro_frame["hy_oas"], errors="coerce")
    hy_mean_20 = hy_oas.rolling(window=20, min_periods=20).mean()
    hy_std_20 = hy_oas.rolling(window=20, min_periods=20).std(ddof=1)
    macro_frame["hy_oas_z_20d"] = (hy_oas - hy_mean_20) / hy_std_20.replace(0.0, pd.NA)

    rates_flags = _rates_event_flags(entity_daily)
    if not rates_flags.empty:
        macro_frame = macro_frame.merge(rates_flags, on="as_of_date", how="left")
    elif "rates_event_flag" not in macro_frame.columns:
        macro_frame["rates_event_flag"] = False
    macro_frame["rates_event_flag"] = macro_frame["rates_event_flag"].astype("boolean").fillna(False).astype(bool)
    macro_frame = macro_frame.sort_values("as_of_date").reset_index(drop=True)

    macro_frame["computed_at"] = observed_at
    for column in constants.REGIME_MACRO_INPUT_COLUMNS:
        if column not in macro_frame.columns:
            macro_frame[column] = pd.NA
    out = macro_frame.loc[:, list(constants.REGIME_MACRO_INPUT_COLUMNS)].copy()
    out.attrs["future_row_count"] = future_row_count
    out.attrs["field_freshness"] = field_freshness
    return out


def evaluate_regime_macro_readiness(
    frame: pd.DataFrame,
    *,
    computed_at: datetime,
) -> dict[str, object]:
    coverage = summarize_regime_macro_inputs(frame, computed_at=computed_at)
    max_staleness_days = _regime_macro_max_staleness_days()
    field_freshness = coverage.get("fieldFreshness") if isinstance(coverage.get("fieldFreshness"), dict) else {}
    stale_required_fields = [
        field_name
        for field_name in constants.FRED_MACRO_OBSERVATION_SERIES.values()
        if not isinstance(field_freshness.get(field_name), dict)
        or field_freshness[field_name].get("lagDays") is None
        or int(field_freshness[field_name]["lagDays"]) > max_staleness_days
    ]
    latest_complete_lag_days = coverage.get("latestCompleteLagDays")
    if int(coverage.get("rows") or 0) == 0:
        ready = False
        reason = "empty"
    elif int(coverage.get("futureRowCount") or 0) > 0:
        ready = False
        reason = "future_rows_detected"
    elif int(coverage.get("completeRows") or 0) == 0:
        ready = False
        reason = "no_complete_rows"
    elif latest_complete_lag_days is None:
        ready = False
        reason = "missing_latest_complete_as_of_date"
    elif int(latest_complete_lag_days) > max_staleness_days:
        ready = False
        reason = "stale_complete_rows"
    elif stale_required_fields:
        ready = False
        reason = "stale_required_fields"
    else:
        ready = True
        reason = "ready"
    return {
        "ready": ready,
        "reason": reason,
        "maxStalenessDays": max_staleness_days,
        "staleRequiredFields": stale_required_fields,
        "coverage": coverage,
    }


def main() -> int:
    mdc.log_environment_diagnostics()
    config = EconomicCatalystConfig.from_env()
    silver_client = mdc.get_storage_client(config.silver_container)
    gold_client = mdc.get_storage_client(config.gold_container)
    if silver_client is None or gold_client is None:
        raise RuntimeError("Economic catalyst gold requires both silver and gold storage clients.")
    computed_at = datetime.now(timezone.utc)

    events = load_parquet_snapshot(
        client=silver_client, path=constants.silver_table_path("events"), columns=constants.EVENT_COLUMNS
    )
    event_versions = load_parquet_snapshot(
        client=silver_client,
        path=constants.silver_table_path("event_versions"),
        columns=constants.EVENT_VERSION_COLUMNS,
    )
    headlines = load_parquet_snapshot(
        client=silver_client,
        path=constants.silver_table_path("headlines"),
        columns=constants.HEADLINE_COLUMNS,
    )
    headline_versions = load_parquet_snapshot(
        client=silver_client,
        path=constants.silver_table_path("headline_versions"),
        columns=constants.HEADLINE_VERSION_COLUMNS,
    )
    mentions = load_parquet_snapshot(
        client=silver_client,
        path=constants.silver_table_path("mentions"),
        columns=constants.MENTION_COLUMNS,
    )
    macro_observations = load_parquet_snapshot(
        client=silver_client,
        path=constants.silver_table_path("macro_observations"),
        columns=constants.MACRO_OBSERVATION_COLUMNS,
    )
    entity_daily = build_entity_daily(events=events, headlines=headlines, mentions=mentions)
    regime_macro_inputs_daily = build_regime_macro_inputs_daily(
        macro_observations=macro_observations,
        entity_daily=entity_daily,
        computed_at=computed_at,
    )
    regime_macro_coverage = summarize_regime_macro_inputs(regime_macro_inputs_daily, computed_at=computed_at)
    regime_macro_readiness = evaluate_regime_macro_readiness(regime_macro_inputs_daily, computed_at=computed_at)
    input_counts = {
        "events": int(len(events)),
        "event_versions": int(len(event_versions)),
        "headlines": int(len(headlines)),
        "headline_versions": int(len(headline_versions)),
        "macro_observations": int(len(macro_observations)),
        "mentions": int(len(mentions)),
    }
    output_counts = dict(input_counts)
    output_counts["entity_daily"] = int(len(entity_daily))
    output_counts["regime_macro_inputs_daily"] = int(len(regime_macro_inputs_daily))
    mdc.write_line(
        "gold_economic_catalyst_inputs "
        f"silver_container={config.silver_container} gold_container={config.gold_container} "
        f"rows={_format_counts(input_counts)}"
    )
    mdc.write_line(
        "gold_economic_catalyst_regime_macro_coverage "
        f"{_format_regime_macro_coverage(regime_macro_coverage)}"
    )
    mdc.write_line(
        "gold_economic_catalyst_regime_macro_readiness "
        f"{_format_regime_macro_readiness(regime_macro_readiness)}"
    )

    for table_name, frame in (
        ("events", events),
        ("event_versions", event_versions),
        ("headlines", headlines),
        ("headline_versions", headline_versions),
        ("mentions", mentions),
        ("macro_observations", macro_observations),
        ("entity_daily", entity_daily),
        ("regime_macro_inputs_daily", regime_macro_inputs_daily),
    ):
        write_parquet_snapshot(client=gold_client, path=constants.gold_table_path(table_name), frame=frame)
    mdc.write_line(
        "gold_economic_catalyst_outputs "
        f"tables={_format_counts(output_counts)} "
        "paths="
        + ",".join(f"{table_name}={constants.gold_table_path(table_name)}" for table_name in sorted(output_counts))
    )

    source_commit = _source_commit(
        events,
        event_versions,
        headlines,
        headline_versions,
        mentions,
        macro_observations,
        entity_daily,
        regime_macro_inputs_daily,
    )
    write_domain_artifact(
        client=gold_client,
        layer="gold",
        job_name=constants.GOLD_JOB_NAME,
        run_id=str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip(),
        tables={
            "events": events,
            "event_versions": event_versions,
            "headlines": headlines,
            "headline_versions": headline_versions,
            "mentions": mentions,
            "macro_observations": macro_observations,
            "entity_daily": entity_daily,
            "regime_macro_inputs_daily": regime_macro_inputs_daily,
        },
        extra_metadata={
            "sourceCommit": source_commit,
            "regimeMacroCoverage": regime_macro_coverage,
            "regimeMacroReadiness": regime_macro_readiness,
        },
    )

    dsn = str(os.environ.get("POSTGRES_DSN") or "").strip()
    target_fingerprint = postgres_target_fingerprint(dsn) if dsn else None
    regime_macro_apply_allowed = bool(regime_macro_readiness.get("ready"))
    if dsn:
        apply_tables = (
            (
                "gold.economic_catalyst_events",
                "gold.economic_catalyst_event_versions",
                "gold.economic_catalyst_headlines",
                "gold.economic_catalyst_headline_versions",
                "gold.economic_catalyst_mentions",
                "gold.economic_catalyst_entity_daily",
                "gold.regime_macro_inputs_daily",
            )
            if regime_macro_apply_allowed
            else (
                "gold.economic_catalyst_events",
                "gold.economic_catalyst_event_versions",
                "gold.economic_catalyst_headlines",
                "gold.economic_catalyst_headline_versions",
                "gold.economic_catalyst_mentions",
                "gold.economic_catalyst_entity_daily",
            )
        )
        mdc.write_line(
            "gold_economic_catalyst_postgres_apply "
            f"status=started tables={_format_counts(output_counts)} total_rows={sum(output_counts.values())} "
            f"regime_macro_apply_allowed={str(regime_macro_apply_allowed).lower()} "
            f"postgres_target_fingerprint={_format_optional(target_fingerprint)}"
        )
        replace_postgres_tables(
            dsn,
            events=events,
            event_versions=event_versions,
            headlines=headlines,
            headline_versions=headline_versions,
            mentions=mentions,
            entity_daily=entity_daily,
            regime_macro_inputs_daily=regime_macro_inputs_daily,
            apply_tables=apply_tables,
        )
        source_state_upserts = 0
        for dataset_name, frame in (
            ("events", events),
            ("event_versions", event_versions),
            ("headlines", headlines),
            ("headline_versions", headline_versions),
            ("mentions", mentions),
            ("macro_observations", macro_observations),
            ("entity_daily", entity_daily),
            ("regime_macro_inputs_daily", regime_macro_inputs_daily),
        ):
            last_effective_at = None
            if not frame.empty and "effective_at" in frame.columns:
                parsed = pd.to_datetime(frame["effective_at"], errors="coerce", utc=True).dropna()
                if not parsed.empty:
                    last_effective_at = parsed.max().to_pydatetime()
            if last_effective_at is None and not frame.empty and "as_of_date" in frame.columns:
                parsed = pd.to_datetime(frame["as_of_date"], errors="coerce", utc=True).dropna()
                if not parsed.empty:
                    last_effective_at = parsed.max().to_pydatetime()
            last_published_at = None
            if not frame.empty and "published_at" in frame.columns:
                parsed = pd.to_datetime(frame["published_at"], errors="coerce", utc=True).dropna()
                if not parsed.empty:
                    last_published_at = parsed.max().to_pydatetime()
            metadata = {
                "rowCount": int(len(frame)),
                "postgresTargetFingerprint": target_fingerprint,
                "sourceCommit": source_commit,
                "applyStatus": "applied",
            }
            if dataset_name == "regime_macro_inputs_daily":
                metadata.update(
                    {
                        "coverageStatus": regime_macro_coverage.get("status"),
                        "completeRows": int(regime_macro_coverage.get("completeRows") or 0),
                        "latestAsOfDate": regime_macro_coverage.get("dateMax"),
                        "latestCompleteAsOfDate": regime_macro_coverage.get("latestCompleteAsOfDate"),
                        "latestCompleteLagDays": regime_macro_coverage.get("latestCompleteLagDays"),
                        "futureRowCount": int(regime_macro_coverage.get("futureRowCount") or 0),
                        "fieldFreshness": regime_macro_coverage.get("fieldFreshness") or {},
                        "readinessReady": regime_macro_apply_allowed,
                        "readinessReason": regime_macro_readiness.get("reason"),
                        "maxStalenessDays": int(regime_macro_readiness.get("maxStalenessDays") or 0),
                        "staleRequiredFields": regime_macro_readiness.get("staleRequiredFields") or [],
                        "appliedAt": computed_at.isoformat().replace("+00:00", "Z")
                        if regime_macro_apply_allowed
                        else None,
                    }
                )
                if not regime_macro_apply_allowed:
                    metadata["applyStatus"] = "skipped_blocked"
                    last_published_at = None
            upsert_source_state(
                dsn,
                source_name="gold_economic_catalyst",
                dataset_name=dataset_name,
                state_type="gold_apply",
                cursor_value=dataset_name,
                source_commit=source_commit,
                last_effective_at=last_effective_at,
                last_published_at=last_published_at,
                last_ingested_at=computed_at,
                metadata=metadata,
            )
            source_state_upserts += 1
        mdc.write_line(
            "gold_economic_catalyst_postgres_apply "
            f"status=complete tables={_format_counts(output_counts)} total_rows={sum(output_counts.values())} "
            f"source_state_upserts={source_state_upserts}"
        )
    else:
        mdc.write_warning("gold_economic_catalyst_postgres_apply status=skipped reason=POSTGRES_DSN_not_configured")

    if not regime_macro_apply_allowed:
        mdc.write_error(
            "gold_economic_catalyst_regime_macro_blocked "
            f"reason={_format_optional(regime_macro_readiness.get('reason'))} "
            f"postgres_target_fingerprint={_format_optional(target_fingerprint)} "
            f"{_format_regime_macro_coverage(regime_macro_coverage)}"
        )
        return 1

    save_last_success(
        "gold_economic_catalyst_data",
        when=computed_at,
        metadata={
            "source_commit": source_commit,
            "event_rows": int(len(events)),
            "event_version_rows": int(len(event_versions)),
            "headline_rows": int(len(headlines)),
            "headline_version_rows": int(len(headline_versions)),
            "macro_observation_rows": int(len(macro_observations)),
            "mention_rows": int(len(mentions)),
            "entity_daily_rows": int(len(entity_daily)),
            "regime_macro_inputs_daily_rows": int(len(regime_macro_inputs_daily)),
            "regime_macro_coverage_status": str(regime_macro_coverage["status"]),
            "regime_macro_complete_rows": int(regime_macro_coverage["completeRows"]),
            "regime_macro_latest_date": regime_macro_coverage["dateMax"],
            "regime_macro_latest_complete_as_of_date": regime_macro_coverage["latestCompleteAsOfDate"],
            "regime_macro_latest_complete_lag_days": regime_macro_coverage["latestCompleteLagDays"],
            "regime_macro_future_row_count": int(regime_macro_coverage["futureRowCount"]),
            "regime_macro_readiness_ready": bool(regime_macro_readiness["ready"]),
            "regime_macro_readiness_reason": str(regime_macro_readiness["reason"]),
            "postgres_target_fingerprint": target_fingerprint,
            "postgres_applied": bool(dsn),
        },
    )
    mdc.write_line(
        "Economic catalyst gold complete: "
        f"events={len(events)} event_versions={len(event_versions)} headlines={len(headlines)} "
        f"headline_versions={len(headline_versions)} macro_observations={len(macro_observations)} "
        f"mentions={len(mentions)} entity_daily={len(entity_daily)} "
        f"regime_macro_inputs_daily={len(regime_macro_inputs_daily)} "
        f"postgres_applied={str(bool(dsn)).lower()}"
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
                    lambda: write_system_health_marker(layer="gold", domain="economic-catalyst", job_name=job_name),
                    trigger_next_job_from_env,
                ),
            )
        )
