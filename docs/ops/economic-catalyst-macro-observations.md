# Economic Catalyst Macro Observations

This is local-only jobs repo design. It does not require contracts repo routing because it defines internal data lake and Postgres lineage for FRED observations consumed by jobs-owned regime inputs, not a shared API payload or exported contract.

## Scope

This design adds a macro observation lane beside the existing economic catalyst feed so Gold can populate regime macro inputs from objective source observations.

In scope:

- Bronze raw FRED series and observation landing for the target series.
- Silver normalized macro observations with stable keys, lineage, source metadata, and quality flags.
- Operational rules for idempotent replay, backfill, quality checks, and downstream handoff.

Out of scope for this task:

- Regime model changes, label changes, or shared contract changes.

Target series:

| FRED series id | Silver metric name | Regime meaning | Native cadence | Expected unit |
| --- | --- | --- | --- | --- |
| `DGS2` | `rate_2y` | 2-year Treasury yield | business day | percent |
| `DGS10` | `rate_10y` | 10-year Treasury yield | business day | percent |
| `BAMLH0A0HYM2` | `hy_oas` | US high-yield option-adjusted spread | business day | percent |

## Layer Model

The lane should remain append-friendly at Bronze and deterministic at Silver.

```text
FRED API
  -> Bronze raw series metadata and observation payloads
  -> Silver normalized macro observations
  -> Gold daily wide frame
  -> gold.regime_macro_inputs_daily
```

Bronze owns source capture. Silver owns typed observation facts. Gold owns daily cross-series features such as `curve_2s10s`, rolling z-scores, completeness flags, and Postgres serving.

## Bronze Raw Landing

Bronze should persist raw FRED responses without interpreting values beyond request metadata and content hashing.

Recommended layout:

```text
${AZURE_CONTAINER_BRONZE}/${AZURE_FOLDER_ECONOMIC_CATALYST}/runs/<run-id>/raw/fred_macro_observations/
  rate_2y_observations.json
  rate_10y_observations.json
  hy_oas_observations.json
```

Grain:

- One raw blob per target FRED series request and response payload.
- One manifest entry per requested `series_id` and window.

Recommended manifest fields:

| Field | Purpose |
| --- | --- |
| `source` | Constant `fred_macro_observations`. |
| `dataset` | Stable target-field dataset such as `rate_2y_observations`. |
| `series_id` | Native FRED series id, for example `DGS10`. |
| `target_field` | Downstream field mapping such as `rate_10y`. |
| `observation_start` | Inclusive request start date. |
| `observation_end` | Inclusive request end date. |
| `realtime_start` | FRED realtime start if supplied or returned. |
| `realtime_end` | FRED realtime end if supplied or returned. |
| `request_url_hash` | Hash of the sanitized request URL and parameters. |
| `content_hash` | Hash of the raw response body. |
| `canonical_path` | Raw blob path selected for downstream processing. |
| `changed` | `true` when content differs from the prior canonical payload. |
| `retrieved_at_utc` | Runtime capture timestamp. |
| `status` | `succeeded`, `not_modified`, `empty`, or `failed`. |
| `error_code` | Sanitized provider/runtime error code when failed. |

Keys and idempotency:

- The Bronze natural identity is `(source, dataset, series_id, observation_start, observation_end, content_hash)`.
- Replays with the same content hash should reuse the prior canonical path and mark `changed=false`.
- Failed or empty provider responses should be recorded in the manifest but should not advance the downstream success watermark.

Raw quality checks:

- Required request parameters are present for each target series.
- Response parses as JSON and contains an `observations` payload.
- Observation payload includes the requested `series_id` in request metadata or sidecar metadata.
- Secrets and API keys are excluded from stored request metadata and logs.

## Silver Normalized Macro Observations

Silver should publish a long, typed fact table. It should not pivot to regime feature columns; that belongs to Gold.

Recommended dataset:

```text
${AZURE_CONTAINER_SILVER}/${AZURE_FOLDER_ECONOMIC_CATALYST}/macro_observations.parquet
```

Grain:

- One row per `(source_name, series_id, as_of_date, realtime_start, realtime_end)` after parsing a FRED observation.
- If realtime vintages are not requested, use the returned FRED realtime dates and treat the row as the latest available vintage for that observation date.

Primary key:

```text
source_name,
series_id,
as_of_date,
realtime_start,
realtime_end
```

Recommended columns:

| Column | Type | Required | Notes |
| --- | --- | --- | --- |
| `as_of_date` | date | yes | FRED `date`. |
| `series_id` | string | yes | Native FRED id. |
| `field_name` | string | yes | Controlled mapping: `DGS2 -> rate_2y`, `DGS10 -> rate_10y`, `BAMLH0A0HYM2 -> hy_oas`. |
| `value` | decimal | yes | Parsed numeric observation value. |
| `realtime_start` | date | yes | FRED realtime start. |
| `realtime_end` | date | yes | FRED realtime end. |
| `source_name` | string | yes | Constant `fred_macro_observations`. |
| `source_updated_at` | timestamp | no | Best available source update timestamp, falling back to fetch time. |
| `ingested_at` | timestamp | yes | Bronze capture timestamp. |
| `source_blob_name` | string | yes | Bronze canonical raw payload path. |
| `bronze_content_hash` | string | yes | Bronze payload content hash. |
| `bronze_run_id` | string | yes | Producing Bronze run id parsed from the raw path. |
| `silver_run_id` | string | no | Producing Silver job execution id when present. |
| `source_hash` | string | yes | Deterministic hash of source, series, date, value, and realtime window. |
| `raw_identifier` | string | yes | Stable source key such as `DGS10:2026-05-15:2026-05-15:2026-05-15`. |

Value rules:

- Parse numeric values using invariant decimal parsing.
- Treat FRED `"."`, blank strings, and non-finite values as invalid Silver observations and write them to quarantine.
- Do not forward-fill in Silver.
- Do not derive `curve_2s10s`, `hy_oas_z_20d`, or completeness flags in Silver.

Series mapping:

```text
DGS2 -> rate_2y
DGS10 -> rate_10y
BAMLH0A0HYM2 -> hy_oas
```

Unknown series should be quarantined unless explicitly allowed by configuration.

## Lineage

Every Silver row must be traceable to one Bronze payload and one Silver run.

Required lineage chain:

```text
series_id + as_of_date + realtime window
  -> Bronze canonical raw path
  -> Bronze content hash
  -> Bronze run id
  -> Silver run id
  -> Silver dataset version or output path
```

Operational lineage notes:

- Store deterministic source keys, raw path, Bronze content hash, Bronze run id, and Silver run id on each Silver row.
- Keep Bronze request metadata sanitized but sufficient to reproduce the source call.
- Keep Silver output deterministic for the same Bronze inputs. Runtime timestamps can differ, but keys, values, quality flags, and lineage references should not.

## Idempotency and Backfill

Bronze:

- Use content-hash based canonicalization so identical source responses do not create duplicate downstream work.
- Use request windows aligned to the configured backfill or incremental mode.
- For scheduled runs, request a trailing overlap window wide enough to capture late provider corrections. A 10-business-day overlap is sufficient for the current target series unless later evidence shows longer FRED revisions matter.

Silver:

- Upsert or compact by `(source_name, series_id, as_of_date, field_name, realtime_start, realtime_end)`, preferring the latest source update for exact duplicate keys.
- Prefer the newest Bronze canonical payload for a duplicated key only when the source realtime window is the same and the raw content hash changed.
- Quarantine duplicate primary keys within the same Silver run unless all non-lineage values are identical.
- Reprocessing the same Bronze manifest should produce the same Silver fact rows and should not duplicate observations.

Backfill:

- Initial backfill should cover the regime model's full feature history requirement plus the maximum downstream rolling window.
- For current regime inputs, backfill from at least `2024-01-01` to align with existing economic catalyst retention, unless the regime training or validation window requires an earlier start.
- Backfill should be chunked by date window per series so provider failures can be retried without replaying every series.

## Quality Gates

Bronze run gates:

- All configured target series are attempted.
- At least one target series succeeds before publishing a success marker.
- Provider failures are source-scoped and sanitized in manifests.
- Raw payload content hashes are non-empty for successful responses.

Silver row gates:

- `series_id` is one of `DGS2`, `DGS10`, or `BAMLH0A0HYM2`.
- `field_name` matches the controlled mapping.
- `as_of_date`, `realtime_start`, and `realtime_end` are valid dates when present.
- `value` is finite decimal.
- Duplicate primary keys are absent from the published Silver dataset.
- Non-valid rows are excluded from downstream Gold candidates or explicitly flagged for Gold filtering.

Silver dataset gates:

- Each scheduled run reports row counts by `series_id` and `field_name`.
- The latest valid `as_of_date` per target series is recorded in run metadata.
- Missing recent observations are warnings on weekends and market holidays, but alerts on normal business days after the expected FRED publication lag.
- A run with no valid macro rows for all target series must publish zero Gold macro rows and should not be treated as satisfying regime macro readiness.

## Downstream Handoff

The Gold economic catalyst job now consumes this Silver long-form fact table and writes
`${AZURE_CONTAINER_GOLD}/${AZURE_FOLDER_ECONOMIC_CATALYST}/regime_macro_inputs_daily.parquet`,
then applies it to `gold.regime_macro_inputs_daily` when `POSTGRES_DSN` is configured.

Gold responsibilities:

- Select the latest valid vintage per `field_name` and `as_of_date`.
- Pivot `rate_2y`, `rate_10y`, and `hy_oas` to one row per market date.
- Derive `curve_2s10s = rate_10y - rate_2y`.
- Derive `hy_oas_z_20d` with a 20-observation rolling z-score.
- Join `rates_event_flag` from `gold.economic_catalyst_entity_daily` rates or policy event coverage.
- Default `rates_event_flag` to false for macro dates without a catalyst event.
- Publish rows using the existing `gold.regime_macro_inputs_daily` schema.
- Emit `gold_economic_catalyst_regime_macro_coverage` with row count, complete-row count, date range,
  per-field non-null counts, and `empty`/`partial`/`ready` status before Postgres apply.
- Persist the same compact coverage summary in the Gold domain artifact metadata and Gold last-success metadata.

Silver should only guarantee that the underlying observations are complete, typed, and traceable enough for that Gold step.

## Backfill and Regime Recovery

This is the durable recovery path for gold-regime historical completeness. The source of truth consumed by
`gold-regime-job` is the Postgres table `gold.regime_macro_inputs_daily`; storage parquet is only the Gold artifact
that feeds that serving table. A successful recovery must prove this table has historical coverage for every required
macro field and overlaps with the VIX coverage in `gold.market_data`.

Required macro fields:

- `rate_2y`
- `rate_10y`
- `curve_2s10s`
- `hy_oas`
- `hy_oas_z_20d`
- `rates_event_flag`

Producer sequence:

1. Run `bronze-economic-catalyst-job` in a bounded historical backfill window. The window must include the full regime
   validation history plus at least 20 valid high-yield spread observations before the first required regime date so
   `hy_oas_z_20d` can be populated. Use `2024-01-01` as the normal minimum start unless the model validation window
   requires earlier history.
2. Confirm Bronze `fred_macro_observations` succeeded for `DGS2`, `DGS10`, and `BAMLH0A0HYM2`. Do not advance the
   recovery if the provider response is empty for all three series or if the manifest only records failed attempts.
3. Run `silver-economic-catalyst-job` until the macro backlog is fully compacted. `status=partial_checkpoint` is healthy
   progress, not a Gold handoff signal. Confirm `macro_observations.parquet` contains valid rows for `rate_2y`,
   `rate_10y`, and `hy_oas`.
4. Run `gold-economic-catalyst-job` with `POSTGRES_DSN` configured. Gold must write
   `${AZURE_CONTAINER_GOLD}/${AZURE_FOLDER_ECONOMIC_CATALYST}/regime_macro_inputs_daily.parquet` and apply the same
   frame to `gold.regime_macro_inputs_daily`.
5. Confirm the Gold log emits `gold_economic_catalyst_regime_macro_coverage status=ready`, or a deliberately accepted
   `status=partial` only for the initial rows before `hy_oas_z_20d` can exist.
6. Run `gold-regime-job` only after the macro and VIX validation queries below pass for the intended historical window.
   The jobs are data-dependent but not directly chained: `bronze-economic-catalyst-job -> silver-economic-catalyst-job
   -> gold-economic-catalyst-job -> gold-regime-job`.

Pre-backfill gates:

- Capture the current `gold.regime_macro_inputs_daily` row count, date range, latest `computed_at`, and
  `core.economic_catalyst_source_state` metadata for `source_name='gold_economic_catalyst'` and
  `dataset_name='regime_macro_inputs_daily'`.
- Capture current VIX coverage for `^VIX`/`I:VIX` and `^VIX3M`/`I:VIX3M` in `gold.market_data`.
- Keep `gold-regime-job` stopped or unscheduled while Gold economic catalyst is rebuilding the macro serving table.
- Use a bounded date window. Do not run an open-ended historical replay without an explicit retention decision because
  Silver backlog drain time and provider retry volume scale with the window.
- Confirm `POSTGRES_DSN` is configured for the Gold job before treating storage output as production-ready. Without the
  Postgres apply, `gold-regime-job` still sees the old or empty macro frame.

Post-backfill gates:

- `gold.regime_macro_inputs_daily` has non-zero `complete_rows` for the intended validation window.
- Missing macro dates are explained by market holidays or by the first 19 valid high-yield spread observations needed
  for `hy_oas_z_20d`; unexplained business-day gaps block regime publication.
- `gold.market_data` has overlapping `^VIX` or `I:VIX` and `^VIX3M` or `I:VIX3M` close values for every target regime
  market date.
- `core.economic_catalyst_source_state.metadata` for `regime_macro_inputs_daily` does not report
  `readinessReady=false`.
- The first `gold-regime-job` run after recovery must not emit `macro_coverage=no rows` or
  `gold regime inputs contain no complete multi-label regime rows`.

Coverage summary SQL:

```sql
SELECT
    MIN(as_of_date) AS first_as_of_date,
    MAX(as_of_date) AS last_as_of_date,
    COUNT(*) AS rows,
    COUNT(rate_2y) AS rate_2y_rows,
    COUNT(rate_10y) AS rate_10y_rows,
    COUNT(curve_2s10s) AS curve_2s10s_rows,
    COUNT(hy_oas) AS hy_oas_rows,
    COUNT(hy_oas_z_20d) AS hy_oas_z_20d_rows,
    COUNT(*) FILTER (
        WHERE rate_2y IS NOT NULL
          AND rate_10y IS NOT NULL
          AND curve_2s10s IS NOT NULL
          AND hy_oas IS NOT NULL
          AND hy_oas_z_20d IS NOT NULL
          AND rates_event_flag IS NOT NULL
    ) AS complete_rows,
    COUNT(*) FILTER (WHERE rates_event_flag) AS rates_event_days
FROM gold.regime_macro_inputs_daily;
```

Missing macro coverage by market date:

```sql
WITH params AS (
    SELECT DATE '2024-01-01' AS start_date, CURRENT_DATE AS end_date
),
market_calendar AS (
    SELECT DISTINCT md.date AS as_of_date
    FROM gold.market_data AS md
    CROSS JOIN params AS p
    WHERE md.symbol = 'SPY'
      AND md.date BETWEEN p.start_date AND p.end_date
),
macro AS (
    SELECT
        as_of_date,
        rate_2y,
        rate_10y,
        curve_2s10s,
        hy_oas,
        hy_oas_z_20d,
        rates_event_flag
    FROM gold.regime_macro_inputs_daily
)
SELECT
    mc.as_of_date,
    CASE
        WHEN m.as_of_date IS NULL THEN 'missing_row'
        WHEN m.rate_2y IS NULL THEN 'missing_rate_2y'
        WHEN m.rate_10y IS NULL THEN 'missing_rate_10y'
        WHEN m.curve_2s10s IS NULL THEN 'missing_curve_2s10s'
        WHEN m.hy_oas IS NULL THEN 'missing_hy_oas'
        WHEN m.hy_oas_z_20d IS NULL THEN 'missing_hy_oas_z_20d'
        WHEN m.rates_event_flag IS NULL THEN 'missing_rates_event_flag'
        ELSE 'complete'
    END AS macro_gap_reason
FROM market_calendar AS mc
LEFT JOIN macro AS m
    ON m.as_of_date = mc.as_of_date
WHERE m.as_of_date IS NULL
   OR m.rate_2y IS NULL
   OR m.rate_10y IS NULL
   OR m.curve_2s10s IS NULL
   OR m.hy_oas IS NULL
   OR m.hy_oas_z_20d IS NULL
   OR m.rates_event_flag IS NULL
ORDER BY mc.as_of_date;
```

Missing VIX coverage by market date:

```sql
WITH params AS (
    SELECT DATE '2024-01-01' AS start_date, CURRENT_DATE AS end_date
),
market_calendar AS (
    SELECT DISTINCT md.date AS as_of_date
    FROM gold.market_data AS md
    CROSS JOIN params AS p
    WHERE md.symbol = 'SPY'
      AND md.date BETWEEN p.start_date AND p.end_date
),
vix AS (
    SELECT
        md.date AS as_of_date,
        MAX(md.close) FILTER (WHERE md.symbol IN ('^VIX', 'I:VIX')) AS vix_spot_close,
        MAX(md.close) FILTER (WHERE md.symbol IN ('^VIX3M', 'I:VIX3M')) AS vix3m_close
    FROM gold.market_data AS md
    CROSS JOIN params AS p
    WHERE md.symbol IN ('^VIX', 'I:VIX', '^VIX3M', 'I:VIX3M')
      AND md.date BETWEEN p.start_date AND p.end_date
    GROUP BY md.date
)
SELECT
    mc.as_of_date,
    CASE
        WHEN v.as_of_date IS NULL THEN 'missing_vix_row'
        WHEN v.vix_spot_close IS NULL THEN 'missing_vix_spot_close'
        WHEN v.vix3m_close IS NULL THEN 'missing_vix3m_close'
        ELSE 'complete'
    END AS vix_gap_reason
FROM market_calendar AS mc
LEFT JOIN vix AS v
    ON v.as_of_date = mc.as_of_date
WHERE v.as_of_date IS NULL
   OR v.vix_spot_close IS NULL
   OR v.vix3m_close IS NULL
ORDER BY mc.as_of_date;
```

Producer readiness metadata:

```sql
SELECT
    updated_at,
    metadata ->> 'coverageStatus' AS coverage_status,
    metadata ->> 'readinessReady' AS readiness_ready,
    metadata ->> 'readinessReason' AS readiness_reason,
    metadata ->> 'latestCompleteAsOfDate' AS latest_complete_as_of_date,
    metadata ->> 'applyStatus' AS apply_status
FROM core.economic_catalyst_source_state
WHERE source_name = 'gold_economic_catalyst'
  AND dataset_name = 'regime_macro_inputs_daily'
  AND state_type = 'gold_apply'
ORDER BY updated_at DESC
LIMIT 5;
```

End-to-end readiness query:

```sql
WITH params AS (
    SELECT DATE '2024-01-01' AS start_date, CURRENT_DATE AS end_date
),
macro_complete AS (
    SELECT as_of_date
    FROM gold.regime_macro_inputs_daily AS m
    CROSS JOIN params AS p
    WHERE m.as_of_date BETWEEN p.start_date AND p.end_date
      AND m.rate_2y IS NOT NULL
      AND m.rate_10y IS NOT NULL
      AND m.curve_2s10s IS NOT NULL
      AND m.hy_oas IS NOT NULL
      AND m.hy_oas_z_20d IS NOT NULL
      AND m.rates_event_flag IS NOT NULL
),
vix_complete AS (
    SELECT md.date AS as_of_date
    FROM gold.market_data AS md
    CROSS JOIN params AS p
    WHERE md.symbol IN ('^VIX', 'I:VIX', '^VIX3M', 'I:VIX3M')
      AND md.date BETWEEN p.start_date AND p.end_date
    GROUP BY md.date
    HAVING COUNT(*) FILTER (WHERE md.symbol IN ('^VIX', 'I:VIX') AND md.close IS NOT NULL) > 0
       AND COUNT(*) FILTER (WHERE md.symbol IN ('^VIX3M', 'I:VIX3M') AND md.close IS NOT NULL) > 0
)
SELECT
    MIN(m.as_of_date) AS first_complete_as_of_date,
    MAX(m.as_of_date) AS last_complete_as_of_date,
    COUNT(*) AS complete_overlap_rows
FROM macro_complete AS m
JOIN vix_complete AS v
    ON v.as_of_date = m.as_of_date;
```

The `hy_oas_z_20d` field requires 20 valid high-yield spread observations before it becomes non-null. A short or
single-day replay can therefore be `partial` even when the raw FRED feed is working. Regime validation should require a
non-zero `complete_rows` count for the intended live window, not merely non-empty `rate_2y` or `rate_10y` rows.

`gold-economic-catalyst-job` should not directly chain into `gold-regime-job`. Regime is a `strategy-compute` job with
its own schedule and durable publication signal. The operational dependency is data readiness: Gold economic catalyst
must populate `gold.regime_macro_inputs_daily` before the scheduled or manually triggered regime publication starts.

Rollback gates:

- Bronze rollback is not destructive. Keep raw payloads and manifests; fix the window or source issue and rerun Bronze.
- Silver rollback restores the prior compacted `macro_observations.parquet` version or reruns Silver from a known-good
  Bronze manifest. Do not delete quarantine rows during rollback.
- Gold rollback must restore the previous Gold macro frame and reapply `gold.regime_macro_inputs_daily` through the Gold
  job path, not manual ad hoc table truncation. After rollback, rerun the coverage summary and missing macro/VIX queries.
- If a bad macro frame reached `gold-regime-job`, hold further regime publication, restore the macro frame first, then
  rerun `gold-regime-job` so `gold.regime_inputs_daily`, `gold.regime_history`, `gold.regime_latest`, and
  `gold.regime_transitions` are rebuilt from corrected inputs.
- Resume scheduled regime publication only after the post-backfill gates pass and the latest manual regime run completes
  without an input-readiness fast-fail.

## Operations

Configuration:

- Use explicit configured target series rather than open-ended FRED discovery.
- Keep the default target set to `DGS2,DGS10,BAMLH0A0HYM2`.
- Keep FRED API keys in runtime configuration only. Do not persist keys in raw metadata, manifests, logs, or docs.

Monitoring:

- Track Bronze source success/failure by `series_id`.
- Track Silver latest valid observation date by `field_name`.
- Alert when all three target series have no valid rows in a run.
- Alert when any target series is stale beyond the expected business-day lag.
- Include raw path and run ids in diagnostics so operators can replay a single source window.

Rollback:

- Bronze is append-friendly and should not require destructive rollback.
- Silver rollback should republish the prior compacted dataset version or restore from the previous successful output path.
- Do not delete quarantined rows during rollback; keep them available for root-cause analysis.

Security:

- Redact FRED API keys and request authorization details.
- Store only sanitized request metadata.
- Treat raw provider payloads as operational data, not as a public contract.

## Acceptance Evidence for AB#1009

This document defines the local-only schema, lineage, Gold handoff, and validation path needed for the existing
economic catalyst feed to land FRED macro observations into `gold.regime_macro_inputs_daily` for regime consumption.
