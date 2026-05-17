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

## Backfill and Regime Validation

Initial production recovery should run the economic catalyst lane first, then run regime validation after Postgres
contains the Gold macro frame. The expected sequence is:

1. Run `bronze-economic-catalyst-job` with a backfill window that includes at least `2024-01-01` through the current
   date, and confirm `fred_macro_observations` succeeds for `DGS2`, `DGS10`, and `BAMLH0A0HYM2`.
2. Run `silver-economic-catalyst-job` and confirm `macro_observations.parquet` contains valid rows for all three
   mapped fields.
3. Run `gold-economic-catalyst-job` and confirm the console log includes
   `gold_economic_catalyst_regime_macro_coverage status=ready` or, at minimum, `complete_rows` greater than zero for
   the live date range required by regime.
4. Confirm `POSTGRES_DSN` was configured for the Gold job and `gold.regime_macro_inputs_daily` was replaced.
5. Run `gold-regime-job` manually for validation or wait for the next scheduled run after the Gold apply completes.

Validation SQL:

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

The `hy_oas_z_20d` field requires 20 valid high-yield spread observations before it becomes non-null. A short or
single-day replay can therefore be `partial` even when the raw FRED feed is working. Regime validation should require a
non-zero `complete_rows` count for the intended live window, not merely non-empty `rate_2y` or `rate_10y` rows.

`gold-economic-catalyst-job` should not directly chain into `gold-regime-job`. Regime is a `strategy-compute` job with
its own schedule and durable publication signal. The operational dependency is data readiness: Gold economic catalyst
must populate `gold.regime_macro_inputs_daily` before the scheduled or manually triggered regime publication starts.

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
