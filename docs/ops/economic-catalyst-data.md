# Economic Catalyst Data

The `economic_catalyst_data` domain ingests official macro calendars, structured vendor releases, and multi-vendor headline metadata into Bronze, Silver, Gold, and Postgres serving surfaces.

## Scope

- Official schedule and release sources: FRED, BLS, BEA, Federal Reserve, Treasury, ECB, BOE, BOJ.
- Structured vendor overlays: Nasdaq Data Link table mappings configured through `ECONOMIC_CATALYST_NASDAQ_TABLES` and Alpha Vantage economic indicators configured through `ECONOMIC_CATALYST_ALPHA_VANTAGE_INDICATORS`.
- Headline overlays: Massive primary, Alpaca and Alpha Vantage secondary.
- Bronze selects sources from concrete runtime configuration: default official URLs, configured API credentials, and Nasdaq table mappings when present.
- Postgres stores structured event surfaces plus headline metadata only. Raw payloads and full article text remain in Bronze storage.

## Storage Layout

- Bronze raw payloads: `${AZURE_CONTAINER_BRONZE}/${AZURE_FOLDER_ECONOMIC_CATALYST}/runs/<run-id>/raw/...`
- Silver canonical snapshots: `${AZURE_CONTAINER_SILVER}/${AZURE_FOLDER_ECONOMIC_CATALYST}/*.parquet`
- Silver source-state snapshots: `${AZURE_CONTAINER_SILVER}/${AZURE_FOLDER_ECONOMIC_CATALYST}/_state/*.parquet`
- Silver staged checkpoints: `${AZURE_CONTAINER_SILVER}/${AZURE_FOLDER_ECONOMIC_CATALYST}/_state/staged/*.json`
- Gold serving snapshots: `${AZURE_CONTAINER_GOLD}/${AZURE_FOLDER_ECONOMIC_CATALYST}/*.parquet`
- Domain metadata artifact: `${AZURE_FOLDER_ECONOMIC_CATALYST}/_metadata/domain.json`

Macro observation design for FRED regime-input source series is documented in [`economic-catalyst-macro-observations.md`](economic-catalyst-macro-observations.md). That lane covers Bronze raw FRED landing, Silver normalized macro observations, the Gold daily macro frame, and `gold.regime_macro_inputs_daily` Postgres serving.

## Cadence

- Bronze job runs every 30 minutes on weekdays with `replicaRetryLimit: 3`.
- The Bronze runtime applies per-source cadences by default. Official calendar feeds default to daily, Treasury auction XML defaults to every 12 hours, FRED and Nasdaq tables default to hourly, Alpha Vantage economic indicators default to daily, and headline feeds default to every 15 minutes.
- `ECONOMIC_CATALYST_GENERAL_POLL_MINUTES` is retained for the legacy full/hot-window selection path when `ECONOMIC_CATALYST_DISABLE_CADENCE=true`.
- `ECONOMIC_CATALYST_DISABLED_SOURCES` and `ECONOMIC_CATALYST_ENABLED_SOURCES` provide runtime source kill switches. The current template disables `bls_release_calendar`, `massive_news`, and `alpaca_news` because recent production runs showed provider-side 403/400 failures.
- Bronze manifests include `batches[]` entries with `{source, dataset, contentHash, changed, canonicalPath}`. Unchanged source payloads reuse the prior canonical raw path and are marked `changed=false`, so Silver does not reprocess them.
- Silver and Gold are manual-trigger jobs chained from the prior layer.

## Postgres Tables

- `core.economic_catalyst_source_state`
- `gold.economic_catalyst_events`
- `gold.economic_catalyst_event_versions`
- `gold.economic_catalyst_headlines`
- `gold.economic_catalyst_headline_versions`
- `gold.economic_catalyst_mentions`
- `gold.economic_catalyst_entity_daily`
- `gold.regime_macro_inputs_daily`

Serving views:

- `gold.economic_catalyst_calendar_by_date`
- `gold.economic_catalyst_releases_by_date`
- `gold.economic_catalyst_headlines_by_date`
- `gold.economic_catalyst_entity_daily_by_date`

## Precedence

- Official publishers win for event existence, schedule timing, cancellations, and official release values.
- Structured vendors win for consensus, previous, and revised-previous fields when present.
- Massive wins for headline metadata when duplicate coverage exists. Alpaca and Alpha Vantage remain secondary sources.
- Headlines never create structured macro events on their own.

## Operations

- Configure cadence, source URLs, credentials, Nasdaq table mappings, and Alpha Vantage indicator functions from `.env.web` using the `ECONOMIC_CATALYST_*` contract surface.
- Keep Bronze storage from `2024-01-01` forward. Delete older raw runs only after a cutoff-guarded enumeration confirms they are older than that retention boundary.
- Bronze uses `ECONOMIC_CATALYST_JOB_MODE=incremental` for scheduled runs. Set `ECONOMIC_CATALYST_JOB_MODE=historical_backfill` with `ECONOMIC_CATALYST_BACKFILL_START_DATE` to widen structured and headline source windows; `ECONOMIC_CATALYST_BACKFILL_END_DATE` is optional and `ECONOMIC_CATALYST_BACKFILL_WINDOW_DAYS` controls headline query chunking.
- Silver drains large Bronze backlogs in bounded replay windows. `SILVER_ECONOMIC_CATALYST_MAX_BLOBS_PER_RUN` defaults to `100`, `SILVER_ECONOMIC_CATALYST_RUN_BUDGET_SECONDS` defaults to `13800`, and `SILVER_ECONOMIC_CATALYST_MAX_CANDIDATE_BYTES` defaults to `256MiB`.
- Silver now stages one Bronze blob at a time under `_state/staged`, checkpoints watermarks and processed-state per blob, and publishes canonical Silver outputs only after the staged backlog is fully compacted. `status=partial_checkpoint` exits are healthy progress markers and do not trigger Gold.
- Validate `ECONOMIC_CATALYST_NASDAQ_TABLES` against the entitled table schema before supplying mappings.
- Source failure details in logs and manifests are sanitized. Optional source outages are recorded as warnings when at least one selected source succeeds. Retryable official-source outages are also downgraded to warnings when the last successful payload for that official source is still within the Bronze stale-grace window; `fred_releases` uses a longer seven-day grace because it is a schedule feed. Bronze also records per-source attempt state and temporarily backs off re-attempts for retryable failures until the source cadence window elapses again. The Bronze run still fails when no sources are configured, when selected sources fail without a prior payload to fall back to, or when selected official sources are stale and all fail together.
- Failed Bronze runs do not update the `bronze_economic_catalyst_data` last-success marker, so downstream monitoring should use the latest manifest and job exit code instead of assuming a fresh success watermark.
- Expect quarantine rows when a source payload cannot be normalized or reconciled. Quarantined rows stay out of Gold and Postgres.
- Gold uses staged Postgres apply. The serving replica advances only after all target tables apply successfully.
- Gold emits `gold_economic_catalyst_regime_macro_coverage` before Postgres apply. Treat `status=empty` as a hard
  blocker for `gold-regime-job`; treat `status=partial` as acceptable only when `complete_rows` is still outside the
  intended regime validation window, such as the first 19 observations before `hy_oas_z_20d` exists.
