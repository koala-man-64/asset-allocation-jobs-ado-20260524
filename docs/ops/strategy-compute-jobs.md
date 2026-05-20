# Strategy Compute Jobs

## Classification

`strategy-compute` is the workflow category for jobs that compute strategy state rather than move data through the medallion pipeline.

| ACA job | category | key | role | trigger owner |
| --- | --- | --- | --- | --- |
| `gold-regime-job` | `strategy-compute` | `regime` | `publish` | `schedule` |
| `platinum-rankings-job` | `strategy-compute` | `rankings` | `materialize` | `control-plane` |
| `backtests-job` | `strategy-compute` | `backtests` | `execute` | `control-plane` |
| `backtests-reconcile-job` | `operational-support` | `backtests` | `reconcile` | `reconciler` |
| `results-reconcile-job` | `operational-support` | `results-reconcile` | `reconcile` | `reconciler` |
| `failed-job-recovery-job` | `operational-support` | `failed-job-recovery` | `recover` | `reconciler` |

Regime writes gold outputs and rankings write platinum outputs, but neither job is classified as a medallion data-pipeline stage.

## Metadata Source

Each `deploy/job_*.yaml` manifest declares:

- `job-category`
- `job-key`
- `job-role`
- `trigger-owner`

Deploy rendering validates those tags before applying ACA resources. The control-plane reads ACA tags, validates them against the runtime-common catalog, and exposes normalized API fields: `jobCategory`, `jobKey`, `jobRole`, `triggerOwner`, `metadataSource`, and `metadataStatus`.

If tags are missing on an already-deployed cataloged job, system health uses `metadataStatus=fallback`. If tags are present but wrong, system health uses `metadataStatus=invalid` and deployment validation blocks the same manifest.

## Regime Publication Signal

`gold-regime-job` no longer uses `TRIGGER_NEXT_JOB_NAME` to chain into results reconciliation. After publishing regime DB rows and artifacts, it records a durable control-plane signal:

- key: `jobKey + sourceFingerprint`
- initial state: `pending`
- duplicate fingerprint: coalesces into the existing row
- prior `error` state: requeues to `pending`
- `processed` state: preserved

The signal metadata is typed and limited to the published regime window, row counts, active models, artifact path, and producer job name. The signal POST is retried a small bounded number of times by runtime-common; a final failure is not reported as clean job success and prevents success watermarks, health markers, and last-success markers from being written.

`results-reconcile-job` is the operational-support sweeper. It runs every 30 minutes, claims pending signals with a lease, marks successful batches `processed`, and schedules retry after transient errors.

## Failed Job Recovery

`failed-job-recovery-job` is the operational-support ACA watchdog. It runs every 10 minutes, lists executions for the configured `FAILED_JOB_RECOVERY_TARGET_JOBS`, skips itself and `FAILED_JOB_RECOVERY_EXCLUDED_JOBS`, and starts only jobs whose latest execution is terminal failed, ended, and not already present in the common-container ledger.

The watchdog needs the custom ACA starter role with job read, execution read, job start, and job stop permissions plus `Storage Blob Data Contributor` on the storage account used by `AZURE_CONTAINER_COMMON`. Rollback is operational: remove a target from `FAILED_JOB_RECOVERY_TARGET_JOBS` or add it to `FAILED_JOB_RECOVERY_EXCLUDED_JOBS`, then redeploy or roll back the jobs image. Keep the ledger unless old failed executions should intentionally become eligible again.

## Regime Runtime Dependencies

`gold-regime-job` requires `POSTGRES_DSN`, `AZURE_STORAGE_CONNECTION_STRING`, `AZURE_CONTAINER_GOLD`, `AZURE_CONTAINER_COMMON`, `ASSET_ALLOCATION_API_BASE_URL`, `ASSET_ALLOCATION_API_SCOPE`, and `ASSET_ALLOCATION_API_TIMEOUT_SECONDS`. It also renders `GOLD_REGIME_INPUT_READINESS_RETRY_ATTEMPTS`, `GOLD_REGIME_INPUT_READINESS_RETRY_SLEEP_SECONDS`, and `STRATEGY_PUBLICATION_SIGNAL_ATTEMPTS` so deployed behavior matches the documented defaults.

Before scheduled regime publication, upstream jobs must have made `gold.market_data`, `gold.regime_macro_inputs_daily`, and `gold.economic_catalyst_entity_daily` readable in Postgres. The economic catalyst Gold job should report `gold_economic_catalyst_regime_macro_coverage status=ready` or a non-zero `complete_rows` count for the intended validation window before operators manually start regime publication. After publication, the downstream contract is the durable reconcile signal plus the scheduled `results-reconcile-job`; do not restore direct job chaining.

## Rollback

Rollback does not require data rollback. ACA job names and operator aliases are unchanged.

If the new signal endpoint or scheduled reconciler is unhealthy:

1. Roll back the jobs image to the previous digest.
2. Keep the signal table in place; it is additive.
3. Start `results-reconcile-job` manually for repair with `python scripts\ops\trigger_job.py --job results-reconcile --resource-group AssetAllocationRG`.
4. Do not reintroduce `TRIGGER_NEXT_JOB_NAME` unless the whole release train is being rolled back to the pre-`strategy-compute` contract set.

## Validation

- `python scripts/run_quality_gate.py test-platinum-rankings`
- `python scripts/run_quality_gate.py test-fast`
- `python -m pytest tests/tasks/test_failed_job_recovery.py tests/test_workflow_runtime_ownership.py tests/test_workflow_scripts.py -q`
- `python -m pytest tests/tasks/common/test_regime_publication.py tests/tasks/test_gold_regime_data.py -q`
- `python -m pytest tests/test_postgres_migrations.py::test_strategy_publication_reconcile_migration_creates_idempotent_signal_table -q`
