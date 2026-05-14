# Azure DevOps CI/CD

Jobs now use Azure Pipelines for quality, image release, and production deployment.

## Pipelines

- `azure-pipelines/quality.yml`: PR and `main` validation, ruff, pytest, dependency compatibility, Docker build, and scheduled security governance.
- `azure-pipelines/release.yml`: quality-triggered ACR publish gated by `prod-acr-release`.
- `azure-pipelines/deploy-prod.yml`: deploys from the retained `jobs-release` artifact or a manually supplied immutable digest, gated by `prod-jobs`.

## Orchestration

- Jobs release is driven only by the `asset-allocation-jobs-quality` pipeline resource after successful `main` quality checks.
- Runtime-common release remains a non-triggering pipeline resource gate for release-train safety.
- Jobs deploy is triggered by jobs release or a manual immutable digest input.
- Control-plane release no longer dispatches jobs deploy.

## Package Prerequisites

Jobs depends on both `asset-allocation-contracts` and `asset-allocation-runtime-common`. Quality, security, and release now expose `ContractsPrerequisite` followed by `RuntimeCommonPrerequisite` before validation or image publication.

Deploy keeps production approval separate. For normal release-driven deploys, prerequisite stages validate `jobs-release/release-manifest.json` contains `version_matrix.contracts` and `version_matrix.runtime_common` before entering `prod-jobs`. Manual digest deploys skip release-manifest package checks but still require `releaseSourceSha` so rollback provenance remains auditable.

Recovery order for prerequisite failures is upstream-first: publish contracts first, publish runtime-common second, rerun jobs quality/release third, then deploy.

## Evidence

Release publishes `jobs-release/release-manifest.json`. Deploy publishes `jobs-deploy-evidence` with previous images, redacted rendered manifests, and deploy provenance.

Deploy also stamps every production Container App Job with non-secret Azure resource tags used by System Status deployed-version monitoring:

- `aa_repo=asset-allocation-jobs`
- `aa_environment=prod`
- `aa_source_sha` / `aa_release_source_sha`
- `aa_image_digest`
- `aa_release_pipeline`, `aa_release_run_id`, `aa_release_run_number`
- `aa_deploy_pipeline`, `aa_deploy_run_id`, `aa_deploy_run_number`

The live Azure tags are the source of truth for what version is deployed. Pipeline runs and deploy evidence artifacts are comparison evidence for operators and tests; they do not replace the live resource stamp.
