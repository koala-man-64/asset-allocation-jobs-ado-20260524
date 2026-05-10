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

## Evidence

Release publishes `jobs-release/release-manifest.json`. Deploy publishes `jobs-deploy-evidence` with previous images, redacted rendered manifests, and deploy provenance.
