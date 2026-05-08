# Azure DevOps CI/CD

Jobs now use Azure Pipelines for quality, image release, and production deployment.

## Pipelines

- `azure-pipelines/quality.yml`: PR and `main` validation, ruff, pytest, dependency compatibility, Docker build, and scheduled security governance.
- `azure-pipelines/release.yml`: release-triggered or manual ACR publish gated by `prod-acr-release`.
- `azure-pipelines/deploy-prod.yml`: deploys from the retained `jobs-release` artifact or a manually supplied immutable digest, gated by `prod-jobs`.

## Orchestration

- Runtime-common release triggers jobs compatibility/release checks through a pipeline resource.
- Jobs deploy is triggered by jobs release or a manual immutable digest input.
- Control-plane release no longer dispatches jobs deploy.

## Evidence

Release publishes `jobs-release/release-manifest.json`. Deploy publishes `jobs-deploy-evidence` with previous images, redacted rendered manifests, and deploy provenance.
