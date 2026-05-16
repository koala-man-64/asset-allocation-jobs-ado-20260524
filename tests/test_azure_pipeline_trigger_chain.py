from __future__ import annotations

from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
MAIN_PIPELINE_TRIGGER = "      trigger:\n        branches:\n          include:\n            - main"


def read(path: str) -> str:
    return (REPO_ROOT / path).read_text(encoding="utf-8")


def pipeline_resource_block(text: str, alias: str) -> str:
    marker = f"    - pipeline: {alias}\n"
    start = text.index(marker)
    next_resource = text.find("\n    - pipeline:", start + len(marker))
    next_section = text.find("\npool:", start + len(marker))
    candidates = [idx for idx in (next_resource, next_section) if idx != -1]
    end = min(candidates) if candidates else len(text)
    return text[start:end]


def test_release_is_triggered_by_jobs_quality_only() -> None:
    release = read("azure-pipelines/release.yml")

    assert "\ntrigger: none\npr: none\n" in release
    assert release.count(MAIN_PIPELINE_TRIGGER) == 1
    assert "source: asset-allocation-jobs-quality" in pipeline_resource_block(release, "jobsQuality")
    assert MAIN_PIPELINE_TRIGGER in pipeline_resource_block(release, "jobsQuality")


def test_runtime_common_release_resource_is_not_a_trigger() -> None:
    release = read("azure-pipelines/release.yml")
    runtime_common = pipeline_resource_block(release, "runtimeCommonRelease")

    assert "source: asset-allocation-runtime-common-release" in runtime_common
    assert "      trigger: none" in runtime_common


def test_release_manifest_uses_current_definition_id_variable_only() -> None:
    release = read("azure-pipelines/release.yml")

    assert 'os.environ.get("SYSTEM_DEFINITIONID")' in release
    assert "BUILD_DEFINITIONID" not in release


def test_deploy_is_triggered_by_jobs_release_only() -> None:
    deploy = read("azure-pipelines/deploy-prod.yml")

    assert "\ntrigger: none\npr: none\n" in deploy
    assert "\nparameters:\n" not in deploy
    assert "MANUAL_IMAGE_DIGEST" not in deploy
    assert "MANUAL_RELEASE_SOURCE_SHA" not in deploy
    assert "manual-digest" not in deploy
    assert "rollback_reason" not in deploy
    assert deploy.count(MAIN_PIPELINE_TRIGGER) == 1
    assert "source: asset-allocation-jobs-release" in pipeline_resource_block(deploy, "jobsRelease")
    assert MAIN_PIPELINE_TRIGGER in pipeline_resource_block(deploy, "jobsRelease")


def test_deploy_maps_key_vault_secret_names_to_runtime_env_names() -> None:
    deploy = read("azure-pipelines/deploy-prod.yml")

    assert "AZURE_STORAGE_CONNECTION_STRING: $(AZURE-STORAGE-CONNECTION-STRING)" in deploy
    assert "POSTGRES_DSN: $(POSTGRES-DSN)" in deploy
    assert "ASSET_ALLOCATION_API_SCOPE: $(ASSET-ALLOCATION-API-SCOPE)" in deploy
    assert "ALPHA_VANTAGE_API_KEY: $(ALPHA-VANTAGE-API-KEY)" in deploy


def test_shared_package_prerequisite_stages_precede_dependent_workflows() -> None:
    workflows = {
        "azure-pipelines/quality.yml": "Quality",
        "azure-pipelines/security.yml": "Security",
        "azure-pipelines/release.yml": "Release",
    }

    for path, dependent_stage in workflows.items():
        text = read(path)
        assert "- stage: ContractsPrerequisite" in text
        assert "- stage: RuntimeCommonPrerequisite" in text
        assert f"- stage: {dependent_stage}" in text
        assert "dependsOn: ContractsPrerequisite" in text
        assert "dependsOn: RuntimeCommonPrerequisite" in text
        assert "asset-allocation-contracts" in text
        assert "asset-allocation-runtime-common" in text
        assert text.index("- stage: ContractsPrerequisite") < text.index("- stage: RuntimeCommonPrerequisite")
        assert text.index("- stage: RuntimeCommonPrerequisite") < text.index(f"- stage: {dependent_stage}")


def test_deploy_prerequisite_stages_use_release_artifact_before_prod_gate() -> None:
    deploy = read("azure-pipelines/deploy-prod.yml")

    assert "- stage: ContractsPrerequisite" in deploy
    assert "- stage: RuntimeCommonPrerequisite" in deploy
    assert "- stage: DeployProd" in deploy
    assert "version_matrix.contracts" in deploy
    assert "version_matrix.runtime_common" in deploy
    assert 'artifact: jobs-release' in deploy
    assert deploy.index("- stage: ContractsPrerequisite") < deploy.index("- stage: RuntimeCommonPrerequisite")
    assert deploy.index("- stage: RuntimeCommonPrerequisite") < deploy.index("- stage: DeployProd")
    assert deploy.index("- stage: DeployProd") < deploy.index("environment: prod-jobs")
