from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import textwrap

import pytest


SHARED_PROVISIONERS = (
    "configure_cost_guardrails.ps1",
    "provision_azure.ps1",
    "provision_azure_interactive.ps1",
    "provision_azure_postgres.ps1",
    "provision_entra_oidc.ps1",
    "validate_acr_pull.ps1",
    "validate_azure_permissions.ps1",
)


def repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def test_jobs_repo_does_not_ship_shared_azure_provisioners() -> None:
    scripts_dir = repo_root() / "scripts"
    for name in SHARED_PROVISIONERS:
        assert not (scripts_dir / name).exists(), f"jobs repo must not own shared provisioner {name}"


def test_jobs_repo_keeps_repo_local_env_bootstrap_scripts() -> None:
    scripts_dir = repo_root() / "scripts"
    assert (scripts_dir / "setup-env.ps1").exists()
    assert (scripts_dir / "sync-all-to-azure-devops.ps1").exists()


def test_delete_all_jobs_discovers_aca_jobs_dynamically() -> None:
    text = (repo_root() / "scripts" / "delete_all_jobs.ps1").read_text(encoding="utf-8")

    assert "az containerapp job list" in text
    assert 'Get-ChildItem -LiteralPath $ManifestDir -Filter "job_*.yaml"' in text
    assert "function Resolve-JobNames" in text
    assert "SupportsShouldProcess" in text
    assert '"bronze-market-job"' not in text
    assert '"gold-regime-job"' not in text
    assert '"results-reconcile-job"' not in text


def _powershell_executable() -> str:
    executable = shutil.which("pwsh") or shutil.which("powershell") or shutil.which("powershell.exe")
    if not executable:
        pytest.skip("PowerShell is required for ensure_job_start_rbac.ps1 behavior tests")
    return executable


def _install_mock_az(tmp_path: Path) -> tuple[Path, Path]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls_path = tmp_path / "az-calls.jsonl"
    mock_py = tmp_path / "mock_az.py"
    mock_py.write_text(
        textwrap.dedent(
            """
            from __future__ import annotations

            import json
            import os
            import sys

            args = sys.argv[1:]
            with open(os.environ["MOCK_AZ_CALLS"], "a", encoding="utf-8") as handle:
                handle.write(json.dumps(args) + "\\n")

            role_definitions = os.environ.get("MOCK_AZ_ROLE_DEFINITIONS", "").strip()

            if args[:3] == ["storage", "account", "show"]:
                print("/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Storage/storageAccounts/account")
            elif args[:3] == ["role", "definition", "list"]:
                if role_definitions and "--query" in args:
                    print(json.loads(role_definitions)[0]["id"])
                elif role_definitions:
                    print(role_definitions)
                else:
                    print("")
            elif args[:3] == ["role", "definition", "create"]:
                print("")
            elif args[:3] == ["role", "definition", "update"]:
                print("")
            elif args[:3] == ["containerapp", "job", "show"]:
                print(os.environ["MOCK_AZ_JOB_RESOURCE"])
            elif args[:3] == ["role", "assignment", "list"]:
                print("0")
            elif args[:3] == ["role", "assignment", "create"]:
                print("{}")
            else:
                print("unexpected az args: " + json.dumps(args), file=sys.stderr)
                raise SystemExit(44)
            """
        ).strip()
        + "\n",
        encoding="utf-8",
    )

    if os.name == "nt":
        wrapper = bin_dir / "az.cmd"
        wrapper.write_text(f'@echo off\r\n"{sys.executable}" "{mock_py}" %*\r\n', encoding="utf-8")
    else:
        wrapper = bin_dir / "az"
        wrapper.write_text(f'#!/usr/bin/env sh\nexec "{sys.executable}" "{mock_py}" "$@"\n', encoding="utf-8")
        wrapper.chmod(wrapper.stat().st_mode | stat.S_IXUSR)

    return bin_dir, calls_path


def _run_rbac_script(
    tmp_path: Path,
    job_resource: dict,
    *,
    role_definitions: list[dict] | None = None,
) -> tuple[subprocess.CompletedProcess[str], list[list[str]]]:
    powershell = _powershell_executable()
    bin_dir, calls_path = _install_mock_az(tmp_path)
    env_file = tmp_path / ".env"
    env_file.write_text("", encoding="utf-8")

    env = os.environ.copy()
    env["PATH"] = str(bin_dir) + os.pathsep + env.get("PATH", "")
    env["MOCK_AZ_CALLS"] = str(calls_path)
    env["MOCK_AZ_JOB_RESOURCE"] = json.dumps(job_resource)
    if role_definitions is not None:
        env["MOCK_AZ_ROLE_DEFINITIONS"] = json.dumps(role_definitions)
    for key in ("AZURE_CLIENT_ID", "JOB_RUNTIME_IDENTITY_CLIENT_ID", "JOB_RUNTIME_IDENTITY_RESOURCE_ID"):
        env.pop(key, None)

    completed = subprocess.run(
        [
            powershell,
            "-NoProfile",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(repo_root() / "scripts" / "ensure_job_start_rbac.ps1"),
            "-ResourceGroup",
            "rg",
            "-JobName",
            "intraday-monitor-job",
            "-SubscriptionId",
            "sub",
            "-StorageAccountName",
            "account",
            "-EnvFile",
            str(env_file),
        ],
        cwd=repo_root(),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    calls = [json.loads(line) for line in calls_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    return completed, calls


def _multi_identity_job_resource(*, include_runtime_client_env: bool) -> dict:
    env_items = [{"name": "LOG_LEVEL", "value": "INFO"}]
    if include_runtime_client_env:
        env_items.append({"name": "AZURE_CLIENT_ID", "value": "runtime-client"})
    return {
        "identity": {
            "type": "UserAssigned",
            "userAssignedIdentities": {
                "/ids/acr-pull": {"clientId": "pull-client", "principalId": "pull-principal"},
                "/ids/runtime": {"clientId": "runtime-client", "principalId": "runtime-principal"},
            },
        },
        "properties": {"template": {"containers": [{"env": env_items}]}},
    }


def test_job_start_rbac_grants_roles_to_runtime_identity_from_container_client_id(tmp_path: Path) -> None:
    completed, calls = _run_rbac_script(
        tmp_path,
        _multi_identity_job_resource(include_runtime_client_env=True),
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    role_assignment_creates = [call for call in calls if call[:3] == ["role", "assignment", "create"]]
    assert len(role_assignment_creates) == 2
    assert all(call[call.index("--assignee-object-id") + 1] == "runtime-principal" for call in role_assignment_creates)
    assert all("pull-principal" not in call for call in role_assignment_creates)
    assert "Resolved job runtime identity" in completed.stdout
    assert "clientId=runtime-client" in completed.stdout


def test_job_start_rbac_fails_multi_identity_job_without_runtime_identity_hint(tmp_path: Path) -> None:
    completed, calls = _run_rbac_script(
        tmp_path,
        _multi_identity_job_resource(include_runtime_client_env=False),
    )

    assert completed.returncode != 0
    combined_output = completed.stdout + completed.stderr
    assert "no runtime identity could be resolved" in combined_output
    assert "AZURE_CLIENT_ID or" in combined_output
    assert "JOB_RUNTIME_IDENTITY_RESOURCE_ID" in combined_output
    assert not any(call[:3] == ["role", "assignment", "create"] for call in calls)


def test_job_start_rbac_updates_existing_custom_role_with_lowercase_description(tmp_path: Path) -> None:
    completed, calls = _run_rbac_script(
        tmp_path,
        _multi_identity_job_resource(include_runtime_client_env=True),
        role_definitions=[
            {
                "id": "/subscriptions/sub/providers/Microsoft.Authorization/roleDefinitions/custom-role",
                "description": "old",
                "permissions": [{"actions": ["Microsoft.App/jobs/read"]}],
                "assignableScopes": ["/subscriptions/sub/resourceGroups/rg"],
            }
        ],
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert any(call[:3] == ["role", "definition", "update"] for call in calls)
    assert not any(call[:3] == ["role", "definition", "create"] for call in calls)
