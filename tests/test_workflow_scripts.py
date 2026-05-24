from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
import subprocess
import tomllib
from types import ModuleType

import pytest
import yaml


def repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def repo_shared_versions() -> tuple[str, str]:
    pyproject = tomllib.loads((repo_root() / "pyproject.toml").read_text(encoding="utf-8"))
    dependencies: dict[str, str] = {}
    for dependency in pyproject["project"]["dependencies"]:
        if dependency.startswith("asset-allocation-"):
            name, version = dependency.split("==", 1)
            dependencies[name] = version
    return dependencies["asset-allocation-contracts"], dependencies["asset-allocation-runtime-common"]


CURRENT_CONTRACTS_VERSION, CURRENT_RUNTIME_COMMON_VERSION = repo_shared_versions()


def recent_utc_timestamp(*, days_ago: int = 1) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=days_ago)).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_module(relative_path: str, module_name: str) -> ModuleType:
    path = repo_root() / relative_path
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise AssertionError(f"Could not load module from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def unsigned_jwt(payload: dict[str, object]) -> str:
    header = {"alg": "none", "typ": "JWT"}

    def encode_json(value: dict[str, object]) -> str:
        raw = json.dumps(value, separators=(",", ":")).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

    return f"{encode_json(header)}.{encode_json(payload)}.signature"


def test_install_jobs_dependencies_relies_on_requirement_files_and_editables(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/install_jobs_dependencies.py", "install_jobs_dependencies")
    commands: list[list[str]] = []
    monkeypatch.setattr(module, "run", lambda command: commands.append(list(command)))
    monkeypatch.setattr(module.sys, "executable", "/python")

    module.install_jobs_dependencies(
        jobs_path=tmp_path,
        requirement_paths=[Path("requirements.lock.txt")],
        include_dev_lockfile=True,
        editable_paths=[Path("asset-allocation-runtime-common/python")],
        editable_no_deps_paths=[Path("asset-allocation-jobs")],
        pip_check=True,
    )

    assert commands == [
        ["/python", "-m", "pip", "install", "--upgrade", "pip"],
        ["/python", "-m", "pip", "install", "-r", "requirements.lock.txt"],
        ["/python", "-m", "pip", "install", "-r", str(tmp_path / "requirements-dev.lock.txt")],
        ["/python", "-m", "pip", "install", "-e", str(Path("asset-allocation-runtime-common/python"))],
        ["/python", "-m", "pip", "install", "-e", str(Path("asset-allocation-jobs")), "--no-deps"],
        ["/python", "-m", "pip", "check"],
    ]


def test_pin_contracts_version_updates_dependency_manifests(tmp_path: Path) -> None:
    module = load_module("scripts/workflows/pin_contracts_version.py", "pin_contracts_version")
    (tmp_path / "pyproject.toml").write_text('asset-allocation-contracts==0.1.0"\n', encoding="utf-8")
    (tmp_path / "requirements.txt").write_text("asset-allocation-contracts==0.1.0\n", encoding="utf-8")
    (tmp_path / "requirements.lock.txt").write_text("asset-allocation-contracts==0.1.0\n", encoding="utf-8")

    module.pin_contracts_version(repo_root=tmp_path, contracts_version="9.9.9")

    assert 'asset-allocation-contracts==9.9.9"' in (tmp_path / "pyproject.toml").read_text(encoding="utf-8")
    assert "asset-allocation-contracts==9.9.9" in (tmp_path / "requirements.txt").read_text(encoding="utf-8")
    assert "asset-allocation-contracts==9.9.9" in (tmp_path / "requirements.lock.txt").read_text(encoding="utf-8")


def test_render_and_apply_job_manifests_blocks_invalid_metadata() -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    rendered = """
location: East US
name: gold-regime-job
type: Microsoft.App/jobs
tags:
  job-category: data-pipeline
  job-key: regime
  job-role: publish
  trigger-owner: schedule
"""

    with pytest.raises(SystemExit, match="invalid job metadata tags"):
        module.ensure_manifest_metadata_valid(
            manifest_path=Path("deploy/job_gold_regime_data.yaml"),
            rendered_text=rendered,
        )


def test_validate_repo_shared_dependency_compatibility_uses_pyproject_pins(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module(
        "scripts/workflows/validate_shared_dependency_compatibility.py",
        "validate_shared_dependency_compatibility",
    )
    (tmp_path / "pyproject.toml").write_text(
        "\n".join(
            [
                "[project]",
                (
                    "dependencies = ["
                    f'"asset-allocation-contracts=={CURRENT_CONTRACTS_VERSION}", '
                    f'"asset-allocation-runtime-common=={CURRENT_RUNTIME_COMMON_VERSION}"'
                    "]"
                ),
                "",
            ]
        ),
        encoding="utf-8",
    )
    commands: list[list[str]] = []

    def fake_run(command, check, text, capture_output):
        commands.append(list(command))
        return subprocess.CompletedProcess(command, 0, stdout="ok", stderr="")

    monkeypatch.setattr(module.subprocess, "run", fake_run)
    monkeypatch.setattr(
        module.importlib.metadata,
        "version",
        lambda package_name: {
            "asset-allocation-contracts": CURRENT_CONTRACTS_VERSION,
            "asset-allocation-runtime-common": CURRENT_RUNTIME_COMMON_VERSION,
        }[package_name],
    )

    versions = module.validate_repo_shared_dependency_compatibility(repo_root=tmp_path, python_exe="/python")

    assert versions == (CURRENT_CONTRACTS_VERSION, CURRENT_RUNTIME_COMMON_VERSION)
    assert commands == [
        [
            "/python",
            "-m",
            "pip",
            "install",
            "--dry-run",
            "--ignore-installed",
            f"asset-allocation-contracts=={CURRENT_CONTRACTS_VERSION}",
            f"asset-allocation-runtime-common=={CURRENT_RUNTIME_COMMON_VERSION}",
        ]
    ]


def test_validate_repo_shared_dependency_compatibility_fails_when_active_versions_drift(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module(
        "scripts/workflows/validate_shared_dependency_compatibility.py",
        "validate_shared_dependency_compatibility",
    )
    (tmp_path / "pyproject.toml").write_text(
        "\n".join(
            [
                "[project]",
                (
                    "dependencies = ["
                    f'"asset-allocation-contracts=={CURRENT_CONTRACTS_VERSION}", '
                    f'"asset-allocation-runtime-common=={CURRENT_RUNTIME_COMMON_VERSION}"'
                    "]"
                ),
                "",
            ]
        ),
        encoding="utf-8",
    )

    def fake_run(command, check, text, capture_output):
        return subprocess.CompletedProcess(command, 0, stdout="ok", stderr="")

    def fake_version(package_name: str) -> str:
        versions = {
            "asset-allocation-contracts": CURRENT_CONTRACTS_VERSION,
            "asset-allocation-runtime-common": "0.0.0",
        }
        return versions[package_name]

    monkeypatch.setattr(module.subprocess, "run", fake_run)
    monkeypatch.setattr(module.importlib.metadata, "version", fake_version)

    with pytest.raises(SystemExit, match="Active shared package versions differ from repo pins"):
        module.validate_repo_shared_dependency_compatibility(repo_root=tmp_path, python_exe="/python")


def test_validate_shared_dependency_compatibility_surfaces_resolver_failure() -> None:
    module = load_module(
        "scripts/workflows/validate_shared_dependency_compatibility.py",
        "validate_shared_dependency_compatibility",
    )

    def fake_run(command, check, text, capture_output):
        return subprocess.CompletedProcess(command, 1, stdout="", stderr="ResolutionImpossible")

    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(module.subprocess, "run", fake_run)
    try:
        with pytest.raises(SystemExit, match="Shared package pins do not resolve together"):
            module.validate_shared_dependency_compatibility(
                python_exe="/python",
                contracts_version="2.0.0",
                runtime_common_version="2.1.0",
            )
    finally:
        monkeypatch.undo()


def test_write_release_manifest_writes_expected_shape(tmp_path: Path) -> None:
    module = load_module("scripts/workflows/write_release_manifest.py", "write_release_manifest")
    manifest = module.build_manifest(
        repo="owner/repo",
        git_sha="abc123",
        image_ref="registry/image:tag",
        image_digest="registry/image@sha256:deadbeef",
        release_run_id="42",
        release_run_attempt="1",
        created_at="2026-05-04T12:00:00Z",
        contracts_version="1.0.0",
        runtime_common_version="2.0.0",
        jobs_version="3.0.0",
    )
    output_path = tmp_path / "artifacts" / "release-manifest.json"

    module.write_release_manifest(output_path, manifest)

    written = output_path.read_text(encoding="utf-8")
    assert '"repo": "owner/repo"' in written
    assert '"artifact_kind": "container-image"' in written
    assert '"artifact_ref": "registry/image:tag"' in written
    assert '"image_digest": "registry/image@sha256:deadbeef"' in written
    assert '"release_run_id": "42"' in written
    assert '"created_at": "2026-05-04T12:00:00Z"' in written
    assert '"contracts": "1.0.0"' in written


def test_read_release_manifest_extracts_manifest_from_artifact_zip(tmp_path: Path) -> None:
    module = load_module("scripts/workflows/resolve_release_image_digest.py", "resolve_release_image_digest")
    import zipfile

    artifact_path = tmp_path / "test-release-manifest.zip"
    with zipfile.ZipFile(artifact_path, "w") as archive:
        archive.writestr(
            "release-manifest.json",
            '{"image_digest": "registry/image@sha256:deadbeef", "git_sha": "abc123"}',
        )

    manifest = module.read_release_manifest(artifact_path.read_bytes())

    assert manifest["image_digest"] == "registry/image@sha256:deadbeef"
    assert manifest["git_sha"] == "abc123"


def test_download_bytes_uses_github_api_headers(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/workflows/resolve_release_image_digest.py", "resolve_release_image_digest")
    seen_headers: dict[str, str] = {}
    seen_unredirected_headers: dict[str, str] = {}

    class FakeResponse:
        def __enter__(self) -> "FakeResponse":
            return self

        def __exit__(self, exc_type, exc, tb) -> None:
            return None

        def read(self) -> bytes:
            return b"artifact-bytes"

    def fake_urlopen(request):
        seen_headers.update(request.headers)
        seen_unredirected_headers.update(request.unredirected_hdrs)
        return FakeResponse()

    monkeypatch.setattr(module, "urlopen", fake_urlopen)

    payload = module.download_bytes("https://github.example/artifacts/11.zip", "test-token")
    normalized_headers = {key.lower(): value for key, value in seen_headers.items()}
    normalized_unredirected_headers = {key.lower(): value for key, value in seen_unredirected_headers.items()}

    assert payload == b"artifact-bytes"
    assert normalized_headers == {}
    assert normalized_unredirected_headers["accept"] == "application/vnd.github+json"
    assert normalized_unredirected_headers["authorization"] == "Bearer test-token"
    assert normalized_unredirected_headers["x-github-api-version"] == module.API_VERSION
    assert normalized_unredirected_headers["user-agent"] == module.USER_AGENT


def test_resolve_release_image_uses_latest_successful_release_artifact(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/workflows/resolve_release_image_digest.py", "resolve_release_image_digest")
    digest = "assetalloc.azurecr.io/asset-allocation-jobs@sha256:" + ("a" * 64)

    def fake_request_json(url: str, token: str) -> dict[str, object]:
        assert token == "test-token"
        if "/git/ref/heads/main" in url:
            return {"object": {"sha": "def456"}}
        if "/actions/workflows/release.yml/runs" in url:
            return {
                "workflow_runs": [
                    {"id": 10, "conclusion": "failure", "head_branch": "main"},
                    {
                        "id": 11,
                        "conclusion": "success",
                        "head_branch": "main",
                        "head_sha": "def456",
                        "run_attempt": 1,
                        "created_at": "2026-05-04T12:00:00Z",
                        "html_url": "https://github.example/runs/11",
                    },
                ]
            }
        if "/actions/runs/11/artifacts" in url:
            return {
                "artifacts": [
                    {
                        "name": "jobs-release",
                        "expired": False,
                        "archive_download_url": "https://github.example/artifacts/11.zip",
                    }
                ]
            }
        raise AssertionError(f"Unexpected GitHub API request: {url}")

    monkeypatch.setattr(module, "request_json", fake_request_json)

    import zipfile
    from io import BytesIO

    buffer = BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(
            "release-manifest.json",
            (
                '{"artifact_kind": "container-image", "repo": "owner/repo", "git_sha": "def456", '
                '"artifact_ref": "assetalloc.azurecr.io/asset-allocation-jobs:def456", '
                f'"image_digest": "{digest}", "release_run_id": "11", '
                '"release_run_attempt": "1", "created_at": "2026-05-04T12:00:00Z"}'
            ),
        )
    monkeypatch.setattr(module, "download_bytes", lambda url, token: buffer.getvalue())

    outputs = module.resolve_release_image(
        repo="owner/repo",
        branch="main",
        workflow="release.yml",
        artifact_name="jobs-release",
        token="test-token",
    )

    assert outputs["image_digest"] == digest
    assert outputs["image_source"] == "current-main-release"
    assert outputs["release_branch"] == "main"
    assert outputs["release_git_sha"] == "def456"
    assert outputs["release_run_id"] == "11"


def test_resolve_release_image_verifies_dispatch_run_provenance(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/workflows/resolve_release_image_digest.py", "resolve_release_image_digest")
    digest = "assetalloc.azurecr.io/asset-allocation-jobs@sha256:" + ("a" * 64)
    rollback_created_at = recent_utc_timestamp()

    def fake_request_json(url: str, token: str) -> dict[str, object]:
        assert token == "test-token"
        if "/git/ref/heads/main" in url:
            return {"object": {"sha": "newer-main-sha"}}
        if "/actions/runs/22/artifacts" in url:
            return {
                "artifacts": [
                    {
                        "name": "jobs-release",
                        "expired": False,
                        "archive_download_url": "https://github.example/artifacts/22.zip",
                    }
                ]
            }
        if url.endswith("/actions/runs/22"):
            return {
                "id": 22,
                "conclusion": "success",
                "head_branch": "main",
                "head_sha": "def456",
                "run_attempt": 1,
                "created_at": rollback_created_at,
                "html_url": "https://github.example/runs/22",
            }
        raise AssertionError(f"Unexpected GitHub API request: {url}")

    monkeypatch.setattr(module, "request_json", fake_request_json)

    import zipfile
    from io import BytesIO

    buffer = BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(
            "release-manifest.json",
            (
                '{"artifact_kind": "container-image", "repo": "owner/repo", "git_sha": "def456", '
                '"artifact_ref": "assetalloc.azurecr.io/asset-allocation-jobs:def456", '
                f'"image_digest": "{digest}", "release_run_id": "22", '
                f'"release_run_attempt": "1", "created_at": "{rollback_created_at}"}}'
            ),
        )
    monkeypatch.setattr(module, "download_bytes", lambda url, token: buffer.getvalue())

    outputs = module.resolve_release_image(
        repo="owner/repo",
        branch="main",
        workflow="release.yml",
        artifact_name="jobs-release",
        token="test-token",
        run_id=22,
        expected_digest=digest,
        expected_git_sha="def456",
        allow_rollback=True,
    )

    assert outputs["image_digest"] == digest
    assert outputs["image_source"] == "guarded-rollback"
    assert outputs["release_run_id"] == "22"


def test_resolve_release_image_rejects_dispatch_digest_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/workflows/resolve_release_image_digest.py", "resolve_release_image_digest")
    digest = "assetalloc.azurecr.io/asset-allocation-jobs@sha256:" + ("a" * 64)
    rollback_created_at = recent_utc_timestamp()

    def fake_request_json(url: str, token: str) -> dict[str, object]:
        if "/git/ref/heads/main" in url:
            return {"object": {"sha": "newer-main-sha"}}
        if url.endswith("/actions/runs/22"):
            return {
                "id": 22,
                "run_attempt": 1,
                "conclusion": "success",
                "head_branch": "main",
                "head_sha": "def456",
                "created_at": rollback_created_at,
            }
        if "/actions/runs/22/artifacts" in url:
            return {
                "artifacts": [
                    {
                        "name": "jobs-release",
                        "expired": False,
                        "archive_download_url": "https://github.example/artifacts/22.zip",
                    }
                ]
            }
        raise AssertionError(f"Unexpected GitHub API request: {url}")

    monkeypatch.setattr(module, "request_json", fake_request_json)

    import zipfile
    from io import BytesIO

    buffer = BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(
            "release-manifest.json",
            (
                '{"artifact_kind": "container-image", "repo": "owner/repo", "git_sha": "def456", '
                '"artifact_ref": "assetalloc.azurecr.io/asset-allocation-jobs:def456", '
                f'"image_digest": "{digest}", "release_run_id": "22", '
                f'"release_run_attempt": "1", "created_at": "{rollback_created_at}"}}'
            ),
        )
    monkeypatch.setattr(module, "download_bytes", lambda url, token: buffer.getvalue())

    with pytest.raises(SystemExit, match="image_digest does not match"):
        module.resolve_release_image(
            repo="owner/repo",
            branch="main",
            workflow="release.yml",
            artifact_name="jobs-release",
            token="test-token",
            run_id=22,
            expected_digest="assetalloc.azurecr.io/asset-allocation-jobs@sha256:" + ("b" * 64),
            expected_git_sha="def456",
            allow_rollback=True,
        )


def test_build_jobs_image_pushes_and_emits_outputs(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    module = load_module("scripts/workflows/build_jobs_image.py", "build_jobs_image")
    commands: list[list[str]] = []

    def fake_run(command, check, env=None):
        assert check is True
        commands.append(list(command))
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(module.subprocess, "run", fake_run)
    monkeypatch.setattr(module, "inspect_image_digest", lambda image_ref: f"{image_ref}@sha256:1234")

    output_path = tmp_path / "github_output.txt"
    outputs = module.build_jobs_image(
        dockerfile="Dockerfile",
        image_ref="registry/image:tag",
        contracts_version="1.0.0",
        runtime_common_version="2.0.0",
        context=".",
        pip_config_path="C:/tmp/pip.conf",
        push=True,
        github_output=str(output_path),
    )

    assert commands[0][:5] == ["docker", "build", "--pull", "--file", "Dockerfile"]
    assert "--secret" in commands[0]
    assert "id=pipconfig,src=C:/tmp/pip.conf" in commands[0]
    assert commands[1] == ["docker", "push", "registry/image:tag"]
    assert outputs["image_digest"] == "registry/image:tag@sha256:1234"
    assert "image_ref=registry/image:tag" in output_path.read_text(encoding="utf-8")
    assert "image_digest=registry/image:tag@sha256:1234" in output_path.read_text(encoding="utf-8")


def test_acr_docker_login_resolves_default_and_explicit_login_servers() -> None:
    module = load_module("scripts/workflows/acr_docker_login.py", "acr_docker_login")

    assert (
        module.resolve_login_server(acr_name="assetallocationacr", login_server="") == "assetallocationacr.azurecr.io"
    )
    assert (
        module.resolve_login_server(acr_name="", login_server="https://AssetAllocationAcr.azurecr.io/")
        == "assetallocationacr.azurecr.io"
    )

    with pytest.raises(ValueError, match="registry host"):
        module.resolve_login_server(acr_name="", login_server="https://assetallocationacr.azurecr.io/path")


def test_acr_docker_login_uses_aad_token_exchange_and_docker_password_stdin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = load_module("scripts/workflows/acr_docker_login.py", "acr_docker_login_exchange")
    from urllib.parse import parse_qs

    seen_requests: list[dict[str, object]] = []

    class FakeResponse:
        def __enter__(self) -> "FakeResponse":
            return self

        def __exit__(self, exc_type, exc, tb) -> None:
            return None

        def read(self) -> bytes:
            return b'{"refresh_token": "acr-refresh-token"}'

    def fake_urlopen(request, timeout):
        seen_requests.append(
            {
                "url": request.full_url,
                "timeout": timeout,
                "body": parse_qs(request.data.decode("utf-8")),
            }
        )
        return FakeResponse()

    docker_commands: list[dict[str, object]] = []
    token_commands: list[list[str]] = []

    def fake_run(command, **kwargs):
        if command[:3] == ["az", "account", "get-access-token"]:
            token_commands.append(list(command))
            return subprocess.CompletedProcess(command, 0, stdout="aad-token\n", stderr="")
        if command[:2] == ["docker", "login"]:
            docker_commands.append({"command": list(command), "input": kwargs.get("input")})
            return subprocess.CompletedProcess(command, 0)
        raise AssertionError(f"unexpected command: {command}")

    monkeypatch.setattr(module, "urlopen", fake_urlopen)
    monkeypatch.setattr(module.subprocess, "run", fake_run)

    assert module.main(["--acr-name", "assetallocationacr", "--tenant-id", "tenant-id"]) == 0

    assert token_commands == [
        [
            "az",
            "account",
            "get-access-token",
            "--scope",
            "https://management.azure.com/.default",
            "--query",
            "accessToken",
            "-o",
            "tsv",
        ]
    ]
    assert seen_requests == [
        {
            "url": "https://assetallocationacr.azurecr.io/oauth2/exchange",
            "timeout": 30,
            "body": {
                "grant_type": ["access_token"],
                "service": ["assetallocationacr.azurecr.io"],
                "tenant": ["tenant-id"],
                "access_token": ["aad-token"],
            },
        }
    ]
    assert docker_commands == [
        {
            "command": [
                "docker",
                "login",
                "assetallocationacr.azurecr.io",
                "--username",
                module.ACR_REFRESH_TOKEN_USERNAME,
                "--password-stdin",
            ],
            "input": "acr-refresh-token",
        }
    ]


def test_acr_docker_login_validates_push_scope_before_docker_login(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = load_module("scripts/workflows/acr_docker_login.py", "acr_docker_login_push_scope")
    from urllib.parse import parse_qs

    seen_requests: list[dict[str, object]] = []

    class FakeResponse:
        def __init__(self, payload: bytes) -> None:
            self.payload = payload

        def __enter__(self) -> "FakeResponse":
            return self

        def __exit__(self, exc_type, exc, tb) -> None:
            return None

        def read(self) -> bytes:
            return self.payload

    def fake_urlopen(request, timeout):
        body = parse_qs(request.data.decode("utf-8"))
        seen_requests.append(
            {
                "url": request.full_url,
                "timeout": timeout,
                "body": body,
            }
        )
        if request.full_url.endswith("/oauth2/exchange"):
            return FakeResponse(b'{"refresh_token": "acr-refresh-token"}')
        if request.full_url.endswith("/oauth2/token"):
            access_token = unsigned_jwt(
                {
                    "access": [
                        {
                            "type": "repository",
                            "name": "asset-allocation-jobs",
                            "actions": ["pull", "push"],
                        }
                    ]
                }
            )
            return FakeResponse(json.dumps({"access_token": access_token}).encode("utf-8"))
        raise AssertionError(f"unexpected request URL: {request.full_url}")

    docker_commands: list[dict[str, object]] = []

    def fake_run(command, **kwargs):
        if command[:3] == ["az", "account", "get-access-token"]:
            return subprocess.CompletedProcess(command, 0, stdout="aad-token\n", stderr="")
        if command[:2] == ["docker", "login"]:
            docker_commands.append({"command": list(command), "input": kwargs.get("input")})
            return subprocess.CompletedProcess(command, 0)
        raise AssertionError(f"unexpected command: {command}")

    monkeypatch.setenv("AZURE_CLIENT_ID", "client-id")
    monkeypatch.setattr(module, "urlopen", fake_urlopen)
    monkeypatch.setattr(module.subprocess, "run", fake_run)

    assert (
        module.main(
            [
                "--acr-name",
                "assetallocationacr",
                "--tenant-id",
                "tenant-id",
                "--push-repository",
                "asset-allocation-jobs",
            ]
        )
        == 0
    )

    assert seen_requests == [
        {
            "url": "https://assetallocationacr.azurecr.io/oauth2/exchange",
            "timeout": 30,
            "body": {
                "grant_type": ["access_token"],
                "service": ["assetallocationacr.azurecr.io"],
                "tenant": ["tenant-id"],
                "access_token": ["aad-token"],
            },
        },
        {
            "url": "https://assetallocationacr.azurecr.io/oauth2/token",
            "timeout": 30,
            "body": {
                "grant_type": ["refresh_token"],
                "service": ["assetallocationacr.azurecr.io"],
                "scope": ["repository:asset-allocation-jobs:pull,push"],
                "refresh_token": ["acr-refresh-token"],
            },
        },
    ]
    assert docker_commands == [
        {
            "command": [
                "docker",
                "login",
                "assetallocationacr.azurecr.io",
                "--username",
                module.ACR_REFRESH_TOKEN_USERNAME,
                "--password-stdin",
            ],
            "input": "acr-refresh-token",
        }
    ]


@pytest.mark.parametrize(
    ("access_token", "expected_error"),
    [
        (
            unsigned_jwt(
                {
                    "access": [
                        {
                            "type": "repository",
                            "name": "asset-allocation-jobs",
                            "actions": ["pull"],
                        }
                    ]
                }
            ),
            "missing required actions: push",
        ),
        (unsigned_jwt({"access": []}), "does not include repository access claims"),
        (
            unsigned_jwt(
                {
                    "access": [
                        {
                            "type": "repository",
                            "name": "asset-allocation-api",
                            "actions": ["pull", "push"],
                        }
                    ]
                }
            ),
            "does not include access for repository 'asset-allocation-jobs'",
        ),
        ("not-a-jwt", "is not a JWT with a payload"),
        ("header.%%%.signature", "payload is not valid base64url"),
    ],
)
def test_acr_docker_login_rejects_tokens_without_push_claims(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    access_token: str,
    expected_error: str,
) -> None:
    module = load_module("scripts/workflows/acr_docker_login.py", "acr_docker_login_token_claims")
    from urllib.parse import parse_qs

    class FakeResponse:
        def __init__(self, payload: bytes) -> None:
            self.payload = payload

        def __enter__(self) -> "FakeResponse":
            return self

        def __exit__(self, exc_type, exc, tb) -> None:
            return None

        def read(self) -> bytes:
            return self.payload

    seen_token_request = False

    def fake_urlopen(request, timeout):
        nonlocal seen_token_request
        body = parse_qs(request.data.decode("utf-8"))
        if request.full_url.endswith("/oauth2/exchange"):
            return FakeResponse(b'{"refresh_token": "acr-refresh-token"}')
        if request.full_url.endswith("/oauth2/token"):
            seen_token_request = True
            assert body["scope"] == ["repository:asset-allocation-jobs:pull,push"]
            return FakeResponse(json.dumps({"access_token": access_token}).encode("utf-8"))
        raise AssertionError(f"unexpected request URL: {request.full_url}")

    def fake_run(command, **kwargs):
        if command[:3] == ["az", "account", "get-access-token"]:
            return subprocess.CompletedProcess(command, 0, stdout="aad-token\n", stderr="")
        if command[:2] == ["docker", "login"]:
            raise AssertionError("docker login must not run after failed push-scope validation")
        raise AssertionError(f"unexpected command: {command}")

    monkeypatch.setenv("AZURE_CLIENT_ID", "client-id")
    monkeypatch.setattr(module, "urlopen", fake_urlopen)
    monkeypatch.setattr(module.subprocess, "run", fake_run)

    assert (
        module.main(
            [
                "--acr-name",
                "assetallocationacr",
                "--tenant-id",
                "tenant-id",
                "--push-repository",
                "asset-allocation-jobs",
            ]
        )
        == 1
    )

    stderr = capsys.readouterr().err
    assert seen_token_request is True
    assert "ACR push authorization failed for repository 'asset-allocation-jobs'" in stderr
    assert expected_error in stderr
    assert "Grant the GitHub OIDC principal configured by AZURE_CLIENT_ID (client-id) the AcrPush role" in stderr


def test_acr_docker_login_surfaces_missing_push_permission(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    module = load_module("scripts/workflows/acr_docker_login.py", "acr_docker_login_missing_push")
    from io import BytesIO
    from urllib.error import HTTPError

    class FakeResponse:
        def __enter__(self) -> "FakeResponse":
            return self

        def __exit__(self, exc_type, exc, tb) -> None:
            return None

        def read(self) -> bytes:
            return b'{"refresh_token": "acr-refresh-token"}'

    def fake_urlopen(request, timeout):
        if request.full_url.endswith("/oauth2/exchange"):
            return FakeResponse()
        raise HTTPError(
            request.full_url,
            401,
            "Unauthorized",
            {},
            BytesIO(b'{"errors":[{"code":"DENIED","message":"requested access to the resource is denied"}]}'),
        )

    def fake_run(command, **kwargs):
        if command[:3] == ["az", "account", "get-access-token"]:
            return subprocess.CompletedProcess(command, 0, stdout="aad-token\n", stderr="")
        raise AssertionError(f"unexpected command: {command}")

    monkeypatch.setenv("AZURE_CLIENT_ID", "client-id")
    monkeypatch.setattr(module, "urlopen", fake_urlopen)
    monkeypatch.setattr(module.subprocess, "run", fake_run)

    assert (
        module.main(
            [
                "--acr-name",
                "assetallocationacr",
                "--tenant-id",
                "tenant-id",
                "--push-repository",
                "asset-allocation-jobs",
            ]
        )
        == 1
    )

    stderr = capsys.readouterr().err
    assert "ACR push authorization failed for repository 'asset-allocation-jobs'" in stderr
    assert "Grant the GitHub OIDC principal configured by AZURE_CLIENT_ID (client-id) the AcrPush role" in stderr


def test_release_workflow_uses_azure_cli_acr_push() -> None:
    workflow_text = (repo_root() / "azure-pipelines" / "release.yml").read_text(encoding="utf-8")

    assert "azureSubscription: sc-asset-allocation-prod-acr-push" in workflow_text
    assert 'registry="$(az acr show --name "${ACR_NAME}" --query loginServer -o tsv)"' in workflow_text
    assert 'az acr login --name "${ACR_NAME}"' in workflow_text
    assert '--tag "${image_ref}"' in workflow_text


def test_quality_and_release_workflows_build_with_repo_local_docker_context() -> None:
    root = repo_root()
    quality_text = (root / "azure-pipelines" / "quality.yml").read_text(encoding="utf-8")
    assert "docker buildx build --progress=plain --pull" in quality_text
    assert "--output=type=cacheonly" in quality_text
    assert "--file Dockerfile" in quality_text
    assert "\n                ." in quality_text

    release_text = (root / "azure-pipelines" / "release.yml").read_text(encoding="utf-8")
    assert "docker build --pull" in release_text
    assert "--file Dockerfile" in release_text
    assert "\n                        ." in release_text


def test_capture_current_job_images_uses_manifest_names(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    module = load_module("scripts/workflows/capture_current_job_images.py", "capture_current_job_images")
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    (deploy_dir / "job_one.yaml").write_text("name: first-job\n", encoding="utf-8")
    (deploy_dir / "job_two.yaml").write_text("name: second-job\n", encoding="utf-8")

    def fake_run(command, check, capture_output, text):
        job_name = command[5]
        if job_name == "first-job":
            return subprocess.CompletedProcess(command, 0, stdout="image-one\n")
        return subprocess.CompletedProcess(command, 1, stdout="", stderr="missing")

    monkeypatch.setattr(module.subprocess, "run", fake_run)

    images = module.capture_current_job_images(deploy_dir=deploy_dir, resource_group="rg")

    assert images == {"first-job": "image-one", "second-job": ""}


def test_render_and_apply_manifests_renders_env_and_uses_update_or_create(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    rendered_dir = tmp_path / "rendered"
    (deploy_dir / "job_existing.yaml").write_text(
        "name: bronze-market-job\ntags:\n  job-category: data-pipeline\n  job-key: market\n  job-role: load\n  trigger-owner: schedule\nimage: ${JOB_IMAGE}\n",
        encoding="utf-8",
    )
    (deploy_dir / "job_new.yaml").write_text(
        "name: silver-market-job\ntags:\n  job-category: data-pipeline\n  job-key: market\n  job-role: transform\n  trigger-owner: pipeline-chain\nimage: ${JOB_IMAGE}\n",
        encoding="utf-8",
    )

    exists_results = iter([True, False])
    commands: list[list[str]] = []
    monkeypatch.setattr(module, "manifest_exists", lambda **_: next(exists_results))
    monkeypatch.setattr(module.subprocess, "check_call", lambda command: commands.append(list(command)))

    module.render_and_apply_manifests(
        deploy_dir=deploy_dir,
        rendered_dir=rendered_dir,
        resource_group="rg",
        environment={"JOB_IMAGE": "registry/image@sha256:1234"},
    )

    assert "registry/image@sha256:1234" in (rendered_dir / "job_existing.yaml").read_text(encoding="utf-8")
    assert commands[0][3] == "update"
    assert commands[1][3] == "create"


def test_render_and_apply_manifests_reasserts_schedule_runtime_after_yaml_apply(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    rendered_dir = tmp_path / "rendered"
    (deploy_dir / "job_schedule.yaml").write_text(
        "\n".join(
            [
                "name: bronze-quiver-job",
                "tags:",
                "  job-category: data-pipeline",
                "  job-key: quiver",
                "  job-role: load",
                "  trigger-owner: schedule",
                "properties:",
                "  configuration:",
                "    triggerType: Schedule",
                "    scheduleTriggerConfig:",
                '      cronExpression: "0 */4 * * 1-5"',
                "      parallelism: 1",
                "      replicaCompletionCount: 1",
                "    replicaRetryLimit: 3",
                "    replicaTimeout: 14400",
                "",
            ]
        ),
        encoding="utf-8",
    )

    commands: list[list[str]] = []
    monkeypatch.setattr(module, "manifest_exists", lambda **_: True)
    monkeypatch.setattr(module.subprocess, "check_call", lambda command: commands.append(list(command)))

    module.render_and_apply_manifests(
        deploy_dir=deploy_dir,
        rendered_dir=rendered_dir,
        resource_group="rg",
        environment={},
    )

    assert commands[0][3] == "update"
    assert "--yaml" in commands[0]
    runtime_command = commands[1]
    assert runtime_command[:4] == ["az", "containerapp", "job", "update"]
    assert "--trigger-type" not in runtime_command
    assert runtime_command[runtime_command.index("--cron-expression") + 1] == "0 */4 * * 1-5"
    assert runtime_command[runtime_command.index("--parallelism") + 1] == "1"
    assert runtime_command[runtime_command.index("--replica-completion-count") + 1] == "1"
    assert runtime_command[runtime_command.index("--replica-retry-limit") + 1] == "3"
    assert runtime_command[runtime_command.index("--replica-timeout") + 1] == "14400"


def test_render_and_apply_manifests_leaves_manual_runtime_on_yaml_apply(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    rendered_dir = tmp_path / "rendered"
    (deploy_dir / "job_manual.yaml").write_text(
        "\n".join(
            [
                "name: silver-quiver-data-job",
                "tags:",
                "  job-category: data-pipeline",
                "  job-key: quiver",
                "  job-role: transform",
                "  trigger-owner: pipeline-chain",
                "properties:",
                "  configuration:",
                "    triggerType: Manual",
                "    manualTriggerConfig:",
                "      parallelism: 1",
                "      replicaCompletionCount: 1",
                "    replicaRetryLimit: 3",
                "    replicaTimeout: 14400",
                "",
            ]
        ),
        encoding="utf-8",
    )

    commands: list[list[str]] = []
    monkeypatch.setattr(module, "manifest_exists", lambda **_: True)
    monkeypatch.setattr(module.subprocess, "check_call", lambda command: commands.append(list(command)))

    module.render_and_apply_manifests(
        deploy_dir=deploy_dir,
        rendered_dir=rendered_dir,
        resource_group="rg",
        environment={},
    )

    assert len(commands) == 1
    assert commands[0][3] == "update"
    assert "--yaml" in commands[0]


def test_render_and_apply_manifests_stamps_job_provenance_tags(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    rendered_dir = tmp_path / "rendered"
    (deploy_dir / "job_existing.yaml").write_text(
        "name: bronze-market-job\ntags:\n  job-category: data-pipeline\n  job-key: market\n  job-role: load\n  trigger-owner: schedule\nimage: ${JOB_IMAGE}\n",
        encoding="utf-8",
    )

    commands: list[list[str]] = []
    monkeypatch.setattr(module, "manifest_exists", lambda **_: True)
    monkeypatch.setattr(module.subprocess, "check_call", lambda command: commands.append(list(command)))
    monkeypatch.setattr(
        module.subprocess,
        "check_output",
        lambda command, text: "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.App/jobs/bronze-market-job\n",
    )

    module.render_and_apply_manifests(
        deploy_dir=deploy_dir,
        rendered_dir=rendered_dir,
        resource_group="rg",
        environment={
            "JOB_IMAGE": "registry/image@sha256:1234",
            "IMAGE_DIGEST": "registry/image@sha256:1234",
            "RELEASE_SOURCE_SHA": "420db20a1b1a5a3d70f26c8c23e2fa82a283ca82",
            "CONTRACTS_VERSION": "3.49.0",
            "RUNTIME_COMMON_VERSION": "2.14.0",
            "JOBS_VERSION": "0.3.0",
            "RESOURCES_PIPELINE_JOBSRELEASE_RUNID": "1501",
            "RESOURCES_PIPELINE_JOBSRELEASE_RUNNAME": "jobs-release-20260514.1",
            "BUILD_DEFINITIONNAME": "asset-allocation-jobs-deploy-prod",
            "BUILD_BUILDID": "1502",
            "BUILD_BUILDNUMBER": "jobs-deploy-prod-20260514.1",
        },
    )

    tag_command = commands[-1]
    assert tag_command[:3] == ["az", "tag", "update"]
    assert "--operation" in tag_command
    assert "Merge" in tag_command
    assert "aa_repo=asset-allocation-jobs" in tag_command
    assert "aa_source_sha=420db20a1b1a5a3d70f26c8c23e2fa82a283ca82" in tag_command
    assert "aa_contracts_version=3.49.0" in tag_command
    assert "aa_runtime_common_version=2.14.0" in tag_command
    assert "aa_package_version=0.3.0" in tag_command
    assert "aa_release_run_id=1501" in tag_command
    assert "aa_deploy_run_id=1502" in tag_command


def test_render_and_apply_manifests_assigns_and_verifies_user_assigned_identities(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    rendered_dir = tmp_path / "rendered"
    acr_identity_id = (
        "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/acr-pull-mi"
    )
    runtime_identity_id = (
        "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/job-control-mi"
    )
    (deploy_dir / "job_identity.yaml").write_text(
        "\n".join(
            [
                "name: bronze-market-job",
                "tags:",
                "  job-category: data-pipeline",
                "  job-key: market",
                "  job-role: load",
                "  trigger-owner: schedule",
                "identity:",
                "  type: UserAssigned",
                "  userAssignedIdentities:",
                f'    "{acr_identity_id}": {{}}',
                f'    "{runtime_identity_id}": {{}}',
                "image: ${JOB_IMAGE}",
                "",
            ]
        ),
        encoding="utf-8",
    )

    commands: list[list[str]] = []
    monkeypatch.setattr(module, "manifest_exists", lambda **_: True)
    monkeypatch.setattr(module.subprocess, "check_call", lambda command: commands.append(list(command)))
    monkeypatch.setattr(
        module.subprocess,
        "check_output",
        lambda command, text: json.dumps(
            {
                "identity": {
                    "userAssignedIdentities": {
                        acr_identity_id: {},
                        runtime_identity_id: {},
                    }
                }
            }
        ),
    )

    module.render_and_apply_manifests(
        deploy_dir=deploy_dir,
        rendered_dir=rendered_dir,
        resource_group="rg",
        environment={"JOB_IMAGE": "registry/image@sha256:1234"},
    )

    assert commands[0][3] == "update"
    identity_command = commands[1]
    assert identity_command[:5] == ["az", "containerapp", "job", "identity", "assign"]
    assert identity_command[identity_command.index("--user-assigned") + 1 : -1] == [
        acr_identity_id,
        runtime_identity_id,
    ]


def test_render_and_apply_manifests_fails_when_live_identity_assignment_is_missing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    rendered_dir = tmp_path / "rendered"
    acr_identity_id = (
        "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/acr"
    )
    runtime_identity_id = (
        "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/runtime"
    )
    (deploy_dir / "job_identity.yaml").write_text(
        "\n".join(
            [
                "name: bronze-market-job",
                "tags:",
                "  job-category: data-pipeline",
                "  job-key: market",
                "  job-role: load",
                "  trigger-owner: schedule",
                "identity:",
                "  type: UserAssigned",
                "  userAssignedIdentities:",
                f'    "{acr_identity_id}": {{}}',
                f'    "{runtime_identity_id}": {{}}',
                "image: ${JOB_IMAGE}",
                "",
            ]
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(module, "manifest_exists", lambda **_: True)
    monkeypatch.setattr(module.subprocess, "check_call", lambda command: None)
    monkeypatch.setattr(
        module.subprocess,
        "check_output",
        lambda command, text: json.dumps({"identity": {"userAssignedIdentities": {acr_identity_id: {}}}}),
    )

    with pytest.raises(SystemExit) as exc_info:
        module.render_and_apply_manifests(
            deploy_dir=deploy_dir,
            rendered_dir=rendered_dir,
            resource_group="rg",
            environment={"JOB_IMAGE": "registry/image@sha256:1234"},
        )

    assert "bronze-market-job: missing user-assigned identity after deploy" in str(exc_info.value)
    assert runtime_identity_id in str(exc_info.value)


def test_render_and_apply_manifests_supplies_repo_tag_defaults(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    rendered_dir = tmp_path / "rendered"
    (deploy_dir / "job_tagged.yaml").write_text(
        "\n".join(
            [
                "name: bronze-market-job",
                "tags:",
                "  owner: ${RESOURCE_TAG_OWNER}",
                "  cost-center: ${RESOURCE_TAG_COST_CENTER}",
                "  workload: ${RESOURCE_TAG_WORKLOAD}",
                "  environment: ${RESOURCE_TAG_ENVIRONMENT}",
                "  job-category: data-pipeline",
                "  job-key: market",
                "  job-role: load",
                "  trigger-owner: schedule",
                "image: ${JOB_IMAGE}",
                "",
            ]
        ),
        encoding="utf-8",
    )

    commands: list[list[str]] = []
    monkeypatch.setattr(module, "manifest_exists", lambda **_: False)
    monkeypatch.setattr(module.subprocess, "check_call", lambda command: commands.append(list(command)))

    module.render_and_apply_manifests(
        deploy_dir=deploy_dir,
        rendered_dir=rendered_dir,
        resource_group="rg",
        environment={
            "JOB_IMAGE": "registry/image@sha256:1234",
            "GITHUB_REPOSITORY_OWNER": "koala-man-64",
        },
    )

    rendered = (rendered_dir / "job_tagged.yaml").read_text(encoding="utf-8")
    assert "owner: koala-man-64" in rendered
    assert "cost-center: asset-allocation" in rendered
    assert "workload: asset-allocation-jobs" in rendered
    assert "environment: prod" in rendered
    assert commands[0][3] == "create"


def test_render_and_apply_manifests_uses_env_template_defaults_when_env_is_blank(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    env_template = tmp_path / ".env.template"
    env_template.write_text(
        "\n".join(
            [
                "AZURE_FOLDER_ECONOMIC_CATALYST=economic-catalyst",
                "SILVER_ECONOMIC_CATALYST_JOB=silver-economic-catalyst-job",
                "JOB_IMAGE=template-image",
                "",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(module, "DEFAULT_ENV_TEMPLATE_PATH", env_template)

    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    rendered_dir = tmp_path / "rendered"
    (deploy_dir / "job_defaults.yaml").write_text(
        "\n".join(
            [
                "name: silver-economic-catalyst-job",
                "tags:",
                "  job-category: data-pipeline",
                "  job-key: economic-catalyst",
                "  job-role: transform",
                "  trigger-owner: pipeline-chain",
                "folder: ${AZURE_FOLDER_ECONOMIC_CATALYST}",
                "nextJob: ${SILVER_ECONOMIC_CATALYST_JOB}",
                "image: ${JOB_IMAGE}",
                "",
            ]
        ),
        encoding="utf-8",
    )

    commands: list[list[str]] = []
    monkeypatch.setattr(module, "manifest_exists", lambda **_: False)
    monkeypatch.setattr(module.subprocess, "check_call", lambda command: commands.append(list(command)))

    module.render_and_apply_manifests(
        deploy_dir=deploy_dir,
        rendered_dir=rendered_dir,
        resource_group="rg",
        environment={
            "AZURE_FOLDER_ECONOMIC_CATALYST": "",
            "SILVER_ECONOMIC_CATALYST_JOB": "",
            "JOB_IMAGE": "registry/image@sha256:1234",
        },
    )

    rendered = (rendered_dir / "job_defaults.yaml").read_text(encoding="utf-8")
    assert "folder: economic-catalyst" in rendered
    assert "nextJob: silver-economic-catalyst-job" in rendered
    assert "image: registry/image@sha256:1234" in rendered
    assert commands[0][3] == "create"


def test_render_and_apply_manifests_fails_on_unresolved_placeholders(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    monkeypatch.setattr(module, "DEFAULT_ENV_TEMPLATE_PATH", tmp_path / "missing.env.template")
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    rendered_dir = tmp_path / "rendered"
    (deploy_dir / "job_broken.yaml").write_text(
        "name: broken-job\nsubscription: ${TOTALLY_UNKNOWN_PLACEHOLDER}\nimage: ${JOB_IMAGE}\n",
        encoding="utf-8",
    )

    commands: list[list[str]] = []
    monkeypatch.setattr(module, "manifest_exists", lambda **_: False)
    monkeypatch.setattr(module.subprocess, "check_call", lambda command: commands.append(list(command)))

    with pytest.raises(SystemExit, match="unresolved template variables: TOTALLY_UNKNOWN_PLACEHOLDER"):
        module.render_and_apply_manifests(
            deploy_dir=deploy_dir,
            rendered_dir=rendered_dir,
            resource_group="rg",
            environment={"JOB_IMAGE": "registry/image@sha256:1234"},
        )

    assert commands == []
    assert not (rendered_dir / "job_broken.yaml").exists()


def test_render_and_apply_manifests_fails_on_blank_secret_values(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    env_template = tmp_path / ".env.template"
    env_template.write_text("FRED_API_KEY=\n", encoding="utf-8")
    monkeypatch.setattr(module, "DEFAULT_ENV_TEMPLATE_PATH", env_template)

    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    rendered_dir = tmp_path / "rendered"
    (deploy_dir / "job_secret.yaml").write_text(
        "\n".join(
            [
                "name: secret-job",
                "properties:",
                "  configuration:",
                "    secrets:",
                "    - name: fred-api-key",
                "      value: ${FRED_API_KEY}",
                "",
            ]
        ),
        encoding="utf-8",
    )

    commands: list[list[str]] = []
    monkeypatch.setattr(module, "manifest_exists", lambda **_: False)
    monkeypatch.setattr(module.subprocess, "check_call", lambda command: commands.append(list(command)))

    with pytest.raises(SystemExit, match="secret variables resolved to empty values: FRED_API_KEY"):
        module.render_and_apply_manifests(
            deploy_dir=deploy_dir,
            rendered_dir=rendered_dir,
            resource_group="rg",
            environment={},
        )

    assert commands == []
    assert not (rendered_dir / "job_secret.yaml").exists()


def test_render_and_apply_manifests_preserves_blank_optional_env_values_as_empty_strings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    env_template = tmp_path / ".env.template"
    env_template.write_text("ECONOMIC_CATALYST_ENABLED_SOURCES=\n", encoding="utf-8")
    monkeypatch.setattr(module, "DEFAULT_ENV_TEMPLATE_PATH", env_template)

    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    rendered_dir = tmp_path / "rendered"
    (deploy_dir / "job_optional_env.yaml").write_text(
        "\n".join(
            [
                "name: bronze-economic-catalyst-job",
                "tags:",
                "  job-category: data-pipeline",
                "  job-key: economic-catalyst",
                "  job-role: load",
                "  trigger-owner: schedule",
                "properties:",
                "  template:",
                "    containers:",
                "    - env:",
                "      - name: ECONOMIC_CATALYST_ENABLED_SOURCES",
                "        value: ${ECONOMIC_CATALYST_ENABLED_SOURCES}",
                "",
            ]
        ),
        encoding="utf-8",
    )

    commands: list[list[str]] = []
    monkeypatch.setattr(module, "manifest_exists", lambda **_: False)
    monkeypatch.setattr(module.subprocess, "check_call", lambda command: commands.append(list(command)))

    module.render_and_apply_manifests(
        deploy_dir=deploy_dir,
        rendered_dir=rendered_dir,
        resource_group="rg",
        environment={},
    )

    rendered = (rendered_dir / "job_optional_env.yaml").read_text(encoding="utf-8")
    assert 'value: ""' in rendered
    assert commands[0][3] == "create"


def test_render_and_apply_manifests_writes_redacted_support_manifests(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    rendered_dir = tmp_path / "rendered"
    redacted_dir = tmp_path / "redacted"
    (deploy_dir / "job_secret.yaml").write_text(
        "\n".join(
            [
                "name: gold-regime-job",
                "tags:",
                "  job-category: strategy-compute",
                "  job-key: regime",
                "  job-role: publish",
                "  trigger-owner: schedule",
                "properties:",
                "  configuration:",
                "    secrets:",
                "    - name: pg-dsn",
                "      value: ${POSTGRES_DSN}",
                "  template:",
                "    containers:",
                "    - image: ${JOB_IMAGE}",
                "      env:",
                "      - name: ASSET_ALLOCATION_API_SCOPE",
                "        value: ${ASSET_ALLOCATION_API_SCOPE}",
                "      - name: SAFE_FLAG",
                "        value: enabled",
                "",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(module, "manifest_exists", lambda **_: False)
    monkeypatch.setattr(module.subprocess, "check_call", lambda command: None)

    module.render_and_apply_manifests(
        deploy_dir=deploy_dir,
        rendered_dir=rendered_dir,
        redacted_dir=redacted_dir,
        resource_group="rg",
        environment={
            "JOB_IMAGE": "registry/image@sha256:1234",
            "POSTGRES_DSN": "postgres://secret-dsn",
            "ASSET_ALLOCATION_API_SCOPE": "api://secret-scope",
        },
    )

    rendered = (rendered_dir / "job_secret.yaml").read_text(encoding="utf-8")
    redacted = (redacted_dir / "job_secret.yaml").read_text(encoding="utf-8")
    assert "postgres://secret-dsn" in rendered
    assert "api://secret-scope" in rendered
    assert "postgres://secret-dsn" not in redacted
    assert "api://secret-scope" not in redacted
    assert "value: <redacted>" in redacted
    assert "value: enabled" in redacted


def test_render_and_apply_manifests_blocks_public_prod_control_plane_url() -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")

    with pytest.raises(SystemExit, match="approved internal control-plane target"):
        module.ensure_control_plane_base_url_policy(
            {
                "RESOURCE_TAG_ENVIRONMENT": "prod",
                "ASSET_ALLOCATION_API_BASE_URL": "https://asset-allocation-api.example.azurecontainerapps.io",
            }
        )


def test_render_and_apply_manifests_blocks_public_custom_control_plane_url() -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")

    with pytest.raises(SystemExit, match="approved internal control-plane target"):
        module.ensure_control_plane_base_url_policy(
            {
                "RESOURCE_TAG_ENVIRONMENT": "prod",
                "ASSET_ALLOCATION_API_BASE_URL": "https://api.asset-allocation.example.com",
            }
        )


def test_render_and_apply_manifests_allows_approved_internal_control_plane_url() -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")

    module.ensure_control_plane_base_url_policy(
        {
            "RESOURCE_TAG_ENVIRONMENT": "prod",
            "ASSET_ALLOCATION_API_BASE_URL": "http://asset-allocation-api-vnet",
        }
    )


def test_render_and_apply_manifests_allows_public_control_plane_url_only_with_override() -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")

    module.ensure_control_plane_base_url_policy(
        {
            "RESOURCE_TAG_ENVIRONMENT": "prod",
            "ASSET_ALLOCATION_API_BASE_URL": "https://asset-allocation-api.example.azurecontainerapps.io",
            "ALLOW_PUBLIC_ASSET_ALLOCATION_API_BASE_URL": "true",
        }
    )


def test_render_and_apply_manifests_allows_short_control_plane_name_in_same_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    job_environment_id = (
        "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.App/managedEnvironments/asset-allocation-env"
    )
    commands: list[list[str]] = []
    monkeypatch.setattr(module.shutil, "which", lambda _name: None)

    def _fake_run(command, **kwargs):
        commands.append(list(command))
        return subprocess.CompletedProcess(command, 0, stdout=f"{job_environment_id}\n", stderr="")

    monkeypatch.setattr(module.subprocess, "run", _fake_run)

    module.ensure_short_control_plane_target_in_job_environment(
        environment={
            "ASSET_ALLOCATION_API_BASE_URL": "http://asset-allocation-api",
            "CONTAINER_APPS_ENVIRONMENT_ID": job_environment_id,
        },
        resource_group="rg",
    )

    assert commands == [
        [
            "az",
            "containerapp",
            "show",
            "--name",
            "asset-allocation-api",
            "--resource-group",
            "rg",
            "--query",
            "properties.environmentId",
            "-o",
            "tsv",
        ]
    ]


def test_render_and_apply_manifests_blocks_short_control_plane_name_in_different_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")
    api_environment_id = (
        "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.App/managedEnvironments/asset-allocation-env"
    )
    job_environment_id = (
        "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.App/managedEnvironments/asset-allocation-env-vnet"
    )

    monkeypatch.setattr(module.shutil, "which", lambda _name: None)
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda command, **kwargs: subprocess.CompletedProcess(command, 0, stdout=f"{api_environment_id}\n", stderr=""),
    )

    with pytest.raises(SystemExit, match="Short ACA service names only resolve"):
        module.ensure_short_control_plane_target_in_job_environment(
            environment={
                "ASSET_ALLOCATION_API_BASE_URL": "http://asset-allocation-api",
                "CONTAINER_APPS_ENVIRONMENT_ID": job_environment_id,
            },
            resource_group="rg",
        )


def test_render_and_apply_manifests_blocks_missing_short_control_plane_target(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")

    monkeypatch.setattr(module.shutil, "which", lambda _name: None)
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda command, **kwargs: subprocess.CompletedProcess(
            command,
            1,
            stdout="",
            stderr="ERROR: ResourceNotFound",
        ),
    )

    with pytest.raises(SystemExit, match="not found or is not readable"):
        module.ensure_short_control_plane_target_in_job_environment(
            environment={
                "ASSET_ALLOCATION_API_BASE_URL": "http://asset-allocation-api-vnet",
                "CONTAINER_APPS_ENVIRONMENT_ID": (
                    "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.App/managedEnvironments/jobs-env"
                ),
            },
            resource_group="rg",
        )


def test_render_and_apply_manifests_blocks_short_control_plane_validation_without_azure_cli(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = load_module("scripts/workflows/render_and_apply_job_manifests.py", "render_and_apply_job_manifests")

    monkeypatch.setattr(module.shutil, "which", lambda _name: None)
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda command, **kwargs: (_ for _ in ()).throw(FileNotFoundError()),
    )

    with pytest.raises(SystemExit, match="Azure CLI was not found"):
        module.query_container_app_environment_id(app_name="asset-allocation-api", resource_group="rg")


def test_deploy_prod_workflow_does_not_define_ranking_override_env_vars() -> None:
    workflow_text = (repo_root() / "azure-pipelines" / "deploy-prod.yml").read_text(encoding="utf-8")

    assert "RANKING_STRATEGY_NAME" not in workflow_text
    assert "RANKING_START_DATE" not in workflow_text
    assert "RANKING_END_DATE" not in workflow_text


def test_deploy_prod_workflow_exports_subscription_id_for_manifest_rendering() -> None:
    workflow_text = (repo_root() / "azure-pipelines" / "deploy-prod.yml").read_text(encoding="utf-8")

    assert "vg-aa-prod-shared" in workflow_text


def test_deploy_prod_workflow_resolves_release_manifest_digest() -> None:
    workflow_text = (repo_root() / "azure-pipelines" / "deploy-prod.yml").read_text(encoding="utf-8")

    assert "download: jobsRelease" in workflow_text
    assert "release-manifest.json" in workflow_text
    assert 'if "@sha256:" not in digest:' in workflow_text
    assert "##vso[task.setvariable variable=IMAGE_DIGEST]" in workflow_text
    assert "##vso[task.setvariable variable=CONTRACTS_VERSION]" in workflow_text
    assert "##vso[task.setvariable variable=RUNTIME_COMMON_VERSION]" in workflow_text
    assert "##vso[task.setvariable variable=JOBS_VERSION]" in workflow_text


def test_deploy_prod_workflow_resolves_container_apps_environment_from_azure() -> None:
    workflow_text = (repo_root() / "azure-pipelines" / "deploy-prod.yml").read_text(encoding="utf-8")
    expected_command = (
        'az containerapp env show --name "${CONTAINER_APPS_ENVIRONMENT_NAME}" '
        '--resource-group "${RESOURCE_GROUP}" --query id -o tsv'
    )

    assert expected_command in workflow_text
    assert 'env_id="/subscriptions/${{ vars.AZURE_SUBSCRIPTION_ID }}' not in workflow_text


def test_deploy_prod_workflow_defaults_to_internal_api_var_not_public_secret() -> None:
    workflow_text = (repo_root() / ".env.template").read_text(encoding="utf-8")

    assert "ASSET_ALLOCATION_API_BASE_URL=http://asset-allocation-api" in workflow_text
    assert "JOB_STARTUP_API_CONTAINER_APPS=asset-allocation-api" in workflow_text


def test_deploy_prod_workflow_exports_economic_catalyst_secret_vars() -> None:
    workflow_text = (repo_root() / "azure-pipelines" / "deploy-prod.yml").read_text(encoding="utf-8")

    assert "FRED_API_KEY: $(FRED-API-KEY)" in workflow_text
    assert "MASSIVE_API_KEY: $(MASSIVE-API-KEY)" in workflow_text
    assert "ALPHA_VANTAGE_API_KEY: $(ALPHA-VANTAGE-API-KEY)" in workflow_text
    assert "ALPACA_KEY_ID: $(ALPACA-KEY-ID)" in workflow_text
    assert "ALPACA_SECRET_KEY: $(ALPACA-SECRET-KEY)" in workflow_text


def test_deploy_prod_workflow_exports_bronze_runtime_cadence_vars() -> None:
    workflow_text = (repo_root() / "deploy" / "job_bronze_economic_catalyst_data.yaml").read_text(encoding="utf-8")
    deploy_text = (repo_root() / "azure-pipelines" / "deploy-prod.yml").read_text(encoding="utf-8")

    assert "value: ${ECONOMIC_CATALYST_GENERAL_POLL_MINUTES}" in workflow_text
    assert "value: ${ECONOMIC_CATALYST_FRED_RELEASE_HTTP_TIMEOUT_SECONDS}" in workflow_text
    assert "value: ${ECONOMIC_CATALYST_FRED_RELEASE_HTTP_MAX_ATTEMPTS}" in workflow_text
    assert "python scripts/workflows/install_jobs_dependencies.py \\" in deploy_text
    assert "--requirements requirements.lock.txt \\" in deploy_text
    assert "--editable-no-deps . \\" in deploy_text
    assert "python scripts/workflows/verify_deployed_job_runtime.py" in deploy_text


def test_deploy_prod_workflow_deletes_retired_quiver_jobs_after_runtime_verify() -> None:
    workflow_text = (repo_root() / "azure-pipelines" / "deploy-prod.yml").read_text(encoding="utf-8")

    verify_index = workflow_text.index("python scripts/workflows/verify_deployed_job_runtime.py")
    cleanup_index = workflow_text.index("python scripts/workflows/delete_retired_jobs.py")

    assert verify_index < cleanup_index


def test_deploy_prod_workflow_uploads_only_redacted_manifests() -> None:
    workflow_text = (repo_root() / "azure-pipelines" / "deploy-prod.yml").read_text(encoding="utf-8")

    assert "--redacted-dir artifacts/deploy-support/redacted-manifests" in workflow_text
    publish_step = workflow_text[workflow_text.index("- publish: artifacts") :]
    assert "artifact: jobs-deploy-evidence" in publish_step
    assert "python scripts/azure-devops/assert_clean_artifacts.py artifacts" in workflow_text


def test_deploy_prod_workflow_exports_provenance_for_job_resource_tags() -> None:
    workflow_text = (repo_root() / "azure-pipelines" / "deploy-prod.yml").read_text(encoding="utf-8")

    assert 'export CONTRACTS_VERSION="${CONTRACTS_VERSION}"' in workflow_text
    assert 'export RUNTIME_COMMON_VERSION="${RUNTIME_COMMON_VERSION}"' in workflow_text
    assert 'export JOBS_VERSION="${JOBS_VERSION}"' in workflow_text
    assert (
        'export RELEASE_PIPELINE_NAME="${RESOURCES_PIPELINE_JOBSRELEASE_DEFINITIONNAME:-asset-allocation-jobs-release}"'
        in workflow_text
    )
    assert 'export RELEASE_RUN_ID="${RESOURCES_PIPELINE_JOBSRELEASE_RUNID:-}"' in workflow_text
    assert 'export RELEASE_RUN_NUMBER="${RESOURCES_PIPELINE_JOBSRELEASE_RUNNAME:-}"' in workflow_text
    assert '"contracts_version": os.environ["CONTRACTS_VERSION"]' in workflow_text
    assert '"runtime_common_version": os.environ["RUNTIME_COMMON_VERSION"]' in workflow_text
    assert '"package_version": os.environ["JOBS_VERSION"]' in workflow_text
    assert '"release_pipeline": os.environ.get("RESOURCES_PIPELINE_JOBSRELEASE_DEFINITIONNAME")' in workflow_text
    assert (
        '"deploy_pipeline": os.environ.get("BUILD_DEFINITIONNAME") or "asset-allocation-jobs-deploy-prod"'
        in workflow_text
    )


def test_azure_deploy_prod_pipeline_keeps_rendered_manifests_out_of_published_artifacts() -> None:
    workflow_text = (repo_root() / "azure-pipelines" / "deploy-prod.yml").read_text(encoding="utf-8")

    assert 'rendered_manifests_dir="${AGENT_TEMPDIRECTORY:-${TMPDIR:-/tmp}}/job-rendered-manifests"' in workflow_text
    assert '--rendered-dir "${rendered_manifests_dir}"' in workflow_text
    assert "--rendered-dir artifacts/rendered" not in workflow_text
    assert "python scripts/azure-devops/assert_clean_artifacts.py artifacts" in workflow_text
    assert "python scripts/azure-devops/assert_clean_artifacts.py artifacts/deploy-support" not in workflow_text


def test_azure_deploy_prod_pipeline_uses_release_artifact_only() -> None:
    workflow_text = (repo_root() / "azure-pipelines" / "deploy-prod.yml").read_text(encoding="utf-8")

    assert "\nparameters:\n" not in workflow_text
    assert "MANUAL_IMAGE_DIGEST" not in workflow_text
    assert "MANUAL_RELEASE_SOURCE_SHA" not in workflow_text
    assert "releaseSourceSha is required when imageDigest is supplied." not in workflow_text
    assert "Manual imageDigest must be an immutable image@sha256 digest." not in workflow_text
    assert "DEPLOY_SOURCE]manual-digest" not in workflow_text
    assert "artifact: jobs-release" in workflow_text
    assert 'print("##vso[task.setvariable variable=DEPLOY_SOURCE]jobs-release")' in workflow_text


def test_verify_deployed_job_images_detects_mismatch(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    module = load_module("scripts/workflows/verify_deployed_job_images.py", "verify_deployed_job_images")
    rendered_dir = tmp_path / "rendered"
    rendered_dir.mkdir()
    (rendered_dir / "job_one.yaml").write_text("name: first-job\n", encoding="utf-8")

    monkeypatch.setattr(module, "query_job_image", lambda **_: "registry/image@sha256:wrong")

    with pytest.raises(SystemExit, match="image mismatch"):
        module.verify_deployed_job_images(
            rendered_dir=rendered_dir,
            resource_group="rg",
            expected_image="registry/image@sha256:expected",
        )


def _runtime_manifest(*, image: str = "registry/image@sha256:expected") -> str:
    return f"""
location: East US
name: bronze-example-job
type: Microsoft.App/jobs
properties:
  configuration:
    triggerType: Schedule
    scheduleTriggerConfig:
      cronExpression: "*/30 * * * 1-5"
    replicaRetryLimit: 3
    identitySettings:
    - identity: "${{ACR_PULL_IDENTITY_RESOURCE_ID}}"
      lifecycle: None
    - identity: "${{JOB_RUNTIME_IDENTITY_RESOURCE_ID}}"
      lifecycle: Main
    replicaTimeout: 1800
    secrets:
    - name: pg-dsn
      value: rendered-secret-value
  template:
    containers:
    - image: {image}
      name: bronze-example-job
      command: ["python", "-m", "tasks.example.worker"]
      env:
      - name: ASSET_ALLOCATION_API_BASE_URL
        value: http://asset-allocation-api-vnet
      - name: SAFE_FLAG
        value: "false"
      - name: SENSITIVE_LITERAL
        value: rendered-secret-like-value
      - name: POSTGRES_DSN
        secretRef: pg-dsn
"""


def _matching_live_runtime() -> dict:
    return {
        "properties": {
            "configuration": {
                "triggerType": "Schedule",
                "scheduleTriggerConfig": {"cronExpression": "*/30 * * * 1-5"},
                "replicaRetryLimit": 3,
                "identitySettings": [
                    {"identity": "${ACR_PULL_IDENTITY_RESOURCE_ID}", "lifecycle": "None"},
                    {"identity": "${JOB_RUNTIME_IDENTITY_RESOURCE_ID}", "lifecycle": "Main"},
                ],
                "replicaTimeout": 1800,
                "secrets": [{"name": "pg-dsn"}],
            },
            "template": {
                "containers": [
                    {
                        "image": "registry/image@sha256:expected",
                        "command": ["python", "-m", "tasks.example.worker"],
                        "env": [
                            {"name": "ASSET_ALLOCATION_API_BASE_URL", "value": "http://asset-allocation-api-vnet"},
                            {"name": "SAFE_FLAG", "value": "false"},
                            {"name": "SENSITIVE_LITERAL", "value": "rendered-secret-like-value"},
                            {"name": "POSTGRES_DSN", "secretRef": "pg-dsn"},
                        ],
                    }
                ]
            },
        }
    }


def test_verify_deployed_job_runtime_accepts_matching_live_job(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    module = load_module("scripts/workflows/verify_deployed_job_runtime.py", "verify_deployed_job_runtime")
    rendered_dir = tmp_path / "rendered"
    rendered_dir.mkdir()
    (rendered_dir / "job_example.yaml").write_text(_runtime_manifest(), encoding="utf-8")
    monkeypatch.setattr(module, "query_job_runtime", lambda **_: _matching_live_runtime())

    module.verify_deployed_job_runtime(
        rendered_dir=rendered_dir,
        resource_group="rg",
        expected_image="registry/image@sha256:expected",
    )


def test_verify_deployed_job_runtime_rejects_missing_user_assigned_identity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/verify_deployed_job_runtime.py", "verify_deployed_job_runtime")
    rendered_dir = tmp_path / "rendered"
    rendered_dir.mkdir()
    acr_identity_id = (
        "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/acr"
    )
    runtime_identity_id = (
        "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/runtime"
    )
    rendered = _runtime_manifest().replace(
        "type: Microsoft.App/jobs\n",
        "\n".join(
            [
                "type: Microsoft.App/jobs",
                "identity:",
                "  type: UserAssigned",
                "  userAssignedIdentities:",
                f'    "{acr_identity_id}": {{}}',
                f'    "{runtime_identity_id}": {{}}',
                "",
            ]
        ),
    )
    (rendered_dir / "job_example.yaml").write_text(rendered, encoding="utf-8")
    live = _matching_live_runtime()
    live["identity"] = {"userAssignedIdentities": {acr_identity_id: {}}}
    monkeypatch.setattr(module, "query_job_runtime", lambda **_: live)

    with pytest.raises(SystemExit) as exc_info:
        module.verify_deployed_job_runtime(
            rendered_dir=rendered_dir,
            resource_group="rg",
            expected_image="registry/image@sha256:expected",
        )

    message = str(exc_info.value)
    assert "missing user-assigned identity" in message
    assert runtime_identity_id in message


def test_verify_deployed_job_runtime_treats_boolean_like_env_text_case_insensitively(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/verify_deployed_job_runtime.py", "verify_deployed_job_runtime")
    rendered_dir = tmp_path / "rendered"
    rendered_dir.mkdir()
    (rendered_dir / "job_example.yaml").write_text(_runtime_manifest(), encoding="utf-8")
    live = _matching_live_runtime()
    live["properties"]["template"]["containers"][0]["env"][1]["value"] = "False"
    monkeypatch.setattr(module, "query_job_runtime", lambda **_: live)

    assert module._normalize("True") == "true"

    module.verify_deployed_job_runtime(
        rendered_dir=rendered_dir,
        resource_group="rg",
        expected_image="registry/image@sha256:expected",
    )


def test_verify_deployed_job_runtime_rejects_regime_pre_market_schedule() -> None:
    module = load_module("scripts/workflows/verify_deployed_job_runtime.py", "verify_deployed_job_runtime_policy")
    rendered_jobs = {
        "gold-regime-job": yaml.safe_load(
            """
name: gold-regime-job
properties:
  configuration:
    triggerType: Schedule
    scheduleTriggerConfig:
      cronExpression: "0 21 * * *"
    replicaRetryLimit: 3
  template:
    containers:
    - image: registry/image@sha256:expected
"""
        )
    }

    errors = module._manifest_runtime_invariant_errors(rendered_jobs)

    assert any("cronExpression invariant mismatch" in error for error in errors)


def test_verify_deployed_job_runtime_rejects_non_default_retry_limit() -> None:
    module = load_module("scripts/workflows/verify_deployed_job_runtime.py", "verify_deployed_job_runtime_policy")
    rendered_jobs = {
        "example-job": yaml.safe_load(
            """
name: example-job
properties:
  configuration:
    triggerType: Manual
    replicaRetryLimit: 2
  template:
    containers:
    - image: registry/image@sha256:expected
"""
        )
    }

    errors = module._manifest_runtime_invariant_errors(rendered_jobs)

    assert any("replicaRetryLimit invariant mismatch" in error for error in errors)


def test_verify_deployed_job_runtime_accepts_backtest_retry_limit_zero() -> None:
    module = load_module("scripts/workflows/verify_deployed_job_runtime.py", "verify_deployed_job_runtime_policy")
    rendered_jobs = {
        "backtests-job": yaml.safe_load(
            """
name: backtests-job
properties:
  configuration:
    triggerType: Manual
    replicaRetryLimit: 0
  template:
    containers:
    - image: registry/image@sha256:expected
"""
        ),
        "backtests-reconcile-job": yaml.safe_load(
            """
name: backtests-reconcile-job
properties:
  configuration:
    triggerType: Schedule
    replicaRetryLimit: 0
  template:
    containers:
    - image: registry/image@sha256:expected
"""
        ),
    }

    errors = module._manifest_runtime_invariant_errors(rendered_jobs)

    assert not errors


def test_verify_deployed_job_runtime_rejects_backtest_non_zero_retry_limit() -> None:
    module = load_module("scripts/workflows/verify_deployed_job_runtime.py", "verify_deployed_job_runtime_policy")
    rendered_jobs = {
        "backtests-job": yaml.safe_load(
            """
name: backtests-job
properties:
  configuration:
    triggerType: Manual
    replicaRetryLimit: 3
  template:
    containers:
    - image: registry/image@sha256:expected
"""
        )
    }

    errors = module._manifest_runtime_invariant_errors(rendered_jobs)

    assert any("expected 0, found 3" in error for error in errors)


def test_verify_deployed_job_runtime_detects_drift_without_printing_env_values(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = load_module("scripts/workflows/verify_deployed_job_runtime.py", "verify_deployed_job_runtime")
    rendered_dir = tmp_path / "rendered"
    rendered_dir.mkdir()
    (rendered_dir / "job_example.yaml").write_text(_runtime_manifest(), encoding="utf-8")
    live = _matching_live_runtime()
    live["properties"]["configuration"]["scheduleTriggerConfig"]["cronExpression"] = "*/5 * * * *"
    live["properties"]["configuration"]["replicaRetryLimit"] = 1
    live["properties"]["template"]["containers"][0]["image"] = "registry/image@sha256:wrong"
    live["properties"]["template"]["containers"][0]["command"] = ["python", "-m", "tasks.wrong.worker"]
    live["properties"]["template"]["containers"][0]["env"] = [
        {"name": "ASSET_ALLOCATION_API_BASE_URL", "value": "https://public.example.azurecontainerapps.io"},
        {"name": "SAFE_FLAG", "value": "true"},
        {"name": "SENSITIVE_LITERAL", "value": "actual-secret-like-value"},
        {"name": "POSTGRES_DSN", "secretRef": "wrong-dsn"},
    ]
    monkeypatch.setattr(module, "query_job_runtime", lambda **_: live)

    with pytest.raises(SystemExit) as exc_info:
        module.verify_deployed_job_runtime(
            rendered_dir=rendered_dir,
            resource_group="rg",
            expected_image="registry/image@sha256:expected",
        )

    message = str(exc_info.value)
    assert "cronExpression mismatch" in message
    assert "replicaRetryLimit mismatch" in message
    assert "image mismatch" in message
    assert "command mismatch" in message
    assert "env ASSET_ALLOCATION_API_BASE_URL value mismatch" in message
    assert "env SAFE_FLAG value mismatch" in message
    assert "env POSTGRES_DSN secretRef mismatch" in message
    assert "rendered-secret-like-value" not in message
    assert "actual-secret-like-value" not in message
    assert "https://public.example.azurecontainerapps.io" not in message


def test_run_security_governance_invokes_expected_commands(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    module = load_module("scripts/workflows/run_security_governance.py", "run_security_governance")
    commands: list[list[str]] = []
    audits: list[tuple[str, str, tuple[str, ...]]] = []

    monkeypatch.setattr(
        module,
        "run",
        lambda command, allow_failure=False: commands.append(list(command)) or subprocess.CompletedProcess(command, 0),
    )
    monkeypatch.setattr(
        module,
        "install_pip_audit",
        lambda python_exe, artifacts_dir: commands.append([python_exe, "install_pip_audit", str(artifacts_dir)]),
    )
    monkeypatch.setattr(
        module,
        "run_pip_audit",
        lambda source, requirements_path, output_path, ignore_vulns=(): (
            audits.append((source, str(requirements_path), tuple(ignore_vulns)))
            or module.AuditResult(
                source=source,
                report_path=str(output_path),
                finding_count=0,
                unknown_severity_count=0,
                max_severity=None,
                failing_findings=[],
            )
        ),
    )

    module.run_security_governance(tmp_path / "artifacts")

    assert commands[0][:4] == [module.sys.executable, "-m", "pip", "install"]
    assert audits == [
        ("runtime", "requirements.lock.txt", ()),
        ("dev", "requirements-dev.lock.txt", (module.IGNORED_DEV_VULN,)),
    ]
    assert any("scripts/dependency_governance.py" in part for command in commands for part in command)
    assert (tmp_path / "artifacts" / "dependency-audit-summary.json").exists()


def test_run_security_governance_fails_only_on_high_or_critical_vulnerabilities(tmp_path: Path) -> None:
    module = load_module("scripts/workflows/run_security_governance.py", "run_security_governance_threshold")

    medium_result = module.evaluate_audit_report(
        "runtime",
        tmp_path / "medium.json",
        {
            "dependencies": [
                {
                    "name": "example-medium",
                    "vulns": [{"id": "MEDIUM-1", "severity": "medium"}],
                }
            ]
        },
    )
    high_result = module.evaluate_audit_report(
        "runtime",
        tmp_path / "high.json",
        {
            "dependencies": [
                {
                    "name": "example-high",
                    "vulns": [
                        {"id": "HIGH-1", "severity": [{"score": "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H"}]}
                    ],
                }
            ]
        },
    )

    assert medium_result.max_severity == 4.0
    assert medium_result.failing_findings == []
    assert high_result.max_severity == 9.8
    assert high_result.failing_findings[0].vulnerability_id == "HIGH-1"


def test_trigger_job_uses_env_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/ops/trigger_job.py", "trigger_job")
    monkeypatch.setattr(module, "_az_cli", lambda: "az")
    commands: list[list[str]] = []
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda command, check: commands.append(list(command)) or subprocess.CompletedProcess(command, 0),
    )

    resolved = module.start_job(
        job_key="silver_market",
        resource_group="rg",
        environment={"SILVER_MARKET_JOB": "custom-silver-market-job"},
    )

    assert resolved == "custom-silver-market-job"
    assert commands == [
        [
            "az",
            "containerapp",
            "job",
            "start",
            "--name",
            "custom-silver-market-job",
            "--resource-group",
            "rg",
        ]
    ]


def test_trigger_job_resolves_azure_cli_executable(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/ops/trigger_job.py", "trigger_job_resolves_az")
    monkeypatch.delenv(module.AZURE_CLI_EXECUTABLE_ENV, raising=False)
    monkeypatch.setattr(module.shutil, "which", lambda executable: "C:/AzureCLI/az.cmd" if executable == "az" else None)

    assert module._az_cli() == "C:/AzureCLI/az.cmd"

    monkeypatch.setenv(module.AZURE_CLI_EXECUTABLE_ENV, "D:/tools/az.cmd")

    assert module._az_cli() == "D:/tools/az.cmd"


def test_trigger_job_supports_backtest_reconcile_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/ops/trigger_job.py", "trigger_job_reconcile")
    monkeypatch.setattr(module, "_az_cli", lambda: "az")
    commands: list[list[str]] = []
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda command, check: commands.append(list(command)) or subprocess.CompletedProcess(command, 0),
    )

    resolved = module.start_job(
        job_key="backtests-reconcile",
        resource_group="rg",
        environment={"BACKTEST_RECONCILE_JOB": "custom-backtests-reconcile-job"},
    )

    assert resolved == "custom-backtests-reconcile-job"
    assert commands == [
        [
            "az",
            "containerapp",
            "job",
            "start",
            "--name",
            "custom-backtests-reconcile-job",
            "--resource-group",
            "rg",
        ]
    ]


def test_trigger_job_supports_results_reconcile_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/ops/trigger_job.py", "trigger_job_results_reconcile")
    monkeypatch.setattr(module, "_az_cli", lambda: "az")
    commands: list[list[str]] = []
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda command, check: commands.append(list(command)) or subprocess.CompletedProcess(command, 0),
    )

    resolved = module.start_job(
        job_key="results-reconcile",
        resource_group="rg",
        environment={"RESULTS_RECONCILE_JOB": "custom-results-reconcile-job"},
    )

    assert resolved == "custom-results-reconcile-job"
    assert commands == [
        [
            "az",
            "containerapp",
            "job",
            "start",
            "--name",
            "custom-results-reconcile-job",
            "--resource-group",
            "rg",
        ]
    ]


def test_trigger_job_supports_symbol_cleanup_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/ops/trigger_job.py", "trigger_job_symbol_cleanup")
    monkeypatch.setattr(module, "_az_cli", lambda: "az")
    commands: list[list[str]] = []
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda command, check: commands.append(list(command)) or subprocess.CompletedProcess(command, 0),
    )

    resolved = module.start_job(
        job_key="symbol-cleanup",
        resource_group="rg",
        environment={"SYMBOL_CLEANUP_JOB": "custom-symbol-cleanup-job"},
    )

    assert resolved == "custom-symbol-cleanup-job"
    assert commands == [
        [
            "az",
            "containerapp",
            "job",
            "start",
            "--name",
            "custom-symbol-cleanup-job",
            "--resource-group",
            "rg",
        ]
    ]


def test_trigger_job_supports_bronze_quiver_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/ops/trigger_job.py", "trigger_job_bronze_quiver")
    monkeypatch.setattr(module, "_az_cli", lambda: "az")
    commands: list[list[str]] = []
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda command, check: commands.append(list(command)) or subprocess.CompletedProcess(command, 0),
    )

    resolved = module.start_job(
        job_key="bronze-quiver",
        resource_group="rg",
        environment={"BRONZE_QUIVER_JOB": "custom-bronze-quiver-job"},
    )

    assert resolved == "custom-bronze-quiver-job"
    assert commands == [
        [
            "az",
            "containerapp",
            "job",
            "start",
            "--name",
            "custom-bronze-quiver-job",
            "--resource-group",
            "rg",
        ]
    ]


def test_trigger_job_supports_bronze_economic_catalyst_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/ops/trigger_job.py", "trigger_job_bronze_economic_catalyst")
    monkeypatch.setattr(module, "_az_cli", lambda: "az")
    commands: list[list[str]] = []
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda command, check: commands.append(list(command)) or subprocess.CompletedProcess(command, 0),
    )

    resolved = module.start_job(
        job_key="bronze_economic_catalyst",
        resource_group="rg",
        environment={"BRONZE_ECONOMIC_CATALYST_JOB": "custom-bronze-economic-catalyst-job"},
    )

    assert resolved == "custom-bronze-economic-catalyst-job"
    assert commands == [
        [
            "az",
            "containerapp",
            "job",
            "start",
            "--name",
            "custom-bronze-economic-catalyst-job",
            "--resource-group",
            "rg",
        ]
    ]


def test_trigger_job_supports_silver_economic_catalyst_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/ops/trigger_job.py", "trigger_job_silver_economic_catalyst")
    monkeypatch.setattr(module, "_az_cli", lambda: "az")
    commands: list[list[str]] = []
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda command, check: commands.append(list(command)) or subprocess.CompletedProcess(command, 0),
    )

    resolved = module.start_job(
        job_key="silver_economic_catalyst",
        resource_group="rg",
        environment={"SILVER_ECONOMIC_CATALYST_JOB": "custom-silver-economic-catalyst-job"},
    )

    assert resolved == "custom-silver-economic-catalyst-job"
    assert commands == [
        [
            "az",
            "containerapp",
            "job",
            "start",
            "--name",
            "custom-silver-economic-catalyst-job",
            "--resource-group",
            "rg",
        ]
    ]


def test_trigger_job_supports_gold_economic_catalyst_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/ops/trigger_job.py", "trigger_job_gold_economic_catalyst")
    monkeypatch.setattr(module, "_az_cli", lambda: "az")
    commands: list[list[str]] = []
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda command, check: commands.append(list(command)) or subprocess.CompletedProcess(command, 0),
    )

    resolved = module.start_job(
        job_key="gold_economic_catalyst",
        resource_group="rg",
        environment={"GOLD_ECONOMIC_CATALYST_JOB": "custom-gold-economic-catalyst-job"},
    )

    assert resolved == "custom-gold-economic-catalyst-job"
    assert commands == [
        [
            "az",
            "containerapp",
            "job",
            "start",
            "--name",
            "custom-gold-economic-catalyst-job",
            "--resource-group",
            "rg",
        ]
    ]


def test_trigger_job_supports_quiver_historical_template_override(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/ops/trigger_job.py", "trigger_job_quiver_backfill")
    monkeypatch.setattr(module, "_az_cli", lambda: "az")
    commands: list[list[str]] = []
    rendered_templates: list[dict] = []
    yaml_paths: list[Path] = []

    live_template = """
serviceAccountName: asset-allocation-sa
containers:
- name: bronze-quiver-job
  image: registry/image@sha256:1234
  env:
  - name: QUIVER_DATA_JOB_MODE
    value: incremental
  - name: QUIVER_DATA_MAX_PAGES_PER_REQUEST
    value: "100"
  - name: QUIVER_DATA_MIN_EVENT_DATE
    value: "2020-01-01"
  - name: POSTGRES_DSN
    secretRef: pg-dsn
"""

    def fake_check_output(command, text):
        commands.append(list(command))
        assert command[:4] == ["az", "containerapp", "job", "show"]
        assert command[-4:] == ["--query", "properties.template", "--output", "yaml"]
        assert text is True
        return live_template

    def fake_run(command, check):
        commands.append(list(command))
        assert check is True
        yaml_path = Path(command[-1])
        yaml_paths.append(yaml_path)
        rendered_templates.append(yaml.safe_load(yaml_path.read_text(encoding="utf-8")))
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(module.subprocess, "check_output", fake_check_output)
    monkeypatch.setattr(module.subprocess, "run", fake_run)

    resolved = module.start_job(
        job_key="bronze-quiver",
        resource_group="rg",
        environment={"BRONZE_QUIVER_JOB": "bronze-quiver-job"},
        mode="historical_backfill",
    )

    assert resolved == "bronze-quiver-job"
    assert commands[1][:6] == ["az", "containerapp", "job", "start", "--name", "bronze-quiver-job"]
    assert commands[1][-2] == "--yaml"
    assert rendered_templates[0]["containers"][0]["env"][0] == {
        "name": "QUIVER_DATA_JOB_MODE",
        "value": "historical_backfill",
    }
    assert rendered_templates[0]["containers"][0]["env"][1] == {
        "name": "QUIVER_DATA_MAX_PAGES_PER_REQUEST",
        "value": "0",
    }
    assert rendered_templates[0]["containers"][0]["env"][2] == {
        "name": "QUIVER_DATA_MIN_EVENT_DATE",
        "value": "",
    }
    assert rendered_templates[0]["containers"][0]["env"][3] == {
        "name": "POSTGRES_DSN",
        "secretRef": "pg-dsn",
    }
    assert all(command[3] != "update" for command in commands)
    assert yaml_paths and not yaml_paths[0].exists()


def test_delete_retired_jobs_deletes_only_existing_targets(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/workflows/delete_retired_jobs.py", "delete_retired_jobs")
    deleted: list[str] = []

    def fake_run(command, check, stdout, stderr):
        assert command[:4] == ["az", "containerapp", "job", "show"]
        job_name = command[5]
        return subprocess.CompletedProcess(command, 0 if job_name == "bronze-quiver-data-job" else 1)

    def fake_check_call(command):
        assert command[:4] == ["az", "containerapp", "job", "delete"]
        deleted.append(command[5])
        return 0

    monkeypatch.setattr(module.subprocess, "run", fake_run)
    monkeypatch.setattr(module.subprocess, "check_call", fake_check_call)

    result = module.delete_retired_jobs(resource_group="rg")

    assert result == ("bronze-quiver-data-job",)
    assert deleted == ["bronze-quiver-data-job"]


def test_check_fast_gate_runs_ruff_before_fast_tests(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/run_quality_gate.py", "run_quality_gate")
    commands: list[tuple[list[str], Path]] = []

    monkeypatch.setattr(module, "resolve_python", lambda: "/python")
    monkeypatch.setattr(module, "run", lambda command, cwd: commands.append((list(command), cwd)) or 0)

    exit_code = module.main(["scripts/run_quality_gate.py", "check-fast"])

    assert exit_code == 0
    assert commands == [
        (["/python", "-m", "ruff", "check", "."], module.REPO_ROOT),
        (["/python", "-m", "pytest", "-q", *module.FAST_TESTS], module.REPO_ROOT),
    ]
    assert "tests/tasks/test_platinum_rankings.py" in module.FAST_TESTS
    assert "tests/core/ranking_engine/test_service.py" in module.FAST_TESTS


def test_test_fast_gate_includes_platinum_ranking_tests(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/run_quality_gate.py", "run_quality_gate_test_fast")

    monkeypatch.setattr(module, "resolve_python", lambda: "/python")

    commands = module.build_commands("test-fast")

    assert commands == [(["/python", "-m", "pytest", "-q", *module.FAST_TESTS], module.REPO_ROOT)]
    assert "tests/tasks/test_platinum_rankings.py" in commands[0][0]
    assert "tests/core/ranking_engine/test_service.py" in commands[0][0]


def test_platinum_rankings_gate_runs_only_focused_ranking_tests(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/run_quality_gate.py", "run_quality_gate_platinum")

    monkeypatch.setattr(module, "resolve_python", lambda: "/python")

    assert module.build_commands("test-platinum-rankings") == [
        (["/python", "-m", "pytest", "-q", *module.PLATINUM_RANKING_TESTS], module.REPO_ROOT)
    ]
    assert module.PLATINUM_RANKING_TESTS == [
        "tests/tasks/test_platinum_rankings.py",
        "tests/core/ranking_engine/test_service.py",
    ]
    assert "tests/core/test_symbol_cleanup_runtime.py" in module.FAST_TESTS
    assert "tests/tasks/test_symbol_cleanup_worker.py" in module.FAST_TESTS


def test_check_fast_gate_stops_after_first_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_module("scripts/run_quality_gate.py", "run_quality_gate_failure")
    commands: list[tuple[list[str], Path]] = []

    monkeypatch.setattr(module, "resolve_python", lambda: "/python")

    def fake_run(command: list[str], cwd: Path) -> int:
        commands.append((list(command), cwd))
        return 1 if command[:4] == ["/python", "-m", "ruff", "check"] else 0

    monkeypatch.setattr(module, "run", fake_run)

    exit_code = module.main(["scripts/run_quality_gate.py", "check-fast"])

    assert exit_code == 1
    assert commands == [
        (["/python", "-m", "ruff", "check", "."], module.REPO_ROOT),
    ]
