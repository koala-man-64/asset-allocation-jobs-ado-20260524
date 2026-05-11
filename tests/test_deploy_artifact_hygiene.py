from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys


def repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _scanner(*paths: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            sys.executable,
            str(repo_root() / "scripts" / "azure-devops" / "assert_clean_artifacts.py"),
            *(str(path) for path in paths),
        ],
        check=False,
        capture_output=True,
        text=True,
    )


def test_clean_artifact_scanner_rejects_secret_patterns(tmp_path: Path) -> None:
    secret_like = tmp_path / "rendered.yaml"
    secret_like.write_text(
        "\n".join(
            [
                "connection: " + "DefaultEndpointsProtocol=https;AccountName=test;Account" + "Key=fake;",
                "dsn: " + "postgresql://user:" + "pass@localhost:5432/asset_allocation",
                "key: " + "-----BEGIN " + "PRIVATE KEY-----",
            ]
        ),
        encoding="utf-8",
    )

    completed = _scanner(tmp_path)

    assert completed.returncode == 1
    assert "Refusing to publish secret-bearing artifacts" in completed.stderr


def test_clean_artifact_scanner_allows_sanitized_jobs_deploy_evidence(tmp_path: Path) -> None:
    evidence_dir = tmp_path / "artifacts"
    redacted_dir = evidence_dir / "deploy-support" / "redacted-manifests"
    redacted_dir.mkdir(parents=True)
    (redacted_dir / "job_example.yaml").write_text(
        "\n".join(
            [
                "name: bronze-example-job",
                "properties:",
                "  configuration:",
                "    secrets:",
                "      - name: postgres-dsn",
                "        value: <redacted>",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    (evidence_dir / "previous-job-images.json").write_text(
        json.dumps({"bronze-example-job": "registry.azurecr.io/asset-allocation-jobs@sha256:" + "b" * 64})
        + "\n",
        encoding="utf-8",
    )
    (evidence_dir / "deploy-support" / "deploy-provenance.json").write_text(
        json.dumps(
            {
                "image_digest": "registry.azurecr.io/asset-allocation-jobs@sha256:" + "a" * 64,
                "release_source_sha": "c" * 40,
                "deploy_source": "jobs-release",
                "rollback_reason": "",
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )

    completed = _scanner(evidence_dir)

    assert completed.returncode == 0
    assert completed.stderr == ""
