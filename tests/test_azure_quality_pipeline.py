from __future__ import annotations

from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]


def test_quality_docker_build_uses_cacheonly_buildx_output() -> None:
    quality = (REPO_ROOT / "azure-pipelines" / "quality.yml").read_text(encoding="utf-8")

    assert "docker buildx version" in quality
    assert "DOCKER_BUILDKIT=1 docker buildx build --progress=plain --pull \\" in quality
    assert "--output=type=cacheonly \\" in quality
    assert "--tag asset-allocation-jobs:ci" not in quality
