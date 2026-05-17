from __future__ import annotations

from pathlib import Path
import tomllib


REPO_ROOT = Path(__file__).resolve().parents[2]
REQUIREMENTS = REPO_ROOT / "requirements.txt"
REQUIREMENTS_LOCK = REPO_ROOT / "requirements.lock.txt"
PYPROJECT = REPO_ROOT / "pyproject.toml"


def _get_pinned_version(path: Path, package_name: str) -> str | None:
    prefix = f"{package_name.lower()}=="
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.lower().startswith(prefix):
            return line.split("==", 1)[1].strip()
    return None


def _shared_dependency_versions_from_pyproject() -> dict[str, str]:
    pyproject = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))
    versions: dict[str, str] = {}
    for dependency in pyproject["project"]["dependencies"]:
        if not dependency.startswith("asset-allocation-") or "==" not in dependency:
            continue
        name, version = dependency.split("==", 1)
        versions[name] = version
    return versions


def test_sqlalchemy_present_and_consistent_across_runtime_manifests() -> None:
    req_version = _get_pinned_version(REQUIREMENTS, "sqlalchemy")
    lock_version = _get_pinned_version(REQUIREMENTS_LOCK, "sqlalchemy")

    assert req_version is not None, "sqlalchemy must be pinned in requirements.txt"
    assert lock_version is not None, "sqlalchemy must be pinned in requirements.lock.txt"
    assert req_version == lock_version, (
        f"sqlalchemy version mismatch: requirements.txt={req_version} requirements.lock.txt={lock_version}"
    )


def test_sqlalchemy_declared_in_pyproject_runtime_dependencies() -> None:
    text = PYPROJECT.read_text(encoding="utf-8").lower()
    assert '"sqlalchemy==' in text, "pyproject runtime dependencies must include pinned sqlalchemy"


def test_shared_package_pins_match_across_runtime_manifests() -> None:
    expected = _shared_dependency_versions_from_pyproject()

    for package_name, expected_version in expected.items():
        assert _get_pinned_version(REQUIREMENTS, package_name) == expected_version
        assert _get_pinned_version(REQUIREMENTS_LOCK, package_name) == expected_version
        assert f'"{package_name}=={expected_version}"' in PYPROJECT.read_text(encoding="utf-8")
