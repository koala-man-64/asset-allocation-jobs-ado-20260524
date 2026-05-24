from __future__ import annotations

import argparse
import importlib
import importlib.metadata
from pathlib import Path
import subprocess
import sys
import tomllib


REQUIRED_SHARED_PACKAGES = (
    "asset-allocation-contracts",
    "asset-allocation-runtime-common",
)
REQUIRED_SHARED_IMPORTS = {
    "asset-allocation-contracts": "asset_allocation_contracts",
    "asset-allocation-runtime-common": "asset_allocation_runtime_common",
}


def is_current_python_executable(python_exe: str) -> bool:
    return Path(python_exe).resolve() == Path(sys.executable).resolve()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate that the pinned shared packages resolve together from the configured package indexes."
    )
    parser.add_argument("--repo-root", default=".", help="Repository root containing pyproject.toml.")
    parser.add_argument("--contracts-version", help="Override the contracts version to validate.")
    parser.add_argument("--runtime-common-version", help="Override the runtime-common version to validate.")
    return parser.parse_args()


def read_shared_dependency_versions(pyproject_path: Path) -> dict[str, str]:
    pyproject = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    versions: dict[str, str] = {}
    for dependency in pyproject["project"]["dependencies"]:
        if dependency.startswith("asset-allocation-"):
            name, version = dependency.split("==", 1)
            versions[name] = version

    missing = [name for name in REQUIRED_SHARED_PACKAGES if name not in versions]
    if missing:
        missing_text = ", ".join(missing)
        raise ValueError(f"Missing shared dependency pins in {pyproject_path}: {missing_text}")

    return versions


def validate_shared_dependency_compatibility(
    *,
    python_exe: str,
    contracts_version: str,
    runtime_common_version: str,
) -> None:
    command = [
        python_exe,
        "-m",
        "pip",
        "install",
        "--dry-run",
        "--ignore-installed",
        f"asset-allocation-contracts=={contracts_version}",
        f"asset-allocation-runtime-common=={runtime_common_version}",
    ]
    completed = subprocess.run(command, check=False, text=True, capture_output=True)
    if completed.returncode == 0:
        return

    details = completed.stderr.strip() or completed.stdout.strip() or "pip reported a dependency resolution failure."
    if "No matching distribution found for asset-allocation-" in details:
        details += (
            "\n\nAction: authenticate and configure the Azure Artifacts package feed before running this gate. "
            "In Azure Pipelines, run PipAuthenticate first. Locally, configure pip with the project feed "
            "without echoing tokens or secrets."
        )
    raise SystemExit(
        "Shared package pins do not resolve together:\n"
        f"- asset-allocation-contracts=={contracts_version}\n"
        f"- asset-allocation-runtime-common=={runtime_common_version}\n\n"
        f"{details}"
    )


def validate_active_shared_dependency_versions(expected_versions: dict[str, str], *, verify_imports: bool = True) -> None:
    mismatches: list[str] = []
    for package_name, expected_version in expected_versions.items():
        try:
            active_version = importlib.metadata.version(package_name)
        except importlib.metadata.PackageNotFoundError:
            mismatches.append(f"- {package_name} is not installed in the active environment")
            continue
        if active_version != expected_version:
            mismatches.append(
                f"- {package_name} active version {active_version} does not match pinned version {expected_version}"
            )
            continue

        if not verify_imports:
            continue

        import_name = REQUIRED_SHARED_IMPORTS[package_name]
        try:
            importlib.import_module(import_name)
        except Exception as exc:
            mismatches.append(
                f"- {package_name} metadata version {active_version} is installed, "
                f"but importing {import_name} failed: {type(exc).__name__}: {exc}"
            )
    if mismatches:
        raise SystemExit("Active shared package versions differ from repo pins or imports failed:\n" + "\n".join(mismatches))


def validate_repo_shared_dependency_compatibility(
    *,
    repo_root: Path,
    python_exe: str,
    contracts_version: str | None = None,
    runtime_common_version: str | None = None,
) -> tuple[str, str]:
    versions = read_shared_dependency_versions(repo_root / "pyproject.toml")
    resolved_contracts_version = contracts_version or versions["asset-allocation-contracts"]
    resolved_runtime_common_version = runtime_common_version or versions["asset-allocation-runtime-common"]
    validate_shared_dependency_compatibility(
        python_exe=python_exe,
        contracts_version=resolved_contracts_version,
        runtime_common_version=resolved_runtime_common_version,
    )
    validate_active_shared_dependency_versions(
        {
            "asset-allocation-contracts": resolved_contracts_version,
            "asset-allocation-runtime-common": resolved_runtime_common_version,
        },
        verify_imports=is_current_python_executable(python_exe),
    )
    return resolved_contracts_version, resolved_runtime_common_version


def main() -> None:
    args = parse_args()
    contracts_version, runtime_common_version = validate_repo_shared_dependency_compatibility(
        repo_root=Path(args.repo_root),
        python_exe=sys.executable,
        contracts_version=args.contracts_version,
        runtime_common_version=args.runtime_common_version,
    )
    print(
        "Shared package pins resolve: "
        f"asset-allocation-contracts=={contracts_version}, "
        f"asset-allocation-runtime-common=={runtime_common_version}"
    )


if __name__ == "__main__":
    main()
