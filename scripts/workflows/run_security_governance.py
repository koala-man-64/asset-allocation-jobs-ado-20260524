import argparse
from dataclasses import asdict, dataclass
import hashlib
import json
import math
from pathlib import Path
import subprocess
import sys


IGNORED_DEV_VULN = "GHSA-5239-wwwm-4pmq"
PIP_AUDIT_VERSION = "2.10.0"
PIP_AUDIT_WHEEL_SHA256 = "16e02093872fac97580303f0848fa3ad64f7ecf600736ea7835a2b24de49613f"
AUDIT_FAIL_THRESHOLD = 7.0


@dataclass(frozen=True)
class AuditFinding:
    source: str
    package: str
    vulnerability_id: str
    severity: str | None
    severity_score: float | None


@dataclass(frozen=True)
class AuditResult:
    source: str
    report_path: str
    finding_count: int
    unknown_severity_count: int
    max_severity: float | None
    failing_findings: list[AuditFinding]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run dependency auditing and governance checks.")
    parser.add_argument("--artifacts-dir", default="artifacts", help="Directory to write generated reports into.")
    return parser.parse_args()


def run(command: list[str], *, allow_failure: bool = False) -> subprocess.CompletedProcess[str]:
    completed = subprocess.run(command, check=False, text=True)
    if not allow_failure and completed.returncode != 0:
        raise subprocess.CalledProcessError(completed.returncode, command)
    return completed


def _round_up_1(value: float) -> float:
    return math.ceil((value * 10.0) - 1e-9) / 10.0


def _cvss_v3_base_score(vector: str) -> float | None:
    if not vector.startswith(("CVSS:3.0/", "CVSS:3.1/")):
        return None
    metrics = {}
    for part in vector.split("/")[1:]:
        if ":" not in part:
            continue
        key, value = part.split(":", 1)
        metrics[key] = value
    required = {"AV", "AC", "PR", "UI", "S", "C", "I", "A"}
    if not required.issubset(metrics):
        return None

    av = {"N": 0.85, "A": 0.62, "L": 0.55, "P": 0.2}.get(metrics["AV"])
    ac = {"L": 0.77, "H": 0.44}.get(metrics["AC"])
    ui = {"N": 0.85, "R": 0.62}.get(metrics["UI"])
    cia = {"H": 0.56, "L": 0.22, "N": 0.0}
    c = cia.get(metrics["C"])
    i = cia.get(metrics["I"])
    a = cia.get(metrics["A"])
    if None in (av, ac, ui, c, i, a):
        return None

    scope_changed = metrics["S"] == "C"
    pr = (
        {"N": 0.85, "L": 0.68, "H": 0.5}.get(metrics["PR"])
        if scope_changed
        else {"N": 0.85, "L": 0.62, "H": 0.27}.get(metrics["PR"])
    )
    if pr is None:
        return None

    impact = 1 - ((1 - c) * (1 - i) * (1 - a))
    if impact <= 0:
        return 0.0
    exploitability = 8.22 * av * ac * pr * ui
    if scope_changed:
        impact_score = 7.52 * (impact - 0.029) - 3.25 * ((impact - 0.02) ** 15)
        return _round_up_1(min(1.08 * (impact_score + exploitability), 10.0))
    return _round_up_1(min((6.42 * impact) + exploitability, 10.0))


def _score_from_value(value: object) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        normalized = value.strip()
        if not normalized:
            return None
        try:
            return float(normalized)
        except ValueError:
            pass
        cvss_score = _cvss_v3_base_score(normalized)
        if cvss_score is not None:
            return cvss_score
        return {
            "critical": 9.0,
            "high": 7.0,
            "medium": 4.0,
            "moderate": 4.0,
            "low": 0.1,
            "none": 0.0,
        }.get(normalized.lower())
    if isinstance(value, list):
        scores = [_score_from_value(item) for item in value]
        scores = [score for score in scores if score is not None]
        return max(scores, default=None)
    if isinstance(value, dict):
        database_specific = value.get("database_specific")
        scores = [
            _score_from_value(value.get("score")),
            _score_from_value(value.get("baseScore")),
            _score_from_value(value.get("cvssScore")),
            _score_from_value(value.get("severity")),
            _score_from_value(database_specific.get("severity") if isinstance(database_specific, dict) else None),
        ]
        scores = [score for score in scores if score is not None]
        return max(scores, default=None)
    return None


def _severity_label(score: float | None) -> str | None:
    if score is None:
        return None
    if score >= 9.0:
        return "critical"
    if score >= 7.0:
        return "high"
    if score >= 4.0:
        return "medium"
    if score > 0.0:
        return "low"
    return "none"


def _iter_vulnerabilities(report: dict[str, object]) -> list[tuple[str, dict[str, object]]]:
    findings: list[tuple[str, dict[str, object]]] = []
    dependencies = report.get("dependencies")
    if isinstance(dependencies, list):
        for dependency in dependencies:
            if not isinstance(dependency, dict):
                continue
            package = str(dependency.get("name") or "unknown")
            vulns = dependency.get("vulns") or []
            if isinstance(vulns, list):
                findings.extend((package, vuln) for vuln in vulns if isinstance(vuln, dict))

    vulnerabilities = report.get("vulnerabilities")
    if isinstance(vulnerabilities, list):
        for vulnerability in vulnerabilities:
            if not isinstance(vulnerability, dict):
                continue
            package_data = vulnerability.get("package")
            package = "unknown"
            if isinstance(package_data, dict):
                package = str(package_data.get("name") or package)
            findings.append((package, vulnerability))
    return findings


def evaluate_audit_report(source: str, report_path: Path, report: dict[str, object]) -> AuditResult:
    findings: list[AuditFinding] = []
    for package, vulnerability in _iter_vulnerabilities(report):
        score = _score_from_value(vulnerability)
        vulnerability_id = str(
            vulnerability.get("id")
            or vulnerability.get("vulnerability_id")
            or vulnerability.get("aliases")
            or "unknown"
        )
        findings.append(
            AuditFinding(
                source=source,
                package=package,
                vulnerability_id=vulnerability_id,
                severity=_severity_label(score),
                severity_score=score,
            )
        )
    scored = [finding.severity_score for finding in findings if finding.severity_score is not None]
    failing = [finding for finding in findings if (finding.severity_score or 0.0) >= AUDIT_FAIL_THRESHOLD]
    return AuditResult(
        source=source,
        report_path=str(report_path),
        finding_count=len(findings),
        unknown_severity_count=sum(1 for finding in findings if finding.severity_score is None),
        max_severity=max(scored, default=None),
        failing_findings=failing,
    )


def install_pip_audit(python_exe: str, artifacts_dir: Path) -> None:
    scanner_dir = artifacts_dir / "scanner"
    scanner_dir.mkdir(parents=True, exist_ok=True)
    run([python_exe, "-m", "pip", "download", "--no-deps", "--dest", str(scanner_dir), f"pip-audit=={PIP_AUDIT_VERSION}"])
    wheels = sorted(scanner_dir.glob(f"pip_audit-{PIP_AUDIT_VERSION}-*.whl"))
    if not wheels:
        raise SystemExit(f"pip-audit=={PIP_AUDIT_VERSION} wheel was not downloaded.")
    wheel = wheels[0]
    actual_hash = hashlib.sha256(wheel.read_bytes()).hexdigest()
    if actual_hash != PIP_AUDIT_WHEEL_SHA256:
        raise SystemExit(
            f"pip-audit wheel checksum mismatch: expected {PIP_AUDIT_WHEEL_SHA256}, got {actual_hash}"
        )
    print(f"Verified pip-audit {PIP_AUDIT_VERSION} wheel sha256 {actual_hash}.")
    run([python_exe, "-m", "pip", "install", str(wheel)])


def run_pip_audit(
    source: str,
    requirements_path: Path,
    output_path: Path,
    *,
    ignore_vulns: tuple[str, ...] = (),
) -> AuditResult:
    command = [
        sys.executable,
        "-m",
        "pip_audit",
        "--progress-spinner",
        "off",
        "-r",
        str(requirements_path),
        "--format",
        "json",
        "-o",
        str(output_path),
    ]
    for vulnerability_id in ignore_vulns:
        command.extend(["--ignore-vuln", vulnerability_id])
    completed = run(command, allow_failure=True)
    if completed.returncode not in (0, 1):
        raise subprocess.CalledProcessError(completed.returncode, command)
    report = json.loads(output_path.read_text(encoding="utf-8"))
    return evaluate_audit_report(source, output_path, report)


def write_audit_summary(artifacts_dir: Path, results: list[AuditResult]) -> None:
    payload = {
        "scanner": "pip-audit",
        "scanner_version": PIP_AUDIT_VERSION,
        "fail_threshold": AUDIT_FAIL_THRESHOLD,
        "results": [asdict(result) for result in results],
    }
    (artifacts_dir / "dependency-audit-summary.json").write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def run_security_governance(artifacts_dir: Path) -> None:
    python_exe = sys.executable
    artifacts_dir.mkdir(parents=True, exist_ok=True)

    run([python_exe, "-m", "pip", "install", "--upgrade", "pip"])
    install_pip_audit(python_exe, artifacts_dir)
    audit_results = [
        run_pip_audit(
            "runtime",
            Path("requirements.lock.txt"),
            artifacts_dir / "pip-audit-runtime.json",
        ),
        run_pip_audit(
            "dev",
            Path("requirements-dev.lock.txt"),
            artifacts_dir / "pip-audit-dev.json",
            ignore_vulns=(IGNORED_DEV_VULN,),
        ),
    ]
    run(
        [
            python_exe,
            "scripts/dependency_governance.py",
            "check",
            "--report",
            str(artifacts_dir / "dependency_governance_report.json"),
        ]
    )
    write_audit_summary(artifacts_dir, audit_results)
    failing_findings = [finding for result in audit_results for finding in result.failing_findings]
    if failing_findings:
        summary = ", ".join(
            f"{finding.package}:{finding.vulnerability_id}:{finding.severity_score}"
            for finding in failing_findings[:10]
        )
        raise SystemExit(f"Dependency audit found high/critical vulnerabilities: {summary}")


def main() -> None:
    args = parse_args()
    run_security_governance(Path(args.artifacts_dir))


if __name__ == "__main__":
    main()
