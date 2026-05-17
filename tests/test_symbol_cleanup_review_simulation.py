from __future__ import annotations

import importlib.util
import json
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType


def repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def load_module(relative_path: str, module_name: str) -> ModuleType:
    path = repo_root() / relative_path
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise AssertionError(f"Could not load module from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_default_simulation_produces_closeout_ready_run_review_evidence() -> None:
    module = load_module("scripts/ops/simulate_symbol_cleanup_review.py", "simulate_symbol_cleanup_review")

    evidence = module.simulate_symbol_cleanup_review(now=datetime(2026, 5, 17, 6, 45, tzinfo=UTC))

    assert evidence["simulationOnly"] is True
    assert evidence["run"]["runId"] == "sim-run-20260517T064500Z"
    assert evidence["run"]["status"] == "completed"
    assert evidence["run"]["completedCount"] == 1
    assert evidence["run"]["failedCount"] == 0
    assert evidence["run"]["acceptedUpdateCount"] > 0
    assert evidence["dataQuality"]["closeoutReady"] is True
    assert evidence["operatorSteps"][0]["path"] == "/api/system/symbol-enrichment/enqueue"
    assert evidence["operatorSteps"][1]["command"].startswith("python scripts\\ops\\trigger_job.py")
    assert evidence["runReview"]["completedRows"][0]["symbol"] == "MSFT"
    assert evidence["runReview"]["completedRows"][0]["resultJson"]["profile"]["exchange_mic"] == "XNAS"
    assert [event["phase"] for event in evidence["lifecycleEvents"]] == [
        "preflight_start",
        "preflight_postgres_ok",
        "preflight_control_plane_ok",
        "preflight_ok",
        "claim",
        "complete",
        "pass_complete",
    ]


def test_no_work_simulation_keeps_closeout_gate_open() -> None:
    module = load_module("scripts/ops/simulate_symbol_cleanup_review.py", "simulate_symbol_cleanup_review_no_work")

    evidence = module.simulate_symbol_cleanup_review(
        scenario="no-work",
        now=datetime(2026, 5, 17, 6, 45, tzinfo=UTC),
    )

    assert evidence["run"] is None
    assert evidence["dataQuality"]["closeoutReady"] is False
    assert evidence["runReview"]["completedRows"] == []
    assert evidence["lifecycleEvents"][-2]["phase"] == "no_work"
    assert evidence["lifecycleEvents"][-1]["phase"] == "pass_complete"
    assert evidence["lifecycleEvents"][-1]["claimedCount"] == 0


def test_validation_failure_simulation_records_failed_review_row() -> None:
    module = load_module("scripts/ops/simulate_symbol_cleanup_review.py", "simulate_symbol_cleanup_review_failed")

    evidence = module.simulate_symbol_cleanup_review(
        scenario="validation-failure",
        now=datetime(2026, 5, 17, 6, 45, tzinfo=UTC),
    )

    assert evidence["run"]["status"] == "failed"
    assert evidence["run"]["failedCount"] == 1
    assert evidence["dataQuality"]["closeoutReady"] is False
    assert evidence["runReview"]["completedRows"] == []
    assert evidence["runReview"]["failedRows"][0]["symbol"] == "MSFT"
    assert "AI did not return requested fields" in evidence["runReview"]["failedRows"][0]["lastError"]


def test_cli_writes_json_evidence(tmp_path: Path, capsys) -> None:
    module = load_module("scripts/ops/simulate_symbol_cleanup_review.py", "simulate_symbol_cleanup_review_cli")
    output_path = tmp_path / "evidence.json"

    assert module.main(["--symbol", "AAPL", "--output-json", str(output_path), "--compact"]) == 0

    written = json.loads(output_path.read_text(encoding="utf-8"))
    printed = json.loads(capsys.readouterr().out)
    assert written == printed
    assert written["runReview"]["completedRows"][0]["symbol"] == "AAPL"
