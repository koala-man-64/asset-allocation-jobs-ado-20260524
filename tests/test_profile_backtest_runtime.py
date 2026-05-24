from __future__ import annotations

import importlib.util
from pathlib import Path
import sys
from types import ModuleType

import pytest


def load_profile_module() -> ModuleType:
    module_path = Path(__file__).resolve().parents[1] / "scripts" / "profile_backtest_runtime.py"
    spec = importlib.util.spec_from_file_location("profile_backtest_runtime_under_test", module_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_parse_args_requires_explicit_environment(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    module = load_profile_module()
    monkeypatch.setattr(sys, "argv", ["profile_backtest_runtime.py", "--run-id", "run-1"])

    with pytest.raises(SystemExit) as exc:
        module.parse_args()

    assert exc.value.code == 2
    assert "--environment" in capsys.readouterr().err


def test_validate_non_production_environment_accepts_known_non_prod_values() -> None:
    module = load_profile_module()

    assert module.validate_non_production_environment("staging-eastus") == "staging-eastus"
    assert module.validate_non_production_environment("non-prod") == "non-prod"


@pytest.mark.parametrize("value", ["prod", "production", "prd", "live", "aa-prod", "qa-prod", "preprod"])
def test_validate_non_production_environment_rejects_prod_like_values(value: str) -> None:
    module = load_profile_module()

    with pytest.raises(SystemExit) as exc:
        module.validate_non_production_environment(value)

    assert "production-like environment" in str(exc.value)


def test_main_rejects_prod_environment_before_dsn(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_profile_module()
    monkeypatch.setattr(
        sys,
        "argv",
        ["profile_backtest_runtime.py", "--run-id", "run-1", "--environment", "prod"],
    )

    with pytest.raises(SystemExit) as exc:
        module.main()

    message = str(exc.value)
    assert "production-like environment" in message
    assert "--dsn or POSTGRES_DSN is required" not in message
