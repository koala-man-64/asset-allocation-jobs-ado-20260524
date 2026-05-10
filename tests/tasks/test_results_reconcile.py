from __future__ import annotations

from dataclasses import dataclass

import pytest

from tasks import results_reconcile


@dataclass(frozen=True)
class _Result:
    rankingDirtyCount: int = 0
    rankingNoopCount: int = 0
    canonicalEnqueuedCount: int = 0
    canonicalUpToDateCount: int = 0
    canonicalSkippedCount: int = 0
    publicationSignalsProcessedCount: int = 0
    publicationSignalsErrorCount: int = 0
    errorCount: int = 0
    errors: list[str] | None = None


def test_main_always_runs_live_reconcile_and_returns_zero(monkeypatch) -> None:
    calls = 0

    class _Repo:
        def reconcile(self) -> _Result:
            nonlocal calls
            calls += 1
            return _Result(errors=[])

    monkeypatch.setattr(results_reconcile, "ResultsRepository", lambda: _Repo())

    assert results_reconcile.main() == 0
    assert calls == 1


def test_main_returns_nonzero_on_errors(monkeypatch) -> None:
    calls = 0

    class _Repo:
        def reconcile(self) -> _Result:
            nonlocal calls
            calls += 1
            return _Result(
                publicationSignalsProcessedCount=1,
                publicationSignalsErrorCount=1,
                errorCount=1,
                errors=["publication:regime:boom"],
            )

    monkeypatch.setattr(results_reconcile, "ResultsRepository", lambda: _Repo())

    assert results_reconcile.main() == 1
    assert calls == 1


def test_main_propagates_repository_validation_errors(monkeypatch) -> None:
    class _Repo:
        def reconcile(self) -> _Result:
            raise ValueError("Results reconcile response was not a JSON object.")

    monkeypatch.setattr(results_reconcile, "ResultsRepository", lambda: _Repo())

    with pytest.raises(ValueError, match="Results reconcile response was not a JSON object"):
        results_reconcile.main()
