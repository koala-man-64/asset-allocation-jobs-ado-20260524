from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from scripts.ops import backfill_symbol_metadata as backfill


class _FakeCursor:
    def __init__(self, db: "_FakeDatabase", conn: "_FakeConnection") -> None:
        self.db = db
        self.conn = conn
        self._fetchone: tuple[Any, ...] | None = None
        self._fetchall: list[tuple[Any, ...]] = []

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        return None

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> None:
        params = params or ()
        self.conn.execute_calls.append((sql, params))

        if "SELECT symbol FROM core.symbols" in sql:
            symbols = self.db.select_symbols(sql, params)
            self._fetchall = [(symbol,) for symbol in symbols]
            return

        if "SELECT symbol, description, industry, optionable, is_optionable" in sql:
            symbol = str(params[0]).upper()
            row = self.db.rows.get(symbol)
            self._fetchone = None if row is None else row
            return

        if "UPDATE core.symbols" in sql:
            symbol = str(params[-1]).upper()
            if symbol in self.db.fail_update_symbols:
                raise RuntimeError("provider token=super-secret-value failed")
            self.db.apply_update(sql, params)
            return

        raise AssertionError(f"Unexpected SQL: {sql}")

    def fetchone(self):
        return self._fetchone

    def fetchall(self):
        return self._fetchall


class _FakeConnection:
    def __init__(self, db: "_FakeDatabase") -> None:
        self.db = db
        self.execute_calls: list[tuple[str, tuple[Any, ...]]] = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self.db, self)

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


class _FakeDatabase:
    def __init__(self, rows: dict[str, tuple[Any, ...]]) -> None:
        self.rows = {symbol.upper(): row for symbol, row in rows.items()}
        self.connections: list[_FakeConnection] = []
        self.fail_update_symbols: set[str] = set()
        self.updated_symbols: list[str] = []

    def connect(self, _dsn: str) -> _FakeConnection:
        conn = _FakeConnection(self)
        self.connections.append(conn)
        return conn

    def select_symbols(self, sql: str, params: tuple[Any, ...]) -> list[str]:
        symbol_filter: str | None = None
        limit: int | None = None

        if "upper(symbol) = %s" in sql:
            symbol_filter = str(params[0]).upper()
            if len(params) > 1:
                limit = int(params[-1])
        elif params:
            limit = int(params[-1])

        requires_missing = "NULLIF(btrim(description), '') IS NULL" in sql
        selected: list[str] = []
        for symbol in sorted(self.rows):
            if symbol_filter and symbol != symbol_filter:
                continue
            if requires_missing and not self._row_has_missing_metadata(self.rows[symbol]):
                continue
            selected.append(symbol)
            if limit is not None and len(selected) >= limit:
                break
        return selected

    @staticmethod
    def _row_has_missing_metadata(row: tuple[Any, ...]) -> bool:
        symbol_row = backfill.SymbolRow(
            symbol=row[0],
            description=row[1],
            industry=row[2],
            optionable=row[3],
            is_optionable=row[4],
        )
        return (
            backfill._is_missing_text(symbol_row.description)
            or backfill._is_missing_text(symbol_row.industry)
            or (backfill._is_missing_text(symbol_row.optionable) and symbol_row.is_optionable is None)
        )

    def apply_update(self, sql: str, params: tuple[Any, ...]) -> None:
        symbol = str(params[-1]).upper()
        row = list(self.rows[symbol])
        value_index = 0
        columns = ["description", "industry", "optionable", "is_optionable"]
        positions = {"description": 1, "industry": 2, "optionable": 3, "is_optionable": 4}
        for column in columns:
            if f"{column} = %s" in sql:
                row[positions[column]] = params[value_index]
                value_index += 1
        self.rows[symbol] = tuple(row)
        self.updated_symbols.append(symbol)


class _Provider:
    def __init__(
        self,
        responses: dict[str, backfill.ResolvedMetadata] | None = None,
        fail_symbols: set[str] | None = None,
    ) -> None:
        self.responses = responses or {}
        self.fail_symbols = fail_symbols or set()
        self.seen: list[tuple[str, bool]] = []

    def resolve(self, row: backfill.SymbolRow, *, overwrite: bool) -> backfill.ResolvedMetadata:
        self.seen.append((row.symbol, overwrite))
        if row.symbol in self.fail_symbols:
            raise RuntimeError("Alpha error api_key=secret-token postgresql://user:pass@db.example/app")
        return self.responses.get(row.symbol, backfill.ResolvedMetadata())


def _row(
    symbol: str,
    description: str | None = "Description",
    industry: str | None = "Industry",
    optionable: str | None = "Y",
    is_optionable: bool | None = True,
) -> tuple[Any, ...]:
    return (symbol, description, industry, optionable, is_optionable)


def test_missing_field_selection_and_symbol_targeting() -> None:
    db = _FakeDatabase(
        {
            "AAPL": _row("AAPL", description=None),
            "IBM": _row("IBM", optionable="Y", is_optionable=None),
            "MSFT": _row("MSFT", industry=""),
            "NVDA": _row("NVDA"),
            "TSLA": _row("TSLA", optionable=None, is_optionable=None),
        }
    )

    selected = backfill.select_candidate_symbols(
        "postgresql://test",
        limit=None,
        symbol=None,
        overwrite=False,
        connect_fn=db.connect,
    )

    assert selected == ["AAPL", "MSFT", "TSLA"]

    assert (
        backfill.select_candidate_symbols(
            "postgresql://test",
            limit=None,
            symbol="NVDA",
            overwrite=False,
            connect_fn=db.connect,
        )
        == []
    )
    assert backfill.select_candidate_symbols(
        "postgresql://test",
        limit=None,
        symbol="NVDA",
        overwrite=True,
        connect_fn=db.connect,
    ) == ["NVDA"]


def test_limit_selection_is_deterministic_symbol_order() -> None:
    db = _FakeDatabase(
        {
            "MSFT": _row("MSFT", description=None),
            "AAPL": _row("AAPL", description=None),
            "TSLA": _row("TSLA", description=None),
        }
    )

    selected = backfill.select_candidate_symbols(
        "postgresql://test",
        limit=2,
        symbol=None,
        overwrite=False,
        connect_fn=db.connect,
    )

    assert selected == ["AAPL", "MSFT"]


def test_fill_missing_versus_overwrite() -> None:
    row = backfill.SymbolRow(
        symbol="AAPL",
        description="Existing description",
        industry=None,
        optionable="N",
        is_optionable=False,
    )
    resolved = backfill.ResolvedMetadata(
        description="Provider description",
        industry="Consumer Electronics",
        optionable="Y",
        is_optionable=True,
    )

    assert backfill.build_update_values(row, resolved, overwrite=False) == {"industry": "Consumer Electronics"}
    assert backfill.build_update_values(row, resolved, overwrite=True) == {
        "description": "Provider description",
        "industry": "Consumer Electronics",
        "optionable": "Y",
        "is_optionable": True,
    }


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Y", ("Y", True)),
        ("yes", ("Y", True)),
        (True, ("Y", True)),
        ("1", ("Y", True)),
        ("N", ("N", False)),
        ("false", ("N", False)),
        (0, ("N", False)),
        ("unknown", None),
    ],
)
def test_optionable_normalization(raw: Any, expected: tuple[str, bool] | None) -> None:
    assert backfill.normalize_optionable(raw) == expected


def test_processes_one_symbol_per_commit() -> None:
    db = _FakeDatabase(
        {
            "AAPL": _row("AAPL", description=None, industry=None, optionable=None, is_optionable=None),
            "MSFT": _row("MSFT", description=None, industry=None, optionable=None, is_optionable=None),
        }
    )
    provider = _Provider(
        {
            "AAPL": backfill.ResolvedMetadata(
                description="Apple description",
                industry="Consumer Electronics",
                optionable="Y",
                is_optionable=True,
            ),
            "MSFT": backfill.ResolvedMetadata(
                description="Microsoft description",
                industry="Software",
                optionable="Y",
                is_optionable=True,
            ),
        }
    )

    summary = backfill.run_backfill(
        dsn="postgresql://test",
        provider=provider,
        limit=None,
        symbol=None,
        dry_run=False,
        overwrite=False,
        stop_on_error=False,
        failures_out=Path("failures.jsonl"),
        connect_fn=db.connect,
    )

    process_connections = db.connections[1:]
    assert summary.updated == 2
    assert [conn.commits for conn in process_connections] == [1, 1]
    assert [conn.rollbacks for conn in process_connections] == [0, 0]
    assert db.updated_symbols == ["AAPL", "MSFT"]


def test_rollback_failure_and_resume_continues_with_redacted_jsonl(tmp_path: Path) -> None:
    db = _FakeDatabase(
        {
            "AAPL": _row("AAPL", description=None, industry=None, optionable=None, is_optionable=None),
            "MSFT": _row("MSFT", description=None, industry=None, optionable=None, is_optionable=None),
        }
    )
    db.fail_update_symbols.add("MSFT")
    failures_out = tmp_path / "failures.jsonl"
    provider = _Provider(
        {
            "AAPL": backfill.ResolvedMetadata(description="Apple", industry="Hardware"),
            "MSFT": backfill.ResolvedMetadata(description="Microsoft", industry="Software"),
        }
    )

    summary = backfill.run_backfill(
        dsn="postgresql://test",
        provider=provider,
        limit=None,
        symbol=None,
        dry_run=False,
        overwrite=False,
        stop_on_error=False,
        failures_out=failures_out,
        connect_fn=db.connect,
    )

    process_connections = db.connections[1:]
    assert summary.updated == 1
    assert summary.failed == 1
    assert process_connections[0].commits == 1
    assert process_connections[1].rollbacks == 1
    assert db.rows["AAPL"][1] == "Apple"
    assert db.rows["MSFT"][1] is None

    record = json.loads(failures_out.read_text(encoding="utf-8").strip())
    assert record["symbol"] == "MSFT"
    assert "super-secret-value" not in record["error"]
    assert "<redacted>" in record["error"]


def test_stop_on_error_stops_after_first_failure(tmp_path: Path) -> None:
    db = _FakeDatabase(
        {
            "AAPL": _row("AAPL", description=None),
            "MSFT": _row("MSFT", description=None),
            "TSLA": _row("TSLA", description=None),
        }
    )
    provider = _Provider(fail_symbols={"AAPL"})

    summary = backfill.run_backfill(
        dsn="postgresql://test",
        provider=provider,
        limit=None,
        symbol=None,
        dry_run=False,
        overwrite=False,
        stop_on_error=True,
        failures_out=tmp_path / "failures.jsonl",
        connect_fn=db.connect,
    )

    assert summary.processed == 0
    assert summary.failed == 1
    assert provider.seen == [("AAPL", False)]


def test_dry_run_performs_no_update() -> None:
    db = _FakeDatabase({"AAPL": _row("AAPL", description=None, industry=None)})
    provider = _Provider({"AAPL": backfill.ResolvedMetadata(description="Apple", industry="Hardware")})

    summary = backfill.run_backfill(
        dsn="postgresql://test",
        provider=provider,
        limit=None,
        symbol=None,
        dry_run=True,
        overwrite=False,
        stop_on_error=False,
        failures_out=Path("failures.jsonl"),
        connect_fn=db.connect,
    )

    process_connection = db.connections[1]
    assert summary.dry_run == 1
    assert db.updated_symbols == []
    assert process_connection.commits == 0
    assert process_connection.rollbacks == 1


def test_provider_errors_are_redacted_in_failure_jsonl(tmp_path: Path) -> None:
    db = _FakeDatabase({"AAPL": _row("AAPL", description=None)})
    provider = _Provider(fail_symbols={"AAPL"})
    failures_out = tmp_path / "failures.jsonl"

    summary = backfill.run_backfill(
        dsn="postgresql://user:pass@localhost/db",
        provider=provider,
        limit=None,
        symbol=None,
        dry_run=False,
        overwrite=False,
        stop_on_error=False,
        failures_out=failures_out,
        connect_fn=db.connect,
    )

    record = json.loads(failures_out.read_text(encoding="utf-8").strip())
    assert summary.failed == 1
    assert "secret-token" not in record["error"]
    assert "user:pass" not in record["error"]
    assert "<redacted>" in record["error"]


def test_symbol_metadata_provider_uses_zacks_optionable_reference_data() -> None:
    provider = backfill.SymbolMetadataProvider(
        alpha_vantage_client=None,
        nasdaq_zacks_fetcher=lambda: [
            {"Symbol": "AAPL", "Optionable": "Y"},
            {"Symbol": "MSFT", "Optionable": "N"},
        ],
    )

    resolved = provider.resolve(
        backfill.SymbolRow(
            symbol="MSFT",
            description="Existing",
            industry="Software",
            optionable=None,
            is_optionable=None,
        ),
        overwrite=False,
    )

    assert resolved.optionable == "N"
    assert resolved.is_optionable is False
    assert resolved.sources == {"optionable": "nasdaq_zacks_mt"}
