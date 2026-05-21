from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Callable, Iterable

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from core.postgres import PostgresError, connect, get_dsn

logger = logging.getLogger(__name__)

_MISSING_METADATA_PREDICATE = """
(
    NULLIF(btrim(description), '') IS NULL
    OR NULLIF(btrim(industry), '') IS NULL
    OR (
        NULLIF(btrim(optionable), '') IS NULL
        AND is_optionable IS NULL
    )
)
"""
_FAILURE_REASON_LIMIT = 500
_SECRET_ASSIGNMENT_PATTERN = re.compile(
    r"(?i)\b(password|secret|token|api[_-]?key|key|dsn|authorization|bearer)\b\s*[:=]\s*[^,\s;]+"
)
_URL_CREDENTIAL_PATTERN = re.compile(r"://[^/@\s]+@")
_CONTROL_CHAR_PATTERN = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


@dataclass(frozen=True)
class SymbolRow:
    symbol: str
    description: str | None
    industry: str | None
    optionable: str | None
    is_optionable: bool | None


@dataclass(frozen=True)
class ResolvedMetadata:
    description: str | None = None
    industry: str | None = None
    optionable: str | None = None
    is_optionable: bool | None = None
    sources: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class SymbolResult:
    symbol: str
    status: str
    updates: dict[str, Any]
    sources: dict[str, str]


@dataclass
class BackfillSummary:
    selected: int = 0
    processed: int = 0
    updated: int = 0
    dry_run: int = 0
    no_update: int = 0
    failed: int = 0
    failures_out: str | None = None
    results: list[SymbolResult] = field(default_factory=list)

    def to_jsonable(self) -> dict[str, Any]:
        return {
            "selected": self.selected,
            "processed": self.processed,
            "updated": self.updated,
            "dry_run": self.dry_run,
            "no_update": self.no_update,
            "failed": self.failed,
            "failuresOut": self.failures_out,
            "results": [
                {
                    "symbol": result.symbol,
                    "status": result.status,
                    "updates": sorted(result.updates),
                    "sources": result.sources,
                }
                for result in self.results
            ],
        }


class ProviderLookupError(RuntimeError):
    """Raised when required provider metadata cannot be resolved."""


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _normalize_symbol(symbol: str) -> str:
    normalized = str(symbol or "").strip().upper()
    if not normalized:
        raise ValueError("symbol must be non-empty.")
    return normalized


def _clean_text(value: Any, *, max_length: int = 8000) -> str | None:
    if value is None:
        return None
    text = _CONTROL_CHAR_PATTERN.sub(" ", str(value)).strip()
    if not text or text.lower() in {"none", "null", "nan", "n/a", "na", "-"}:
        return None
    text = re.sub(r"\s+", " ", text)
    return text[:max_length]


def _is_missing_text(value: Any) -> bool:
    return _clean_text(value) is None


def normalize_optionable(value: Any) -> tuple[str, bool] | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return ("Y", True) if value else ("N", False)
    if isinstance(value, int) and value in {0, 1}:
        return ("Y", True) if value == 1 else ("N", False)

    text = str(value).strip()
    if not text:
        return None
    normalized = text.upper()
    if normalized in {"Y", "YES", "TRUE", "T", "1", "OPTIONABLE"}:
        return "Y", True
    if normalized in {"N", "NO", "FALSE", "F", "0", "NOT OPTIONABLE", "NONOPTIONABLE", "NON-OPTIONABLE"}:
        return "N", False
    return None


def _optionable_text(value: bool) -> str:
    return "Y" if bool(value) else "N"


def _needs_description(row: SymbolRow, overwrite: bool) -> bool:
    return overwrite or _is_missing_text(row.description)


def _needs_industry(row: SymbolRow, overwrite: bool) -> bool:
    return overwrite or _is_missing_text(row.industry)


def _needs_optionable(row: SymbolRow, overwrite: bool) -> bool:
    return overwrite or _is_missing_text(row.optionable) or row.is_optionable is None


def _row_from_tuple(row: tuple[Any, ...]) -> SymbolRow:
    return SymbolRow(
        symbol=str(row[0]).strip(),
        description=row[1],
        industry=row[2],
        optionable=row[3],
        is_optionable=row[4],
    )


def _default_nasdaq_zacks_fetcher() -> Any:
    from core.core import get_active_tickers

    return get_active_tickers()


def _iter_records(data: Any) -> Iterable[dict[str, Any]]:
    if data is None:
        return ()
    if hasattr(data, "to_dict"):
        return data.to_dict("records")
    if isinstance(data, list):
        return data
    return ()


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    return int(str(raw).strip())


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    return float(str(raw).strip())


class SymbolMetadataProvider:
    def __init__(
        self,
        *,
        alpha_vantage_client: Any | None,
        nasdaq_zacks_fetcher: Callable[[], Any] = _default_nasdaq_zacks_fetcher,
    ) -> None:
        self._alpha_vantage_client = alpha_vantage_client
        self._nasdaq_zacks_fetcher = nasdaq_zacks_fetcher
        self._zacks_optionable_by_symbol: dict[str, tuple[str, bool]] | None = None

    @classmethod
    def from_environment(cls) -> "SymbolMetadataProvider":
        api_key = _clean_text(os.environ.get("ALPHA_VANTAGE_API_KEY"))
        alpha_vantage_client: Any | None = None
        if api_key:
            from alpha_vantage import AlphaVantageClient, AlphaVantageConfig

            alpha_vantage_client = AlphaVantageClient(
                AlphaVantageConfig(
                    api_key=api_key,
                    rate_limit_per_min=_env_int("ALPHA_VANTAGE_RATE_LIMIT_PER_MIN", 300),
                    timeout=_env_float("ALPHA_VANTAGE_TIMEOUT_SECONDS", 15.0),
                    max_workers=1,
                    max_retries=_env_int("ALPHA_VANTAGE_MAX_RETRIES", 5),
                    circuit_breaker_failure_threshold=_env_int(
                        "ALPHA_VANTAGE_CIRCUIT_FAILURE_THRESHOLD",
                        3,
                    ),
                    circuit_breaker_open_seconds=_env_float("ALPHA_VANTAGE_CIRCUIT_OPEN_SECONDS", 300.0),
                )
            )
        return cls(alpha_vantage_client=alpha_vantage_client)

    def close(self) -> None:
        close = getattr(self._alpha_vantage_client, "close", None)
        if callable(close):
            close()

    def resolve(self, row: SymbolRow, *, overwrite: bool) -> ResolvedMetadata:
        description: str | None = None
        industry: str | None = None
        optionable: str | None = None
        is_optionable: bool | None = None
        sources: dict[str, str] = {}

        needs_alpha_vantage = _needs_description(row, overwrite) or _needs_industry(row, overwrite)
        if needs_alpha_vantage:
            overview = self._company_overview(row.symbol)
            description = _clean_text(overview.get("Description"))
            industry = _clean_text(overview.get("Industry"))
            if description:
                sources["description"] = "alpha_vantage_overview"
            if industry:
                sources["industry"] = "alpha_vantage_overview"

        if _needs_optionable(row, overwrite):
            optionability = self._zacks_optionability(row.symbol)
            if optionability is not None:
                optionable, is_optionable = optionability
                sources["optionable"] = "nasdaq_zacks_mt"

        return ResolvedMetadata(
            description=description,
            industry=industry,
            optionable=optionable,
            is_optionable=is_optionable,
            sources=sources,
        )

    def _company_overview(self, symbol: str) -> dict[str, Any]:
        if self._alpha_vantage_client is None:
            raise ProviderLookupError("ALPHA_VANTAGE_API_KEY is not configured for company overview lookup.")

        payload = self._alpha_vantage_client.get_company_overview(symbol)
        if not isinstance(payload, dict):
            raise ProviderLookupError("Alpha Vantage company overview returned a non-JSON payload.")

        provider_error = _clean_text(
            payload.get("Error Message")
            or payload.get("Note")
            or payload.get("Information")
            or payload.get("message")
        )
        if provider_error:
            raise ProviderLookupError(f"Alpha Vantage company overview error: {provider_error}")

        return payload

    def _zacks_optionability(self, symbol: str) -> tuple[str, bool] | None:
        if self._zacks_optionable_by_symbol is None:
            optionable_by_symbol: dict[str, tuple[str, bool]] = {}
            for record in _iter_records(self._nasdaq_zacks_fetcher()):
                raw_symbol = _clean_text(record.get("Symbol"))
                if not raw_symbol:
                    continue
                normalized = normalize_optionable(record.get("Optionable"))
                if normalized is not None:
                    optionable_by_symbol[_normalize_symbol(raw_symbol)] = normalized
            self._zacks_optionable_by_symbol = optionable_by_symbol
        return self._zacks_optionable_by_symbol.get(_normalize_symbol(symbol))


def build_update_values(row: SymbolRow, resolved: ResolvedMetadata, *, overwrite: bool) -> dict[str, Any]:
    updates: dict[str, Any] = {}

    if resolved.description and (overwrite or _is_missing_text(row.description)):
        updates["description"] = resolved.description
    if resolved.industry and (overwrite or _is_missing_text(row.industry)):
        updates["industry"] = resolved.industry

    resolved_optionability: tuple[str, bool] | None = None
    if resolved.is_optionable is not None:
        resolved_optionability = (_optionable_text(resolved.is_optionable), bool(resolved.is_optionable))
    elif resolved.optionable is not None:
        resolved_optionability = normalize_optionable(resolved.optionable)

    current_optionability = normalize_optionable(row.optionable)
    if resolved_optionability is None and current_optionability is not None:
        resolved_optionability = current_optionability
    if resolved_optionability is None and row.is_optionable is not None:
        resolved_optionability = (_optionable_text(row.is_optionable), bool(row.is_optionable))

    if resolved_optionability is not None:
        optionable_text, optionable_bool = resolved_optionability
        if overwrite or _is_missing_text(row.optionable):
            updates["optionable"] = optionable_text
        if overwrite or row.is_optionable is None:
            updates["is_optionable"] = optionable_bool

    return updates


def select_candidate_symbols(
    dsn: str,
    *,
    limit: int | None,
    symbol: str | None,
    overwrite: bool,
    connect_fn: Callable[[str], Any] = connect,
) -> list[str]:
    params: list[Any] = []
    sql = "SELECT symbol FROM core.symbols"

    if symbol:
        params.append(_normalize_symbol(symbol))
        sql += " WHERE upper(symbol) = %s"
        if not overwrite:
            sql += f" AND {_MISSING_METADATA_PREDICATE}"
    else:
        sql += f" WHERE {_MISSING_METADATA_PREDICATE}"

    sql += " ORDER BY symbol"
    if limit is not None:
        if limit <= 0:
            raise ValueError("--limit must be greater than zero.")
        params.append(limit)
        sql += " LIMIT %s"

    conn = connect_fn(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            return [str(row[0]).strip() for row in cur.fetchall()]
    finally:
        _safe_rollback(conn)
        _safe_close(conn)


def fetch_symbol_row(cur: Any, symbol: str) -> SymbolRow:
    cur.execute(
        """
        SELECT symbol, description, industry, optionable, is_optionable
        FROM core.symbols
        WHERE upper(symbol) = %s
        """,
        (_normalize_symbol(symbol),),
    )
    row = cur.fetchone()
    if row is None:
        raise LookupError(f"Symbol '{_normalize_symbol(symbol)}' not found in core.symbols.")
    return _row_from_tuple(row)


def _apply_updates(cur: Any, symbol: str, updates: dict[str, Any]) -> None:
    if not updates:
        return

    allowed_columns = ("description", "industry", "optionable", "is_optionable")
    assignments: list[str] = []
    params: list[Any] = []
    for column in allowed_columns:
        if column in updates:
            assignments.append(f"{column} = %s")
            params.append(updates[column])
    assignments.append("updated_at = now()")
    params.append(symbol)

    cur.execute(
        f"""
        UPDATE core.symbols
        SET {", ".join(assignments)}
        WHERE symbol = %s
        """,
        tuple(params),
    )


def process_symbol(
    dsn: str,
    *,
    symbol: str,
    provider: Any,
    dry_run: bool,
    overwrite: bool,
    connect_fn: Callable[[str], Any] = connect,
) -> SymbolResult:
    conn = connect_fn(dsn)
    try:
        with conn.cursor() as cur:
            row = fetch_symbol_row(cur, symbol)
            resolved = provider.resolve(row, overwrite=overwrite)
            updates = build_update_values(row, resolved, overwrite=overwrite)
            if not dry_run and updates:
                _apply_updates(cur, row.symbol, updates)

        if dry_run:
            _safe_rollback(conn)
            status = "dry_run"
        else:
            _safe_commit(conn)
            status = "updated" if updates else "no_update"

        return SymbolResult(symbol=_normalize_symbol(symbol), status=status, updates=updates, sources=resolved.sources)
    except Exception:
        _safe_rollback(conn)
        raise
    finally:
        _safe_close(conn)


def run_backfill(
    *,
    dsn: str,
    provider: Any,
    limit: int | None,
    symbol: str | None,
    dry_run: bool,
    overwrite: bool,
    stop_on_error: bool,
    failures_out: Path,
    connect_fn: Callable[[str], Any] = connect,
) -> BackfillSummary:
    symbols = select_candidate_symbols(
        dsn,
        limit=limit,
        symbol=symbol,
        overwrite=overwrite,
        connect_fn=connect_fn,
    )
    summary = BackfillSummary(selected=len(symbols), failures_out=str(failures_out))

    for selected_symbol in symbols:
        try:
            result = process_symbol(
                dsn,
                symbol=selected_symbol,
                provider=provider,
                dry_run=dry_run,
                overwrite=overwrite,
                connect_fn=connect_fn,
            )
        except Exception as exc:
            summary.failed += 1
            _write_failure_record(failures_out, symbol=selected_symbol, error=exc)
            logger.error("symbol_metadata_backfill_failed symbol=%s error=%s", selected_symbol, redact_error(exc))
            if stop_on_error:
                break
            continue

        summary.processed += 1
        summary.results.append(result)
        if result.status == "dry_run":
            summary.dry_run += 1
        elif result.status == "updated":
            summary.updated += 1
        else:
            summary.no_update += 1

    return summary


def redact_error(error: BaseException | str) -> str:
    text = str(error)
    text = _URL_CREDENTIAL_PATTERN.sub("://<redacted>@", text)
    text = _SECRET_ASSIGNMENT_PATTERN.sub(lambda match: f"{match.group(1)}=<redacted>", text)
    for name, value in os.environ.items():
        if not value or len(value) < 4:
            continue
        if re.search(r"(?i)(password|secret|token|api[_-]?key|key|dsn|authorization|bearer)", name):
            text = text.replace(value, "<redacted>")
    text = _CONTROL_CHAR_PATTERN.sub(" ", text)
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) > _FAILURE_REASON_LIMIT:
        return text[: _FAILURE_REASON_LIMIT - 3] + "..."
    return text


def _write_failure_record(path: Path, *, symbol: str, error: BaseException) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "timestamp": _utc_now_iso(),
        "symbol": _normalize_symbol(symbol),
        "error": redact_error(error),
    }
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, sort_keys=True) + "\n")


def _safe_commit(conn: Any) -> None:
    commit = getattr(conn, "commit", None)
    if callable(commit):
        commit()


def _safe_rollback(conn: Any) -> None:
    rollback = getattr(conn, "rollback", None)
    if callable(rollback):
        rollback()


def _safe_close(conn: Any) -> None:
    close = getattr(conn, "close", None)
    if callable(close):
        close()


def _resolve_dsn(args_dsn: str | None) -> str | None:
    return args_dsn or get_dsn("POSTGRES_DSN")


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Backfill core.symbols description, industry, optionable, and is_optionable "
            "one symbol per transaction."
        )
    )
    parser.add_argument("--dsn", help="Postgres DSN. Defaults to POSTGRES_DSN.")
    parser.add_argument("--limit", type=int, help="Maximum number of symbols to process.")
    parser.add_argument("--symbol", help="Process only this symbol.")
    parser.add_argument("--dry-run", action="store_true", help="Resolve and print intended updates without writing.")
    parser.add_argument("--overwrite", action="store_true", help="Overwrite existing populated metadata fields.")
    parser.add_argument(
        "--stop-on-error",
        action="store_true",
        help="Stop after the first per-symbol failure instead of continuing.",
    )
    parser.add_argument(
        "--failures-out",
        default="symbol_metadata_backfill_failures.jsonl",
        help="JSONL path for redacted per-symbol failure records.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_arg_parser()
    args = parser.parse_args(argv)

    dsn = _resolve_dsn(args.dsn)
    if not dsn:
        raise PostgresError("POSTGRES_DSN is not configured. Pass --dsn or set POSTGRES_DSN.")

    provider = SymbolMetadataProvider.from_environment()
    try:
        summary = run_backfill(
            dsn=dsn,
            provider=provider,
            limit=args.limit,
            symbol=args.symbol,
            dry_run=bool(args.dry_run),
            overwrite=bool(args.overwrite),
            stop_on_error=bool(args.stop_on_error),
            failures_out=Path(args.failures_out),
        )
    finally:
        provider.close()

    print(json.dumps(summary.to_jsonable(), sort_keys=True))
    return 1 if summary.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
