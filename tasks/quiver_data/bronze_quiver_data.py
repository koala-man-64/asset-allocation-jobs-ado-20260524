from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable

from asset_allocation_runtime_common.market_data import core as mdc

try:
    from asset_allocation_runtime_common.providers.quiver_gateway_client import QuiverGatewayClient
except Exception:  # pragma: no cover - runtime package pin can lag during local multi-repo work
    QuiverGatewayClient = None  # type: ignore[assignment]

from tasks.common.job_status import resolve_provider_gated_job_run_status
from tasks.common.watermarks import load_last_success, load_watermarks, save_last_success, save_watermarks
from tasks.quiver_data import constants
from tasks.quiver_data.config import QuiverDataConfig
from tasks.quiver_data.storage import computed_at_iso, write_domain_artifact
from tasks.quiver_data.transform import bucket_rows
from tasks.quiver_data.universe import resolve_symbol_universe

_CURSOR_KEY_PREFIX = "quiver_bronze_cursor"
_PAGINATED_CURSOR_KEY_PREFIX = "quiver_bronze_paginated_cursor"
_GOV_CONTRACTS_ALL_LIVE_DATASET = "government_contracts_all_live"
_QUIVER_PROVIDER_MAX_PAGE = 10_000
_UNIVERSE_SOURCE = "core_symbols"


@dataclass(frozen=True)
class SymbolBatchPlan:
    universe_symbols: tuple[str, ...]
    selected_symbols: tuple[str, ...]
    batch_size: int
    cursor_key: str
    cursor_start: int
    cursor_end: int
    cursor_next: int


@dataclass(frozen=True)
class RequestFetchResult:
    rows: list[dict[str, Any]]
    metadata: dict[str, Any]


@dataclass(frozen=True)
class QuiverSourceRequest:
    source_dataset: str
    dataset_family: str
    requested_symbol: str | None
    paginated: bool
    fetch: Callable[[], RequestFetchResult]
    start_page: int = 1
    allow_partial_on_page_cap: bool = False
    cursor_key: str | None = None
    date_stop_field: str | None = None
    delta_start_date: date | None = None


class QuiverRequestFetchError(RuntimeError):
    def __init__(self, message: str, *, metadata: dict[str, Any]) -> None:
        super().__init__(message)
        self.metadata = metadata


class PaginationLimitExceeded(QuiverRequestFetchError):
    pass


def _run_id() -> str:
    execution_name = str(os.environ.get("CONTAINER_APP_JOB_EXECUTION_NAME") or "").strip()
    if execution_name:
        return execution_name
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return f"quiver-bronze-{stamp}-{os.getpid()}"


def _runtime_job_name(default_name: str) -> str:
    configured = str(os.environ.get("CONTAINER_APP_JOB_NAME") or "").strip()
    return configured or default_name


def _last_success_key(job_mode: str) -> str:
    return f"bronze_quiver_data_{str(job_mode or '').strip().lower()}"


def _cursor_watermark_key(job_mode: str) -> str:
    return f"{_CURSOR_KEY_PREFIX}_{str(job_mode or '').strip().lower()}"


def _paginated_cursor_watermark_key(job_mode: str) -> str:
    return f"{_PAGINATED_CURSOR_KEY_PREFIX}_{str(job_mode or '').strip().lower()}"


def _utc_date(value: object) -> date | None:
    if isinstance(value, datetime):
        timestamp = value
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        return timestamp.astimezone(timezone.utc).date()
    if isinstance(value, date):
        return value
    if isinstance(value, dict):
        for key in ("completed_at", "completedAt", "updated_at", "updatedAt", "timestamp"):
            parsed = _utc_date(value.get(key))
            if parsed is not None:
                return parsed
    text = str(value or "").strip()
    if not text:
        return None
    if len(text) >= 10 and text[4:5] == "-" and text[7:8] == "-":
        try:
            return date.fromisoformat(text[:10])
        except Exception:
            return None
    return None


def _resolve_incremental_delta_start_date(
    config: QuiverDataConfig,
    *,
    now: datetime | None = None,
) -> date | None:
    if config.job_mode != "incremental":
        return None
    last_success_date = _utc_date(load_last_success(_last_success_key(config.job_mode)))
    if last_success_date is not None:
        return last_success_date - timedelta(days=config.delta_overlap_days)
    current = now or datetime.now(timezone.utc)
    return current.astimezone(timezone.utc).date() - timedelta(days=config.bootstrap_lookback_days)


def _batch_size_for_mode(config: QuiverDataConfig) -> int:
    return max(1, config.symbol_batch_size())


def plan_symbol_batch(config: QuiverDataConfig, *, universe_symbols: tuple[str, ...], cursor_next: int) -> SymbolBatchPlan:
    cursor_key = _cursor_watermark_key(config.job_mode)
    batch_size = _batch_size_for_mode(config)
    if not universe_symbols:
        return SymbolBatchPlan(
            universe_symbols=(),
            selected_symbols=(),
            batch_size=batch_size,
            cursor_key=cursor_key,
            cursor_start=0,
            cursor_end=0,
            cursor_next=0,
        )

    universe_size = len(universe_symbols)
    cursor_start = max(0, int(cursor_next)) % universe_size
    count = min(batch_size, universe_size)
    selected_symbols = tuple(universe_symbols[(cursor_start + offset) % universe_size] for offset in range(count))
    next_index = (cursor_start + count) % universe_size
    cursor_end = (next_index - 1) % universe_size if count else cursor_start
    return SymbolBatchPlan(
        universe_symbols=universe_symbols,
        selected_symbols=selected_symbols,
        batch_size=batch_size,
        cursor_key=cursor_key,
        cursor_start=cursor_start,
        cursor_end=cursor_end,
        cursor_next=next_index,
    )


def _load_symbol_batch_plan(config: QuiverDataConfig) -> SymbolBatchPlan:
    universe_symbols = resolve_symbol_universe(config)
    cursor_items = load_watermarks(_cursor_watermark_key(config.job_mode)) if universe_symbols else {}
    raw_cursor_next = cursor_items.get("next_index", 0) if isinstance(cursor_items, dict) else 0
    try:
        cursor_next = int(raw_cursor_next or 0)
    except Exception:
        cursor_next = 0
    return plan_symbol_batch(config, universe_symbols=universe_symbols, cursor_next=cursor_next)


def _persist_symbol_batch_plan(plan: SymbolBatchPlan, *, job_mode: str) -> None:
    if not plan.universe_symbols:
        return
    save_watermarks(
        plan.cursor_key,
        {
            "next_index": plan.cursor_next,
            "cursor_start": plan.cursor_start,
            "cursor_end": plan.cursor_end,
            "selected_symbols": list(plan.selected_symbols),
            "universe_size": len(plan.universe_symbols),
            "job_mode": job_mode,
            "updated_at": computed_at_iso(),
        },
    )


def _safe_positive_int(value: object, default: int = 1) -> int:
    try:
        parsed = int(value or default)
    except Exception:
        return int(default)
    return max(1, parsed)


def _load_paginated_cursors(config: QuiverDataConfig) -> dict[str, Any]:
    if config.job_mode != "incremental":
        return {}
    items = load_watermarks(_paginated_cursor_watermark_key(config.job_mode))
    return dict(items) if isinstance(items, dict) else {}


def _paginated_cursor_start_page(cursor_items: dict[str, Any], source_dataset: str) -> int:
    raw_item = cursor_items.get(source_dataset)
    if isinstance(raw_item, dict):
        start_page = _safe_positive_int(raw_item.get("next_page") or raw_item.get("nextPage"), default=1)
    else:
        start_page = _safe_positive_int(raw_item, default=1)
    if start_page > _QUIVER_PROVIDER_MAX_PAGE:
        mdc.write_warning(
            "Quiver paginated cursor reset: "
            f"cursor_key={source_dataset} "
            f"saved_next_page={start_page} "
            f"provider_max_page={_QUIVER_PROVIDER_MAX_PAGE} "
            "reset_page=1"
        )
        return 1
    return start_page


def _paginated_cursor_key(
    source_dataset: str,
    requested_symbol: str | None = None,
    *,
    delta_start_date: date | None = None,
) -> str:
    clean_dataset = str(source_dataset or "").strip()
    clean_symbol = str(requested_symbol or "").strip().upper()
    if delta_start_date is not None:
        clean_dataset = f"{clean_dataset}:date={delta_start_date.isoformat()}"
    if not clean_symbol:
        return clean_dataset
    return f"{clean_dataset}:{clean_symbol}"


def _event_date_field(dataset_family: str) -> str | None:
    family = constants.normalize_quiver_dataset(dataset_family)
    field = str(constants.QUIVER_EVENT_TIME_FIELDS.get(family) or "").strip()
    if field:
        return field
    field = str(constants.QUIVER_PUBLIC_AVAILABILITY_FIELDS.get(family) or "").strip()
    return field or None


def _build_paginated_cursor_update(
    request: QuiverSourceRequest,
    metadata: dict[str, Any],
    *,
    run_id: str,
    job_mode: str,
) -> tuple[str, dict[str, Any]] | None:
    if not request.cursor_key:
        return None
    next_page = _safe_positive_int(metadata.get("nextPage"), default=1)
    return (
        request.cursor_key,
        {
            "source_dataset": request.source_dataset,
            "job_mode": job_mode,
            "run_id": run_id,
            "next_page": next_page,
            "start_page": _safe_positive_int(metadata.get("startPage"), default=request.start_page),
            "last_page_fetched": metadata.get("lastPageFetched"),
            "pages_fetched": metadata.get("pagesFetched"),
            "rows_fetched": metadata.get("rowsFetched"),
            "stop_reason": metadata.get("stopReason"),
            "cap_hit": bool(metadata.get("capHit")),
            "min_event_date": metadata.get("minEventDate"),
            "delta_start_date": metadata.get("deltaStartDate"),
            "oldest_event_date": metadata.get("oldestEventDate"),
            "date_target_hit": bool(metadata.get("dateTargetHit")),
            "date_stop_field": metadata.get("dateStopField"),
            "dated_rows_fetched": metadata.get("datedRowsFetched"),
            "updated_at": computed_at_iso(),
        },
    )


def _payload_rows(payload: Any) -> list[dict[str, Any]]:
    if not isinstance(payload, list):
        return []
    return [dict(item) for item in payload if isinstance(item, dict)]


def _row_field_value(row: dict[str, Any], field: str) -> Any:
    if field in row:
        return row.get(field)
    normalized_field = field.replace("_", "").replace("-", "").lower()
    for key, value in row.items():
        normalized_key = str(key).replace("_", "").replace("-", "").lower()
        if normalized_key == normalized_field:
            return value
    return None


def _coerce_event_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            timestamp = float(value)
            if timestamp > 10_000_000_000:
                timestamp = timestamp / 1000
            return datetime.fromtimestamp(timestamp, tz=timezone.utc).date()
        except Exception:
            return None

    text = str(value).strip()
    if not text or text.lower() in {"none", "nan", "nat"}:
        return None
    if len(text) >= 10 and text[4:5] == "-" and text[7:8] == "-":
        try:
            return date.fromisoformat(text[:10])
        except Exception:
            pass

    normalized = text.replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(normalized).date()
    except Exception:
        pass

    for fmt in ("%m/%d/%Y", "%Y/%m/%d", "%m-%d-%Y", "%Y%m%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except Exception:
            continue
    return None


def _page_event_date_stats(request: QuiverSourceRequest, rows: list[dict[str, Any]]) -> tuple[date | None, int]:
    field = request.date_stop_field
    if not field:
        return None, 0
    dates = [_coerce_event_date(_row_field_value(row, field)) for row in rows]
    valid_dates = [item for item in dates if item is not None]
    if not valid_dates:
        return None, 0
    return min(valid_dates), len(valid_dates)


def _request_metadata(
    request: QuiverSourceRequest,
    *,
    pages_fetched: int,
    rows_fetched: int,
    stop_reason: str,
    cap_hit: bool = False,
    last_page_fetched: int | None = None,
    next_page: int | None = None,
    failed_page: int | None = None,
    error_type: str | None = None,
    error_message: str | None = None,
    oldest_event_date: date | None = None,
    dated_rows_fetched: int = 0,
    date_target_hit: bool = False,
) -> dict[str, Any]:
    metadata: dict[str, Any] = {
        "sourceDataset": request.source_dataset,
        "datasetFamily": request.dataset_family,
        "requestedSymbol": request.requested_symbol,
        "paginated": request.paginated,
        "pagesFetched": int(pages_fetched),
        "rowsFetched": int(rows_fetched),
        "pageSize": None,
        "maxPages": None,
        "stopReason": stop_reason,
        "capHit": bool(cap_hit),
        "deltaStartDate": request.delta_start_date.isoformat() if request.delta_start_date is not None else None,
        "oldestEventDate": oldest_event_date.isoformat() if oldest_event_date is not None else None,
        "datedRowsFetched": int(dated_rows_fetched),
        "dateTargetHit": bool(date_target_hit),
    }
    if request.paginated:
        metadata["startPage"] = _safe_positive_int(request.start_page)
        metadata["lastPageFetched"] = int(last_page_fetched) if last_page_fetched is not None else None
        metadata["nextPage"] = int(next_page) if next_page is not None else None
        metadata["cursorKey"] = request.cursor_key
        metadata["partialOnPageCap"] = bool(request.allow_partial_on_page_cap)
        metadata["dateStopField"] = request.date_stop_field
        metadata["providerMaxPage"] = _QUIVER_PROVIDER_MAX_PAGE
    if failed_page is not None:
        metadata["failedPage"] = int(failed_page)
    if error_type:
        metadata["errorType"] = str(error_type)
    if error_message:
        metadata["errorMessage"] = str(error_message)[:240]
    return metadata


def _request_metadata_with_config(
    request: QuiverSourceRequest,
    config: QuiverDataConfig,
    *,
    pages_fetched: int,
    rows_fetched: int,
    stop_reason: str,
    cap_hit: bool = False,
    last_page_fetched: int | None = None,
    next_page: int | None = None,
    failed_page: int | None = None,
    error_type: str | None = None,
    error_message: str | None = None,
    oldest_event_date: date | None = None,
    dated_rows_fetched: int = 0,
    date_target_hit: bool = False,
) -> dict[str, Any]:
    metadata = _request_metadata(
        request,
        pages_fetched=pages_fetched,
        rows_fetched=rows_fetched,
        stop_reason=stop_reason,
        cap_hit=cap_hit,
        last_page_fetched=last_page_fetched,
        next_page=next_page,
        failed_page=failed_page,
        error_type=error_type,
        error_message=error_message,
        oldest_event_date=oldest_event_date,
        dated_rows_fetched=dated_rows_fetched,
        date_target_hit=date_target_hit,
    )
    metadata["pageSize"] = config.page_size if request.paginated else None
    metadata["maxPages"] = config.max_pages_per_request if request.paginated else None
    metadata["minEventDate"] = config.min_event_date.isoformat() if request.paginated and config.min_event_date else None
    return metadata


def _fetch_single_request(request: QuiverSourceRequest, callback: Callable[[], Any]) -> RequestFetchResult:
    try:
        rows = _payload_rows(callback())
    except Exception as exc:
        metadata = _request_metadata(
            request,
            pages_fetched=0,
            rows_fetched=0,
            stop_reason="failed",
            error_type=type(exc).__name__,
            error_message=str(exc),
        )
        raise QuiverRequestFetchError(f"{request.source_dataset} failed: {type(exc).__name__}: {exc}", metadata=metadata) from exc
    metadata = _request_metadata(
        request,
        pages_fetched=1,
        rows_fetched=len(rows),
        stop_reason="single_request",
    )
    return RequestFetchResult(rows=rows, metadata=metadata)


def _fetch_paginated_request(
    request: QuiverSourceRequest,
    config: QuiverDataConfig,
    page_callback: Callable[[int], Any],
) -> RequestFetchResult:
    rows: list[dict[str, Any]] = []
    pages_fetched = 0
    page = _safe_positive_int(request.start_page)
    last_page_fetched: int | None = None
    oldest_event_date: date | None = None
    dated_rows_fetched = 0
    date_target_hit = False
    while True:
        try:
            payload = page_callback(page)
        except Exception as exc:
            metadata = _request_metadata_with_config(
                request,
                config,
                pages_fetched=pages_fetched,
                rows_fetched=len(rows),
                stop_reason="failed",
                last_page_fetched=last_page_fetched,
                failed_page=page,
                error_type=type(exc).__name__,
                error_message=str(exc),
                oldest_event_date=oldest_event_date,
                dated_rows_fetched=dated_rows_fetched,
                date_target_hit=date_target_hit,
            )
            raise QuiverRequestFetchError(f"{request.source_dataset} page {page} failed: {type(exc).__name__}: {exc}", metadata=metadata) from exc

        page_rows = _payload_rows(payload)
        rows.extend(page_rows)
        pages_fetched += 1
        last_page_fetched = page
        page_oldest_event_date, page_dated_rows = _page_event_date_stats(request, page_rows)
        dated_rows_fetched += page_dated_rows
        if page_oldest_event_date is not None and (
            oldest_event_date is None or page_oldest_event_date < oldest_event_date
        ):
            oldest_event_date = page_oldest_event_date
        if config.min_event_date and page_oldest_event_date is not None:
            date_target_hit = page_oldest_event_date <= config.min_event_date

        if pages_fetched == 1 or pages_fetched % 100 == 0:
            mdc.write_line(
                "Quiver pagination progress: "
                f"source_dataset={request.source_dataset} "
                f"requested_symbol={request.requested_symbol or 'all'} "
                f"start_page={request.start_page} "
                f"current_page={page} "
                f"pages_fetched={pages_fetched} "
                f"rows_fetched={len(rows)} "
                f"date_stop_field={request.date_stop_field or ''} "
                f"delta_start_date={request.delta_start_date.isoformat() if request.delta_start_date else ''} "
                f"min_event_date={config.min_event_date.isoformat() if config.min_event_date else ''} "
                f"oldest_event_date={oldest_event_date.isoformat() if oldest_event_date else ''} "
                f"date_target_hit={str(date_target_hit).lower()}"
            )

        if not isinstance(payload, list):
            stop_reason = "non_list_payload"
            next_page = 1
            break
        if not page_rows:
            stop_reason = "empty_page"
            next_page = 1
            break
        if date_target_hit:
            stop_reason = "date_target_reached"
            next_page = 1
            break
        if len(page_rows) < config.page_size:
            stop_reason = "short_page"
            next_page = 1
            break
        if page >= _QUIVER_PROVIDER_MAX_PAGE:
            stop_reason = "provider_page_limit_reached"
            next_page = 1
            break
        if config.max_pages_per_request > 0 and pages_fetched >= config.max_pages_per_request:
            stop_reason = "max_pages_reached"
            next_page = page + 1
            metadata = _request_metadata_with_config(
                request,
                config,
                pages_fetched=pages_fetched,
                rows_fetched=len(rows),
                stop_reason=stop_reason,
                cap_hit=True,
                last_page_fetched=last_page_fetched,
                next_page=next_page,
                oldest_event_date=oldest_event_date,
                dated_rows_fetched=dated_rows_fetched,
                date_target_hit=date_target_hit,
            )
            if not request.allow_partial_on_page_cap:
                raise PaginationLimitExceeded(
                    f"{request.source_dataset} reached max_pages_per_request={config.max_pages_per_request} at page {page}.",
                    metadata=metadata,
                )
            break
        page += 1

    metadata = _request_metadata_with_config(
        request,
        config,
        pages_fetched=pages_fetched,
        rows_fetched=len(rows),
        stop_reason=stop_reason,
        cap_hit=(
            stop_reason == "max_pages_reached"
            or (
                stop_reason == "provider_page_limit_reached"
                and config.max_pages_per_request > 0
                and pages_fetched >= config.max_pages_per_request
            )
        ),
        last_page_fetched=last_page_fetched,
        next_page=next_page,
        oldest_event_date=oldest_event_date,
        dated_rows_fetched=dated_rows_fetched,
        date_target_hit=date_target_hit,
    )
    return RequestFetchResult(rows=rows, metadata=metadata)


def _single_request(
    source_dataset: str,
    dataset_family: str,
    requested_symbol: str | None,
    callback: Callable[[], Any],
) -> QuiverSourceRequest:
    def fetch() -> RequestFetchResult:
        return _fetch_single_request(request, callback)

    request = QuiverSourceRequest(
        source_dataset=source_dataset,
        dataset_family=dataset_family,
        requested_symbol=requested_symbol,
        paginated=False,
        fetch=fetch,
    )
    return request


def _paginated_request(
    source_dataset: str,
    dataset_family: str,
    requested_symbol: str | None,
    config: QuiverDataConfig,
    page_callback: Callable[[int], Any],
    *,
    start_page: int = 1,
    allow_partial_on_page_cap: bool = False,
    cursor_key: str | None = None,
    date_stop_field: str | None = None,
    delta_start_date: date | None = None,
) -> QuiverSourceRequest:
    def fetch() -> RequestFetchResult:
        return _fetch_paginated_request(request, config, page_callback)

    request = QuiverSourceRequest(
        source_dataset=source_dataset,
        dataset_family=dataset_family,
        requested_symbol=requested_symbol,
        paginated=True,
        fetch=fetch,
        start_page=_safe_positive_int(start_page),
        allow_partial_on_page_cap=allow_partial_on_page_cap,
        cursor_key=cursor_key,
        date_stop_field=date_stop_field or _event_date_field(dataset_family),
        delta_start_date=delta_start_date,
    )
    return request


def _log_request_fetch(metadata: dict[str, Any]) -> None:
    if not metadata.get("paginated"):
        return
    mdc.write_line(
        "Quiver pagination summary: "
        f"source_dataset={metadata.get('sourceDataset')} "
        f"requested_symbol={metadata.get('requestedSymbol') or 'all'} "
        f"page_size={metadata.get('pageSize')} "
        f"max_pages={metadata.get('maxPages')} "
        f"start_page={metadata.get('startPage')} "
        f"last_page_fetched={metadata.get('lastPageFetched')} "
        f"next_page={metadata.get('nextPage')} "
        f"pages_fetched={metadata.get('pagesFetched')} "
        f"rows_fetched={metadata.get('rowsFetched')} "
        f"date_stop_field={metadata.get('dateStopField') or ''} "
        f"delta_start_date={metadata.get('deltaStartDate') or ''} "
        f"min_event_date={metadata.get('minEventDate') or ''} "
        f"oldest_event_date={metadata.get('oldestEventDate') or ''} "
        f"date_target_hit={str(metadata.get('dateTargetHit')).lower()} "
        f"stop_reason={metadata.get('stopReason')} "
        f"cap_hit={str(metadata.get('capHit')).lower()} "
        f"cursor_key={metadata.get('cursorKey') or ''}"
    )


def _build_incremental_live_requests(
    client: Any,
    config: QuiverDataConfig,
    *,
    paginated_cursors: dict[str, Any] | None = None,
    delta_start_date: date | None = None,
) -> list[QuiverSourceRequest]:
    cursor_items = paginated_cursors or {}
    gov_contracts_all_cursor_key = _paginated_cursor_key(
        _GOV_CONTRACTS_ALL_LIVE_DATASET,
        delta_start_date=delta_start_date,
    )
    return [
        _single_request("congress_trading_live", "political_trading", None, lambda: client.get_live_congress_trading()),
        _single_request("senate_trading_live", "political_trading", None, lambda: client.get_live_senate_trading()),
        _single_request("house_trading_live", "political_trading", None, lambda: client.get_live_house_trading()),
        _single_request("government_contracts_live", "government_contracts", None, lambda: client.get_live_gov_contracts()),
        _paginated_request(
            _GOV_CONTRACTS_ALL_LIVE_DATASET,
            "government_contracts_all",
            None,
            config,
            lambda page: client.get_live_gov_contracts_all(
                date=delta_start_date.isoformat() if delta_start_date else None,
                page=page,
                page_size=config.page_size,
            ),
            start_page=_paginated_cursor_start_page(
                cursor_items,
                gov_contracts_all_cursor_key,
            ),
            allow_partial_on_page_cap=True,
            cursor_key=gov_contracts_all_cursor_key,
            delta_start_date=delta_start_date,
        ),
        _paginated_request(
            "lobbying_live",
            "lobbying",
            None,
            config,
            lambda page: client.get_live_lobbying(page=page, page_size=config.page_size),
            start_page=_paginated_cursor_start_page(cursor_items, _paginated_cursor_key("lobbying_live")),
            allow_partial_on_page_cap=True,
            cursor_key=_paginated_cursor_key("lobbying_live"),
        ),
        _single_request("congress_holdings_live", "congress_holdings", None, lambda: client.get_live_congress_holdings()),
        _paginated_request(
            "insiders_live_all",
            "insider_trading",
            None,
            config,
            lambda page: client.get_live_insiders(page=page, page_size=config.page_size),
            start_page=_paginated_cursor_start_page(cursor_items, _paginated_cursor_key("insiders_live_all")),
            allow_partial_on_page_cap=True,
            cursor_key=_paginated_cursor_key("insiders_live_all"),
        ),
        _single_request("wall_street_bets_live", "wall_street_bets", None, lambda: client.get_live_wall_street_bets()),
        _single_request("patents_live", "patents", None, lambda: client.get_live_patents()),
    ]


def _build_incremental_ticker_requests(
    client: Any,
    config: QuiverDataConfig,
    *,
    selected_symbols: tuple[str, ...],
    paginated_cursors: dict[str, Any] | None = None,
) -> list[QuiverSourceRequest]:
    requests: list[QuiverSourceRequest] = []
    cursor_items = paginated_cursors or {}
    for ticker in selected_symbols:
        requests.extend(
            [
                _paginated_request(
                    "insiders_live",
                    "insider_trading",
                    ticker,
                    config,
                    lambda page, ticker=ticker: client.get_live_insiders(
                        ticker=ticker,
                        page=page,
                        page_size=config.page_size,
                    ),
                    start_page=_paginated_cursor_start_page(cursor_items, _paginated_cursor_key("insiders_live", ticker)),
                    allow_partial_on_page_cap=True,
                    cursor_key=_paginated_cursor_key("insiders_live", ticker),
                ),
                _paginated_request(
                    "sec13f_live",
                    "institutional_holdings",
                    ticker,
                    config,
                    lambda page, ticker=ticker: client.get_live_sec13f(
                        ticker=ticker,
                        today=config.sec13f_today_only,
                        page=page,
                        page_size=config.page_size,
                    ),
                    start_page=_paginated_cursor_start_page(cursor_items, _paginated_cursor_key("sec13f_live", ticker)),
                    allow_partial_on_page_cap=True,
                    cursor_key=_paginated_cursor_key("sec13f_live", ticker),
                ),
                _paginated_request(
                    "sec13fchanges_live",
                    "institutional_holding_changes",
                    ticker,
                    config,
                    lambda page, ticker=ticker: client.get_live_sec13f_changes(
                        ticker=ticker,
                        today=config.sec13f_today_only,
                        page=page,
                        page_size=config.page_size,
                    ),
                    start_page=_paginated_cursor_start_page(cursor_items, _paginated_cursor_key("sec13fchanges_live", ticker)),
                    allow_partial_on_page_cap=True,
                    cursor_key=_paginated_cursor_key("sec13fchanges_live", ticker),
                ),
                _single_request("etf_holdings_live", "etf_holdings", ticker, lambda ticker=ticker: client.get_live_etf_holdings(ticker=ticker)),
            ]
        )
    return requests


def _build_historical_backfill_requests(
    client: Any,
    *,
    selected_symbols: tuple[str, ...],
    config: QuiverDataConfig,
) -> list[QuiverSourceRequest]:
    requests: list[QuiverSourceRequest] = [
        _single_request("wall_street_bets_historical_all", "wall_street_bets", None, lambda: client.get_live_wall_street_bets(count_all=True)),
    ]
    for ticker in selected_symbols:
        requests.extend(
            [
                _single_request(
                    "congress_trading_historical",
                    "political_trading",
                    ticker,
                    lambda ticker=ticker: client.get_historical_congress_trading(ticker=ticker),
                ),
                _single_request(
                    "senate_trading_historical",
                    "political_trading",
                    ticker,
                    lambda ticker=ticker: client.get_historical_senate_trading(ticker=ticker),
                ),
                _single_request(
                    "house_trading_historical",
                    "political_trading",
                    ticker,
                    lambda ticker=ticker: client.get_historical_house_trading(ticker=ticker),
                ),
                _single_request(
                    "government_contracts_historical",
                    "government_contracts",
                    ticker,
                    lambda ticker=ticker: client.get_historical_gov_contracts(ticker=ticker),
                ),
                _single_request(
                    "government_contracts_all_historical",
                    "government_contracts_all",
                    ticker,
                    lambda ticker=ticker: client.get_historical_gov_contracts_all(ticker=ticker),
                ),
                _paginated_request(
                    "lobbying_historical",
                    "lobbying",
                    ticker,
                    config,
                    lambda page, ticker=ticker: client.get_historical_lobbying(
                        ticker=ticker,
                        page=page,
                        page_size=config.page_size,
                    ),
                ),
                _single_request(
                    "wall_street_bets_historical",
                    "wall_street_bets",
                    ticker,
                    lambda ticker=ticker: client.get_historical_wall_street_bets(ticker=ticker),
                ),
                _single_request("patents_historical", "patents", ticker, lambda ticker=ticker: client.get_historical_patents(ticker=ticker)),
            ]
        )
    return requests


def _build_requests(
    client: Any,
    config: QuiverDataConfig,
    *,
    selected_symbols: tuple[str, ...] | None = None,
    paginated_cursors: dict[str, Any] | None = None,
    delta_start_date: date | None = None,
) -> list[QuiverSourceRequest]:
    symbols = tuple(selected_symbols or ())
    if config.job_mode == "historical_backfill":
        return _build_historical_backfill_requests(client, selected_symbols=symbols, config=config)
    return _build_incremental_live_requests(
        client,
        config,
        paginated_cursors=paginated_cursors,
        delta_start_date=delta_start_date,
    ) + _build_incremental_ticker_requests(
        client,
        config,
        selected_symbols=symbols,
        paginated_cursors=paginated_cursors,
    )


def main(config: QuiverDataConfig | None = None) -> int:
    mdc.log_environment_diagnostics()
    config = config or QuiverDataConfig.from_env()

    if QuiverGatewayClient is None:
        raise RuntimeError("QuiverGatewayClient is unavailable. Update asset-allocation-runtime-common before running Quiver jobs.")

    bronze_client = mdc.get_storage_client(config.bronze_container)
    if bronze_client is None:
        raise RuntimeError(f"Storage client unavailable for container {config.bronze_container!r}.")

    gateway_client = QuiverGatewayClient.from_env()
    run_id = _run_id()
    job_name = _runtime_job_name(constants.BRONZE_JOB_NAME)
    symbol_batch_plan = _load_symbol_batch_plan(config)
    paginated_cursors = _load_paginated_cursors(config)
    delta_start_date = _resolve_incremental_delta_start_date(config)
    paginated_cursor_updates: dict[str, dict[str, Any]] = {}
    batch_paths: list[str] = []
    request_fetches: list[dict[str, Any]] = []
    warnings: list[str] = []
    failures: list[str] = []
    provider_requests_attempted = 0
    provider_request_failures = 0
    fatal_failures = 0
    delta_page_cap_hit = False
    failed_requested_symbols: set[str] = set()

    try:
        for request in _build_requests(
            gateway_client,
            config,
            selected_symbols=symbol_batch_plan.selected_symbols,
            paginated_cursors=paginated_cursors,
            delta_start_date=delta_start_date,
        ):
            provider_requests_attempted += 1
            try:
                result = request.fetch()
                request_fetches.append(result.metadata)
                _log_request_fetch(result.metadata)
                if result.metadata.get("capHit"):
                    message = (
                        f"{request.source_dataset} ({request.requested_symbol or 'all'}) page budget reached: "
                        f"start_page={result.metadata.get('startPage')} "
                        f"last_page_fetched={result.metadata.get('lastPageFetched')} "
                        f"next_page={result.metadata.get('nextPage')} "
                        f"pages_fetched={result.metadata.get('pagesFetched')} "
                        f"rows_fetched={result.metadata.get('rowsFetched')}"
                    )
                    mdc.write_warning(message)
                    warnings.append(message)
                    if (
                        result.metadata.get("sourceDataset") == _GOV_CONTRACTS_ALL_LIVE_DATASET
                        and result.metadata.get("deltaStartDate")
                    ):
                        delta_page_cap_hit = True
                        failures.append(f"{message}; scheduled delta window incomplete")
            except QuiverRequestFetchError as exc:
                provider_request_failures += 1
                request_fetches.append(dict(exc.metadata))
                _log_request_fetch(exc.metadata)
                message = f"{request.source_dataset} ({request.requested_symbol or 'all'}) failed: {type(exc).__name__}: {exc}"
                mdc.write_warning(message)
                failures.append(message)
                if request.requested_symbol:
                    failed_requested_symbols.add(str(request.requested_symbol).strip().upper())
                continue
            except Exception as exc:
                provider_request_failures += 1
                metadata = _request_metadata_with_config(
                    request,
                    config,
                    pages_fetched=0,
                    rows_fetched=0,
                    stop_reason="failed",
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                )
                request_fetches.append(metadata)
                _log_request_fetch(metadata)
                message = f"{request.source_dataset} ({request.requested_symbol or 'all'}) failed: {type(exc).__name__}: {exc}"
                mdc.write_warning(message)
                failures.append(message)
                if request.requested_symbol:
                    failed_requested_symbols.add(str(request.requested_symbol).strip().upper())
                continue

            try:
                batches = bucket_rows(
                    request.source_dataset,
                    request.dataset_family,
                    result.rows,
                    requested_symbol=request.requested_symbol,
                )
                for bucket, batch in batches.items():
                    path = constants.bronze_raw_path(run_id, request.source_dataset, bucket)
                    mdc.save_json_content(batch, path, client=bronze_client)
                    batch_paths.append(path)
                cursor_update = _build_paginated_cursor_update(
                    request,
                    result.metadata,
                    run_id=run_id,
                    job_mode=config.job_mode,
                )
                if cursor_update is not None:
                    key, payload = cursor_update
                    paginated_cursor_updates[key] = payload
            except Exception as exc:
                fatal_failures += 1
                message = (
                    f"{request.source_dataset} ({request.requested_symbol or 'all'}) persist failed: "
                    f"{type(exc).__name__}: {exc}"
                )
                mdc.write_error(message)
                failures.append(message)
                if request.requested_symbol:
                    failed_requested_symbols.add(str(request.requested_symbol).strip().upper())
    finally:
        gateway_client.close()

    status_decision = resolve_provider_gated_job_run_status(
        fatal_failure_count=fatal_failures + (1 if delta_page_cap_hit else 0),
        provider_call_count=provider_requests_attempted,
        retryable_provider_failure_count=provider_request_failures,
        warning_count=len(warnings),
    )
    status = status_decision.job_status
    exit_code = status_decision.exit_code

    manifest = {
        "version": 1,
        "runId": run_id,
        "layer": "bronze",
        "domain": constants.domain_slug_for_layer("bronze"),
        "jobName": job_name,
        "jobMode": config.job_mode,
        "deltaStartDate": delta_start_date.isoformat() if delta_start_date else None,
        "universeSource": _UNIVERSE_SOURCE,
        "updatedAt": computed_at_iso(),
        "batchPaths": batch_paths,
        "warnings": warnings,
        "failures": failures,
        "requestFetches": request_fetches,
        "selectedSymbols": list(symbol_batch_plan.selected_symbols),
        "universeSymbolCount": len(symbol_batch_plan.universe_symbols),
        "symbolBatchSize": symbol_batch_plan.batch_size,
        "cursorStart": symbol_batch_plan.cursor_start,
        "cursorEnd": symbol_batch_plan.cursor_end,
        "cursorNext": symbol_batch_plan.cursor_next,
    }
    mdc.save_json_content(manifest, constants.bronze_manifest_path(run_id), client=bronze_client)
    write_domain_artifact(
        client=bronze_client,
        layer="bronze",
        job_name=job_name,
        run_id=run_id,
        tables={},
        extra_metadata=manifest,
    )

    if fatal_failures == 0 and paginated_cursor_updates:
        updated_cursors = dict(paginated_cursors)
        updated_cursors.update(paginated_cursor_updates)
        save_watermarks(_paginated_cursor_watermark_key(config.job_mode), updated_cursors)

    if exit_code == 0 and not failed_requested_symbols:
        _persist_symbol_batch_plan(symbol_batch_plan, job_mode=config.job_mode)
    elif failed_requested_symbols:
        mdc.write_warning(
            "Bronze Quiver symbol cursor not advanced: "
            f"failed_requested_symbols={','.join(sorted(failed_requested_symbols))}"
        )

    mdc.write_line(
        "Bronze Quiver ingest complete: "
        f"provider_calls_attempted={provider_requests_attempted} "
        f"provider_retryable_failures={provider_request_failures} "
        f"fatal_failures={fatal_failures} "
        f"delta_page_cap_hit={str(delta_page_cap_hit).lower()} "
        f"all_provider_calls_failed={str(status_decision.all_provider_calls_failed).lower()} "
        f"warning_count={status_decision.warning_count} "
        f"job_status={status}"
    )
    if exit_code == 0:
        save_last_success(
            _last_success_key(config.job_mode),
            metadata={
                "run_id": run_id,
                "status": status,
                "job_mode": config.job_mode,
                "delta_start_date": delta_start_date.isoformat() if delta_start_date else None,
                "universe_source": _UNIVERSE_SOURCE,
                "batch_count": len(batch_paths),
                "selected_symbols": list(symbol_batch_plan.selected_symbols),
                "universe_symbol_count": len(symbol_batch_plan.universe_symbols),
                "failures": failures,
            },
        )
    return exit_code


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job
    from tasks.common.job_trigger import ensure_api_awake_from_env, trigger_next_job_from_env
    from tasks.common.system_health_markers import write_system_health_marker

    runtime_config = QuiverDataConfig.from_env()
    job_name = _runtime_job_name(constants.BRONZE_JOB_NAME)
    success_callbacks = (
        lambda: write_system_health_marker(
            layer="bronze",
            domain=constants.domain_slug_for_layer("bronze"),
            job_name=job_name,
        ),
        trigger_next_job_from_env,
    )
    lock_conflict_policy = "fail" if runtime_config.job_mode == "historical_backfill" else "wait_then_fail"
    lock_wait_timeout_seconds = None if runtime_config.job_mode == "historical_backfill" else 90
    with mdc.JobLock(
        job_name,
        conflict_policy=lock_conflict_policy,
        wait_timeout_seconds=lock_wait_timeout_seconds,
    ):
        ensure_api_awake_from_env(required=True)
        raise SystemExit(
            run_logged_job(
                job_name=job_name,
                run=lambda: main(runtime_config),
                on_success=success_callbacks,
            )
        )
