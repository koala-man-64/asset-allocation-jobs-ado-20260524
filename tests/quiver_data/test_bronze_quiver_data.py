from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from tasks.quiver_data import bronze_quiver_data as bronze
from tasks.quiver_data import constants
from tasks.quiver_data.bronze_quiver_data import (
    PaginationLimitExceeded,
    QuiverRequestFetchError,
    QuiverSourceRequest,
    RequestFetchResult,
    _build_requests,
    plan_symbol_batch,
)
from tasks.quiver_data.config import QuiverDataConfig


class _FakeClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, object]]] = []
        self.pages: dict[str, dict[int, list[dict[str, object]]]] = {}
        self.single_payloads: dict[str, list[dict[str, object]]] = {}

    def _single(self, name: str, **kwargs: object) -> list[dict[str, object]]:
        self.calls.append((name, dict(kwargs)))
        return list(self.single_payloads.get(name, []))

    def _paged(self, name: str, **kwargs: object) -> list[dict[str, object]]:
        self.calls.append((name, dict(kwargs)))
        page = int(kwargs.get("page") or 1)
        return list(self.pages.get(name, {}).get(page, []))

    def get_live_congress_trading(self):
        return self._single("get_live_congress_trading")

    def get_live_senate_trading(self):
        return self._single("get_live_senate_trading")

    def get_live_house_trading(self):
        return self._single("get_live_house_trading")

    def get_live_gov_contracts(self):
        return self._single("get_live_gov_contracts")

    def get_live_gov_contracts_all(self, **kwargs):
        return self._paged("get_live_gov_contracts_all", **kwargs)

    def get_live_lobbying(self, **kwargs):
        return self._paged("get_live_lobbying", **kwargs)

    def get_live_congress_holdings(self):
        return self._single("get_live_congress_holdings")

    def get_live_wall_street_bets(self, **kwargs):
        return self._single("get_live_wall_street_bets", **kwargs)

    def get_live_patents(self):
        return self._single("get_live_patents")

    def get_historical_congress_trading(self, *, ticker):
        return self._single("get_historical_congress_trading", ticker=ticker) or [{"Ticker": ticker}]

    def get_historical_senate_trading(self, *, ticker):
        return self._single("get_historical_senate_trading", ticker=ticker) or [{"Ticker": ticker}]

    def get_historical_house_trading(self, *, ticker):
        return self._single("get_historical_house_trading", ticker=ticker) or [{"Ticker": ticker}]

    def get_historical_gov_contracts(self, *, ticker):
        return self._single("get_historical_gov_contracts", ticker=ticker) or [{"Ticker": ticker}]

    def get_historical_gov_contracts_all(self, *, ticker):
        return self._single("get_historical_gov_contracts_all", ticker=ticker) or [{"Ticker": ticker}]

    def get_live_insiders(self, **kwargs):
        return self._paged("get_live_insiders", **kwargs)

    def get_live_sec13f(self, **kwargs):
        return self._paged("get_live_sec13f", **kwargs)

    def get_live_sec13f_changes(self, **kwargs):
        return self._paged("get_live_sec13f_changes", **kwargs)

    def get_historical_lobbying(self, **kwargs):
        return self._paged("get_historical_lobbying", **kwargs)

    def get_live_etf_holdings(self, **kwargs):
        return self._single("get_live_etf_holdings", **kwargs)

    def get_historical_wall_street_bets(self, *, ticker):
        return self._single("get_historical_wall_street_bets", ticker=ticker) or [{"Ticker": ticker}]

    def get_historical_patents(self, *, ticker):
        return self._single("get_historical_patents", ticker=ticker) or [{"Ticker": ticker}]


def _config(**overrides) -> QuiverDataConfig:
    base = {
        "bronze_container": "bronze",
        "silver_container": "silver",
        "gold_container": "gold",
        "job_mode": "incremental",
        "ticker_batch_size": 2,
        "historical_batch_size": 1,
        "symbol_limit": 500,
        "page_size": 100,
        "max_pages_per_request": 0,
        "delta_overlap_days": 7,
        "bootstrap_lookback_days": 30,
        "min_event_date": None,
        "sec13f_today_only": False,
        "postgres_dsn": None,
    }
    base.update(overrides)
    return QuiverDataConfig(**base)


def _request_by_id(requests: list[QuiverSourceRequest], source_dataset: str, ticker: str | None) -> QuiverSourceRequest:
    for request in requests:
        if request.source_dataset == source_dataset and request.requested_symbol == ticker:
            return request
    raise AssertionError(f"missing request {source_dataset}:{ticker}")


def test_build_requests_incremental_includes_global_and_rotating_ticker_feeds() -> None:
    requests = _build_requests(_FakeClient(), _config(), selected_symbols=("AAPL", "MSFT"))

    ids = [(request.source_dataset, request.requested_symbol) for request in requests]
    assert ("congress_trading_live", None) in ids
    assert ("government_contracts_live", None) in ids
    assert ("congress_holdings_live", None) in ids
    assert ("insiders_live_all", None) in ids
    assert ("wall_street_bets_live", None) in ids
    assert ("patents_live", None) in ids
    assert ("insiders_live", "AAPL") in ids
    assert ("sec13fchanges_live", "MSFT") in ids
    assert ("etf_holdings_live", "MSFT") in ids
    assert ("congress_trading_historical", "AAPL") not in ids


def test_build_requests_historical_backfill_only_includes_historical_ticker_feeds() -> None:
    requests = _build_requests(
        _FakeClient(),
        _config(job_mode="historical_backfill", historical_batch_size=2),
        selected_symbols=("AAPL", "MSFT"),
        delta_start_date=date(2026, 5, 8),
    )

    ids = [(request.source_dataset, request.requested_symbol) for request in requests]
    assert ("wall_street_bets_historical_all", None) in ids
    assert ("congress_trading_historical", "AAPL") in ids
    assert ("government_contracts_all_historical", "MSFT") in ids
    assert ("lobbying_historical", "MSFT") in ids
    assert ("wall_street_bets_historical", "AAPL") in ids
    assert ("patents_historical", "MSFT") in ids
    assert ("congress_trading_live", None) not in ids
    assert ("insiders_live", "AAPL") not in ids
    assert all(request.delta_start_date is None for request in requests)


def test_incremental_delta_start_uses_last_success_minus_overlap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        bronze,
        "load_last_success",
        lambda _key: datetime(2026, 5, 15, 10, 54, tzinfo=timezone.utc),
    )

    delta_start = bronze._resolve_incremental_delta_start_date(_config(delta_overlap_days=7))

    assert delta_start == date(2026, 5, 8)


def test_incremental_delta_start_bootstraps_from_utc_now_when_no_last_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(bronze, "load_last_success", lambda _key: None)

    delta_start = bronze._resolve_incremental_delta_start_date(
        _config(bootstrap_lookback_days=30),
        now=datetime(2026, 5, 15, 12, 0, tzinfo=timezone.utc),
    )

    assert delta_start == date(2026, 4, 15)


def test_historical_backfill_has_no_delta_start(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(bronze, "load_last_success", lambda _key: datetime(2026, 5, 15, tzinfo=timezone.utc))

    assert bronze._resolve_incremental_delta_start_date(_config(job_mode="historical_backfill")) is None


def test_government_contracts_all_live_passes_delta_date_to_gateway() -> None:
    client = _FakeClient()
    client.pages["get_live_gov_contracts_all"] = {
        1: [{"Ticker": "AAPL", "id": 1, "action_date": "2026-05-14"}],
    }
    request = _request_by_id(
        _build_requests(
            client,
            _config(page_size=100, max_pages_per_request=500),
            selected_symbols=(),
            delta_start_date=date(2026, 5, 8),
        ),
        "government_contracts_all_live",
        None,
    )

    result = request.fetch()

    calls = [call[1] for call in client.calls if call[0] == "get_live_gov_contracts_all"]
    assert calls == [{"date": "2026-05-08", "page": 1, "page_size": 100}]
    assert result.metadata["deltaStartDate"] == "2026-05-08"
    assert result.metadata["cursorKey"] == "government_contracts_all_live:date=2026-05-08"


def test_paginated_request_fetches_until_short_page() -> None:
    client = _FakeClient()
    client.pages["get_live_insiders"] = {
        1: [{"Ticker": "AAPL", "id": 1}, {"Ticker": "AAPL", "id": 2}],
        2: [{"Ticker": "AAPL", "id": 3}],
    }
    request = _request_by_id(_build_requests(client, _config(page_size=2), selected_symbols=("AAPL",)), "insiders_live", "AAPL")

    result = request.fetch()

    assert [row["id"] for row in result.rows] == [1, 2, 3]
    assert [call[1]["page"] for call in client.calls if call[0] == "get_live_insiders" and call[1].get("ticker") == "AAPL"] == [1, 2]
    assert result.metadata["pagesFetched"] == 2
    assert result.metadata["rowsFetched"] == 3
    assert result.metadata["stopReason"] == "short_page"
    assert result.metadata["capHit"] is False


def test_paginated_request_stops_on_empty_first_page() -> None:
    client = _FakeClient()
    request = _request_by_id(_build_requests(client, _config(page_size=2), selected_symbols=()), "government_contracts_all_live", None)

    result = request.fetch()

    assert result.rows == []
    assert [call[1]["page"] for call in client.calls if call[0] == "get_live_gov_contracts_all"] == [1]
    assert result.metadata["pagesFetched"] == 1
    assert result.metadata["rowsFetched"] == 0
    assert result.metadata["stopReason"] == "empty_page"


def test_non_paginated_request_is_called_once() -> None:
    client = _FakeClient()
    client.single_payloads["get_live_congress_trading"] = [{"Ticker": "AAPL"}]
    request = _request_by_id(_build_requests(client, _config(), selected_symbols=()), "congress_trading_live", None)

    result = request.fetch()

    assert result.rows == [{"Ticker": "AAPL"}]
    assert [call[0] for call in client.calls].count("get_live_congress_trading") == 1
    assert result.metadata["paginated"] is False
    assert result.metadata["pagesFetched"] == 1
    assert result.metadata["stopReason"] == "single_request"


def test_non_cursor_paginated_request_raises_when_page_cap_is_full() -> None:
    client = _FakeClient()
    client.pages["get_live_sec13f"] = {
        1: [{"Ticker": "AAPL", "id": 1}],
        2: [{"Ticker": "AAPL", "id": 2}],
        3: [{"Ticker": "AAPL", "id": 3}],
    }
    config = _config(page_size=1, max_pages_per_request=2)
    request = bronze._paginated_request(
        "sec13f_live",
        "institutional_holdings",
        "AAPL",
        config,
        lambda page: client.get_live_sec13f(ticker="AAPL", today=config.sec13f_today_only, page=page, page_size=config.page_size),
    )

    with pytest.raises(PaginationLimitExceeded) as exc_info:
        request.fetch()

    assert [call[1]["page"] for call in client.calls if call[0] == "get_live_sec13f"] == [1, 2]
    assert exc_info.value.metadata["pagesFetched"] == 2
    assert exc_info.value.metadata["rowsFetched"] == 2
    assert exc_info.value.metadata["stopReason"] == "max_pages_reached"
    assert exc_info.value.metadata["capHit"] is True
    assert exc_info.value.metadata["nextPage"] == 3


def test_cursor_paginated_request_persists_partial_rows_when_page_cap_guard_is_hit() -> None:
    client = _FakeClient()
    client.pages["get_live_gov_contracts_all"] = {
        3: [{"Ticker": "AAPL", "id": 3, "action_date": "2026-01-03"}],
        4: [{"Ticker": "MSFT", "id": 4, "action_date": "2026-01-02"}],
        5: [{"Ticker": "GOOG", "id": 5, "action_date": "2026-01-01"}],
    }
    request = _request_by_id(
        _build_requests(
            client,
            _config(page_size=1, max_pages_per_request=2, min_event_date=date(2020, 1, 1)),
            selected_symbols=(),
            paginated_cursors={"government_contracts_all_live": {"next_page": 3}},
        ),
        "government_contracts_all_live",
        None,
    )

    result = request.fetch()

    assert [call[1]["page"] for call in client.calls if call[0] == "get_live_gov_contracts_all"] == [3, 4]
    assert [row["id"] for row in result.rows] == [3, 4]
    assert result.metadata["startPage"] == 3
    assert result.metadata["lastPageFetched"] == 4
    assert result.metadata["nextPage"] == 5
    assert result.metadata["pagesFetched"] == 2
    assert result.metadata["rowsFetched"] == 2
    assert result.metadata["stopReason"] == "max_pages_reached"
    assert result.metadata["capHit"] is True
    assert result.metadata["cursorKey"] == "government_contracts_all_live"
    assert result.metadata["dateStopField"] == "action_date"
    assert result.metadata["minEventDate"] == "2020-01-01"
    assert result.metadata["oldestEventDate"] == "2026-01-02"
    assert result.metadata["dateTargetHit"] is False


def test_cursor_paginated_request_resets_cursor_on_short_page_completion() -> None:
    client = _FakeClient()
    client.pages["get_live_gov_contracts_all"] = {
        7: [{"Ticker": "AAPL", "id": 7}, {"Ticker": "MSFT", "id": 8}],
        8: [{"Ticker": "GOOG", "id": 9}],
    }
    request = _request_by_id(
        _build_requests(
            client,
            _config(page_size=2, max_pages_per_request=5),
            selected_symbols=(),
            paginated_cursors={"government_contracts_all_live": {"next_page": 7}},
        ),
        "government_contracts_all_live",
        None,
    )

    result = request.fetch()

    assert [call[1]["page"] for call in client.calls if call[0] == "get_live_gov_contracts_all"] == [7, 8]
    assert result.metadata["stopReason"] == "short_page"
    assert result.metadata["capHit"] is False
    assert result.metadata["nextPage"] == 1


def test_cursor_paginated_request_resets_out_of_range_saved_cursor_before_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warnings: list[str] = []
    monkeypatch.setattr(bronze.mdc, "write_warning", lambda message: warnings.append(str(message)))
    client = _FakeClient()
    client.pages["get_live_gov_contracts_all"] = {
        1: [{"Ticker": "AAPL", "id": 1, "action_date": "2026-01-01"}],
    }
    request = _request_by_id(
        _build_requests(
            client,
            _config(page_size=2, max_pages_per_request=5, min_event_date=date(2020, 1, 1)),
            selected_symbols=(),
            paginated_cursors={"government_contracts_all_live": {"next_page": 10001}},
        ),
        "government_contracts_all_live",
        None,
    )

    result = request.fetch()

    assert [call[1]["page"] for call in client.calls if call[0] == "get_live_gov_contracts_all"] == [1]
    assert result.metadata["startPage"] == 1
    assert result.metadata["nextPage"] == 1
    assert result.metadata["providerMaxPage"] == 10000
    assert any("saved_next_page=10001" in message for message in warnings)


def test_delta_window_cursor_ignores_stale_saved_page_from_old_window() -> None:
    client = _FakeClient()
    client.pages["get_live_gov_contracts_all"] = {
        1: [{"Ticker": "AAPL", "id": 1, "action_date": "2026-05-14"}],
    }
    request = _request_by_id(
        _build_requests(
            client,
            _config(page_size=2, max_pages_per_request=5),
            selected_symbols=(),
            paginated_cursors={"government_contracts_all_live": {"next_page": 4501}},
            delta_start_date=date(2026, 5, 8),
        ),
        "government_contracts_all_live",
        None,
    )

    result = request.fetch()

    assert [call[1]["page"] for call in client.calls if call[0] == "get_live_gov_contracts_all"] == [1]
    assert result.metadata["startPage"] == 1
    assert result.metadata["cursorKey"] == "government_contracts_all_live:date=2026-05-08"


def test_cursor_paginated_request_resets_cursor_at_provider_page_limit() -> None:
    client = _FakeClient()
    client.pages["get_live_gov_contracts_all"] = {
        9999: [{"Ticker": "AAPL", "id": 9999, "action_date": "2026-01-02"}],
        10000: [{"Ticker": "MSFT", "id": 10000, "action_date": "2026-01-01"}],
    }
    request = _request_by_id(
        _build_requests(
            client,
            _config(page_size=1, max_pages_per_request=2, min_event_date=date(2020, 1, 1)),
            selected_symbols=(),
            paginated_cursors={"government_contracts_all_live": {"next_page": 9999}},
        ),
        "government_contracts_all_live",
        None,
    )

    result = request.fetch()

    assert [call[1]["page"] for call in client.calls if call[0] == "get_live_gov_contracts_all"] == [9999, 10000]
    assert [row["id"] for row in result.rows] == [9999, 10000]
    assert result.metadata["stopReason"] == "provider_page_limit_reached"
    assert result.metadata["capHit"] is True
    assert result.metadata["nextPage"] == 1
    assert result.metadata["lastPageFetched"] == 10000
    assert result.metadata["providerMaxPage"] == 10000


def test_cursor_paginated_request_resets_cursor_when_min_event_date_is_reached() -> None:
    client = _FakeClient()
    client.pages["get_live_lobbying"] = {
        7: [{"Ticker": "AAPL", "id": 7, "Date": "2020-01-02"}],
        8: [{"Ticker": "MSFT", "id": 8, "Date": "2020-01-01"}],
        9: [{"Ticker": "GOOG", "id": 9, "Date": "2019-12-31"}],
    }
    request = _request_by_id(
        _build_requests(
            client,
            _config(page_size=1, max_pages_per_request=5, min_event_date=date(2020, 1, 1)),
            selected_symbols=(),
            paginated_cursors={"lobbying_live": {"next_page": 7}},
        ),
        "lobbying_live",
        None,
    )

    result = request.fetch()

    assert [call[1]["page"] for call in client.calls if call[0] == "get_live_lobbying"] == [7, 8]
    assert [row["id"] for row in result.rows] == [7, 8]
    assert result.metadata["stopReason"] == "date_target_reached"
    assert result.metadata["capHit"] is False
    assert result.metadata["nextPage"] == 1
    assert result.metadata["oldestEventDate"] == "2020-01-01"
    assert result.metadata["dateTargetHit"] is True


def test_ticker_paginated_request_resumes_from_symbol_cursor() -> None:
    client = _FakeClient()
    client.pages["get_live_insiders"] = {
        4: [{"Ticker": "AAPL", "id": 4, "Date": "2026-01-01"}],
        5: [{"Ticker": "AAPL", "id": 5, "Date": "2025-12-31"}],
    }
    request = _request_by_id(
        _build_requests(
            client,
            _config(page_size=1, max_pages_per_request=2, min_event_date=date(2020, 1, 1)),
            selected_symbols=("AAPL",),
            paginated_cursors={"insiders_live:AAPL": {"next_page": 4}},
        ),
        "insiders_live",
        "AAPL",
    )

    result = request.fetch()

    assert [call[1]["page"] for call in client.calls if call[0] == "get_live_insiders"] == [4, 5]
    assert result.metadata["cursorKey"] == "insiders_live:AAPL"
    assert result.metadata["nextPage"] == 6
    assert result.metadata["stopReason"] == "max_pages_reached"


def test_wall_street_bets_global_and_ticker_sources_use_distinct_raw_paths() -> None:
    global_path = constants.bronze_raw_path("run-1", "wall_street_bets_historical_all", "A")
    ticker_path = constants.bronze_raw_path("run-1", "wall_street_bets_historical", "A")

    assert global_path != ticker_path


def test_plan_symbol_batch_rotates_and_wraps_from_saved_cursor() -> None:
    plan = plan_symbol_batch(
        _config(ticker_batch_size=3),
        universe_symbols=("AAPL", "AMZN", "GOOG", "MSFT"),
        cursor_next=2,
    )

    assert plan.selected_symbols == ("GOOG", "MSFT", "AAPL")
    assert plan.cursor_start == 2
    assert plan.cursor_end == 0
    assert plan.cursor_next == 1


def test_plan_symbol_batch_uses_historical_batch_size_for_backfill_mode() -> None:
    plan = plan_symbol_batch(
        _config(job_mode="historical_backfill", ticker_batch_size=5, historical_batch_size=2),
        universe_symbols=("AAPL", "AMZN", "GOOG"),
        cursor_next=0,
    )

    assert plan.batch_size == 2
    assert plan.selected_symbols == ("AAPL", "AMZN")


def test_bronze_job_name_is_unified_for_all_modes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CONTAINER_APP_JOB_NAME", raising=False)

    assert constants.BRONZE_JOB_NAME == "bronze-quiver-job"
    assert bronze._runtime_job_name(constants.BRONZE_JOB_NAME) == "bronze-quiver-job"


def test_bronze_watermark_keys_remain_mode_specific() -> None:
    assert bronze._last_success_key("incremental") == "bronze_quiver_data_incremental"
    assert bronze._last_success_key("historical_backfill") == "bronze_quiver_data_historical_backfill"
    assert bronze._cursor_watermark_key("incremental") == "quiver_bronze_cursor_incremental"
    assert bronze._cursor_watermark_key("historical_backfill") == "quiver_bronze_cursor_historical_backfill"
    assert bronze._paginated_cursor_watermark_key("incremental") == "quiver_bronze_paginated_cursor_incremental"


def test_main_fails_when_quiver_gateway_client_is_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(bronze.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(bronze, "QuiverGatewayClient", None)

    with pytest.raises(RuntimeError, match="QuiverGatewayClient is unavailable"):
        bronze.main(_config())


class _FakeGateway:
    @classmethod
    def from_env(cls):
        return cls()

    def close(self) -> None:
        return None


def _request_metadata(dataset: str, symbol: str | None, *, failed: bool = False) -> dict[str, object]:
    return {
        "sourceDataset": dataset,
        "requestedSymbol": symbol,
        "pagesFetched": 1,
        "rowsFetched": 0 if failed else 1,
        "stopReason": "failed" if failed else "single_request",
    }


def _success_request(dataset: str, symbol: str | None = None) -> QuiverSourceRequest:
    return QuiverSourceRequest(
        source_dataset=dataset,
        dataset_family="test_family",
        requested_symbol=symbol,
        paginated=False,
        fetch=lambda: RequestFetchResult(
            rows=[{"Ticker": symbol or "AAPL", "value": 1}],
            metadata=_request_metadata(dataset, symbol),
        ),
    )


def _cursor_success_request(
    *,
    next_page: int = 501,
    cursor_key: str = "government_contracts_all_live",
    delta_start_date: str | None = None,
) -> QuiverSourceRequest:
    return QuiverSourceRequest(
        source_dataset="government_contracts_all_live",
        dataset_family="government_contracts_all",
        requested_symbol=None,
        paginated=True,
        fetch=lambda: RequestFetchResult(
            rows=[{"Ticker": "AAPL", "value": 1}],
            metadata={
                "sourceDataset": "government_contracts_all_live",
                "datasetFamily": "government_contracts_all",
                "requestedSymbol": None,
                "paginated": True,
                "pagesFetched": 500,
                "rowsFetched": 50000,
                "pageSize": 100,
                "maxPages": 500,
                "stopReason": "max_pages_reached",
                "capHit": True,
                "startPage": 1,
                "lastPageFetched": 500,
                "nextPage": next_page,
                "cursorKey": cursor_key,
                "deltaStartDate": delta_start_date,
                "minEventDate": "2020-01-01",
                "oldestEventDate": "2025-05-16",
                "dateTargetHit": False,
                "dateStopField": "action_date",
                "datedRowsFetched": 50000,
            },
        ),
        start_page=1,
        allow_partial_on_page_cap=True,
        cursor_key=cursor_key,
        date_stop_field="action_date",
        delta_start_date=date.fromisoformat(delta_start_date) if delta_start_date else None,
    )


def _failure_request(dataset: str, symbol: str | None = None) -> QuiverSourceRequest:
    def fetch() -> RequestFetchResult:
        raise QuiverRequestFetchError("provider failed", metadata=_request_metadata(dataset, symbol, failed=True))

    return QuiverSourceRequest(
        source_dataset=dataset,
        dataset_family="test_family",
        requested_symbol=symbol,
        paginated=False,
        fetch=fetch,
    )


def _run_quiver_main_with_requests(
    monkeypatch: pytest.MonkeyPatch,
    requests: list[QuiverSourceRequest],
    *,
    domain_artifact_error: BaseException | None = None,
    raw_persist_error: BaseException | None = None,
) -> dict[str, object]:
    saved_json: list[tuple[object, str]] = []
    saved_success: list[dict[str, object]] = []
    saved_watermarks: list[tuple[str, dict[str, object]]] = []
    warnings: list[str] = []

    plan = bronze.SymbolBatchPlan(
        universe_symbols=("AAPL", "MSFT"),
        selected_symbols=("AAPL",),
        batch_size=1,
        cursor_key=bronze._cursor_watermark_key("incremental"),
        cursor_start=0,
        cursor_end=0,
        cursor_next=1,
    )

    def save_json(payload: object, path: str, **_kwargs: object) -> None:
        if raw_persist_error is not None and "/raw/" in path:
            raise raw_persist_error
        saved_json.append((payload, path))

    def save_success(_key: str, *, metadata: dict[str, object]) -> None:
        saved_success.append(metadata)

    def save_cursor(key: str, payload: dict[str, object]) -> None:
        saved_watermarks.append((key, payload))

    def write_domain(**_kwargs: object) -> None:
        if domain_artifact_error is not None:
            raise domain_artifact_error

    monkeypatch.setattr(bronze.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(bronze.mdc, "get_storage_client", lambda _container: object())
    monkeypatch.setattr(bronze, "QuiverGatewayClient", _FakeGateway)
    monkeypatch.setattr(bronze, "_load_symbol_batch_plan", lambda _config: plan)
    monkeypatch.setattr(bronze, "_load_paginated_cursors", lambda _config: {})
    monkeypatch.setattr(bronze, "load_last_success", lambda _key: None)
    monkeypatch.setattr(bronze, "_build_requests", lambda *_args, **_kwargs: requests)
    monkeypatch.setattr(bronze, "_run_id", lambda: "run-1")
    monkeypatch.setattr(bronze, "bucket_rows", lambda *_args, **_kwargs: {"A": [{"value": 1}]})
    monkeypatch.setattr(bronze.mdc, "save_json_content", save_json)
    monkeypatch.setattr(bronze, "write_domain_artifact", write_domain)
    monkeypatch.setattr(bronze, "save_last_success", save_success)
    monkeypatch.setattr(bronze, "save_watermarks", save_cursor)
    monkeypatch.setattr(bronze.mdc, "write_warning", lambda message: warnings.append(str(message)))
    monkeypatch.setattr(bronze.mdc, "write_line", lambda _message: None)
    monkeypatch.setattr(bronze.mdc, "write_error", lambda _message: None)

    exit_code = bronze.main(_config())
    return {
        "exit_code": exit_code,
        "saved_json": saved_json,
        "saved_success": saved_success,
        "saved_watermarks": saved_watermarks,
        "warnings": warnings,
    }


def test_main_one_global_request_failure_one_success_exits_zero_and_saves_last_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run_quiver_main_with_requests(
        monkeypatch,
        [_failure_request("global_feed"), _success_request("ticker_feed", "AAPL")],
    )

    assert result["exit_code"] == 0
    assert len(result["saved_success"]) == 1
    assert len(result["saved_watermarks"]) == 1


def test_main_all_requests_fail_exits_one_and_does_not_save_last_success(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _run_quiver_main_with_requests(
        monkeypatch,
        [_failure_request("global_feed"), _failure_request("ticker_feed", "AAPL")],
    )

    assert result["exit_code"] == 1
    assert result["saved_success"] == []
    assert result["saved_watermarks"] == []


def test_main_ticker_scoped_request_failure_does_not_advance_cursor(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _run_quiver_main_with_requests(
        monkeypatch,
        [_success_request("global_feed"), _failure_request("ticker_feed", "AAPL")],
    )

    assert result["exit_code"] == 0
    assert len(result["saved_success"]) == 1
    assert result["saved_watermarks"] == []
    assert any("symbol cursor not advanced" in message for message in result["warnings"])


def test_main_advances_paginated_cursor_after_successful_artifacts(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _run_quiver_main_with_requests(
        monkeypatch,
        [_cursor_success_request(next_page=501)],
    )

    paginated_updates = [
        payload
        for key, payload in result["saved_watermarks"]
        if key == bronze._paginated_cursor_watermark_key("incremental")
    ]
    assert result["exit_code"] == 0
    assert paginated_updates == [
        {
            "government_contracts_all_live": {
                "source_dataset": "government_contracts_all_live",
                "job_mode": "incremental",
                "run_id": "run-1",
                "next_page": 501,
                "start_page": 1,
                "last_page_fetched": 500,
                "pages_fetched": 500,
                "rows_fetched": 50000,
                "stop_reason": "max_pages_reached",
                "cap_hit": True,
                "min_event_date": "2020-01-01",
                "delta_start_date": None,
                "oldest_event_date": "2025-05-16",
                "date_target_hit": False,
                "date_stop_field": "action_date",
                "dated_rows_fetched": 50000,
                "updated_at": paginated_updates[0]["government_contracts_all_live"]["updated_at"],
            }
        }
    ]
    assert any("page budget reached" in message for message in result["warnings"])


def test_main_delta_page_cap_does_not_advance_last_success_but_saves_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor_key = "government_contracts_all_live:date=2026-05-08"
    result = _run_quiver_main_with_requests(
        monkeypatch,
        [_cursor_success_request(next_page=501, cursor_key=cursor_key, delta_start_date="2026-05-08")],
    )

    paginated_updates = [
        payload
        for key, payload in result["saved_watermarks"]
        if key == bronze._paginated_cursor_watermark_key("incremental")
    ]
    assert result["exit_code"] == 1
    assert result["saved_success"] == []
    assert paginated_updates
    assert paginated_updates[0][cursor_key]["next_page"] == 501
    assert paginated_updates[0][cursor_key]["delta_start_date"] == "2026-05-08"
    assert any("scheduled delta window incomplete" in message for message in result["saved_json"][1][0]["failures"])


def test_main_does_not_advance_paginated_cursor_after_raw_persist_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _run_quiver_main_with_requests(
        monkeypatch,
        [_cursor_success_request(next_page=501)],
        raw_persist_error=RuntimeError("raw persist failed"),
    )

    assert result["exit_code"] == 1
    assert [
        key
        for key, _payload in result["saved_watermarks"]
        if key == bronze._paginated_cursor_watermark_key("incremental")
    ] == []


def test_main_domain_artifact_write_failure_is_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(RuntimeError, match="artifact failed"):
        _run_quiver_main_with_requests(
            monkeypatch,
            [_success_request("global_feed")],
            domain_artifact_error=RuntimeError("artifact failed"),
        )
