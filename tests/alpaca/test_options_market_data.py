from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any

import pytest

from alpaca.config import AlpacaConfig
from alpaca import options_market_data
from alpaca.options_market_data import AlpacaOptionsMarketDataClient, normalize_alpaca_option_chain_payload, parse_alpaca_option_symbol


def _snapshot(
    option_symbol: str,
    *,
    bid: object = "1.00",
    ask: object = "1.20",
    delta: object = 0.55,
    iv: object = 0.31,
    quote_time: str = "2026-01-16T20:00:00Z",
) -> dict[str, Any]:
    return {
        "snapshots": {
            option_symbol: {
                "latestQuote": {"bp": bid, "ap": ask, "t": quote_time},
                "latestTrade": {"p": "1.10", "t": "2026-01-16T19:59:00Z"},
                "greeks": {"delta": delta, "gamma": 0.02, "theta": -0.01, "vega": 0.08, "rho": 0.01},
                "impliedVolatility": iv,
                "openInterest": 125,
                "volume": 44,
            }
        }
    }


def test_parse_alpaca_option_symbol_uses_occ_identity() -> None:
    contract = parse_alpaca_option_symbol("AAPL260117C00190000", underlying_symbol="aapl")

    assert contract.underlyingSymbol == "AAPL"
    assert contract.optionSymbol == "AAPL260117C00190000"
    assert contract.expirationDate == date(2026, 1, 17)
    assert contract.strikePrice == 190.0
    assert contract.right == "call"
    assert contract.multiplier == 100


def test_normalize_option_chain_payload_preserves_zero_bid_and_staleness() -> None:
    chain = normalize_alpaca_option_chain_payload(
        [_snapshot("AAPL260117P00185000", bid=0, ask="0.15")],
        underlying_symbol="aapl",
        feed="indicative",
        fetched_at=datetime(2026, 1, 16, 20, 10, tzinfo=timezone.utc),
        max_quote_age_seconds=300,
    )

    quote = chain.quotes[0]
    assert chain.provider == "alpaca"
    assert chain.underlyingSymbol == "AAPL"
    assert chain.totalContractCount == 1
    assert chain.missingQuoteCount == 0
    assert quote.bid == 0
    assert quote.ask == 0.15
    assert quote.bidAskWidth == 0.15
    assert quote.quoteAgeSeconds == 600
    assert quote.stale is True


def test_normalize_option_chain_payload_counts_missing_quote_and_greeks() -> None:
    chain = normalize_alpaca_option_chain_payload(
        [_snapshot("AAPL260117C00190000", ask="", delta=None, iv=None)],
        underlying_symbol="AAPL",
        feed="opra",
        fetched_at=datetime(2026, 1, 16, 20, 1, tzinfo=timezone.utc),
    )

    assert chain.missingQuoteCount == 1
    assert chain.missingGreeksCount == 1
    assert chain.quotes[0].ask is None
    assert chain.quotes[0].impliedVolatility is None


def test_options_market_data_client_paginates_and_passes_filters(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    class _FakeTransport:
        def get(self, endpoint: str, params: dict[str, Any]) -> dict[str, Any]:
            calls.append((endpoint, params))
            if len(calls) == 1:
                payload = _snapshot("AAPL260117C00190000")
                payload["next_page_token"] = "next-1"
                return payload
            return _snapshot("AAPL260117P00185000")

        def close(self) -> None:
            calls.append(("close", {}))

    fake_transport = _FakeTransport()

    def _transport_factory(config: AlpacaConfig, *, base_url: str | None = None) -> _FakeTransport:
        assert base_url == "https://data.alpaca.markets"
        return fake_transport

    monkeypatch.setattr(options_market_data, "AlpacaHttpTransport", _transport_factory)
    client = AlpacaOptionsMarketDataClient(AlpacaConfig(env="paper", api_key_env="K", api_secret_env="S", options_feed="opra"))

    chain = client.get_option_chain(
        "aapl",
        expiration_date=date(2026, 1, 17),
        option_type="call",
        strike_price_gte=180,
        strike_price_lte=200,
        root_symbol="AAPL",
        limit=1,
    )
    client.close()

    assert chain.totalContractCount == 2
    assert calls[0] == (
        "/v1beta1/options/snapshots/AAPL",
        {
            "feed": "opra",
            "limit": 1,
            "expiration_date": "2026-01-17",
            "type": "call",
            "strike_price_gte": 180,
            "strike_price_lte": 200,
            "root_symbol": "AAPL",
        },
    )
    assert calls[1][1]["page_token"] == "next-1"
    assert calls[-1] == ("close", {})
