from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date, datetime, timezone
import re
from typing import Any, Literal

from asset_allocation_contracts.options import OptionChainSnapshot, OptionContractIdentity, OptionQuoteSnapshot

from alpaca.config import AlpacaConfig
from alpaca.transport_http import AlpacaHttpTransport

_OCC_SYMBOL_RE = re.compile(r"^(?P<root>[A-Z0-9]{1,6})(?P<expiry>\d{6})(?P<right>[CP])(?P<strike>\d{8})$")


def _parse_timestamp(value: object) -> datetime | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None


def _float_or_none(value: object) -> float | None:
    if value is None or value == "":
        return None
    return float(value)


def _int_or_none(value: object) -> int | None:
    if value is None or value == "":
        return None
    return int(value)


def _first_present(mapping: Mapping[str, Any], *keys: str) -> object:
    for key in keys:
        value = mapping.get(key)
        if value is not None and value != "":
            return value
    return None


def parse_alpaca_option_symbol(option_symbol: str, *, underlying_symbol: str) -> OptionContractIdentity:
    symbol = option_symbol.strip().upper()
    match = _OCC_SYMBOL_RE.match(symbol)
    if not match:
        raise ValueError(f"Unsupported Alpaca option symbol format: {option_symbol!r}")

    expiry_text = match.group("expiry")
    expiration = date(
        year=2000 + int(expiry_text[0:2]),
        month=int(expiry_text[2:4]),
        day=int(expiry_text[4:6]),
    )
    right: Literal["call", "put"] = "call" if match.group("right") == "C" else "put"
    strike = int(match.group("strike")) / 1000.0
    return OptionContractIdentity(
        underlyingSymbol=underlying_symbol,
        optionSymbol=symbol,
        expirationDate=expiration,
        strikePrice=strike,
        right=right,
        rootSymbol=match.group("root"),
    )


def _snapshot_items(payload: Mapping[str, Any]) -> Iterable[tuple[str, Mapping[str, Any]]]:
    snapshots = payload.get("snapshots") or {}
    if isinstance(snapshots, Mapping):
        for symbol, snapshot in snapshots.items():
            if isinstance(snapshot, Mapping):
                yield str(symbol), snapshot
        return
    if isinstance(snapshots, list):
        for snapshot in snapshots:
            if isinstance(snapshot, Mapping):
                symbol = snapshot.get("symbol") or snapshot.get("S") or snapshot.get("optionSymbol")
                if symbol:
                    yield str(symbol), snapshot


def _snapshot_time(snapshot: Mapping[str, Any]) -> datetime | None:
    quote = snapshot.get("latestQuote") or snapshot.get("latest_quote") or {}
    trade = snapshot.get("latestTrade") or snapshot.get("latest_trade") or {}
    candidates = []
    if isinstance(quote, Mapping):
        candidates.append(_parse_timestamp(quote.get("t") or quote.get("timestamp")))
    if isinstance(trade, Mapping):
        candidates.append(_parse_timestamp(trade.get("t") or trade.get("timestamp")))
    parsed = [candidate for candidate in candidates if candidate is not None]
    return max(parsed) if parsed else None


def normalize_alpaca_option_chain_payload(
    payloads: Iterable[Mapping[str, Any]],
    *,
    underlying_symbol: str,
    feed: str,
    fetched_at: datetime | None = None,
    max_quote_age_seconds: int | None = None,
) -> OptionChainSnapshot:
    fetched_at = fetched_at or datetime.now(timezone.utc)
    underlying = underlying_symbol.strip().upper()
    quotes: list[OptionQuoteSnapshot] = []
    missing_quote_count = 0
    missing_greeks_count = 0
    quote_ages: list[int] = []
    page_count = 0

    for payload in payloads:
        page_count += 1
        for option_symbol, snapshot in _snapshot_items(payload):
            contract = parse_alpaca_option_symbol(option_symbol, underlying_symbol=underlying)
            quote = snapshot.get("latestQuote") or snapshot.get("latest_quote") or {}
            trade = snapshot.get("latestTrade") or snapshot.get("latest_trade") or {}
            greeks = snapshot.get("greeks") or {}
            if not isinstance(quote, Mapping):
                quote = {}
            if not isinstance(trade, Mapping):
                trade = {}
            if not isinstance(greeks, Mapping):
                greeks = {}

            bid = _float_or_none(_first_present(quote, "bp", "bidPrice", "bid"))
            ask = _float_or_none(_first_present(quote, "ap", "askPrice", "ask"))
            if bid is None or ask is None:
                missing_quote_count += 1

            delta = _float_or_none(greeks.get("delta"))
            gamma = _float_or_none(greeks.get("gamma"))
            theta = _float_or_none(greeks.get("theta"))
            vega = _float_or_none(greeks.get("vega"))
            if None in {delta, gamma, theta, vega}:
                missing_greeks_count += 1

            quote_time = _snapshot_time(snapshot)
            quote_age_seconds = None
            if quote_time is not None:
                quote_age_seconds = max(0, int((fetched_at - quote_time).total_seconds()))
                quote_ages.append(quote_age_seconds)

            quotes.append(
                OptionQuoteSnapshot(
                    snapshotId=f"alpaca:{underlying}:{option_symbol}:{fetched_at.isoformat()}",
                    contract=contract,
                    asOf=quote_time or fetched_at,
                    bid=bid,
                    ask=ask,
                    last=_float_or_none(_first_present(trade, "p", "price")),
                    impliedVolatility=_float_or_none(
                        _first_present(snapshot, "impliedVolatility", "implied_volatility", "iv")
                    ),
                    delta=delta,
                    gamma=gamma,
                    theta=theta,
                    vega=vega,
                    rho=_float_or_none(greeks.get("rho")),
                    openInterest=_int_or_none(snapshot.get("openInterest") or snapshot.get("open_interest")),
                    volume=_int_or_none(snapshot.get("volume")),
                    quoteAgeSeconds=quote_age_seconds,
                    feed=feed,
                    provider="alpaca",
                    stale=(
                        quote_age_seconds is not None
                        and max_quote_age_seconds is not None
                        and quote_age_seconds > max_quote_age_seconds
                    ),
                )
            )

    page_count = max(1, page_count)
    return OptionChainSnapshot(
        snapshotId=f"alpaca:{underlying}:{fetched_at.isoformat()}",
        provider="alpaca",
        underlyingSymbol=underlying,
        asOf=fetched_at,
        quotes=quotes,
        totalContractCount=len(quotes),
        pageCount=page_count,
        paginationComplete=True,
        chainComplete=True,
        missingQuoteCount=missing_quote_count,
        missingGreeksCount=missing_greeks_count,
        maxQuoteAgeSeconds=max(quote_ages) if quote_ages else None,
        feed=feed,
    )


class AlpacaOptionsMarketDataClient:
    def __init__(self, config: AlpacaConfig):
        self._config = config
        self._transport = AlpacaHttpTransport(config, base_url=config.get_marketdata_base_url())

    def close(self) -> None:
        self._transport.close()

    def get_option_chain(
        self,
        underlying_symbol: str,
        *,
        feed: str | None = None,
        expiration_date: date | None = None,
        expiration_date_gte: date | None = None,
        expiration_date_lte: date | None = None,
        option_type: Literal["call", "put"] | None = None,
        strike_price_gte: float | None = None,
        strike_price_lte: float | None = None,
        root_symbol: str | None = None,
        updated_since: datetime | None = None,
        limit: int = 1000,
        max_quote_age_seconds: int | None = None,
    ) -> OptionChainSnapshot:
        underlying = underlying_symbol.strip().upper()
        selected_feed = feed or self._config.options_feed
        params: dict[str, Any] = {"feed": selected_feed, "limit": limit}
        if expiration_date is not None:
            params["expiration_date"] = expiration_date.isoformat()
        if expiration_date_gte is not None:
            params["expiration_date_gte"] = expiration_date_gte.isoformat()
        if expiration_date_lte is not None:
            params["expiration_date_lte"] = expiration_date_lte.isoformat()
        if option_type is not None:
            params["type"] = option_type
        if strike_price_gte is not None:
            params["strike_price_gte"] = strike_price_gte
        if strike_price_lte is not None:
            params["strike_price_lte"] = strike_price_lte
        if root_symbol is not None:
            params["root_symbol"] = root_symbol
        if updated_since is not None:
            params["updated_since"] = updated_since.isoformat()

        payloads: list[Mapping[str, Any]] = []
        next_page_token: str | None = None
        while True:
            page_params = dict(params)
            if next_page_token:
                page_params["page_token"] = next_page_token
            payload = self._transport.get(f"/v1beta1/options/snapshots/{underlying}", params=page_params)
            if not isinstance(payload, Mapping):
                raise ValueError("Alpaca option chain response must be an object.")
            payloads.append(payload)
            next_page_token = str(payload.get("next_page_token") or "").strip() or None
            if next_page_token is None:
                break

        return normalize_alpaca_option_chain_payload(
            payloads,
            underlying_symbol=underlying,
            feed=selected_feed,
            max_quote_age_seconds=max_quote_age_seconds,
        )
