from __future__ import annotations

import json
import re
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Sequence

import httpx
import nasdaqdatalink

from alpha_vantage import AlphaVantageClient
from alpha_vantage.config import AlphaVantageConfig
from asset_allocation_runtime_common.market_data import core as mdc

from tasks.economic_catalyst_data import constants
from tasks.economic_catalyst_data.config import EconomicCatalystConfig
from tasks.economic_catalyst_data.manifest import content_hash_for_payload


@dataclass(frozen=True)
class RawSourceBatch:
    source_name: str
    dataset_name: str
    fetched_at: str
    request_url: str
    payload_format: str
    payload: Any
    metadata: dict[str, Any]

    @property
    def content_hash(self) -> str:
        return content_hash_for_payload(self.payload, payload_format=self.payload_format)

    def to_payload(self) -> dict[str, Any]:
        return {
            "version": 1,
            "source_name": self.source_name,
            "dataset_name": self.dataset_name,
            "fetched_at": self.fetched_at,
            "request_url": self.request_url,
            "payload_format": self.payload_format,
            "content_hash": self.content_hash,
            "metadata": dict(self.metadata),
            "payload": self.payload,
        }


class SourceFetchError(RuntimeError):
    pass


_SECRET_LABEL_PATTERN = r"(api[\s_-]?key|apikey|token|secret|password|authorization)"
_SECRET_TOKEN_PATTERN = r"[A-Za-z0-9][A-Za-z0-9._~+/=-]*"
_SECRET_PROSE_TOKEN_PATTERN = r"[A-Za-z0-9][A-Za-z0-9._~+/=-]{5,}"
_PUBLIC_CALENDAR_USER_AGENT = "AssetAllocationJobs/1.0 (+https://github.com/koala-man-64/asset-allocation-jobs)"
_RETRYABLE_HTTP_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


def redact_secret_phrases(text: str) -> str:
    redacted = re.sub(
        rf"(?i)\bauthorization\s*[:=]\s*(Bearer|Basic)\s+{_SECRET_TOKEN_PATTERN}",
        "authorization=<redacted>",
        text,
    )
    redacted = re.sub(
        rf"(?i)\b{_SECRET_LABEL_PATTERN}\s*[:=]\s*{_SECRET_TOKEN_PATTERN}",
        r"\1=<redacted>",
        redacted,
    )
    redacted = re.sub(
        rf"(?i)\b{_SECRET_LABEL_PATTERN}\s+(as|is|was)\s+['\"]{_SECRET_TOKEN_PATTERN}['\"]",
        r"\1 \2 <redacted>",
        redacted,
    )
    redacted = re.sub(
        rf"(?i)\b{_SECRET_LABEL_PATTERN}\s+(as|is|was)\s+{_SECRET_TOKEN_PATTERN}",
        r"\1 \2 <redacted>",
        redacted,
    )
    redacted = re.sub(
        rf"(?i)\b{_SECRET_LABEL_PATTERN}\s+['\"]{_SECRET_TOKEN_PATTERN}['\"]",
        r"\1 <redacted>",
        redacted,
    )
    return re.sub(
        rf"(?i)\b{_SECRET_LABEL_PATTERN}\s+{_SECRET_PROSE_TOKEN_PATTERN}",
        r"\1 <redacted>",
        redacted,
    )


def _sanitize_issue_detail(value: object, *, limit: int = 220) -> str:
    text = str(value or "").replace("\r", " ").replace("\n", " ").strip()
    if not text:
        return ""
    text = re.sub(r"https?://\S+", "<url>", text)
    text = redact_secret_phrases(text)
    text = re.sub(
        r"(?i)\b(api[_-]?key|apikey|token|secret|password|authorization)=([^\s&]+)",
        r"\1=<redacted>",
        text,
    )
    text = re.sub(r"(?i)(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]+", r"\1 <redacted>", text)
    text = " ".join(text.split())
    if len(text) > limit:
        return text[:limit].rstrip() + "..."
    return text


def _source_failure_message(source_name: str, exc: BaseException) -> str:
    detail = _sanitize_issue_detail(exc)
    if detail:
        return f"{source_name}: {type(exc).__name__}: {detail}"
    return f"{source_name}: {type(exc).__name__}"


def _payload_size_bytes(payload: Any) -> int:
    if isinstance(payload, bytes):
        return len(payload)
    if isinstance(payload, str):
        return len(payload.encode("utf-8"))
    try:
        return len(json.dumps(payload, default=str, separators=(",", ":")).encode("utf-8"))
    except Exception:
        return len(str(payload).encode("utf-8"))


def _record_count(payload: Any, *, payload_format: str) -> int:
    if isinstance(payload, list):
        return len(payload)
    if isinstance(payload, dict):
        rows = payload.get("rows")
        if isinstance(rows, list):
            return len(rows)
        for key in ("release_dates", "observations", "results", "news", "feed", "data", "events"):
            value = payload.get(key)
            if isinstance(value, list):
                return len(value)
    if isinstance(payload, str):
        if payload_format == "ics":
            return payload.count("BEGIN:VEVENT")
        return 1 if payload.strip() else 0
    return 0


def summarize_source_batches(batches: Sequence[RawSourceBatch]) -> tuple[int, int, str, str]:
    record_count = sum(_record_count(batch.payload, payload_format=batch.payload_format) for batch in batches)
    payload_bytes = sum(_payload_size_bytes(batch.payload) for batch in batches)
    datasets = ",".join(sorted({batch.dataset_name for batch in batches})) or "none"
    formats = ",".join(sorted({batch.payload_format for batch in batches})) or "none"
    return record_count, payload_bytes, datasets, formats


def _utc_now(now: datetime | None = None) -> datetime:
    return now.astimezone(timezone.utc) if now is not None else datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _query_windows(
    config: EconomicCatalystConfig,
    *,
    start: datetime,
    end: datetime,
) -> list[tuple[datetime, datetime]]:
    if config.job_mode != "historical_backfill" or start >= end:
        return [(start, end)]
    windows: list[tuple[datetime, datetime]] = []
    cursor = start
    window_delta = timedelta(days=max(int(config.backfill_window_days), 1))
    while cursor < end:
        window_end = min(cursor + window_delta, end)
        windows.append((cursor, window_end))
        cursor = window_end
    return windows or [(start, end)]


def _windowed_dataset_name(base_name: str, *, index: int, start: datetime, end: datetime, total: int) -> str:
    if total <= 1:
        return base_name
    return f"{base_name}_{index:03d}_{start.strftime('%Y%m%d')}_{end.strftime('%Y%m%d')}"


def _http_client(timeout_seconds: float) -> httpx.Client:
    return httpx.Client(timeout=httpx.Timeout(timeout_seconds), follow_redirects=True, trust_env=False)


def _is_retryable_request_exception(exc: BaseException) -> bool:
    if isinstance(exc, (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        status_code = int(exc.response.status_code or 0)
        return status_code in _RETRYABLE_HTTP_STATUS_CODES
    return False


def _public_calendar_headers(accept: str) -> dict[str, str]:
    return {
        "User-Agent": _PUBLIC_CALENDAR_USER_AGENT,
        "Accept": accept,
        "Accept-Language": "en-US,en;q=0.9",
    }


def _json_batch(
    *,
    source_name: str,
    dataset_name: str,
    url: str,
    payload: Any,
    fetched_at: datetime,
    metadata: dict[str, Any] | None = None,
) -> RawSourceBatch:
    return RawSourceBatch(
        source_name=source_name,
        dataset_name=dataset_name,
        fetched_at=_iso(fetched_at),
        request_url=url,
        payload_format="json",
        payload=payload,
        metadata=dict(metadata or {}),
    )


def _text_batch(
    *,
    source_name: str,
    dataset_name: str,
    url: str,
    payload: str,
    fetched_at: datetime,
    payload_format: str,
    metadata: dict[str, Any] | None = None,
) -> RawSourceBatch:
    return RawSourceBatch(
        source_name=source_name,
        dataset_name=dataset_name,
        fetched_at=_iso(fetched_at),
        request_url=url,
        payload_format=payload_format,
        payload=str(payload or ""),
        metadata=dict(metadata or {}),
    )


def _request_json(
    client: httpx.Client,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    params: dict[str, Any] | None = None,
) -> Any:
    response = client.get(url, headers=headers, params=params)
    response.raise_for_status()
    return response.json()


def _request_json_with_retry(
    client: httpx.Client,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    params: dict[str, Any] | None = None,
    attempt_label: str = "request",
    max_attempts: int = 3,
    base_delay_seconds: float = 1.0,
) -> Any:
    attempts = max(1, int(max_attempts or 1))
    delay_seconds = max(0.0, float(base_delay_seconds or 0.0))
    for attempt in range(1, attempts + 1):
        try:
            return _request_json(client, url, headers=headers, params=params)
        except Exception as exc:
            if attempt >= attempts or not _is_retryable_request_exception(exc):
                raise
            sleep_seconds = delay_seconds * (2 ** (attempt - 1))
            mdc.write_warning(
                "economic_catalyst_http_retry "
                f"label={attempt_label} attempt={attempt} max_attempts={attempts} "
                f"sleep_seconds={sleep_seconds:.1f} error={type(exc).__name__}: {_sanitize_issue_detail(exc)}"
            )
            if sleep_seconds > 0:
                time.sleep(sleep_seconds)


def _request_text(
    client: httpx.Client,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    params: dict[str, Any] | None = None,
) -> str:
    response = client.get(url, headers=headers, params=params)
    response.raise_for_status()
    return response.text


def _fred_release_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    if not config.fred_api_key:
        return []
    url = "https://api.stlouisfed.org/fred/releases/dates"
    timeout_seconds = max(1.0, min(float(config.http_timeout_seconds), float(config.fred_release_http_timeout_seconds)))
    max_attempts = max(1, int(config.fred_release_http_max_attempts))
    client = _http_client(timeout_seconds)
    start_date = config.structured_window_start(now=now).date().isoformat()
    end_date = config.future_window_end(now=now).date().isoformat()
    limit = 1000
    offset = 0
    batches: list[RawSourceBatch] = []
    while True:
        payload = _request_json_with_retry(
            client,
            url,
            attempt_label="fred_releases",
            max_attempts=max_attempts,
            params={
                "api_key": config.fred_api_key,
                "file_type": "json",
                "realtime_start": start_date,
                "realtime_end": end_date,
                "include_release_dates_with_no_data": "true",
                "limit": limit,
                "offset": offset,
                "sort_order": "asc",
            },
        )
        rows = payload.get("release_dates") if isinstance(payload, dict) else None
        row_count = len(rows) if isinstance(rows, list) else 0
        total_count = None
        if isinstance(payload, dict):
            try:
                total_count = int(payload.get("count"))
            except (TypeError, ValueError):
                total_count = None
        batches.append(
            _json_batch(
                source_name="fred_releases",
                dataset_name="release_dates" if offset == 0 else f"release_dates_offset_{offset}",
                url=url,
                payload=payload,
                fetched_at=now,
                metadata={
                    "window_start": start_date,
                    "window_end": end_date,
                    "limit": limit,
                    "offset": offset,
                    "http_timeout_seconds": timeout_seconds,
                    "http_max_attempts": max_attempts,
                },
            )
        )
        if row_count < limit:
            break
        offset += limit
        if total_count is not None and offset >= total_count:
            break
    return batches


def _fred_observation_window(config: EconomicCatalystConfig, *, now: datetime) -> tuple[str, str]:
    start = config.structured_window_start(now=now)
    end = min(config.future_window_end(now=now), now.astimezone(timezone.utc))
    return start.date().isoformat(), end.date().isoformat()


def _alpha_vantage_indicator_dataset_name(function_name: str, params: dict[str, str]) -> str:
    parts = [str(function_name or "").strip().lower()]
    for key in ("interval", "maturity"):
        value = str(params.get(key) or "").strip().lower()
        if value:
            parts.append(value)
    return "_".join(parts)


def _alpha_vantage_indicator_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    if not config.alpha_vantage_api_key or not config.alpha_vantage_indicators:
        return []
    client = AlphaVantageClient(
        AlphaVantageConfig(
            api_key=config.alpha_vantage_api_key,
            rate_limit_per_min=5,
            max_workers=1,
            timeout=config.http_timeout_seconds,
            circuit_breaker_failure_threshold=config.alpha_vantage_circuit_failure_threshold,
            circuit_breaker_open_seconds=config.alpha_vantage_circuit_open_seconds,
        )
    )
    batches: list[RawSourceBatch] = []
    try:
        for function_name in config.alpha_vantage_indicators:
            function = str(function_name or "").strip().upper()
            params = dict(constants.ALPHA_VANTAGE_INDICATOR_DEFAULT_PARAMS.get(function, {}))
            payload = client.fetch(function, None, **params)
            batch_payload = dict(payload) if isinstance(payload, dict) else payload
            if isinstance(batch_payload, dict):
                batch_payload.setdefault("function", function)
                if params:
                    batch_payload.setdefault("parameters", params)
                batch_payload.setdefault(
                    "target_field",
                    constants.ALPHA_VANTAGE_INDICATOR_FIELD_NAMES.get(function, function.lower()),
                )
            batches.append(
                _json_batch(
                    source_name=constants.ALPHA_VANTAGE_INDICATOR_SOURCE,
                    dataset_name=_alpha_vantage_indicator_dataset_name(function, params),
                    url="https://www.alphavantage.co/query",
                    payload=batch_payload,
                    fetched_at=now,
                    metadata={
                        "function": function,
                        "parameters": params,
                        "target_field": constants.ALPHA_VANTAGE_INDICATOR_FIELD_NAMES.get(function, function.lower()),
                    },
                )
            )
    finally:
        client.close()
    return batches


def _fred_macro_observation_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    if not config.fred_api_key:
        return []
    url = "https://api.stlouisfed.org/fred/series/observations"
    client = _http_client(config.http_timeout_seconds)
    observation_start, observation_end = _fred_observation_window(config, now=now)
    limit = 1000
    batches: list[RawSourceBatch] = []
    for series_id, target_field in constants.FRED_MACRO_OBSERVATION_SERIES.items():
        offset = 0
        while True:
            payload = _request_json_with_retry(
                client,
                url,
                attempt_label=f"fred_macro_observations:{series_id}",
                params={
                    "api_key": config.fred_api_key,
                    "file_type": "json",
                    "series_id": series_id,
                    "observation_start": observation_start,
                    "observation_end": observation_end,
                    "limit": limit,
                    "offset": offset,
                    "sort_order": "asc",
                },
            )
            rows = payload.get("observations") if isinstance(payload, dict) else None
            row_count = len(rows) if isinstance(rows, list) else 0
            total_count = None
            if isinstance(payload, dict):
                try:
                    total_count = int(payload.get("count"))
                except (TypeError, ValueError):
                    total_count = None
            batch_payload = dict(payload) if isinstance(payload, dict) else payload
            if isinstance(batch_payload, dict):
                batch_payload["series_id"] = series_id
                batch_payload["target_field"] = target_field
            dataset_name = f"{target_field}_observations"
            if offset:
                dataset_name = f"{dataset_name}_offset_{offset}"
            batches.append(
                _json_batch(
                    source_name="fred_macro_observations",
                    dataset_name=dataset_name,
                    url=url,
                    payload=batch_payload,
                    fetched_at=now,
                    metadata={
                        "series_id": series_id,
                        "target_field": target_field,
                        "observation_start": observation_start,
                        "observation_end": observation_end,
                        "limit": limit,
                        "offset": offset,
                    },
                )
            )
            if row_count < limit:
                break
            offset += limit
            if total_count is not None and offset >= total_count:
                break
    return batches


def _bls_release_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    text = _request_text(
        _http_client(config.http_timeout_seconds),
        config.bls_ics_url,
        headers=_public_calendar_headers("text/calendar, text/plain, */*"),
    )
    return [
        _text_batch(
            source_name="bls_release_calendar",
            dataset_name="release_calendar",
            url=config.bls_ics_url,
            payload=text,
            fetched_at=now,
            payload_format="ics",
        )
    ]


def _bea_schedule_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    text = _request_text(
        _http_client(config.http_timeout_seconds),
        config.bea_schedule_url,
        headers=_public_calendar_headers("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"),
    )
    return [
        _text_batch(
            source_name="bea_release_schedule",
            dataset_name="release_schedule",
            url=config.bea_schedule_url,
            payload=text,
            fetched_at=now,
            payload_format="html",
        )
    ]


def _fomc_schedule_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    client = _http_client(config.http_timeout_seconds)
    batches: list[RawSourceBatch] = []
    for index, url in enumerate(config.fomc_schedule_urls, start=1):
        text = _request_text(
            client,
            url,
            headers=_public_calendar_headers("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"),
        )
        batches.append(
            _text_batch(
                source_name="fomc_schedule",
                dataset_name=f"schedule_{index}",
                url=url,
                payload=text,
                fetched_at=now,
                payload_format="html",
            )
        )
    return batches


def _ecb_schedule_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    text = _request_text(
        _http_client(config.http_timeout_seconds),
        config.ecb_calendar_url,
        headers=_public_calendar_headers("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"),
    )
    return [
        _text_batch(
            source_name="ecb_policy_calendar",
            dataset_name="meeting_calendar",
            url=config.ecb_calendar_url,
            payload=text,
            fetched_at=now,
            payload_format="html",
        )
    ]


def _boe_schedule_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    text = _request_text(
        _http_client(config.http_timeout_seconds),
        config.boe_calendar_url,
        headers=_public_calendar_headers("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"),
    )
    return [
        _text_batch(
            source_name="boe_mpc_calendar",
            dataset_name="mpc_dates",
            url=config.boe_calendar_url,
            payload=text,
            fetched_at=now,
            payload_format="html",
        )
    ]


def _boj_schedule_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    text = _request_text(
        _http_client(config.http_timeout_seconds),
        config.boj_schedule_url,
        headers=_public_calendar_headers("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"),
    )
    return [
        _text_batch(
            source_name="boj_release_schedule",
            dataset_name="release_schedule",
            url=config.boj_schedule_url,
            payload=text,
            fetched_at=now,
            payload_format="html",
        )
    ]


def _treasury_auction_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    text = _request_text(
        _http_client(config.http_timeout_seconds),
        config.treasury_auctions_url,
        headers=_public_calendar_headers("application/xml,text/xml,text/html;q=0.9,*/*;q=0.8"),
    )
    payload_format = "xml"
    try:
        ET.fromstring(text)
    except Exception:
        payload_format = "html"
    return [
        _text_batch(
            source_name="treasury_auction_schedule",
            dataset_name="upcoming_auctions",
            url=config.treasury_auctions_url,
            payload=text,
            fetched_at=now,
            payload_format=payload_format,
        )
    ]


def _alpha_vantage_news_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    if not config.alpha_vantage_api_key:
        return []
    client = AlphaVantageClient(
        AlphaVantageConfig(
            api_key=config.alpha_vantage_api_key,
            rate_limit_per_min=5,
            max_workers=1,
            timeout=config.http_timeout_seconds,
            circuit_breaker_failure_threshold=config.alpha_vantage_circuit_failure_threshold,
            circuit_breaker_open_seconds=config.alpha_vantage_circuit_open_seconds,
        )
    )
    start = config.headline_window_start(now=now)
    end = config.headline_window_end(now=now)
    windows = _query_windows(config, start=start, end=end)
    batches: list[RawSourceBatch] = []
    try:
        for index, (window_start, window_end) in enumerate(windows, start=1):
            payload = client.fetch(
                "NEWS_SENTIMENT",
                None,
                topics=config.alpha_vantage_news_topics,
                time_from=window_start.strftime("%Y%m%dT%H%M"),
                time_to=window_end.strftime("%Y%m%dT%H%M"),
                sort="LATEST",
                limit=1000,
            )
            batches.append(
                _json_batch(
                    source_name="alpha_vantage_news",
                    dataset_name=_windowed_dataset_name(
                        "news_sentiment", index=index, start=window_start, end=window_end, total=len(windows)
                    ),
                    url="https://www.alphavantage.co/query",
                    payload=payload,
                    fetched_at=now,
                    metadata={
                        "topics": config.alpha_vantage_news_topics,
                        "window_start": _iso(window_start),
                        "window_end": _iso(window_end),
                    },
                )
            )
    finally:
        client.close()
    return batches


def _massive_news_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    if not config.massive_api_key:
        return []
    url = f"{config.massive_base_url.rstrip('/')}/benzinga/v2/news"
    client = _http_client(config.http_timeout_seconds)
    start = config.headline_window_start(now=now)
    end = config.headline_window_end(now=now)
    windows = _query_windows(config, start=start, end=end)
    batches: list[RawSourceBatch] = []
    for index, (window_start, window_end) in enumerate(windows, start=1):
        payload = _request_json(
            client,
            url,
            headers={"Authorization": f"Bearer {config.massive_api_key}"},
            params={
                "published.gte": _iso(window_start),
                "published.lt": _iso(window_end),
                "limit": 1000,
                "sort": "published.desc",
            },
        )
        batches.append(
            _json_batch(
                source_name="massive_news",
                dataset_name=_windowed_dataset_name(
                    "benzinga_news", index=index, start=window_start, end=window_end, total=len(windows)
                ),
                url=url,
                payload=payload,
                fetched_at=now,
                metadata={"window_start": _iso(window_start), "window_end": _iso(window_end)},
            )
        )
    return batches


def _alpaca_news_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    if not config.alpaca_key_id or not config.alpaca_secret_key:
        return []
    url = f"{config.alpaca_news_base_url.rstrip('/')}/news"
    client = _http_client(config.http_timeout_seconds)
    headers = {
        "APCA-API-KEY-ID": config.alpaca_key_id,
        "APCA-API-SECRET-KEY": config.alpaca_secret_key,
    }
    start = config.headline_window_start(now=now)
    end = config.headline_window_end(now=now)
    windows = _query_windows(config, start=start, end=end)
    batches: list[RawSourceBatch] = []
    for index, (window_start, window_end) in enumerate(windows, start=1):
        payload = _request_json(
            client,
            url,
            headers=headers,
            params={
                "start": _iso(window_start),
                "end": _iso(window_end),
                "sort": "desc",
                "limit": 1000,
            },
        )
        batches.append(
            _json_batch(
                source_name="alpaca_news",
                dataset_name=_windowed_dataset_name(
                    "historical_news", index=index, start=window_start, end=window_end, total=len(windows)
                ),
                url=url,
                payload=payload,
                fetched_at=now,
                metadata={"window_start": _iso(window_start), "window_end": _iso(window_end)},
            )
        )
    return batches


def _nasdaq_table_batches(config: EconomicCatalystConfig, *, now: datetime) -> list[RawSourceBatch]:
    if not config.nasdaq_api_key or not config.nasdaq_table_configs:
        return []
    nasdaqdatalink.ApiConfig.api_key = config.nasdaq_api_key
    batches: list[RawSourceBatch] = []
    start_date = config.structured_window_start(now=now).date().isoformat()
    end_date = config.future_window_end(now=now).date().isoformat()
    for table_config in config.nasdaq_table_configs:
        kwargs: dict[str, Any] = dict(table_config.filters)
        if table_config.date_column:
            kwargs[table_config.date_column] = {"gte": start_date, "lte": end_date}
        frame = nasdaqdatalink.get_table(table_config.table, paginate=True, **kwargs)
        payload = {
            "rows": frame.to_dict(orient="records"),
            "mapping": {
                "table": table_config.table,
                "dataset_name": table_config.dataset_name,
                "date_column": table_config.date_column,
                "title_column": table_config.title_column,
                "effective_at_column": table_config.effective_at_column,
                "published_at_column": table_config.published_at_column,
                "updated_at_column": table_config.updated_at_column,
                "country_column": table_config.country_column,
                "region_column": table_config.region_column,
                "currency_column": table_config.currency_column,
                "actual_column": table_config.actual_column,
                "consensus_column": table_config.consensus_column,
                "previous_column": table_config.previous_column,
                "revised_previous_column": table_config.revised_previous_column,
                "unit_column": table_config.unit_column,
                "period_column": table_config.period_column,
                "frequency_column": table_config.frequency_column,
                "status_column": table_config.status_column,
                "importance_column": table_config.importance_column,
                "event_type": table_config.event_type,
                "static_values": table_config.static_values,
            },
        }
        url = f"https://data.nasdaq.com/api/v3/datatables/{table_config.table}.json"
        batches.append(
            _json_batch(
                source_name="nasdaq_tables",
                dataset_name=table_config.dataset_name,
                url=url,
                payload=payload,
                fetched_at=now,
                metadata={"table": table_config.table, "filters": kwargs},
            )
        )
    return batches


_FETCHERS: dict[str, Callable[[EconomicCatalystConfig, datetime], list[RawSourceBatch]]] = {
    "fred_releases": lambda config, now: _fred_release_batches(config, now=now),
    "fred_macro_observations": lambda config, now: _fred_macro_observation_batches(config, now=now),
    "bls_release_calendar": lambda config, now: _bls_release_batches(config, now=now),
    "bea_release_schedule": lambda config, now: _bea_schedule_batches(config, now=now),
    "fomc_schedule": lambda config, now: _fomc_schedule_batches(config, now=now),
    "ecb_policy_calendar": lambda config, now: _ecb_schedule_batches(config, now=now),
    "boe_mpc_calendar": lambda config, now: _boe_schedule_batches(config, now=now),
    "boj_release_schedule": lambda config, now: _boj_schedule_batches(config, now=now),
    "treasury_auction_schedule": lambda config, now: _treasury_auction_batches(config, now=now),
    "nasdaq_tables": lambda config, now: _nasdaq_table_batches(config, now=now),
    constants.ALPHA_VANTAGE_INDICATOR_SOURCE: lambda config, now: _alpha_vantage_indicator_batches(config, now=now),
    "massive_news": lambda config, now: _massive_news_batches(config, now=now),
    "alpaca_news": lambda config, now: _alpaca_news_batches(config, now=now),
    "alpha_vantage_news": lambda config, now: _alpha_vantage_news_batches(config, now=now),
}


def fetch_requested_sources(
    config: EconomicCatalystConfig,
    *,
    now: datetime | None = None,
    source_names: Sequence[str] | None = None,
) -> tuple[list[RawSourceBatch], list[str], list[str]]:
    anchor = _utc_now(now)
    batches: list[RawSourceBatch] = []
    warnings: list[str] = []
    failures: list[str] = []
    requested_sources = tuple(
        dict.fromkeys(str(source_name or "").strip() for source_name in (source_names or config.configured_sources()))
    )
    invalid_sources = tuple(
        source_name for source_name in requested_sources if source_name not in constants.ALL_SOURCES
    )
    if invalid_sources:
        raise ValueError(f"Unknown economic catalyst source(s): {', '.join(invalid_sources)}")
    configuration_errors = config.source_configuration_errors(requested_sources)
    if configuration_errors:
        details = "; ".join(f"{source_name}: {message}" for source_name, message in configuration_errors.items())
        raise RuntimeError(f"Economic catalyst source configuration invalid: {details}")
    for source_name in requested_sources:
        fetcher = _FETCHERS.get(source_name)
        if fetcher is None:
            warnings.append(f"{source_name}: no fetcher is registered.")
            continue
        started_at = time.perf_counter()
        try:
            source_batches = fetcher(config, anchor)
            elapsed_sec = time.perf_counter() - started_at
            batches.extend(source_batches)
            record_count, payload_bytes, datasets, formats = summarize_source_batches(source_batches)
            mdc.write_line(
                "economic_catalyst_source_fetch "
                f"source={source_name} status=ok batches={len(source_batches)} "
                f"records={record_count} payload_bytes={payload_bytes} "
                f"datasets={datasets} formats={formats} elapsed_sec={elapsed_sec:.2f}"
            )
        except Exception as exc:
            elapsed_sec = time.perf_counter() - started_at
            message = _source_failure_message(source_name, exc)
            failures.append(message)
            mdc.write_warning(
                "economic_catalyst_source_fetch "
                f"source={source_name} status=failed elapsed_sec={elapsed_sec:.2f} error={message}"
            )
    return batches, warnings, failures
