from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

try:  # pragma: no cover - exercised after the published contracts package adds intraday models.
    from asset_allocation_contracts.intraday import (  # type: ignore[attr-defined]
        IntradayEventSeverity,
        IntradayMarketSession,
        IntradayMonitorClaimRequest,
        IntradayMonitorClaimResponse,
        IntradayMonitorCompleteRequest,
        IntradayMonitorEvent,
        IntradayMonitorFailRequest,
        IntradayMonitorRunStatus,
        IntradayMonitorRunSummary,
        IntradayMonitorTriggerKind,
        IntradayOnDemandEnqueueSummary,
        IntradayRefreshDomain,
        IntradayRefreshBatchStatus,
        IntradayRefreshBatchSummary,
        IntradayRefreshClaimRequest,
        IntradayRefreshClaimResponse,
        IntradayRefreshCompleteRequest,
        IntradayRefreshFailRequest,
        IntradayRefreshRequest,
        IntradaySymbolMonitorStatus,
        IntradaySymbolStatus,
        IntradayWatchlistDetail,
    )
except Exception:  # pragma: no cover - default while jobs depends on a published contracts version without intraday.
    IntradayMarketSession = Literal["us_equities_regular"]
    IntradayRefreshDomain = Literal["market", "currency"]
    IntradayMonitorRunStatus = Literal["queued", "claimed", "completed", "failed"]
    IntradayRefreshBatchStatus = Literal["queued", "claimed", "completed", "failed"]
    IntradayMonitorTriggerKind = Literal["scheduled", "manual", "on_demand"]
    IntradayEventSeverity = Literal["info", "warning", "error"]
    IntradaySymbolMonitorStatus = Literal["idle", "observed", "refresh_queued", "refreshed", "failed"]

    def _normalize_symbol(value: object) -> str:
        symbol = str(value or "").strip().upper()
        if not symbol:
            raise ValueError("Symbol values must be non-empty.")
        if len(symbol) > 32:
            raise ValueError("Symbol values must be 32 characters or fewer.")
        return symbol

    def _normalize_symbols(values: object) -> list[str]:
        if values is None:
            return []
        if not isinstance(values, list):
            raise TypeError("symbols must be a list.")

        normalized: list[str] = []
        seen: set[str] = set()
        for raw in values:
            symbol = _normalize_symbol(raw)
            if symbol in seen:
                continue
            seen.add(symbol)
            normalized.append(symbol)
        return normalized

    def _normalize_refresh_domain(value: object) -> IntradayRefreshDomain:
        domain = str(value or "market").strip().lower()
        if domain == "market":
            return "market"
        if domain == "currency":
            return "currency"
        raise ValueError("Intraday refresh domain must be market or currency.")

    def _normalize_optional_refresh_domain(value: object) -> IntradayRefreshDomain | None:
        if value is None:
            return None
        if str(value).strip() == "":
            return None
        return _normalize_refresh_domain(value)

    def _normalize_refresh_domains(values: object) -> list[IntradayRefreshDomain]:
        if values is None:
            return ["market"]
        if not isinstance(values, list):
            raise TypeError("refreshDomains must be a list.")
        normalized: list[IntradayRefreshDomain] = []
        seen: set[IntradayRefreshDomain] = set()
        for raw in values:
            domain = _normalize_refresh_domain(raw)
            if domain in seen:
                continue
            seen.add(domain)
            normalized.append(domain)
        return normalized or ["market"]

    class IntradayWatchlistDetail(BaseModel):
        model_config = ConfigDict(extra="forbid")

        watchlistId: str = Field(min_length=1, max_length=64)
        name: str = Field(min_length=1, max_length=255)
        description: str | None = Field(default=None, max_length=2_000)
        enabled: bool = True
        symbolCount: int = Field(default=0, ge=0)
        pollIntervalMinutes: int = Field(default=5, ge=1, le=1_440)
        refreshCooldownMinutes: int = Field(default=15, ge=1, le=1_440)
        autoRefreshEnabled: bool = True
        refreshDomains: list[IntradayRefreshDomain] = Field(default_factory=lambda: ["market"])
        marketSession: IntradayMarketSession = "us_equities_regular"
        nextDueAt: datetime | None = None
        lastRunAt: datetime | None = None
        updatedAt: datetime | None = None
        symbols: list[str] = Field(default_factory=list)
        createdAt: datetime | None = None

        _normalize_symbols_field = field_validator("symbols", mode="before")(_normalize_symbols)
        _normalize_refresh_domains_field = field_validator("refreshDomains", mode="before")(_normalize_refresh_domains)

    class IntradaySymbolStatus(BaseModel):
        model_config = ConfigDict(extra="forbid")

        watchlistId: str | None = Field(default=None, min_length=1, max_length=64)
        domain: IntradayRefreshDomain = "market"
        symbol: str = Field(min_length=1, max_length=32)
        monitorStatus: IntradaySymbolMonitorStatus = "idle"
        lastSnapshotAt: datetime | None = None
        lastObservedPrice: float | None = None
        lastSuccessfulRefreshAt: datetime | None = None
        lastSuccessfulMarketRefreshAt: datetime | None = None
        lastRunId: str | None = Field(default=None, min_length=1, max_length=64)
        lastError: str | None = Field(default=None, max_length=2_000)
        updatedAt: datetime | None = None

        _normalize_domain_field = field_validator("domain", mode="before")(_normalize_refresh_domain)

        @field_validator("symbol", mode="before")
        @classmethod
        def _normalize_symbol_field(cls, value: object) -> str:
            return _normalize_symbol(value)

    class IntradayMonitorRunSummary(BaseModel):
        model_config = ConfigDict(extra="forbid")

        runId: str = Field(min_length=1, max_length=64)
        watchlistId: str = Field(min_length=1, max_length=64)
        watchlistName: str | None = Field(default=None, max_length=255)
        triggerKind: IntradayMonitorTriggerKind = "scheduled"
        status: IntradayMonitorRunStatus = "queued"
        forceRefresh: bool = False
        symbolCount: int = Field(default=0, ge=0)
        observedSymbolCount: int = Field(default=0, ge=0)
        eligibleRefreshCount: int = Field(default=0, ge=0)
        refreshBatchCount: int = Field(default=0, ge=0)
        executionName: str | None = Field(default=None, max_length=255)
        dueAt: datetime | None = None
        queuedAt: datetime | None = None
        claimedAt: datetime | None = None
        completedAt: datetime | None = None
        lastError: str | None = Field(default=None, max_length=2_000)

    class IntradayMonitorEvent(BaseModel):
        model_config = ConfigDict(extra="forbid")

        eventId: str | None = Field(default=None, min_length=1, max_length=64)
        runId: str | None = Field(default=None, min_length=1, max_length=64)
        watchlistId: str | None = Field(default=None, min_length=1, max_length=64)
        symbol: str | None = Field(default=None, min_length=1, max_length=32)
        eventType: str = Field(min_length=1, max_length=64)
        severity: IntradayEventSeverity = "info"
        message: str = Field(min_length=1, max_length=1_000)
        details: dict[str, Any] = Field(default_factory=dict)
        createdAt: datetime | None = None

        @field_validator("symbol", mode="before")
        @classmethod
        def _normalize_optional_symbol_field(cls, value: object) -> str | None:
            if value is None:
                return None
            return _normalize_symbol(value)

    class IntradayMonitorClaimRequest(BaseModel):
        model_config = ConfigDict(extra="forbid")

        executionName: str | None = Field(default=None, max_length=255)

    class IntradayMonitorClaimResponse(BaseModel):
        model_config = ConfigDict(extra="forbid")

        run: IntradayMonitorRunSummary | None = None
        watchlist: IntradayWatchlistDetail | None = None
        currentSymbolStatuses: list[IntradaySymbolStatus] = Field(default_factory=list)
        claimToken: str | None = Field(default=None, min_length=1, max_length=128)

    class IntradayRefreshRequest(BaseModel):
        model_config = ConfigDict(extra="forbid")

        domain: IntradayRefreshDomain = "market"
        symbols: list[str] = Field(min_length=1)

        _normalize_domain_field = field_validator("domain", mode="before")(_normalize_refresh_domain)
        _normalize_symbols_field = field_validator("symbols", mode="before")(_normalize_symbols)

    class IntradayMonitorCompleteRequest(BaseModel):
        model_config = ConfigDict(extra="forbid")

        claimToken: str = Field(min_length=1, max_length=128)
        symbolStatuses: list[IntradaySymbolStatus] = Field(default_factory=list)
        events: list[IntradayMonitorEvent] = Field(default_factory=list)
        refreshRequests: list[IntradayRefreshRequest] = Field(default_factory=list)
        refreshSymbols: list[str] = Field(default_factory=list)

        _normalize_refresh_symbols = field_validator("refreshSymbols", mode="before")(_normalize_symbols)

        @model_validator(mode="after")
        def _sync_legacy_refresh_symbols_alias(self) -> "IntradayMonitorCompleteRequest":
            market_symbols: list[str] = []
            has_market_request = False
            for request in self.refreshRequests:
                if request.domain == "market":
                    has_market_request = True
                    market_symbols.extend(request.symbols)
            if self.refreshSymbols:
                market_symbols.extend(self.refreshSymbols)
                if not has_market_request:
                    self.refreshRequests.insert(
                        0,
                        IntradayRefreshRequest(domain="market", symbols=self.refreshSymbols),
                    )
            self.refreshSymbols = _normalize_symbols(market_symbols)
            return self

    class IntradayMonitorFailRequest(BaseModel):
        model_config = ConfigDict(extra="forbid")

        claimToken: str = Field(min_length=1, max_length=128)
        error: str = Field(min_length=1, max_length=2_000)

    class IntradayRefreshBatchSummary(BaseModel):
        model_config = ConfigDict(extra="forbid")

        batchId: str = Field(min_length=1, max_length=64)
        runId: str = Field(min_length=1, max_length=64)
        watchlistId: str = Field(min_length=1, max_length=64)
        watchlistName: str | None = Field(default=None, max_length=255)
        domain: IntradayRefreshDomain = "market"
        bucketLetter: str = Field(min_length=1, max_length=1)
        status: IntradayRefreshBatchStatus = "queued"
        symbols: list[str] = Field(default_factory=list)
        symbolCount: int = Field(default=0, ge=0)
        executionName: str | None = Field(default=None, max_length=255)
        claimedAt: datetime | None = None
        completedAt: datetime | None = None
        createdAt: datetime | None = None
        updatedAt: datetime | None = None
        lastError: str | None = Field(default=None, max_length=2_000)

        _normalize_symbols_field = field_validator("symbols", mode="before")(_normalize_symbols)
        _normalize_domain_field = field_validator("domain", mode="before")(_normalize_refresh_domain)

    class IntradayRefreshClaimRequest(BaseModel):
        model_config = ConfigDict(extra="forbid")

        executionName: str | None = Field(default=None, max_length=255)
        domain: IntradayRefreshDomain | None = None

        _normalize_domain_field = field_validator("domain", mode="before")(_normalize_optional_refresh_domain)

    class IntradayRefreshClaimResponse(BaseModel):
        model_config = ConfigDict(extra="forbid")

        batch: IntradayRefreshBatchSummary | None = None
        claimToken: str | None = Field(default=None, min_length=1, max_length=128)

    class IntradayRefreshCompleteRequest(BaseModel):
        model_config = ConfigDict(extra="forbid")

        claimToken: str = Field(min_length=1, max_length=128)

    class IntradayRefreshFailRequest(BaseModel):
        model_config = ConfigDict(extra="forbid")

        claimToken: str = Field(min_length=1, max_length=128)
        error: str = Field(min_length=1, max_length=2_000)

    class IntradayOnDemandEnqueueSummary(BaseModel):
        model_config = ConfigDict(extra="forbid")

        enabledSymbolCount: int = Field(default=0, ge=0)
        enqueuedSymbolCount: int = Field(default=0, ge=0)
        skippedSymbolCount: int = Field(default=0, ge=0)
        batchCount: int = Field(default=0, ge=0)
        queuedSymbols: list[str] = Field(default_factory=list)
        skippedSymbols: list[str] = Field(default_factory=list)

        _normalize_queued_symbols = field_validator("queuedSymbols", mode="before")(_normalize_symbols)
        _normalize_skipped_symbols = field_validator("skippedSymbols", mode="before")(_normalize_symbols)


__all__ = [
    "IntradayEventSeverity",
    "IntradayMarketSession",
    "IntradayMonitorClaimRequest",
    "IntradayMonitorClaimResponse",
    "IntradayMonitorCompleteRequest",
    "IntradayMonitorEvent",
    "IntradayMonitorFailRequest",
    "IntradayMonitorRunStatus",
    "IntradayMonitorRunSummary",
    "IntradayMonitorTriggerKind",
    "IntradayOnDemandEnqueueSummary",
    "IntradayRefreshDomain",
    "IntradayRefreshBatchStatus",
    "IntradayRefreshBatchSummary",
    "IntradayRefreshClaimRequest",
    "IntradayRefreshClaimResponse",
    "IntradayRefreshCompleteRequest",
    "IntradayRefreshFailRequest",
    "IntradayRefreshRequest",
    "IntradaySymbolMonitorStatus",
    "IntradaySymbolStatus",
    "IntradayWatchlistDetail",
]
