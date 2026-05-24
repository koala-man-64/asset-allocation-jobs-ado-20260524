from __future__ import annotations

from io import BytesIO
from datetime import datetime, timezone

import pandas as pd
import pytest

from tasks.economic_catalyst_data import constants
from tasks.economic_catalyst_data import transform


def _frame(records: list[dict[str, object]], columns: tuple[str, ...]) -> pd.DataFrame:
    frame = pd.DataFrame(records)
    for column in columns:
        if column not in frame.columns:
            frame[column] = pd.NA
    return frame.loc[:, list(columns)].copy()


def test_dedupe_source_frames_normalizes_internal_datetime_columns() -> None:
    source_events, source_headlines, quarantine = transform.dedupe_source_frames(
        existing_source_events=_frame([], constants.INTERNAL_SOURCE_EVENT_COLUMNS),
        existing_source_headlines=_frame([], constants.INTERNAL_SOURCE_HEADLINE_COLUMNS),
        existing_quarantine=_frame([], constants.QUARANTINE_COLUMNS),
        new_source_events=_frame(
            [
                {
                    "source_record_id": "event-1",
                    "source_name": "fred_releases",
                    "dataset_name": "release_dates",
                    "effective_at": "2026-05-20T22:02:07Z",
                    "published_at": datetime(2026, 5, 20, 22, 0, tzinfo=timezone.utc),
                    "source_updated_at": "2026-05-20T22:01:00+00:00",
                    "ingested_at": "2026-05-20T22:03:00Z",
                }
            ],
            constants.INTERNAL_SOURCE_EVENT_COLUMNS,
        ),
        new_source_headlines=_frame(
            [
                {
                    "source_record_id": "headline-1",
                    "source_name": "massive_news",
                    "dataset_name": "benzinga_news",
                    "published_at": "2026-05-20T22:04:00Z",
                    "source_updated_at": "2026-05-20T22:05:00Z",
                    "ingested_at": "2026-05-20T22:06:00Z",
                }
            ],
            constants.INTERNAL_SOURCE_HEADLINE_COLUMNS,
        ),
        new_quarantine=_frame(
            [
                {
                    "source_name": "fred_releases",
                    "dataset_name": "release_dates",
                    "record_kind": "event",
                    "raw_identifier": "bad-1",
                    "reason": "invalid",
                    "observed_at": "2026-05-20T22:07:00Z",
                    "source_updated_at": "2026-05-20T22:08:00Z",
                }
            ],
            constants.QUARANTINE_COLUMNS,
        ),
    )

    assert isinstance(source_events["effective_at"].dtype, pd.DatetimeTZDtype)
    assert isinstance(source_events["published_at"].dtype, pd.DatetimeTZDtype)
    assert isinstance(source_headlines["published_at"].dtype, pd.DatetimeTZDtype)
    assert isinstance(quarantine["observed_at"].dtype, pd.DatetimeTZDtype)

    output = BytesIO()
    source_events.to_parquet(output, index=False)
    assert output.getvalue()


def test_canonicalize_source_state_fuses_event_sources_and_builds_versions_mentions() -> None:
    official_row = transform._build_source_event_record(
        source_name="bls_release_calendar",
        dataset_name="release_calendar",
        source_event_key="cpi:2026-03",
        event_name="Consumer Price Index",
        effective_at=datetime(2026, 4, 10, 12, 30, tzinfo=timezone.utc),
        published_at=datetime(2026, 3, 15, 12, 0, tzinfo=timezone.utc),
        source_updated_at=datetime(2026, 3, 15, 12, 0, tzinfo=timezone.utc),
        ingested_at=datetime(2026, 3, 15, 12, 0, tzinfo=timezone.utc),
        period_label="2026-03",
        time_precision="exact",
        schedule_status="scheduled",
        summary="Official BLS release calendar.",
        source_url="https://example.com/bls",
    )
    vendor_row = transform._build_source_event_record(
        source_name="nasdaq_tables",
        dataset_name="macro_table",
        source_event_key="cpi:2026-03",
        event_name="Consumer Price Index",
        effective_at=datetime(2026, 4, 10, 12, 30, tzinfo=timezone.utc),
        published_at=datetime(2026, 4, 10, 12, 30, tzinfo=timezone.utc),
        source_updated_at=datetime(2026, 4, 10, 12, 31, tzinfo=timezone.utc),
        ingested_at=datetime(2026, 4, 10, 12, 31, tzinfo=timezone.utc),
        period_label="2026-03",
        country="US",
        region="North America",
        currency="USD",
        actual_numeric=3.1,
        consensus_numeric=2.9,
        previous_numeric=2.8,
        revised_previous_numeric=2.85,
        unit="%",
        time_precision="exact",
        schedule_status="released",
        summary="Structured vendor overlay.",
        source_url="https://example.com/nasdaq",
    )

    canonical = transform.canonicalize_source_state(
        source_events=_frame([official_row, vendor_row], constants.INTERNAL_SOURCE_EVENT_COLUMNS),
        source_headlines=_frame([], constants.INTERNAL_SOURCE_HEADLINE_COLUMNS),
        existing_quarantine=_frame([], constants.QUARANTINE_COLUMNS),
    )

    events = canonical["events"]
    versions = canonical["event_versions"]
    mentions = canonical["mentions"]

    assert len(events) == 1
    row = events.iloc[0]
    assert row["source_name"] == "bls_release_calendar"
    assert row["official_source_name"] == "bls_release_calendar"
    assert row["actual_numeric"] == 3.1
    assert row["consensus_numeric"] == 2.9
    assert row["surprise_abs"] == pytest.approx(0.2)
    assert row["schedule_status"] == "released"
    assert len(versions) == 2
    assert versions["version_kind"].tolist() == ["schedule", "release"]
    assert set(mentions["entity_type"]) >= {"country", "region", "currency", "indicator", "factor"}


def test_canonicalize_source_state_tracks_headline_edits_and_entity_daily_rollup() -> None:
    headline_v1 = transform._build_source_headline_record(
        source_name="massive_news",
        dataset_name="benzinga_news",
        source_item_id="headline-1",
        headline="Fed signals inflation focus",
        summary="Initial summary",
        url="https://example.com/news/1",
        author="Desk",
        published_at=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
        source_updated_at=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
        ingested_at=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
        country="US",
        region="North America",
        event_group="CentralBankPolicy",
        importance_tier="high",
        relevance_tier="high",
        tickers=["SPY"],
        tags=["macro", "policy"],
    )
    headline_v2 = transform._build_source_headline_record(
        source_name="massive_news",
        dataset_name="benzinga_news",
        source_item_id="headline-1",
        headline="Fed signals inflation focus",
        summary="Updated summary after release",
        url="https://example.com/news/1",
        author="Desk",
        published_at=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
        source_updated_at=datetime(2026, 4, 18, 12, 5, tzinfo=timezone.utc),
        ingested_at=datetime(2026, 4, 18, 12, 5, tzinfo=timezone.utc),
        country="US",
        region="North America",
        event_group="CentralBankPolicy",
        importance_tier="high",
        relevance_tier="high",
        tickers=["SPY"],
        tags=["macro", "policy"],
    )

    canonical = transform.canonicalize_source_state(
        source_events=_frame([], constants.INTERNAL_SOURCE_EVENT_COLUMNS),
        source_headlines=_frame([headline_v1, headline_v2], constants.INTERNAL_SOURCE_HEADLINE_COLUMNS),
        existing_quarantine=_frame([], constants.QUARANTINE_COLUMNS),
    )
    headlines = canonical["headlines"]
    headline_versions = canonical["headline_versions"]
    mentions = canonical["mentions"]
    entity_daily = transform.build_entity_daily(events=canonical["events"], headlines=headlines, mentions=mentions)

    assert len(headlines) == 1
    assert headlines.iloc[0]["summary"] == "Updated summary after release"
    assert headline_versions["version_kind"].tolist() == ["publish", "edit"]
    assert ("symbol" in set(mentions["entity_type"])) is True
    symbol_bucket = entity_daily.loc[
        (entity_daily["entity_type"] == "symbol") & (entity_daily["entity_key"] == "SPY")
    ].iloc[0]
    assert symbol_bucket["headline_count"] == 1
    assert symbol_bucket["event_count"] == 0


def test_build_entity_daily_treats_nat_effective_at_as_missing() -> None:
    anchor = datetime(2026, 4, 19, 9, 0, tzinfo=timezone.utc)
    published_at = datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc)
    events = _frame(
        [
            {
                "event_id": "event-1",
                "event_key": "event-1",
                "event_group": "Inflation",
                "schedule_status": "released",
                "is_high_impact": True,
                "effective_at": pd.NaT,
                "published_at": published_at,
            }
        ],
        constants.EVENT_COLUMNS,
    )
    mentions = _frame(
        [
            {
                "item_kind": "event",
                "item_id": "event-1",
                "entity_type": "symbol",
                "entity_key": "SPY",
            }
        ],
        constants.MENTION_COLUMNS,
    )

    entity_daily = transform.build_entity_daily(
        events=events,
        headlines=_frame([], constants.HEADLINE_COLUMNS),
        mentions=mentions,
        as_of=anchor,
    )

    symbol_bucket = entity_daily.loc[
        (entity_daily["entity_type"] == "symbol") & (entity_daily["entity_key"] == "SPY")
    ].iloc[0]
    assert symbol_bucket["as_of_date"] == anchor.date()
    assert symbol_bucket["event_count"] == 1
    assert symbol_bucket["last_published_at"] == published_at
    assert pd.isna(symbol_bucket["last_effective_at"])


def test_parse_macro_observation_batches_normalizes_fred_values_and_quarantines_missing() -> None:
    observations, quarantine = transform.parse_macro_observation_batches(
        [
            {
                "source_name": "fred_macro_observations",
                "dataset_name": "DGS2",
                "fetched_at": "2026-05-17T07:00:00Z",
                "content_hash": "bronze-hash-1",
                "__source_blob_name": "economic-catalyst/runs/run-1/raw/fred_macro_observations/rate_2y_observations.json",
                "silver_run_id": "silver-run-1",
                "payload": {
                    "observations": [
                        {
                            "realtime_start": "2026-05-15",
                            "realtime_end": "2026-05-15",
                            "date": "2026-05-15",
                            "value": "4.12",
                        },
                        {
                            "realtime_start": "2026-05-16",
                            "realtime_end": "2026-05-16",
                            "date": "2026-05-16",
                            "value": ".",
                        },
                    ]
                },
            }
        ]
    )

    assert len(observations) == 1
    row = observations.iloc[0]
    assert row["as_of_date"] == datetime(2026, 5, 15).date()
    assert row["series_id"] == "DGS2"
    assert row["field_name"] == "rate_2y"
    assert row["value"] == pytest.approx(4.12)
    assert row["source_name"] == "fred_macro_observations"
    assert row["source_blob_name"] == "economic-catalyst/runs/run-1/raw/fred_macro_observations/rate_2y_observations.json"
    assert row["bronze_content_hash"] == "bronze-hash-1"
    assert row["bronze_run_id"] == "run-1"
    assert row["silver_run_id"] == "silver-run-1"
    assert len(quarantine) == 1
    assert quarantine.iloc[0]["reason"] == "invalid_observation_value_or_date"


def test_parse_macro_observation_batches_normalizes_alpha_vantage_indicators() -> None:
    observations, quarantine = transform.parse_macro_observation_batches(
        [
            {
                "source_name": constants.ALPHA_VANTAGE_INDICATOR_SOURCE,
                "dataset_name": "cpi_monthly",
                "fetched_at": "2026-05-17T07:00:00Z",
                "content_hash": "bronze-hash-av",
                "__source_blob_name": "economic-catalyst/runs/run-1/raw/alpha_vantage_indicators/cpi_monthly.json",
                "silver_run_id": "silver-run-1",
                "metadata": {
                    "function": "CPI",
                    "parameters": {"interval": "monthly"},
                    "target_field": "cpi",
                },
                "payload": {
                    "function": "CPI",
                    "parameters": {"interval": "monthly"},
                    "target_field": "cpi",
                    "data": [
                        {"date": "2026-05-01", "value": "318.2"},
                        {"date": "2026-06-01", "value": "."},
                    ],
                },
            }
        ]
    )

    assert len(observations) == 1
    row = observations.iloc[0]
    assert row["as_of_date"] == datetime(2026, 5, 1).date()
    assert row["series_id"] == "CPI:interval=monthly"
    assert row["field_name"] == "cpi"
    assert row["value"] == pytest.approx(318.2)
    assert row["source_name"] == constants.ALPHA_VANTAGE_INDICATOR_SOURCE
    assert row["source_blob_name"] == "economic-catalyst/runs/run-1/raw/alpha_vantage_indicators/cpi_monthly.json"
    assert row["bronze_content_hash"] == "bronze-hash-av"
    assert row["bronze_run_id"] == "run-1"
    assert row["silver_run_id"] == "silver-run-1"
    assert len(quarantine) == 1
    assert quarantine.iloc[0]["source_name"] == constants.ALPHA_VANTAGE_INDICATOR_SOURCE
    assert quarantine.iloc[0]["reason"] == "invalid_observation_value_or_date"


def test_dedupe_macro_observations_preserves_realtime_vintages_and_compacts_exact_duplicates() -> None:
    columns = transform._macro_observation_columns()
    existing = _frame(
        [
            {
                "as_of_date": "2026-05-15",
                "series_id": "DGS10",
                "field_name": "rate_10y",
                "value": 4.3,
                "realtime_end": "2026-05-15",
                "source_updated_at": "2026-05-15T12:00:00Z",
                "ingested_at": "2026-05-15T12:01:00Z",
                "source_hash": "old",
                "raw_identifier": "old",
                "source_name": "fred_macro_observations",
            }
        ],
        columns,
    )
    new = _frame(
        [
            {
                "as_of_date": "2026-05-15",
                "series_id": "DGS10",
                "field_name": "rate_10y",
                "value": 4.35,
                "realtime_end": "2026-05-16",
                "source_updated_at": "2026-05-16T12:00:00Z",
                "ingested_at": "2026-05-16T12:01:00Z",
                "source_hash": "new",
                "raw_identifier": "new",
                "source_name": "fred_macro_observations",
                "silver_run_id": "silver-run-1",
            },
            {
                "as_of_date": "2026-05-15",
                "series_id": "DGS10",
                "field_name": "rate_10y",
                "value": 4.35,
                "realtime_end": "2026-05-16",
                "source_updated_at": "2026-05-16T13:00:00Z",
                "ingested_at": "2026-05-16T13:01:00Z",
                "source_hash": "newer",
                "raw_identifier": "newer",
                "source_name": "fred_macro_observations",
                "silver_run_id": "silver-run-1",
            }
        ],
        columns,
    )

    deduped, quarantine = transform.dedupe_macro_observations_with_quarantine(
        existing_macro_observations=existing,
        new_macro_observations=new,
    )

    assert len(deduped) == 2
    assert deduped["source_hash"].tolist() == ["old", "newer"]
    assert deduped.iloc[1]["value"] == pytest.approx(4.35)
    assert quarantine.empty


def test_dedupe_macro_observations_quarantines_conflicting_duplicate_keys() -> None:
    columns = transform._macro_observation_columns()
    conflicting = _frame(
        [
            {
                "as_of_date": "2026-05-15",
                "series_id": "DGS10",
                "field_name": "rate_10y",
                "value": 4.35,
                "realtime_end": "2026-05-16",
                "source_updated_at": "2026-05-16T12:00:00Z",
                "ingested_at": "2026-05-16T12:01:00Z",
                "source_hash": "new",
                "raw_identifier": "new",
                "source_name": "fred_macro_observations",
                "silver_run_id": "silver-run-1",
            },
            {
                "as_of_date": "2026-05-15",
                "series_id": "DGS10",
                "field_name": "rate_10y",
                "value": 4.36,
                "realtime_end": "2026-05-16",
                "source_updated_at": "2026-05-16T13:00:00Z",
                "ingested_at": "2026-05-16T13:01:00Z",
                "source_hash": "newer",
                "raw_identifier": "newer",
                "source_name": "fred_macro_observations",
                "silver_run_id": "silver-run-1",
            },
        ],
        columns,
    )

    deduped, quarantine = transform.dedupe_macro_observations_with_quarantine(
        existing_macro_observations=pd.DataFrame(columns=list(columns)),
        new_macro_observations=conflicting,
    )

    assert deduped.empty
    assert len(quarantine) == 2
    assert set(quarantine["reason"]) == {"conflicting_duplicate_macro_observation"}
