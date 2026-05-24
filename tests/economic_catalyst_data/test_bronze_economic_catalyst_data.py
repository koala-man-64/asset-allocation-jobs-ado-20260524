from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from tasks.economic_catalyst_data import constants
from tasks.economic_catalyst_data import bronze_economic_catalyst_data as bronze
from tasks.economic_catalyst_data.config import EconomicCatalystConfig, NasdaqTableConfig
from tasks.economic_catalyst_data.sources import RawSourceBatch

_selected_sources = bronze._selected_sources


def _config(**overrides: object) -> EconomicCatalystConfig:
    base = {
        "bronze_container": "bronze",
        "silver_container": "silver",
        "gold_container": "gold",
        "structured_lookback_days": 90,
        "headline_lookback_days": 14,
        "future_schedule_days": 180,
        "general_poll_minutes": 15,
        "job_mode": "incremental",
        "backfill_start_at": None,
        "backfill_end_at": None,
        "backfill_window_days": 31,
        "enabled_sources": (),
        "disabled_sources": (),
        "source_cadence_minutes": dict(constants.DEFAULT_SOURCE_CADENCE_MINUTES),
        "disable_dedupe": False,
        "disable_cadence": False,
        "fred_api_key": "fred",
        "alpha_vantage_api_key": "av",
        "alpha_vantage_circuit_failure_threshold": 3,
        "alpha_vantage_circuit_open_seconds": 300.0,
        "massive_api_key": "massive",
        "alpaca_key_id": "alpaca-key",
        "alpaca_secret_key": "alpaca-secret",
        "nasdaq_api_key": "nasdaq",
        "alpha_vantage_news_topics": "economy_macro",
        "alpha_vantage_indicators": constants.DEFAULT_ALPHA_VANTAGE_ECONOMIC_INDICATORS,
        "fomc_schedule_urls": ("https://example.com/fomc",),
        "bls_ics_url": "https://example.com/bls.ics",
        "bea_schedule_url": "https://example.com/bea",
        "ecb_calendar_url": "https://example.com/ecb",
        "boe_calendar_url": "https://example.com/boe",
        "boj_schedule_url": "https://example.com/boj",
        "treasury_auctions_url": "https://example.com/treasury.xml",
        "nasdaq_table_configs": (NasdaqTableConfig(table="DB/TEST", dataset_name="macro_table"),),
        "massive_base_url": "https://api.massive.com",
        "alpaca_news_base_url": "https://data.alpaca.markets/v1beta1",
        "http_timeout_seconds": 30.0,
    }
    base.update(overrides)
    return EconomicCatalystConfig(**base)


def test_selected_sources_uses_general_poll_on_full_cycle() -> None:
    config = _config(disable_cadence=True)

    poll_mode, selected, decisions = _selected_sources(
        config,
        now=datetime(2026, 4, 18, 12, 30, tzinfo=timezone.utc),
    )

    assert poll_mode == "general"
    assert selected == config.configured_sources()
    assert set(decisions) == set(selected)


def test_selected_sources_limits_hot_window_runs_to_fast_sources() -> None:
    poll_mode, selected, _decisions = _selected_sources(
        _config(disable_cadence=True),
        now=datetime(2026, 4, 18, 12, 31, tzinfo=timezone.utc),
    )

    assert poll_mode == "hot_window"
    assert selected == (
        "fred_releases",
        "nasdaq_tables",
        "alpha_vantage_indicators",
        "massive_news",
        "alpaca_news",
        "alpha_vantage_news",
    )


def test_selected_sources_uses_all_sources_in_historical_backfill_mode() -> None:
    config = _config(job_mode="historical_backfill")

    poll_mode, selected, _decisions = _selected_sources(
        config,
        now=datetime(2026, 4, 18, 12, 31, tzinfo=timezone.utc),
    )

    assert poll_mode == "historical_backfill"
    assert selected == config.configured_sources()


def test_selected_sources_uses_source_specific_cadence_slots() -> None:
    config = _config()

    poll_mode, selected, decisions = _selected_sources(
        config,
        now=datetime(2026, 4, 18, 12, 30, tzinfo=timezone.utc),
        prior_state={},
    )

    assert poll_mode == "cadence_due"
    assert "fred_releases" in selected
    assert "fred_macro_observations" in selected
    assert "bls_release_calendar" in selected
    assert "massive_news" in selected
    assert decisions["fred_releases"]["due"] is True
    assert decisions["fred_releases"]["reason"] == "bootstrap_required"
    assert decisions["fred_macro_observations"]["reason"] == "bootstrap_required"
    assert decisions["massive_news"]["reason"] == "bootstrap_slot"


def test_selected_sources_uses_prior_state_elapsed_cadence() -> None:
    config = _config()
    now = datetime(2026, 4, 18, 12, 30, tzinfo=timezone.utc)

    poll_mode, selected, decisions = _selected_sources(
        config,
        now=now,
        prior_state={
            ("bls_release_calendar", "release_calendar"): {
                "lastFetchedAt": "2026-04-17T12:29:00Z",
            },
            ("fred_releases", "release_dates"): {
                "lastFetchedAt": "2026-04-18T12:00:00Z",
            },
        },
    )

    assert poll_mode == "cadence_due"
    assert "bls_release_calendar" in selected
    assert "fred_releases" not in selected
    assert decisions["bls_release_calendar"]["reason"] == "elapsed"
    assert decisions["fred_releases"]["reason"] == "not_due"


def test_selected_sources_skips_when_no_sources_are_due() -> None:
    config = _config()

    poll_mode, selected, decisions = _selected_sources(
        config,
        now=datetime(2026, 4, 18, 12, 1, tzinfo=timezone.utc),
        prior_state={
            (source_name, "dataset"): {
                "lastFetchedAt": "2026-04-18T12:00:00Z",
                "lastSuccessAt": "2026-04-18T12:00:00Z",
                "lastAttemptedAt": "2026-04-18T12:00:00Z",
            }
            for source_name in config.configured_sources()
        },
    )

    assert poll_mode == "cadence_skip"
    assert selected == ()
    assert all(not decision["due"] for decision in decisions.values())


def test_selected_sources_keeps_required_source_due_until_first_success() -> None:
    config = _config()

    poll_mode, selected, decisions = _selected_sources(
        config,
        now=datetime(2026, 4, 18, 12, 1, tzinfo=timezone.utc),
        prior_state={
            ("fred_macro_observations", "__source__"): {
                "lastAttemptedAt": "2026-04-18T12:00:00Z",
                "lastSuccessAt": "",
            }
        },
    )

    assert poll_mode == "cadence_due"
    assert "fred_macro_observations" in selected
    assert decisions["fred_macro_observations"]["due"] is True
    assert decisions["fred_macro_observations"]["reason"] == "bootstrap_required"


def test_selected_sources_back_off_recent_retryable_attempts_after_stale_success() -> None:
    config = _config(enabled_sources=("fred_releases",))

    poll_mode, selected, decisions = _selected_sources(
        config,
        now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
        prior_state={
            ("fred_releases", "release_dates"): {
                "lastFetchedAt": "2026-04-10T12:00:00Z",
                "lastSuccessAt": "2026-04-10T12:00:00Z",
            },
            ("fred_releases", "__source__"): {
                "lastSuccessAt": "2026-04-10T12:00:00Z",
                "lastAttemptedAt": "2026-04-18T11:30:00Z",
                "lastFailure": "fred_releases: ReadTimeout: upstream timeout",
            },
        },
    )

    assert poll_mode == "cadence_skip"
    assert selected == ()
    assert decisions["fred_releases"]["due"] is False
    assert decisions["fred_releases"]["reason"] == "retry_backoff"
    assert decisions["fred_releases"]["attemptElapsedMinutes"] == 30


def test_source_failure_decision_warns_for_optional_outage_when_source_succeeds() -> None:
    should_fail, reason, failed, succeeded = bronze._source_failure_decision(
        config=_config(),
        now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
        selected_sources=("fred_releases", "massive_news", "nasdaq_tables"),
        failures=["nasdaq_tables: RuntimeError: entitlement denied"],
    )

    assert should_fail is False
    assert reason == "partial_source_outage"
    assert failed == {"nasdaq_tables"}
    assert succeeded == {"fred_releases", "massive_news"}


def test_source_failure_decision_fails_when_required_sources_all_fail() -> None:
    should_fail, reason, failed, succeeded = bronze._source_failure_decision(
        config=_config(),
        now=datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc),
        selected_sources=("fred_releases", "bls_release_calendar", "massive_news"),
        failures=[
            "fred_releases: RuntimeError: outage",
            "bls_release_calendar: RuntimeError: outage",
        ],
    )

    assert should_fail is True
    assert reason == "all_required_sources_failed"
    assert failed == {"fred_releases", "bls_release_calendar"}
    assert succeeded == {"massive_news"}


def test_source_failure_decision_tolerates_retryable_official_outage_with_fresh_prior_state() -> None:
    now = datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc)
    should_fail, reason, failed, succeeded = bronze._source_failure_decision(
        config=_config(),
        now=now,
        prior_state={
            ("fred_releases", "release_dates"): {
                "lastFetchedAt": "2026-04-18T03:30:00Z",
            }
        },
        selected_sources=("fred_releases",),
        failures=["fred_releases: ReadTimeout: upstream timeout"],
    )

    assert should_fail is False
    assert reason == "retryable_selected_sources_with_stale_grace"
    assert failed == {"fred_releases"}
    assert succeeded == set()


def test_source_failure_decision_tolerates_retryable_fred_release_outage_with_extended_stale_grace() -> None:
    now = datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc)
    should_fail, reason, failed, succeeded = bronze._source_failure_decision(
        config=_config(),
        now=now,
        prior_state={
            ("fred_releases", "release_dates"): {
                "lastFetchedAt": "2026-04-13T12:00:00Z",
            }
        },
        selected_sources=("fred_releases",),
        failures=["fred_releases: ReadTimeout: upstream timeout"],
    )

    assert should_fail is False
    assert reason == "retryable_selected_sources_with_stale_grace"
    assert failed == {"fred_releases"}
    assert succeeded == set()


def test_source_failure_decision_fails_when_retryable_official_outage_is_stale() -> None:
    now = datetime(2026, 4, 18, 12, 0, tzinfo=timezone.utc)
    should_fail, reason, failed, succeeded = bronze._source_failure_decision(
        config=_config(),
        now=now,
        prior_state={
            ("fred_releases", "release_dates"): {
                "lastFetchedAt": "2026-04-10T10:00:00Z",
            }
        },
        selected_sources=("fred_releases",),
        failures=["fred_releases: ReadTimeout: upstream timeout"],
    )

    assert should_fail is True
    assert reason == "all_selected_sources_failed"
    assert failed == {"fred_releases"}
    assert succeeded == set()


def test_persist_source_batches_skips_unchanged_payloads(monkeypatch) -> None:
    batch = RawSourceBatch(
        source_name="fred_releases",
        dataset_name="release_dates",
        fetched_at="2026-04-18T12:00:00Z",
        request_url="https://api.example.test/releases",
        payload_format="json",
        payload={"release_dates": [{"date": "2026-04-18", "name": "CPI"}]},
        metadata={},
    )
    saved_paths: list[str] = []
    prior_path = "economic-catalyst/runs/previous/raw/fred_releases/release_dates.json"

    monkeypatch.setattr(
        bronze.mdc,
        "save_json_content",
        lambda _payload, path, *, client=None: saved_paths.append(str(path)),
    )

    paths, entries, next_state, changed_count, skipped_count = bronze._persist_source_batches(
        client=object(),
        run_id="run-2",
        batches=[batch],
        prior_state={
            ("fred_releases", "release_dates"): {
                "contentHash": batch.content_hash,
                "canonicalPath": prior_path,
                "lastFetchedAt": "2026-04-18T11:00:00Z",
            }
        },
        disable_dedupe=False,
    )

    assert paths == []
    assert saved_paths == []
    assert changed_count == 0
    assert skipped_count == 1
    assert entries == [
        {
            "source": "fred_releases",
            "dataset": "release_dates",
            "contentHash": batch.content_hash,
            "changed": False,
            "canonicalPath": prior_path,
        }
    ]
    assert next_state[("fred_releases", "release_dates")]["lastFetchedAt"] == "2026-04-18T12:00:00Z"


def test_persist_source_batches_writes_changed_payloads(monkeypatch) -> None:
    batch = RawSourceBatch(
        source_name="fred_releases",
        dataset_name="release_dates",
        fetched_at="2026-04-18T12:00:00Z",
        request_url="https://api.example.test/releases",
        payload_format="json",
        payload={"release_dates": [{"date": "2026-04-18", "name": "CPI"}]},
        metadata={},
    )
    saved_paths: list[str] = []

    monkeypatch.setattr(
        bronze.mdc,
        "save_json_content",
        lambda _payload, path, *, client=None: saved_paths.append(str(path)),
    )

    paths, entries, next_state, changed_count, skipped_count = bronze._persist_source_batches(
        client=object(),
        run_id="run-2",
        batches=[batch],
        prior_state={},
        disable_dedupe=False,
    )

    assert paths == ["economic-catalyst/runs/run-2/raw/fred_releases/release_dates.json"]
    assert saved_paths == paths
    assert changed_count == 1
    assert skipped_count == 0
    assert entries[0]["changed"] is True
    assert next_state[("fred_releases", "release_dates")]["canonicalPath"] == paths[0]


def test_main_downgrades_optional_source_failure_and_saves_success(monkeypatch) -> None:
    config = _config(disable_cadence=True)
    batch = RawSourceBatch(
        source_name="massive_news",
        dataset_name="benzinga_news",
        fetched_at="2026-04-18T12:00:00Z",
        request_url="https://api.massive.com/benzinga/v2/news",
        payload_format="json",
        payload={"results": []},
        metadata={},
    )
    manifest_payloads: list[dict[str, object]] = []
    saved_success: list[dict[str, object]] = []
    candidate_feed_records: list[dict[str, object]] = []
    logs: list[str] = []
    warnings: list[str] = []

    monkeypatch.delenv("POSTGRES_DSN", raising=False)
    monkeypatch.setattr(bronze.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(bronze.mdc, "get_storage_client", lambda _container: object())
    monkeypatch.setattr(bronze.mdc, "write_error", lambda _message: None)
    monkeypatch.setattr(bronze.mdc, "write_warning", lambda message: warnings.append(str(message)))
    monkeypatch.setattr(bronze.mdc, "write_line", lambda message: logs.append(str(message)))
    monkeypatch.setattr(bronze.EconomicCatalystConfig, "from_env", staticmethod(lambda: config))
    monkeypatch.setattr(bronze, "_load_prior_source_state", lambda **_kwargs: {})
    monkeypatch.setattr(
        bronze,
        "fetch_requested_sources",
        lambda *_args, **_kwargs: ([batch], [], ["nasdaq_tables: RuntimeError: entitlement denied"]),
    )
    monkeypatch.setattr(
        bronze,
        "_persist_source_batches",
        lambda **_kwargs: (
            ["economic-catalyst/raw.json"],
            [
                {
                    "source": "massive_news",
                    "dataset": "benzinga_news",
                    "contentHash": batch.content_hash,
                    "changed": True,
                    "canonicalPath": "economic-catalyst/raw.json",
                }
            ],
            {
                ("massive_news", "benzinga_news"): {
                    "source": "massive_news",
                    "dataset": "benzinga_news",
                    "contentHash": batch.content_hash,
                    "canonicalPath": "economic-catalyst/raw.json",
                    "lastFetchedAt": batch.fetched_at,
                }
            },
            1,
            0,
        ),
    )
    monkeypatch.setattr(
        bronze,
        "_persist_manifest",
        lambda **kwargs: manifest_payloads.append({"warnings": kwargs["warnings"], "failures": kwargs["failures"]})
        or {"manifest": "ok"},
    )
    monkeypatch.setattr(bronze, "write_domain_artifact", lambda **_kwargs: None)
    monkeypatch.setattr(
        bronze,
        "_save_candidate_feed_records",
        lambda records: candidate_feed_records.extend(dict(record) for record in records),
    )
    monkeypatch.setattr(bronze, "save_last_success", lambda _key, metadata: saved_success.append(dict(metadata)))

    assert bronze.main() == 0
    assert manifest_payloads[0]["failures"] == []
    assert "optional_source_outage: nasdaq_tables: RuntimeError: entitlement denied" in manifest_payloads[0]["warnings"]
    assert saved_success and saved_success[0]["status"] == "succeededWithWarnings"
    assert any("bronze_economic_catalyst_selection" in message for message in logs)
    assert any(
        "bronze_economic_catalyst_batches" in message
        and "batch_count=1" in message
        and "source_stats=massive_news:batches=1" in message
        for message in logs
    )
    assert any("bronze_economic_catalyst_manifest" in message and "batch_path_count=1" in message for message in logs)
    assert any("bronze_economic_catalyst_source_state status=skipped" in message for message in logs)
    assert any("reason=POSTGRES_DSN_not_configured" in message for message in warnings)
    assert candidate_feed_records == [
        {
            "name": "economic-catalyst/raw.json",
            "size": len(json.dumps(batch.to_payload(), sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")),
            "last_modified": "2026-04-18T12:00:00Z",
            "content_hash": batch.content_hash,
        }
    ]


def test_main_downgrades_retryable_official_outage_when_prior_state_is_fresh(monkeypatch) -> None:
    config = _config(enabled_sources=("fred_releases",))
    saved_success: list[dict[str, object]] = []
    warnings: list[str] = []
    manifest_payloads: list[dict[str, object]] = []
    fresh_at = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat().replace("+00:00", "Z")

    monkeypatch.delenv("POSTGRES_DSN", raising=False)
    monkeypatch.setattr(bronze.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(bronze.mdc, "get_storage_client", lambda _container: object())
    monkeypatch.setattr(bronze.mdc, "write_error", lambda _message: None)
    monkeypatch.setattr(bronze.mdc, "write_warning", lambda message: warnings.append(str(message)))
    monkeypatch.setattr(bronze.mdc, "write_line", lambda _message: None)
    monkeypatch.setattr(bronze.EconomicCatalystConfig, "from_env", staticmethod(lambda: config))
    monkeypatch.setattr(
        bronze,
        "_load_prior_source_state",
        lambda **_kwargs: {
            ("fred_releases", "release_dates"): {
                "lastFetchedAt": fresh_at,
            }
        },
    )
    monkeypatch.setattr(
        bronze,
        "fetch_requested_sources",
        lambda *_args, **_kwargs: ([], [], ["fred_releases: ReadTimeout: upstream timeout"]),
    )
    monkeypatch.setattr(bronze, "_persist_source_batches", lambda **_kwargs: ([], [], {}, 0, 0))
    monkeypatch.setattr(
        bronze,
        "_persist_manifest",
        lambda **kwargs: manifest_payloads.append({"warnings": kwargs["warnings"], "failures": kwargs["failures"]})
        or {"manifest": "ok"},
    )
    monkeypatch.setattr(bronze, "write_domain_artifact", lambda **_kwargs: None)
    monkeypatch.setattr(bronze, "save_last_success", lambda _key, metadata: saved_success.append(dict(metadata)))

    assert bronze.main() == 0
    assert saved_success and saved_success[0]["status"] == "succeededWithWarnings"
    assert manifest_payloads[0]["failures"] == []
    assert "retryable_source_outage: fred_releases: ReadTimeout: upstream timeout" in manifest_payloads[0]["warnings"]
    assert any("retryable source outage tolerated with prior state inside stale-grace window" in message for message in warnings)


def test_main_records_source_attempt_state_for_retryable_selected_source_failure(monkeypatch) -> None:
    config = _config(enabled_sources=("fred_releases",))
    saved_success: list[dict[str, object]] = []
    warnings: list[str] = []
    upsert_calls: list[dict[str, object]] = []
    fresh_at = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat().replace("+00:00", "Z")

    monkeypatch.setenv("POSTGRES_DSN", "postgresql://example")
    monkeypatch.setattr(bronze.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(bronze.mdc, "get_storage_client", lambda _container: object())
    monkeypatch.setattr(bronze.mdc, "write_error", lambda _message: None)
    monkeypatch.setattr(bronze.mdc, "write_warning", lambda message: warnings.append(str(message)))
    monkeypatch.setattr(bronze.mdc, "write_line", lambda _message: None)
    monkeypatch.setattr(bronze.EconomicCatalystConfig, "from_env", staticmethod(lambda: config))
    monkeypatch.setattr(
        bronze,
        "_load_prior_source_state",
        lambda **_kwargs: {
            ("fred_releases", "release_dates"): {
                "lastFetchedAt": fresh_at,
            }
        },
    )
    monkeypatch.setattr(
        bronze,
        "fetch_requested_sources",
        lambda *_args, **_kwargs: ([], [], ["fred_releases: ReadTimeout: upstream timeout"]),
    )
    monkeypatch.setattr(bronze, "_persist_source_batches", lambda **_kwargs: ([], [], {}, 0, 0))
    monkeypatch.setattr(bronze, "_persist_manifest", lambda **_kwargs: {"manifest": "ok"})
    monkeypatch.setattr(bronze, "write_domain_artifact", lambda **_kwargs: None)
    monkeypatch.setattr(
        bronze,
        "upsert_source_state",
        lambda _dsn, **kwargs: upsert_calls.append(dict(kwargs)),
    )
    monkeypatch.setattr(bronze, "save_last_success", lambda _key, metadata: saved_success.append(dict(metadata)))

    assert bronze.main() == 0
    attempt_call = next(call for call in upsert_calls if call["dataset_name"] == bronze._SOURCE_ATTEMPT_DATASET_NAME)
    assert attempt_call["metadata"]["succeeded"] is False
    assert attempt_call["metadata"]["failure"] == "fred_releases: ReadTimeout: upstream timeout"
    assert str(attempt_call["metadata"]["last_attempt_at"]).endswith("Z")
    assert not any("computed_at_iso() takes 0 positional arguments" in message for message in warnings)


def test_main_does_not_save_last_success_when_no_sources_are_configured(monkeypatch) -> None:
    config = _config(
        fred_api_key="",
        alpha_vantage_api_key="",
        massive_api_key="",
        alpaca_key_id="",
        alpaca_secret_key="",
        nasdaq_api_key="",
        fomc_schedule_urls=(),
        bls_ics_url="",
        bea_schedule_url="",
        ecb_calendar_url="",
        boe_calendar_url="",
        boj_schedule_url="",
        treasury_auctions_url="",
        nasdaq_table_configs=(),
    )
    saved_success: list[dict[str, object]] = []

    monkeypatch.delenv("POSTGRES_DSN", raising=False)
    monkeypatch.setattr(bronze.mdc, "log_environment_diagnostics", lambda: None)
    monkeypatch.setattr(bronze.mdc, "get_storage_client", lambda _container: object())
    monkeypatch.setattr(bronze.mdc, "write_error", lambda _message: None)
    monkeypatch.setattr(bronze.mdc, "write_warning", lambda _message: None)
    monkeypatch.setattr(bronze.mdc, "write_line", lambda _message: None)
    monkeypatch.setattr(bronze.EconomicCatalystConfig, "from_env", staticmethod(lambda: config))
    monkeypatch.setattr(bronze, "_load_prior_source_state", lambda **_kwargs: {})
    monkeypatch.setattr(bronze, "fetch_requested_sources", lambda *_args, **_kwargs: ([], [], []))
    monkeypatch.setattr(bronze, "_persist_source_batches", lambda **_kwargs: ([], [], {}, 0, 0))
    monkeypatch.setattr(bronze, "_persist_manifest", lambda **_kwargs: {})
    monkeypatch.setattr(bronze, "write_domain_artifact", lambda **_kwargs: None)
    monkeypatch.setattr(bronze, "save_last_success", lambda _key, metadata: saved_success.append(dict(metadata)))

    assert bronze.main() == 1
    assert saved_success == []
