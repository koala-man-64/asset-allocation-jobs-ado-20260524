from __future__ import annotations

from pathlib import Path

from scripts.workflows.verify_deployed_job_runtime import _compare_manifest_to_live, _manifest_runtime_invariant_errors


def _job(
    name: str,
    *,
    trigger_type: str = "Manual",
    cron: str | None = None,
    env: dict[str, str] | None = None,
    acr_identity: str = "${ACR_PULL_IDENTITY_RESOURCE_ID}",
    runtime_identity: str = "${JOB_RUNTIME_IDENTITY_RESOURCE_ID}",
) -> dict:
    configuration: dict[str, object] = {
        "triggerType": trigger_type,
        "replicaRetryLimit": 3,
        "replicaTimeout": 14400,
        "identitySettings": [
            {"identity": acr_identity, "lifecycle": "None"},
            {"identity": runtime_identity, "lifecycle": "Main"},
        ],
        "registries": [{"server": "example.azurecr.io", "identity": acr_identity}],
    }
    if cron is not None:
        configuration["scheduleTriggerConfig"] = {"cronExpression": cron}
    return {
        "name": name,
        "identity": {
            "type": "UserAssigned",
            "userAssignedIdentities": {
                acr_identity: {},
                runtime_identity: {},
            },
        },
        "properties": {
            "configuration": configuration,
            "template": {
                "containers": [
                    {
                        "image": "example.azurecr.io/jobs@sha256:abc",
                        "env": [{"name": key, "value": value} for key, value in (env or {}).items()],
                    }
                ]
            },
        },
    }


def test_quiver_runtime_invariants_accept_expected_chain() -> None:
    rendered_jobs = {
        "bronze-quiver-job": _job(
            "bronze-quiver-job",
            trigger_type="Schedule",
            cron="0 */4 * * 1-5",
            env={
                "QUIVER_DATA_JOB_MODE": "incremental",
                "QUIVER_DATA_MAX_PAGES_PER_REQUEST": "500",
                "QUIVER_DATA_DELTA_OVERLAP_DAYS": "7",
                "QUIVER_DATA_BOOTSTRAP_LOOKBACK_DAYS": "30",
                "QUIVER_DATA_SEC13F_TODAY_ONLY": "false",
                "TRIGGER_NEXT_JOB_NAME": "silver-quiver-data-job",
            },
        ),
        "silver-quiver-data-job": _job(
            "silver-quiver-data-job",
            env={"TRIGGER_NEXT_JOB_NAME": "gold-quiver-data-job"},
        ),
        "gold-quiver-data-job": _job("gold-quiver-data-job"),
    }

    assert _manifest_runtime_invariant_errors(rendered_jobs) == []


def test_currency_intraday_runtime_invariants_accept_expected_chain() -> None:
    rendered_jobs = {
        "bronze-currency-intraday-job": _job(
            "bronze-currency-intraday-job",
            trigger_type="Schedule",
            cron="*/15 * * * *",
            env={
                "CURRENCY_INTRADAY_PAIRS": "BTCUSD",
                "CURRENCY_INTRADAY_INTERVALS": "1m,5m,15m",
                "CURRENCY_INTRADAY_OVERLAP_MINUTES": "180",
                "CURRENCY_INTRADAY_BOOTSTRAP_LOOKBACK_DAYS": "30",
                "CURRENCY_INTRADAY_LIMIT": "50000",
                "CURRENCY_INTRADAY_ADJUSTED": "true",
                "CURRENCY_INTRADAY_PAGINATION": "true",
                "TRIGGER_NEXT_JOB_NAME": "silver-currency-intraday-job",
            },
        ),
        "silver-currency-intraday-job": _job(
            "silver-currency-intraday-job",
            env={"TRIGGER_NEXT_JOB_NAME": "gold-currency-intraday-job"},
        ),
        "gold-currency-intraday-job": _job("gold-currency-intraday-job"),
    }

    assert _manifest_runtime_invariant_errors(rendered_jobs) == []


def test_runtime_invariants_accept_rendered_identity_resource_ids() -> None:
    rendered_jobs = {
        "bronze-quiver-job": _job(
            "bronze-quiver-job",
            trigger_type="Schedule",
            cron="0 */4 * * 1-5",
            env={
                "QUIVER_DATA_JOB_MODE": "incremental",
                "QUIVER_DATA_MAX_PAGES_PER_REQUEST": "500",
                "QUIVER_DATA_DELTA_OVERLAP_DAYS": "7",
                "QUIVER_DATA_BOOTSTRAP_LOOKBACK_DAYS": "30",
                "QUIVER_DATA_SEC13F_TODAY_ONLY": "false",
                "TRIGGER_NEXT_JOB_NAME": "silver-quiver-data-job",
            },
            acr_identity="/subscriptions/sub/resourceGroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/acr",
            runtime_identity=(
                "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.ManagedIdentity/"
                "userAssignedIdentities/runtime"
            ),
        ),
    }

    assert _manifest_runtime_invariant_errors(rendered_jobs) == []


def test_quiver_runtime_invariants_reject_uncapped_bronze_pagination() -> None:
    rendered_jobs = {
        "bronze-quiver-job": _job(
            "bronze-quiver-job",
            trigger_type="Schedule",
            cron="0 */4 * * 1-5",
            env={
                "QUIVER_DATA_JOB_MODE": "incremental",
                "QUIVER_DATA_MAX_PAGES_PER_REQUEST": "0",
                "QUIVER_DATA_DELTA_OVERLAP_DAYS": "7",
                "QUIVER_DATA_BOOTSTRAP_LOOKBACK_DAYS": "30",
                "QUIVER_DATA_SEC13F_TODAY_ONLY": "false",
                "TRIGGER_NEXT_JOB_NAME": "silver-quiver-data-job",
            },
        ),
    }

    errors = _manifest_runtime_invariant_errors(rendered_jobs)

    assert "bronze-quiver-job: env QUIVER_DATA_MAX_PAGES_PER_REQUEST invariant mismatch: expected 500, found 0" in errors


def test_live_runtime_comparison_rejects_stale_bronze_quiver_min_event_date() -> None:
    rendered = _job(
        "bronze-quiver-job",
        trigger_type="Schedule",
        cron="0 */4 * * 1-5",
        env={
            "QUIVER_DATA_JOB_MODE": "incremental",
            "QUIVER_DATA_MAX_PAGES_PER_REQUEST": "500",
            "QUIVER_DATA_DELTA_OVERLAP_DAYS": "7",
            "QUIVER_DATA_BOOTSTRAP_LOOKBACK_DAYS": "30",
            "QUIVER_DATA_SEC13F_TODAY_ONLY": "false",
            "TRIGGER_NEXT_JOB_NAME": "silver-quiver-data-job",
        },
    )
    live = _job(
        "bronze-quiver-job",
        trigger_type="Schedule",
        cron="0 */4 * * 1-5",
        env={
            "QUIVER_DATA_JOB_MODE": "incremental",
            "QUIVER_DATA_MAX_PAGES_PER_REQUEST": "500",
            "QUIVER_DATA_DELTA_OVERLAP_DAYS": "7",
            "QUIVER_DATA_BOOTSTRAP_LOOKBACK_DAYS": "30",
            "QUIVER_DATA_MIN_EVENT_DATE": "2020-01-01",
            "QUIVER_DATA_SEC13F_TODAY_ONLY": "false",
            "TRIGGER_NEXT_JOB_NAME": "silver-quiver-data-job",
        },
    )

    errors = _compare_manifest_to_live(
        manifest_path=Path("job_bronze_quiver.yaml"),
        rendered=rendered,
        live=live,
        expected_image="example.azurecr.io/jobs@sha256:abc",
    )

    assert "bronze-quiver-job: unexpected env QUIVER_DATA_MIN_EVENT_DATE" in errors


def test_quiver_runtime_invariants_reject_stale_silver_target() -> None:
    rendered_jobs = {
        "bronze-quiver-job": _job(
            "bronze-quiver-job",
            trigger_type="Schedule",
            cron="0 */4 * * 1-5",
            env={
                "QUIVER_DATA_JOB_MODE": "incremental",
                "QUIVER_DATA_MAX_PAGES_PER_REQUEST": "500",
                "QUIVER_DATA_DELTA_OVERLAP_DAYS": "7",
                "QUIVER_DATA_BOOTSTRAP_LOOKBACK_DAYS": "30",
                "QUIVER_DATA_SEC13F_TODAY_ONLY": "false",
                "TRIGGER_NEXT_JOB_NAME": "bronze-quiver-data-job",
            },
        ),
    }

    errors = _manifest_runtime_invariant_errors(rendered_jobs)

    assert (
        "bronze-quiver-job: env TRIGGER_NEXT_JOB_NAME invariant mismatch: "
        "expected silver-quiver-data-job, found bronze-quiver-data-job"
    ) in errors


def test_runtime_invariants_reject_missing_runtime_identity_lifecycle() -> None:
    rendered_jobs = {
        "bronze-quiver-job": _job(
            "bronze-quiver-job",
            trigger_type="Schedule",
            cron="0 */4 * * 1-5",
            env={
                "QUIVER_DATA_JOB_MODE": "incremental",
                "QUIVER_DATA_MAX_PAGES_PER_REQUEST": "500",
                "QUIVER_DATA_DELTA_OVERLAP_DAYS": "7",
                "QUIVER_DATA_BOOTSTRAP_LOOKBACK_DAYS": "30",
                "QUIVER_DATA_SEC13F_TODAY_ONLY": "false",
                "TRIGGER_NEXT_JOB_NAME": "silver-quiver-data-job",
            },
        ),
    }
    rendered_jobs["bronze-quiver-job"]["properties"]["configuration"]["identitySettings"] = [
        {"identity": "${ACR_PULL_IDENTITY_RESOURCE_ID}", "lifecycle": "None"},
    ]

    errors = _manifest_runtime_invariant_errors(rendered_jobs)

    assert "bronze-quiver-job: identitySettings invariant missing ${JOB_RUNTIME_IDENTITY_RESOURCE_ID}" in errors


def test_live_runtime_comparison_rejects_identity_lifecycle_drift() -> None:
    rendered = _job("bronze-quiver-job")
    live = _job("bronze-quiver-job")
    live["properties"]["configuration"]["identitySettings"] = [
        {"identity": "${ACR_PULL_IDENTITY_RESOURCE_ID}", "lifecycle": "Main"},
        {"identity": "${JOB_RUNTIME_IDENTITY_RESOURCE_ID}", "lifecycle": "Main"},
    ]

    errors = _compare_manifest_to_live(
        manifest_path=Path("job_bronze_quiver.yaml"),
        rendered=rendered,
        live=live,
        expected_image="example.azurecr.io/jobs@sha256:abc",
    )

    assert (
        "bronze-quiver-job: identitySettings lifecycle mismatch for ${ACR_PULL_IDENTITY_RESOURCE_ID}: "
        "expected none, found main"
    ) in errors
