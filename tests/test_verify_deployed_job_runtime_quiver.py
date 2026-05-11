from __future__ import annotations

from scripts.workflows.verify_deployed_job_runtime import _manifest_runtime_invariant_errors


def _job(
    name: str,
    *,
    trigger_type: str = "Manual",
    cron: str | None = None,
    env: dict[str, str] | None = None,
) -> dict:
    configuration: dict[str, object] = {
        "triggerType": trigger_type,
        "replicaRetryLimit": 3,
        "replicaTimeout": 14400,
    }
    if cron is not None:
        configuration["scheduleTriggerConfig"] = {"cronExpression": cron}
    return {
        "name": name,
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
            cron="0 * * * 1-5",
            env={
                "QUIVER_DATA_JOB_MODE": "incremental",
                "QUIVER_DATA_MAX_PAGES_PER_REQUEST": "500",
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


def test_quiver_runtime_invariants_reject_uncapped_bronze_pagination() -> None:
    rendered_jobs = {
        "bronze-quiver-job": _job(
            "bronze-quiver-job",
            trigger_type="Schedule",
            cron="0 * * * 1-5",
            env={
                "QUIVER_DATA_JOB_MODE": "incremental",
                "QUIVER_DATA_MAX_PAGES_PER_REQUEST": "0",
                "TRIGGER_NEXT_JOB_NAME": "silver-quiver-data-job",
            },
        ),
    }

    errors = _manifest_runtime_invariant_errors(rendered_jobs)

    assert "bronze-quiver-job: env QUIVER_DATA_MAX_PAGES_PER_REQUEST invariant mismatch: expected 500, found 0" in errors


def test_quiver_runtime_invariants_reject_stale_silver_target() -> None:
    rendered_jobs = {
        "bronze-quiver-job": _job(
            "bronze-quiver-job",
            trigger_type="Schedule",
            cron="0 * * * 1-5",
            env={
                "QUIVER_DATA_JOB_MODE": "incremental",
                "QUIVER_DATA_MAX_PAGES_PER_REQUEST": "500",
                "TRIGGER_NEXT_JOB_NAME": "bronze-quiver-data-job",
            },
        ),
    }

    errors = _manifest_runtime_invariant_errors(rendered_jobs)

    assert (
        "bronze-quiver-job: env TRIGGER_NEXT_JOB_NAME invariant mismatch: "
        "expected silver-quiver-data-job, found bronze-quiver-data-job"
    ) in errors
