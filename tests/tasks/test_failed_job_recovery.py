from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import pytest

from monitoring.arm_client import ArmConfig
from tasks.maintenance import failed_job_recovery


NOW = datetime(2026, 5, 20, 12, 0, tzinfo=timezone.utc)


class _FakeArm:
    def __init__(
        self,
        executions_by_job: dict[str, list[dict[str, Any]]],
        *,
        start_failures: set[str] | None = None,
    ) -> None:
        self.executions_by_job = executions_by_job
        self.start_failures = start_failures or set()
        self.started: list[str] = []

    def resource_url(self, *, provider: str, resource_type: str, name: str) -> str:
        del provider
        return f"https://management.test/{resource_type}/{name}"

    def get_json(self, url: str) -> dict[str, Any]:
        job_name = _job_name_from_url(url)
        return {"value": self.executions_by_job.get(job_name, [])}

    def post_json(self, url: str) -> dict[str, Any]:
        job_name = _job_name_from_url(url)
        if job_name in self.start_failures:
            raise RuntimeError(f"start failed for {job_name}")
        self.started.append(job_name)
        return {}


class _FakeBlobClient:
    def __init__(self, payload: dict[str, Any] | None = None) -> None:
        self.payload = json.dumps(payload).encode("utf-8") if payload is not None else None
        self.uploads: list[dict[str, Any]] = []

    def download_data(self, remote_path: str) -> bytes | None:
        assert remote_path == failed_job_recovery.LEDGER_BLOB_PATH
        return self.payload

    def upload_data(self, remote_path: str, data: bytes, overwrite: bool = True) -> None:
        assert remote_path == failed_job_recovery.LEDGER_BLOB_PATH
        assert overwrite is True
        self.payload = data
        self.uploads.append(json.loads(data.decode("utf-8")))


def _config(
    *target_jobs: str,
    excluded_jobs: tuple[str, ...] = (),
) -> failed_job_recovery.FailedJobRecoveryConfig:
    return failed_job_recovery.FailedJobRecoveryConfig(
        target_jobs=target_jobs,
        excluded_jobs=(failed_job_recovery.JOB_NAME, *excluded_jobs),
        ledger_retention_hours=168,
        arm_config=ArmConfig(subscription_id="sub", resource_group="rg"),
        storage_account_name="account",
        storage_connection_string="",
        storage_container="common",
    )


def _execution(
    name: str,
    *,
    status: str,
    start_time: str = "2026-05-20T11:00:00Z",
    end_time: str | None = "2026-05-20T11:05:00Z",
) -> dict[str, Any]:
    props: dict[str, Any] = {
        "status": status,
        "startTime": start_time,
    }
    if end_time is not None:
        props["endTime"] = end_time
    return {
        "name": name,
        "id": f"/subscriptions/sub/resourceGroups/rg/providers/Microsoft.App/jobs/bronze-market-job/executions/{name}",
        "properties": props,
    }


def _job_name_from_url(url: str) -> str:
    marker = "/jobs/"
    assert marker in url
    return url.split(marker, 1)[1].split("/", 1)[0]


def test_failed_latest_execution_triggers_start_and_ledger_write() -> None:
    arm = _FakeArm({"bronze-market-job": [_execution("exec-failed", status="Failed")]})
    blob = _FakeBlobClient()

    summary = failed_job_recovery.recover_failed_jobs(
        config=_config("bronze-market-job"),
        arm=arm,  # type: ignore[arg-type]
        ledger_client=blob,  # type: ignore[arg-type]
        now=NOW,
    )

    assert summary.exit_code == 0
    assert summary.eligible_count == 1
    assert summary.triggered_count == 1
    assert arm.started == ["bronze-market-job"]
    assert len(blob.uploads) == 1
    handled = blob.uploads[0]["handledExecutions"]
    assert len(handled) == 1
    entry = next(iter(handled.values()))
    assert entry["jobName"] == "bronze-market-job"
    assert entry["executionName"] == "exec-failed"
    assert entry["status"] == "Failed"


def test_already_ledgered_failure_is_skipped() -> None:
    execution = _execution("exec-failed", status="Failed")
    key = failed_job_recovery._execution_key("bronze-market-job", execution)
    blob = _FakeBlobClient(
        {
            "version": 1,
            "handledExecutions": {
                key: {
                    "jobName": "bronze-market-job",
                    "executionName": "exec-failed",
                    "handledAt": "2026-05-20T11:10:00+00:00",
                }
            },
        }
    )
    arm = _FakeArm({"bronze-market-job": [execution]})

    summary = failed_job_recovery.recover_failed_jobs(
        config=_config("bronze-market-job"),
        arm=arm,  # type: ignore[arg-type]
        ledger_client=blob,  # type: ignore[arg-type]
        now=NOW,
    )

    assert summary.already_handled_count == 1
    assert summary.triggered_count == 0
    assert arm.started == []
    assert blob.uploads == []


def test_running_pending_and_newer_success_executions_are_skipped() -> None:
    older_failure = _execution(
        "older-failed",
        status="Failed",
        start_time="2026-05-20T10:00:00Z",
        end_time="2026-05-20T10:05:00Z",
    )
    arm = _FakeArm(
        {
            "running-job": [
                older_failure,
                _execution("latest-running", status="Running", start_time="", end_time=None),
            ],
            "pending-job": [
                older_failure,
                _execution("latest-pending", status="Queued", start_time="", end_time=None),
            ],
            "success-job": [
                older_failure,
                _execution(
                    "latest-success",
                    status="Succeeded",
                    start_time="2026-05-20T11:00:00Z",
                    end_time="2026-05-20T11:05:00Z",
                ),
            ],
        }
    )
    blob = _FakeBlobClient()

    summary = failed_job_recovery.recover_failed_jobs(
        config=_config("running-job", "pending-job", "success-job"),
        arm=arm,  # type: ignore[arg-type]
        ledger_client=blob,  # type: ignore[arg-type]
        now=NOW,
    )

    assert summary.eligible_count == 0
    assert summary.triggered_count == 0
    assert summary.skipped_not_ended_count == 2
    assert summary.skipped_not_failed_count == 1
    assert arm.started == []


def test_self_and_excluded_jobs_are_skipped() -> None:
    arm = _FakeArm(
        {
            failed_job_recovery.JOB_NAME: [_execution("self-failed", status="Failed")],
            "symbol-cleanup-job": [_execution("excluded-failed", status="Failed")],
            "bronze-market-job": [_execution("eligible-failed", status="Failed")],
        }
    )
    blob = _FakeBlobClient()

    summary = failed_job_recovery.recover_failed_jobs(
        config=_config(
            failed_job_recovery.JOB_NAME,
            "symbol-cleanup-job",
            "bronze-market-job",
            excluded_jobs=("symbol-cleanup-job",),
        ),
        arm=arm,  # type: ignore[arg-type]
        ledger_client=blob,  # type: ignore[arg-type]
        now=NOW,
    )

    assert summary.excluded_count == 2
    assert summary.triggered_count == 1
    assert arm.started == ["bronze-market-job"]


def test_start_failures_are_aggregated_and_return_nonzero() -> None:
    arm = _FakeArm(
        {
            "bronze-market-job": [_execution("market-failed", status="Failed")],
            "silver-market-job": [_execution("silver-failed", status="Failed")],
        },
        start_failures={"bronze-market-job"},
    )
    blob = _FakeBlobClient()

    summary = failed_job_recovery.recover_failed_jobs(
        config=_config("bronze-market-job", "silver-market-job"),
        arm=arm,  # type: ignore[arg-type]
        ledger_client=blob,  # type: ignore[arg-type]
        now=NOW,
    )

    assert summary.exit_code == 1
    assert summary.eligible_count == 2
    assert summary.start_failure_count == 1
    assert summary.triggered_count == 1
    assert arm.started == ["silver-market-job"]
    handled = blob.uploads[0]["handledExecutions"]
    assert len(handled) == 1
    assert next(iter(handled.values()))["jobName"] == "silver-market-job"


def test_missing_arm_or_storage_config_fails_clearly() -> None:
    with pytest.raises(RuntimeError, match="ARM config is required"):
        failed_job_recovery.load_config_from_env(
            {
                "FAILED_JOB_RECOVERY_TARGET_JOBS": "bronze-market-job",
                "AZURE_CONTAINER_COMMON": "common",
                "AZURE_STORAGE_ACCOUNT_NAME": "account",
            }
        )

    with pytest.raises(RuntimeError, match="Storage auth is required"):
        failed_job_recovery.load_config_from_env(
            {
                "FAILED_JOB_RECOVERY_TARGET_JOBS": "bronze-market-job",
                "AZURE_CONTAINER_COMMON": "common",
                "AZURE_SUBSCRIPTION_ID": "sub",
                "RESOURCE_GROUP": "rg",
            }
        )
