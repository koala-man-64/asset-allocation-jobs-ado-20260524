from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Iterator, Sequence

import pandas as pd

from asset_allocation_runtime_common.market_data import core as mdc

from tasks.economic_catalyst_data import constants
from tasks.economic_catalyst_data.transform import (
    dedupe_macro_observations_with_quarantine,
    dedupe_source_frames,
    read_parquet_frame,
)


def _macro_observation_columns() -> tuple[str, ...]:
    return tuple(
        getattr(
            constants,
            "MACRO_OBSERVATION_COLUMNS",
            (
                "as_of_date",
                "series_id",
                "field_name",
                "value",
                "realtime_start",
                "realtime_end",
                "source_name",
                "source_updated_at",
                "ingested_at",
                "source_blob_name",
                "bronze_content_hash",
                "bronze_run_id",
                "silver_run_id",
                "source_hash",
                "raw_identifier",
            ),
        )
    )


def computed_at_iso(when: datetime | None = None) -> str:
    current = when.astimezone(timezone.utc) if when is not None else datetime.now(timezone.utc)
    return current.isoformat().replace("+00:00", "Z")


def load_blob_infos(*, client: Any, prefix: str) -> list[dict[str, Any]]:
    if client is None:
        return []
    return [dict(item) for item in client.list_blob_infos(name_starts_with=str(prefix or "").strip("/"))]


def iter_json_batches(*, client: Any, blob_infos: Sequence[dict[str, Any]]) -> Iterator[dict[str, Any]]:
    for blob in blob_infos:
        name = str(blob.get("name") or "").strip()
        if not name:
            continue
        try:
            raw = mdc.read_raw_bytes(name, client=client)
            payload = json.loads(bytes(raw).decode("utf-8"))
        except Exception as exc:
            mdc.write_error(f"Failed to read economic catalyst bronze payload {name}: {type(exc).__name__}: {exc}")
            continue
        if isinstance(payload, dict):
            payload["__source_blob_name"] = name
            yield payload


def read_json_batches(*, client: Any, blob_infos: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    return list(iter_json_batches(client=client, blob_infos=blob_infos))


def load_parquet_snapshot(
    *,
    client: Any,
    path: str,
    columns: Sequence[str],
) -> pd.DataFrame:
    if client is None:
        return pd.DataFrame(columns=list(columns))
    try:
        raw = mdc.read_raw_bytes(path, client=client)
    except Exception:
        return pd.DataFrame(columns=list(columns))
    return read_parquet_frame(raw, columns=columns)


def write_parquet_snapshot(*, client: Any, path: str, frame: pd.DataFrame) -> None:
    if client is None:
        raise ValueError("Storage client is required.")
    client.write_parquet(path, frame if frame is not None else pd.DataFrame())


def _empty_frame(columns: Sequence[str]) -> pd.DataFrame:
    return pd.DataFrame(columns=list(columns))


def _frame_records(frame: pd.DataFrame | None) -> list[dict[str, Any]]:
    if frame is None or frame.empty:
        return []
    payload = frame.to_json(orient="records", date_format="iso", date_unit="us", default_handler=str)
    return list(json.loads(payload))


def _frame_from_records(records: Any, *, columns: Sequence[str]) -> pd.DataFrame:
    frame = pd.DataFrame(records if isinstance(records, list) else [])
    for column in columns:
        if column not in frame.columns:
            frame[column] = pd.NA
    return frame.loc[:, list(columns)].copy()


def list_staged_checkpoint_blob_infos(*, client: Any) -> list[dict[str, Any]]:
    return load_blob_infos(client=client, prefix=constants.SILVER_STAGED_ROOT_PREFIX)


def write_staged_checkpoint(
    *,
    client: Any,
    source_blob_name: str,
    source_events: pd.DataFrame,
    source_headlines: pd.DataFrame,
    quarantine: pd.DataFrame,
    macro_observations: pd.DataFrame | None = None,
) -> str:
    if client is None:
        raise ValueError("Storage client is required.")
    path = constants.silver_staged_blob_path(source_blob_name)
    payload = {
        "version": 1,
        "kind": "silver-economic-catalyst-staged-blob",
        "sourceBlobName": str(source_blob_name or "").strip(),
        "stagedAt": computed_at_iso(),
        "rows": {
            "sourceEvents": int(len(source_events)) if source_events is not None else 0,
            "sourceHeadlines": int(len(source_headlines)) if source_headlines is not None else 0,
            "macroObservations": int(len(macro_observations)) if macro_observations is not None else 0,
            "quarantine": int(len(quarantine)) if quarantine is not None else 0,
        },
        "sourceEvents": _frame_records(source_events),
        "sourceHeadlines": _frame_records(source_headlines),
        "macroObservations": _frame_records(macro_observations),
        "quarantine": _frame_records(quarantine),
    }
    mdc.save_json_content(payload, path, client=client)
    return path


def load_staged_checkpoint_frames(
    *,
    client: Any,
    blob_infos: Sequence[dict[str, Any]] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, list[str]]:
    if client is None:
        return (
            _empty_frame(constants.INTERNAL_SOURCE_EVENT_COLUMNS),
            _empty_frame(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS),
            _empty_frame(constants.QUARANTINE_COLUMNS),
            [],
        )

    staged_blob_infos = list(blob_infos) if blob_infos is not None else list_staged_checkpoint_blob_infos(client=client)
    source_event_frames: list[pd.DataFrame] = []
    source_headline_frames: list[pd.DataFrame] = []
    quarantine_frames: list[pd.DataFrame] = []
    staged_paths: list[str] = []
    for blob in staged_blob_infos:
        path = str(blob.get("name") or "").strip()
        if not path:
            continue
        raw = mdc.read_raw_bytes(path, client=client)
        if not raw:
            raise RuntimeError(f"Failed to load staged checkpoint payload: path={path}")
        try:
            payload = json.loads(bytes(raw).decode("utf-8"))
        except Exception as exc:
            raise RuntimeError(f"Failed to parse staged checkpoint payload path={path}: {type(exc).__name__}: {exc}") from exc
        staged_paths.append(path)
        source_event_frames.append(
            _frame_from_records(payload.get("sourceEvents"), columns=constants.INTERNAL_SOURCE_EVENT_COLUMNS)
        )
        source_headline_frames.append(
            _frame_from_records(payload.get("sourceHeadlines"), columns=constants.INTERNAL_SOURCE_HEADLINE_COLUMNS)
        )
        quarantine_frames.append(_frame_from_records(payload.get("quarantine"), columns=constants.QUARANTINE_COLUMNS))

    combined_source_events = (
        pd.concat(source_event_frames, ignore_index=True, sort=False)
        if source_event_frames
        else _empty_frame(constants.INTERNAL_SOURCE_EVENT_COLUMNS)
    )
    combined_source_headlines = (
        pd.concat(source_headline_frames, ignore_index=True, sort=False)
        if source_headline_frames
        else _empty_frame(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS)
    )
    combined_quarantine = (
        pd.concat(quarantine_frames, ignore_index=True, sort=False)
        if quarantine_frames
        else _empty_frame(constants.QUARANTINE_COLUMNS)
    )
    deduped_source_events, deduped_source_headlines, deduped_quarantine = dedupe_source_frames(
        existing_source_events=_empty_frame(constants.INTERNAL_SOURCE_EVENT_COLUMNS),
        existing_source_headlines=_empty_frame(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS),
        existing_quarantine=_empty_frame(constants.QUARANTINE_COLUMNS),
        new_source_events=combined_source_events,
        new_source_headlines=combined_source_headlines,
        new_quarantine=combined_quarantine,
    )
    return deduped_source_events, deduped_source_headlines, deduped_quarantine, staged_paths


def load_staged_checkpoint_frames_with_macro(
    *,
    client: Any,
    blob_infos: Sequence[dict[str, Any]] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, list[str]]:
    if client is None:
        return (
            _empty_frame(constants.INTERNAL_SOURCE_EVENT_COLUMNS),
            _empty_frame(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS),
            _empty_frame(_macro_observation_columns()),
            _empty_frame(constants.QUARANTINE_COLUMNS),
            [],
        )

    staged_blob_infos = list(blob_infos) if blob_infos is not None else list_staged_checkpoint_blob_infos(client=client)
    source_event_frames: list[pd.DataFrame] = []
    source_headline_frames: list[pd.DataFrame] = []
    macro_observation_frames: list[pd.DataFrame] = []
    quarantine_frames: list[pd.DataFrame] = []
    staged_paths: list[str] = []
    for blob in staged_blob_infos:
        path = str(blob.get("name") or "").strip()
        if not path:
            continue
        raw = mdc.read_raw_bytes(path, client=client)
        if not raw:
            raise RuntimeError(f"Failed to load staged checkpoint payload: path={path}")
        try:
            payload = json.loads(bytes(raw).decode("utf-8"))
        except Exception as exc:
            raise RuntimeError(f"Failed to parse staged checkpoint payload path={path}: {type(exc).__name__}: {exc}") from exc
        staged_paths.append(path)
        source_event_frames.append(
            _frame_from_records(payload.get("sourceEvents"), columns=constants.INTERNAL_SOURCE_EVENT_COLUMNS)
        )
        source_headline_frames.append(
            _frame_from_records(payload.get("sourceHeadlines"), columns=constants.INTERNAL_SOURCE_HEADLINE_COLUMNS)
        )
        macro_observation_frames.append(
            _frame_from_records(payload.get("macroObservations"), columns=_macro_observation_columns())
        )
        quarantine_frames.append(_frame_from_records(payload.get("quarantine"), columns=constants.QUARANTINE_COLUMNS))

    combined_source_events = (
        pd.concat(source_event_frames, ignore_index=True, sort=False)
        if source_event_frames
        else _empty_frame(constants.INTERNAL_SOURCE_EVENT_COLUMNS)
    )
    combined_source_headlines = (
        pd.concat(source_headline_frames, ignore_index=True, sort=False)
        if source_headline_frames
        else _empty_frame(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS)
    )
    combined_macro_observations = (
        pd.concat(macro_observation_frames, ignore_index=True, sort=False)
        if macro_observation_frames
        else _empty_frame(_macro_observation_columns())
    )
    combined_quarantine = (
        pd.concat(quarantine_frames, ignore_index=True, sort=False)
        if quarantine_frames
        else _empty_frame(constants.QUARANTINE_COLUMNS)
    )
    deduped_source_events, deduped_source_headlines, deduped_quarantine = dedupe_source_frames(
        existing_source_events=_empty_frame(constants.INTERNAL_SOURCE_EVENT_COLUMNS),
        existing_source_headlines=_empty_frame(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS),
        existing_quarantine=_empty_frame(constants.QUARANTINE_COLUMNS),
        new_source_events=combined_source_events,
        new_source_headlines=combined_source_headlines,
        new_quarantine=combined_quarantine,
    )
    deduped_macro_observations, macro_quarantine = dedupe_macro_observations_with_quarantine(
        existing_macro_observations=_empty_frame(_macro_observation_columns()),
        new_macro_observations=combined_macro_observations,
    )
    if not macro_quarantine.empty:
        _events, _headlines, deduped_quarantine = dedupe_source_frames(
            existing_source_events=_empty_frame(constants.INTERNAL_SOURCE_EVENT_COLUMNS),
            existing_source_headlines=_empty_frame(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS),
            existing_quarantine=deduped_quarantine,
            new_source_events=_empty_frame(constants.INTERNAL_SOURCE_EVENT_COLUMNS),
            new_source_headlines=_empty_frame(constants.INTERNAL_SOURCE_HEADLINE_COLUMNS),
            new_quarantine=macro_quarantine,
        )
    return deduped_source_events, deduped_source_headlines, deduped_macro_observations, deduped_quarantine, staged_paths


def clear_staged_checkpoint_payloads(*, client: Any) -> int:
    if client is None:
        return 0
    delete_prefix = getattr(client, "delete_prefix", None)
    if callable(delete_prefix):
        return int(delete_prefix(constants.SILVER_STAGED_ROOT_PREFIX) or 0)

    delete_file = getattr(client, "delete_file", None)
    if not callable(delete_file):
        raise RuntimeError("Storage client does not support staged checkpoint cleanup.")

    deleted = 0
    for blob in list_staged_checkpoint_blob_infos(client=client):
        path = str(blob.get("name") or "").strip()
        if not path:
            continue
        delete_file(path)
        deleted += 1
    return deleted


def write_domain_artifact(
    *,
    client: Any,
    layer: str,
    job_name: str,
    run_id: str,
    tables: dict[str, pd.DataFrame],
    warnings: Sequence[str] = (),
    extra_metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    summary = {
        name: {
            "path": (
                constants.gold_table_path(name)
                if layer == "gold"
                else constants.silver_state_table_path(name)
                if name in {"source_events_raw", "source_headlines_raw", "quarantine"}
                else constants.silver_table_path(name)
                if layer == "silver"
                else None
            ),
            "rowCount": int(len(frame)) if frame is not None else 0,
        }
        for name, frame in tables.items()
    }
    payload = {
        "version": 1,
        "scope": "domain",
        "layer": str(layer or "").strip(),
        "domain": constants.DOMAIN_SLUG,
        "rootPath": constants.DOMAIN_SLUG,
        "artifactPath": constants.DOMAIN_ARTIFACT_PATH,
        "updatedAt": computed_at_iso(),
        "producerJobName": str(job_name or "").strip() or None,
        "jobRunId": str(run_id or "").strip() or None,
        "runId": str(run_id or "").strip() or None,
        "warnings": [str(item) for item in warnings if str(item).strip()],
        "tables": summary,
    }
    if extra_metadata:
        payload["metadata"] = dict(extra_metadata)
    mdc.save_json_content(payload, constants.DOMAIN_ARTIFACT_PATH, client=client)
    return payload
