from __future__ import annotations

import hashlib
import json
from typing import Any, Callable, Iterable, Mapping, Protocol, Sequence


class RawBatchLike(Protocol):
    source_name: str
    dataset_name: str
    payload_format: str
    payload: Any


TextPayloadNormalizer = Callable[[str, str], str]


def default_text_payload_normalizer(payload: str, payload_format: str) -> str:
    del payload_format
    return payload.replace("\r\n", "\n").replace("\r", "\n")


def content_hash_for_payload(
    payload: Any,
    *,
    payload_format: str = "json",
    text_normalizer: TextPayloadNormalizer | None = None,
) -> str:
    normalized_format = str(payload_format or "").strip().lower()
    if normalized_format == "json" or not isinstance(payload, (str, bytes, bytearray)):
        content = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    elif isinstance(payload, (bytes, bytearray)):
        content = bytes(payload)
    else:
        normalizer = text_normalizer or default_text_payload_normalizer
        content = normalizer(str(payload), normalized_format).encode("utf-8")
    return hashlib.sha256(content).hexdigest()


def content_hash_for_batch(batch: RawBatchLike) -> str:
    return content_hash_for_payload(batch.payload, payload_format=batch.payload_format)


def manifest_batch_entry(
    *,
    source: str,
    dataset: str,
    content_hash: str,
    canonical_path: str,
    changed: bool = True,
) -> dict[str, Any]:
    return {
        "source": str(source or "").strip(),
        "dataset": str(dataset or "").strip(),
        "contentHash": str(content_hash or "").strip(),
        "changed": bool(changed),
        "canonicalPath": str(canonical_path or "").strip(),
    }


def manifest_batches_for_paths(
    *,
    batches: Sequence[RawBatchLike],
    batch_paths: Sequence[str],
    changed: bool = True,
) -> list[dict[str, Any]]:
    if len(batches) != len(batch_paths):
        raise ValueError("Manifest batch count must match batch path count.")
    return [
        manifest_batch_entry(
            source=batch.source_name,
            dataset=batch.dataset_name,
            content_hash=content_hash_for_batch(batch),
            canonical_path=path,
            changed=changed,
        )
        for batch, path in zip(batches, batch_paths)
    ]


def build_bronze_manifest_payload(
    *,
    run_id: str,
    domain: str,
    updated_at: str,
    batch_paths: Sequence[str],
    batches: Sequence[RawBatchLike],
    selected_sources: Iterable[str],
    poll_mode: str,
    warnings: Iterable[str],
    failures: Iterable[str],
) -> dict[str, Any]:
    normalized_paths = [str(path or "").strip() for path in batch_paths if str(path or "").strip()]
    return {
        "version": 1,
        "runId": str(run_id or "").strip(),
        "layer": "bronze",
        "domain": str(domain or "").strip(),
        "updatedAt": str(updated_at or "").strip(),
        "batchPaths": normalized_paths,
        "batches": manifest_batches_for_paths(batches=batches, batch_paths=normalized_paths),
        "selectedSources": [str(source or "").strip() for source in selected_sources if str(source or "").strip()],
        "pollMode": str(poll_mode or "").strip(),
        "warnings": [str(warning) for warning in warnings],
        "failures": [str(failure) for failure in failures],
    }


def _batch_path_from_entry(entry: object) -> str:
    if not isinstance(entry, Mapping):
        return ""
    for key in ("canonicalPath", "canonical_path", "path"):
        value = str(entry.get(key) or "").strip()
        if value:
            return value
    return ""


def manifest_batch_paths(payload: Mapping[str, Any]) -> list[str]:
    batch_entries = payload.get("batches")
    if isinstance(batch_entries, list):
        paths = [_batch_path_from_entry(entry) for entry in batch_entries]
        paths = [path for path in paths if path]
        if paths:
            return paths

    batch_paths = payload.get("batchPaths")
    if isinstance(batch_paths, list):
        return [str(path or "").strip() for path in batch_paths if str(path or "").strip()]
    return []
