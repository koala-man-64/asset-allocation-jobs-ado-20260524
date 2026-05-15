from __future__ import annotations

from tasks.economic_catalyst_data import manifest
from tasks.economic_catalyst_data.sources import RawSourceBatch


def _batch(**overrides: object) -> RawSourceBatch:
    values = {
        "source_name": "fred_releases",
        "dataset_name": "release_dates",
        "fetched_at": "2026-05-14T00:00:00Z",
        "request_url": "https://api.example.test/releases?token=one",
        "payload_format": "json",
        "payload": {"release_dates": [{"date": "2026-05-14", "name": "CPI"}]},
        "metadata": {"attempt": 1},
    }
    values.update(overrides)
    return RawSourceBatch(**values)


def test_raw_source_batch_content_hash_ignores_envelope_fields() -> None:
    first = _batch()
    second = _batch(
        fetched_at="2026-05-14T01:00:00Z",
        request_url="https://api.example.test/releases?token=two",
        metadata={"attempt": 2, "trace": "different"},
    )
    changed_payload = _batch(payload={"release_dates": [{"date": "2026-05-15", "name": "CPI"}]})

    assert first.to_payload()["content_hash"] == second.to_payload()["content_hash"]
    assert first.to_payload()["content_hash"] != changed_payload.to_payload()["content_hash"]


def test_content_hash_for_json_payload_is_order_stable() -> None:
    left = {"outer": {"b": 2, "a": 1}, "items": [{"z": 9, "a": 1}]}
    right = {"items": [{"a": 1, "z": 9}], "outer": {"a": 1, "b": 2}}

    assert manifest.content_hash_for_payload(left, payload_format="json") == manifest.content_hash_for_payload(
        right,
        payload_format="json",
    )


def test_content_hash_for_ics_text_ignores_generated_timestamps() -> None:
    first = "BEGIN:VCALENDAR\r\nDTSTAMP:20260514T120000Z\r\nSUMMARY:CPI\r\nEND:VCALENDAR\r\n"
    second = "BEGIN:VCALENDAR\nDTSTAMP:20260515T120000Z\nSUMMARY:CPI\nEND:VCALENDAR\n"
    changed = "BEGIN:VCALENDAR\nDTSTAMP:20260515T120000Z\nSUMMARY:PPI\nEND:VCALENDAR\n"

    assert manifest.content_hash_for_payload(first, payload_format="ics") == manifest.content_hash_for_payload(
        second,
        payload_format="ics",
    )
    assert manifest.content_hash_for_payload(first, payload_format="ics") != manifest.content_hash_for_payload(
        changed,
        payload_format="ics",
    )


def test_content_hash_for_html_text_ignores_generated_markers() -> None:
    first = "<html><body><p>Last updated on May 14, 2026</p><h1>CPI</h1></body></html>"
    second = "<html>\n<body><p>Last updated on May 15, 2026</p><h1>CPI</h1></body>\n</html>"
    changed = "<html><body><p>Last updated on May 15, 2026</p><h1>PPI</h1></body></html>"

    assert manifest.content_hash_for_payload(first, payload_format="html") == manifest.content_hash_for_payload(
        second,
        payload_format="html",
    )
    assert manifest.content_hash_for_payload(first, payload_format="html") != manifest.content_hash_for_payload(
        changed,
        payload_format="html",
    )


def test_bronze_manifest_payload_emits_batches_and_legacy_batch_paths() -> None:
    batch = _batch()
    raw_path = "economic-catalyst/runs/run-1/raw/fred_releases/release_dates.json"

    payload = manifest.build_bronze_manifest_payload(
        run_id="run-1",
        domain="economic-catalyst",
        updated_at="2026-05-14T00:00:00Z",
        batch_paths=[raw_path],
        batches=[batch],
        selected_sources=("fred_releases",),
        poll_mode="general",
        warnings=[],
        failures=[],
    )

    assert payload["batchPaths"] == [raw_path]
    assert payload["batches"] == [
        {
            "source": "fred_releases",
            "dataset": "release_dates",
            "contentHash": batch.content_hash,
            "changed": True,
            "canonicalPath": raw_path,
        }
    ]
    assert manifest.manifest_batch_paths(payload) == [raw_path]


def test_manifest_batch_paths_falls_back_to_legacy_batch_paths() -> None:
    payload = {"version": 1, "batchPaths": ["legacy/path.json"]}

    assert manifest.manifest_batch_paths(payload) == ["legacy/path.json"]


def test_manifest_batch_paths_skips_unchanged_new_shape_entries() -> None:
    payload = {
        "version": 1,
        "batchPaths": ["legacy/path.json"],
        "batches": [
            {
                "source": "fred_releases",
                "dataset": "release_dates",
                "contentHash": "abc",
                "changed": False,
                "canonicalPath": "canonical/path.json",
            }
        ],
    }

    assert manifest.manifest_batch_paths(payload) == []
