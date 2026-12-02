from datetime import datetime, timedelta, timezone

import pytest

from observe_ingest.types import LandingRow, Manifest, RunResult, RunRow, Window


def _utc(y, m, d, h=0):
    return datetime(y, m, d, h, tzinfo=timezone.utc)


def test_window_requires_utc_start():
    with pytest.raises(ValueError):
        Window(start=datetime(2026, 4, 30, 0, 0), end=_utc(2026, 5, 1))


def test_window_requires_utc_end():
    with pytest.raises(ValueError):
        Window(start=_utc(2026, 4, 30), end=datetime(2026, 5, 1, 0, 0))


def test_window_requires_start_before_end():
    with pytest.raises(ValueError):
        Window(start=_utc(2026, 5, 1), end=_utc(2026, 4, 30))


def test_window_ok():
    w = Window(start=_utc(2026, 4, 30), end=_utc(2026, 5, 1))
    assert w.end - w.start == timedelta(days=1)


def test_manifest_requires_version_and_required_fields():
    m = Manifest(version="v0.1.0-poc", route_id="41000001", required_fields=["_id", "timestamp"])
    assert m.baseline_schema_hash is None
    assert m.route_id == "41000001"


def test_run_result_defaults():
    rr = RunResult(
        run_id="r1",
        status="success",
        pages_fetched=2,
        rows_landed=5,
        rows_skipped_duplicate=0,
        last_watermark_before=_utc(2026, 4, 30),
        last_watermark_after=_utc(2026, 5, 1),
        error_class=None,
        error_message_redacted=None,
    )
    assert rr.error_class is None


def test_run_row_status_watermark_pair():
    rr = RunRow(
        run_id="r1",
        manifest_version="v0.1.0-poc",
        source_dataset_id="41000001",
        incident_id="INC0010001",
        request_window_start=_utc(2026, 4, 30),
        request_window_end=_utc(2026, 5, 1),
        started_at=_utc(2026, 5, 1, 1),
        status="running",
        last_watermark_before=_utc(2026, 4, 30),
    )
    assert rr.status == "running"
    assert rr.pages_fetched == 0
    assert rr.rows_landed == 0


def test_landing_row_carries_manifest_version_and_route_id():
    lr = LandingRow(
        run_id="r1",
        source_dataset_id="41000001",
        source_dataset_label=None,
        landing_key="c" * 64,
        source_event_time=_utc(2026, 4, 30, 12),
        source_event_time_status="parsed",
        retrieval_time=_utc(2026, 5, 1, 0),
        request_window_start=_utc(2026, 4, 30),
        request_window_end=_utc(2026, 5, 1),
        page_index=0,
        cursor=None,
        payload_hash="a" * 64,
        schema_hash="b" * 64,
        manifest_version="v0.1.0-poc",
        route_id="41000001",
        raw_payload={"_id": "1"},
    )
    assert lr.manifest_version == "v0.1.0-poc"
