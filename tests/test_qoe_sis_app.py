from datetime import datetime, timezone

import pytest

from apps.qoe_sis.streamlit_app import _with_ui_fetch_timestamp


def test_ui_fetch_time_does_not_replace_warehouse_timestamps_or_status():
    data = {
        "schema": "qcalib_v2-campus-dashboard-v1",
        "scores": {"INC": {"ticks": ["2026-09-16T04:15:00Z"]}},
        "live": {
            "source_as_of_utc": "2026-09-16T04:15:00Z",
            "warehouse_ingested_at_utc": None,
            "stale": None,
            "coverage_summary": "raw source watermark not current",
        },
    }
    fetched_at = datetime(2026, 11, 24, 21, 20, tzinfo=timezone.utc)

    result = _with_ui_fetch_timestamp(data, fetched_at)

    assert result["live"]["last_ui_refresh_utc"] == "2026-11-24T21:20:00Z"
    assert result["live"]["source_as_of_utc"] == "2026-09-16T04:15:00Z"
    assert result["live"]["warehouse_ingested_at_utc"] is None
    assert result["live"]["stale"] is None
    assert data["live"].get("last_ui_refresh_utc") is None


def test_ui_fetch_time_requires_an_aware_datetime():
    with pytest.raises(ValueError):
        _with_ui_fetch_timestamp({"live": {}}, datetime(2026, 11, 24, 21, 20))
