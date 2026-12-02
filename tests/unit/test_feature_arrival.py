from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).parent.parent.parent
BUCKET_SECONDS = 300


def _utc(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _arrival_bucket(value):
    return (int(_utc(value).timestamp()) - 1) // BUCKET_SECONDS


def _known_outcome(rows, cutoff):
    known = [row for row in rows if _utc(row["arrival"]) <= _utc(cutoff)]
    if not known:
        return "NO_ROW"
    last_poll = max(_utc(row["event"]) for row in known)
    successful = [row for row in known if row["success"]]
    last_success = max((_utc(row["event"]) for row in successful), default=None)
    if last_success is not None and last_poll <= last_success:
        return "SUCCESS"
    if last_success is not None:
        return "MIXED"
    return "FAILED_WITH_PLACEHOLDER"


def test_poll_success_and_placeholders_use_their_own_arrival_buckets():
    poll_rows = [
        {"arrival": "2026-09-15T21:17:00Z", "event": "2026-09-15T21:19:00Z", "success": False, "placeholder": True},
        {"arrival": "2026-09-15T21:22:00Z", "event": "2026-09-15T21:19:00Z", "success": True, "placeholder": False},
        {"arrival": "2026-09-15T21:26:00Z", "event": "2026-09-15T21:19:00Z", "success": False, "placeholder": True},
    ]
    first_success_arrival = min(_utc(row["arrival"]) for row in poll_rows if row["success"])
    success_bucket = _arrival_bucket(first_success_arrival.isoformat())
    placeholder_buckets = Counter(_arrival_bucket(row["arrival"]) for row in poll_rows if row["placeholder"])
    early_bucket = _arrival_bucket("2026-09-15T21:17:00Z")
    late_bucket = _arrival_bucket("2026-09-15T21:26:00Z")

    assert success_bucket == _arrival_bucket("2026-09-15T21:22:00Z")
    assert placeholder_buckets == {early_bucket: 1, late_bucket: 1}
    assert placeholder_buckets.get(success_bucket, 0) == 0
    assert _known_outcome(poll_rows, "2026-09-15T21:20:00Z") == "FAILED_WITH_PLACEHOLDER"
    assert _known_outcome(poll_rows, "2026-09-15T21:25:00Z") == "SUCCESS"
    assert _known_outcome(poll_rows, "2026-09-15T21:30:00Z") == "SUCCESS"


def test_heartbeat_as_known_opal_keeps_success_and_placeholder_streams_separate():
    opal = (REPO / "observe_ingest/routes/opal/sdwan_edge_heartbeat_5m_v1.opal").read_text()

    assert "@as_known_observations <- @as_known_polls" in opal
    assert "@as_known_successes <- @as_known_polls" in opal
    assert "@as_known_placeholders <- @raw_scoped" in opal
    assert "union @as_known_successes, @as_known_placeholders" in opal
    assert "last_poll_cumulative:window(max(bucket_last_poll_ts_utc)" in opal


def test_guard_as_known_opal_does_not_classify_late_placeholders_as_new_failed_polls():
    opal = (REPO / "observe_ingest/routes/opal/qoe_collector_guard_5m_v1.opal").read_text()

    assert "@sdwan_as_known_successes" in opal
    assert "@sdwan_as_known_placeholders" in opal
    assert "last_poll_cumulative:window(max(bucket_last_poll_ts_utc)" in opal


def test_out_of_order_collection_time_stays_paired_with_latest_test_event():
    rows = [
        {"test_time": "2026-09-15T21:16:00Z", "collected_at": "2026-09-15T22:04:00Z"},
        {"test_time": "2026-09-15T21:21:00Z", "collected_at": "2026-09-15T21:50:00Z"},
    ]
    latest = max(rows, key=lambda row: _utc(row["test_time"]))

    assert latest["test_time"] == "2026-09-15T21:21:00Z"
    assert latest["collected_at"] == "2026-09-15T21:50:00Z"
    assert max(row["collected_at"] for row in rows) == "2026-09-15T22:04:00Z"


def test_late_placeholder_for_old_success_does_not_mask_newer_failed_poll():
    evidence = [
        {"poll": "success", "event": "2026-09-15T21:18:00Z", "arrival": "2026-09-15T21:18:00Z", "success": True},
        {"poll": "failure", "event": "2026-09-15T21:19:00Z", "arrival": "2026-09-15T21:19:00Z", "success": False},
        {"poll": "success", "event": "2026-09-15T21:18:00Z", "arrival": "2026-09-15T21:21:00Z", "success": False},
    ]
    cutoff = "2026-09-15T21:25:00Z"
    known = [row for row in evidence if _utc(row["arrival"]) <= _utc(cutoff)]
    last_success = max(_utc(row["event"]) for row in known if row["success"])
    last_poll_cumulative = max(_utc(row["event"]) for row in known)
    current_arrival_bucket = [row for row in known if _arrival_bucket(row["arrival"]) == _arrival_bucket(cutoff)]
    last_poll_current_bucket = max(_utc(row["event"]) for row in current_arrival_bucket)

    assert last_poll_current_bucket <= last_success
    assert last_poll_cumulative > last_success
    heartbeat_opal = (REPO / "observe_ingest/routes/opal/sdwan_edge_heartbeat_5m_v1.opal").read_text()
    guard_opal = (REPO / "observe_ingest/routes/opal/qoe_collector_guard_5m_v1.opal").read_text()
    assert "last_poll_cumulative<=last_success_cumulative" in heartbeat_opal
    assert "last_poll_cumulative>last_success_cumulative" in guard_opal


def test_link_poll_count_is_first_arrival_while_metric_samples_keep_their_arrivals():
    metric_rows = [
        {"event": "2026-09-15T21:18:00Z", "arrival": "2026-09-15T21:19:00Z", "metric": "rx_latency", "success": True},
        {"event": "2026-09-15T21:18:00Z", "arrival": "2026-09-15T21:22:00Z", "metric": "tx_jitter", "success": True},
    ]
    first_success = min(_utc(row["arrival"]) for row in metric_rows if row["success"])
    success_counts = Counter({_arrival_bucket(first_success.isoformat()): 1})
    sample_counts = Counter(_arrival_bucket(row["arrival"]) for row in metric_rows)
    link_opal = (REPO / "observe_ingest/routes/opal/sdwan_link_5m_v1.opal").read_text()
    as_known = link_opal.split("@as_known <- @as_known_link_events {", 1)[1].split("\n}", 1)[0]

    assert success_counts == {_arrival_bucket("2026-09-15T21:19:00Z"): 1}
    assert sample_counts == {
        _arrival_bucket("2026-09-15T21:19:00Z"): 1,
        _arrival_bucket("2026-09-15T21:22:00Z"): 1,
    }
    assert "@as_known_link_polls <- @raw_links" in link_opal
    assert "n_link_success_polls:sum" in as_known
    assert "count_distinct_exact" not in as_known


def test_guard_failure_stays_stale_across_empty_buckets_for_both_modes():
    last_success = _utc("2026-09-15T21:18:00Z")
    last_failed_poll = _utc("2026-09-15T21:19:00Z")
    ticks = (_utc("2026-09-15T21:20:00Z"), _utc("2026-09-15T21:25:00Z"))
    stale = [
        (tick - last_success).total_seconds() > 450 or last_failed_poll > last_success
        for tick in ticks
    ]
    guard_opal = (REPO / "observe_ingest/routes/opal/qoe_collector_guard_5m_v1.opal").read_text()

    assert (ticks[-1] - last_success).total_seconds() == 420
    assert stale == [True, True]
    assert guard_opal.count("last_poll_cumulative>last_success_cumulative") == 2
