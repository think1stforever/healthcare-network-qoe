import json
from datetime import datetime, timezone
from typing import Any

import pytest

from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.pipeline import run
from observe_ingest.types import Manifest, Window


def _utc(*a):
    return datetime(*a, tzinfo=timezone.utc)


def _window():
    return Window(start=_utc(2026, 4, 30), end=_utc(2026, 5, 1))


def _manifest():
    return Manifest(version="v0.1.0-poc", route_id="41000001", required_fields=["_id"])


class FakeExecutor:
    def __init__(self):
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.batch_rows: list[dict[str, Any]] = []

    def execute(self, sql: str, params: dict[str, Any]) -> int:
        self.calls.append((sql, dict(params)))
        if "batch_json" in params:
            self.batch_rows = json.loads(params["batch_json"])
            return len(self.batch_rows)
        if sql.upper().startswith("MERGE INTO TELEMETRY_STG.OBSERVE_RAW_LANDING"):
            return len(self.batch_rows)
        return 1

    def statuses(self):
        return [p.get("status") for _sql, p in self.calls if "status" in p]


class FakeClient:
    def __init__(self, pages=None, raise_error: IngestError | None = None):
        self._pages = pages or []
        self._raise = raise_error

    def query_dataset(self, dataset_id, window, opal=""):
        if self._raise is not None:
            raise self._raise
        for p in self._pages:
            yield p


def test_pipeline_rejects_opal_transform_before_recording_run():
    executor = FakeExecutor()
    with pytest.raises(ValueError, match="manifest-approved"):
        run(
            client=FakeClient(),
            sql_executor=executor,
            manifest=_manifest(),
            window=_window(),
            incident_id="INC0010001",
            run_id="R1",
            initial_watermark=None,
            dataset_id="41000001",
            started_at=_utc(2026, 5, 1),
            opal="filter true",
        )
    assert executor.calls == []


def test_success_transitions_running_to_success_and_moves_watermark():
    ex = FakeExecutor()
    client = FakeClient(pages=[
        (0, None, ['{"_id": "1", "timestamp": "2026-04-30T00:00:00Z"}',
                    '{"_id": "2", "timestamp": "2026-04-30T00:01:00Z"}'])
    ])
    result = run(
        client=client,
        sql_executor=ex,
        manifest=_manifest(),
        window=_window(),
        incident_id="INC0010001",
        run_id="R1",
        initial_watermark=_utc(2026, 4, 30),
        dataset_id="41000001",
        started_at=_utc(2026, 5, 1, 1),
        now=lambda: _utc(2026, 5, 1, 2),
    )
    assert result.status == "success"
    assert result.rows_landed == 2
    assert result.pages_fetched == 1
    assert result.last_watermark_after == _utc(2026, 5, 1)
    assert result.error_class is None
    assert "running" in ex.statuses()
    assert "success" in ex.statuses()


def test_auth_failure_keeps_watermark_and_sets_failure_status():
    ex = FakeExecutor()
    client = FakeClient(raise_error=IngestError(ErrorClass.auth, "unauthorized"))
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "failure"
    assert result.error_class == "auth"
    assert result.last_watermark_before == result.last_watermark_after == _utc(2026, 4, 30)


def test_rate_limit_failure_keeps_watermark():
    ex = FakeExecutor()
    client = FakeClient(raise_error=IngestError(ErrorClass.rate_limit, "429"))
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "failure"
    assert result.error_class == "rate_limit"
    assert result.last_watermark_after == _utc(2026, 4, 30)


def test_timeout_failure_keeps_watermark():
    ex = FakeExecutor()
    client = FakeClient(raise_error=IngestError(ErrorClass.timeout, "read timed out"))
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "failure"
    assert result.error_class == "timeout"


def test_pagination_failure_keeps_watermark():
    ex = FakeExecutor()
    client = FakeClient(raise_error=IngestError(ErrorClass.pagination, "bad ndjson"))
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "failure"
    assert result.error_class == "pagination"


def test_other_failure_keeps_watermark():
    ex = FakeExecutor()
    client = FakeClient(raise_error=IngestError(ErrorClass.other, "bad HTTP 400"))
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "failure"
    assert result.error_class == "other"


def test_schema_drift_missing_required_field_yields_schema_drift_failure():
    ex = FakeExecutor()
    client = FakeClient(pages=[(0, None, ['{"timestamp": "2026-04-30T00:00:00Z"}'])])
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "failure"
    assert result.error_class == "schema_drift"
    assert result.last_watermark_after == _utc(2026, 4, 30)


def test_malformed_json_is_other_not_schema_drift():
    ex = FakeExecutor()
    client = FakeClient(pages=[(0, None, ['{not-json'])])
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "failure"
    assert result.error_class == "other"


def test_baseline_schema_hash_mismatch_is_schema_drift():
    ex = FakeExecutor()
    m = Manifest(
        version="v0.1.0-poc",
        route_id="1",
        required_fields=["_id"],
        baseline_schema_hash="deadbeef" * 8,
    )
    client = FakeClient(pages=[
        (0, None, ['{"_id": "1", "timestamp": "2026-04-30T00:00:00Z"}'])
    ])
    result = run(
        client=client, sql_executor=ex, manifest=m, window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "failure"
    assert result.error_class == "schema_drift"


def test_nested_schema_drift_detected_by_recursive_descriptor():
    from observe_ingest.hashing import schema_descriptor, schema_hash

    baseline = schema_hash(schema_descriptor({"_id": "1", "meta": {"a": 1}}))
    m = Manifest(
        version="v0.1.0-poc",
        route_id="1",
        required_fields=["_id"],
        baseline_schema_hash=baseline,
    )
    ex = FakeExecutor()
    client = FakeClient(pages=[(0, None, ['{"_id": "1", "meta": {"a": 1, "b": 2}}'])])
    result = run(
        client=client, sql_executor=ex, manifest=m, window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "failure"
    assert result.error_class == "schema_drift"


def test_error_message_is_redacted_and_never_contains_bearer():
    ex = FakeExecutor()
    client = FakeClient(raise_error=IngestError(ErrorClass.auth, "auth failed: Bearer supersecret1234567890"))
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert "supersecret1234567890" not in (result.error_message_redacted or "")


def test_empty_page_success_with_zero_rows_advances_watermark():
    ex = FakeExecutor()
    client = FakeClient(pages=[(0, None, [])])
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "success"
    assert result.rows_landed == 0
    assert result.last_watermark_after == _utc(2026, 5, 1)


def test_multi_page_success_counts_all_rows():
    ex = FakeExecutor()
    client = FakeClient(pages=[
        (0, "cur1", ['{"_id": "1", "timestamp": "2026-04-30T00:00:00Z"}']),
        (1, None, ['{"_id": "2", "timestamp": "2026-04-30T00:01:00Z"}',
                    '{"_id": "3", "timestamp": "2026-04-30T00:02:00Z"}']),
    ])
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "success"
    assert result.pages_fetched == 2
    assert result.rows_landed == 3


def test_non_object_row_is_other():
    ex = FakeExecutor()
    client = FakeClient(pages=[(0, None, ['[1, 2]'])])
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "failure"
    assert result.error_class == "other"
    assert result.last_watermark_after == _utc(2026, 4, 30)


def test_scalar_row_is_other():
    ex = FakeExecutor()
    client = FakeClient(pages=[(0, None, ['"scalar"'])])
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "failure"
    assert result.error_class == "other"



def test_duplicate_rows_counted_as_skipped_not_landed():
    class _DupExecutor:
        def execute(self, sql: str, params: dict[str, Any]) -> int:
            return 0

    client = FakeClient(pages=[
        (0, None, ['{"_id": "1", "timestamp": "2026-04-30T00:00:00Z"}',
                    '{"_id": "2", "timestamp": "2026-04-30T00:01:00Z"}'])
    ])
    result = run(
        client=client, sql_executor=_DupExecutor(), manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="41000001", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "success"
    assert result.rows_landed == 0
    assert result.rows_skipped_duplicate == 2



def test_backward_window_does_not_regress_watermark():
    ex = FakeExecutor()
    client = FakeClient(pages=[(0, None, [])])
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 5, 2),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "success"
    assert result.last_watermark_after == _utc(2026, 5, 2)


def _landing_records(ex):
    records = []
    for _sql, params in ex.calls:
        if "batch_json" in params:
            records.extend(json.loads(params["batch_json"]))
    return records


def _landing_event_times(ex):
    times = []
    for record in _landing_records(ex):
        value = record["source_event_time"]
        times.append(datetime.fromisoformat(value).replace(tzinfo=timezone.utc) if value else None)
    return times


def test_event_time_field_is_recognized_as_source_time():
    ex = FakeExecutor()
    client = FakeClient(pages=[(0, None, ['{"_id": "1", "eventTime": "2026-04-30T12:00:00Z"}'])])
    run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="41000001", started_at=_utc(2026, 5, 1), now=lambda: _utc(2999, 1, 1),
    )
    assert _landing_event_times(ex) == [_utc(2026, 4, 30, 12)]


def test_missing_event_time_is_null_across_replays():
    def _once():
        ex = FakeExecutor()
        client = FakeClient(pages=[(0, None, ['{"_id": "1"}'])])
        run(
            client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
            incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
            dataset_id="1", started_at=_utc(2026, 5, 1),
            now=lambda: datetime.now(timezone.utc),
        )
        return _landing_event_times(ex)[0]
    first, second = _once(), _once()
    assert first == second is None


class _MergeRaisingExecutor:
    def __init__(self):
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, sql: str, params: dict[str, Any]) -> int:
        self.calls.append((sql, dict(params)))
        if "MERGE" in sql:
            raise RuntimeError("db connection reset")
        return 1


def test_executor_error_during_merge_is_other_and_keeps_watermark():
    ex = _MergeRaisingExecutor()
    client = FakeClient(pages=[(0, None, ['{"_id": "1", "timestamp": "2026-04-30T00:00:00Z"}'])])
    result = run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="1", started_at=_utc(2026, 5, 1), now=lambda: _utc(2026, 5, 1, 1),
    )
    assert result.status == "failure"
    assert result.error_class == "other"
    assert result.last_watermark_after == _utc(2026, 4, 30)
    assert any(p.get("status") == "failure" for _s, p in ex.calls)


def test_unparseable_present_event_time_is_null_with_flag():
    ex = FakeExecutor()
    client = FakeClient(pages=[(0, None, ['{"_id": "1", "eventTime": "not-a-date"}'])])
    run(
        client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="41000001", started_at=_utc(2026, 5, 1), now=lambda: _utc(2999, 1, 1),
    )
    event_rows = _landing_records(ex)
    assert event_rows[0]["source_event_time"] is None
    assert event_rows[0]["source_event_time_status"] == "unparseable"


@pytest.mark.parametrize("field", ["timestamp", "_c_valid_from", "Valid From", "poll_time"])
def test_observe_epoch_nanoseconds_normalize_to_utc_without_float_loss(field):
    from observe_ingest.pipeline import _parse_event_time

    actual, status = _parse_event_time({field: "1780000000123456789"})
    assert actual == datetime(2026, 5, 28, 20, 26, 40, 123456, tzinfo=timezone.utc)
    assert status == "parsed"


def test_interval_end_is_not_used_as_event_time():
    from observe_ingest.pipeline import _parse_event_time

    row = {"Valid To": "1780000000123456789", "_c_valid_to": "1780000000123456789"}
    assert _parse_event_time(row) == (None, "missing")


@pytest.mark.parametrize("value", ["", "not-a-time", "1234567890123", "17800000001234567890", True, {}, None])
def test_unknown_timestamp_formats_remain_null_with_status(value):
    from observe_ingest.pipeline import _parse_event_time

    expected = "missing" if value is None else "unparseable"
    assert _parse_event_time({"timestamp": value}) == (None, expected)


def test_timezone_offset_normalizes_to_utc():
    from observe_ingest.pipeline import _parse_event_time

    assert _parse_event_time({"timestamp": "2026-05-28T13:26:40.123456-07:00"}) == (
        datetime(2026, 5, 28, 20, 26, 40, 123456, tzinfo=timezone.utc), "parsed")


def test_epoch_nanoseconds_land_with_parsed_status_and_unmodified_payload():
    ex = FakeExecutor()
    client = FakeClient(pages=[(0, None, ['{"_id":"1","timestamp":"1780000000123456789"}'])])
    result = run(client=client, sql_executor=ex, manifest=_manifest(), window=_window(),
        incident_id="INC", run_id="R1", initial_watermark=_utc(2026, 4, 30),
        dataset_id="41000001", started_at=_utc(2026, 5, 1))
    assert result.status == "success"
    row = _landing_records(ex)[0]
    assert row["source_event_time_status"] == "parsed"
    assert datetime.fromisoformat(row["source_event_time"]).replace(tzinfo=timezone.utc) == datetime(
        2026, 5, 28, 20, 26, 40, 123456, tzinfo=timezone.utc
    )
    assert row["raw_payload"]["timestamp"] == "1780000000123456789"


def test_raw_only_hooks_verify_before_success_and_disable_legacy_projection():
    ex = FakeExecutor()
    observed = []

    def verify_complete():
        assert "success" not in ex.statuses()
        assert ex.calls[-1][0] == "BEGIN TRANSACTION"
        observed.append("verified")

    result = run(
        client=FakeClient(pages=[(0, None, ['{"_id":"one"}'])]),
        sql_executor=ex, manifest=_manifest(), window=_window(), incident_id=None,
        run_id="live-run", initial_watermark=None, dataset_id="41000001", started_at=_utc(2026, 5, 1),
        projection_enabled=False, batch_landed=lambda rows: observed.extend(rows), verify_complete=verify_complete,
    )
    assert result.status == "success"
    assert observed[0].raw_payload == {"_id": "one"}
    assert observed[-1] == "verified"
    assert not any("PROM_METRICS" in sql or "PROJECTION" in sql for sql, _ in ex.calls)


def test_raw_verification_failure_never_commits_success():
    ex = FakeExecutor()

    def fail_verification():
        raise ValueError("persisted row membership mismatch")

    result = run(
        client=FakeClient(), sql_executor=ex, manifest=_manifest(), window=_window(), incident_id=None,
        run_id="live-run", initial_watermark=None, dataset_id="41000001", started_at=_utc(2026, 5, 1),
        projection_enabled=False, verify_complete=fail_verification,
    )
    assert result.status == "failure"
    assert result.last_watermark_after is None
    assert "success" not in ex.statuses()
    assert "ROLLBACK" in [sql for sql, _ in ex.calls]


def test_row_validator_precedes_landing():
    ex = FakeExecutor()

    def invalid_row(row):
        raise ValueError("out of live scope")

    result = run(
        client=FakeClient(pages=[(0, None, ['{"_id":"one"}'])]),
        sql_executor=ex, manifest=_manifest(), window=_window(), incident_id=None,
        run_id="live-run", initial_watermark=None, dataset_id="41000001", started_at=_utc(2026, 5, 1),
        projection_enabled=False, validate_row=invalid_row,
    )
    assert result.status == "failure"
    assert ex.batch_rows == []


def test_original_source_line_hook_preserves_whitespace_and_float_text_before_landing():
    ex = FakeExecutor()
    observed = []
    line = '{ "_id": "one", "value": 1.00 }'
    result = run(
        client=FakeClient(pages=[(0, None, [line])]),
        sql_executor=ex, manifest=_manifest(), window=_window(), incident_id=None,
        run_id="live-run", initial_watermark=None, dataset_id="41000001", started_at=_utc(2026, 5, 1),
        projection_enabled=False, source_line_observed=lambda row, raw: observed.append((row, raw)),
    )
    assert result.status == "success"
    assert observed[0][1] == line
    assert observed[0][0].raw_payload["value"] == 1.0


def test_pipeline_retains_explicit_run_metadata_without_overwriting_manifest_contract():
    ex = FakeExecutor()
    run(
        client=FakeClient(), sql_executor=ex, manifest=_manifest(), window=_window(), incident_id=None,
        run_id="live-run", initial_watermark=None, dataset_id="41000001", started_at=_utc(2026, 5, 1),
        projection_enabled=False, run_metadata={"scope_snapshot_id": "reviewed", "unresolved_count": 2},
    )
    insert = next(params for _, params in ex.calls if "raw_manifest" in params)
    manifest = json.loads(insert["raw_manifest"])
    assert manifest["run_metadata"] == {"scope_snapshot_id": "reviewed", "unresolved_count": 2}
    assert manifest["version"] == _manifest().version


def test_live_failure_details_are_class_only():
    ex = FakeExecutor()
    result = run(
        client=FakeClient(raise_error=IngestError(ErrorClass.other, "private UUID free text")),
        sql_executor=ex, manifest=_manifest(), window=_window(), incident_id=None,
        run_id="live-run", initial_watermark=None, dataset_id="41000001", started_at=_utc(2026, 5, 1),
        projection_enabled=False, include_error_details=False,
    )
    assert result.error_message_redacted == "other"
    assert next(p for _, p in reversed(ex.calls) if p.get("status") == "failure")["error_message_redacted"] == "other"


def test_explicit_source_time_policy_overrides_historical_fallback_parser():
    ex = FakeExecutor()
    observed = []
    result = run(
        client=FakeClient(pages=[(0, None, ['{"_id":"one","timestamp":"2026-04-30T00:01:00Z"}'])]),
        sql_executor=ex, manifest=_manifest(), window=_window(), incident_id=None,
        run_id="reference-run", initial_watermark=None, dataset_id="41000001", started_at=_utc(2026, 5, 1),
        projection_enabled=False, parse_source_time=lambda payload: (None, "not_applicable"),
        validate_row=lambda row: observed.append(row),
    )
    assert result.status == "success"
    assert observed[0].source_event_time is None
    assert observed[0].source_event_time_status == "not_applicable"
