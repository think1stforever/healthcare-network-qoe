import json
from datetime import datetime, timezone

import pytest

from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.pipeline import MAX_LANDING_BATCH_BYTES, run
from observe_ingest.snowflake_sql import build_landing_batch_merge
from observe_ingest.types import Manifest, Window

START = datetime(2026, 11, 18, tzinfo=timezone.utc)
END = datetime(2026, 11, 18, 0, 5, tzinfo=timezone.utc)


class ExportClient:
    def __init__(self, rows, events, fail=False):
        self.rows = rows
        self.events = events
        self.fail = fail

    def query_dataset(self, dataset_id, window, opal="", **kwargs):
        for index, row in enumerate(self.rows):
            yield index, None, [json.dumps(row)]
        if self.fail:
            raise IngestError(ErrorClass.partial, "export row cap reached")
        self.events.append("export_complete")


class RecordingExecutor:
    def __init__(self, events, *, fail=None, affected="actual"):
        self.events = events
        self.fail = fail
        self.affected = affected
        self.calls = []
        self.staged = {}
        self.landed = set()
        self.batch_lengths = []

    def execute(self, sql, params):
        self.calls.append((sql, dict(params)))
        if "batch_json" in params:
            self.events.append("stage")
            if self.fail == "stage":
                raise RuntimeError("stage failed")
            rows = json.loads(params["batch_json"])
            self.staged[params["batch_sequence"]] = rows
            self.batch_lengths.append(len(rows))
            return len(rows)
        if sql.startswith("MERGE INTO TELEMETRY_STG.OBSERVE_RAW_LANDING"):
            self.events.append("merge")
            if self.fail == "merge":
                raise RuntimeError("merge failed")
            batches = ([self.staged[params["batch_sequence"]]] if "batch_sequence" in params
                       else self.staged.values())
            keys = {row["landing_key"] for batch in batches for row in batch}
            inserted = len(keys - self.landed)
            self.landed.update(keys)
            return inserted if self.affected == "actual" else self.affected
        if sql.startswith("MERGE INTO"):
            self.events.append("projection")
        if sql.startswith("DROP TABLE"):
            self.events.append("drop")
            if self.fail == "drop":
                raise RuntimeError("cleanup failed")
        if sql in {"BEGIN TRANSACTION", "COMMIT", "ROLLBACK"}:
            self.events.append(sql)
        if params.get("status") in {"success", "failure"}:
            self.events.append(params["status"])
        return 1


def execute_run(executor, client, **kwargs):
    return run(
        client=client, sql_executor=executor,
        manifest=Manifest(version="test", route_id="41000001", required_fields=["_id"]),
        window=Window(start=START, end=END), incident_id=None, run_id="bulk-run",
        initial_watermark=START, dataset_id="41000001", started_at=END, now=lambda: END,
        **kwargs,
    )


def test_bulk_merge_stages_and_notifies_each_batch_before_one_merge_and_verification():
    events = []
    executor = RecordingExecutor(events)
    observed = []
    client = ExportClient(({"_id": str(index)} for index in range(7)), events)

    def batch_landed(rows):
        assert events[-1] == "stage"
        assert not executor.landed
        observed.append(len(rows))
        events.append("callback")

    def verify_complete():
        assert len(executor.landed) == 7
        assert events[-1] == "BEGIN TRANSACTION"
        events.append("verify")

    result = execute_run(executor, client, merge_after_export=True, batch_size=2,
                         batch_landed=batch_landed, verify_complete=verify_complete)

    assert result.status == "success"
    assert (result.rows_landed, result.rows_skipped_duplicate) == (7, 0)
    assert observed == [2, 2, 2, 1]
    assert events == ["stage", "callback", "stage", "callback", "stage", "callback",
                      "export_complete", "stage", "callback", "merge", "drop",
                      "BEGIN TRANSACTION", "verify", "projection", "success", "COMMIT"]
    merge_params = [params for sql, params in executor.calls
                    if sql.startswith("MERGE INTO TELEMETRY_STG.OBSERVE_RAW_LANDING")]
    assert merge_params == [{}]


def test_bulk_merge_counts_duplicates_across_batches_against_total_exported():
    events = []
    executor = RecordingExecutor(events)
    client = ExportClient(({"_id": value} for value in ("a", "b", "a", "c", "b")), events)
    result = execute_run(executor, client, merge_after_export=True, batch_size=2)
    assert result.status == "success"
    assert (result.rows_landed, result.rows_skipped_duplicate) == (3, 2)
    assert events.count("merge") == 1


@pytest.mark.parametrize("affected", [-1, 8, None, 1.0, True])
def test_bulk_merge_rejects_invalid_total_affected_count_without_verification_or_projection(affected):
    events = []
    executor = RecordingExecutor(events, affected=affected)
    client = ExportClient(({"_id": str(index)} for index in range(7)), events)
    result = execute_run(executor, client, merge_after_export=True, batch_size=2,
                         verify_complete=lambda: events.append("receipt"))
    assert result.status == "failure"
    assert result.last_watermark_after == START
    assert "receipt" not in events
    assert "projection" not in events
    assert "COMMIT" not in events
    assert events[-2:] == ["drop", "failure"]


@pytest.mark.parametrize("failure", ["cap", "stage", "callback", "merge", "drop", "verify"])
def test_bulk_failures_do_not_verify_or_project_or_advance_watermark(failure):
    events = []
    executor = RecordingExecutor(events, fail=failure)
    client = ExportClient(({"_id": str(index)} for index in range(4)), events, fail=failure == "cap")

    def batch_landed(rows):
        events.append("callback")
        if failure == "callback":
            raise ValueError("membership failed")

    def verify_complete():
        events.append("verify")
        if failure == "verify":
            raise ValueError("persisted payload mismatch")
        events.append("receipt")

    result = execute_run(executor, client, merge_after_export=True, batch_size=2,
                         batch_landed=batch_landed, verify_complete=verify_complete)
    assert result.status == "failure"
    assert result.last_watermark_after == START
    assert "receipt" not in events
    assert "projection" not in events
    assert "COMMIT" not in events
    assert "success" not in events
    assert "drop" in events
    if failure in {"cap", "stage", "callback"}:
        assert "merge" not in events
        assert result.rows_landed == 0
    if failure != "verify":
        assert "verify" not in events
    else:
        assert "ROLLBACK" in events


def test_bulk_empty_export_can_verify_empty_without_a_merge():
    events = []
    executor = RecordingExecutor(events)
    result = execute_run(executor, ExportClient([], events), merge_after_export=True,
                         projection_enabled=False, verify_complete=lambda: events.append("empty_receipt"))
    assert result.status == "success"
    assert (result.rows_landed, result.rows_skipped_duplicate) == (0, 0)
    assert "merge" not in events
    assert events.index("empty_receipt") < events.index("success")


def test_historical_default_preserves_500_row_merges_and_post_merge_callbacks():
    events = []
    executor = RecordingExecutor(events)
    client = ExportClient(({"_id": str(index)} for index in range(501)), events)

    def batch_landed(rows):
        assert events[-1] == "merge"
        events.append("callback")

    result = execute_run(executor, client, batch_landed=batch_landed, projection_enabled=False)
    assert result.status == "success"
    assert executor.batch_lengths == [500, 1]
    assert events.count("merge") == 2
    assert events[:3] == ["stage", "merge", "callback"]


def test_bulk_5000_row_batches_keep_existing_four_mib_flush_threshold():
    events = []
    executor = RecordingExecutor(events)
    payload = "x" * (MAX_LANDING_BATCH_BYTES // 4)
    client = ExportClient(({"_id": str(index), "value": payload} for index in range(6)), events)
    result = execute_run(executor, client, merge_after_export=True, batch_size=5000, projection_enabled=False)
    assert result.status == "success"
    assert executor.batch_lengths == [4, 2]
    assert events.count("merge") == 1


@pytest.mark.parametrize("aggregate_grain", [(), ("edge_id", "site_code")])
def test_all_batches_sql_deduplicates_whole_stage_and_preserves_aggregate_match(aggregate_grain):
    sql = build_landing_batch_merge("TELEMETRY_STG", "OBSERVE_RAW_LANDING", "QOE_STAGE_TEST",
                                    aggregate_grain=aggregate_grain, all_batches=True)
    assert "%(batch_sequence)s" not in sql
    assert "FROM TELEMETRY_STG.QOE_STAGE_TEST" in sql
    assert "QUALIFY ROW_NUMBER() OVER (PARTITION BY landing_key" in sql
    assert "WHEN MATCHED" not in sql
    for field in aggregate_grain:
        assert f'tgt.raw_payload:"{field}" IS NOT DISTINCT FROM src.raw_payload:"{field}"' in sql


def test_default_sql_keeps_batch_filter_and_all_batches_rejects_unsafe_identifiers():
    sql = build_landing_batch_merge("TELEMETRY_STG", "OBSERVE_RAW_LANDING", "QOE_STAGE_TEST")
    assert "WHERE batch_sequence = %(batch_sequence)s" in sql
    with pytest.raises(ValueError, match="unsafe"):
        build_landing_batch_merge("TELEMETRY_STG", "OBSERVE_RAW_LANDING", "bad;name", all_batches=True)
    with pytest.raises(ValueError, match="unsafe"):
        build_landing_batch_merge("TELEMETRY_STG", "OBSERVE_RAW_LANDING", "QOE_STAGE_TEST",
                                  aggregate_grain=("bad;name",), all_batches=True)
