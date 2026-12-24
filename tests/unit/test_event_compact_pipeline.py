import hashlib
import json
from datetime import datetime, timezone
from typing import Any

import pytest

from observe_ingest.event_compact import compact_event_context_prefix, compact_event_row_json, compact_object_json
from observe_ingest.event_compact_sql import build_event_compact_member_insert
from observe_ingest.pipeline import LANDING_BATCH_SIZE, MAX_LANDING_BATCH_BYTES, run
from observe_ingest.types import Manifest, Window


def _utc(*values):
    return datetime(*values, tzinfo=timezone.utc)


def _window():
    return Window(_utc(2026, 4, 30), _utc(2026, 5, 1))


def _manifest():
    return Manifest(version="event-v1", route_id="41000001", required_fields=[])


class FakeExecutor:
    def __init__(self):
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.batch_rows: list[dict[str, Any]] = []

    def execute(self, sql: str, params: dict[str, Any]) -> int:
        self.calls.append((sql, dict(params)))
        if "batch_json" in params:
            envelope = json.loads(params["batch_json"])
            rows = envelope["rows"] if isinstance(envelope, dict) else envelope
            self.batch_rows.extend(rows)
            return len(rows)
        if sql.startswith("MERGE INTO TELEMETRY_STG.OBSERVE_RAW_LANDING"):
            return len(self.batch_rows)
        return 1


class FakeClient:
    def __init__(self, pages):
        self.pages = pages

    def query_dataset(self, dataset_id, window, opal="", *, manifest=None):
        yield from self.pages


class EncodeTrackingString(str):
    def __new__(cls, value):
        instance = super().__new__(cls, value)
        instance.encode_called = False
        return instance

    def encode(self, *args, **kwargs):
        self.encode_called = True
        return super().encode(*args, **kwargs)


def _run_compact(executor, pages, *, batch_size=LANDING_BATCH_SIZE, run_id="R-COMPACT",
                 callbacks=None, **options):
    callbacks = callbacks or {}
    return run(
        client=FakeClient(pages),
        sql_executor=executor,
        manifest=_manifest(),
        window=_window(),
        incident_id="INC-COMPACT",
        run_id=run_id,
        initial_watermark=None,
        dataset_id="41000001",
        started_at=_utc(2026, 5, 1, 1),
        now=lambda: _utc(2026, 5, 1, 2),
        batch_size=batch_size,
        projection_enabled=False,
        merge_after_export=True,
        compact_event=True,
        source_line_observed=callbacks.get(
            "source_line_observed", lambda _row, line: hashlib.sha256(line.encode()).hexdigest(),
        ),
        batch_landed=callbacks.get("batch_landed", lambda _rows: None),
        stage_complete=callbacks.get("stage_complete", lambda _stage: None),
        verify_complete=callbacks.get("verify_complete", lambda: None),
        **options,
    )


def _stage_inserts(executor):
    return [(sql, params) for sql, params in executor.calls if "batch_json" in params]


def _compact_inserts(executor):
    return [(sql, params) for sql, params in _stage_inserts(executor) if '"context"' in params["batch_json"]]


def test_compact_json_byte_measurement_is_exact_for_unicode_and_escapes():
    value = {"unicode": "café 🛰", "escaped": '\"\\\n\t\u0000', "empty": None, "count": 1, "ready": True}
    encoded, encoded_size = compact_object_json(value, max_bytes=1024)
    assert json.loads(encoded) == value
    assert len(encoded.encode("utf-8")) == encoded_size
    context_prefix, base_bytes = compact_event_context_prefix({"run_id": "r"}, max_bytes=1024)
    assert context_prefix == '{"context":{"run_id":"r"},"rows":['
    row = {"source_payload_json": "{\"x\":1}", "source_event_key": None, "source_ordinal": 0}
    row_text, row_size = compact_event_row_json(row, max_bytes=1024)
    assert len(row_text.encode("utf-8")) == row_size
    assert base_bytes + row_size + 1 <= 1024
    with pytest.raises(ValueError, match="compact JSON exceeds"):
        compact_object_json(value, max_bytes=encoded_size - 1)


def test_compact_stage_preserves_exact_source_bytes_and_hands_off_before_drop():
    executor = FakeExecutor()
    lines = [
        '{ "x" : 0.10000000000000001, "text":"café 🛰", "escaped":"\\\"" }',
        '{"x":null,"text":"line\\n\\t\\u0000"}',
    ]
    order = []
    source_keys = []

    def observe(row, line):
        key = hashlib.sha256(line.encode("utf-8")).hexdigest()
        source_keys.append((row.landing_key, line))
        return key

    def batch_landed(rows):
        order.append(("batch_landed", len(rows)))

    def stage_complete(stage_table):
        order.append(("stage_complete", stage_table, len(executor.calls)))

    def verify_complete():
        order.append(("verify_complete", None))

    result = _run_compact(
        executor,
        [(0, "cursor-0", lines)],
        batch_size=10,
        callbacks={"source_line_observed": observe, "batch_landed": batch_landed,
                   "stage_complete": stage_complete, "verify_complete": verify_complete},
    )

    assert result.status == "success"
    inserts = _compact_inserts(executor)
    assert len(inserts) == 1
    insert_sql, params = inserts[0]
    envelope = json.loads(params["batch_json"])
    assert list(envelope) == ["context", "rows"]
    assert envelope["context"]["run_id"] == "R-COMPACT"
    assert envelope["context"]["route_id"] == "41000001"
    assert [row["source_payload_json"] for row in envelope["rows"]] == lines
    assert [row["source_ordinal"] for row in envelope["rows"]] == [0, 1]
    assert [row["page_cursor"] for row in envelope["rows"]] == ["cursor-0", "cursor-0"]
    assert [row["source_event_key"] for row in envelope["rows"]] == [
        hashlib.sha256(line.encode("utf-8")).hexdigest() for line in lines
    ]
    assert set(envelope["rows"][0]) == {
        "landing_key", "source_event_time", "source_event_time_status", "retrieval_time", "page_index",
        "page_cursor", "payload_hash", "schema_hash", "source_payload_json", "source_event_key", "source_ordinal",
    }
    assert "raw_payload" not in envelope["rows"][0]
    assert len(params["batch_json"].encode("utf-8")) <= MAX_LANDING_BATCH_BYTES
    assert "%(batch_sequence)s" in insert_sql
    assert len(executor.batch_rows) == 2
    assert [item[0] for item in order] == ["batch_landed", "stage_complete", "verify_complete"]

    sqls = [sql for sql, _ in executor.calls]
    merge_index = next(
        i for i, sql in enumerate(sqls) if sql.startswith("MERGE INTO TELEMETRY_STG.OBSERVE_RAW_LANDING")
    )
    drop_index = next(i for i, sql in enumerate(sqls) if sql.startswith("DROP TABLE IF EXISTS TELEMETRY_STG."))
    assert order[1][1] in sqls[drop_index]
    assert merge_index < order[1][2]
    assert order[1][2] <= drop_index
    assert any("QOE_LIVE_RAW_MEMBER" in sql for sql, _ in executor.calls) is False


def test_compact_byte_bound_flushes_before_appending_a_row_that_would_overflow():
    executor = FakeExecutor()
    value = "x" * 2_200_000
    lines = [json.dumps({"value": value}, separators=(",", ":")) for _ in range(2)]
    result = _run_compact(executor, [(0, None, lines)], batch_size=LANDING_BATCH_SIZE)
    assert result.status == "success"
    binds = [params["batch_json"] for _, params in _compact_inserts(executor)]
    assert len(binds) == 2
    assert all(len(bind.encode("utf-8")) <= MAX_LANDING_BATCH_BYTES for bind in binds)
    assert [json.loads(bind)["rows"][0]["source_ordinal"] for bind in binds] == [0, 1]


def test_byte_bound_flush_precedes_observation_of_same_original_again():
    executor = FakeExecutor()
    line = json.dumps({"value": "x" * 2_200_000}, separators=(",", ":"))
    events = []

    def observe(row, original):
        events.append(("observe", row.landing_key, original))
        return hashlib.sha256(original.encode("utf-8")).hexdigest()

    def batch_landed(rows):
        events.append(("batch_landed", [row.landing_key for row in rows]))

    result = _run_compact(
        executor,
        [(0, None, [line, line])],
        batch_size=10,
        callbacks={"source_line_observed": observe, "batch_landed": batch_landed},
    )

    assert result.status == "success"
    assert [event[0] for event in events] == ["observe", "batch_landed", "observe", "batch_landed"]
    assert events[0][1] == events[2][1]
    assert events[0][2] == events[2][2] == line
    binds = [params["batch_json"] for _, params in _compact_inserts(executor)]
    assert len(binds) == 2
    assert all(len(bind.encode("utf-8")) <= MAX_LANDING_BATCH_BYTES for bind in binds)
    assert [json.loads(bind)["rows"][0]["source_ordinal"] for bind in binds] == [0, 1]


def test_compact_single_row_whose_json_bind_expands_past_limit_fails_cleanly():
    executor = FakeExecutor()
    line = json.dumps({"value": chr(92) * 1_200_000}, separators=(",", ":"))
    assert len(line.encode("utf-8")) < MAX_LANDING_BATCH_BYTES
    result = _run_compact(executor, [(0, None, [line])])
    assert result.status == "failure"
    assert "compact Event source row exceeds" in (result.error_message_redacted or "")
    assert _compact_inserts(executor) == []
    assert not any(sql.startswith("MERGE INTO TELEMETRY_STG.OBSERVE_RAW_LANDING") for sql, _ in executor.calls)
    assert not any(sql == "BEGIN TRANSACTION" for sql, _ in executor.calls)


def test_oversized_original_is_rejected_before_pipeline_utf8_encode():
    executor = FakeExecutor()
    line = EncodeTrackingString("x" * (MAX_LANDING_BATCH_BYTES + 1))
    result = _run_compact(executor, [(0, None, [line])])
    assert result.status == "failure"
    assert line.encode_called is False
    assert "compact Event source row exceeds" in (result.error_message_redacted or "")
    assert _compact_inserts(executor) == []
    assert not any(sql == "BEGIN TRANSACTION" for sql, _ in executor.calls)


def test_oversized_page_cursor_is_rejected_before_line_utf8_encode():
    executor = FakeExecutor()
    line = EncodeTrackingString('{"x":1}')
    cursor = "c" * (MAX_LANDING_BATCH_BYTES + 1)
    result = _run_compact(executor, [(0, cursor, [line])])
    assert result.status == "failure"
    assert line.encode_called is False
    assert "compact Event cursor exceeds" in (result.error_message_redacted or "")
    assert _compact_inserts(executor) == []


def test_compact_context_is_bounded_before_run_insert_and_run_id_hash_encode():
    executor = FakeExecutor()
    line = EncodeTrackingString('{"x":1}')
    with pytest.raises(ValueError, match="compact Event context field exceeds"):
        _run_compact(executor, [(0, None, [line])], run_id="r" * (MAX_LANDING_BATCH_BYTES + 1))
    assert line.encode_called is False
    assert executor.calls == []


def test_empty_compact_export_still_completes_handoff_before_stage_drop():
    executor = FakeExecutor()
    order = []
    result = _run_compact(
        executor, [(0, None, [])],
        callbacks={"stage_complete": lambda stage: order.append(("stage_complete", stage)),
                   "verify_complete": lambda: order.append(("verify_complete", None))},
    )
    assert result.status == "success"
    assert not _compact_inserts(executor)
    drop_index = next(i for i, (sql, _) in enumerate(executor.calls) if sql.startswith("DROP TABLE IF EXISTS"))
    assert order[0][0] == "stage_complete"
    assert order[1][0] == "verify_complete"
    assert drop_index < next(i for i, (sql, _) in enumerate(executor.calls) if sql == "BEGIN TRANSACTION")


def test_stage_handoff_failure_prevents_verification_but_still_drops_temporary_stage():
    executor = FakeExecutor()
    verified = []

    def fail_handoff(_stage):
        raise RuntimeError("member handoff failed")

    result = _run_compact(
        executor, [(0, None, ['{"x":1}'])],
        callbacks={"stage_complete": fail_handoff, "verify_complete": lambda: verified.append(True)},
    )
    assert result.status == "failure"
    assert "member handoff failed" in (result.error_message_redacted or "")
    assert verified == []
    assert any(sql.startswith("DROP TABLE IF EXISTS TELEMETRY_STG.") for sql, _ in executor.calls)
    assert not any(sql == "BEGIN TRANSACTION" for sql, _ in executor.calls)


def test_compact_admission_rejects_non_event_unmerged_projected_and_incomplete_wiring():
    common = dict(
        client=FakeClient([]), sql_executor=FakeExecutor(), manifest=_manifest(), window=_window(),
        incident_id=None, run_id="R-COMPACT", initial_watermark=None, dataset_id="41000001",
        started_at=_utc(2026, 5, 1), compact_event=True, projection_enabled=False, merge_after_export=True,
        source_line_observed=lambda _row, _line: None, batch_landed=lambda _rows: None,
        stage_complete=lambda _stage: None, verify_complete=lambda: None,
    )
    with pytest.raises(ValueError, match="compact Event"):
        run(**{**common, "dataset_id": "41000016"})
    with pytest.raises(ValueError, match="compact Event"):
        run(**{**common, "projection_enabled": True})
    with pytest.raises(ValueError, match="compact Event"):
        run(**{**common, "merge_after_export": False})
    with pytest.raises(ValueError, match="compact Event"):
        run(**{**common, "stage_complete": None})
    with pytest.raises(ValueError, match="compact Event"):
        run(**{**common, "batch_size": 5001})
    with pytest.raises(ValueError, match="compact event selection"):
        run(**{**common, "compact_event": 1})
    assert common["sql_executor"].calls == []


def test_default_path_keeps_legacy_landing_batch_payload_shape_and_skips_handoff():
    executor = FakeExecutor()
    order = []
    result = run(
        client=FakeClient([(0, None, ['{"x":1}'])]), sql_executor=executor,
        manifest=_manifest(), window=_window(), incident_id="INC", run_id="R-LEGACY",
        initial_watermark=None, dataset_id="41000001", started_at=_utc(2026, 5, 1),
        now=lambda: _utc(2026, 5, 1, 2), projection_enabled=False,
        source_line_observed=lambda _row, _line: order.append("source"),
        batch_landed=lambda rows: order.append(("batch", len(rows))),
        verify_complete=lambda: order.append("verify"),
        stage_complete=lambda _stage: order.append("stage_complete"),
    )
    assert result.status == "success"
    assert _compact_inserts(executor) == []
    old_inserts = _stage_inserts(executor)
    assert len(old_inserts) == 1
    record = json.loads(old_inserts[0][1]["batch_json"])[0]
    assert record["raw_payload"] == {"x": 1}
    assert record["payload_hash"] == hashlib.sha256(b'{"x":1}').hexdigest()
    assert order == ["source", ("batch", 1), "verify"]
    assert not any("QOE_LIVE_RAW_MEMBER" in sql for sql, _ in executor.calls)


def test_compact_member_builder_is_available_for_external_writer_handoff_contract():
    sql = build_event_compact_member_insert("TELEMETRY_STG", "QOE_LIVE_RAW_MEMBER", "EVENT_STAGE")
    assert "FROM TELEMETRY_STG.EVENT_STAGE" in sql
    assert "PARTITION BY landing_key ORDER BY source_ordinal, batch_sequence, page_index, retrieval_time" in sql
    assert "WHERE" not in sql
