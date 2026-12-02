import hashlib
import json
from contextlib import contextmanager
from dataclasses import asdict, replace
from decimal import Decimal

import pytest

from observe_ingest import live_landing
from observe_ingest.live_landing import ROW_FIELDS, LiveRawReceiptWriter
from tests.unit.test_live_landing import WORK, Sql, land_batch, landing, publish, succeed


class StreamingSql(Sql):
    def __init__(self):
        super().__init__()
        self.member_batch_sizes = []
        self.member_queries = 0
        self.closed_streams = 0

    @contextmanager
    def iter_rows(self, query, params):
        assert "ORDER BY M.landing_key" in query
        assert "COUNT(*) OVER (PARTITION BY M.landing_key) AS member_key_count" in query
        assert "LIMIT" not in query and "landing_key_cursor" not in query
        assert params == {"ingest_run_id": params["ingest_run_id"]}
        self.member_queries += 1
        rows = self.fetch_all(query, params)

        def batches():
            for offset in range(0, len(rows), 1000):
                batch = rows[offset:offset + 1000]
                self.member_batch_sizes.append(len(batch))
                yield from batch

        try:
            yield batches()
        finally:
            self.closed_streams += 1


def compact_metadata(rows):
    return {row.landing_key: {
        **{field: live_landing._normalized(getattr(row, field)) for field in ROW_FIELDS},
        "source_event_key": None,
    } for row in rows}


def prepare(count):
    sql = StreamingSql()
    rows = [landing(value) for value in range(count)]
    sql.raw = [asdict(row) for row in rows]
    writer = LiveRawReceiptWriter(sql, WORK, "run")
    for offset in range(0, len(rows), 250):
        land_batch(writer, rows[offset:offset + 250])
    return sql, rows, writer


def test_source_bytes_are_released_after_each_durable_batch_including_repeats():
    sql = Sql()
    writer = LiveRawReceiptWriter(sql, WORK, "run")
    row = landing()
    for _ in range(3):
        land_batch(writer, [row, row])
        assert writer.source_lines == {}
        assert writer.expected == compact_metadata([row])
    assert len(sql.members) == 1
    assert writer.observed_row_count == writer.export_row_count == 6


def test_failed_membership_insert_keeps_pending_source_bytes_for_retry():
    sql = Sql()
    writer = LiveRawReceiptWriter(sql, WORK, "run")
    row = landing()
    original_execute = sql.execute

    def fail_insert(query, params):
        raise RuntimeError("write failed")

    sql.execute = fail_insert
    with pytest.raises(RuntimeError, match="write failed"):
        land_batch(writer, [row])
    assert row.landing_key in writer.source_lines
    assert writer.expected == {}
    assert writer.export_row_count == 0
    sql.execute = original_execute
    writer.batch_landed([row])
    assert writer.source_lines == {}
    assert writer.export_row_count == 1


def test_receipt_streams_one_query_per_pass_and_preserves_canonical_hash():
    sql, rows, writer = prepare(2003)
    writer.verify_complete()
    expected = compact_metadata(rows)
    canonical = json.dumps([expected[key] for key in sorted(expected)], sort_keys=True,
                           separators=(",", ":"), ensure_ascii=True, allow_nan=False)
    assert writer.receipt.row_count == 2003
    assert writer.receipt.row_set_hash == hashlib.sha256(canonical.encode()).hexdigest()
    assert sql.member_batch_sizes == [1000, 1000, 3, 1000, 1000, 3]
    assert sql.member_queries == sql.closed_streams == 2
    assert writer.source_lines == {}
    assert all("raw_payload" not in member and "source_payload_json" not in member
               for member in writer.expected.values())
    succeed(sql, len(rows))
    live_landing.verify_raw_receipt(sql, WORK, writer.receipt)
    assert sql.member_batch_sizes[-3:] == [1000, 1000, 3]


@pytest.mark.parametrize("count", [0, 1000, 1001])
def test_empty_and_exact_batch_boundary_membership(count):
    sql, rows, writer = prepare(count)
    writer.verify_complete()
    assert writer.receipt.row_count == count
    assert writer.receipt.status == ("complete" if count else "empty_complete")
    assert all(size <= 1000 for size in sql.member_batch_sizes)
    if count == 1000:
        assert sql.member_batch_sizes == [1000, 1000]
    assert sql.member_queries == sql.closed_streams == 2


@pytest.mark.parametrize("duplicate", ["member", "landing"])
def test_duplicate_join_rows_split_at_batch_boundary_fail_closed(duplicate):
    sql, rows, writer = prepare(1001)
    boundary = sorted(rows, key=lambda row: row.landing_key)[999].landing_key
    source = sql.members if duplicate == "member" else sql.raw
    source.append(dict(next(row for row in source if row["landing_key"] == boundary)))
    with pytest.raises(ValueError, match="duplicated"):
        writer.verify_complete()
    assert not sql.receipts


@pytest.mark.parametrize("corruption", ["source_bytes", "raw_payload", "event_time", "route", "scope",
                                       "context", "schema", "native_id", "missing"])
def test_later_batch_corruption_cannot_publish_receipt(corruption):
    sql, rows, writer = prepare(1001)
    final_key = max(row.landing_key for row in rows)
    raw = next(row for row in sql.raw if row["landing_key"] == final_key)
    member = next(row for row in sql.members if row["landing_key"] == final_key)
    if corruption == "source_bytes":
        member["source_payload_json"] += " "
    elif corruption == "raw_payload":
        raw["raw_payload"]["value"] = -1
    elif corruption == "event_time":
        raw["source_event_time"] = WORK.source_window.end
    elif corruption == "route":
        raw["route_id"] = "wrong"
    elif corruption == "scope":
        raw["scope_hash"] = "wrong"
    elif corruption == "context":
        raw["context_hash"] = "wrong"
    elif corruption == "schema":
        raw["schema_hash"] = "wrong"
    elif corruption == "native_id":
        payload = json.loads(member["source_payload_json"])
        payload["labels"]["logical_id"] = "outside"
        original = json.dumps(payload, separators=(",", ":"))
        changed_hash = hashlib.sha256(original.encode()).hexdigest()
        member.update(source_payload_json=original, payload_hash=changed_hash)
        raw.update(raw_payload=payload, payload_hash=changed_hash)
    else:
        sql.members.remove(member)
    with pytest.raises(ValueError):
        writer.verify_complete()
    assert sql.member_queries == sql.closed_streams == 1
    assert not sql.receipts


def test_decimal_semantics_and_original_bytes_remain_distinct():
    sql = StreamingSql()
    row = landing()
    original = json.dumps(row.raw_payload, separators=(",", ":")).replace('"value":1', '"value":1e-1')
    row = replace(row, payload_hash=hashlib.sha256(original.encode()).hexdigest(),
                  raw_payload={**row.raw_payload, "value": Decimal("0.10")})
    sql.raw = [{**asdict(row), "raw_payload": json.dumps({**row.raw_payload, "value": 0.1})}]
    writer = LiveRawReceiptWriter(sql, WORK, "run")
    writer.observe_source_line(row, original)
    writer.batch_landed([row])
    assert writer.source_lines == {}
    writer.verify_complete()
    sql.raw[0]["raw_payload"] = sql.raw[0]["raw_payload"].replace('"value": 0.1', '"value": 0.10000000000000001')
    succeed(sql, 1)
    with pytest.raises(ValueError, match="original source payload"):
        live_landing.verify_raw_receipt(sql, WORK, writer.receipt)


def test_finalize_persisted_receipt_accepts_only_verified_exact_compact_union():
    sql, rows, writer = prepare(1001)
    receipt = live_landing.finalize_persisted_receipt(sql, WORK, "run", writer.expected, len(rows) + 2)
    assert receipt.row_count == len(rows)
    assert sql.receipts[0]["duplicate_count"] == 2
    assert sql.receipts[0]["export_row_count"] == len(rows) + 2


@pytest.mark.parametrize("change", ["missing", "extra", "hash", "negative_count", "short_count", "bool_count"])
def test_finalize_persisted_receipt_rejects_bad_union(change):
    sql, rows, writer = prepare(2)
    expected = dict(writer.expected)
    count = 2
    if change == "missing":
        expected.pop(rows[0].landing_key)
    elif change == "extra":
        expected.update(compact_metadata([landing(99)]))
    elif change == "hash":
        expected[rows[0].landing_key] = {**expected[rows[0].landing_key], "payload_hash": "f" * 64}
    else:
        count = {"negative_count": -1, "short_count": 1, "bool_count": True}[change]
    with pytest.raises(ValueError):
        live_landing.finalize_persisted_receipt(sql, WORK, "run", expected, count)
    assert not sql.receipts


def test_historical_membership_api_still_returns_full_payloads():
    sql = StreamingSql()
    receipt = publish(sql, "published", [1, 2], "complete", 7)
    current = live_landing.read_current_raw_membership(sql, WORK)
    assert current.receipt == receipt
    assert sorted(member["raw_payload"]["value"] for member in current.members) == [1, 2]


def test_live_receipts_never_materialize_full_metadata_or_payload_membership(monkeypatch):
    sql, rows, writer = prepare(1001)

    def reject_materialized_read(*args, **kwargs):
        raise AssertionError("live receipts must stream membership")

    monkeypatch.setattr(live_landing, "_read_members", reject_materialized_read)
    writer.verify_complete()
    succeed(sql, len(rows))
    live_landing.verify_raw_receipt(sql, WORK, writer.receipt)


def test_streamed_summary_preserves_hash_and_counts_source_conflicts():
    sql, rows, writer = prepare(1001)
    for member in sql.members:
        member["source_event_key"] = "e" * 64
    expected = {key: {**member, "source_event_key": "e" * 64} for key, member in writer.expected.items()}
    count, row_hash, conflicts = live_landing.summarize_persisted_members(sql, "run", WORK, ("edge-one",))
    assert count == len(rows)
    assert row_hash == live_landing._row_set_hash(expected)
    assert conflicts == 1
    assert sql.member_batch_sizes == [1000, 1]


def test_raw_finalizer_requires_expected_metadata_even_for_partition_parent():
    sql, rows, _ = prepare(1)
    sql.runs[0]["raw_manifest"]["run_metadata"].update(
        partition_kind="partitioned_raw_export_v1", partition_children=["child-run"],
    )
    with pytest.raises(ValueError, match="expected"):
        live_landing.finalize_persisted_receipt(sql, WORK, "run", None, len(rows))
    assert not sql.receipts


def test_partition_parent_verification_does_not_read_parent_members(monkeypatch):
    import sys
    from types import SimpleNamespace

    sql, rows, writer = prepare(1)
    writer.verify_complete()
    succeed(sql, len(rows))
    sql.runs[0]["raw_manifest"]["run_metadata"].update(
        partition_kind="partitioned_raw_export_v1", partition_children=["child-run"],
    )
    sql.members.clear()
    verified = []
    monkeypatch.setitem(sys.modules, "observe_ingest.live_partitions", SimpleNamespace(
        verify_partition_parent=lambda *args: verified.append(args) or 0,
    ))

    def reject_parent_scan(*args, **kwargs):
        raise AssertionError("partition parent has no direct RAW members")

    monkeypatch.setattr(live_landing, "summarize_persisted_members", reject_parent_scan)
    live_landing.verify_raw_receipt(sql, WORK, writer.receipt)
    assert len(verified) == 1
    assert verified[0] == (sql, WORK, sql.runs[0], writer.receipt)
    sql.runs[0]["rows_skipped_duplicate"] = 1
    with pytest.raises(ValueError, match="export count"):
        live_landing.verify_raw_receipt(sql, WORK, writer.receipt)


@pytest.mark.parametrize("kind", [None, "unknown"])
def test_parent_metadata_requires_exact_partition_kind(kind):
    sql, rows, writer = prepare(1)
    writer.verify_complete()
    succeed(sql, len(rows))
    metadata = sql.runs[0]["raw_manifest"]["run_metadata"]
    metadata["partition_children"] = ["child-run"]
    if kind is not None:
        metadata["partition_kind"] = kind
    with pytest.raises(ValueError, match="partition"):
        live_landing.verify_raw_receipt(sql, WORK, writer.receipt)


def test_current_partition_parent_returns_actual_child_context_members(monkeypatch):
    import sys
    from types import SimpleNamespace

    sql = StreamingSql()
    receipt = publish(sql, "published", [1], "complete", 7)
    run = sql.runs[-1]
    run["raw_manifest"]["run_metadata"].update(
        partition_kind="partitioned_raw_export_v1", partition_children=["child-run"],
    )
    actual_child = {"landing_key": "child-key", "scope_hash": "child-scope", "raw_payload": {"value": 1}}
    calls = []

    def read_children(*args):
        calls.append(args)
        return (actual_child,)

    monkeypatch.setitem(sys.modules, "observe_ingest.live_partitions", SimpleNamespace(
        verify_partition_parent=lambda *args: 0,
        read_partition_membership=read_children,
    ))

    def reject_parent_scan(*args, **kwargs):
        raise AssertionError("partition parent has no direct RAW members")

    monkeypatch.setattr(live_landing, "_read_members", reject_parent_scan)
    monkeypatch.setattr(live_landing, "summarize_persisted_members", reject_parent_scan)
    current = live_landing.read_current_raw_membership(sql, WORK)
    assert current.receipt == receipt
    assert current.members == (actual_child,)
    assert calls == [(sql, WORK, run, receipt)]


def test_expected_membership_keys_must_match_their_compact_metadata():
    sql, rows, writer = prepare(1)
    expected = {"wrong-key": writer.expected[rows[0].landing_key]}
    with pytest.raises(ValueError):
        live_landing.finalize_persisted_receipt(sql, WORK, "run", expected, 1)
    assert not sql.receipts


@pytest.mark.parametrize("field", [None, "request_query_opal", "request_query_hash", "execution_partition_kind"])
def test_child_run_reconstructs_its_actual_native_scope_without_parent_override(field):
    sql = StreamingSql()
    metadata = sql.runs[0]["raw_manifest"]["run_metadata"]
    from observe_ingest.live_partitions import cohort_key
    from observe_ingest.live_routes import build_live_manifest, get_live_route
    manifest = build_live_manifest(get_live_route(WORK.identity.route_id), ("edge-one",))
    metadata.update(parent_scope_hash="f" * 64, execution_partition_kind="native_id_cohort_v1",
                    request_query_opal=manifest.approved_filter, request_query_hash=manifest.scope_hash,
                    partition_key=cohort_key(("edge-one",)))
    if field is not None:
        metadata[field] = "filter true" if field == "request_query_opal" else "invalid"
        with pytest.raises(ValueError, match="physical query"):
            live_landing._read_run(sql, WORK, "run", False)
        return
    _, native_ids = live_landing._read_run(sql, WORK, "run", False)
    assert native_ids == ("edge-one",)
    assert sql.runs[0]["scope_hash"] == WORK.identity.scope_hash


def test_proof_executor_requires_explicit_streaming_api():
    sql, rows, writer = prepare(1)
    class MaterializedOnly:
        execute = sql.execute
        fetch_all = sql.fetch_all
    with pytest.raises(AttributeError, match="iter_rows"):
        live_landing.summarize_persisted_members(MaterializedOnly(), "run", WORK, ("edge-one",))
    assert not sql.receipts


def test_stream_parser_error_closes_and_cannot_publish():
    sql, rows, writer = prepare(1001)
    final_key = max(row.landing_key for row in rows)
    member = next(row for row in sql.members if row["landing_key"] == final_key)
    raw = next(row for row in sql.raw if row["landing_key"] == final_key)
    invalid_json = "{invalid"
    bad_hash = hashlib.sha256(invalid_json.encode()).hexdigest()
    member.update(source_payload_json=invalid_json, payload_hash=bad_hash)
    raw.update(payload_hash=bad_hash)
    with pytest.raises(json.JSONDecodeError):
        writer.verify_complete()
    assert sql.member_batch_sizes == [1000, 1]
    assert sql.closed_streams == sql.member_queries == 1
    assert not sql.receipts


def test_closing_semantic_iterator_early_closes_stream():
    sql, rows, writer = prepare(1001)
    members = live_landing._iter_members(sql, "run", WORK, ("edge-one",))
    next(members)
    members.close()
    assert sql.member_queries == sql.closed_streams == 1
    assert sql.member_batch_sizes == [1000]


def test_later_batch_parse_failure_closes_actual_executor_cursor_and_cannot_publish():
    from tests.unit.test_notebook_adapter import _load_notebook, _Sess, _StreamingCursor

    sql, rows, writer = prepare(1001)
    final_key = max(row.landing_key for row in rows)
    member = next(row for row in sql.members if row["landing_key"] == final_key)
    raw = next(row for row in sql.raw if row["landing_key"] == final_key)
    invalid_json = "{invalid"
    changed_hash = hashlib.sha256(invalid_json.encode()).hexdigest()
    member.update(source_payload_json=invalid_json, payload_hash=changed_hash)
    raw.update(payload_hash=changed_hash)
    joined_rows = Sql.fetch_all(sql, "FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_MEMBER M", {"ingest_run_id": "run"})

    class JoinedCursor(_StreamingCursor):
        def __init__(self):
            super().__init__(len(joined_rows))
            self.description = [(column,) for column in joined_rows[0]]

        def fetchmany(self, size):
            positions = super().fetchmany(size)
            return [tuple(joined_rows[position[0]].values()) for position in positions]

    cursor = JoinedCursor()
    executor = _load_notebook()._SnowparkSqlExecutor(_Sess(cursor))
    sql.iter_rows = executor.iter_rows
    with pytest.raises(json.JSONDecodeError):
        writer.verify_complete()
    assert cursor.execute_calls == 1
    assert cursor.fetch_sizes == [1000, 1000]
    assert cursor.close_calls == 1
    assert not sql.receipts
