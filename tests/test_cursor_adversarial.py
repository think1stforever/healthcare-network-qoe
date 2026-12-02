import json

import pytest

from observe_ingest.live_cursor_pages import materialize_cursor_pages
from observe_ingest.live_landing import verify_raw_receipt
from observe_ingest.live_notebook import run_live_mode
from tests.test_cursor_parent import (
    NOW,
    CursorClient,
    CursorSql,
    config_for,
    parent_evidence,
    payload,
    run_rows,
)


def test_changed_source_query_hash_rejected_before_first_child():
    class ChangedQuery(CursorClient):
        def query_dataset(self, *args, **kwargs):
            for index, serialized, lines in super().query_dataset(*args, **kwargs):
                metadata = json.loads(serialized)
                metadata["query_scope_sha256"] = "f" * 64
                yield index, json.dumps(metadata), lines
    sql = CursorSql()
    result = run_live_mode(client=ChangedQuery([payload("a")]), sql_executor=sql, config=config_for(), now=NOW)
    assert result.outcomes[0].status == "failed"
    assert sql.receipt_sql.runs == []


def test_cold_valid_parent_accepts_native_timestamp_ntz_run_values():
    sql, result, _, _ = run_rows([payload("a"), payload("b")])
    work, _, _, receipt = parent_evidence(sql, result)
    for run in sql.receipt_sql.runs:
        for field in ("request_window_start", "request_window_end", "ended_at"):
            if run.get(field) is not None:
                run[field] = run[field].replace(tzinfo=None)
    verify_raw_receipt(sql, work, receipt)


def test_child_callback_cannot_substitute_another_receipt_or_skip_fixed_page():
    from datetime import timedelta

    from observe_ingest.live_runtime import BucketWork, MaterializationReceipt, ProgressIdentity
    from observe_ingest.types import Window
    from tests.test_cursor_parent import START

    config = config_for()
    window = Window(START, START + timedelta(minutes=5))
    work = BucketWork(ProgressIdentity(config.route_id, config.manifest.scope_hash, config.manifest.version),
                      "cycle", "parent", window, window, "forward")
    sql = CursorSql()
    called = []
    def substitute(*args):
        called.append(args)
        return MaterializationReceipt("complete", "other", 1, "f" * 64)
    with pytest.raises(ValueError, match="child callback"):
        materialize_cursor_pages(CursorClient([payload("a")]), sql, config, work, substitute)
    assert len(called) == 1


def test_actual_read_valid_same_count_metadata_mutation_fails_child_digest(monkeypatch):
    from observe_ingest import live_landing

    sql, result, _, _ = run_rows([payload("a"), payload("b"), payload("c")])
    work, _, _, _ = parent_evidence(sql, result)
    original = live_landing._read_members
    calls = []
    def changed_read(*args, **kwargs):
        rows = original(*args, **kwargs)
        first = next(iter(rows))
        rows[first] = {**rows[first], "source_dataset_label":"valid-but-not-sealed-label"}
        calls.append(True)
        return rows
    monkeypatch.setattr(live_landing, "_read_members", changed_read)
    with pytest.raises(ValueError, match="child membership changed"):
        live_landing.read_current_raw_membership(sql, work)
    assert calls


def test_original_child_parent_identity_tamper_blocks_orphan_recovery():
    sql = CursorSql()
    sql.fail_frontier_once = True
    sql, first, client, config = run_rows([payload("a"), payload("b")], sql=sql)
    work, parent, _, _ = parent_evidence(sql, first)
    children = json.loads(parent["raw_manifest"])["run_metadata"]["cursor_children"]
    child_id = children[0]["ingest_run_id"]
    child_run = next(run for run in sql.receipt_sql.runs if run["run_id"] == child_id)
    document = json.loads(child_run["raw_manifest"])
    document["run_metadata"]["cursor_parent_ingest_run_id"] = "different-original-parent"
    child_run["raw_manifest"] = json.dumps(document)
    before = len(client.calls)
    recovered = run_live_mode(client=client, sql_executor=sql, config=config, now=NOW)
    assert recovered.outcomes[0].status == "failed"
    assert recovered.frontier_after == work.output_window.start
    assert len(client.calls) == before


def test_original_durable_cycle_cannot_be_replaced_by_rehashed_parent_metadata():
    from dataclasses import replace

    from observe_ingest.live_cursor_pages import cursor_parent_receipt_hash

    sql, result, _, _ = run_rows([payload("a"), payload("b")])
    work, parent, stored, receipt = parent_evidence(sql, result)
    document = json.loads(parent["raw_manifest"])
    metadata = document["run_metadata"]
    metadata["cycle_id"] = "tampered-original-cycle"
    for child in metadata["cursor_children"]:
        run = next(run for run in sql.receipt_sql.runs if run["run_id"] == child["ingest_run_id"])
        child_document = json.loads(run["raw_manifest"])
        child_document["run_metadata"]["cycle_id"] = metadata["cycle_id"]
        run["raw_manifest"] = json.dumps(child_document)
    parent["raw_manifest"] = json.dumps(document)
    stored["row_set_hash"] = cursor_parent_receipt_hash(metadata)
    with pytest.raises(ValueError, match="cycle"):
        verify_raw_receipt(sql, work, replace(receipt, row_set_hash=stored["row_set_hash"]))


def test_inner_session_id_is_bound_to_parent_and_child_run_metadata_without_hash_change():
    from observe_ingest.live_cursor_pages import cursor_parent_receipt_hash

    session_id = 987654321
    config = config_for("41000013")
    sql = CursorSql()
    client = CursorClient([payload("source-row", route_id=config.route_id)])
    result = run_live_mode(
        client=client, sql_executor=sql, config=config, now=NOW, acquisition_only=True,
        snowflake_session_id=session_id,
    )

    assert result.outcomes[0].status == "complete"
    work, parent, stored, receipt = parent_evidence(sql, result)
    metadata = json.loads(parent["raw_manifest"])["run_metadata"]
    assert metadata["snowflake_session_id"] == session_id
    assert metadata["attempt_id"] == work.attempt_id
    assert metadata["cycle_id"] == work.cycle_id
    assert parent["run_id"] == work.attempt_id
    assert parent["request_window_start"] == work.source_window.start
    assert parent["request_window_end"] == work.source_window.end
    assert stored["row_set_hash"] == cursor_parent_receipt_hash(metadata)
    children = metadata["cursor_children"]
    for child in children:
        child_run = next(run for run in sql.receipt_sql.runs if run["run_id"] == child["ingest_run_id"])
        child_metadata = json.loads(child_run["raw_manifest"])["run_metadata"]
        assert child_metadata["snowflake_session_id"] == session_id
        assert child_metadata["cursor_parent_ingest_run_id"] == work.attempt_id
        assert child_metadata["cycle_id"] == work.cycle_id
