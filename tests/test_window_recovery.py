from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from datetime import timedelta

import pytest

from observe_ingest import pipeline
from observe_ingest.live_landing import LiveRawReceiptWriter, read_current_raw_membership
from observe_ingest.live_notebook import run_live_mode
from observe_ingest.live_partitions import _metadata
from tests.test_cursor_parent import NOW, START, CursorClient, config_for, payload
from tests.test_window_run_path import ModelWindowRunSql, _evidence

WINDOW_KIND = "window_raw_export_v1"


def _window_config(**changes):
    return config_for(pagination_kind=WINDOW_KIND, **changes)


def _run_window(rows, *, sql=None, client=None, config=None):
    config = config or _window_config()
    sql = sql or ModelWindowRunSql()
    client = client or CursorClient(rows)
    result = run_live_mode(client=client, sql_executor=sql, config=config, now=NOW)
    return sql, result, client, config


def test_empty_export_publishes_one_empty_window_receipt_and_advances_frontier():
    sql, result, client, _ = _run_window([])

    assert len(result.outcomes) == 1
    assert result.outcomes[0].status == "empty_complete"
    assert result.frontier_after == START + timedelta(minutes=5)
    work, run, stored, receipt = _evidence(sql, result)
    exported = _metadata(run)["window_export"]

    assert (exported["export_row_count"], exported["unique_member_count"], exported["duplicate_count"]) == (0, 0, 0)
    assert exported["proof_pieces"] == []
    assert exported["pages"][-1]["complete"] is True
    assert exported["pages"][-1]["row_count"] == exported["pages"][-1]["total_rows"] == 0
    assert run["rows_landed"] == run["rows_skipped_duplicate"] == 0
    assert stored["row_count"] == stored["export_row_count"] == stored["duplicate_count"] == 0
    assert receipt.row_count == 0
    assert len(sql.receipt_sql.runs) == len(sql.receipt_sql.receipts) == 1
    assert not sql.receipt_sql.raw and not sql.receipt_sql.members
    assert not any(query.startswith("MERGE INTO HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_RAW_LANDING")
                   for query, _ in sql.calls)
    assert read_current_raw_membership(sql, work).members == ()
    assert len(client.calls) == 1


def test_identical_payload_after_forced_batch_flush_counts_occurrences_but_one_member(monkeypatch):
    monkeypatch.setattr(pipeline, "MAX_LANDING_BATCH_BYTES", 1)
    rows = [payload("a"), payload("b"), payload("a"), payload("c"), payload("b"), payload("b")]
    flushes = []
    original_batch_landed = LiveRawReceiptWriter.batch_landed

    def observe_flush(self, batch):
        if self.window_client is not None:
            flushes.append((len(batch), set(self.source_lines)))
        original_batch_landed(self, batch)
        if self.window_client is not None:
            assert self.source_lines == {}

    monkeypatch.setattr(LiveRawReceiptWriter, "batch_landed", observe_flush)
    sql, result, _, _ = _run_window(rows)

    assert result.outcomes[0].status == "complete"
    work, run, stored, receipt = _evidence(sql, result)
    exported = _metadata(run)["window_export"]
    assert len(flushes) == len(rows)
    assert all(batch_size == 1 and len(source_keys) == 1 for batch_size, source_keys in flushes)
    assert (receipt.row_count, stored["export_row_count"], stored["duplicate_count"]) == (3, 6, 3)
    assert (exported["unique_member_count"], exported["export_row_count"], exported["duplicate_count"]) == (3, 6, 3)
    assert run["rows_landed"] == 3 and run["rows_skipped_duplicate"] == 3
    assert len(sql.receipt_sql.raw) == len(sql.receipt_sql.members) == 3
    assert len([query for query, _ in sql.calls
                if query.startswith("MERGE INTO HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_RAW_LANDING")]) == 1
    current = read_current_raw_membership(sql, work)
    assert {row["raw_payload"]["MetricName"] for row in current.members} == {"a", "b", "c"}


def test_distinct_landing_keys_with_conflicting_source_event_payloads_are_counted_not_rejected():
    rows = [payload("same-source-key", value="1"), payload("same-source-key", value="2")]
    sql, result, _, _ = _run_window(rows)

    assert result.outcomes[0].status == "complete"
    _, run, stored, receipt = _evidence(sql, result)
    assert len({row["landing_key"] for row in sql.receipt_sql.raw}) == 2
    assert len({row["source_event_key"] for row in sql.receipt_sql.members}) == 1
    assert receipt.row_count == stored["export_row_count"] == 2
    assert stored["duplicate_count"] == 0
    assert stored["source_key_conflict_count"] == 1
    assert _metadata(run)["window_export"]["source_key_conflict_count"] == 1



def test_complete_window_orphan_recovers_original_receipt_without_new_source_query():
    sql = ModelWindowRunSql()
    sql.fail_frontier_once = True
    client = CursorClient([payload("a"), payload("b"), payload("c")])
    config = _window_config()
    sql, first, client, config = _run_window([payload("unused")], sql=sql, client=client, config=config)

    assert first.outcomes[0].status == "failed"
    assert first.frontier_after == START
    old_work, run, stored, original_receipt = _evidence(sql, first)
    original_lineage = deepcopy((run["raw_manifest"], stored))
    assert run["status"] == "success"
    assert read_current_raw_membership(sql, old_work) is None
    assert len(client.calls) == 1

    recovered = run_live_mode(client=client, sql_executor=sql, config=config, now=NOW)

    assert recovered.outcomes[0].status == "complete"
    assert recovered.outcomes[0].reused
    assert recovered.frontier_after == START + timedelta(minutes=5)
    assert recovered.outcomes[0].work.attempt_id != old_work.attempt_id
    assert len(client.calls) == 1
    assert len(sql.receipt_sql.runs) == len(sql.receipt_sql.receipts) == 1
    attempt = sql.receipt_sql.attempts[-1]
    assert attempt["ingest_run_id"] == original_receipt.ingest_run_id == run["run_id"]
    assert attempt["attempt_id"] == original_receipt.ingest_run_id
    assert (run["raw_manifest"], stored) == original_lineage
    current = read_current_raw_membership(sql, recovered.outcomes[0].work)
    assert current.receipt == original_receipt
    assert len(current.members) == 3


def test_empty_repair_replaces_current_membership_and_keeps_forward_frontier_and_history():
    config = _window_config(repair_horizon_seconds=300, max_repair_buckets=1)
    sql, first, _, config = _run_window([payload("old-a"), payload("old-b")], config=config)
    assert first.outcomes[0].status == "complete"
    original_frontier = first.frontier_after
    original_work, _, _, original_receipt = _evidence(sql, first)
    original_raw_count = len(sql.receipt_sql.raw)
    original_member_count = len(sql.receipt_sql.members)

    repair_config = replace(config, max_catchup_buckets=0)
    repair_client = CursorClient([])
    repaired = run_live_mode(client=repair_client, sql_executor=sql, config=repair_config, now=NOW)

    assert len(repaired.outcomes) == 1
    assert repaired.outcomes[0].work.kind == "repair"
    assert repaired.outcomes[0].status == "empty_complete"
    assert not repaired.outcomes[0].reused
    assert repaired.frontier_after == original_frontier
    assert len(repair_client.calls) == 1
    current = read_current_raw_membership(sql, original_work)
    assert current.receipt.ingest_run_id != original_receipt.ingest_run_id
    assert current.receipt.row_count == 0 and current.members == ()
    assert len(sql.receipt_sql.raw) == original_raw_count == 2
    assert len(sql.receipt_sql.members) == original_member_count == 2
    assert len(sql.receipt_sql.runs) == len(sql.receipt_sql.receipts) == 2


class MissingTerminalCursorClient(CursorClient):
    def query_dataset(self, *args, **kwargs):
        pages = super().query_dataset(*args, **kwargs)
        try:
            yield next(pages)
        finally:
            pages.close()


def test_missing_terminal_page_cover_fails_without_complete_receipt_or_frontier_advance():
    sql = ModelWindowRunSql()
    client = MissingTerminalCursorClient([payload(str(index)) for index in range(6)])

    result = run_live_mode(client=client, sql_executor=sql, config=_window_config(), now=NOW)

    assert len(result.outcomes) == 1
    assert result.outcomes[0].status == "failed"
    assert result.frontier_after == START
    assert len(client.calls) == 1
    assert len(sql.receipt_sql.runs) == 1
    assert sql.receipt_sql.runs[0]["status"] == "failure"
    assert not sql.receipt_sql.receipts
    assert all(row["status"] not in {"complete", "empty_complete"} for row in sql.receipt_sql.attempts)


class MutateReturnedWindowMemberSql(ModelWindowRunSql):
    def __init__(self):
        super().__init__()
        self.member_read_count = 0

    def iter_rows(self, query, values):
        if "QOE_LIVE_RAW_MEMBER M" in query:
            self.member_read_count += 1
            if self.member_read_count == 2:
                self.receipt_sql.raw[0]["schema_hash"] = "f" * 64
        return super().iter_rows(query, values)


def test_current_membership_rejects_actual_member_mutated_after_grouped_receipt_proof():
    sql, result, _, _ = _run_window([payload("member-a"), payload("member-b")],
                                    sql=MutateReturnedWindowMemberSql())
    assert result.outcomes[0].status == "complete"
    work, _, _, _ = _evidence(sql, result)

    with pytest.raises(ValueError, match="piece"):
        read_current_raw_membership(sql, work)

    assert sql.member_read_count == 2
    assert sql.receipt_sql.raw[0]["schema_hash"] == "f" * 64
