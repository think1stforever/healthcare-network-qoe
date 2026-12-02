import hashlib
import json
from datetime import datetime, timezone

import pytest

from observe_ingest.live_landing import read_current_raw_membership
from observe_ingest.live_notebook import run_live_mode
from observe_ingest.live_partitions import _metadata
from observe_ingest.live_runtime import MaterializationReceipt
from observe_ingest.native_raw_proof import FIELDS, MAX_MEMBERS, digest_expected_members
from tests.test_cursor_parent import NOW, START, CursorClient, CursorSql, config_for, payload


def _utc(value):
    if not isinstance(value, datetime):
        return value
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _safe(value):
    if isinstance(value, float):
        return False
    if isinstance(value, dict):
        return all(_safe(item) for item in value.values())
    if isinstance(value, list):
        return all(_safe(item) for item in value)
    return True


def _model_window_proof(sql, values):
    pieces = json.loads(values["proof_pieces_json"])
    run = next(row for row in sql.receipt_sql.runs if row["run_id"] == values["ingest_run_id"])
    members = [row for row in sql.receipt_sql.members if row["ingest_run_id"] == values["ingest_run_id"]]
    raw_rows = sql.receipt_sql.raw
    assignments = []
    for member in members:
        matches = [piece for piece in pieces
                   if piece["first_landing_key"] <= member["landing_key"] <= piece["last_landing_key"]]
        if matches:
            assignments.extend((member, piece["piece_index"]) for piece in matches)
        else:
            assignments.append((member, None))
    actual_keys = {member["landing_key"] for member, _ in assignments}
    source_hashes = {}
    for member in members:
        if member.get("source_event_key") is not None:
            source_hashes.setdefault(member["source_event_key"], set()).add(member["payload_hash"])
    conflict_count = sum(len(hashes) > 1 for hashes in source_hashes.values())
    piece_rows = []
    total_bad = 0
    total_duplicate_landing = 0
    overflow = 0
    missing_pieces = 0
    for piece in pieces:
        assigned = [member for member, index in assignments if index == piece["piece_index"]]
        member_facts = {}
        bad_count = 0
        duplicate_landing_count = 0
        joined_count = 0
        digest_members = {}
        for member in assigned:
            matches = [row for row in raw_rows if row["landing_key"] == member["landing_key"]]
            joined_count += max(len(matches), 1)
            if len(matches) > 1:
                duplicate_landing_count += 1
            if len(matches) != 1:
                bad_count += 1
                continue
            raw = matches[0]
            try:
                source_payload = json.loads(member["source_payload_json"])
            except (TypeError, ValueError):
                source_payload = None
            context_fields = (
                "source_dataset_id", "manifest_version", "route_id", "incident_id", "scope_hash",
                "scope_version", "scope_kind", "context_hash", "request_window_start", "request_window_end",
            )
            context_ok = all(_utc(raw.get(field)) == _utc(run.get(field)) for field in context_fields)
            source_ok = (
                isinstance(member.get("source_payload_json"), str)
                and hashlib.sha256(member["source_payload_json"].encode()).hexdigest() == member["payload_hash"]
                and member["payload_hash"] == raw.get("payload_hash")
                and source_payload == raw.get("raw_payload")
                and _safe(source_payload)
            )
            if not context_ok or not source_ok:
                bad_count += 1
            actual = {field: raw[field] for field in FIELDS if field != "source_event_key"}
            actual["source_event_key"] = member.get("source_event_key")
            member_facts[member["landing_key"]] = actual
            if len(matches) == 1:
                digest_members[member["landing_key"]] = actual
        actual_count = len(assigned)
        if actual_count != piece["member_count"]:
            missing_pieces += 1
        if actual_count > MAX_MEMBERS or joined_count > MAX_MEMBERS:
            overflow += 1
        proof_hash = digest_expected_members(digest_members) if digest_members else None
        piece_rows.append({
            "row_kind": "piece",
            "piece_index": piece["piece_index"],
            "expected_member_count": piece["member_count"],
            "actual_member_count": actual_count,
            "actual_joined_row_count": joined_count,
            "digest_input_count": len(digest_members),
            "proof_hash": proof_hash,
            "actual_first_landing_key": min(member["landing_key"] for member in assigned) if assigned else None,
            "actual_last_landing_key": max(member["landing_key"] for member in assigned) if assigned else None,
            "unique_member_count": len({member["landing_key"] for member in assigned}),
            "bad_payload_count": bad_count,
            "duplicate_landing_key_count": duplicate_landing_count,
        })
        total_bad += bad_count
        total_duplicate_landing += duplicate_landing_count
    duplicate_members = len(assignments) - len(actual_keys)
    summary = {
        "row_kind": "summary",
        "actual_row_count": len(assignments),
        "unique_member_count": len(actual_keys),
        "unassigned_member_count": sum(index is None for _, index in assignments),
        "duplicate_member_count": duplicate_members,
        "missing_piece_count": missing_pieces,
        "source_key_conflict_count": conflict_count,
        "bad_payload_count": total_bad,
        "duplicate_landing_key_count": total_duplicate_landing,
        "overflow_count": overflow,
    }
    return [summary, *piece_rows]


class ModelWindowRunSql(CursorSql):
    def fetch_all(self, query, values):
        if "proof_pieces_json" in values:
            self.calls.append((query, dict(values)))
            return _model_window_proof(self, values)
        if "FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_RECEIPT" in query and "ingest_run_id" in values:
            return [row for row in self.receipt_sql.receipts if row["ingest_run_id"] == values["ingest_run_id"]]
        if "FROM HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_INGEST_RUN" in query and "ingest_run_id" in values:
            return [row for row in self.receipt_sql.runs if row["run_id"] == values["ingest_run_id"]]
        return super().fetch_all(query, values)


def _window_run(rows):
    config = config_for(pagination_kind="window_raw_export_v1")
    sql = ModelWindowRunSql()
    client = CursorClient(rows)
    result = run_live_mode(client=client, sql_executor=sql, config=config, now=NOW)
    return sql, result, client, config


def _evidence(sql, result):
    work = result.outcomes[0].work
    attempts = [row for row in sql.receipt_sql.attempts if row["attempt_id"] == work.attempt_id]
    assert len(attempts) == 1
    run = next(row for row in sql.receipt_sql.runs if row["run_id"] == work.attempt_id)
    receipts = [row for row in sql.receipt_sql.receipts if row["ingest_run_id"] == run["run_id"]]
    assert len(receipts) == 1
    stored = receipts[0]
    receipt = MaterializationReceipt(**{key: stored[key] for key in (
        "status", "ingest_run_id", "row_count", "row_set_hash")})
    return work, run, stored, receipt


@pytest.mark.parametrize("route_id", ["41000008", "41000013"])
def test_window_materialization_uses_one_physical_run_and_grouped_receipt(route_id):
    rows = [payload(f"metric-{index}", route_id=route_id) for index in range(6)]
    config = config_for(route_id, pagination_kind="window_raw_export_v1")
    sql = ModelWindowRunSql()
    client = CursorClient(rows)
    result = run_live_mode(client=client, sql_executor=sql, config=config, now=NOW)
    assert result.outcomes[0].status == "complete"
    assert result.frontier_after == START.replace(minute=5)
    assert len(client.calls) == 1
    work, parent, stored, receipt = _evidence(sql, result)
    metadata = _metadata(parent)
    assert metadata["partition_kind"] == "window_raw_export_v1"
    assert metadata["raw_receipt_algorithm"] == "window_native_member_digest_v1"
    assert metadata["window_source_policy"] == {
        "row_count": config.pagination.row_count,
        "page_size": config.pagination.page_size,
        "deadline_seconds": config.pagination.deadline_seconds,
        "max_http_requests": config.pagination.max_http_requests,
    }
    window = metadata["window_export"]
    assert [page["offset"] for page in window["pages"]] == [0, 2, 4]
    assert [page["complete"] for page in window["pages"]] == [False, False, True]
    assert (window["export_row_count"], window["unique_member_count"], window["duplicate_count"]) == (6, 6, 0)
    assert stored["row_count"] == receipt.row_count == 6
    assert stored["export_row_count"] == 6 and stored["duplicate_count"] == 0
    assert parent["rows_landed"] == 6 and parent["rows_skipped_duplicate"] == 0
    assert len(sql.receipt_sql.runs) == 1
    assert len(sql.receipt_sql.receipts) == 1
    assert len(sql.receipt_sql.members) == len(sql.receipt_sql.raw) == 6
    assert all(member["ingest_run_id"] == work.attempt_id for member in sql.receipt_sql.members)
    assert len([query for query, _ in sql.calls if "CREATE TEMPORARY TABLE" in query]) == 1
    assert len([query for query, _ in sql.calls
                if query.startswith("MERGE INTO HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_RAW_LANDING")]) == 1
    assert sum(query.startswith("INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_INGEST_RUN")
               for query, _ in sql.calls) == 1
    grouped = [(query, params) for query, params in sql.calls if "proof_pieces_json" in params]
    assert grouped
    assert all(len(json.loads(params["proof_pieces_json"])) == 1 for _, params in grouped)
    assert not any("cursor_children" in _metadata(run) for run in sql.receipt_sql.runs)
    current = read_current_raw_membership(sql, work)
    assert current.receipt.row_count == 6
    assert {row["raw_payload"]["MetricName"] for row in current.members} == {
        row["MetricName"] for row in rows
    }


def test_window_current_membership_hashes_the_rows_it_returns(monkeypatch):
    from observe_ingest import live_landing

    sql, result, _, _ = _window_run([payload("metric-0"), payload("metric-1")])
    assert result.outcomes[0].status == "complete"
    work, _, _, _ = _evidence(sql, result)
    original = live_landing._iter_members
    calls = []

    def mutate_before_returned_member_read(*args, **kwargs):
        calls.append(kwargs.get("include_payload"))
        if kwargs.get("include_payload"):
            sql.receipt_sql.raw[0]["scope_version"] = "changed-after-cold-proof"
        yield from original(*args, **kwargs)

    monkeypatch.setattr(live_landing, "_iter_members", mutate_before_returned_member_read)
    with pytest.raises(ValueError, match="context"):
        read_current_raw_membership(sql, work)
    assert calls == [False, True]



def test_window_materialization_anchors_after_full_proof_then_rechecks_grouped(monkeypatch):
    from copy import deepcopy

    from observe_ingest import live_landing

    original_operation = live_landing.NativeProofOperation
    operations = []

    class TrackedOperation(original_operation):
        def __init__(self):
            super().__init__()
            self.anchors_at_close = None
            operations.append(self)

        def close(self):
            self.anchors_at_close = deepcopy(self.anchors)
            super().close()

    from observe_ingest import live_window_export

    original_iter = live_landing._iter_members
    original_summary = live_window_export.window_native_summary
    semantic_passes = []
    final_metadata_visible = []
    anchor_states_at_grouped_proof = []

    def counted_iter(*args, **kwargs):
        semantic_passes.append(kwargs.get("include_payload"))
        yield from original_iter(*args, **kwargs)

    def record_anchor_state(sql_executor, run_id, work, metadata):
        run = next(row for row in sql_executor.executor.receipt_sql.runs if row["run_id"] == run_id)
        final_metadata_visible.append("window_export" in _metadata(run))
        anchor_states_at_grouped_proof.append(bool(operations[0].anchors))
        return original_summary(sql_executor, run_id, work, metadata)

    monkeypatch.setattr(live_landing, "NativeProofOperation", TrackedOperation)
    monkeypatch.setattr(live_landing, "_iter_members", counted_iter)
    monkeypatch.setattr(live_window_export, "window_native_summary", record_anchor_state)
    sql, result, _, _ = _window_run([payload("metric-0"), payload("metric-1")])
    assert result.outcomes[0].status == "complete"
    assert semantic_passes == [False]
    assert final_metadata_visible == [True, True, True]
    assert anchor_states_at_grouped_proof == [False, True, True]
    assert len(operations) == 1
    operation = operations[0]
    run = next(row for row in sql.receipt_sql.runs if row["run_id"] == result.outcomes[0].work.attempt_id)
    assert operation.anchors_at_close is not None
    assert run["run_id"] in operation.anchors_at_close
    assert "window_export" in _metadata(run)
    assert operation.closed and not operation.anchors
    grouped_calls = [(query, params) for query, params in sql.calls if "proof_pieces_json" in params]
    assert len(grouped_calls) == 3


def test_window_operation_anchor_rejects_policy_change_and_closed_reuse(monkeypatch):
    from observe_ingest import live_landing

    sql, result, _, _ = _window_run([payload("metric-0"), payload("metric-1")])
    assert result.outcomes[0].status == "complete"
    work, run, _, receipt = _evidence(sql, result)
    operation = live_landing.NativeProofOperation()
    original_iter = live_landing._iter_members
    semantic_passes = []

    def counted_iter(*args, **kwargs):
        semantic_passes.append(kwargs.get("include_payload"))
        yield from original_iter(*args, **kwargs)

    monkeypatch.setattr(live_landing, "_iter_members", counted_iter)
    live_landing.verify_raw_receipt(sql, work, receipt, operation)
    live_landing.verify_raw_receipt(sql, work, receipt, operation)
    assert semantic_passes == [False]
    assert run["run_id"] in operation.anchors
    document = json.loads(run["raw_manifest"])
    document["run_metadata"]["captured_at_utc"] = "2026-11-18T00:01:00+00:00"
    run["raw_manifest"] = json.dumps(document)
    with pytest.raises(ValueError, match="policy changed"):
        live_landing.verify_raw_receipt(sql, work, receipt, operation)
    operation.close()
    assert not operation.anchors
    with pytest.raises(ValueError, match="closed"):
        live_landing.verify_raw_receipt(sql, work, receipt, operation)


def test_window_failed_first_full_proof_does_not_create_anchor():
    from observe_ingest import live_landing

    sql, result, _, _ = _window_run([payload("metric-0"), payload("metric-1")])
    assert result.outcomes[0].status == "complete"
    work, _, _, receipt = _evidence(sql, result)
    sql.receipt_sql.raw[0]["scope_version"] = "changed-before-first-proof"
    operation = live_landing.NativeProofOperation()
    with pytest.raises(ValueError, match="context"):
        live_landing.verify_raw_receipt(sql, work, receipt, operation)
    assert not operation.anchors
    operation.close()


def test_window_staged_source_event_key_must_match_observed_member(monkeypatch):
    from observe_ingest import live_landing

    original = live_landing.LiveRawReceiptWriter.batch_landed

    def change_observed_key(self, rows):
        if self.window_client is not None:
            self.window_expected[rows[0].landing_key]["source_event_key"] = "0" * 64
        return original(self, rows)

    monkeypatch.setattr(live_landing.LiveRawReceiptWriter, "batch_landed", change_observed_key)
    sql, result, _, _ = _window_run([payload("metric-0"), payload("metric-1")])
    assert result.outcomes[0].status == "failed"
    assert not sql.receipt_sql.receipts
    assert not sql.receipt_sql.members


@pytest.mark.parametrize(
    "rows_landed,rows_skipped_duplicate,valid",
    [(0, 3, True), (2, 1, True), (3, 0, False)],
)
def test_window_receipt_rechecks_physical_inserted_and_skipped_counts(rows_landed, rows_skipped_duplicate, valid):
    from observe_ingest import live_landing

    sql, result, _, _ = _window_run([payload("metric-a"), payload("metric-a"), payload("metric-b")])
    assert result.outcomes[0].status == "complete"
    work, run, _, receipt = _evidence(sql, result)
    assert _metadata(run)["window_export"]["unique_member_count"] == 2
    run["rows_landed"] = rows_landed
    run["rows_skipped_duplicate"] = rows_skipped_duplicate
    operation = live_landing.NativeProofOperation()
    if valid:
        live_landing.verify_raw_receipt(sql, work, receipt, operation)
    else:
        with pytest.raises(ValueError, match="window physical RUN counts"):
            live_landing.verify_raw_receipt(sql, work, receipt, operation)
        assert not operation.anchors
    operation.close()
