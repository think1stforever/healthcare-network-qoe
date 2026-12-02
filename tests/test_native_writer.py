import json
from dataclasses import asdict

import pytest

from observe_ingest import live_landing
from observe_ingest.native_raw_proof import ALGORITHM, digest_expected_members
from tests.unit.test_live_landing import WORK, Sql, land_batch, landing, succeed


class NativeSql(Sql):
    def fetch_all(self, sql, params):
        if "WITH native_members AS" in sql:
            self.calls.append((sql, params))
            rows = {}
            for member in self.members:
                if member["ingest_run_id"] != params["ingest_run_id"]:
                    continue
                row = next(row for row in self.raw if row["landing_key"] == member["landing_key"])
                rows[row["landing_key"]] = {field: row[field] for field in live_landing.ROW_FIELDS}
                rows[row["landing_key"]]["source_event_key"] = member["source_event_key"]
            return [{"proof_algorithm": ALGORITHM, "row_count": len(rows),
                     "proof_hash": digest_expected_members(rows), "duplicate_key_count": 0,
                     "bad_payload_count": 0, "source_key_conflict_count": 0}]
        return super().fetch_all(sql, params)


def test_native_writer_binds_preinsert_input_digest_and_only_repeated_checks_skip_pages(monkeypatch):
    sql = NativeSql()
    sql.runs[0]["raw_manifest"]["run_metadata"]["raw_receipt_algorithm"] = ALGORITHM
    row = landing(1)
    sql.raw = [asdict(row)]
    operation = live_landing.NativeProofOperation()
    writer = live_landing.LiveRawReceiptWriter(sql, WORK, "run", native_proof=True, operation=operation)
    land_batch(writer, [row])
    writer.verify_complete()
    succeed(sql, 1)
    monkeypatch.setattr(live_landing, "_iter_members", lambda *a, **k: pytest.fail("repeat proof must not page"))
    live_landing.verify_raw_receipt(sql, WORK, writer.receipt, operation)
    assert writer.receipt.row_count == 1
    assert any("WITH native_members AS" in query for query, params in sql.calls)


def test_native_input_metadata_tamper_after_observation_fails_before_receipt():
    sql = NativeSql()
    sql.runs[0]["raw_manifest"]["run_metadata"]["raw_receipt_algorithm"] = ALGORITHM
    row = landing(1)
    sql.raw = [asdict(row)]
    writer = live_landing.LiveRawReceiptWriter(sql, WORK, "run", native_proof=True)
    land_batch(writer, [row])
    writer.expected[row.landing_key]["schema_hash"] = "changed"
    with pytest.raises(ValueError, match="input"):
        writer.verify_complete()
    assert not sql.receipts


def test_native_float_wire_is_explicitly_rejected_without_changing_old_algorithm():
    sql = NativeSql()
    row = landing(0.1)
    writer = live_landing.LiveRawReceiptWriter(sql, WORK, "run", native_proof=True)
    with pytest.raises(ValueError, match="floating"):
        writer.observe_source_line(row, json.dumps(row.raw_payload, separators=(",", ":")))


def test_unknown_proof_algorithm_fails_closed():
    sql = NativeSql()
    sql.runs[0]["raw_manifest"]["run_metadata"]["raw_receipt_algorithm"] = "unknown"
    with pytest.raises(ValueError, match="algorithm"):
        live_landing._read_run(sql, WORK, "run", False)


@pytest.mark.parametrize("writer_mode,marker", [(True, None), (False, ALGORITHM)])
def test_writer_proof_mode_must_match_persisted_run_contract(writer_mode, marker):
    sql = NativeSql()
    if marker:
        sql.runs[0]["raw_manifest"]["run_metadata"]["raw_receipt_algorithm"] = marker
    row = landing(1)
    sql.raw = [asdict(row)]
    writer = live_landing.LiveRawReceiptWriter(sql, WORK, "run", native_proof=writer_mode)
    land_batch(writer, [row])
    with pytest.raises(ValueError, match="algorithm"):
        writer.verify_complete()
    assert not sql.receipts


def test_native_proof_selection_requires_boolean():
    with pytest.raises(ValueError, match="boolean"):
        live_landing.LiveRawReceiptWriter(NativeSql(), WORK, "run", native_proof="true")


def test_native_writer_rejects_outside_native_scope_before_insert():
    import hashlib
    from dataclasses import replace

    sql = NativeSql()
    sql.runs[0]["raw_manifest"]["run_metadata"]["raw_receipt_algorithm"] = ALGORITHM
    row = landing(1)
    payload = {**row.raw_payload, "labels": {"logical_id": "outside"}}
    line = json.dumps(payload, separators=(",", ":"))
    row = replace(row, raw_payload=payload, payload_hash=hashlib.sha256(line.encode()).hexdigest())
    writer = live_landing.LiveRawReceiptWriter(sql, WORK, "run", native_proof=True)
    with pytest.raises(ValueError, match="scope"):
        writer.observe_source_line(row, line)
    assert not sql.members


def test_native_sql_binds_run_context_and_native_ids():
    sql = NativeSql()
    sql.runs[0]["raw_manifest"]["run_metadata"]["raw_receipt_algorithm"] = ALGORITHM
    row = landing(1)
    sql.raw = [asdict(row)]
    writer = live_landing.LiveRawReceiptWriter(sql, WORK, "run", native_proof=True)
    land_batch(writer, [row])
    writer.verify_complete()
    query, params = next((q, p) for q, p in sql.calls if "WITH native_members AS" in q)
    assert params["scope_hash"] == WORK.identity.scope_hash
    assert params["request_window_start"] == WORK.source_window.start
    assert json.loads(params["native_ids_json"]) == ["edge-one"]
    assert "L.context_hash IS NOT DISTINCT FROM %(context_hash)s" in query
    assert 'L.raw_payload:"labels"."logical_id"::VARCHAR' in query


def test_parent_seals_child_algorithm_and_rejects_mutable_marker(monkeypatch):
    from observe_ingest.live_partitions import _metadata
    from observe_ingest.live_runtime import MaterializationReceipt
    from tests.test_live_partition_integration import run_two_cohorts

    sql, result, calls, config = run_two_cohorts(monkeypatch)
    parent = next(run for run in sql.receipt_sql.runs if "partition_kind" in _metadata(run))
    child_proof = _metadata(parent)["partition_children"][0]
    assert child_proof.get("raw_receipt_algorithm", "canonical_member_json_v1") == "canonical_member_json_v1"
    child = next(run for run in sql.receipt_sql.runs if run["run_id"] == child_proof["ingest_run_id"])
    document = json.loads(child["raw_manifest"])
    document["run_metadata"]["raw_receipt_algorithm"] = ALGORITHM
    child["raw_manifest"] = json.dumps(document)
    stored = next(row for row in sql.receipt_sql.receipts if row["ingest_run_id"] == parent["run_id"])
    receipt = MaterializationReceipt(**{field: stored[field] for field in (
        "status", "ingest_run_id", "row_count", "row_set_hash",
    )})
    with pytest.raises(ValueError, match="algorithm"):
        live_landing.verify_raw_receipt(sql, result.outcomes[0].work, receipt)


def test_cold_later_native_verification_repeats_full_payload_guard(monkeypatch):
    sql = NativeSql()
    sql.runs[0]["raw_manifest"]["run_metadata"]["raw_receipt_algorithm"] = ALGORITHM
    row = landing(1)
    sql.raw = [asdict(row)]
    operation = live_landing.NativeProofOperation()
    writer = live_landing.LiveRawReceiptWriter(sql, WORK, "run", native_proof=True, operation=operation)
    land_batch(writer, [row])
    writer.verify_complete()
    succeed(sql, 1)
    operation.close()
    calls = []
    original = live_landing._iter_members
    def counted(*args, **kwargs):
        calls.append(kwargs.get("native_eligible"))
        yield from original(*args, **kwargs)
    monkeypatch.setattr(live_landing, "_iter_members", counted)
    live_landing.verify_raw_receipt(sql, WORK, writer.receipt)
    assert calls == [True]
    assert not operation.anchors
    with pytest.raises(ValueError, match="closed"):
        live_landing.verify_raw_receipt(sql, WORK, writer.receipt, operation)


def test_aggregate_mutation_after_full_pass_rejects_and_does_not_replace_anchor():
    sql = NativeSql()
    sql.runs[0]["raw_manifest"]["run_metadata"]["raw_receipt_algorithm"] = ALGORITHM
    row = landing(1)
    sql.raw = [asdict(row)]
    operation = live_landing.NativeProofOperation()
    writer = live_landing.LiveRawReceiptWriter(sql, WORK, "run", native_proof=True, operation=operation)
    land_batch(writer, [row])
    writer.verify_complete()
    succeed(sql, 1)
    anchor = operation.anchors["run"]
    sql.raw[0]["schema_hash"] = "tampered"
    with pytest.raises(ValueError, match="changed after"):
        live_landing.verify_raw_receipt(sql, WORK, writer.receipt, operation)
    assert operation.anchors["run"] is anchor


def test_cold_native_tagged_unsafe_stored_float_is_rejected():
    sql = NativeSql()
    row = landing(0.1)
    sql.raw = [asdict(row)]
    writer = live_landing.LiveRawReceiptWriter(sql, WORK, "run")
    land_batch(writer, [row])
    writer.verify_complete()
    succeed(sql, 1)
    sql.runs[0]["raw_manifest"]["run_metadata"]["raw_receipt_algorithm"] = ALGORITHM
    with pytest.raises(ValueError, match="floating"):
        live_landing.verify_raw_receipt(sql, WORK, writer.receipt)


def test_native_operation_is_created_and_cleared_per_live_call_even_on_error(monkeypatch):
    from observe_ingest import live_notebook
    from tests.unit.test_live_notebook import valid_config

    seen = []
    base = live_landing.NativeProofOperation
    class ObservedOperation(base):
        def __init__(self):
            super().__init__()
            seen.append(self)
    monkeypatch.setattr(live_landing, "NativeProofOperation", ObservedOperation)
    monkeypatch.setattr(live_notebook, "run_cycle", lambda **kwargs: (_ for _ in ()).throw(RuntimeError("stop")))
    raw = valid_config()
    raw["proof_algorithm"] = ALGORITHM
    config = live_notebook.parse_live_config(json.dumps(raw))
    for index in range(2):
        with pytest.raises(RuntimeError, match="stop"):
            live_notebook.run_live_mode(client=None, sql_executor=None, config=config)
    assert len(seen) == 2 and seen[0] is not seen[1]
    assert all(operation.closed and not operation.anchors for operation in seen)


def test_native_children_publish_strict_v2_algorithm_bound_parent(monkeypatch):
    import tests.test_live_partition_integration as fixture
    from observe_ingest.live_partitions import _metadata, read_partition_membership
    from observe_ingest.live_runtime import MaterializationReceipt

    class NativeCohortSql(fixture.CohortSql):
        def fetch_all(self, sql, params):
            if "WITH native_members AS" in sql:
                return NativeSql.fetch_all(self.receipt_sql, sql, params)
            return super().fetch_all(sql, params)
    original = fixture.prom_config
    monkeypatch.setattr(fixture, "prom_config", lambda: {**original(), "proof_algorithm": ALGORITHM})
    sql, result, calls, config = fixture.run_two_cohorts(monkeypatch, sql=NativeCohortSql())
    assert result.outcomes[0].status == "complete"
    parent = next(run for run in sql.receipt_sql.runs if "partition_kind" in _metadata(run))
    assert _metadata(parent)["partition_kind"] == "partitioned_raw_export_v2"
    children = _metadata(parent)["partition_children"]
    assert all(child["raw_receipt_algorithm"] == ALGORITHM for child in children)
    stored = next(row for row in sql.receipt_sql.receipts if row["ingest_run_id"] == parent["run_id"])
    receipt = MaterializationReceipt(**{field: stored[field] for field in (
        "status", "ingest_run_id", "row_count", "row_set_hash",
    )})
    assert len(read_partition_membership(sql, result.outcomes[0].work, parent, receipt)) == 2
