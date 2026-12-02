import copy
import hashlib
import json
import re
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from observe_ingest.hashing import (
    build_feature_context_hash,
    build_feature_materialization_id,
    build_feature_row_set_hash,
    build_feature_scope_hash,
)
from observe_ingest.live_feature_writer import (
    MATERIALIZATION,
    PROOF_VERSION,
    SOURCE_KIND,
    SOURCE_LINEAGE,
    CompletedFeatureReceipt,
    FeatureProofError,
    find_reusable_feature_receipt,
    make_feature_progress_store,
    verify_feature_receipt,
    write_prepared_feature_bucket,
    write_prepared_features,
)
from observe_ingest.live_features import load_live_feature_bundle, prepare_bucket
from observe_ingest.live_runtime import MaterializationReceipt
from observe_ingest.site_inventory import SourceIdentity
from tests.test_live_features import (
    WINDOW,
    ExportClient,
    clock_row,
    current_scope,
    wireless_poll,
    work_for,
)

BUNDLE = load_live_feature_bundle()


def fixture(name="wireless_site_5m", *, missing=False, scope=None):
    scope = scope or current_scope()
    values = {
        "sdwan_edge_heartbeat_5m": [{**clock_row(), "edge_key_material": "edge-a", "n_success_polls": "2",
                                     "n_null_placeholder_rows": "0", "latest_poll_outcome": "SUCCESS",
                                     "last_success_ts_utc": "2026-11-18T12:04:00.123456Z", "age_s": "59"}],
        "sdwan_link_5m": [{**clock_row(), "edge_key_material": "edge-a", "link_name_material": "uplink",
                          "link_up": "true", "link_silent": "false", "n_link_success_polls": "2",
                          "loss_pkts_p95": "2.5", "latency_p95_ms": "17.25", "n_loss_samples": "2",
                          "n_latency_samples": "4", "n_jitter_samples": "0"}],
        "sdwan_edge_quality_5m": [{**clock_row(), "edge_key_material": "edge-a", "direction": "RX",
                                  "state_prefix": "UNK", "avg_latency_ms": "11.5", "avg_jitter_ms": None,
                                  "lost_pkts_sum": "0", "n_loss_samples": "1", "n_latency_samples": "2",
                                  "n_jitter_samples": "0"}],
        "wireless_site_5m": [wireless_poll("2026-11-18T12:01:00.123456Z", client_count="9",
                                           site_type=scope.wireless["uuid-a"]["source_site_type"],
                                           client_good_health_count="7", client_health_pct="77.77777777777779",
                                           client_data_usage_bytes="18446744073709551617")],
        "qoe_collector_guard_5m": [{**clock_row(), "source_family": family, "reporters_24h": "50",
                                    "stale_count": "2", "stale_share": "0.04"}
                                   for family in ("SDWAN_EDGE", "WIRELESS_SITE")],
    }
    work = work_for(name, scope, BUNDLE)
    work = replace(work, attempt_id="attempt-" + name)
    prepared = prepare_bucket(ExportClient([] if missing else values[name]), work, scope)
    return work, prepared


def native_json(value):
    if isinstance(value, dict):
        return "{" + ",".join(json.dumps(key) + ":" + native_json(value[key]) for key in sorted(value)) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(native_json(item) for item in value) + "]"
    if isinstance(value, datetime):
        return json.dumps(value.isoformat(timespec="microseconds") + "Z")
    if isinstance(value, float):
        return format(value, ".16e")
    if isinstance(value, Decimal):
        return str(value)
    return json.dumps(value, ensure_ascii=True, separators=(",", ":"))


def simulated_native_hash(rows):
    encoded = sorted(native_json({key: value for key, value in row.items() if key != "created_at_utc"}) for row in rows)
    return hashlib.sha256(json.dumps(encoded, separators=(",", ":"), ensure_ascii=True).encode()).hexdigest()


def typed_value(value, kind):
    if value is None:
        return None
    if kind == "TIMESTAMP_NTZ":
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc).replace(tzinfo=None)
    if kind.startswith("NUMBER") or kind == "INTEGER":
        return Decimal(value)
    if kind == "FLOAT":
        return float(value)
    if kind == "BOOLEAN":
        assert type(value) is bool
    return copy.deepcopy(value)


class FakeSql:
    def __init__(self):
        self.tables = {}
        self.events = []
        self.snapshot = None
        self.mutate_insert = None
        self.mutate_readback = None
        self.fail_commit = False
        self.context = {"database": "HEALTH_OPS_DB", "schema": "STG_OBSERVE", "warehouse": "HEALTH_OPS_WH_S"}

    def _payload(self, sql, params, key="payload"):
        rows = json.loads(params[key])
        columns = dict(re.findall(r'f\.value:"([a-z0-9_]+)"::([A-Z_]+(?:\([0-9,]+\))?)', sql))
        variants = re.findall(r'IFF\(IS_NULL_VALUE\(f\.value:"([a-z0-9_]+)"\), NULL, f\.value:"\1"\)', sql)
        columns.update({name: "VARIANT" for name in variants})
        return [{name: typed_value(row[name], kind) for name, kind in columns.items()} for row in rows]

    def _selected(self, table, params):
        rows = self.tables.get(table, [])
        if "feature_materialization_id" in params:
            rows = [row for row in rows if row.get("feature_materialization_id") == params["feature_materialization_id"]
                    or (params.get("ingest_run_id") and row.get("ingest_run_id") == params["ingest_run_id"])]
        elif "ingest_run_id" in params:
            rows = [row for row in rows if row.get("ingest_run_id") == params["ingest_run_id"]]
        return copy.deepcopy(rows)

    def execute(self, sql, params):
        if sql in {"BEGIN", "COMMIT", "ROLLBACK"}:
            self.events.append((sql, None))
            if sql == "BEGIN":
                assert self.snapshot is None
                self.snapshot = copy.deepcopy(self.tables)
            elif sql == "COMMIT":
                if self.fail_commit:
                    raise RuntimeError("commit rejected")
                self.snapshot = None
            else:
                self.tables = self.snapshot
                self.snapshot = None
            return 0
        match = re.match(r"INSERT INTO ([A-Z0-9_.]+) \(([^)]+)\) SELECT ", sql)
        assert match, sql
        table, names = match.groups()
        rows = self._payload(sql, params)
        assert {name.lower().strip() for name in names.split(",")} == (set(rows[0]) if rows else set())
        self.events.append(("INSERT", table))
        self.tables.setdefault(table, []).extend(rows)
        if self.mutate_insert is not None:
            self.mutate_insert(table, self.tables[table])
        return len(rows)

    def fetch_all(self, sql, params):
        if "CURRENT_DATABASE()" in sql:
            return [self.context.copy()]
        if sql.startswith("WITH INPUT_ROWS"):
            rows = self._payload(sql, params)
            self.events.append(("INPUT", len(rows)))
            return [{"ROW_COUNT": len(rows), "ROW_SET_HASH": simulated_native_hash(rows)}]
        table_match = re.search(r"FROM (HEALTH_OPS_DB\.STG_OBSERVE\.[A-Z0-9_]+)", sql)
        assert table_match, sql
        table = table_match.group(1)
        rows = self._selected(table, params)
        if sql.startswith("WITH INPUT_KEYS"):
            keys = json.loads(params["keys_payload"])
            types = BUNDLE["routes"][params["feature_name"]]["column_types"]
            rows = [row for row in rows if any(all(row[key] == typed_value(value, types[key])
                                                   for key, value in grain.items()) for grain in keys)]
        if "CANONICAL_ROW_JSON" in sql:
            self.events.append(("PERSISTED_HASH", table))
            return [{"ROW_COUNT": len(rows), "ROW_SET_HASH": simulated_native_hash(rows)}]
        if sql.startswith("SELECT COUNT(*)"):
            return [{"ROW_COUNT": len(rows)}]
        self.events.append(("READBACK", table))
        if self.mutate_readback is not None:
            rows = self.mutate_readback(table, rows)
        return [{key.upper(): json.dumps(value) if isinstance(value, (dict, list)) else value
                 for key, value in row.items()} for row in reversed(rows)]


@pytest.mark.parametrize("name", tuple(BUNDLE["routes"]))
def test_all_five_materialize_reviewed_typed_rows_and_metadata(name):
    work, prepared = fixture(name)
    original = copy.deepcopy(prepared)
    sql = FakeSql()
    receipt = write_prepared_features(sql, work, prepared)
    assert isinstance(receipt, CompletedFeatureReceipt)
    assert receipt.status == "complete"
    assert receipt.ingest_run_id == work.attempt_id
    assert receipt.row_count == len(prepared.rows)
    assert receipt.source_kind == SOURCE_KIND
    assert receipt.proof_version == PROOF_VERSION
    assert receipt.proof["adapter_proof"] == original.proof
    assert prepared == original
    route = BUNDLE["routes"][name]
    stored = sql.tables[prepared.target_table]
    assert all(set(row) == set(route["column_types"]) for row in stored)
    expected_id = build_feature_materialization_id(
        feature_table=route["logical_table"], feature_version=BUNDLE["feature_version"],
        opal_sha256=hashlib.sha256(json.dumps(receipt.proof["query_contract"], sort_keys=True,
                                            separators=(",", ":"), ensure_ascii=True).encode()).hexdigest(),
        feature_context_hash=prepared.context_hash, replay_mode="as_of_event", window=WINDOW,
        ingest_run_id=work.attempt_id,
    )
    assert receipt.feature_materialization_id == expected_id
    assert stored[0]["scope_hash"] == build_feature_scope_hash(prepared.source_identities)
    assert stored[0]["context_hash"] == build_feature_context_hash(prepared.source_identities)
    assert stored[0]["feature_materialization_id"] == expected_id
    assert stored[0]["bucket_end_utc"] == WINDOW.end.replace(tzinfo=None)
    assert stored[0]["arrival_cutoff_utc"] is None
    ledger = sql.tables[MATERIALIZATION][0]
    assert ledger["status"] == "COMPLETED"
    assert ledger["row_set_hash"] == simulated_native_hash(stored) == receipt.row_set_hash
    assert ledger["source_kind"] == SOURCE_KIND
    assert len(sql.tables[SOURCE_LINEAGE]) == len(route["source_dataset_ids"])
    assert sql.events[-1] == ("COMMIT", None)
    first_insert = next(i for i, event in enumerate(sql.events) if event[0] == "INSERT")
    assert all(i < first_insert for i, event in enumerate(sql.events) if event[0] == "INPUT")
    verify_feature_receipt(sql, work, receipt.as_runtime_receipt())


def test_input_native_float_proof_is_not_replaced_by_python_hash():
    work, prepared = fixture("sdwan_edge_quality_5m")
    sql = FakeSql()
    receipt = write_prepared_features(sql, work, prepared)
    proof = receipt.proof
    assert proof["python_input_rows_hash"] != receipt.row_set_hash
    assert proof["native_whole_input"]["row_set_hash"] == receipt.row_set_hash
    row = sql.tables[prepared.target_table][0]
    assert row["avg_latency_ms"] == 11.5
    assert row["lost_pkts_sum"] == 0.0
    assert row["avg_jitter_ms"] is None
    assert proof["adapter_proof"]["packet_counter_policy"]["maximum_interval_s"] == 900
    assert proof["adapter_proof"]["counter_diagnostics"] == prepared.proof["counter_diagnostics"]


def test_wireless_full_identity_big_integer_nulls_and_unresolved_denominator():
    unknown = SourceIdentity("wireless", "uuid-unresolved", "MISSING", True, True, wireless_uuid="uuid-unresolved")
    scope = current_scope(extra_sources=[unknown], extra_wireless=[{
        "site_id": "uuid-unresolved", "source_site_code": "MISSING", "source_hierarchy": "unknown/site",
        "source_site_type": None,
    }], wireless_changes={"source_site_type": None})
    work, prepared = fixture(scope=scope)
    sql = FakeSql()
    receipt = write_prepared_features(sql, work, prepared)
    saved = sql.tables[prepared.target_table][0]
    assert saved["client_data_usage_bytes"] == Decimal(18446744073709551617)
    assert saved["site_id"] == "uuid-a"
    assert saved["model_series_id"] == "wireless:41000003:uuid-a"
    assert saved["source_site_type"] is None
    assert receipt.proof["adapter_proof"]["coverage"]["native_series_count"] == 2
    assert receipt.proof["adapter_proof"]["coverage"]["excluded_series_count"] == 1
    assert receipt.coverage_status == "SOURCE_GAPS_OR_EXCLUSIONS"


def test_missing_wireless_is_verified_materialization_not_metric_completion():
    work, prepared = fixture(missing=True)
    sql = FakeSql()
    receipt = write_prepared_features(sql, work, prepared)
    assert receipt.status == "complete"
    assert receipt.coverage_status == "SOURCE_GAPS_OR_EXCLUSIONS"
    row = sql.tables[prepared.target_table][0]
    assert row["n_site_samples"] == 0
    assert row["client_count"] is None
    assert row["issue_count"] is None


def test_empty_network_has_explicit_empty_completed_receipt_and_native_empty_hash():
    work, prepared = fixture("sdwan_edge_quality_5m", missing=True)
    sql = FakeSql()
    receipt = write_prepared_features(sql, work, prepared)
    assert receipt.status == "empty_complete"
    assert receipt.row_count == 0
    assert receipt.row_set_hash == simulated_native_hash([])
    assert prepared.target_table not in sql.tables
    assert receipt.coverage_status == "SOURCE_GAPS_OR_EXCLUSIONS"
    verify_feature_receipt(sql, work, receipt.as_runtime_receipt())


@pytest.mark.parametrize("tampering", ["fact", "identity", "duplicate", "drop", "readback_only", "commit"])
def test_mismatches_rollback_and_never_publish(tampering):
    work, prepared = fixture()
    sql = FakeSql()
    if tampering == "commit":
        sql.fail_commit = True
    elif tampering == "readback_only":
        def readback(table, rows):
            if table == prepared.target_table and rows:
                rows[0]["client_count"] += 1
            return rows
        sql.mutate_readback = readback
    else:
        def mutate(table, rows):
            if table != prepared.target_table:
                return
            if tampering == "fact":
                rows[0]["client_count"] += 1
            elif tampering == "identity":
                rows[0]["model_series_id"] = "different-UUID"
            elif tampering == "duplicate":
                rows.append(copy.deepcopy(rows[0]))
            else:
                rows.clear()
        sql.mutate_insert = mutate
    with pytest.raises((FeatureProofError, RuntimeError)):
        write_prepared_features(sql, work, prepared)
    assert sql.tables == {}
    assert sql.events[-1] == ("ROLLBACK", None)


def test_baseexception_rolls_back_not_just_exception():
    work, prepared = fixture()
    sql = FakeSql()
    def interrupt(table, rows):
        raise KeyboardInterrupt()
    sql.mutate_insert = interrupt
    with pytest.raises(KeyboardInterrupt):
        write_prepared_features(sql, work, prepared)
    assert sql.tables == {}
    assert sql.events[-1] == ("ROLLBACK", None)


@pytest.mark.parametrize("change", ["row", "target", "work", "sources", "proof"])
def test_mutated_adapter_batch_fails_before_any_insert(change):
    work, prepared = fixture()
    if change == "row":
        prepared.rows[0]["client_count"] = 111
    elif change == "target":
        prepared = replace(prepared, target_table="HEALTH_OPS_DB.STG_OBSERVE.QRC2_WIRELESS_SITE_5M")
    elif change == "work":
        work = replace(work, source_window=replace(work.source_window, end=WINDOW.end + timedelta(minutes=5)))
    elif change == "sources":
        prepared = replace(prepared, source_identities=())
    else:
        prepared.proof["source_kind"] = "RAW"
    sql = FakeSql()
    with pytest.raises((ValueError, FeatureProofError)):
        write_prepared_features(sql, work, prepared)
    assert not any(event[0] == "INSERT" for event in sql.events)


def test_disjoint_bounded_batches_and_independent_whole_input_not_hash_of_batch_hashes():
    sources = [SourceIdentity("wireless", f"uuid-{index}", "TSTAA", True, True, wireless_uuid=f"uuid-{index}")
               for index in range(4)]
    identities = [{"site_id": source.native_id, "source_site_code": "TSTAA", "source_hierarchy": "test/other/site",
                   "source_site_type": "Standalone"} for source in sources]
    work, prepared = fixture(scope=current_scope(extra_sources=sources, extra_wireless=identities))
    sql = FakeSql()
    receipt = write_prepared_features(sql, work, prepared, batch_row_limit=2)
    batches = receipt.proof["input_batches"]
    assert [batch["row_count"] for batch in batches] == [2, 2, 1]
    assert sum(batch["row_count"] for batch in batches) == 5
    assert receipt.proof["native_whole_input"]["row_set_hash"] == receipt.row_set_hash
    assert receipt.row_set_hash == simulated_native_hash(sql.tables[prepared.target_table])
    combined_batch_hashes = hashlib.sha256("".join(batch["row_set_hash"] for batch in batches).encode()).hexdigest()
    assert receipt.row_set_hash != combined_batch_hashes
    assert len({grain["site_id"] for batch in batches for grain in batch["grains"]}) == 5


def test_large_cohort_uses_batch_proof_and_labels_global_hash_as_post_verification_metadata():
    work, prepared = fixture()
    sql = FakeSql()
    receipt = write_prepared_features(sql, work, prepared, whole_input_byte_limit=1)
    assert receipt.proof["native_whole_input"] is None
    assert receipt.proof["native_materialization"]["row_set_hash"] == receipt.row_set_hash
    verify_feature_receipt(sql, work, receipt.as_runtime_receipt())


def test_input_batch_limit_rejects_single_oversize_row_before_sql_and_duplicate_grains():
    work, prepared = fixture()
    sql = FakeSql()
    with pytest.raises(ValueError, match="byte"):
        write_prepared_features(sql, work, prepared, batch_byte_limit=2)
    assert sql.events == []
    rows = prepared.rows + prepared.rows
    duplicate = replace(prepared, rows=rows,
                        proof={**prepared.proof, "python_output_rows_hash": build_feature_row_set_hash(rows)})
    with pytest.raises(ValueError, match="grain"):
        write_prepared_features(sql, work, duplicate)
    assert sql.events == []


def test_append_only_reuse_requires_explicit_completed_id_and_new_attempt_verification():
    work, prepared = fixture()
    sql = FakeSql()
    first = write_prepared_features(sql, work, prepared)
    with pytest.raises(FeatureProofError, match="exists"):
        write_prepared_features(sql, work, prepared)
    retry = replace(work, attempt_id="retry", cycle_id="next-cycle")
    assert find_reusable_feature_receipt(sql, retry) is None
    recovered = find_reusable_feature_receipt(sql, retry, feature_materialization_id=first.feature_materialization_id)
    assert recovered == first.as_runtime_receipt()
    reused = write_prepared_features(sql, retry, prepared, reuse_completed_id=first.feature_materialization_id)
    assert reused.feature_materialization_id == first.feature_materialization_id
    assert len(sql.tables[MATERIALIZATION]) == 1
    assert len(sql.tables[prepared.target_table]) == 1
    different = replace(retry, identity=replace(retry.identity, scope_hash="0" * 64))
    with pytest.raises(FeatureProofError):
        find_reusable_feature_receipt(sql, different, feature_materialization_id=first.feature_materialization_id)


@pytest.mark.parametrize("field,value", [
    ("proof_version", "other"), ("source_kind", "RAW"), ("row_set_hash", "0" * 64),
])
def test_feature_callbacks_refuse_untyped_or_corrupt_receipts(field, value):
    work, prepared = fixture()
    sql = FakeSql()
    receipt = write_prepared_features(sql, work, prepared)
    sql.tables[MATERIALIZATION][0][field] = value
    with pytest.raises(FeatureProofError):
        verify_feature_receipt(sql, work, receipt.as_runtime_receipt())


def test_progress_callbacks_route_only_feature_ledger_and_publish_after_commit():
    work, prepared = fixture()
    sql = FakeSql()
    store = make_feature_progress_store(sql, scheduler_owner="exclusive-derived-owner")
    assert store.find_reusable(work) is None
    calls = []
    class Progress:
        def complete(self, supplied_work, runtime_receipt):
            assert sql.events[-1] == ("COMMIT", None)
            assert type(runtime_receipt) is MaterializationReceipt
            store.verify_receipt(supplied_work, runtime_receipt)
            calls.append(runtime_receipt)
    receipt = write_prepared_features(sql, work, prepared, progress_store=Progress())
    assert calls == [receipt.as_runtime_receipt()]
    assert not any("RAW" in table for table in sql.tables)


def test_five_family_bucket_has_independent_progress_and_partial_failure_status():
    items = {name: fixture(name) for name in BUNDLE["routes"]}
    sql = FakeSql()
    calls = []
    class Progress:
        def start_attempt(self, work):
            calls.append((work.identity.route_id, "started"))
        def complete(self, work, receipt):
            verify_feature_receipt(sql, work, receipt)
            calls.append((work.identity.route_id, receipt.status))
        def fail(self, work, status):
            calls.append((work.identity.route_id, status))
    broken = items["sdwan_edge_quality_5m"][1]
    broken.rows[0]["avg_latency_ms"] += 1
    result = write_prepared_feature_bucket(
        sql, {name: pair[0] for name, pair in items.items()}, {name: pair[1] for name, pair in items.items()},
        progress_stores={name: Progress() for name in items},
    )
    assert result.status == "partial"
    assert len(result.outcomes) == 5
    failed_names = [outcome.feature_name for outcome in result.outcomes if outcome.status == "failed"]
    assert failed_names == ["sdwan_edge_quality_5m"]
    assert sum(status == "complete" for _, status in calls) == 4
    assert len(sql.tables[MATERIALIZATION]) == 4
    assert "failed" in [status for name, status in calls if name == "sdwan_edge_quality_5m"]



def test_query_contract_hash_binds_every_template_and_actual_execution_lineage():
    work, prepared = fixture("sdwan_edge_quality_5m")
    sql = FakeSql()
    receipt = write_prepared_features(sql, work, prepared)
    ledger = sql.tables[MATERIALIZATION][0]
    contract = receipt.proof["query_contract"]
    assert {entry["query_file"] for entry in contract["templates"]} == {
        "network_multiplicity_audit.opal", "network_post_reduction_audit.opal",
        "sdwan_edge_quality_5m.opal", "sdwan_edge_quality_5m_counter_diagnostics.opal",
    }
    canonical = json.dumps(contract, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    assert ledger["opal_sha256"] == hashlib.sha256(canonical.encode()).hexdigest()
    for entry in receipt.proof["execution_lineage"]:
        assert entry["query_sha256"] == prepared.proof["executions"][entry["execution_index"]]["opal_sha256"]
    assert len(receipt.proof["execution_lineage"]) == len(prepared.proof["executions"])
    assert receipt.proof["query_hash_semantics"] == "REVIEWED_TEMPLATE_SET_CONTRACT_NOT_ONE_SCOPED_QUERY"


@pytest.mark.parametrize("mutation", [
    "query", "drop_whole_input", "basis", "batch_bytes", "batch_limit", "semantic", "lineage",
])
def test_recovery_validates_original_contract_proof_not_just_its_persisted_hash(mutation):
    work, prepared = fixture()
    sql = FakeSql()
    receipt = write_prepared_features(sql, work, prepared)
    proof = sql.tables[MATERIALIZATION][0]["proof"]
    if mutation == "query":
        proof["query_contract"]["templates"][0]["template_sha256"] = "0" * 64
    elif mutation == "drop_whole_input":
        proof["native_whole_input"] = None
    elif mutation == "basis":
        proof["whole_hash_basis"] = "computed_from_batch_hashes"
    elif mutation == "batch_bytes":
        proof["input_batches"][0]["payload_bytes"] += 1
    elif mutation == "batch_limit":
        proof["batch_row_limit"] = 0
    elif mutation == "semantic":
        proof["semantic_readback"]["row_count"] += 1
    else:
        sql.tables[SOURCE_LINEAGE][0]["source_detail"]["site_metadata_hash"] = "0" * 64
    with pytest.raises(FeatureProofError):
        verify_feature_receipt(sql, work, receipt.as_runtime_receipt())


@pytest.mark.parametrize("limits", [
    {"batch_row_limit": True}, {"batch_row_limit": 501}, {"batch_byte_limit": 1_048_577},
    {"whole_input_byte_limit": 8_388_609}, {"whole_input_byte_limit": 0},
])
def test_input_limits_cannot_disable_bounds(limits):
    work, prepared = fixture()
    sql = FakeSql()
    with pytest.raises(FeatureProofError):
        write_prepared_features(sql, work, prepared, **limits)
    assert sql.events == []


def test_native_whole_input_mismatch_rolls_back_even_if_each_batch_hash_matches():
    work, prepared = fixture()
    sql = FakeSql()
    fetch = sql.fetch_all
    calls = 0
    def corrupt_whole(sql_text, params):
        nonlocal calls
        rows = fetch(sql_text, params)
        if sql_text.startswith("WITH INPUT_ROWS"):
            calls += 1
            if calls == 2:
                rows[0]["ROW_SET_HASH"] = "0" * 64
        return rows
    sql.fetch_all = corrupt_whole
    with pytest.raises(FeatureProofError):
        write_prepared_features(sql, work, prepared)
    assert sql.tables == {}
    assert not any(event == ("INSERT", MATERIALIZATION) for event in sql.events)


def test_native_input_count_mismatch_is_rejected_before_transaction():
    work, prepared = fixture()
    sql = FakeSql()
    fetch = sql.fetch_all
    def corrupt_count(sql_text, params):
        rows = fetch(sql_text, params)
        if sql_text.startswith("WITH INPUT_ROWS"):
            rows[0]["ROW_COUNT"] += 1
        return rows
    sql.fetch_all = corrupt_count
    with pytest.raises(FeatureProofError):
        write_prepared_features(sql, work, prepared)
    assert not any(event[0] in {"BEGIN", "INSERT"} for event in sql.events)


def test_completed_proof_does_not_alias_mutable_preparation():
    work, prepared = fixture()
    sql = FakeSql()
    receipt = write_prepared_features(sql, work, prepared)
    saved_proof = copy.deepcopy(receipt.proof["adapter_proof"])
    prepared.proof["coverage"]["missing_series_count"] += 10
    assert receipt.proof["adapter_proof"] == saved_proof


def test_five_family_completed_bucket_keeps_metric_completeness_unattested():
    items = {name: fixture(name) for name in BUNDLE["routes"]}
    sql = FakeSql()
    completed = []
    class Progress:
        def start_attempt(self, work):
            return None
        def complete(self, work, receipt):
            verify_feature_receipt(sql, work, receipt)
            completed.append(work.identity.route_id)
        def fail(self, work, status):
            raise AssertionError(status)
    result = write_prepared_feature_bucket(
        sql, {name: pair[0] for name, pair in items.items()}, {name: pair[1] for name, pair in items.items()},
        progress_stores={name: Progress() for name in items},
    )
    assert result.status == "extraction_complete"
    assert result.data_coverage_complete
    assert set(completed) == set(BUNDLE["routes"])
    assert result.metric_completeness == "NOT_ATTESTED"
    assert all(outcome.receipt.proof["metric_completeness"] == "NOT_ATTESTED" for outcome in result.outcomes)



@pytest.mark.parametrize("mutation", ["missing_coverage", "audit", "diagnostics", "unresolved_domain"])
def test_prepared_source_proof_cannot_hide_missing_or_unresolved_sources(mutation):
    name = "sdwan_edge_quality_5m" if mutation in {"audit", "diagnostics"} else "wireless_site_5m"
    work, prepared = fixture(name, missing=mutation == "missing_coverage")
    if mutation == "missing_coverage":
        prepared.proof["coverage"]["missing_series_count"] = 0
    elif mutation == "audit":
        prepared.proof["audits"] = {}
    elif mutation == "diagnostics":
        prepared.proof["counter_diagnostics"] = {}
    else:
        prepared.proof["coverage"]["native_series_count"] = 0
    sql = FakeSql()
    with pytest.raises(FeatureProofError):
        write_prepared_features(sql, work, prepared)
    assert sql.events == []


def test_out_of_scope_input_grain_cannot_be_accepted_by_rehashing_prepared_rows():
    work, prepared = fixture()
    rows = ({**prepared.rows[0], "site_id": "other-uuid"},)
    prepared = replace(prepared, rows=rows,
                       proof={**prepared.proof, "python_output_rows_hash": build_feature_row_set_hash(rows)})
    with pytest.raises(FeatureProofError):
        write_prepared_features(FakeSql(), work, prepared)



def test_repair_callback_cannot_reuse_a_previous_forward_attempt():
    work, prepared = fixture()
    sql = FakeSql()
    receipt = write_prepared_features(sql, work, prepared)
    repair = replace(work, kind="repair", attempt_id="new-repair", cycle_id="repair-cycle")
    with pytest.raises(FeatureProofError):
        verify_feature_receipt(sql, repair, receipt.as_runtime_receipt())
    store = make_feature_progress_store(sql, scheduler_owner="feature-owner")
    with pytest.raises(FeatureProofError):
        store._verify_receipt(repair, receipt.as_runtime_receipt())
    new_receipt = write_prepared_features(sql, repair, prepared)
    verify_feature_receipt(sql, repair, new_receipt.as_runtime_receipt())
    assert len(sql.tables[MATERIALIZATION]) == 2



def test_wrong_context_stops_all_bucket_progress_before_attempt_side_effects():
    items = {name: fixture(name) for name in BUNDLE["routes"]}
    sql = FakeSql()
    sql.context["database"] = "WRONG_DATABASE"
    calls = []
    class Progress:
        def start_attempt(self, work):
            calls.append("start")
        def complete(self, work, receipt):
            calls.append("complete")
        def fail(self, work, status):
            calls.append("fail")
    with pytest.raises(ValueError):
        write_prepared_feature_bucket(
            sql, {name: pair[0] for name, pair in items.items()}, {name: pair[1] for name, pair in items.items()},
            progress_stores={name: Progress() for name in items},
        )
    assert calls == []
    assert sql.tables == {}


def test_publication_and_failure_recording_errors_preserve_receipt_and_continue_routes():
    items = {name: fixture(name) for name in BUNDLE["routes"]}
    sql = FakeSql()
    bad_name = next(iter(BUNDLE["routes"]))
    calls = []
    class Progress:
        def start_attempt(self, work):
            calls.append((work.identity.route_id, "started"))
        def complete(self, work, receipt):
            if work.identity.route_id == bad_name:
                raise ConnectionError("private progress endpoint detail")
            verify_feature_receipt(sql, work, receipt)
            calls.append((work.identity.route_id, "complete"))
        def fail(self, work, status):
            if work.identity.route_id == bad_name:
                raise RuntimeError("private lost ownership detail")
            calls.append((work.identity.route_id, status))
    result = write_prepared_feature_bucket(
        sql, {name: pair[0] for name, pair in items.items()}, {name: pair[1] for name, pair in items.items()},
        progress_stores={name: Progress() for name in items},
    )
    assert result.status == "partial"
    failed = next(outcome for outcome in result.outcomes if outcome.feature_name == bad_name)
    assert failed.status == "publication_failed"
    assert failed.receipt.status == "complete"
    assert failed.error_class == "ConnectionError"
    assert failed.failure_recording_error_class == "RuntimeError"
    assert sum(status == "complete" for _, status in calls) == 4
    assert len(sql.tables[MATERIALIZATION]) == 5
    work = items[bad_name][0]
    retry = replace(work, attempt_id="retry-publication", cycle_id="retry-cycle")
    recovered = find_reusable_feature_receipt(sql, retry,
                                             feature_materialization_id=failed.receipt.feature_materialization_id)
    assert recovered == failed.receipt.as_runtime_receipt()


def test_direct_progress_error_exposes_durable_receipt_without_rollback():
    from observe_ingest.live_feature_writer import FeaturePublicationError
    work, prepared = fixture()
    sql = FakeSql()
    class Progress:
        def complete(self, work, receipt):
            raise RuntimeError("private publication error")
    with pytest.raises(FeaturePublicationError) as failure:
        write_prepared_features(sql, work, prepared, progress_store=Progress())
    receipt = failure.value.receipt
    assert receipt.status == "complete"
    assert len(sql.tables[MATERIALIZATION]) == 1
    assert sql.events[-1] == ("COMMIT", None)
    assert "private" not in str(failure.value)
    verify_feature_receipt(sql, work, receipt.as_runtime_receipt())


@pytest.mark.parametrize("method", ["verify", "reuse"])
def test_invalid_feature_identity_is_rejected_before_any_callback_sql(method):
    work, _ = fixture()
    work = replace(work, identity=replace(work.identity, route_id="41000001"))
    class ForbiddenSql:
        def fetch_all(self, sql, params):
            raise AssertionError("SQL issued for invalid feature work")
    with pytest.raises(FeatureProofError):
        if method == "verify":
            verify_feature_receipt(ForbiddenSql(), work, MaterializationReceipt("complete", "run", 1, "0" * 64))
        else:
            find_reusable_feature_receipt(ForbiddenSql(), work, feature_materialization_id="0" * 64)



def test_extraction_complete_bucket_with_silent_sources_is_not_data_coverage_complete():
    items = {name: fixture(name, missing=name in {"wireless_site_5m", "sdwan_edge_quality_5m"})
             for name in BUNDLE["routes"]}
    sql = FakeSql()
    class Progress:
        def start_attempt(self, work):
            return None
        def complete(self, work, receipt):
            verify_feature_receipt(sql, work, receipt)
        def fail(self, work, status):
            raise AssertionError(status)
    result = write_prepared_feature_bucket(
        sql, {name: pair[0] for name, pair in items.items()}, {name: pair[1] for name, pair in items.items()},
        progress_stores={name: Progress() for name in items},
    )
    assert result.status == "extraction_complete"
    assert result.coverage_status == "SOURCE_GAPS_OR_EXCLUSIONS"
    assert not result.data_coverage_complete
    assert result.metric_completeness == "NOT_ATTESTED"
    network = next(outcome for outcome in result.outcomes if outcome.feature_name == "sdwan_edge_quality_5m")
    assert network.status == "empty_complete"
    assert network.receipt.row_count == 0
    assert network.receipt.proof["adapter_proof"]["coverage"]["missing_series_count"] == 1



def test_bucket_scope_mismatch_stops_before_any_sql_or_progress_calls():
    items = {name: fixture(name) for name in BUNDLE["routes"]}
    sql_calls, progress_calls = [], []

    class CountingSql(FakeSql):
        def fetch_all(self, sql, params):
            sql_calls.append(sql)
            return super().fetch_all(sql, params)

        def execute(self, sql, params):
            sql_calls.append(sql)
            return super().execute(sql, params)

    class Progress:
        def start_attempt(self, work):
            progress_calls.append((work.identity.route_id, "start"))

        def complete(self, work, receipt):
            progress_calls.append((work.identity.route_id, "complete"))

        def fail(self, work, status):
            progress_calls.append((work.identity.route_id, "fail"))

    works = {name: replace(pair[0], identity=replace(pair[0].identity, scope_hash="0" * 64))
             for name, pair in items.items()}
    with pytest.raises(FeatureProofError):
        write_prepared_feature_bucket(
            CountingSql(), works, {name: pair[1] for name, pair in items.items()},
            progress_stores={name: Progress() for name in items},
        )
    assert sql_calls == []
    assert progress_calls == []
