import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from observe_ingest.client import ObserveClient
from observe_ingest.live_landing import verify_raw_receipt
from observe_ingest.live_notebook import parse_live_config, run_live_mode
from observe_ingest.live_partitions import _metadata
from observe_ingest.live_runtime import MaterializationReceipt
from tests.unit.test_live_notebook import IngestionSql, prom_config


class CohortSql(IngestionSql):
    def fetch_all(self, sql, p):
        if "partition_key" in p:
            selected = []
            for run in self.receipt_sql.runs:
                meta = _metadata(run)
                if (run["status"] == "success" and run["scope_hash"] == p["scope_hash"]
                        and meta.get("parent_scope_hash") == p["parent_scope_hash"]
                        and meta.get("partition_key") == p["partition_key"]
                        and run["request_window_start"] == p["window_start"]
                        and run["request_window_end"] == p["window_end"]):
                    selected.extend(r for r in self.receipt_sql.receipts if r["ingest_run_id"] == run["run_id"])
            return selected[-1:]
        return super().fetch_all(sql, p)


def run_two_cohorts(monkeypatch, fail_second=False, sql=None, empty_ids=()):
    import observe_ingest.live_partitions as partitions
    monkeypatch.setattr(partitions, "COHORT_ID_LIMIT", 1)
    monkeypatch.setattr(partitions, "initial_cohorts", lambda ids: tuple((value,) for value in sorted(ids)))
    raw = prom_config()
    raw.update(max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0)
    raw["scope_snapshot"]["sources"] = [
        {"domain": "sdwan", "native_id": value, "logical_id": value, "catalog_present": True,
         "source_site_code": None, "reporting_present": False}
        for value in ("a", "b")]
    config = parse_live_config(json.dumps(raw))
    calls = []
    def post(url, **kwargs):
        opal = kwargs["json"]["query"]["stages"][0]["pipeline"]
        calls.append(opal)
        native_id = "a" if '= "a"' in opal else "b"
        payload = {"timestamp": "2026-11-18T00:01:00Z", "labels": {"logical_id": native_id},
                   "metric": "latency", "value": "0.1", "meta": {}}
        return SimpleNamespace(status_code=206 if fail_second and native_id == "b" else 200,
                               headers={}, text="" if native_id in empty_ids else json.dumps(payload) + "\n",
                               close=lambda: None)
    client = ObserveClient(SimpleNamespace(post=post), lambda _: None, "https://test.observeinc.com", "1", "unused",
                           row_count=100000, max_window_split_depth=0)
    sql = sql or CohortSql()
    result = run_live_mode(client=client, sql_executor=sql, config=config,
                           now=datetime(2026, 11, 18, 0, 10, tzinfo=timezone.utc))
    return sql, result, calls, config


def test_two_actual_scope_cohorts_publish_only_versioned_parent_proof(monkeypatch):
    sql, result, calls, config = run_two_cohorts(monkeypatch)
    assert result.outcomes[0].status == "complete"
    assert calls == ['filter labels.logical_id = "a"', 'filter labels.logical_id = "b"']
    children = [run for run in sql.receipt_sql.runs if "parent_scope_hash" in _metadata(run)]
    parent = next(run for run in sql.receipt_sql.runs if "partition_kind" in _metadata(run))
    assert len(children) == 2
    assert len({run["scope_hash"] for run in children} | {parent["scope_hash"]}) == 3
    assert parent["scope_hash"] == config.manifest.scope_hash
    assert not any(member["ingest_run_id"] == parent["run_id"] for member in sql.receipt_sql.members)
    assert {row["scope_hash"] for row in sql.receipt_sql.raw} == {run["scope_hash"] for run in children}
    for child in children:
        meta = _metadata(child)
        assert meta["request_query_hash"] == child["scope_hash"]
        assert meta["request_query_opal"] in calls
    assert _metadata(parent)["partition_hash_algorithm"] == "ordered_child_receipts_sha256_v1"
    assert len([query for query, params in sql.calls if query.startswith("MERGE INTO")]) == 2


def test_failed_child_blocks_parent_then_retry_reuses_completed_child(monkeypatch):
    sql, first, calls, config = run_two_cohorts(monkeypatch, fail_second=True)
    assert first.frontier_after == config.bootstrap_start
    assert not any("partition_kind" in _metadata(run) for run in sql.receipt_sql.runs)
    sql, second, calls, config = run_two_cohorts(monkeypatch, sql=sql)
    assert second.outcomes[0].status == "complete"
    assert calls == ['filter labels.logical_id = "b"']


@pytest.mark.parametrize("mutation", [
    "missing", "duplicate", "scope", "child_failed", "query", "hash", "conflict_count",
])
def test_parent_reverification_rejects_proof_or_child_corruption(monkeypatch, mutation):
    sql, result, calls, config = run_two_cohorts(monkeypatch)
    parent = next(run for run in sql.receipt_sql.runs if "partition_kind" in _metadata(run))
    document = json.loads(parent["raw_manifest"])
    plan = document["run_metadata"]["partition_children"]
    if mutation == "missing":
        plan.pop()
    elif mutation == "duplicate":
        plan.append(plan[0])
    elif mutation == "scope":
        plan[0]["scope_hash"] = "f" * 64
    elif mutation != "conflict_count":
        child = next(run for run in sql.receipt_sql.runs if run["run_id"] == plan[0]["ingest_run_id"])
        if mutation == "child_failed":
            child["status"] = "failure"
        else:
            child_doc = json.loads(child["raw_manifest"])
            key = "request_query_opal" if mutation == "query" else "request_query_hash"
            child_doc["run_metadata"][key] = "filter true"
            child["raw_manifest"] = json.dumps(child_doc)
    parent["raw_manifest"] = json.dumps(document)
    stored = next(r for r in sql.receipt_sql.receipts if r["ingest_run_id"] == parent["run_id"])
    if mutation == "conflict_count":
        stored["source_key_conflict_count"] += 1
    receipt = MaterializationReceipt(**{key: stored[key] for key in (
        "status", "ingest_run_id", "row_count", "row_set_hash",
    )})
    with pytest.raises(ValueError):
        verify_raw_receipt(sql, result.outcomes[0].work, receipt)


@pytest.mark.parametrize("empty_ids", [("b",), ("a", "b")])
def test_parent_preserves_explicit_empty_child_proof_and_actual_context_readback(monkeypatch, empty_ids):
    from observe_ingest.live_partitions import read_partition_membership

    sql, result, calls, config = run_two_cohorts(monkeypatch, empty_ids=empty_ids)
    expected = 2 - len(empty_ids)
    assert result.outcomes[0].status == ("complete" if expected else "empty_complete")
    parent = next(run for run in sql.receipt_sql.runs if "partition_kind" in _metadata(run))
    proof = _metadata(parent)
    assert len(proof["partition_children"]) == 2
    assert sum(child["status"] == "empty_complete" for child in proof["partition_children"]) == len(empty_ids)
    stored = next(r for r in sql.receipt_sql.receipts if r["ingest_run_id"] == parent["run_id"])
    receipt = MaterializationReceipt(**{key: stored[key] for key in (
        "status", "ingest_run_id", "row_count", "row_set_hash",
    )})
    members = read_partition_membership(sql, result.outcomes[0].work, parent, receipt)
    assert len(members) == expected
    assert all(member["scope_hash"] != parent["scope_hash"] for member in members)


def run_threshold(monkeypatch, counts, *, sql=None, fail_path=None, raw_after_empty=False):
    import observe_ingest.live_partitions as partitions
    from observe_ingest.live_routes import get_live_route
    from tests.unit.test_live_notebook import route_config, synthetic_native_payload

    monkeypatch.setattr(partitions, "THRESHOLD_COHORT_ROW_TARGET", 1)
    raw = route_config("41000013")
    raw.update(max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0)
    config = parse_live_config(json.dumps(raw))
    queries = []
    def post(url, **kwargs):
        opal = kwargs["json"]["query"]["stages"][0]["pipeline"]
        if "group_by(path_id)" in opal:
            lines = [json.dumps({"path_id": key, "source_count": str(value)}) for key, value in counts.items()]
        elif "group_by()" in opal:
            lines = [json.dumps({"source_count": str(sum(counts.values()))})]
        else:
            queries.append(opal)
            ids = [key for key in counts if json.dumps(key) in opal]
            if raw_after_empty and not counts:
                ids = ["new"]
            lines = []
            for key in ids:
                for index in range(counts.get(key, 1)):
                    payload = synthetic_native_payload(get_live_route(config.route_id), config.bootstrap_start)
                    payload.update(path_id=key, MetricName=f"metric-{index}")
                    lines.append(json.dumps(payload))
            if fail_path and json.dumps(fail_path) in opal:
                return SimpleNamespace(status_code=206, headers={}, text="", close=lambda: None)
        return SimpleNamespace(status_code=200, headers={}, text="\n".join(lines), close=lambda: None)
    client = ObserveClient(SimpleNamespace(post=post), lambda _: None, "https://test.observeinc.com", "1", "unused",
                           row_count=100000, max_window_split_depth=0)
    sql = sql or CohortSql()
    result = run_live_mode(client=client, sql_executor=sql, config=config,
                           now=datetime(2026, 11, 18, 0, 10, tzinfo=timezone.utc))
    return sql, result, queries, config


def test_threshold_empty_catalog_cannot_publish_new_uncataloged_raw_rows(monkeypatch):
    sql, result, calls, config = run_threshold(monkeypatch, {}, raw_after_empty=True)
    assert result.frontier_after == config.bootstrap_start
    assert not sql.receipt_sql.receipts


def test_threshold_truly_empty_catalog_and_export_are_explicit_empty_complete(monkeypatch):
    sql, result, calls, config = run_threshold(monkeypatch, {})
    assert result.outcomes[0].status == "empty_complete"
    assert len(sql.receipt_sql.receipts) == 1
    assert calls == ["filter true"]


def test_threshold_retry_requeries_stale_completed_cohort_when_catalog_counts_change(monkeypatch):
    sql, first, calls, config = run_threshold(monkeypatch, {"a": 1, "b": 1}, fail_path="b")
    assert first.frontier_after == config.bootstrap_start
    sql, second, calls, config = run_threshold(monkeypatch, {"a": 2, "b": 1}, sql=sql)
    assert second.outcomes[0].status == "complete"
    assert calls == ['filter path_id = "a"', 'filter path_id = "b"']
    parent = next(run for run in sql.receipt_sql.runs if "partition_kind" in _metadata(run))
    assert parent["rows_landed"] == 3
