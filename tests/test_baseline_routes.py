import copy
import hashlib
import json
from datetime import datetime, timezone
from importlib.resources import files
from unittest.mock import Mock

import pytest

from notebooks.observe_ingest import _route_scope, _route_window
from observe_ingest.health_check import health_check
from observe_ingest.projections import build_projection_merge
from observe_ingest.route_manifest import load_route_manifest
from observe_ingest.types import Window

VERSION = "qoe-sample-baselines-v1"
WINDOW = Window(datetime(2026, 9, 8, 21, 10, tzinfo=timezone.utc),
                datetime(2026, 9, 15, 21, 10, tzinfo=timezone.utc))


def test_baseline_manifest_is_separate_pinned_and_aggregate_only():
    manifest = load_route_manifest(version=VERSION)
    assert len(VERSION) <= 32
    assert len(manifest.run_routes) == 2
    assert len(load_route_manifest(version="qoe-v1-e2e-sample").run_routes) == 14
    assert len(load_route_manifest(version="qoe-sample-controlup-v1").run_routes) == 4
    assert {r.route_id for r in manifest.run_routes} == {"wireless_ap_baseline_7d", "latency_baseline_7d"}
    for route in manifest.run_routes:
        assert route.scope["kind"] == "approved_reference_aggregate"
        assert route.projection_table == "QOE_REFERENCE_SNAPSHOT"
        assert _route_scope(None, route, manifest, WINDOW)[0] == route.scope["filter_opal"]
        assert hashlib.sha256(route.scope["filter_opal"].encode()).hexdigest() == route.scope["approved_opal_sha256"]
        assert _route_window(route, WINDOW) == WINDOW
        assert not {"labels", "edge_name", "site_id", "timestamp"} & set(route.scope["approved_fields"])
        with pytest.raises(ValueError):
            _route_window(route, Window(WINDOW.start, datetime(2026, 9, 16, tzinfo=timezone.utc)))


@pytest.mark.parametrize("mutation", ["field", "opal", "hash", "window"])
def test_baseline_manifest_rejects_changed_contract(mutation):
    path = files("observe_ingest").joinpath("routes/qoe_incident_sample_baselines_v1.json")
    data = copy.deepcopy(json.loads(path.read_text()))
    scope = data["routes"][0]["scope"]
    if mutation == "field":
        scope["approved_fields"].append("edge_name")
    elif mutation == "opal":
        scope["filter_opal"] += " "
    elif mutation == "hash":
        scope["approved_opal_sha256"] = "0" * 64
    else:
        scope["window"]["end_utc"] = "2026-09-16T21:10:00Z"
    with pytest.raises(ValueError):
        load_route_manifest(data)


def test_baseline_health_check_fails_before_probe():
    client = Mock()
    with pytest.raises(ValueError, match="disabled"):
        health_check(client=client, manifest=load_route_manifest(version=VERSION), window=WINDOW)
    client.probe_dataset.assert_not_called()


@pytest.mark.parametrize("dataset, grain, fields", [
    ("41000003", ("site_code",), ("site_code", "median", "p10", "p90", "poll_count")),
    ("41000001", ("site_code", "direction", "utc_hour"),
     ("site_code", "direction", "utc_hour", "median", "p16", "p84", "p95", "n")),
])
def test_baseline_projection_uses_complete_grain_and_only_approved_fields(dataset, grain, fields):
    sql = build_projection_merge(dataset_id=dataset, scope_kind="approved_reference_aggregate")
    assert sql.startswith("MERGE INTO STG_OBSERVE.QOE_REFERENCE_SNAPSHOT")
    assert "FLATTEN" not in sql
    assert 'RAW_PAYLOAD:"labels"' not in sql
    for field in fields:
        assert f'RAW_PAYLOAD:"{field}"' in sql
    key = sql.split(" AS REFERENCE_KEY_HASH")[0].split(" AS SNAPSHOT_AT_UTC, ")[1]
    for field in grain:
        assert f'RAW_PAYLOAD:"{field}"::VARCHAR' in key
    assert key.count("::VARCHAR, '')") == len(grain)
    assert "l.ROUTE_ID AS REFERENCE_TYPE" in sql


def test_latency_success_and_utc_hour_are_explicit():
    route = load_route_manifest(version=VERSION).route_for("41000001", "latency_baseline_7d")
    assert 'not is_null(float64(value))' in route.scope["filter_opal"]
    assert 'int64(format_time(row_start_time(), "HH24", "UTC"))' in route.scope["filter_opal"]
    assert 'hour(' not in route.scope["filter_opal"]
    assert route.scope["successful_poll_definition"] == "non-null numeric value"


@pytest.mark.parametrize("dataset, row", [
    ("41000003", {"site_code": "MEHOSP1", "median": 1.0, "p10": 1.0, "p90": 2.0, "poll_count": 3}),
    ("41000001", {"site_code": "MEHOSP1", "direction": "RX", "utc_hour": 2,
                  "median": 1.0, "p16": 0.5, "p84": 2.0, "p95": 3.0, "n": 4}),
])
def test_aggregate_percentile_changes_fail_second_snapshot_and_keep_payload_audit(dataset, row):
    from observe_ingest.manifest import load_manifest
    from observe_ingest.pipeline import run
    from tests.unit.test_approved_route_opal import ApprovedClient
    from tests.unit.test_pipeline import FakeExecutor

    class InsertOnlyExecutor(FakeExecutor):
        def __init__(self):
            super().__init__()
            self.keys = set()
            self.hashes = []

        def execute(self, sql, params):
            affected = super().execute(sql, params)
            if "batch_json" in params:
                self.hashes.extend(r["payload_hash"] for r in self.batch_rows)
            if sql.startswith("MERGE INTO STG_OBSERVE.OBSERVE_RAW_LANDING"):
                new = {r["landing_key"] for r in self.batch_rows} - self.keys
                self.keys.update(new)
                return len(new)
            return affected

    route_manifest = load_route_manifest(version=VERSION)
    route = route_manifest.route_for(dataset)
    manifest = load_manifest({"version": VERSION, "route_id": route.route_id,
                              "required_fields": route.scope["approved_fields"],
                              "approved_fields": route.scope["approved_fields"],
                              "scope_kind": "approved_reference_aggregate",
                              "approved_filter": route.scope["filter_opal"],
                              "approved_opal_sha256": route.scope["approved_opal_sha256"]})
    executor = InsertOnlyExecutor()
    results = []
    for i, payload in enumerate([row, {**row, "median": 1.01}]):
        results.append(run(client=ApprovedClient(payload), sql_executor=executor,
                           manifest=manifest, window=WINDOW, incident_id="INC0010001", run_id=f"R{i}",
                           initial_watermark=None, dataset_id=dataset, started_at=WINDOW.end,
                           opal=manifest.approved_filter))
    # A deduplicated re-run must not become the latest successful baseline run (decision 141).
    assert [r.status for r in results] == ["success", "failure"]
    assert results[1].error_class == "partial"
    assert [r.rows_landed for r in results] == [1, 0]
    assert results[1].rows_skipped_duplicate == 1
    assert executor.hashes[0] != executor.hashes[1]


def test_aggregate_merge_matches_legacy_context_grain_without_updates():
    from observe_ingest.snowflake_sql import build_landing_batch_merge
    sql = build_landing_batch_merge("STG_OBSERVE", "OBSERVE_RAW_LANDING", "STAGE",
                                    aggregate_grain=("site_code", "direction", "utc_hour"))
    assert "tgt.context_hash = src.context_hash" in sql
    for field in ("site_code", "direction", "utc_hour"):
        assert f'tgt.raw_payload:"{field}"' in sql
    assert "WHEN MATCHED" not in sql
    sql = build_projection_merge(dataset_id="41000001", scope_kind="approved_reference_aggregate")
    assert "tgt.CONTEXT_HASH = src.CONTEXT_HASH" in sql
    assert "tgt.REFERENCE_KEY_HASH = src.REFERENCE_KEY_HASH" in sql


@pytest.mark.parametrize("grain", [("site_code",), ("site_code", "direction", "utc_hour")])
def test_aggregate_grain_hash_covers_each_dimension_and_ignores_values(grain):
    from observe_ingest.hashing import aggregate_grain_hash
    row = {"site_code": "MEHOSP1", "direction": "RX", "utc_hour": 2, "median": 3}
    digest = aggregate_grain_hash(row, grain)
    assert len(digest) == 64
    assert aggregate_grain_hash({**row, "median": 9}, grain) == digest
    for field in grain:
        assert aggregate_grain_hash({**row, field: "changed"}, grain) != digest
    with pytest.raises(KeyError):
        aggregate_grain_hash({}, grain)


def test_aggregate_merge_rejects_unsafe_grain():
    from observe_ingest.snowflake_sql import build_landing_batch_merge
    with pytest.raises(ValueError, match="unsafe"):
        build_landing_batch_merge("STG_OBSERVE", "OBSERVE_RAW_LANDING", "STAGE", aggregate_grain=("x;DELETE",))


@pytest.mark.parametrize("dataset", ["41000003", "41000001", "41000020", "41000021"])
def test_reference_projection_reads_shared_grain_contract(monkeypatch, dataset):
    from observe_ingest.hashing import REFERENCE_AGGREGATE_GRAINS
    monkeypatch.setitem(REFERENCE_AGGREGATE_GRAINS, dataset, ("contract_probe",))
    sql = build_projection_merge(dataset_id=dataset, scope_kind="approved_reference_aggregate")
    assert 'RAW_PAYLOAD:"contract_probe"::VARCHAR' in sql
