import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from observe_ingest.manifest import load_manifest
from observe_ingest.pipeline import run
from observe_ingest.projections import PROJECTION_TABLE_BY_DATASET_ID, build_projection_merge
from observe_ingest.route_manifest import load_route_manifest
from observe_ingest.scope import build_metric_filter, predicate_hash, validate_filter_only_opal
from observe_ingest.snowflake_sql import (
    LANDING_COLUMNS,
    build_landing_batch_merge,
    build_landing_stage_create,
    build_landing_stage_insert,
)
from observe_ingest.types import Window

REPO = Path(__file__).parents[2]
EDGE_PREFIXES = ("MEHOSP1", "MECLIN1", "MEHOSP2", "MEHOSP3", "MECLIN2", "MEOFFC1", "MECLIN3", "MECLIN4")
SITE_CODES = (
    "MECLIN1",
    "MECLIN2",
    "MECLIN3",
    "MECLIN4",
    "MECLIN8",
    "MECLIN9",
    "MECLN10",
    "MECLN11",
    "MECLN12",
    "MECLN13",
    "MECLN14",
    "MECLN15",
    "MEDIAG1",
    "MEDIAG2",
    "MEHOSP1",
    "MEHOSP2",
    "MEHOSP3",
    "MEOFFC1",
)
PRIMARY_CODES = ("MECLIN5", "MECLIN6", "MECLIN7")
ALL_SITE_CODES = SITE_CODES + PRIMARY_CODES
ALL_EDGE_PREFIXES = EDGE_PREFIXES + PRIMARY_CODES
E2E_IDS = (
    "41000001", "41000009", "41000010", "41000011", "41000012", "41000014", "41000015", "41000016",
    "41000013", "41000008", "41000007", "41000002", "41000006", "41000003",
)


def _utc(*values):
    return datetime(*values, tzinfo=timezone.utc)


def _window():
    return Window(_utc(2026, 9, 15, 20, 45), _utc(2026, 9, 16, 4, 15))


def test_filter_only_validator_allows_one_filter_statement():
    opal = 'filter starts_with(string(labels.edge_name), "MEHOSP1") or starts_with(string(labels.edge_name), "MECLIN1")'
    assert validate_filter_only_opal(opal) == opal


@pytest.mark.parametrize(
    "opal",
    [
        "make_col x:1",
        "filter true\nmake_col x:1",
        "filter true; statsby group_by(x)",
        "filter true | make_col x:1",
        "statsby group_by(x)",
        "filter true\nfilter false",
    ],
)
def test_filter_only_validator_rejects_every_non_filter_pipeline(opal):
    with pytest.raises(ValueError):
        validate_filter_only_opal(opal)


def test_filter_validator_requires_the_manifest_approved_predicate():
    with pytest.raises(ValueError, match="approved"):
        validate_filter_only_opal("filter true", approved_filter="filter false")


def test_scope_hash_is_sha256_of_exact_filter_text():
    opal = 'filter site_code = "MEHOSP1"'
    assert predicate_hash(opal) == predicate_hash(opal)
    assert len(predicate_hash(opal)) == 64
    assert predicate_hash(opal) != predicate_hash(opal + " ")


def test_dynamic_metric_filter_is_stable_and_escaped():
    assert build_metric_filter(["z", 'a"b', "z"]) == f'filter metric = "a{chr(92)}"b" or metric = "z"'
    with pytest.raises(ValueError, match="empty"):
        build_metric_filter([])
    with pytest.raises(ValueError, match="invalid"):
        build_metric_filter(["metric", 1])


def test_e2e_manifest_keeps_default_v1_separate_and_has_exact_route_scope():
    default = load_route_manifest()
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    assert default.version == "qoe-v1.0.0"
    assert len(default.v1_dataset_ids) == 13
    assert manifest.version == "qoe-v1-e2e-sample"
    assert manifest.v1_dataset_ids == default.v1_dataset_ids
    assert manifest.e2e_dataset_ids == E2E_IDS
    assert manifest.run_dataset_ids == E2E_IDS
    assert manifest.incident_window["start_utc"] == "2026-09-15T20:45:00Z"
    assert manifest.incident_window["end_utc"] == "2026-09-16T04:15:00Z"
    routes = {route.dataset_id: route for route in manifest.run_routes}
    assert len(routes) == 14
    assert all(route.landing_table == "OBSERVE_RAW_LANDING" for route in routes.values())
    assert routes["41000016"].projection_table is None
    assert routes["41000013"].scope["kind"] == "runtime_path_catalog"
    assert routes["41000013"].scope.get("filter_opal") in (None, "")
    assert routes["41000006"].scope["window_policy"] == "current_5m"
    assert routes["41000006"].scope["snapshot_kind"] == "post-incident-reference"
    assert routes["41000003"].included_in_v1 is False
    event_filter = "filter " + " or ".join(
        f'starts_with(string(labels.edge_name), "{code}")' for code in ALL_EDGE_PREFIXES
    )
    for dataset_id in E2E_IDS[:7]:
        assert routes[dataset_id].scope["filter_opal"] == event_filter
    name_filter = "filter " + " or ".join(
        f'starts_with(string(Name), "{code}")' for code in ALL_EDGE_PREFIXES
    )
    assert routes["41000002"].scope["filter_opal"] == name_filter
    site_filter = "filter " + " or ".join(f'site_code = "{code}"' for code in ALL_SITE_CODES)
    assert routes["41000006"].scope["filter_opal"] == site_filter
    assert routes["41000003"].scope["filter_opal"] == site_filter
    assert routes["41000016"].scope["kind"] == "runtime_metric_catalog"
    assert routes["41000016"].scope["filter_source_dataset_id"] == "41000001"
    assert "distinct metric names" in routes["41000016"].scope["filter_description"]


def test_e2e_manifest_site_codes_match_the_approved_csv():
    import csv

    csv_path = REPO / "tests" / "fixtures" / "sample_region_affected_sites.csv"
    with csv_path.open(newline="") as file:
        expected = tuple(sorted(row["site_code"] for row in csv.DictReader(file)))
    assert expected == tuple(sorted(SITE_CODES))
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    site_filter = manifest.route_for("41000006").scope["filter_opal"]
    assert all(f'"{code}"' in site_filter for code in expected)
    assert all(f'"{code}"' in site_filter for code in PRIMARY_CODES)
    scope = manifest.site_scope
    assert tuple(scope["secondary_list"]["site_codes"]) == expected
    assert tuple(scope["primary_list"]["site_codes"]) == PRIMARY_CODES


def test_projection_map_matches_binding_decision():
    assert PROJECTION_TABLE_BY_DATASET_ID == {
        "41000001": "QOE_NORMALIZED_METRIC",
        "41000009": "QOE_FEATURE_5M",
        "41000010": "QOE_FEATURE_5M",
        "41000003": "QOE_FEATURE_5M",
        "41000011": "QOE_COMPONENT_SCORE",
        "41000012": "QOE_COMPONENT_SCORE",
        "41000014": "QOE_COMPONENT_SCORE",
        "41000015": "QOE_COMPONENT_SCORE",
        "41000002": "QOE_ENTITY_SNAPSHOT",
        "41000006": "QOE_ENTITY_SNAPSHOT",
        "41000008": "QOE_REFERENCE_SNAPSHOT",
        "41000007": "QOE_REFERENCE_SNAPSHOT",
        "41000013": "QOE_REFERENCE_SNAPSHOT",
        "41000020": "QOE_SYNTHETIC_TEST",
        "41000021": "QOE_SYNTHETIC_TEST",
    }


def test_projection_sql_is_set_based_and_selects_complete_context_not_run_id():
    sql = build_projection_merge(dataset_id="41000001", schema="TELEMETRY_STG").upper()
    assert "MERGE INTO TELEMETRY_STG.QOE_NORMALIZED_METRIC" in sql
    assert "FROM TELEMETRY_STG.OBSERVE_RAW_LANDING" in sql
    for column in (
        "SOURCE_DATASET_ID", "ROUTE_ID", "MANIFEST_VERSION", "INCIDENT_ID", "REQUEST_WINDOW_START",
        "REQUEST_WINDOW_END", "SCOPE_HASH",
    ):
        assert column in sql
    assert "R.STATUS = 'SUCCESS'" in sql
    assert "R.STATUS = 'RUNNING'" in sql
    assert "R.RUN_ID = %(ACTIVE_RUN_ID)S" in sql
    assert "L.RUN_ID =" not in sql
    assert "LANDING_KEY" in sql
    assert 'RAW_PAYLOAD:"METRIC"' in sql
    assert 'RAW_PAYLOAD:"VALUE"' in sql


def test_landing_batch_sql_stages_json_and_deduplicates_one_chunk_before_merge():
    columns = set(LANDING_COLUMNS)
    assert {"incident_id", "scope_hash", "scope_version", "scope_kind", "context_hash"} <= columns
    create_sql = build_landing_stage_create("TELEMETRY_STG", "OBSERVE_RAW_LANDING", "QOE_STAGE_R1").upper()
    insert_sql = build_landing_stage_insert("TELEMETRY_STG", "QOE_STAGE_R1").upper()
    merge_sql = build_landing_batch_merge("TELEMETRY_STG", "OBSERVE_RAW_LANDING", "QOE_STAGE_R1").upper()
    assert "CREATE TEMPORARY TABLE" in create_sql
    assert "WHERE 1 = 0" in create_sql
    assert "FLATTEN" in insert_sql
    assert "BATCH_JSON" in insert_sql
    assert "MERGE INTO TELEMETRY_STG.OBSERVE_RAW_LANDING" in merge_sql
    assert "ROW_NUMBER()" in merge_sql
    assert "PARTITION BY LANDING_KEY" in merge_sql
    assert "WHEN NOT MATCHED THEN INSERT" in merge_sql
    assert "%(run_id)s AS RUN_ID" not in merge_sql


class _StatefulExecutor:
    def __init__(self):
        self.calls = []
        self.landing = {}
        self.staged = {}
        self.projections = []
        self.runs = {}
        self.typed_rows = {}
        self.transaction_snapshot = None

    def execute(self, sql, params):
        params = dict(params)
        self.calls.append((sql, params))
        upper = sql.upper()
        if upper == "BEGIN TRANSACTION":
            assert self.transaction_snapshot is None
            self.transaction_snapshot = (dict(self.runs), list(self.projections), dict(self.typed_rows))
        elif upper == "ROLLBACK":
            self.runs, self.projections, self.typed_rows = self.transaction_snapshot
            self.transaction_snapshot = None
        elif upper == "COMMIT":
            assert self.transaction_snapshot is not None
            self.transaction_snapshot = None
        elif "status" in params:
            self.runs[params["run_id"]] = params
        if "BATCH_JSON" in upper:
            self.staged[params["batch_sequence"]] = json.loads(params["batch_json"])
            return len(self.staged[params["batch_sequence"]])
        if upper.startswith("MERGE INTO TELEMETRY_STG.OBSERVE_RAW_LANDING"):
            batch = self.staged[params["batch_sequence"]]
            unique = {row["landing_key"]: row for row in batch}
            inserted = [key for key in unique if key not in self.landing]
            for key in inserted:
                self.landing[key] = unique[key]
            return len(inserted)
        if upper.startswith("MERGE INTO TELEMETRY_STG.QOE_NORMALIZED_METRIC"):
            assert self.transaction_snapshot is not None
            active_run = self.runs[params["active_run_id"]]
            assert active_run["status"] == "running"
            assert active_run["context_hash"] == params["context_hash"]
            eligible = {key: row for key, row in self.landing.items()
                        if row["context_hash"] == params["context_hash"]}
            self.typed_rows.update(eligible)
            self.projections.append((sql, params))
            return len(eligible)
        return 1


class _PartialThenRetryClient:
    def __init__(self, rows, fail_after_first_page):
        self.rows = rows
        self.fail_after_first_page = fail_after_first_page
        self.calls = []

    def query_dataset(self, dataset_id, window, opal=""):
        self.calls.append((dataset_id, window, opal))
        yield (0, None, self.rows[:2])
        if self.fail_after_first_page:
            from observe_ingest.errors import ErrorClass, IngestError

            raise IngestError(ErrorClass.other, "injected mid-stream failure")
        yield (1, None, self.rows[2:])


def test_projection_failure_rolls_back_success_and_preserves_watermark():
    opal = 'filter starts_with(string(labels.edge_name), "MEHOSP1")'
    manifest = load_manifest({
        "version": "qoe-v1-e2e-sample",
        "route_id": "network_metrics_route",
        "required_fields": [],
        "scope_version": "sample-site-scope-v2",
        "scope_kind": "site_scoped",
        "approved_filter": opal,
    })
    rows = ['{"metric":"m1","timestamp":"2026-09-15T21:15:00Z","value":1}']

    class _ProjectionFailureExecutor(_StatefulExecutor):
        def execute(self, sql, params):
            if sql.upper().startswith("MERGE INTO TELEMETRY_STG.QOE_NORMALIZED_METRIC"):
                super().execute(sql, params)
                raise RuntimeError("projection failed")
            return super().execute(sql, params)

    executor = _ProjectionFailureExecutor()
    window = _window()
    watermark = _utc(2026, 9, 15, 20, 45)
    result = run(
        client=_PartialThenRetryClient(rows, False),
        sql_executor=executor,
        manifest=manifest,
        window=window,
        incident_id="INC0010001",
        run_id="projection-failed",
        initial_watermark=watermark,
        dataset_id="41000001",
        started_at=_utc(2026, 9, 16, 5),
        opal=opal,
    )

    assert result.status == "failure"
    assert result.last_watermark_after == watermark
    assert executor.projections == []
    assert executor.typed_rows == {}
    assert len(executor.landing) == 1
    assert executor.transaction_snapshot is None
    assert executor.runs["projection-failed"]["status"] == "failure"
    assert executor.runs["projection-failed"]["last_watermark_after"] == watermark
    begin_index = next(i for i, (sql, _) in enumerate(executor.calls) if sql.upper() == "BEGIN TRANSACTION")
    projection_index = next(
        i for i, (sql, _) in enumerate(executor.calls)
        if sql.upper().startswith("MERGE INTO TELEMETRY_STG.QOE_NORMALIZED_METRIC")
    )
    rollback_index = next(i for i, (sql, _) in enumerate(executor.calls) if sql.upper() == "ROLLBACK")
    failed_run_updates = [
        (i, params)
        for i, (sql, params) in enumerate(executor.calls)
        if sql.upper().startswith("UPDATE TELEMETRY_STG.OBSERVE_INGEST_RUN")
        and params["run_id"] == "projection-failed"
    ]
    assert all(params["status"] != "success" for _, params in failed_run_updates)
    failure_index = next(i for i, params in failed_run_updates if params["status"] == "failure")
    assert begin_index < projection_index < rollback_index < failure_index


def test_partial_failure_retry_projects_all_landing_rows_by_complete_context():
    opal = 'filter starts_with(string(labels.edge_name), "MEHOSP1")'
    manifest = load_manifest({
        "version": "qoe-v1-e2e-sample",
        "route_id": "network_metrics_route",
        "required_fields": [],
        "scope_version": "sample-site-scope-v2",
        "scope_kind": "site_scoped",
        "approved_filter": opal,
    })
    rows = [
        '{"metric":"m1","timestamp":"2026-09-15T21:15:00Z","value":1}',
        '{"metric":"m2","timestamp":"2026-09-15T21:16:00Z","value":2}',
        '{"metric":"m3","timestamp":"2026-09-15T21:17:00Z","value":3}',
    ]
    executor = _StatefulExecutor()
    window = _window()
    watermark = _utc(2026, 9, 15, 20, 45)
    first = run(
        client=_PartialThenRetryClient(rows, True),
        sql_executor=executor,
        manifest=manifest,
        window=window,
        incident_id="INC0010001",
        run_id="failed-attempt",
        initial_watermark=watermark,
        dataset_id="41000001",
        started_at=_utc(2026, 9, 16, 5),
        opal=opal,
        batch_size=2,
    )
    assert first.status == "failure"
    assert first.rows_landed == 2
    assert first.last_watermark_after == watermark
    retry = run(
        client=_PartialThenRetryClient(rows, False),
        sql_executor=executor,
        manifest=manifest,
        window=window,
        incident_id="INC0010001",
        run_id="successful-retry",
        initial_watermark=watermark,
        dataset_id="41000001",
        started_at=_utc(2026, 9, 16, 5, 1),
        opal=opal,
        batch_size=2,
    )
    assert retry.status == "success"
    assert retry.rows_skipped_duplicate == 2
    assert retry.rows_landed == 1
    assert retry.last_watermark_after == window.end
    assert len(executor.landing) == 3
    assert len(executor.typed_rows) == 3
    assert sum(row["run_id"] == "failed-attempt" for row in executor.typed_rows.values()) == 2
    assert executor.transaction_snapshot is None
    assert executor.runs["successful-retry"]["status"] == "success"
    assert executor.runs["successful-retry"]["last_watermark_after"] == window.end
    assert len(executor.projections) == 1
    projection_sql, projection_params = executor.projections[0]
    assert "SOURCE_DATASET_ID" in projection_sql
    assert "SCOPE_HASH" in projection_sql
    assert "L.RUN_ID =" not in projection_sql.upper()
    assert projection_params["scope_hash"] == predicate_hash(opal)
    assert projection_params["route_id"] == "network_metrics_route"
    assert projection_params["request_window_start"] == window.start
    merges = [
        sql for sql, _ in executor.calls if sql.upper().startswith("MERGE INTO TELEMETRY_STG.OBSERVE_RAW_LANDING")
    ]
    assert len(merges) == 3
    begin_index = next(i for i, (sql, _) in enumerate(executor.calls) if sql.upper() == "BEGIN TRANSACTION")
    success_index = next(
        i for i, (sql, params) in enumerate(executor.calls)
        if sql.upper().startswith("UPDATE TELEMETRY_STG.OBSERVE_INGEST_RUN")
        and params["run_id"] == "successful-retry" and params["status"] == "success"
    )
    projection_index = next(
        i for i, (sql, _) in enumerate(executor.calls)
        if sql.upper().startswith("MERGE INTO TELEMETRY_STG.QOE_NORMALIZED_METRIC")
    )
    commit_index = next(i for i, (sql, _) in enumerate(executor.calls) if sql.upper() == "COMMIT")
    assert begin_index < projection_index < success_index < commit_index



def test_all_e2e_typed_routes_build_context_scoped_set_based_projections():
    for dataset_id, table in PROJECTION_TABLE_BY_DATASET_ID.items():
        sql = build_projection_merge(dataset_id=dataset_id, schema="TELEMETRY_STG").upper()
        assert f"MERGE INTO TELEMETRY_STG.{table}" in sql
        assert "FROM TELEMETRY_STG.OBSERVE_RAW_LANDING" in sql
        assert "FROM TELEMETRY_STG.OBSERVE_INGEST_RUN" in sql
        assert "L.CONTEXT_HASH = %(CONTEXT_HASH)S" in sql
        assert "L.SCOPE_HASH IS NOT DISTINCT FROM %(SCOPE_HASH)S" in sql
        assert "R.STATUS = 'SUCCESS'" in sql
        assert "R.STATUS = 'RUNNING'" in sql
        assert "R.RUN_ID = %(ACTIVE_RUN_ID)S" in sql
        assert "WHEN NOT MATCHED THEN INSERT" in sql
        assert "L.RUN_ID =" not in sql


def test_projection_missing_flag_treats_json_null_as_missing():
    raw_sql = build_projection_merge(dataset_id="41000001").upper()
    feature_sql = build_projection_merge(dataset_id="41000009").upper()
    wireless_sql = build_projection_merge(dataset_id="41000003").upper()

    assert 'IS_NULL_VALUE(L.RAW_PAYLOAD:"VALUE")' in raw_sql
    assert 'IS_NULL_VALUE(L.RAW_PAYLOAD:"VALUE")' in feature_sql
    assert "IS_NULL_VALUE(F.VALUE)" in wireless_sql


def test_projection_builder_rejects_unknown_route_and_unsafe_schema():
    with pytest.raises(ValueError, match="no typed projection"):
        build_projection_merge(dataset_id="41000016", schema="TELEMETRY_STG")
    with pytest.raises(ValueError, match="unsafe schema"):
        build_projection_merge(dataset_id="41000001", schema="TELEMETRY_STG;DROP")


@pytest.mark.parametrize(
    ("mutation", "match"),
    [
        (lambda data: data.update({"scope_version": "other"}), "scope_version"),
        (lambda data: data.update({"e2e_dataset_ids": ["1"]}), "e2e_dataset_ids"),
        (lambda data: data["incident_window"].update({"end_utc": "2026-09-16T04:16:00Z"}), "window"),
        (lambda data: data["routes"][-1].update({"landing_table": "QOE_FEATURE_5M"}), "OBSERVE_RAW_LANDING"),
        (lambda data: data["routes"][0].update({"projection_table": "QOE_FEATURE_5M"}), "projection target"),
        (lambda data: data["routes"][0]["scope"].pop("kind"), "scope kind"),
        (lambda data: data["routes"].pop(), "exactly the decision routes"),
        (lambda data: data["routes"][0].update({"scope": None}), "scope must be an object"),
        (lambda data: data["routes"][0]["scope"].update({"filter_opal": "filter true\nmake_col x:1"}), "one filter"),
    ],
)
def test_e2e_manifest_rejects_scope_routing_and_route_set_changes(mutation, match):
    path = REPO / "observe_ingest" / "routes" / "qoe_v1_e2e_sample.json"
    data = json.loads(path.read_text())
    mutation(data)
    with pytest.raises(ValueError, match=match):
        load_route_manifest(data)


def test_v1_manifest_rejects_e2e_only_scope_fields():
    data = json.loads((REPO / "observe_ingest" / "routes" / "qoe_v1.json").read_text())
    data["scope_version"] = "qoe-v1-e2e-sample"
    with pytest.raises(ValueError, match="valid only in the e2e manifest"):
        load_route_manifest(data)


def test_scope_helpers_reject_bad_types_and_preserve_escaped_string_literals():
    with pytest.raises(ValueError, match="filter-only string"):
        validate_filter_only_opal(None)
    with pytest.raises(ValueError, match="approved"):
        validate_filter_only_opal("", approved_filter="filter true")
    assert validate_filter_only_opal('filter metric = "a\\"b"') == 'filter metric = "a\\"b"'
    assert predicate_hash("") is None
    with pytest.raises(ValueError, match="must be a string"):
        predicate_hash(None)



def test_route_manifest_loader_rejects_unknown_version_and_missing_route():
    with pytest.raises(ValueError, match="unknown route manifest version"):
        load_route_manifest(version="qoe-unknown")
    with pytest.raises(KeyError):
        load_route_manifest().route_for("99999999")
    with pytest.raises(TypeError, match="unsupported route manifest source"):
        load_route_manifest(42)


def _set_heartbeat(data, field, value):
    data["reconciliation_contract"]["sdwan_heartbeat"][field] = value


def _set_failed_poll_success(data):
    _set_heartbeat(data, "failed_poll_placeholder_counts_as_success", True)


@pytest.mark.parametrize(
    ("mutation", "match"),
    [
        (lambda data: data.update({"reconciliation_contract": None}), "reconciliation_contract must be an object"),
        (lambda data: data["reconciliation_contract"].update({"sdwan_heartbeat": None}), "must define sdwan_heartbeat"),
        (lambda data: _set_heartbeat(data, "dataset_id", "41000009"), "heartbeat source"),
        (lambda data: _set_heartbeat(data, "success_condition", "all_rows"), "successful raw path or link polls"),
        (_set_failed_poll_success, "failed-poll placeholders"),
        (lambda data: _set_heartbeat(data, "decision_reference", "other"), "decision B2"),
        (lambda data: _set_heartbeat(data, "derived_replacement_gate", {}), "replacement gate"),
    ],
)
def test_default_manifest_rejects_changed_heartbeat_reconciliation_contract(mutation, match):
    data = json.loads((REPO / "observe_ingest" / "routes" / "qoe_v1.json").read_text())
    mutation(data)
    with pytest.raises(ValueError, match=match):
        load_route_manifest(data)


def test_route_manifest_rejects_version_mismatch_and_loads_json_path():
    path = REPO / "observe_ingest" / "routes" / "qoe_v1.json"
    with pytest.raises(ValueError, match="requested route manifest version"):
        load_route_manifest(path, version="qoe-v1-e2e-sample")
    assert load_route_manifest(str(path)).version == "qoe-v1.0.0"


def test_sample_manifest_versions_secondary_and_primary_site_lists():
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    assert manifest.version == "qoe-v1-e2e-sample"
    assert manifest.scope_version == "sample-site-scope-v2"
    assert tuple(manifest.site_scope["secondary_list"]["site_codes"]) == SITE_CODES
    assert manifest.site_scope["secondary_list"]["source"] == "sample_region_affected_sites.csv"
    assert manifest.site_scope["secondary_list"]["version"] == "sample-region-affected-sites-v1"
    assert tuple(manifest.site_scope["primary_list"]["site_codes"]) == PRIMARY_CODES
    assert manifest.site_scope["primary_list"]["version"] == "sample-primary-sites-v1"
    edge_prefixes = ALL_EDGE_PREFIXES
    assert tuple(manifest.site_scope["owned_edge_prefixes"]) == edge_prefixes
    assert len(manifest.site_scope["all_site_codes"]) == 21
    assert all(code in manifest.site_scope["all_site_codes"] for code in SITE_CODES + PRIMARY_CODES)
    edge_filter = "filter " + " or ".join(
        f'starts_with(string(labels.edge_name), "{code}")' for code in edge_prefixes
    )
    name_filter = "filter " + " or ".join(
        f'starts_with(string(Name), "{code}")' for code in edge_prefixes
    )
    routes = {route.dataset_id: route for route in manifest.run_routes}
    assert all(routes[dataset_id].scope["filter_opal"] == edge_filter for dataset_id in E2E_IDS[:7])
    assert routes["41000002"].scope["filter_opal"] == name_filter
    expected_site_filter = "filter " + " or ".join(
        f'site_code = "{code}"' for code in ALL_SITE_CODES
    )
    for dataset_id in ("41000006", "41000003"):
        assert routes[dataset_id].scope["filter_opal"] == expected_site_filter
        assert all(code in routes[dataset_id].scope["filter_opal"] for code in PRIMARY_CODES)
    assert routes["41000006"].scope["expected_primary_site_rows"] == list(PRIMARY_CODES)
    assert routes["41000003"].scope["expected_absence"]["site_codes"] == list(PRIMARY_CODES)
    expected = manifest.site_scope["primary_site_expectations"]
    assert expected["owned_edge_count_per_site"] == 1
    assert expected["sdwan_event_rows"] == "expected"
    assert expected["edge_device_rows"] == "expected"
    assert expected["site_context_rows_per_site"] == "expected"
    assert expected["wireless_rows_per_site"] == 0
    assert expected["wireless_zero_is_expected"] is True
    assert expected["other_route_rows"] == "none_expected"



def _e2e_route(data, dataset_id):
    return next(route for route in data["routes"] if route["dataset_id"] == dataset_id)


def _clear_event_route_filter(data):
    _e2e_route(data, "41000001")["scope"]["filter_opal"] = ""


def _clear_edge_device_filter(data):
    _e2e_route(data, "41000002")["scope"]["filter_opal"] = ""


def _clear_sites_filter(data):
    _e2e_route(data, "41000006")["scope"]["filter_opal"] = ""


def _clear_sites_primary_expectation(data):
    _e2e_route(data, "41000006")["scope"]["expected_primary_site_rows"] = []


def _clear_wireless_absence_reason(data):
    _e2e_route(data, "41000003")["scope"]["expected_absence"]["reason"] = ""


@pytest.mark.parametrize(
    ("mutation", "match"),
    [
        (_clear_event_route_filter, "e2e edge filter"),
        (_clear_edge_device_filter, "Edge Devices filter"),
        (_clear_sites_filter, "site_code filter"),
        (_clear_sites_primary_expectation, "primary site context rows"),
        (_clear_wireless_absence_reason, "Wireless absence"),
    ],
)
def test_e2e_manifest_rejects_incorrect_primary_and_secondary_coverage_expectations(mutation, match):
    path = REPO / "observe_ingest" / "routes" / "qoe_v1_e2e_sample.json"
    data = json.loads(path.read_text())
    mutation(data)
    with pytest.raises(ValueError, match=match):
        load_route_manifest(data)


@pytest.mark.parametrize("dataset_id", ["41000001", "41000012", "41000002"])
def test_projection_site_prefix_matches_full_edge_names_and_primary_sites(dataset_id):
    sql = build_projection_merge(dataset_id=dataset_id)
    from observe_ingest.projections import ordered_edge_site_prefixes, projection_params

    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    prefixes = tuple(manifest.site_scope["owned_edge_prefixes"])
    params = projection_params(
        dataset_id=dataset_id,
        manifest_version=manifest.version,
        incident_id="INC0010001",
        window=_window(),
        scope_hash="scope",
        scope_version=manifest.scope_version,
        scope_kind="site_scoped",
        context_hash="context",
        route_id="test-route",
        run_id="test-run",
        edge_site_prefixes=prefixes,
    )
    assert "REGEXP_LIKE" not in sql
    for index, code in enumerate(ordered_edge_site_prefixes(prefixes)):
        assert f"%(edge_site_prefix_{index})s" in sql
        assert params[f"edge_site_prefix_{index}"] == code
        assert params["route_id"] == "test-route"
        assert params["active_run_id"] == "test-run"
        synthetic_name = code + "-synthetic-edge"
        projected_site = next((prefix for prefix in ordered_edge_site_prefixes(prefixes)
                               if synthetic_name.startswith(prefix)), None)
        assert projected_site == code


def test_overlapping_projection_prefixes_choose_longest_deterministically():
    from observe_ingest.projections import ordered_edge_site_prefixes

    assert ordered_edge_site_prefixes(("ME", "MEHOSP1", "MECHL", "ME")) == ("MEHOSP1", "MECHL", "ME")
    sql = build_projection_merge(dataset_id="41000012", edge_site_prefixes=("ME", "MEHOSP1"))
    assert sql.index("%(edge_site_prefix_0)s") < sql.index("%(edge_site_prefix_1)s")
    assert next(code for code in ordered_edge_site_prefixes(("ME", "MEHOSP1"))
                if "MEHOSP1-synthetic-edge".startswith(code)) == "MEHOSP1"


@pytest.mark.parametrize("prefixes", [(), ("",), (None,)])
def test_invalid_projection_prefixes_fail_closed(prefixes):
    from observe_ingest.projections import ordered_edge_site_prefixes

    with pytest.raises(ValueError, match="prefixes"):
        ordered_edge_site_prefixes(prefixes)


@pytest.mark.parametrize("version", ["qoe-v1.0.0", "qoe-v1-e2e-sample"])
def test_every_manifest_route_projection_has_no_python_container_repr(version):
    manifest = load_route_manifest(version=version)
    prefixes = tuple(manifest.site_scope.get("owned_edge_prefixes", ALL_EDGE_PREFIXES))
    for route in manifest.routes:
        if route.dataset_id not in PROJECTION_TABLE_BY_DATASET_ID:
            with pytest.raises(ValueError, match="no typed projection"):
                build_projection_merge(dataset_id=route.dataset_id, edge_site_prefixes=prefixes)
            continue
        sql = build_projection_merge(dataset_id=route.dataset_id, edge_site_prefixes=prefixes)
        without_object_literals = sql.replace("OBJECT_CONSTRUCT_KEEP_NULL('", "OBJECT_CONSTRUCT_KEEP_NULL(")
        assert "('" not in without_object_literals, route.dataset_id
        assert "['" not in sql, route.dataset_id
        assert '("' not in sql, route.dataset_id
        assert '["' not in sql, route.dataset_id


@pytest.mark.parametrize("dataset_id", ["41000008", "41000007"])
def test_static_reference_key_hash_uses_one_null_safe_sql_expression(dataset_id):
    sql = build_projection_merge(dataset_id=dataset_id)
    expected = (
        "LOWER(SHA2(CONCAT_WS(CHR(31), "
        "COALESCE(l.RAW_PAYLOAD:\"MetricName\"::VARCHAR, ''), "
        "COALESCE(l.RAW_PAYLOAD:\"Direction\"::VARCHAR, '')), 256)) AS REFERENCE_KEY_HASH"
    )
    assert expected in sql


@pytest.mark.parametrize("expression", [("a", "b"), ["a", "b"], None, 3])
def test_hash_expression_rejects_non_sql_strings(expression):
    from observe_ingest.projections import _hash_expr

    with pytest.raises(TypeError, match="single SQL expression"):
        _hash_expr(expression)


@pytest.mark.parametrize("dataset_id", tuple(PROJECTION_TABLE_BY_DATASET_ID))
def test_active_run_eligibility_closes_exists_and_both_status_groups(dataset_id):
    sql = build_projection_merge(dataset_id=dataset_id)
    assert "(r.RUN_ID = %(active_run_id)s AND r.STATUS = 'running')))) AS src" in sql
    assert sql.count("(") == sql.count(")")


@pytest.mark.parametrize("dataset_id", ["41000020", "41000021"])
def test_synthetic_projection_selects_only_approved_fields(dataset_id):
    sql = build_projection_merge(dataset_id=dataset_id)
    assert "MERGE INTO TELEMETRY_STG.QOE_SYNTHETIC_TEST" in sql
    assert "l.SOURCE_EVENT_TIME AS TEST_TIME_UTC" in sql
    collected_at = 'l.RAW_PAYLOAD:"collected_at"::VARCHAR'
    expected_collected_at = (
        f"COALESCE(DATEADD(NANOSECOND, TRY_TO_NUMBER({collected_at}), '1970-01-01'::TIMESTAMP_NTZ), "
        f"TRY_TO_TIMESTAMP_NTZ({collected_at})) AS COLLECTED_AT_UTC"
    )
    assert expected_collected_at in sql
    assert 'l.RAW_PAYLOAD:"scout_id"::VARCHAR AS SCOUT_ID' in sql
    assert 'l.RAW_PAYLOAD:"sub_type"::VARCHAR AS SUB_TYPE' in sql
    assert 'l.RAW_PAYLOAD:"status"::VARCHAR AS STATUS' in sql
    assert 'TRY_TO_DOUBLE(l.RAW_PAYLOAD:"latency_ms"::VARCHAR) AS LATENCY_MS' in sql
    assert "l.RETRIEVAL_TIME AS RETRIEVED_AT_UTC" in sql
    assert "l.SOURCE_EVENT_TIME_STATUS AS EVENT_TIME_STATUS" in sql
    assert "l.RAW_PAYLOAD AS" not in sql
    assert "l.LANDING_KEY AS RECORD_KEY" in sql
    for column in (
        "SOURCE_RUN_ID", "MANIFEST_VERSION", "SOURCE_DATASET_ID", "SOURCE_LANDING_KEY", "INCIDENT_ID",
        "REQUEST_WINDOW_START", "REQUEST_WINDOW_END", "SCOPE_HASH", "SCOPE_VERSION", "SCOPE_KIND", "CONTEXT_HASH",
        "SOURCE_PAYLOAD_HASH", "SOURCE_SCHEMA_HASH",
    ):
        assert f" AS {column}" in sql


@pytest.mark.parametrize("dataset_id", ["41000020", "41000021"])
def test_synthetic_projection_scope_preserves_default_and_incident_routing(dataset_id):
    default_sql = build_projection_merge(dataset_id=dataset_id)
    assert build_projection_merge(dataset_id=dataset_id, scope_kind="site_scoped") == default_sql
    assert build_projection_merge(dataset_id=dataset_id, scope_kind=None) == default_sql


@pytest.mark.parametrize("dataset_id", ["41000020", "41000021"])
def test_baseline_projection_routes_to_reference_snapshot_with_safe_value(dataset_id):
    sql = build_projection_merge(dataset_id=dataset_id, scope_kind="approved_reference_aggregate")
    assert "MERGE INTO TELEMETRY_STG.QOE_REFERENCE_SNAPSHOT" in sql
    assert "l.RETRIEVAL_TIME AS SNAPSHOT_AT_UTC" in sql
    assert 'COALESCE(l.RAW_PAYLOAD:"scout_id"::VARCHAR' in sql
    assert 'COALESCE(l.RAW_PAYLOAD:"sub_type"::VARCHAR' in sql
    assert 'COALESCE(l.RAW_PAYLOAD:"site_code"::VARCHAR' not in sql
    assert "'SITE_CODE'" not in sql
    assert "'baseline_7d'::VARCHAR AS REFERENCE_TYPE" in sql
    fields = ("scout_id", "sub_type", "tests", "first_test", "last_test", "gap_p50_s", "gap_p95_s", "success_rate")
    expected_pairs = ", ".join(f"'{field}', l.RAW_PAYLOAD:\"{field}\"" for field in fields)
    assert f"OBJECT_CONSTRUCT_KEEP_NULL({expected_pairs}) AS REFERENCE_VALUE" in sql
    assert "l.RAW_PAYLOAD AS REFERENCE_VALUE" not in sql
    assert " AS LATENCY_MS" not in sql
    assert "l.LANDING_KEY AS RECORD_KEY" in sql
    assert "L.RUN_ID =" not in sql.upper()
    assert "l.CONTEXT_HASH = %(context_hash)s" in sql
    assert "WHEN NOT MATCHED THEN INSERT" in sql
    assert sql.count("(") == sql.count(")")



@pytest.mark.parametrize("dataset_id", ["41000001", "41000003"])
def test_filter_scope_does_not_change_existing_projection_routes(dataset_id):
    assert build_projection_merge(dataset_id=dataset_id, scope_kind="approved_filter") == (
        build_projection_merge(dataset_id=dataset_id)
    )


def test_synthetic_migration_matches_projection_insert_columns():
    import re

    path = REPO / "db/migrations/V1.3.0__qoe_synthetic_test.sql"
    migration = path.read_text()
    assert migration.startswith("USE SCHEMA {{ database }}.{{ schema }};")
    assert "CREATE TABLE IF NOT EXISTS QOE_SYNTHETIC_TEST" in migration
    declared_columns = re.findall(r"^    ([A-Z_]+)\s+", migration, re.MULTILINE)
    sql = build_projection_merge(dataset_id="41000020")
    insert_columns = sql.split("THEN INSERT (", 1)[1].split(") VALUES", 1)[0].split(", ")
    assert set(declared_columns) == set(insert_columns) | {"_INGEST_TS"}
    assert "DEFAULT CURRENT_TIMESTAMP()" in migration
    assert "CREATE OR REPLACE" not in migration
    assert "GRANT" not in migration
