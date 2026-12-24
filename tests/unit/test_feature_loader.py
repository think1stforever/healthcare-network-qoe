import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.feature_lineage import build_feature_source_identities
from observe_ingest.feature_manifest import load_feature_manifest
from observe_ingest.feature_site_resolution import build_site_reference_snapshot
from observe_ingest.hashing import build_feature_context_hash


def _notebook():
    import importlib.util
    from pathlib import Path

    path = Path(__file__).parents[2] / "notebooks" / "observe_ingest.py"
    spec = importlib.util.spec_from_file_location("feature_loader_notebook", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeSql:
    def __init__(self, rows, *, return_staged=True, target_hash="a" * 64, fail_materialization_start=False):
        self.calls = []
        self.rows = rows
        self.return_staged = return_staged
        self.target_hash = target_hash
        self.fail_materialization_start = fail_materialization_start

    def execute(self, sql, params):
        self.calls.append((sql, params))
        if (
            self.fail_materialization_start
            and "QOE_FEAT_MATERIALIZATION" in sql
            and params.get("status") == "STARTED"
        ):
            raise RuntimeError("failed fixture materialization insert")
        if "ROLLBACK" not in sql and "BEGIN" not in sql and any(value is None for value in params.values()):
            # SQL binder handles NULL as SQL NULL, not a stringified value.
            assert "%(" in sql or sql.startswith("UPDATE") or sql.startswith("INSERT") or sql.startswith("MERGE")
        return 1

    def query(self, sql, params):
        self.calls.append((sql, params))
        if not self.return_staged:
            if "AS ROW_SET_HASH" in sql:
                return [{"ROW_COUNT": 1, "ROW_SET_HASH": self.target_hash}]
            return self.rows
        staged = [
            row
            for call_sql, call_params in self.calls
            if "INSERT INTO TELEMETRY_STG.QOE_FEATURE_STAGE_" in call_sql
            for row in json.loads(call_params["batch_json"])
        ]
        if "AS ROW_SET_HASH" in sql:
            digest = "a" * 64 if "FROM TELEMETRY_STG.QOE_FEATURE_STAGE_" in sql else self.target_hash
            return [{"ROW_COUNT": len(staged), "ROW_SET_HASH": digest}]
        self.readback_rows = staged
        return staged


class FakeClient:
    def __init__(self, route, row, site_snapshot=None, registry_history=None):
        self.route = route
        self.row = row
        self.calls = []
        self.export_rows = None
        self.site_snapshot = site_snapshot
        self.registry_history = registry_history or []

    def query_feature_site_reference_snapshot(self, route_id, window, **kwargs):
        if self.site_snapshot is None:
            raise ValueError("fixture has no D7 snapshot")
        return self.site_snapshot

    def query_feature_edge_registry_history(self, route_id, window, snapshot, **kwargs):
        return self.registry_history

    def query_feature_route_rows(self, route_id, window, **kwargs):
        self.calls.append((route_id, window, kwargs))
        export_rows = self.export_rows if self.export_rows is not None else [self.row]
        yield 0, None, [
            json.dumps(row, default=lambda value: value.isoformat().replace("+00:00", "Z"))
            for row in export_rows
        ]


def _row(route, mode="as_of_event"):
    row = {field: None for field in route.output_fields}
    row.update({
        "bucket_start_utc": "2026-09-15T21:15:00Z",
        "bucket_end_utc": "2026-09-15T21:20:00Z",
        "tick_end_utc": "2026-09-15T21:20:00Z",
        "replay_mode": mode,
    })
    for key in route.grain_fields:
        if key.endswith("_id"):
            ids = {
                "edge_id": "edge-test",
                "link_id": "edge-test|link-test",
                "path_id": "edge-test|peer-test",
                "scout_id": "scout-test",
            }
            row[key] = ids.get(key, "id-test")
        elif key == "site_code":
            row[key] = "MECLIN8"
        elif key == "source_family":
            row[key] = "SDWAN_EDGE"
        elif key == "sub_type":
            row[key] = "Net_HTTP"
    if "arrival_cutoff_utc" in row:
        row["arrival_cutoff_utc"] = None if mode == "as_of_event" else row["bucket_end_utc"]
    return row


def test_feature_lineage_selected_controlup_input_is_ordinal_zero_and_context_isolated():
    manifest = load_feature_manifest()
    route = manifest.route("controlup_test_5m")
    first = build_feature_source_identities(manifest, route, source_dataset_id="41000020")
    second = build_feature_source_identities(manifest, route, source_dataset_id="41000021")
    assert first[0]["source_dataset_id"] == "41000020" and first[0]["source_ordinal"] == 0
    assert second[0]["source_dataset_id"] == "41000021" and second[0]["source_ordinal"] == 0
    assert build_feature_context_hash(first) != build_feature_context_hash(second)
    assert len(first) == len(second) == 3


def test_site_sidecar_metadata_is_source_lineage_only_not_context_selector():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    snapshot = SimpleNamespace(
        reference_policy="earliest_available_post_incident",
        query_window=route.site_reference.fallback_search_window,
        pinned_probe_partial=True,
        response_row_set_hash="e" * 64,
        reference_as_of_utc=(datetime(2026, 9, 20, tzinfo=timezone.utc),),
    )
    site = route.site_reference.site_source
    detail = {
        "reference_policy": snapshot.reference_policy,
        "reference_as_of_utc": ["2026-09-20T00:00:00.000000Z"],
        "pinned_probe_http_206": True,
        "fallback_used": True,
        "response_row_set_hash": "e" * 64,
    }
    identities = build_feature_source_identities(
        manifest,
        route,
        site_reference_snapshot=snapshot,
        registry_history=[{"logical_id": "edge-a", "edge_name": "MEHOSP1-edge"}],
        sidecar_details={site.input_name: detail},
    )
    site_identity = next(identity for identity in identities if identity["source_dataset_id"] == site.dataset_id)
    assert site_identity["source_detail"] == detail
    assert build_feature_context_hash(identities) == build_feature_context_hash([
        {key: value for key, value in identity.items() if key != "source_detail"}
        for identity in identities
    ])


def test_feature_materialization_merges_rows_lineage_and_completes_after_hash_check():
    nb = _notebook()
    manifest = load_feature_manifest()
    route = manifest.route("qoe_collector_guard_5m")
    feature_row = _row(route)
    sql = FakeSql([])
    client = FakeClient(route, feature_row)
    result = nb.run_feature_materialization(
        client=client,
        sql_executor=sql,
        route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"),
        feature_manifest=manifest,
        route=route,
        replay_mode="as_of_event",
        run_id_factory=lambda: "a" * 32,
        now=lambda: datetime(2026, 10, 15, tzinfo=timezone.utc),
    )
    assert result["status"] == "COMPLETED"
    assert result["row_count"] == 1
    assert result["row_set_hash"] == "a" * 64
    assert any("AS ROW_SET_HASH" in sql_text for sql_text, _ in sql.calls)
    assert any("MERGE INTO TELEMETRY_STG.QOE_FEAT_COLLECTOR_GUARD_5M" in sql_text for sql_text, _ in sql.calls)
    assert any("MERGE INTO TELEMETRY_STG.QOE_FEAT_SOURCE_LINEAGE" in sql_text for sql_text, _ in sql.calls)
    completion = [
        params for sql_text, params in sql.calls
        if "MERGE INTO TELEMETRY_STG.QOE_FEAT_MATERIALIZATION" in sql_text
    ]
    assert [params["status"] for params in completion] == ["STARTED", "COMPLETED"]
    assert completion[-1]["row_set_hash"] == result["row_set_hash"]
    verification_index = next(
        i for i, (sql_text, _) in enumerate(sql.calls) if "AS ROW_SET_HASH" in sql_text
    )
    completion_index = next(
        i for i, (sql_text, params) in enumerate(sql.calls)
        if "QOE_FEAT_MATERIALIZATION" in sql_text and params.get("status") == "COMPLETED"
    )
    assert verification_index < completion_index
    assert any(sql_text == "COMMIT" for sql_text, _ in sql.calls)
    assert sql.calls[-1][0].startswith("DROP TABLE IF EXISTS TELEMETRY_STG.QOE_FEATURE_STAGE_")


def test_controlup_no_site_uses_star_group_before_hash_and_insert():
    nb = _notebook()
    manifest = load_feature_manifest()
    route = manifest.route("controlup_test_5m")
    row = _row(route)
    row["site_code"] = None
    normalized = nb._normalize_feature_row(
        row,
        manifest=manifest,
        route=route,
        replay_mode="as_of_event",
        scope_hash="a" * 64,
        feature_context_hash="b" * 64,
        source_dataset_ids=["41000020"],
        materialization_id="c" * 64,
        created_at_utc=datetime(2026, 10, 15, tzinfo=timezone.utc),
    )
    assert normalized["site_code"] == "*"
    assert "site_code" in nb.FEATURE_KEYS[route.feature_name]
    assert normalized["site_code"] == "*"


def test_feature_loader_trims_selected_mode_to_feature_window_and_persists_counts():
    nb = _notebook()
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    selected = _row(route)
    selected["edge_id"] = "edge-test"
    selected["bucket_start_utc"] = "2026-09-15T21:15:00Z"
    selected["bucket_end_utc"] = selected["tick_end_utc"] = "2026-09-15T21:20:00Z"
    lead_in = {**selected, "bucket_start_utc": "2026-09-14T21:15:00Z",
               "bucket_end_utc": "2026-09-14T21:20:00Z", "tick_end_utc": "2026-09-14T21:20:00Z"}
    other_mode = {**selected, "replay_mode": "as_known", "arrival_cutoff_utc": "2026-09-15T21:20:00Z"}
    snapshot = build_site_reference_snapshot(
        [{"site_code_norm": "MECLIN8", "valid_from": "2026-09-10T00:00:00Z", "valid_to": None}],
        reference_policy="as_of",
        incident_start_utc=route.request_window.start,
        query_window=route.request_window,
    )
    sql = FakeSql([])
    client = FakeClient(route, selected, site_snapshot=snapshot)
    client.export_rows = [lead_in, selected, other_mode]
    result = nb.run_feature_materialization(
        client=client,
        sql_executor=sql,
        route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"),
        feature_manifest=manifest,
        route=route,
        replay_mode="as_of_event",
        run_id_factory=lambda: "d" * 32,
        now=lambda: datetime(2026, 10, 15, tzinfo=timezone.utc),
    )
    assert result["row_count"] == 1
    assert result["lead_in_rows_trimmed"] == 1
    assert result["other_mode_rows_trimmed"] == 1
    lineage_calls = [params for sql_text, params in sql.calls if "QOE_FEAT_SOURCE_LINEAGE" in sql_text]
    detail = json.loads(lineage_calls[0]["source_detail"])
    assert detail["trim_counts"] == {"lead_in_rows": 1, "other_mode_rows": 1}


def test_feature_row_hash_mismatch_marks_materialization_failed_without_completion():
    nb = _notebook()
    manifest = load_feature_manifest()
    route = manifest.route("wireless_site_5m")
    feature_row = _row(route)
    sql = FakeSql([], return_staged=True, target_hash="c" * 64)
    client = FakeClient(route, feature_row)
    with pytest.raises(RuntimeError, match="row count/hash verification"):
        nb.run_feature_materialization(
            client=client,
            sql_executor=sql,
            route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"),
            feature_manifest=manifest,
            route=route,
            replay_mode="as_of_event",
            run_id_factory=lambda: "b" * 32,
            now=lambda: datetime(2026, 10, 15, tzinfo=timezone.utc),
        )
    status_rows = [
        params for sql_text, params in sql.calls
        if "MERGE INTO TELEMETRY_STG.QOE_FEAT_MATERIALIZATION" in sql_text
    ]
    assert [row["status"] for row in status_rows] == ["STARTED", "FAILED"]
    assert status_rows[-1]["row_set_hash"] is None
    assert not any("COMPLETED" == params.get("status") for _, params in sql.calls)


def test_empty_trimmed_export_creates_stage_and_completes_with_sql_empty_hash():
    nb = _notebook()
    manifest = load_feature_manifest()
    route = manifest.route("wireless_site_5m")
    row = _row(route)
    sql = FakeSql([])
    client = FakeClient(route, row)
    client.export_rows = []
    result = nb.run_feature_materialization(
        client=client,
        sql_executor=sql,
        route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"),
        feature_manifest=manifest,
        route=route,
        replay_mode="as_of_event",
        run_id_factory=lambda: "1" * 32,
        now=lambda: datetime(2026, 10, 15, tzinfo=timezone.utc),
    )
    assert result["status"] == "COMPLETED"
    assert result["row_count"] == 0
    assert result["row_set_hash"] == "a" * 64
    assert any(sql_text.startswith("CREATE TEMPORARY TABLE") for sql_text, _ in sql.calls)
    assert any("AS ROW_SET_HASH" in sql_text for sql_text, _ in sql.calls)


def test_feature_row_hash_only_mismatch_fails_after_equal_count():
    nb = _notebook()
    manifest = load_feature_manifest()
    route = manifest.route("wireless_site_5m")
    sql = FakeSql([], target_hash="c" * 64)
    client = FakeClient(route, _row(route))
    with pytest.raises(RuntimeError, match="row count/hash verification"):
        nb.run_feature_materialization(
            client=client,
            sql_executor=sql,
            route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"),
            feature_manifest=manifest,
            route=route,
            replay_mode="as_of_event",
            run_id_factory=lambda: "f" * 32,
            now=lambda: datetime(2026, 10, 15, tzinfo=timezone.utc),
        )
    verification_calls = [
        (sql_text, params) for sql_text, params in sql.calls if "AS ROW_SET_HASH" in sql_text
    ]
    assert len(verification_calls) == 2
    assert "BATCH_SEQUENCE" not in verification_calls[0][0]
    assert "BATCH_SEQUENCE" not in verification_calls[1][0]
    statuses = [
        params["status"] for sql_text, params in sql.calls
        if "QOE_FEAT_MATERIALIZATION" in sql_text and "status" in params
    ]
    assert statuses == ["STARTED", "FAILED"]


def test_audit_context_update_failure_marks_run_failed():
    nb = _notebook()
    manifest = load_feature_manifest()
    route = manifest.route("wireless_site_5m")
    sql = FakeSql([])
    orig_execute = sql.execute

    def fail_audit_update(sql_text, params):
        if sql_text.startswith("UPDATE TELEMETRY_STG.OBSERVE_INGEST_RUN") and "RAW_MANIFEST" in sql_text:
            sql.calls.append((sql_text, params))
            raise RuntimeError("audit update failure")
        return orig_execute(sql_text, params)

    sql.execute = fail_audit_update
    client = FakeClient(route, _row(route))
    with pytest.raises(RuntimeError, match="audit update failure"):
        nb.run_feature_materialization(
            client=client,
            sql_executor=sql,
            route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"),
            feature_manifest=manifest,
            route=route,
            replay_mode="as_of_event",
            run_id_factory=lambda: "e" * 32,
            now=lambda: datetime(2026, 10, 15, tzinfo=timezone.utc),
        )
    failed = [
        params for sql_text, params in sql.calls
        if sql_text.startswith("UPDATE TELEMETRY_STG.OBSERVE_INGEST_RUN")
        and params.get("status") == "failure"
    ]
    assert len(failed) == 1


def test_started_materialization_merge_failure_marks_existing_ingest_run_failed():
    nb = _notebook()
    manifest = load_feature_manifest()
    route = manifest.route("wireless_site_5m")
    sql = FakeSql([], fail_materialization_start=True)
    client = FakeClient(route, _row(route))
    with pytest.raises(RuntimeError, match="failed fixture materialization insert"):
        nb.run_feature_materialization(
            client=client,
            sql_executor=sql,
            route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"),
            feature_manifest=manifest,
            route=route,
            replay_mode="as_of_event",
            run_id_factory=lambda: "f" * 32,
            now=lambda: datetime(2026, 10, 15, tzinfo=timezone.utc),
        )
    assert any(sql_text.startswith("INSERT INTO TELEMETRY_STG.OBSERVE_INGEST_RUN") for sql_text, _ in sql.calls)
    failed_runs = [
        params for sql_text, params in sql.calls
        if sql_text.startswith("UPDATE TELEMETRY_STG.OBSERVE_INGEST_RUN")
        and params.get("status") == "failure"
    ]
    assert len(failed_runs) == 1
    assert not any(
        params.get("status") == "COMPLETED"
        for sql_text, params in sql.calls if "QOE_FEAT_MATERIALIZATION" in sql_text
    )


def test_feature_route_mode_rejects_wireless_as_known_before_export():
    nb = _notebook()
    manifest = load_feature_manifest()
    route = manifest.route("wireless_site_5m")
    sql = FakeSql([])
    client = FakeClient(route, _row(route))
    with pytest.raises(ValueError, match="replay mode"):
        nb.run_feature_materialization(
            client=client,
            sql_executor=sql,
            route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"),
            feature_manifest=manifest,
            route=route,
            replay_mode="as_known",
        )
    assert client.calls == []
    assert sql.calls == []


def test_feature_mode_health_check_only_uses_read_only_health_path(monkeypatch, capsys):
    nb = _notebook()
    params = {
        "INGEST_MODE": "feature",
        "HEALTH_CHECK_ONLY": "true",
        "WINDOW_START_UTC": "2026-09-15T21:15:00Z",
        "WINDOW_END_UTC": "2026-09-16T04:15:00Z",
        "INCIDENT_ID": "INC0010001",
        "ROW_COUNT": "100000",
        "HEALTH_CHECK_ROW_COUNT": "10",
        "MANIFEST_VERSION": "qoe-v1-e2e-sample",
        "OBSERVE_BASE_URL": nb.APPROVED_OBSERVE_BASE_URL,
        "OBSERVE_CUSTOMER_ID": nb.APPROVED_OBSERVE_CUSTOMER_ID,
    }
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": object(), "params": params})
    monkeypatch.setattr(nb, "read_cred", lambda alias: ("safe-test-token", None))
    monkeypatch.setattr(nb, "ObserveClient", lambda **kwargs: SimpleNamespace(ready=True))
    monkeypatch.setattr(nb, "health_check", lambda **kwargs: SimpleNamespace(status="success"))
    monkeypatch.setattr(nb, "_health_check_summary", lambda *args: "health_check_status=success")
    monkeypatch.setattr(
        nb, "run_feature_mode", lambda **kwargs: pytest.fail("feature materialization must not run")
    )
    result = nb.main()
    assert result == 0
    assert "health_check_status=success" in capsys.readouterr().out


@pytest.mark.parametrize("health_flag", ["tru", "yes", "", "invalid"])
def test_invalid_health_check_flag_exits_before_credentials_or_feature_exports(monkeypatch, capsys, health_flag):
    nb = _notebook()
    params = {
        "INGEST_MODE": "feature",
        "HEALTH_CHECK_ONLY": health_flag,
        "WINDOW_START_UTC": "2026-09-15T21:15:00Z",
        "WINDOW_END_UTC": "2026-09-16T04:15:00Z",
        "INCIDENT_ID": "INC0010001",
        "ROW_COUNT": "100000",
        "OBSERVE_BASE_URL": nb.APPROVED_OBSERVE_BASE_URL,
        "OBSERVE_CUSTOMER_ID": nb.APPROVED_OBSERVE_CUSTOMER_ID,
    }
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": object(), "params": params})
    monkeypatch.setattr(nb, "read_cred", lambda alias: pytest.fail("credentials must not be read"))
    monkeypatch.setattr(nb, "run_feature_mode", lambda **kwargs: pytest.fail("feature exports must not run"))
    assert nb.main() == 2
    assert "HEALTH_CHECK_ONLY must be true or false" in capsys.readouterr().err


def test_feature_mode_prevalidates_all_routes_before_any_export():
    nb = _notebook()
    manifest = load_feature_manifest()
    sql = FakeSql([])
    client = FakeClient(manifest.routes[0], _row(manifest.routes[0]))
    with pytest.raises(ValueError, match="unsupported for one or more feature routes"):
        nb.run_feature_mode(
            client=client,
            sql_executor=sql,
            route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"),
            feature_manifest=manifest,
            replay_mode="as_known",
        )
    assert client.calls == []
    assert sql.calls == []


@pytest.mark.parametrize("error,detail", [
    (IngestError(ErrorClass.partial, "Observe returned HTTP 206 partial results"), "partial HTTP 206"),
    (RuntimeError("partial sidecar export for site-secret-name"), "RuntimeError"),
])
def test_feature_mode_preserves_sites_failure_as_failed_summary_without_materialization_key(error, detail):
    nb = _notebook()
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    sql = FakeSql([])

    class SitesFailureClient(FakeClient):
        def query_feature_site_reference_snapshot(self, route_id, window, **kwargs):
            raise error

    client = SitesFailureClient(route, _row(route))
    result = nb.run_feature_mode(
        client=client,
        sql_executor=sql,
        route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"),
        feature_manifest=manifest,
        route_id=route.route_id,
        replay_mode="as_of_event",
        run_id_factory=lambda: "e" * 32,
    )
    assert result["status"] == "FAILED"
    assert result["materializations"][0]["reason"] == "SITES_FALLBACK_UNAVAILABLE"
    assert len(result["row_set_hash"]) == 64
    assert not any("QOE_FEAT_MATERIALIZATION" in sql_text for sql_text, _ in sql.calls)
    [failure] = [params for sql_text, params in sql.calls if params.get("status") == "failure"]
    assert failure["error_message_redacted"] == (
        f"feature source export failed (SITES_FALLBACK_UNAVAILABLE: {detail})"
    )
    assert "secret" not in failure["error_message_redacted"]


BAU_PROFILE = "qoe-bau-7d-features-v1"
BAU_START = datetime(2026, 9, 8, 21, 10, tzinfo=timezone.utc)
BAU_ROUTES = {
    "sdwan_edge_heartbeat_5m", "sdwan_link_5m", "wireless_site_5m", "qoe_collector_guard_5m", "sdwan_edge_quality_5m",
}


@pytest.mark.parametrize("day", [1, 7])
def test_bau_day_slices_each_route_to_one_day_keeping_its_lead_in(day):
    from datetime import timedelta

    incident = load_feature_manifest()
    manifest = load_feature_manifest(BAU_PROFILE, bau_day=day)
    assert manifest.version == BAU_PROFILE and manifest.bau_day == day
    assert manifest.incident_id == "INC0010001"
    assert {route.feature_name for route in manifest.routes} == BAU_ROUTES
    day_start = BAU_START + timedelta(days=day - 1)
    lead_ins = {
        "sdwan_edge_heartbeat_5m": timedelta(days=1), "sdwan_link_5m": timedelta(days=1),
        "wireless_site_5m": timedelta(0), "qoe_collector_guard_5m": timedelta(days=1),
        "sdwan_edge_quality_5m": timedelta(minutes=15),
    }
    for route in manifest.routes:
        assert route.feature_window.start == day_start
        assert route.feature_window.end == day_start + timedelta(days=1)
        assert route.request_window.start == day_start - lead_ins[route.feature_name]
        assert route.request_window.end == route.feature_window.end
        assert route.replay_modes == ("as_of_event",)
        pinned = incident.route(route.route_id)
        assert (route.opal_sha256 == pinned.opal_sha256) == (
            route.route_id not in {*BAU_REGISTRY_VARIANTS, "sdwan_edge_quality_5m"}
        )
        assert route.target_table == pinned.target_table
        assert [(s.dataset_id, s.scope_kind, s.scope_version, s.scope_hash) for s in route.source_inputs] == [
            (s.dataset_id, s.scope_kind, s.scope_version, s.scope_hash) for s in pinned.source_inputs
        ]


BAU_REGISTRY_VARIANTS = {"sdwan_edge_heartbeat_5m", "sdwan_link_5m"}


def test_bau_registry_routes_take_the_registry_as_of_from_the_query_window():
    incident = load_feature_manifest()
    manifest = load_feature_manifest(BAU_PROFILE, bau_day=1)
    fixed = 'd7_asof_ns:int64(parse_isotime("2026-09-14T21:15:00Z"))'
    for route_id in BAU_REGISTRY_VARIANTS:
        route, pinned = manifest.route(route_id), incident.route(route_id)
        assert route.opal_file == pinned.opal_file.replace(f"{route_id}_v", f"{route_id}_bau_v")
        assert pinned.opal_text.count(fixed) == 2
        assert route.opal_text == pinned.opal_text.replace(fixed, "d7_asof_ns:int64(query_end_time())-1")
        assert route.opal_sha256 == _notebook().BAU_FEATURE_OPAL_SHA256[route_id]


def test_bau_day_rejects_a_route_with_a_fixed_registry_as_of():
    import copy

    source = copy.deepcopy(load_feature_manifest(BAU_PROFILE, bau_day=1).raw)
    pinned = load_feature_manifest().route("sdwan_link_5m")
    link = next(route for route in source["routes"] if route["route_id"] == "sdwan_link_5m")
    link.update(opal_file=pinned.opal_file, opal_sha256=pinned.opal_sha256)
    with pytest.raises(ValueError, match="pins a fixed registry as-of"):
        load_feature_manifest(BAU_PROFILE, source=source, bau_day=1)


def test_bau_variant_opal_sha_is_rejected_for_the_incident_profile():
    from dataclasses import replace

    nb = _notebook()
    manifest = load_feature_manifest()
    bau_route = load_feature_manifest(BAU_PROFILE, bau_day=7).route("sdwan_link_5m")
    route = replace(manifest.route("sdwan_link_5m"), opal_sha256=bau_route.opal_sha256)
    sql = FakeSql([])
    with pytest.raises(ValueError, match="D94 pin"):
        nb.run_feature_materialization(
            client=FakeClient(route, _row(route)), sql_executor=sql,
            route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"), feature_manifest=manifest,
            route=route, replay_mode="as_of_event",
        )
    assert sql.calls == []


def test_bau_days_tile_the_seven_day_window_without_gaps():
    windows = [
        load_feature_manifest(BAU_PROFILE, bau_day=day).route("sdwan_link_5m").feature_window for day in range(1, 8)
    ]
    assert windows[0].start == BAU_START
    assert windows[-1].end == datetime(2026, 9, 15, 21, 10, tzinfo=timezone.utc)
    assert all(left.end == right.start for left, right in zip(windows, windows[1:]))


@pytest.mark.parametrize("bau_day", [None, 0, 8, "1"])
def test_bau_manifest_requires_a_valid_bau_day(bau_day):
    with pytest.raises(ValueError, match="BAU_DAY 1..7 is required"):
        load_feature_manifest(BAU_PROFILE, bau_day=bau_day)


def test_bau_day_is_rejected_without_the_bau_manifest():
    with pytest.raises(ValueError, match="only allowed with the BAU feature manifest"):
        load_feature_manifest(bau_day=1)
    with pytest.raises(ValueError, match="unsupported feature manifest profile"):
        load_feature_manifest("qoe-bau-unknown")


def test_incident_manifest_default_is_unchanged():
    manifest = load_feature_manifest()
    assert manifest == load_feature_manifest("qoe-sample-features-v1")
    assert manifest.bau_day is None
    assert len(manifest.routes) == 7
    for route, raw_route in zip(manifest.routes, manifest.raw["routes"]):
        assert route.request_window.start.isoformat().replace("+00:00", "Z") == raw_route["request_window"]["start_utc"]
        assert route.feature_window.end.isoformat().replace("+00:00", "Z") == raw_route["feature_window"]["end_utc"]


def test_client_requests_only_the_bau_day_window(monkeypatch):
    from observe_ingest.client import ObserveClient

    class Response:
        status_code = 200
        headers = {}
        text = ""

        def close(self):
            pass

    class Session:
        def __init__(self):
            self.calls = []

        def post(self, url, *, params, json, headers, timeout):
            self.calls.append(params)
            return Response()

    route = load_feature_manifest(BAU_PROFILE, bau_day=7).route("wireless_site_5m")
    session = Session()
    client = ObserveClient(session, lambda _: None, "https://123456.observeinc.com", "123456", "token")
    pages = list(client.query_feature_route(
        route.route_id, route.request_window, replay_mode="as_of_event",
        feature_manifest_version=BAU_PROFILE, bau_day=7,
    ))
    assert pages == [(0, None, [])]
    assert (session.calls[0]["startTime"], session.calls[0]["endTime"]) == (
        "2026-09-14T21:10:00Z", "2026-09-15T21:10:00Z",
    )
    day_one = load_feature_manifest(BAU_PROFILE, bau_day=1).route("wireless_site_5m").request_window
    with pytest.raises(ValueError, match="pinned request window"):
        list(client.query_feature_route(
            route.route_id, day_one, replay_mode="as_of_event", feature_manifest_version=BAU_PROFILE, bau_day=7,
        ))


def _feature_main_params(nb, **extra):
    return {
        "INGEST_MODE": "feature",
        "HEALTH_CHECK_ONLY": "false",
        "INCIDENT_ID": "INC0010001",
        "ROW_COUNT": "100000",
        "OBSERVE_BASE_URL": nb.APPROVED_OBSERVE_BASE_URL,
        "OBSERVE_CUSTOMER_ID": nb.APPROVED_OBSERVE_CUSTOMER_ID,
        **extra,
    }


def _run_feature_main(monkeypatch, nb, params):
    selected = {}

    def fake_run_feature_mode(**kwargs):
        selected["manifest"] = kwargs["feature_manifest"]
        return {"status": "COMPLETED", "materializations": [], "row_count": 0, "row_set_hash": "0" * 64}

    monkeypatch.setattr(nb, "_get_params", lambda: {"session": object(), "params": params})
    monkeypatch.setattr(nb, "read_cred", lambda alias: ("safe-test-token", None))
    monkeypatch.setattr(nb, "ObserveClient", lambda **kwargs: SimpleNamespace())
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda session: SimpleNamespace())
    monkeypatch.setattr(nb, "run_feature_mode", fake_run_feature_mode)
    return nb.main(), selected.get("manifest")


@pytest.mark.parametrize(
    "extra,message",
    [
        ({"BAU_DAY": "1"}, "only allowed with the BAU feature manifest"),
        ({"FEATURE_MANIFEST": BAU_PROFILE}, "BAU_DAY 1..7 is required"),
        ({"FEATURE_MANIFEST": BAU_PROFILE, "BAU_DAY": "8"}, "BAU_DAY 1..7 is required"),
        ({"FEATURE_MANIFEST": BAU_PROFILE, "BAU_DAY": "day1"}, "whole day number"),
        ({"FEATURE_MANIFEST": "qoe-other"}, "unsupported feature manifest profile"),
    ],
)
def test_feature_main_rejects_invalid_manifest_selection_before_credentials(monkeypatch, capsys, extra, message):
    nb = _notebook()
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": object(), "params": _feature_main_params(nb, **extra)})
    monkeypatch.setattr(nb, "read_cred", lambda alias: pytest.fail("credentials must not be read"))
    monkeypatch.setattr(nb, "run_feature_mode", lambda **kwargs: pytest.fail("feature exports must not run"))
    assert nb.main() == 2
    assert message in capsys.readouterr().err


def test_feature_main_loads_the_selected_bau_day(monkeypatch):
    nb = _notebook()
    params = _feature_main_params(nb, FEATURE_MANIFEST=BAU_PROFILE, BAU_DAY="7")
    exit_code, manifest = _run_feature_main(monkeypatch, nb, params)
    assert exit_code == 0
    assert (manifest.version, manifest.bau_day) == (BAU_PROFILE, 7)
    guard_window = manifest.route("qoe_collector_guard_5m").feature_window
    assert guard_window.start == datetime(2026, 9, 14, 21, 10, tzinfo=timezone.utc)


def test_feature_main_defaults_to_the_incident_manifest(monkeypatch):
    nb = _notebook()
    exit_code, manifest = _run_feature_main(monkeypatch, nb, _feature_main_params(nb))
    assert exit_code == 0
    assert manifest == load_feature_manifest()


def test_notebook_parameter_parser_accepts_manifest_and_bau_day():
    nb = _notebook()
    assert nb._execute_notebook_params(["feature_manifest=qoe-bau-7d-features-v1", "bau_day=3"]) == {
        "FEATURE_MANIFEST": "qoe-bau-7d-features-v1", "BAU_DAY": "3",
    }



def _bau_day_materialization(nb, day):
    from datetime import timedelta

    manifest = load_feature_manifest(BAU_PROFILE, bau_day=day)
    route = manifest.route("sdwan_edge_heartbeat_5m")
    day_start = BAU_START + timedelta(days=day - 1)

    def at(start):
        end = start + timedelta(minutes=5)
        return {"bucket_start_utc": start, "bucket_end_utc": end, "tick_end_utc": end}

    selected = {**_row(route), **at(day_start)}
    last = {**selected, **at(day_start + timedelta(hours=23, minutes=55))}
    lead_in = {**selected, **at(day_start - timedelta(days=1))}
    other_mode = {**selected, "replay_mode": "as_known", "arrival_cutoff_utc": selected["bucket_end_utc"]}
    snapshot = build_site_reference_snapshot(
        [{"site_code_norm": "MECLIN8", "valid_from": "2026-09-01T00:00:00Z", "valid_to": None}],
        reference_policy="as_of",
        incident_start_utc=route.request_window.start,
        query_window=route.request_window,
    )
    site_calls = []

    class RecordingClient(FakeClient):
        def query_feature_site_reference_snapshot(self, route_id, window, **kwargs):
            site_calls.append((window, kwargs))
            return super().query_feature_site_reference_snapshot(route_id, window, **kwargs)

    client = RecordingClient(route, selected, site_snapshot=snapshot)
    client.export_rows = [lead_in, selected, last, other_mode]
    sql = FakeSql([])
    result = nb.run_feature_materialization(
        client=client, sql_executor=sql, route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"),
        feature_manifest=manifest, route=route, replay_mode="as_of_event",
        run_id_factory=lambda: f"{day:x}" * 32, now=lambda: datetime(2026, 10, 15, tzinfo=timezone.utc),
    )
    return route, client, site_calls, sql, result


def test_bau_day_materializations_are_day_scoped_and_isolated():
    nb = _notebook()
    contexts = set()
    materializations = set()
    for day in (1, 7):
        route, client, site_calls, sql, result = _bau_day_materialization(nb, day)
        assert result["status"] == "COMPLETED"
        assert result["row_count"] == 2
        assert result["lead_in_rows_trimmed"] == 1
        assert result["other_mode_rows_trimmed"] == 1
        forwarded = {"feature_manifest_version": BAU_PROFILE, "bau_day": day}
        [(export_route, export_window, export_kwargs)] = client.calls
        assert export_window == route.request_window
        assert {key: export_kwargs[key] for key in forwarded} == forwarded
        assert site_calls == [(route.request_window, forwarded)]
        staged = [
            row for sql_text, params in sql.calls if "INSERT INTO TELEMETRY_STG.QOE_FEATURE_STAGE_" in sql_text
            for row in json.loads(params["batch_json"])
        ]
        day_start = route.feature_window.start.strftime("%Y-%m-%dT%H:%M")
        last_bucket = route.feature_window.end.replace(minute=5).strftime("%Y-%m-%dT%H:%M")
        assert sorted(row["bucket_start_utc"][:16] for row in staged) == [day_start, last_bucket]
        materialization = [
            params for sql_text, params in sql.calls if "MERGE INTO TELEMETRY_STG.QOE_FEAT_MATERIALIZATION" in sql_text
        ][-1]
        assert (materialization["window_start_utc"], materialization["window_end_utc"]) == (
            route.feature_window.start, route.feature_window.end,
        )
        run = next(
            params for sql_text, params in sql.calls
            if sql_text.startswith("INSERT INTO TELEMETRY_STG.OBSERVE_INGEST_RUN")
        )
        assert (run["request_window_start"], run["request_window_end"]) == (
            route.request_window.start, route.request_window.end,
        )
        lineage = [params for sql_text, params in sql.calls if "QOE_FEAT_SOURCE_LINEAGE" in sql_text]
        assert lineage and {params["feature_materialization_id"] for params in lineage} == {
            materialization["feature_materialization_id"]
        }
        contexts.add(materialization["feature_context_hash"])
        materializations.add(materialization["feature_materialization_id"])
    assert len(contexts) == len(materializations) == 2



@pytest.mark.parametrize("error,detail", [
    (IngestError(ErrorClass.other, "upstream 503 after 5 retries"), "FEATURE_EXPORT_FAILED: other HTTP 503"),
    (
        IngestError(ErrorClass.partial, "Observe returned HTTP 206 partial results"),
        "FEATURE_EXPORT_FAILED: partial HTTP 206",
    ),
    (IngestError(ErrorClass.other, "non-transient HTTP 400"), "FEATURE_EXPORT_FAILED: other HTTP 400"),
    (IngestError(ErrorClass.pagination, "multi-source export row cap reached"), "FEATURE_EXPORT_FAILED: pagination"),
    (ValueError("row for edge-secret-name is outside the window"), "FEATURE_EXPORT_FAILED: ValueError"),
])
def test_feature_export_failure_records_fixed_error_detail_without_payload(error, detail):
    nb = _notebook()
    manifest = load_feature_manifest()
    route = manifest.route("qoe_collector_guard_5m")

    class FailingClient(FakeClient):
        def query_feature_route_rows(self, route_id, window, **kwargs):
            raise error

    sql = FakeSql([])
    with pytest.raises(type(error)):
        nb.run_feature_materialization(
            client=FailingClient(route, _row(route)), sql_executor=sql,
            route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"), feature_manifest=manifest,
            route=route, replay_mode="as_of_event", run_id_factory=lambda: "c" * 32,
            now=lambda: datetime(2026, 10, 15, tzinfo=timezone.utc),
        )
    [failure] = [params for sql_text, params in sql.calls if params.get("status") == "failure"]
    assert failure["error_message_redacted"] == f"feature source export failed ({detail})"
    assert "secret" not in failure["error_message_redacted"]


def test_feature_main_builds_the_client_with_the_feature_read_timeout(monkeypatch):
    nb = _notebook()
    built = {}
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": object(), "params": _feature_main_params(nb)})
    monkeypatch.setattr(nb, "read_cred", lambda alias: ("safe-test-token", None))
    monkeypatch.setattr(nb, "ObserveClient", lambda **kwargs: built.update(kwargs) or SimpleNamespace())
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda session: SimpleNamespace())
    monkeypatch.setattr(nb, "run_feature_mode", lambda **kwargs: {
        "status": "COMPLETED", "materializations": [], "row_count": 0, "row_set_hash": "0" * 64,
    })
    assert nb.main() == 0
    assert built["read_timeout"] == nb.FEATURE_READ_TIMEOUT_SECONDS == 180.0
