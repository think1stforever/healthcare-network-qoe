import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from observe_ingest.client import DatasetProbe, ObserveClient
from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.health_check import MAX_HEALTH_CHECK_WINDOW, health_check
from observe_ingest.route_manifest import ROUTE_CLASSES, load_route_manifest
from observe_ingest.types import Window

REPO = Path(__file__).parents[2]


def _utc(*values):
    return datetime(*values, tzinfo=timezone.utc)


def _window():
    return Window(_utc(2026, 4, 30), _utc(2026, 4, 30, 0, 5))


def test_qoe_v1_manifest_has_unique_blueprint_core_routes_and_required_metadata():
    manifest = load_route_manifest()
    route_by_id = {route.dataset_id: route for route in manifest.routes}
    assert len(route_by_id) == len(manifest.routes)
    assert set(manifest.v1_dataset_ids) == {
        "41000001", "41000016", "41000009", "41000010", "41000008", "41000007",
        "41000011", "41000012", "41000013", "41000014", "41000015", "41000002", "41000006",
    }
    assert len(manifest.v1_dataset_ids) == 13
    assert {route.dataset_id for route in manifest.routes if route.included_in_v1} == set(manifest.v1_dataset_ids)
    assert {route.dataset_id for route in manifest.routes if route.route_class == "raw_required"} == {
        "41000001", "41000016",
    }
    assert route_by_id["41000008"].route_class == "reference_snapshot"
    assert route_by_id["41000007"].route_class == "reference_snapshot"
    for route in manifest.routes:
        assert route.route_class in ROUTE_CLASSES
        assert isinstance(route.route_class, str)
        assert route.dataset_id and route.canonical_name and route.purpose and route.source_type
        assert route.owner_role
        assert set(route.time_field) >= {"field", "semantics", "status"}
        assert set(route.lookback) >= {"duration", "status", "basis"}
        assert set(route.retention) >= {"duration_days", "status", "basis"}
        assert set(route.privacy) >= {"classification", "approval_status", "permitted_content"}
        assert set(route.failure) >= {"on_api_failure", "on_row_cap", "promotion"}
        assert route.landing_table == "OBSERVE_RAW_LANDING"
        assert route.projection_table is None or isinstance(route.projection_table, str)


def test_core_v1_routes_separate_raw_landing_and_typed_projection_targets():
    manifest = load_route_manifest()
    projection_targets = {
        "41000001": "QOE_NORMALIZED_METRIC",
        "41000016": None,
        "41000009": "QOE_FEATURE_5M",
        "41000010": "QOE_FEATURE_5M",
        "41000008": "QOE_REFERENCE_SNAPSHOT",
        "41000007": "QOE_REFERENCE_SNAPSHOT",
        "41000011": "QOE_COMPONENT_SCORE",
        "41000012": "QOE_COMPONENT_SCORE",
        "41000013": "QOE_REFERENCE_SNAPSHOT",
        "41000014": "QOE_COMPONENT_SCORE",
        "41000015": "QOE_COMPONENT_SCORE",
        "41000002": "QOE_ENTITY_SNAPSHOT",
        "41000006": "QOE_ENTITY_SNAPSHOT",
    }
    expected_classes = {
        "41000001": "raw_required",
        "41000016": "raw_required",
        "41000009": "observe_transformed_required",
        "41000010": "observe_transformed_required",
        "41000008": "reference_snapshot",
        "41000007": "reference_snapshot",
        "41000011": "observe_transformed_required",
        "41000012": "observe_transformed_required",
        "41000013": "reference_snapshot",
        "41000014": "observe_transformed_required",
        "41000015": "observe_transformed_required",
        "41000002": "reference_snapshot",
        "41000006": "reference_snapshot",
    }
    actual = {
        route.dataset_id: (route.route_class, route.landing_table, route.projection_table)
        for route in manifest.v1_routes
    }
    assert actual == {
        dataset_id: (expected_classes[dataset_id], "OBSERVE_RAW_LANDING", projection)
        for dataset_id, projection in projection_targets.items()
    }
    assert all(route.landing_table == "OBSERVE_RAW_LANDING" for route in manifest.routes)


def test_e2e_routes_keep_the_same_distinct_landing_and_projection_fields():
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    assert all(route.landing_table == "OBSERVE_RAW_LANDING" for route in manifest.routes)
    assert {route.dataset_id: route.projection_table for route in manifest.run_routes} == {
        **{
            dataset_id: projection
            for dataset_id, projection in {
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
            }.items()
        },
        "41000016": None,
    }


def test_optional_wireless_route_uses_the_working_contract_without_entering_v1():
    route = load_route_manifest().route_for("41000003")
    assert route.route_class == "optional_validation"
    assert route.included_in_v1 is False
    assert route.canonical_name == "Wireless/site_health_5m_curated"
    assert route.purpose.startswith("In-scope measured Wireless component")
    assert "13-ID network transfer" in route.purpose
    assert "no approved Wireless target" in route.purpose
    assert route.time_field["field"] == "poll_time"
    assert route.time_field["status"] == "verified_live_read_only"
    assert route.time_field["site_key"] == "site_code"
    assert route.time_field["site_key_verification"]["field_list_contains"] == "site_code"


def test_observe_dataset_search_metadata_verifies_t1_time_and_key_fields():
    manifest = load_route_manifest()
    expected = {
        "41000001": ("timestamp", ".*SDWAN/Prometheus Metrics.*"),
        "41000009": ("_c_valid_from", ".*QoE_PATH_RAW_METRICS.*"),
        "41000010": ("timestamp", ".*QoE_LINK_RAW_METRICS.*"),
        "41000003": ("poll_time", ".*site_health_5m_curated.*"),
        "41000002": ("Valid From", ".*SDWAN/Edge Devices.*"),
    }
    for dataset_id, (field, query) in expected.items():
        metadata = manifest.route_for(dataset_id).time_field["metadata_verification"]
        assert metadata["tool"] == "observe-dataset-search"
        assert metadata["mode"] == "Regex"
        assert metadata["query"] == query
        assert metadata["field_list_contains"] == field
        assert metadata["valid_from_field"] == field
    wireless = manifest.route_for("41000003").time_field["site_key_verification"]
    assert wireless["tool"] == "observe-dataset-search"
    assert wireless["field_list_contains"] == "site_code"


def test_route_manifest_records_council_heartbeat_and_path_reconciliation():
    manifest = load_route_manifest()
    heartbeat = manifest.reconciliation_contract["sdwan_heartbeat"]
    assert heartbeat["dataset_id"] == "41000001"
    assert heartbeat["grain"] == "edge"
    assert heartbeat["success_condition"] == "any_non_null_path_or_link_metric_per_edge"
    assert heartbeat["failed_poll_placeholder_counts_as_success"] is False
    assert heartbeat["decision_reference"] == "qoe-audit/council/DECISION.md B2"
    assert heartbeat["derived_replacement_gate"] == {
        "dataset_ids": ["41000009", "41000010"],
        "minimum_raw_parity": 0.995,
        "minimum_window_days": 7,
        "includes_first_failed_poll_case": True,
    }
    path_failure = manifest.route_for("41000009").failure
    assert path_failure["reconciliation_reference_dataset_id"] == "41000001"
    assert path_failure["observed_raw_row_retention_fraction"] == 0.57
    assert path_failure["availability_use"] == "prohibited"
    assert path_failure["reconciliation_decision_reference"] == "qoe-audit/council/DECISION.md B12"


def test_route_manifest_rejects_a_derived_dataset_as_the_sdwan_heartbeat_source():
    path = REPO / "observe_ingest" / "routes" / "qoe_v1.json"
    data = json.loads(path.read_text())
    data["reconciliation_contract"]["sdwan_heartbeat"]["dataset_id"] = "41000009"
    with pytest.raises(ValueError, match="heartbeat source"):
        load_route_manifest(data)


def test_route_manifest_rejects_a_changed_logical_target_map():
    path = REPO / "observe_ingest" / "routes" / "qoe_v1.json"
    data = json.loads(path.read_text())
    data["target_map"]["typed_normalized_metrics"] = "UNAPPROVED_TABLE"
    with pytest.raises(ValueError, match="target_map"):
        load_route_manifest(data)


def test_route_manifest_rejects_a_misclassified_core_v1_route():
    path = REPO / "observe_ingest" / "routes" / "qoe_v1.json"
    data = json.loads(path.read_text())
    route = next(route for route in data["routes"] if route["dataset_id"] == "41000009")
    route["route_class"] = "reference_snapshot"
    with pytest.raises(ValueError, match="v1 route mapping"):
        load_route_manifest(data)


def test_route_manifest_has_optional_and_excluded_candidates_outside_v1():
    manifest = load_route_manifest()
    assert {route.route_class for route in manifest.routes} >= {
        "raw_required", "observe_transformed_required", "reference_snapshot",
        "optional_validation", "excluded",
    }
    for route in manifest.routes:
        if route.route_class in {"optional_validation", "excluded"}:
            assert not route.included_in_v1



def test_route_manifest_rejects_unbounded_health_check_settings():
    path = REPO / "observe_ingest" / "routes" / "qoe_v1.json"
    data = json.loads(path.read_text())
    data["health_check"]["maximum_window_minutes"] = 6
    with pytest.raises(ValueError, match="maximum_window_minutes"):
        load_route_manifest(data)


def test_route_manifest_rejects_a_health_check_that_is_not_read_only():
    path = REPO / "observe_ingest" / "routes" / "qoe_v1.json"
    data = json.loads(path.read_text())
    data["health_check"]["read_only"] = False
    with pytest.raises(ValueError, match="read-only"):
        load_route_manifest(data)

def test_route_manifest_rejects_duplicate_ids():
    path = REPO / "observe_ingest" / "routes" / "qoe_v1.json"
    data = json.loads(path.read_text())
    data["routes"].append(data["routes"][0].copy())
    with pytest.raises(ValueError, match="duplicate dataset_id"):
        load_route_manifest(data)


def test_route_manifest_rejects_multiple_route_classes():
    path = REPO / "observe_ingest" / "routes" / "qoe_v1.json"
    data = json.loads(path.read_text())
    data["routes"][0]["route_class"] = ["raw_required", "excluded"]
    with pytest.raises(ValueError, match="route_class"):
        load_route_manifest(data)


def test_route_manifest_rejects_missing_required_metadata():
    path = REPO / "observe_ingest" / "routes" / "qoe_v1.json"
    data = json.loads(path.read_text())
    del data["routes"][0]["privacy"]
    with pytest.raises(ValueError, match="privacy"):
        load_route_manifest(data)


class _Response:
    status_code = 200
    headers = {}

    def __init__(self, text):
        self.text = text

    def close(self):
        pass


class _Session:
    def __init__(self, texts):
        self.texts = iter(texts)
        self.post = MagicMock(side_effect=self._post)

    def _post(self, *args, **kwargs):
        return _Response(next(self.texts))


class _HttpResponse:
    def __init__(self, status_code, text="", headers=None):
        self.status_code = status_code
        self.text = text
        self.headers = headers or {}

    def close(self):
        pass


class _SequenceSession:
    def __init__(self, responses):
        self.responses = iter(responses)
        self.post = MagicMock(side_effect=self._post)

    def _post(self, *args, **kwargs):
        result = next(self.responses)
        if isinstance(result, BaseException):
            raise result
        return result


def test_row_cap_splits_window_into_half_open_requests_when_export_has_no_cursor():
    session = _Session([
        '{"id":"cap-1"}\n{"id":"cap-2"}\n',
        '{"id":"left"}\n',
        '{"id":"right"}\n',
    ])
    client = ObserveClient(
        session=session,
        sleep=lambda _seconds: None,
        base_url="https://tenant.observeinc.com",
        customer_id="customer",
        token="token",
        row_count=2,
        max_window_split_depth=2,
    )
    pages = list(client.query_dataset("41000001", Window(_utc(2026, 4, 30), _utc(2026, 5, 1))))
    assert pages == [(0, None, ['{"id":"left"}']), (1, None, ['{"id":"right"}'])]
    calls = session.post.call_args_list
    assert len(calls) == 3
    left = calls[1].kwargs["params"]
    right = calls[2].kwargs["params"]
    assert left["startTime"] == "2026-04-30T00:00:00Z"
    assert left["endTime"] == "2026-04-30T12:00:00Z"
    assert right["startTime"] == left["endTime"]
    assert right["endTime"] == "2026-05-01T00:00:00Z"


def test_row_cap_fails_when_the_bounded_split_depth_is_exhausted():
    session = _Session([
        '{"id":"cap-1"}\n{"id":"cap-2"}\n',
        '{"id":"cap-3"}\n{"id":"cap-4"}\n',
    ])
    client = ObserveClient(
        session=session,
        sleep=lambda _seconds: None,
        base_url="https://tenant.observeinc.com",
        customer_id="customer",
        token="token",
        row_count=2,
        max_window_split_depth=1,
    )
    with pytest.raises(IngestError) as error:
        list(client.query_dataset("41000001", Window(_utc(2026, 4, 30), _utc(2026, 5, 1))))
    assert error.value.error_class is ErrorClass.pagination
    assert len(session.post.call_args_list) == 2


class _ProbeClient:
    def __init__(self, results=None, errors=None):
        self.results = results or {}
        self.errors = errors or {}
        self.calls = []

    def probe_dataset(self, dataset_id, window, max_rows):
        self.calls.append((dataset_id, window, max_rows))
        if dataset_id in self.errors:
            raise self.errors[dataset_id]
        return self.results.get(dataset_id, DatasetProbe(rows_observed=0, row_cap_reached=False))


def test_read_only_health_check_probes_only_manifest_routes_in_a_bounded_utc_window():
    manifest = load_route_manifest()
    client = _ProbeClient()
    result = health_check(client=client, manifest=manifest, window=_window())
    assert result.status == "success"
    assert result.manifest_version == manifest.version
    assert [call[0] for call in client.calls] == list(manifest.v1_dataset_ids)
    assert all(call[1] == _window() for call in client.calls)
    assert all(0 < call[2] <= 1000 for call in client.calls)
    assert len(result.datasets) == 13




def test_probe_dataset_is_single_request_and_returns_only_count_and_cap_status():
    session = _Session(['{"id":"row-1"}\n{"id":"row-2"}\n'])
    client = ObserveClient(
        session=session,
        sleep=lambda _seconds: None,
        base_url="https://tenant.observeinc.com",
        customer_id="customer",
        token="token",
        row_count=100,
    )
    result = client.probe_dataset("41000001", _window(), max_rows=2)
    assert result == DatasetProbe(rows_observed=2, row_cap_reached=True)
    assert len(session.post.call_args_list) == 1
    assert session.post.call_args.kwargs["json"]["rowCount"] == "2"


def test_probe_dataset_reports_malformed_partial_response_without_row_content():
    session = _Session(['{"bad":\n'])
    client = ObserveClient(
        session=session,
        sleep=lambda _seconds: None,
        base_url="https://tenant.observeinc.com",
        customer_id="customer",
        token="token",
        row_count=100,
    )
    with pytest.raises(IngestError) as error:
        client.probe_dataset("41000001", _window(), max_rows=10)
    assert error.value.error_class is ErrorClass.partial
    assert "bad" not in error.value.message

def test_health_check_rejects_windows_longer_than_five_minutes():
    manifest = load_route_manifest()
    long_window = Window(_utc(2026, 4, 30), _utc(2026, 4, 30, 0, 6))
    with pytest.raises(ValueError, match="bounded"):
        health_check(client=_ProbeClient(), manifest=manifest, window=long_window)
    assert MAX_HEALTH_CHECK_WINDOW == timedelta(minutes=5)


@pytest.mark.parametrize(
    ("error_class", "expected"),
    [
        (ErrorClass.auth, "auth"),
        (ErrorClass.timeout, "timeout"),
        (ErrorClass.rate_limit, "rate_limit"),
    ],
)
def test_health_check_reports_transport_failures_without_storing_raw_errors(error_class, expected):
    manifest = load_route_manifest()
    dataset_id = manifest.v1_dataset_ids[0]
    client = _ProbeClient(errors={dataset_id: IngestError(error_class, "Bearer secret-value raw-payload")})
    result = health_check(client=client, manifest=manifest, window=_window())
    dataset_result = result.datasets[0]
    assert result.status == "partial"
    assert dataset_result.error_class == expected
    assert dataset_result.error_message == f"{expected}_failure"
    assert "secret-value" not in dataset_result.error_message
    assert "raw-payload" not in dataset_result.error_message


def test_health_check_log_contains_only_redaction_safe_summary(caplog):
    manifest = load_route_manifest()
    dataset_id = manifest.v1_dataset_ids[0]
    auth_error = IngestError(ErrorClass.auth, "Bearer secret-value SENSITIVE_IDENTIFIER_MARKER")
    client = _ProbeClient(errors={dataset_id: auth_error})
    with caplog.at_level(logging.INFO, logger="observe_ingest.health_check"):
        health_check(client=client, manifest=manifest, window=_window())
    assert "secret-value" not in caplog.text
    assert "SENSITIVE_IDENTIFIER_MARKER" not in caplog.text
    assert "Bearer" not in caplog.text
    assert "raw_payload" not in caplog.text
    assert dataset_id in caplog.text


def test_health_check_retries_rate_limit_for_each_manifest_discovery_probe():
    manifest = load_route_manifest()
    responses = [_HttpResponse(429, headers={"Retry-After": "0"})]
    responses.extend(_HttpResponse(200, text="") for _ in manifest.v1_dataset_ids)
    session = _SequenceSession(responses)
    client = ObserveClient(
        session=session,
        sleep=lambda _seconds: None,
        base_url="https://tenant.observeinc.com",
        customer_id="customer",
        token="token",
    )
    result = health_check(client=client, manifest=manifest, window=_window())
    assert result.status == "success"
    assert len(result.datasets) == 13
    assert len(session.post.call_args_list) == 14
    assert [item.dataset_id for item in result.datasets] == list(manifest.v1_dataset_ids)
    assert all(item.discovered for item in result.datasets)


def test_health_check_redacts_auth_and_timeout_failures_from_real_client(caplog):
    manifest = load_route_manifest()
    responses = [
        _HttpResponse(401, text="Bearer fake-secret"),
        TimeoutError("Bearer fake-secret raw-payload"),
    ]
    responses.extend(_HttpResponse(200, text="") for _ in manifest.v1_dataset_ids[2:])
    session = _SequenceSession(responses)
    client = ObserveClient(
        session=session,
        sleep=lambda _seconds: None,
        base_url="https://tenant.observeinc.com",
        customer_id="customer",
        token="token",
    )
    with caplog.at_level(logging.INFO, logger="observe_ingest.health_check"):
        result = health_check(client=client, manifest=manifest, window=_window())
    assert result.status == "partial"
    assert result.datasets[0].error_class == "auth"
    assert result.datasets[0].error_message == "auth_failure"
    assert result.datasets[1].error_class == "timeout"
    assert result.datasets[1].error_message == "timeout_failure"
    assert "fake-secret" not in caplog.text
    assert "raw-payload" not in caplog.text


def test_health_check_marks_a_successful_bounded_row_cap_as_discovered_but_partial():
    from observe_ingest.client import DatasetProbe

    manifest = load_route_manifest()
    dataset_id = manifest.v1_dataset_ids[0]
    client = _ProbeClient(results={dataset_id: DatasetProbe(rows_observed=10, row_cap_reached=True)})
    result = health_check(client=client, manifest=manifest, window=_window())
    dataset_result = result.datasets[0]
    assert result.status == "partial"
    assert dataset_result.discovered is True
    assert dataset_result.status == "row_cap"
    assert dataset_result.rows_observed == 10


def test_missing_and_unparseable_event_times_are_null_with_explicit_status():
    from observe_ingest.pipeline import _parse_event_time

    assert _parse_event_time({}) == (None, "missing")
    assert _parse_event_time({"eventTime": None}) == (None, "missing")
    assert _parse_event_time({"eventTime": "not-a-date"}) == (None, "unparseable")
    assert _parse_event_time({"eventTime": ""}) == (None, "unparseable")
    assert _parse_event_time({"eventTime": "   "}) == (None, "unparseable")
    assert _parse_event_time({"eventTime": 1788000000}) == (None, "unparseable")
    assert _parse_event_time({"eventTime": "2026-04-30T12:00:00"}) == (None, "unparseable")
    assert _parse_event_time({"eventTime": "2026-04-30T12:00:00Z"}) == (_utc(2026, 4, 30, 12), "parsed")


def test_deterministic_landing_key_includes_dataset_window_context_and_payload_hash():
    from observe_ingest.hashing import build_landing_key

    args = {
        "source_dataset_id": "41000001",
        "window": _window(),
        "incident_id": "INC0010001",
        "manifest_version": "qoe-v1.0.0",
        "route_id": "41000001",
        "payload_hash": "a" * 64,
    }
    first = build_landing_key(**args)
    assert first == build_landing_key(**args)
    assert len(first) == 64
    assert first != build_landing_key(**{**args, "source_dataset_id": "41000016"})
    assert first != build_landing_key(**{**args, "window": Window(_utc(2026, 4, 30), _utc(2026, 4, 30, 0, 6))})
    assert first != build_landing_key(**{**args, "incident_id": "INC-other"})
    assert first != build_landing_key(**{**args, "manifest_version": "qoe-v1.0.1"})
    assert first != build_landing_key(**{**args, "payload_hash": "b" * 64})
    assert first != build_landing_key(**{**args, "scope_hash": "c" * 64})




def test_pipeline_landing_key_is_retry_stable_and_context_scoped():
    from observe_ingest.pipeline import run
    from observe_ingest.types import Manifest

    class _Executor:
        def __init__(self):
            self.calls = []
            self.batch = []

        def execute(self, sql, params):
            self.calls.append((sql, dict(params)))
            if "batch_json" in params:
                self.batch = json.loads(params["batch_json"])
                return len(self.batch)
            if sql.upper().startswith("MERGE INTO STG_OBSERVE.OBSERVE_RAW_LANDING"):
                return len(self.batch)
            return 1

    def _key(run_id, incident_id, window):
        executor = _Executor()
        client = MagicMock()
        client.query_dataset.return_value = iter([
            (0, None, ['{"_id":"record-1","eventTime":"2026-04-30T12:00:00Z"}'])
        ])
        run(
            client=client,
            sql_executor=executor,
            manifest=Manifest(version="qoe-v1.0.0", route_id="41000001", required_fields=[]),
            window=window,
            incident_id=incident_id,
            run_id=run_id,
            initial_watermark=None,
            dataset_id="41000001",
            started_at=_utc(2026, 5, 1),
            now=lambda: _utc(2026, 5, 1, 1),
        )
        batch_json = next(params["batch_json"] for _sql, params in executor.calls if "batch_json" in params)
        return json.loads(batch_json)[0]["landing_key"]

    first = _key("run-one", "INC0010001", _window())
    retry = _key("run-two", "INC0010001", _window())
    different_context = _key("run-three", "INC-other", _window())
    different_window = _key("run-four", "INC0010001", Window(_utc(2026, 4, 30), _utc(2026, 4, 30, 0, 6)))
    assert first == retry
    assert first != different_context
    assert first != different_window

def test_landing_migration_proposes_nullable_event_time_status_key_and_target_tables():
    migration = REPO / "db" / "migrations" / "V1.1.0__qoe_v1_target_tables_and_raw_landing_contract.sql"
    sql = migration.read_text().upper()
    for target in (
        "OBSERVE_RAW_LANDING", "LANDING_KEY", "SOURCE_EVENT_TIME_STATUS", "QOE_NORMALIZED_METRIC",
        "QOE_FEATURE_5M", "QOE_ENTITY_SNAPSHOT", "QOE_COMPONENT_SCORE", "QOE_REFERENCE_SNAPSHOT",
    ):
        assert target in sql
    assert "DROP NOT NULL" in sql
    assert "SOURCE_EVENT_TIME_STATUS SET NOT NULL" in sql
    assert "SET SOURCE_EVENT_TIME = NULL" in sql
    assert "1970-01-01" in sql
    assert "LOWER(SHA2(CONCAT_WS(CHR(31)" in sql
    assert "FROM OBSERVE_INGEST_RUN AS RUN" in sql





def test_path_route_reconciliation_uses_raw_heartbeat_reference():
    route = load_route_manifest().route_for("41000009")
    assert route.failure["reconciliation_reference_dataset_id"] == "41000001"
    assert route.failure["observed_raw_row_retention_fraction"] == 0.57
    assert route.failure["availability_use"] == "prohibited"
    assert route.failure["reconciliation_decision_reference"] == "qoe-audit/council/DECISION.md B12"
    assert "57%" in route.failure["reconciliation_basis"]






@pytest.mark.parametrize(("dataset_id", "field"), [
    ('41000001', 'timestamp'),
    ('41000016', 'timestamp'),
    ('41000009', '_c_valid_from'),
    ('41000010', 'timestamp'),
    ('41000011', 'timestamp'),
    ('41000012', 'timestamp'),
    ('41000013', '_c_valid_from'),
    ('41000014', 'timestamp'),
    ('41000015', 'timestamp'),
    ('41000002', 'Valid From'),
    ('41000006', 'Valid From'),
    ('41000003', 'poll_time'),
    ('41000017', '_c_valid_from'),
])
def test_route_time_fields_have_live_read_only_verification(dataset_id, field):
    route = load_route_manifest().route_for(dataset_id)
    assert route.time_field["field"] == field
    assert route.time_field["status"] == "verified_live_read_only"
    evidence = route.time_field["verification"]
    assert evidence["endpoint"] == "/v1/meta/export/query"
    assert evidence["row_limit"] == 1
    assert evidence["verified_at_utc"] == "2026-10-05"
    assert route.time_field["candidate_fields"] == [field]


def test_wireless_site_key_is_live_verified_but_not_promoted_to_v1():
    route = load_route_manifest().route_for("41000003")
    assert route.time_field["site_key"] == "site_code"
    assert not route.included_in_v1
