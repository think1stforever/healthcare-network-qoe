import importlib
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from observe_ingest.scope import predicate_hash, validate_route_opal
from observe_ingest.types import Window

START = datetime(2026, 11, 18, 12, tzinfo=timezone.utc)
WINDOW = Window(START, START + timedelta(minutes=5))
EXPECTED_TYPES = {'41000001': {'timestamp': 'Timestamp',
              'metric': 'String',
              'value': 'Float64',
              'labels': 'Object',
              'meta': 'Object'},
 '41000016': {'timestamp': 'Timestamp',
              'metric': 'String',
              'metric_type': 'String',
              'metric_unit': 'String',
              'metric_description': 'String',
              'meta': 'Object'},
 '41000002': {'valid_from': 'Timestamp',
              'valid_to': 'Timestamp',
              'logicalId': 'String',
              'id': 'String',
              'Name': 'String',
              'siteCode': 'String',
              'is_non_production': 'Bool',
              'is_business_partner': 'Bool',
              'edgeState': 'String'},
 '41000008': {'MetricName': 'String',
              'Metric': 'String',
              'Direction': 'String',
              'Voice_Fair': 'Float64',
              'Voice_Critical': 'Int64',
              'Video_Fair': 'Float64',
              'Video_Critical': 'Float64',
              'Transactional_Fair': 'Int64',
              'Transactional_Critical': 'Int64'},
 '41000009': {'_c_valid_from': 'Timestamp',
              '_c_valid_to': 'Timestamp',
              'metric': 'String',
              'value': 'Float64',
              'labels': 'Object'},
 '41000011': {'timestamp': 'Timestamp',
              'metric_type': 'String',
              'metric_direction': 'String',
              'value': 'Float64',
              'VoiceScore': 'Int64',
              'VideoScore': 'Int64',
              'TransactionalScore': 'Int64',
              'labels': 'Object'},
 '41000007': {'MetricName': 'String',
              'Metric': 'String',
              'Direction': 'String',
              'Voice_Fair': 'Float64',
              'Voice_Critical': 'Int64',
              'Video_Fair': 'Float64',
              'Video_Critical': 'Float64',
              'Transactional_Fair': 'Int64',
              'Transactional_Critical': 'Int64'},
 '41000010': {'timestamp': 'Timestamp', 'metric': 'String', 'value': 'Float64', 'labels': 'Object'},
 '41000012': {'timestamp': 'Timestamp',
              'metric': 'String',
              'value': 'Float64',
              'Voice_Fair': 'Float64',
              'Voice_Critical': 'Int64',
              'VoiceScore': 'Int64',
              'Video_Fair': 'Float64',
              'Video_Critical': 'Float64',
              'VideoScore': 'Int64',
              'Transactional_Fair': 'Int64',
              'Transactional_Critical': 'Int64',
              'TransactionalScore': 'Int64',
              'metric_type': 'String',
              'metric_direction': 'String',
              'labels': 'Object'},
 '41000013': {'_c_valid_from': 'Timestamp',
              '_c_valid_to': 'Timestamp',
              'MetricName': 'String',
              'path_id': 'String',
              'Metric': 'String',
              'Direction': 'String',
              'Voice_Fair': 'Float64',
              'Voice_Critical': 'Float64',
              'Video_Fair': 'Float64',
              'Video_Critical': 'Float64',
              'Transactional_Fair': 'Float64',
              'Transactional_Critical': 'Float64'},
 '41000014': {'timestamp': 'Timestamp',
              'metric_type': 'String',
              'metric_direction': 'String',
              'value': 'Float64',
              'VoiceScore': 'Int64',
              'VideoScore': 'Int64',
              'TransactionalScore': 'Int64',
              'labels': 'Object'},
 '41000015': {'timestamp': 'Timestamp',
              'VoiceScore': 'Int64',
              'VideoScore': 'Int64',
              'TransactionalScore': 'Int64',
              'labels': 'Object'},
 '41000006': {'valid_from': 'Timestamp',
              'valid_to': 'Timestamp',
              'site_code': 'String',
              'campus_code': 'String',
              'tier': 'String',
              'division': 'String',
              'region': 'String',
              'operational_status': 'String',
              'id': 'String',
              'site_type': 'String',
              'status': 'String',
              'previous_site_codes': 'String',
              'site_name': 'String'},
 '41000003': {'site_id': 'String',
              'site_hierarchy': 'String',
              'hierarchy_l2_country': 'String',
              'hierarchy_l3_state': 'String',
              'hierarchy_l4_city': 'String',
              'hierarchy_l5_site': 'String',
              'site_code': 'String',
              'site_type': 'String',
              'latitude': 'Float64',
              'longitude': 'Float64',
              'issue_count': 'Int64',
              'p1_issue_count': 'Int64',
              'p2_issue_count': 'Int64',
              'p3_issue_count': 'Int64',
              'p4_issue_count': 'Int64',
              'client_count': 'Int64',
              'client_good_health_count': 'Int64',
              'client_health_pct': 'Float64',
              'wireless_client_count': 'Int64',
              'wireless_client_good_health_count': 'Int64',
              'wireless_client_health_pct': 'Float64',
              'wireless_device_count': 'Int64',
              'wireless_device_good_health_count': 'Int64',
              'wireless_device_health_pct': 'Float64',
              'network_device_count': 'Int64',
              'network_device_good_health_count': 'Int64',
              'network_device_health_pct': 'Float64',
              'ap_device_count': 'Int64',
              'ap_device_good_health_count': 'Int64',
              'ap_device_health_pct': 'Float64',
              'wlc_device_count': 'Int64',
              'wlc_device_good_health_count': 'Int64',
              'wlc_device_health_pct': 'Float64',
              'client_data_usage_bytes': 'Float64',
              'poll_time': 'Timestamp'},
 '41000020': {'test_time': 'Timestamp',
              'collected_at': 'Timestamp',
              'scout_id': 'String',
              'sub_type': 'String',
              'status': 'String',
              'latency_ms': 'Float64'},
 '41000021': {'test_time': 'Timestamp',
              'collected_at': 'Timestamp',
              'scout_id': 'String',
              'sub_type': 'String',
              'status': 'String',
              'latency_ms': 'Float64'}}
EXPECTED_TIME = {'41000001': ('Event', 'timestamp', None),
 '41000016': ('Event', 'timestamp', None),
 '41000002': ('Resource', 'valid_from', 'valid_to'),
 '41000008': ('Table', None, None),
 '41000009': ('Event', '_c_valid_from', None),
 '41000011': ('Event', 'timestamp', None),
 '41000007': ('Table', None, None),
 '41000010': ('Event', 'timestamp', None),
 '41000012': ('Event', 'timestamp', None),
 '41000013': ('Interval', '_c_valid_from', '_c_valid_to'),
 '41000014': ('Event', 'timestamp', None),
 '41000015': ('Event', 'timestamp', None),
 '41000006': ('Resource', 'valid_from', 'valid_to'),
 '41000003': ('Event', 'poll_time', None),
 '41000020': ('Event', 'test_time', None),
 '41000021': ('Event', 'test_time', None)}


@pytest.fixture
def api():
    assert importlib.util.find_spec("observe_ingest.live_routes") is not None, "fixed live routes are not implemented"
    return importlib.import_module("observe_ingest.live_routes")


def payload_for(route):
    payload = {}
    for name, kind in route.field_types.items():
        payload[name] = {"String": "value", "Timestamp": START.isoformat(), "Float64": "1.25",
                         "Int64": "1", "Bool": "false", "Object": {}}[kind]
    if "labels" in payload:
        payload["labels"] = {"logical_id": "edge-1", "instance": "source-1"}
    if route.scope_field and route.scope_field != "labels.logical_id":
        payload[route.scope_field] = "native-1"
    if route.time_end:
        payload[route.time_end] = WINDOW.end.isoformat()
    return payload


def row_for(route, payload):
    time, status = route.parse_source_time(payload)
    return dict(source_dataset_id=route.dataset_id, route_id=route.dataset_id, raw_payload=payload,
                source_event_time=time, source_event_time_status=status)


@pytest.mark.parametrize("dataset_id", EXPECTED_TYPES)
def test_fixed_route_contracts_and_type_validation(api, dataset_id):
    route = api.get_live_route(dataset_id)
    assert dict(route.field_types) == EXPECTED_TYPES[dataset_id]
    assert route.fields == tuple(EXPECTED_TYPES[dataset_id])
    assert (route.source_kind, route.time_start, route.time_end) == EXPECTED_TIME[dataset_id]
    payload = payload_for(route)
    before = deepcopy(payload)
    api.validate_route_payload(route, payload, WINDOW, None)
    api.validate_landed_route_row(row_for(route, payload), WINDOW)
    assert payload == before
    for changed in ({**payload, "unexpected": "private"}, {k: v for k, v in payload.items() if k != route.fields[0]}):
        with pytest.raises(ValueError, match="schema"):
            api.validate_route_payload(route, changed, WINDOW)


def test_exact_route_set_unknown_route_and_fixed_version(api):
    assert set(api.LIVE_ROUTE_IDS) == set(EXPECTED_TYPES)
    assert len(api.LIVE_ROUTES) == 16
    assert api.LIVE_MANIFEST_VERSION == "qoe-live-raw-v1"
    assert len(api.LIVE_MANIFEST_VERSION) <= 32
    for value in ("", "41000100", 41000001, None):
        with pytest.raises(ValueError):
            api.get_live_route(value)


@pytest.mark.parametrize("dataset_id", EXPECTED_TYPES)
def test_manifests_are_fixed_scoped_and_safe(api, dataset_id):
    route = api.get_live_route(dataset_id)
    global_only = route.scope_field is None
    if global_only:
        with pytest.raises(ValueError):
            api.build_live_manifest(route, ("native-1",))
    else:
        manifest = api.build_live_manifest(route, ("z", "a"))
        assert manifest.approved_filter.startswith(f'filter {route.scope_field} = "a" or {route.scope_field} = "z"')
        assert manifest.scope_kind == route.scope_kind
        assert manifest.required_fields == list(route.fields)
        assert manifest.scope_hash == predicate_hash(manifest.approved_filter)
        validate_route_opal(manifest.approved_filter, scope_kind=manifest.scope_kind,
                            approved_filter=manifest.approved_filter, approved_fields=manifest.approved_fields,
                            approved_opal_sha256=manifest.approved_opal_sha256)
    with pytest.raises(ValueError):
        api.build_live_manifest(route, ())
    if route.allows_all_reference:
        manifest = api.build_live_manifest(route, (), all_reference=True)
        assert manifest.approved_filter == ("filter true\n" + route.projection if route.projection else "filter true")
        assert manifest.scope_hash
        with pytest.raises(ValueError):
            api.build_live_manifest(route, ("native-1",), all_reference=True)
    else:
        with pytest.raises(ValueError):
            api.build_live_manifest(route, (), all_reference=True)


@pytest.mark.parametrize("native_ids", [("",), ("a", "a"), (1,), "a", (" bad ",), ("line\nbreak",)])
def test_bad_native_id_sets_never_fall_back_to_all(api, native_ids):
    with pytest.raises(ValueError):
        api.build_live_manifest(api.get_live_route("41000001"), native_ids)


def test_filter_literals_are_escaped_not_injected(api):
    route = api.get_live_route("41000016")
    manifest = api.build_live_manifest(route, ('a" or true',))
    assert manifest.approved_filter == 'filter metric = "a\\" or true"'


@pytest.mark.parametrize("dataset_id", [rid for rid, shape in EXPECTED_TIME.items() if shape[0] == "Event"])
def test_events_use_only_their_own_time_and_half_open_partition(api, dataset_id):
    route = api.get_live_route(dataset_id)
    payload = payload_for(route)
    payload[route.time_start] = WINDOW.end.isoformat()
    with pytest.raises(ValueError, match="partition"):
        api.validate_route_payload(route, payload, WINDOW)
    payload[route.time_start] = (WINDOW.start - timedelta(microseconds=1)).isoformat()
    with pytest.raises(ValueError, match="partition"):
        api.validate_route_payload(route, payload, WINDOW)
    assert route.parse_source_time({"eventTime": START.isoformat()}) == (None, "missing")
    assert route.parse_source_time({route.time_start: "bad", "eventTime": START.isoformat()}) == (None, "unparseable")


@pytest.mark.parametrize("dataset_id", ["41000002", "41000006", "41000013"])
def test_reference_validity_uses_overlap_not_event_window(api, dataset_id):
    route = api.get_live_route(dataset_id)
    payload = payload_for(route)
    payload[route.time_start] = (START - timedelta(days=30)).isoformat()
    api.validate_route_payload(route, payload, WINDOW)
    row = row_for(route, payload)
    row["source_event_time"] = row["source_event_time"].isoformat()
    api.validate_landed_route_row(row, WINDOW)
    payload[route.time_end] = START.isoformat()
    with pytest.raises(ValueError, match="overlap"):
        api.validate_route_payload(route, payload, WINDOW)
    payload[route.time_end] = payload[route.time_start]
    with pytest.raises(ValueError, match="validity"):
        api.validate_route_payload(route, payload, WINDOW)
    payload[route.time_end] = None
    api.validate_route_payload(route, payload, WINDOW)
    payload[route.time_start] = WINDOW.end.isoformat()
    with pytest.raises(ValueError, match="overlap"):
        api.validate_route_payload(route, payload, WINDOW)


@pytest.mark.parametrize("dataset_id", ["41000008", "41000007"])
def test_tables_have_no_source_event_time(api, dataset_id):
    route = api.get_live_route(dataset_id)
    assert route.parse_source_time({"timestamp": START.isoformat()}) == (None, "not_applicable")
    payload = payload_for(route)
    row = row_for(route, payload)
    api.validate_landed_route_row(row, WINDOW)
    row["source_event_time_status"] = "parsed"
    row["source_event_time"] = START
    with pytest.raises(ValueError, match="timestamp"):
        api.validate_landed_route_row(row, WINDOW)


@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity", " 1", "1 ", "1_0", True, [], {}, "bad"])
def test_numeric_wire_validation_rejects_invalid_values(api, value):
    route = api.get_live_route("41000001")
    payload = payload_for(route)
    payload["value"] = value
    with pytest.raises(ValueError, match="numeric"):
        api.validate_route_payload(route, payload, WINDOW)


@pytest.mark.parametrize("value", [None, "1.25", "1e-4", 1, 0.125, Decimal("1.234567890123456789")])
def test_numeric_wire_values_remain_unchanged(api, value):
    route = api.get_live_route("41000001")
    payload = payload_for(route)
    payload["value"] = value
    api.validate_route_payload(route, payload, WINDOW)
    assert payload["value"] is value


def test_integer_scores_nulls_and_wire_booleans(api):
    route = api.get_live_route("41000011")
    payload = payload_for(route)
    payload["VoiceScore"] = None
    api.validate_route_payload(route, payload, WINDOW)
    payload["VoiceScore"] = "1.5"
    with pytest.raises(ValueError):
        api.validate_route_payload(route, payload, WINDOW)
    route = api.get_live_route("41000002")
    payload = payload_for(route)
    for value in (None, True, False, "true", "false"):
        payload["is_non_production"] = value
        api.validate_route_payload(route, payload, WINDOW)
    for value in (1, "True", "0", {}):
        payload["is_non_production"] = value
        with pytest.raises(ValueError):
            api.validate_route_payload(route, payload, WINDOW)


@pytest.mark.parametrize("dataset_id", EXPECTED_TYPES)
def test_native_scope_and_required_identity_do_not_fall_back(api, dataset_id):
    route = api.get_live_route(dataset_id)
    payload = payload_for(route)
    if route.scope_field:
        with pytest.raises(ValueError, match="scope"):
            api.validate_route_payload(route, payload, WINDOW, ("other",))
    identity = route.scope_field or "MetricName"
    if identity == "labels.logical_id":
        payload["labels"]["logical_id"] = None
    else:
        payload[identity] = None
    with pytest.raises(ValueError):
        api.validate_route_payload(route, payload, WINDOW)


@pytest.mark.parametrize("value", ["2026-11-18T12:00:00", "2026-11-18T13:00:00+01:00", 1795003200000000000,
                                   " 1795003200000000000", "2026-11-18T12:00:00.1234567890Z", True])
def test_route_time_is_explicit_utc_string_not_a_fallback(api, value):
    route = api.get_live_route("41000001")
    assert route.parse_source_time({"timestamp": value}) == (None, "unparseable")


def test_landed_time_must_equal_parsed_payload_time(api):
    route = api.get_live_route("41000001")
    payload = payload_for(route)
    row = row_for(route, payload)
    api.validate_landed_route_row(SimpleNamespace(**row), WINDOW)
    row["source_event_time"] = START + timedelta(seconds=1)
    with pytest.raises(ValueError, match="timestamp"):
        api.validate_landed_route_row(row, WINDOW)
    row["source_event_time"] = START
    row["source_dataset_id"] = "41000003"
    with pytest.raises(ValueError, match="route"):
        api.validate_landed_route_row(row, WINDOW)


def test_diagnostic_keys_preserve_full_labels_and_nanoseconds(api):
    route = api.get_live_route("41000001")
    payload = payload_for(route)
    payload["timestamp"] = "2026-11-18T12:00:00.123456789Z"
    row = SimpleNamespace(**row_for(route, payload))
    original = api.source_event_key(row)
    assert len(original) == 64
    payload["labels"]["instance"] = "source-2"
    assert api.source_event_key(row) != original
    payload["labels"]["instance"] = "source-1"
    payload["timestamp"] = "2026-11-18T12:00:00.123456788Z"
    assert api.source_event_key(row) != original
    payload["timestamp"] = "1795003200123456789"
    assert api.source_event_key(row) == original


def test_controlup_key_is_projected_diagnostic_not_unique_test_identity(api):
    route = api.get_live_route("41000020")
    payload = payload_for(route)
    row = SimpleNamespace(**row_for(route, payload))
    original = api.source_event_key(row)
    payload["latency_ms"] = "9.25"
    payload["collected_at"] = (START + timedelta(seconds=1)).isoformat()
    assert api.source_event_key(row) == original
    payload["sub_type"] = "different"
    assert api.source_event_key(row) != original
    assert route.payload_policy == "minimal_projection"
    assert set(route.fields) == {"test_time", "collected_at", "scout_id", "sub_type", "status", "latency_ms"}


def test_metadata_requires_explicit_metric_catalog_not_global_scope(api):
    route = api.get_live_route("41000016")
    assert route.scope_field == "metric"
    assert route.scope_domain == "metadata"
    assert route.identity_attribute is None
    assert route.allows_all_reference is False
    with pytest.raises(ValueError):
        api.build_live_manifest(route, (), all_reference=True)


@pytest.mark.parametrize("value", [None, "", "  ", 1, True, [], {}])
def test_full_labels_require_a_stable_string_logical_identity(api, value):
    route = api.get_live_route("41000009")
    payload = payload_for(route)
    payload["labels"]["logical_id"] = value
    with pytest.raises(ValueError, match="identity"):
        api.validate_route_payload(route, payload, WINDOW)


@pytest.mark.parametrize("dataset_id", ["41000008", "41000007"])
def test_static_reference_diagnostics_use_metadata_primary_key(api, dataset_id):
    route = api.get_live_route(dataset_id)
    payload = payload_for(route)
    row = SimpleNamespace(**row_for(route, payload))
    original = api.source_event_key(row)
    assert route.keyfields == ("MetricName",)
    payload["Metric"] = "changed-family"
    payload["Direction"] = "changed-direction"
    assert api.source_event_key(row) == original


def test_interval_diagnostic_key_includes_native_metric_name(api):
    route = api.get_live_route("41000013")
    payload = payload_for(route)
    row = SimpleNamespace(**row_for(route, payload))
    original = api.source_event_key(row)
    assert route.keyfields == ("path_id", "MetricName", "_c_valid_from")
    payload["MetricName"] = "different-metric"
    assert api.source_event_key(row) != original


@pytest.mark.parametrize("dataset_id,digest", [
    ("41000002", "883367b0839db2f5d6dd56041e88a188611ea6708e86816a55659e1583861133"),
    ("41000006", "6fcc16d901b62ddc66074eb40ca1946f35a597c773ecc2f1766ff04278cd7c91"),
])
def test_global_resource_query_matches_supplemental_native_contract(api, dataset_id, digest):
    route = api.get_live_route(dataset_id)
    manifest = api.build_live_manifest(route, (), all_reference=True)
    assert manifest.approved_filter == "filter true\n" + route.projection
    assert manifest.scope_hash == manifest.approved_opal_sha256 == digest


@pytest.mark.parametrize("dataset_id", ["41000011", "41000014", "41000012"])
def test_null_score_descriptors_are_preserved_not_required_identities(api, dataset_id):
    route = api.get_live_route(dataset_id)
    payload = payload_for(route)
    payload.update(metric_type=None, metric_direction=None, VoiceScore="0", VideoScore="0", TransactionalScore="0")
    before = deepcopy(payload)
    api.validate_route_payload(route, payload, WINDOW, ("edge-1",))
    row = SimpleNamespace(**row_for(route, payload))
    api.validate_landed_route_row(row, WINDOW, ("edge-1",))
    key = api.source_event_key(row)
    assert payload == before
    assert len(key) == 64
    payload["metric_type"] = "latency"
    if "metric_type" in route.keyfields:
        assert api.source_event_key(row) != key


@pytest.mark.parametrize("dataset_id", ["41000001", "41000016", "41000009", "41000010", "41000012"])
def test_raw_metric_name_remains_required(api, dataset_id):
    route = api.get_live_route(dataset_id)
    payload = payload_for(route)
    payload["metric"] = None
    with pytest.raises(ValueError, match="identity"):
        api.validate_route_payload(route, payload, WINDOW)


@pytest.mark.parametrize("dataset_id", ["41000020", "41000021"])
def test_controlup_subtype_is_nullable_projected_descriptor_not_native_primary_key(api, dataset_id):
    route = api.get_live_route(dataset_id)
    payload = payload_for(route)
    payload["sub_type"] = None
    api.validate_route_payload(route, payload, WINDOW, ("native-1",))
    row = SimpleNamespace(**row_for(route, payload))
    api.validate_landed_route_row(row, WINDOW, ("native-1",))
    assert len(api.source_event_key(row)) == 64
    assert payload["sub_type"] is None
