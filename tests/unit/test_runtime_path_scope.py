from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest

from notebooks.observe_ingest import _route_scope, _route_window
from observe_ingest.client import ObserveClient
from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.hashing import build_context_hash
from observe_ingest.route_manifest import load_route_manifest
from observe_ingest.scope import build_path_filter, validate_filter_only_opal
from observe_ingest.types import Window

EXPRESSION = (
    "string(hash(concat_strings(string(labels.edge_name), string(labels.vcePathPeerName), "
    "string(labels.vcePathIfIntId), string(labels.vcePathGwAddr), string(labels.vcePathIp), "
    "string(labels.instance), string(labels.logical_id))))"
)
METRIC_FILTER = 'filter metric = "vcePathRxAveLatency" or metric = "vcePathTxAveLatency"'
PINS = {'41000001': ['4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
              'sample-site-scope-v2',
              'dad8ea25f411340997b64402e6433f358b4066bd4f1a012ac3c20c6d6fc6b708'],
 '41000009': ['4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
              'sample-site-scope-v2',
              'cd57142e3071f5fc3edc4a9e6aa75a63134d8fcd854b13ae7e407172fcae7e65'],
 '41000010': ['4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
              'sample-site-scope-v2',
              '8f727dded1fcf3443c8ac2104d6269466a93b7b4b6bdf1d77e73c7bf5e661416'],
 '41000011': ['4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
              'sample-site-scope-v2',
              '93cbcff563cb2b460e67130f7ed44ac00d23d9c8bb9cae46181e185179159d91'],
 '41000012': ['4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
              'sample-site-scope-v2',
              'dec7b26fda2264e7df44988c5bd0b80d95ec643cdf175b4cde8ce60385dbdd4e'],
 '41000014': ['4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
              'sample-site-scope-v2',
              '536949f7d8a6e1e15b93b466e8f24fd3763213b647642f24493dea57692e487d'],
 '41000015': ['4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
              'sample-site-scope-v2',
              'ac06a6ee217bab3b6e16b119b6be3c6040cad7646c81f12621602739f48b1825'],
 '41000016': ['7fbe64de5f3367b1a3a225c9b9b846c9081852fb185ccb890b9b9ca1a43ad11e',
              'sample-site-scope-v2',
              '107d2ab84f872e424d3509ab61ccf0e60dc05162ac3b2fb1c9731c0510e2a157'],
 '41000008': [None,
              'sample-site-scope-v2',
              '8dcdd94b58ce74f8fada757a1b026105e0d61caf7cfc9587e1799b626f46955f'],
 '41000007': [None,
              'sample-site-scope-v2',
              'b6e3060e9b45ffd76518de4557e600bc4d9fabf71423994f33050bbe0be4e906'],
 '41000002': ['1d7e182def7d2e402ee8d5482350e7ab7f3bc4cdd5be0ccd9cedd3634fa58c64',
              'sample-site-scope-v2',
              'cd249c6ea095769d902fc3bf935e91ea353d0391c1878574793a808bf8a1185d'],
 '41000006': ['b913afe068345b0a5822bea4a05d9a2b68b6434bcd2ffae573334153e1b0f0da',
              'sample-site-scope-v2',
              '1b15d90fc008c0ed9f353292f122771fe99aa52ae09c5c140414e849f0918ca6'],
 '41000003': ['b913afe068345b0a5822bea4a05d9a2b68b6434bcd2ffae573334153e1b0f0da',
              'sample-site-scope-v2',
              'b73ed0c2ef64c6a2ea4a3f407ea5fe1f4d0cec91a43bbc6296351e9bc2313446']}


def _window():
    return Window(datetime(2026, 9, 15, 20, 45, tzinfo=timezone.utc),
                  datetime(2026, 9, 16, 4, 15, tzinfo=timezone.utc))


def _client(text):
    session = MagicMock()
    response = MagicMock(status_code=200, text=text)
    session.post.return_value = response
    return ObserveClient(session, lambda _: None, "https://test.observeinc.com", "customer", "synthetic"), session


def test_path_catalog_aggregate_is_fixed_and_never_landed():
    client, session = _client('{"path_id":"z"}\n{"path_id":"a"}\n{"path_id":"z"}\n')
    source_filter = 'filter starts_with(string(labels.edge_name), "MEHOSP1")'
    assert client.query_path_ids("41000001", _window(), source_filter) == ["a", "z"]
    body = session.post.call_args.kwargs["json"]
    assert body["query"]["stages"][0]["pipeline"] == (
        source_filter + "\n" + METRIC_FILTER + "\nmake_col path_id: " + EXPRESSION + "\nstatsby group_by(path_id)"
    )
    assert body["rowCount"] == "100000"
    assert session.post.call_count == 1


@pytest.mark.parametrize("text,code", [
    ('', ErrorClass.partial), ('{}', ErrorClass.partial), ('[]', ErrorClass.partial),
    ('{"path_id":null}', ErrorClass.partial), ('{"path_id":1}', ErrorClass.partial),
    ('{"path_id":""}', ErrorClass.partial), ('not JSON', ErrorClass.partial),
    ('{"path_id":"a"}\n{"path_id":"b"}', ErrorClass.pagination),
])
def test_path_catalog_fails_closed(text, code):
    client, session = _client(text)
    with pytest.raises(IngestError) as error:
        client.query_path_ids("41000001", _window(), 'filter true', max_path_ids=2)
    assert error.value.error_class is code
    assert session.post.call_count == 1


@pytest.mark.parametrize("bound", [0, -1, True, 1.5])
def test_path_catalog_rejects_invalid_bounds_before_request(bound):
    client, session = _client('')
    with pytest.raises(ValueError):
        client.query_path_ids("41000001", _window(), 'filter true', max_path_ids=bound)
    session.post.assert_not_called()


@pytest.mark.parametrize("opal", ['', 'statsby group_by(path_id)', 'filter true\nmake_col path_id:1'])
def test_path_catalog_requires_filter_only_scope_before_request(opal):
    client, session = _client('')
    with pytest.raises(ValueError):
        client.query_path_ids("41000001", _window(), opal)
    session.post.assert_not_called()


def test_path_landing_filter_is_stable_escaped_and_keeps_static():
    opal = build_path_filter(['z', 'a";|#\n', 'z'])
    assert opal == 'filter path_id = "Static" or in(path_id, "a\\";|#\\n", "z")'
    assert validate_filter_only_opal(opal) == opal
    assert build_path_filter(('z', 'a')) == build_path_filter(['a', 'z'])
    client, session = _client('{"path_id":"Static"}')
    assert len(list(client.query_dataset("41000013", _window(), opal))) == 1
    assert session.post.call_args.kwargs['json']['query']['stages'][0]['pipeline'] == opal


@pytest.mark.parametrize("values", [[], [''], ['a', None], [1]])
def test_path_filter_rejects_empty_or_invalid_catalog(values):
    with pytest.raises(ValueError):
        build_path_filter(values)


@pytest.mark.parametrize("opal", [
    'filter path_id = "Static" or in(path_id)',
    'filter path_id = "Static" or in(path_id, other_column)',
    'filter path_id = "Static" or in(path_id, "a") or true',
    'filter path_id = "Static" or in(path_id, "")',
    'filter path_id = "Static" or in(path_id, "a")\nstatsby group_by(path_id)',
    'filter in(metric, "a")',
])
def test_validator_accepts_only_exact_new_in_form(opal):
    with pytest.raises(ValueError):
        validate_filter_only_opal(opal)


def test_runtime_path_scope_uses_24h_lookback_and_manifest_source():
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    route = manifest.route_for("41000013")
    assert route.scope["kind"] == "runtime_path_catalog"
    assert route.scope["path_id_expression"] == EXPRESSION
    assert route.scope["expression_source"] == {
        "dataset_id": "41000013", "source": "dataset_definition", "retrieved_at": "2026-10-05"
    }
    client = MagicMock()
    client.query_path_ids.return_value = ["b", "a"]
    opal, kind, digest = _route_scope(client, route, manifest, _window())
    assert opal == build_path_filter(["a", "b"])
    assert kind == "runtime_path_catalog"
    assert len(digest) == 64
    client.query_path_ids.assert_called_once_with(
        "41000001", Window(_window().start - timedelta(hours=24), _window().end),
        manifest.route_for("41000001").scope["filter_opal"],
    )
    client.query_dataset.assert_not_called()


def test_runtime_path_scope_cannot_fall_back_to_unscoped():
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    client = MagicMock()
    client.query_path_ids.return_value = []
    with pytest.raises(ValueError):
        _route_scope(client, manifest.route_for("41000013"), manifest, _window())


def test_other_routes_scope_version_and_context_hashes_remain_pinned():
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    client = MagicMock()
    client.query_metric_names.return_value = ["vcePathRxAveLatency", "vcePathTxAveLatency"]
    for route in manifest.run_routes:
        if route.dataset_id == "41000013":
            continue
        window = _route_window(route, _window(), now=datetime(2026, 10, 5, 12, tzinfo=timezone.utc))
        _, _, digest = _route_scope(client, route, manifest, window)
        assert [digest, manifest.scope_version or manifest.version, build_context_hash(
            source_dataset_id=route.dataset_id, route_id=route.dataset_id,
            manifest_version=manifest.version, incident_id=manifest.incident_id,
            window=window, scope_hash=digest,
        )] == PINS[route.dataset_id]


LIVE_PINS = [('41000012',
  '2026-09-15 23:15:00',
  '2026-09-15 23:20:00',
  '4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
  'sample-site-scope-v2',
  '0c328a533ed6104528fe3e0d67af31ea7dd50d186c70ee982d80751dba618838'),
 ('41000012',
  '2026-09-15 23:15:00',
  '2026-09-15 23:20:00',
  '4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
  'sample-site-scope-v2',
  '0c328a533ed6104528fe3e0d67af31ea7dd50d186c70ee982d80751dba618838'),
 ('41000001',
  '2026-09-15 20:45:00',
  '2026-09-16 04:15:00',
  '4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
  'sample-site-scope-v2',
  'dad8ea25f411340997b64402e6433f358b4066bd4f1a012ac3c20c6d6fc6b708'),
 ('41000016',
  '2026-09-15 20:45:00',
  '2026-09-16 04:15:00',
  '15075f0e5db748a094a50ba521896abe8c97b3612f5f918f0d6969e29c0f3429',
  'sample-site-scope-v2',
  '3cfeb11a80c70a6844df320c4e246d8a1578f4fa9510fea81420ce67dead4056'),
 ('41000009',
  '2026-09-15 20:45:00',
  '2026-09-16 04:15:00',
  '4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
  'sample-site-scope-v2',
  'cd57142e3071f5fc3edc4a9e6aa75a63134d8fcd854b13ae7e407172fcae7e65'),
 ('41000010',
  '2026-09-15 20:45:00',
  '2026-09-16 04:15:00',
  '4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
  'sample-site-scope-v2',
  '8f727dded1fcf3443c8ac2104d6269466a93b7b4b6bdf1d77e73c7bf5e661416'),
 ('41000008',
  '2026-09-15 20:45:00',
  '2026-09-16 04:15:00',
  None,
  'sample-site-scope-v2',
  '8dcdd94b58ce74f8fada757a1b026105e0d61caf7cfc9587e1799b626f46955f'),
 ('41000008',
  '2026-09-15 20:45:00',
  '2026-09-16 04:15:00',
  None,
  'sample-site-scope-v2',
  '8dcdd94b58ce74f8fada757a1b026105e0d61caf7cfc9587e1799b626f46955f'),
 ('41000007',
  '2026-09-15 20:45:00',
  '2026-09-16 04:15:00',
  None,
  'sample-site-scope-v2',
  'b6e3060e9b45ffd76518de4557e600bc4d9fabf71423994f33050bbe0be4e906'),
 ('41000011',
  '2026-09-15 20:45:00',
  '2026-09-16 04:15:00',
  '4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
  'sample-site-scope-v2',
  '93cbcff563cb2b460e67130f7ed44ac00d23d9c8bb9cae46181e185179159d91'),
 ('41000012',
  '2026-09-15 20:45:00',
  '2026-09-16 04:15:00',
  '4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
  'sample-site-scope-v2',
  'dec7b26fda2264e7df44988c5bd0b80d95ec643cdf175b4cde8ce60385dbdd4e'),
 ('41000014',
  '2026-09-15 20:45:00',
  '2026-09-16 04:15:00',
  '4a55a254cdadb80dd19ac17e7362fc64a17b486f7f376c74fb91b71e1696994f',
  'sample-site-scope-v2',
  '536949f7d8a6e1e15b93b466e8f24fd3763213b647642f24493dea57692e487d')]


@pytest.mark.parametrize("dataset_id,start,end,digest,version,context", LIVE_PINS)
def test_live_landed_context_hashes_are_unchanged(dataset_id, start, end, digest, version, context):
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    route = manifest.route_for(dataset_id)
    assert (manifest.scope_version or manifest.version) == version
    if dataset_id != "41000016":
        from observe_ingest.scope import predicate_hash

        assert predicate_hash(route.scope.get("filter_opal") or "") == digest
    window = Window(datetime.fromisoformat(start).replace(tzinfo=timezone.utc),
                    datetime.fromisoformat(end).replace(tzinfo=timezone.utc))
    assert build_context_hash(
        source_dataset_id=dataset_id, route_id=dataset_id, manifest_version=manifest.version,
        incident_id=manifest.incident_id, window=window, scope_hash=digest,
    ) == context


@pytest.mark.parametrize("field,value", [
    ("kind", "unscoped_reference"), ("filter_source_dataset_id", "41000016"),
    ("catalog_lookback", "1h"), ("path_metric_filter", "filter true"),
    ("path_id_expression", "string(labels.edge_name)"), ("expression_source", {}),
    ("filter_opal", "filter true"),
])
def test_manifest_rejects_changed_path_catalog_contract(field, value):
    import json
    from pathlib import Path

    data = json.loads((Path(__file__).parents[2] / "observe_ingest/routes/qoe_v1_e2e_sample.json").read_text())
    next(route for route in data["routes"] if route["dataset_id"] == "41000013")["scope"][field] = value
    with pytest.raises(ValueError):
        load_route_manifest(data)
