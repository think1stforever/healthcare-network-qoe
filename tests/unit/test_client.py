import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from unittest.mock import MagicMock

import pytest

from observe_ingest.client import ObserveClient, validate_tenant_url
from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.feature_manifest import load_feature_manifest
from observe_ingest.feature_site_resolution import build_site_reference_snapshot
from observe_ingest.types import Window


def _w():
    return Window(
        start=datetime(2026, 4, 30, tzinfo=timezone.utc),
        end=datetime(2026, 5, 1, tzinfo=timezone.utc),
    )


class FakeResponse:
    def __init__(self, status_code=200, text="", headers=None, raise_read_timeout=False):
        self.status_code = status_code
        self._text = text
        self.headers = headers or {}
        self._timeout = raise_read_timeout

    @property
    def text(self):
        if self._timeout:
            raise TimeoutError("read timed out")
        return self._text

    def close(self):
        pass


def _session_returning(responses):
    sess = MagicMock()
    it = iter(responses)
    sess.post = MagicMock(side_effect=lambda *a, **kw: next(it))
    return sess


def _client(sess, **kw):
    kw.setdefault("base_url", "https://acme.observeinc.com")
    kw.setdefault("customer_id", "c")
    kw.setdefault("token", "t")
    return ObserveClient(session=sess, sleep=kw.pop("sleep", lambda s: None), **kw)


def test_happy_path_single_page_yields_lines_and_no_cursor():
    body = '{"a":1}\n{"a":2}\n'
    sess = _session_returning([FakeResponse(200, body, {})])
    c = _client(sess, customer_id="000000000000", token="secretTOK")
    pages = list(c.query_dataset(dataset_id="41000001", window=_w()))
    assert len(pages) == 1
    idx, cursor, lines = pages[0]
    assert idx == 0
    assert cursor is None
    assert lines == ['{"a":1}', '{"a":2}']


def test_posts_export_query_body_with_dataset_pipeline_and_time_window():
    sess = _session_returning([FakeResponse(200, '{"a":1}\n', {})])
    c = _client(sess, row_count=5000)
    list(c.query_dataset(dataset_id="41000001", window=_w(), opal="filter true"))
    call = sess.post.call_args
    assert call.args[0] == "https://acme.observeinc.com/v1/meta/export/query"
    params = call.kwargs["params"]
    assert params["startTime"] == "2026-04-30T00:00:00Z"
    assert params["endTime"] == "2026-05-01T00:00:00Z"
    body = call.kwargs["json"]
    stage = body["query"]["stages"][0]
    assert stage["input"][0]["datasetId"] == "41000001"
    assert stage["pipeline"] == "filter true"
    assert body["query"]["outputStage"] == "main"
    assert body["rowCount"] == "5000"


def test_multi_input_query_posts_all_named_bindings_once_and_preserves_window():
    sess = _session_returning([FakeResponse(200, '{"a":1}\n', {})])
    client = _client(sess, row_count=5000)
    pages = list(client._query_input_datasets(
        inputs=[("src", "41000001"), ("reg", "41000002"), ("sites", "41000006")],
        window=_w(),
        opal="filter true",
    ))

    assert pages == [(0, None, ['{"a":1}'])]
    call = sess.post.call_args
    assert call.kwargs["params"] == {
        "startTime": "2026-04-30T00:00:00Z",
        "endTime": "2026-05-01T00:00:00Z",
    }
    assert call.kwargs["json"]["query"]["stages"][0]["input"] == [
        {"inputName": "src", "datasetId": "41000001"},
        {"inputName": "reg", "datasetId": "41000002"},
        {"inputName": "sites", "datasetId": "41000006"},
    ]
    assert sess.post.call_count == 1


def test_multi_input_query_rejects_duplicate_alias_before_request():
    sess = _session_returning([])
    client = _client(sess)

    with pytest.raises(ValueError, match="unique input names"):
        list(client._query_input_datasets(inputs=[("src", "1"), ("src", "2")], window=_w(), opal="filter true"))
    assert sess.post.call_count == 0


def test_multi_input_query_row_cap_fails_without_splitting_pinned_window():
    sess = _session_returning([FakeResponse(200, '{"a":1}\n', {})])
    client = _client(sess, row_count=1)

    with pytest.raises(IngestError) as error:
        list(client._query_input_datasets(inputs=[("src", "1"), ("reg", "2")], window=_w(), opal="filter true"))
    assert error.value.error_class is ErrorClass.pagination
    assert sess.post.call_count == 1


@pytest.mark.parametrize(
    "inputs,opal,error_text",
    [
        ([], "filter true", "at least one input"),
        ([("unsafe alias", "1")], "filter true", "safe identifiers"),
        ([("src", "not-a-dataset")], "filter true", "numeric strings"),
        ([("src", "1")], "", "pinned OPAL"),
        ([("src",)], "filter true", "input_name, dataset_id"),
    ],
)
def test_multi_input_query_rejects_invalid_bindings_before_request(inputs, opal, error_text):
    sess = _session_returning([])
    client = _client(sess)

    with pytest.raises(ValueError, match=error_text):
        list(client._query_input_datasets(inputs=inputs, window=_w(), opal=opal))
    assert sess.post.call_count == 0


def test_multi_input_query_fails_closed_on_partial_http_response():
    sess = _session_returning([FakeResponse(206, '{"a":1}\n', {})])
    client = _client(sess)

    with pytest.raises(IngestError, match="HTTP 206 partial results") as error:
        list(client._query_input_datasets(inputs=[("src", "1"), ("reg", "2")], window=_w(), opal="filter true"))
    assert error.value.error_class is ErrorClass.partial
    assert sess.post.call_count == 1


def test_feature_route_query_uses_pinned_manifest_bindings_window_and_opal():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    sess = _session_returning([FakeResponse(200, '{"a":1}\n', {})])
    client = _client(sess)

    pages = list(client.query_feature_route(route.route_id, route.request_window))

    assert pages == [(0, None, ['{"a":1}'])]
    stage = sess.post.call_args.kwargs["json"]["query"]["stages"][0]
    assert stage["pipeline"] == route.opal_text
    assert "filter replay_mode" not in stage["pipeline"]
    assert stage["input"] == [
        {"inputName": source.input_name, "datasetId": source.dataset_id}
        for source in route.source_inputs
    ]
    assert {item["datasetId"] for item in stage["input"]} == {"41000001", "41000002", "41000018"}
    assert sess.post.call_args.kwargs["params"]["startTime"] == "2026-09-14T21:15:00Z"


def test_feature_rows_keep_valid_modes_and_lead_in_for_loader_trim_but_fail_outside_request_or_unknown():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    rows = [
        {"edge_key_material": "edge-a", "bucket_start_utc": "2026-09-14T21:15:00Z",
         "bucket_end_utc": "2026-09-14T21:20:00Z", "tick_end_utc": "2026-09-14T21:20:00Z",
         "replay_mode": "as_known", "n_success_polls": 0},
        {"edge_key_material": "edge-a", "bucket_start_utc": "2026-09-15T21:15:00Z",
         "bucket_end_utc": "2026-09-15T21:20:00Z", "tick_end_utc": "2026-09-15T21:20:00Z",
         "replay_mode": "as_of_event", "n_success_polls": 1},
        {"edge_key_material": "edge-a", "bucket_start_utc": "2026-09-16T04:10:00Z",
         "bucket_end_utc": "2026-09-16T04:15:00Z", "tick_end_utc": "2026-09-16T04:15:00Z",
         "replay_mode": "as_of_event", "n_success_polls": 1},
    ]
    site = '{"site_code_norm":"MEHOSP1","valid_from":"2026-09-10T15:00:06Z","valid_to":"2026-09-21T00:00:00Z"}\n'
    response = "".join(json.dumps(row) + "\n" for row in rows)
    session = _session_returning([FakeResponse(200, site, {}), FakeResponse(200, response, {})])
    pages = list(_client(session).query_feature_route_rows(
        route.route_id, route.request_window, replay_mode="as_of_event"
    ))
    output = [json.loads(line) for _, _, page in pages for line in page]
    assert len(output) == 3
    assert {row["replay_mode"] for row in output} == {"as_known", "as_of_event"}
    assert "2026-09-14T21:20:00Z" in {row["bucket_end_utc"] for row in output}

    for bad, reason in (
        ({**rows[1], "replay_mode": "mystery"}, "unknown replay mode"),
        (
            {**rows[1], "bucket_start_utc": "2026-09-14T21:10:00Z", "bucket_end_utc": "2026-09-14T21:15:00Z"},
            "request window",
        ),
        ({**rows[1], "bucket_start_utc": "2026-09-15T21:20:00Z"}, "five minutes"),
        ({**rows[1], "bucket_end_utc": "2026-09-15T21:15:00Z"}, "five minutes"),
        ({**rows[1], "bucket_start_utc": "2026-09-15T21:15:01Z", "bucket_end_utc": "2026-09-15T21:20:01Z"}, "aligned"),
        ({**rows[1], "bucket_start_utc": "not-a-timestamp"}, "invalid bucket timestamp"),
        ({**rows[1], "bucket_start_utc": "999999999999999999999999999999"}, "invalid bucket timestamp"),
    ):
        bad_session = _session_returning([
            FakeResponse(200, site, {}), FakeResponse(200, json.dumps(bad) + "\n", {})
        ])
        with pytest.raises(IngestError, match=reason):
            list(_client(bad_session).query_feature_route_rows(
                route.route_id, route.request_window, replay_mode="as_of_event"
            ))


def test_client_fails_when_earliest_post_incident_snapshot_has_no_registry_history():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    snapshot = build_site_reference_snapshot(
        [{"site_code_norm": "MEHOSP1", "valid_from": "2026-09-20T15:00:06Z", "valid_to": None}],
        reference_policy="earliest_available_post_incident",
        incident_start_utc=route.request_window.start,
        query_window=route.site_reference.fallback_search_window,
    )
    feature = {
        "edge_key_material": "logical-1",
        "bucket_start_utc": "2026-09-15T21:15:00Z",
        "bucket_end_utc": "2026-09-15T21:20:00Z",
        "tick_end_utc": "2026-09-15T21:20:00Z",
        "replay_mode": "as_of_event",
    }
    session = _session_returning([FakeResponse(200, json.dumps(feature) + "\n", {})])
    with pytest.raises(ValueError, match="requires registry history"):
        list(_client(session).query_feature_route_rows(
            route.route_id, route.request_window, replay_mode="as_of_event",
            site_reference_snapshot=snapshot,
        ))
    assert session.post.call_count == 0


def test_injected_post_incident_snapshot_preserves_supplied_registry_history(monkeypatch):
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    snapshot = build_site_reference_snapshot(
        [{"site_code_norm": "MEHOSP1", "valid_from": "2026-09-20T15:00:06Z", "valid_to": None}],
        reference_policy="earliest_available_post_incident",
        incident_start_utc=route.request_window.start,
        query_window=route.site_reference.fallback_search_window,
    )
    supplied_history = [{
        "logical_id": "logical-1",
        "edge_name": "MEHOSP1-east",
        "valid_from": "2026-09-10T00:00:00Z",
        "valid_to": None,
    }]
    client = _client(_session_returning([]))
    calls = []
    monkeypatch.setattr(
        client,
        "query_feature_edge_registry_history",
        lambda *args: calls.append(args) or pytest.fail("supplied history must be preserved"),
    )
    feature = {
        "edge_key_material": "logical-1",
        "bucket_start_utc": "2026-09-15T21:15:00Z",
        "bucket_end_utc": "2026-09-15T21:20:00Z",
        "tick_end_utc": "2026-09-15T21:20:00Z",
        "replay_mode": "as_of_event",
    }
    session = _session_returning([FakeResponse(200, json.dumps(feature) + "\n", {})])
    client = _client(session)
    registry_calls = []
    monkeypatch.setattr(
        client,
        "query_feature_edge_registry_history",
        lambda *args: registry_calls.append(args) or pytest.fail("supplied history must be preserved"),
    )
    pages = list(client.query_feature_route_rows(
        route.route_id,
        route.request_window,
        replay_mode="as_of_event",
        site_reference_snapshot=snapshot,
        registry_history=supplied_history,
    ))
    assert len(pages) == 1
    assert len(pages[0][2]) == 1
    assert registry_calls == []


def test_sites_reference_206_falls_back_to_earliest_row_per_site_code_and_pins_history():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    site_reference = route.site_reference
    assert site_reference is not None
    fallback_rows = (
        '{"site_code_norm":"MEHOSP1","valid_from":"2026-09-20T15:00:06Z","valid_to":null}\n'
        '{"site_code_norm":"MEHOSP1","valid_from":"2026-09-22T00:00:00Z","valid_to":null}\n'
        '{"site_code_norm":"MECLIN1","valid_from":"2026-09-21T15:00:00Z","valid_to":null}\n'
    )
    session = _session_returning([FakeResponse(206, '{"partial":true}\n', {}), FakeResponse(200, fallback_rows, {})])
    client = _client(session)

    snapshot = client.query_feature_site_reference_snapshot(route.route_id, route.request_window)

    assert snapshot.reference_policy == "earliest_available_post_incident"
    assert snapshot.rows_by_site_code["MEHOSP1"].valid_from_utc.isoformat() == "2026-09-20T15:00:06+00:00"
    assert snapshot.rows_by_site_code["MECLIN1"].valid_from_utc.isoformat() == "2026-09-21T15:00:00+00:00"
    calls = session.post.call_args_list
    pinned_start = route.request_window.start.isoformat().replace("+00:00", "Z")
    fallback_start = site_reference.fallback_search_window.start.isoformat().replace("+00:00", "Z")
    fallback_end = site_reference.fallback_search_window.end.isoformat().replace("+00:00", "Z")
    assert calls[0].kwargs["params"]["startTime"] == pinned_start
    assert calls[1].kwargs["params"]["startTime"] == fallback_start
    assert calls[1].kwargs["params"]["endTime"] == fallback_end
    assert calls[1].kwargs["json"]["query"]["stages"][0]["input"] == [
        {"inputName": "sites", "datasetId": "41000006"}
    ]

    history_body = json.dumps({
        "logical_id": "synthetic-edge",
        "edge_name": "MEHOSP1-edge",
        "valid_from": "2026-09-14T20:00:00Z",
        "valid_to": None,
    }) + "\n"
    history_session = _session_returning([FakeResponse(200, history_body, {})])
    history_client = _client(history_session)
    history = history_client.query_feature_edge_registry_history(route.route_id, route.request_window, snapshot)

    assert len(history) == 1
    history_call = history_session.post.call_args
    assert history_call.kwargs["json"]["query"]["stages"][0]["input"] == [
        {"inputName": "reg_history", "datasetId": "41000002"}
    ]
    assert history_call.kwargs["params"]["endTime"] == "2026-09-21T15:00:01Z"


def test_sites_reference_fails_closed_when_fallback_history_is_partial():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    session = _session_returning([
        FakeResponse(206, '{"partial":true}\n', {}),
        FakeResponse(206, '{"partial":true}\n', {}),
    ])
    client = _client(session)

    with pytest.raises(IngestError, match="no complete post-incident Sites history") as error:
        client.query_feature_site_reference_snapshot(route.route_id, route.request_window)

    assert error.value.error_class is ErrorClass.partial
    assert session.post.call_count == 2


def test_as_of_sites_snapshot_does_not_request_post_incident_registry_history():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    site_row = '{"site_code_norm":"MEHOSP1","valid_from":"2026-09-10T15:00:06Z","valid_to":"2026-09-21T00:00:00Z"}\n'
    feature_row = {
        "edge_key_material": "logical-1",
        "site_code": None,
        "state_prefix": "UNK",
        "bucket_start_utc": "2026-09-15T21:15:00Z",
        "bucket_end_utc": "2026-09-15T21:20:00Z",
        "tick_end_utc": "2026-09-15T21:20:00Z",
        "replay_mode": "as_of_event",
        "edge_site_candidate1": "MEHOSP1",
        "edge_site_candidate2": "",
        "edge_scout_site_match": None,
        "edge_scout_site_valid_from": None,
        "edge_raw_site_code": "EXAMPLE_ORG",
        "edge_registry_name": "MEHOSP1-east",
        "edge_valid_from": "2026-09-10T00:00:00Z",
        "edge_valid_to": None,
    }
    session = _session_returning([
        FakeResponse(200, site_row, {}),
        FakeResponse(200, json.dumps(feature_row) + "\n", {}),
    ])

    pages = list(_client(session).query_feature_route_rows(
        route.route_id, route.request_window, replay_mode="as_of_event"
    ))

    assert len(pages) == 1
    result = json.loads(pages[0][2][0])
    assert result["site_code"] == "MEHOSP1"
    assert result["reference_policy"] == "as_of"
    assert session.post.call_count == 2


@pytest.mark.parametrize("feature_name,source_row", [
    ("sdwan_link_5m", {
        "edge_key_material": "logical-1", "link_key_material": "logical-1|WAN", "link_name_material": "WAN",
        "site_code": None, "state_prefix": "UNK", "edge_site_candidate1": "MEHOSP1",
        "edge_site_candidate2": "", "edge_scout_site_match": None, "edge_scout_site_valid_from": None,
        "edge_raw_site_code": "EXAMPLE_ORG", "edge_registry_name": "MEHOSP1-east",
        "edge_valid_from": "2026-09-10T00:00:00Z", "edge_valid_to": None,
    }),
    ("sdwan_path_5m", {
        "edge_key_material": "logical-1", "path_key_material": "logical-1|peer",
        "path_peer_material": "peer", "site_code": None, "state_prefix": "UNK",
        "edge_site_candidate1": "MEHOSP1", "edge_site_candidate2": "", "edge_scout_site_match": None,
        "edge_scout_site_valid_from": None, "edge_raw_site_code": "EXAMPLE_ORG",
        "edge_registry_name": "MEHOSP1-east", "edge_valid_from": "2026-09-10T00:00:00Z", "edge_valid_to": None,
    }),
])
def test_link_and_path_feature_rows_apply_shared_d7_site_resolution(feature_name, source_row):
    manifest = load_feature_manifest()
    route = manifest.route(feature_name)
    reference_row = '{"site_code_norm":"MEHOSP1","valid_from":"2026-09-20T15:00:06Z","valid_to":null}\n'
    history_row = json.dumps({
        "logical_id": "logical-1", "edge_name": "MEHOSP1-east",
        "valid_from": "2026-09-10T00:00:00Z", "valid_to": None,
    }) + "\n"
    source_row.update({"bucket_start_utc":"2026-09-15T21:15:00Z", "bucket_end_utc":"2026-09-15T21:20:00Z",
                       "tick_end_utc":"2026-09-15T21:20:00Z", "replay_mode":"as_of_event", "arrival_cutoff_utc":None,
                       "link_up":True, "link_silent":False, "n_link_success_polls":1})
    source_row.setdefault("rx_latency_value_present",False)
    responses = [
        FakeResponse(206, '{"partial":true}\n', {}),
        FakeResponse(200, reference_row, {}),
        FakeResponse(200, history_row, {}),
        FakeResponse(200, json.dumps(source_row) + "\n", {}),
    ]
    session = _session_returning(responses)
    pages = list(_client(session).query_feature_route_rows(route.route_id, route.request_window))

    output = json.loads(pages[0][2][0])
    assert output["site_code"] == "MEHOSP1"
    assert output["reference_policy"] == "earliest_available_post_incident"
    assert output["reference_as_of_utc"] == "2026-09-20T15:00:06.000000Z"
    main_stage = session.post.call_args_list[3].kwargs["json"]["query"]["stages"][0]
    assert {item["datasetId"] for item in main_stage["input"]} == {"41000001", "41000002", "41000018"}


def test_feature_route_rows_apply_per_site_resolution_before_allowlisting():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    reference_row = '{"site_code_norm":"MEHOSP1","valid_from":"2026-09-20T15:00:06Z","valid_to":null}\n'
    history_row = json.dumps({
        "logical_id": "logical-1",
        "edge_name": "MEHOSP1-east",
        "valid_from": "2026-09-10T00:00:00Z",
        "valid_to": None,
    }) + "\n"
    feature_row = {
        "edge_key_material": "logical-1",
        "site_code": None,
        "state_prefix": "UNK",
        "bucket_start_utc": "2026-09-15T21:15:00Z",
        "bucket_end_utc": "2026-09-15T21:20:00Z",
        "tick_end_utc": "2026-09-15T21:20:00Z",
        "replay_mode": "as_of_event",
        "edge_site_candidate1": "MEHOSP1",
        "edge_site_candidate2": "",
        "edge_scout_site_match": None,
        "edge_scout_site_valid_from": None,
        "edge_raw_site_code": "EXAMPLE_ORG",
        "edge_registry_name": "MEHOSP1-east",
        "edge_valid_from": "2026-09-10T00:00:00Z",
        "edge_valid_to": None,
    }
    responses = [
        FakeResponse(206, '{"partial":true}\n', {}),
        FakeResponse(200, reference_row, {}),
        FakeResponse(200, history_row, {}),
        FakeResponse(200, json.dumps(feature_row) + "\n", {}),
    ]
    session = _session_returning(responses)
    client = _client(session)

    pages = list(client.query_feature_route_rows(route.route_id, route.request_window, replay_mode="as_of_event"))

    assert len(pages) == 1
    output_rows = [json.loads(line) for line in pages[0][2]]
    assert output_rows[0]["edge_id"] == "logical-1"
    assert output_rows[0]["site_code"] == "MEHOSP1"
    assert output_rows[0]["state_prefix"] == "ME"
    assert output_rows[0]["reference_as_of_utc"] == "2026-09-20T15:00:06.000000Z"
    assert output_rows[0]["reference_policy"] == "earliest_available_post_incident"
    main_stage = session.post.call_args_list[3].kwargs["json"]["query"]["stages"][0]
    assert {item["datasetId"] for item in main_stage["input"]} == {"41000001", "41000002", "41000018"}


def test_feature_route_query_rejects_wrong_window_and_unknown_route_before_request():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    sess = _session_returning([])
    client = _client(sess)
    wrong_window = Window(route.request_window.start + timedelta(minutes=5), route.request_window.end)

    with pytest.raises(ValueError, match="pinned request window"):
        list(client.query_feature_route(route.route_id, wrong_window))
    with pytest.raises(ValueError, match="unknown pinned feature route"):
        list(client.query_feature_route("arbitrary", route.request_window))
    assert sess.post.call_count == 0


def test_feature_route_query_rejects_tampered_opal_digest_before_request(monkeypatch):
    import observe_ingest.feature_manifest as feature_manifest_module

    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    tampered_route = replace(route, opal_text=route.opal_text + "\nfilter true")
    tampered_manifest = replace(
        manifest,
        routes=tuple(tampered_route if item.route_id == route.route_id else item for item in manifest.routes),
    )
    monkeypatch.setattr(feature_manifest_module, "load_feature_manifest", lambda *args: tampered_manifest)
    sess = _session_returning([])
    client = _client(sess)

    with pytest.raises(ValueError, match="pinned OPAL SHA-256"):
        list(client.query_feature_route(route.route_id, route.request_window))
    assert sess.post.call_count == 0


def test_feature_route_query_rejects_unbound_input_alias_before_request(monkeypatch):
    import observe_ingest.feature_manifest as feature_manifest_module

    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    bad_source = replace(route.source_inputs[0], input_name="unbound_input")
    bad_route = replace(route, source_inputs=(bad_source, *route.source_inputs[1:]))
    bad_manifest = replace(
        manifest,
        routes=tuple(bad_route if item.route_id == route.route_id else item for item in manifest.routes),
    )
    monkeypatch.setattr(feature_manifest_module, "load_feature_manifest", lambda *args: bad_manifest)
    sess = _session_returning([])
    client = _client(sess)

    with pytest.raises(ValueError, match="input binding.*pinned OPAL"):
        list(client.query_feature_route(route.route_id, route.request_window))
    assert sess.post.call_count == 0


def test_per_source_feature_route_requires_a_pinned_source_dataset():
    manifest = load_feature_manifest()
    route = manifest.route("controlup_test_5m")
    sess = _session_returning([FakeResponse(200, '{"a":1}\n', {})])
    client = _client(sess)

    with pytest.raises(ValueError, match="per-source route requires"):
        list(client.query_feature_route(route.route_id, route.request_window))
    with pytest.raises(ValueError, match="not part of the pinned route"):
        list(client.query_feature_route(route.route_id, route.request_window, source_dataset_id="99999"))
    assert sess.post.call_count == 0

    list(client.query_feature_route(route.route_id, route.request_window, source_dataset_id="41000020"))
    assert sess.post.call_count == 1
    assert sess.post.call_args.kwargs["json"]["query"]["stages"][0]["input"] == [
        {"inputName": "src", "datasetId": "41000020"},
        {"inputName": "hive", "datasetId": "41000019"},
        {"inputName": "scout_site", "datasetId": "41000018"},
    ]


def test_row_limit_at_split_depth_zero_raises_pagination():
    body = '{"a":1}\n{"a":2}\n'
    sess = _session_returning([FakeResponse(200, body, {})])
    c = _client(sess, row_count=2, max_window_split_depth=0)
    with pytest.raises(IngestError) as ei:
        list(c.query_dataset(dataset_id="1", window=_w()))
    assert ei.value.error_class is ErrorClass.pagination


def test_under_row_limit_does_not_raise():
    body = '{"a":1}\n{"a":2}\n'
    sess = _session_returning([FakeResponse(200, body, {})])
    c = _client(sess, row_count=3)
    pages = list(c.query_dataset(dataset_id="1", window=_w()))
    assert pages[0][2] == ['{"a":1}', '{"a":2}']


def test_empty_window_yields_zero_rows_without_error():
    sess = _session_returning([FakeResponse(200, "", {})])
    c = _client(sess, row_count=100)
    pages = list(c.query_dataset(dataset_id="1", window=_w()))
    assert pages == [(0, None, [])]


def test_auth_header_prepends_customer_id_for_secret_only_token():
    sess = _session_returning([FakeResponse(200, "", {})])
    c = _client(sess, customer_id="000000000000", token="rawSECRET")
    list(c.query_dataset(dataset_id="1", window=_w()))
    hdrs = sess.post.call_args.kwargs["headers"]
    assert hdrs["Authorization"] == "Bearer 000000000000 rawSECRET"


def test_auth_header_uses_full_credential_verbatim_when_token_has_prefix():
    sess = _session_returning([FakeResponse(200, "", {})])
    c = _client(sess, customer_id="000000000000", token="000000000000 rawSECRET")
    list(c.query_dataset(dataset_id="1", window=_w()))
    hdrs = sess.post.call_args.kwargs["headers"]
    assert hdrs["Authorization"] == "Bearer 000000000000 rawSECRET"


def test_401_raises_auth_error():
    sess = _session_returning([FakeResponse(401, "", {})])
    c = _client(sess)
    with pytest.raises(IngestError) as ei:
        list(c.query_dataset(dataset_id="1", window=_w()))
    assert ei.value.error_class is ErrorClass.auth


def test_403_raises_auth_error():
    sess = _session_returning([FakeResponse(403, "", {})])
    c = _client(sess)
    with pytest.raises(IngestError) as ei:
        list(c.query_dataset(dataset_id="1", window=_w()))
    assert ei.value.error_class is ErrorClass.auth


def test_429_honors_retry_after_integer_then_succeeds():
    sleeps = []
    sess = _session_returning(
        [
            FakeResponse(429, "", {"Retry-After": "2"}),
            FakeResponse(200, '{"a":1}\n', {}),
        ]
    )
    c = _client(sess, sleep=sleeps.append)
    pages = list(c.query_dataset(dataset_id="1", window=_w()))
    assert len(pages) == 1
    assert 2 in sleeps


def test_429_retry_after_http_date_parsed():
    sleeps = []
    retry_after = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=5), usegmt=True)
    sess = _session_returning(
        [
            FakeResponse(429, "", {"Retry-After": retry_after}),
            FakeResponse(200, '{"a":1}\n', {}),
        ]
    )
    c = _client(sess, sleep=sleeps.append)
    list(c.query_dataset(dataset_id="1", window=_w()))
    assert sleeps and 0 <= sleeps[0] <= 5


def test_429_retry_after_garbage_falls_back_to_default():
    sleeps = []
    sess = _session_returning(
        [
            FakeResponse(429, "", {"Retry-After": "garbage"}),
            FakeResponse(200, '{"a":1}\n', {}),
        ]
    )
    c = _client(sess, sleep=sleeps.append, default_backoff_seconds=3)
    list(c.query_dataset(dataset_id="1", window=_w()))
    assert sleeps[0] == 3


def test_429_persistent_raises_rate_limit_after_max_retries():
    sess = _session_returning([FakeResponse(429, "", {"Retry-After": "0"})] * 10)
    c = _client(sess, max_retries=5)
    with pytest.raises(IngestError) as ei:
        list(c.query_dataset(dataset_id="1", window=_w()))
    assert ei.value.error_class is ErrorClass.rate_limit


def test_429_with_unbounded_retry_after_fails_without_sleeping():
    sleeps = []
    sess = _session_returning([FakeResponse(429, "", {"Retry-After": "3600"})])
    c = _client(sess, sleep=sleeps.append)
    with pytest.raises(IngestError) as ei:
        list(c.query_dataset(dataset_id="1", window=_w()))
    assert ei.value.error_class is ErrorClass.rate_limit
    assert sleeps == []


def test_5xx_transient_retries_then_succeeds():
    sleeps = []
    sess = _session_returning(
        [
            FakeResponse(503, "", {}),
            FakeResponse(502, "", {}),
            FakeResponse(200, '{"a":1}\n', {}),
        ]
    )
    c = _client(sess, sleep=sleeps.append)
    pages = list(c.query_dataset(dataset_id="1", window=_w()))
    assert len(pages) == 1
    assert len(sleeps) == 2


def test_5xx_exhausted_raises_other():
    sess = _session_returning([FakeResponse(503, "", {})] * 10)
    c = _client(sess, max_retries=5)
    with pytest.raises(IngestError) as ei:
        list(c.query_dataset(dataset_id="1", window=_w()))
    assert ei.value.error_class is ErrorClass.other


def test_read_timeout_raises_timeout_error():
    sess = _session_returning([FakeResponse(200, "", {}, raise_read_timeout=True)])
    c = _client(sess)
    with pytest.raises(IngestError) as ei:
        list(c.query_dataset(dataset_id="1", window=_w()))
    assert ei.value.error_class is ErrorClass.timeout


def test_authorization_header_is_sent_but_never_in_error_message():
    sess = _session_returning([FakeResponse(401, "", {})])
    c = _client(sess, customer_id="c", token="supersecretTOKEN12345")
    with pytest.raises(IngestError) as ei:
        list(c.query_dataset(dataset_id="1", window=_w()))
    hdrs = sess.post.call_args.kwargs.get("headers", {})
    assert "Authorization" in hdrs
    assert "supersecretTOKEN12345" in hdrs["Authorization"]
    assert "supersecretTOKEN12345" not in ei.value.message


def test_400_raises_other_non_transient():
    sess = _session_returning([FakeResponse(400, "bad request", {})])
    c = _client(sess)
    with pytest.raises(IngestError) as ei:
        list(c.query_dataset(dataset_id="1", window=_w()))
    assert ei.value.error_class is ErrorClass.other


def test_retry_after_none_falls_back_to_backoff():
    sleeps = []
    sess = _session_returning(
        [
            FakeResponse(429, "", {}),
            FakeResponse(200, '{"a":1}\n', {}),
        ]
    )
    c = _client(sess, sleep=sleeps.append, default_backoff_seconds=4)
    list(c.query_dataset(dataset_id="1", window=_w()))
    assert sleeps[0] == 4


class _RaisingSession:
    def __init__(self, exc):
        self._exc = exc

    def post(self, url, **kwargs):
        raise self._exc


def test_connect_timeout_is_classified_timeout():
    c = ObserveClient(
        session=_RaisingSession(TimeoutError("connect")),
        sleep=lambda s: None,
        base_url="https://acme.observeinc.com",
        customer_id="c",
        token="t",
    )
    with pytest.raises(IngestError) as ei:
        list(c.query_dataset(dataset_id="1", window=_w()))
    assert ei.value.error_class is ErrorClass.timeout


def test_transport_error_is_classified_other():
    c = ObserveClient(
        session=_RaisingSession(OSError("conn reset")),
        sleep=lambda s: None,
        base_url="https://acme.observeinc.com",
        customer_id="c",
        token="t",
    )
    with pytest.raises(IngestError) as ei:
        list(c.query_dataset(dataset_id="1", window=_w()))
    assert ei.value.error_class is ErrorClass.other


def test_validate_tenant_url_accepts_https_observe_host():
    assert validate_tenant_url("https://000000000000.observeinc.com") == "https://000000000000.observeinc.com"


def test_validate_tenant_url_rejects_non_https():
    with pytest.raises(ValueError):
        validate_tenant_url("http://000000000000.observeinc.com")


def test_validate_tenant_url_rejects_foreign_host():
    with pytest.raises(ValueError):
        validate_tenant_url("https://evil.example.com")


def test_validate_tenant_url_rejects_path_or_query():
    with pytest.raises(ValueError):
        validate_tenant_url("https://000000000000.observeinc.com/v1/meta/export/query")


def test_client_row_cap_split_depth_has_a_hard_upper_bound():
    with pytest.raises(ValueError, match="max_window_split_depth"):
        _client(MagicMock(), max_window_split_depth=9)


@pytest.mark.parametrize(
    ("name", "value"),
    [("max_retries", 6), ("connect_timeout", 181), ("read_timeout", 180.5), ("read_timeout", float("inf"))],
)
def test_client_bounds_retry_and_request_timeout_configuration(name, value):
    with pytest.raises(ValueError):
        _client(MagicMock(), **{name: value})


def test_client_accepts_and_sends_the_maximum_read_timeout():
    sess = _session_returning([FakeResponse(200, "", {})])
    list(_client(sess, read_timeout=180.0).query_feature_route(
        "sdwan_edge_heartbeat_5m", load_feature_manifest().route("sdwan_edge_heartbeat_5m").request_window,
    ))
    assert sess.post.call_args.kwargs["timeout"] == (5.0, 180.0)


def test_client_rejects_non_export_endpoint():
    with pytest.raises(ValueError, match="read-only export endpoint"):
        _client(MagicMock(), path="/v1/ingest")


def test_client_construction_rejects_foreign_base_url():
    with pytest.raises(ValueError):
        ObserveClient(
            session=MagicMock(), sleep=lambda s: None, base_url="https://evil.example.com", customer_id="c", token="t"
        )


@pytest.mark.parametrize("invalid_line", ["not-json", "[]", "null", "3"])
@pytest.mark.parametrize("max_rows", [1, 2])
def test_capped_probe_validates_every_ndjson_line(invalid_line, max_rows):
    body = "\n".join(['{"valid":true}'] * (max_rows - 1) + [invalid_line])
    sess = _session_returning([FakeResponse(200, body)])
    with pytest.raises(IngestError) as error:
        _client(sess).probe_dataset("1", _w(), max_rows=max_rows)
    assert error.value.error_class is ErrorClass.partial


@pytest.mark.parametrize("seconds", [1.0, 1.5, 1.999999])
def test_capped_window_cannot_request_children_below_minimum(seconds):
    window = Window(_w().start, _w().start + timedelta(seconds=seconds))
    sess = _session_returning([FakeResponse(200, '{"a":1}\n')])
    with pytest.raises(IngestError) as error:
        list(_client(sess, row_count=1).query_dataset("1", window))
    assert error.value.error_class is ErrorClass.pagination
    assert sess.post.call_count == 1


@pytest.mark.parametrize("seconds,minimum", [(2.0, 1.0), (5.0, 2.5), (0.000002, 0.000001)])
def test_window_can_split_when_both_children_meet_minimum(seconds, minimum):
    window = Window(_w().start, _w().start + timedelta(seconds=seconds))
    children = _client(_session_returning([]), minimum_split_window_seconds=minimum)._split_window(window)
    assert children is not None
    left, right = children
    assert left.start == window.start
    assert left.end == right.start
    assert right.end == window.end
    assert (left.end - left.start).total_seconds() >= minimum
    assert (right.end - right.start).total_seconds() >= minimum


def test_query_dataset_rejects_opal_transform_before_request():
    sess = _session_returning([FakeResponse(200, "", {})])
    c = _client(sess)
    with pytest.raises(ValueError, match="one filter"):
        list(c.query_dataset("41000001", _w(), opal="filter true\nmake_col x:1"))
    sess.post.assert_not_called()


def test_metric_catalog_uses_fixed_aggregate_after_a_validated_filter():
    sess = _session_returning([FakeResponse(200, '{"metric":"z"}\n{"metric":"a"}\n{"metric":"z"}\n', {})])
    c = _client(sess)
    metrics = c.query_metric_names("41000001", _w(), 'filter starts_with(string(labels.edge_name), "MEHOSP1")')
    assert metrics == ["a", "z"]
    body = sess.post.call_args.kwargs["json"]
    assert body["query"]["stages"][0]["pipeline"] == (
        'filter starts_with(string(labels.edge_name), "MEHOSP1")\nstatsby group_by(metric)'
    )
    assert body["query"]["outputStage"] == "main"


def test_metric_catalog_rejects_a_transform_in_the_scope_filter():
    sess = _session_returning([FakeResponse(200, '{"metric":"a"}\n', {})])
    c = _client(sess)
    with pytest.raises(ValueError):
        c.query_metric_names("41000001", _w(), "statsby group_by(metric)")
    sess.post.assert_not_called()


def test_authorization_header_uses_customer_id_and_secret_format():
    sess = _session_returning([])
    client = _client(sess, customer_id="000000000000", token="token-secret")
    assert client._headers()["Authorization"] == "Bearer 000000000000 token-secret"


@pytest.mark.parametrize("row_count", [True, False, 0, -1, 1.0, 1.5, "10", None])
def test_row_count_rejects_non_integer_values_before_request(row_count):
    session = _session_returning([])
    with pytest.raises(ValueError, match="row_count must be a positive integer"):
        _client(session, row_count=row_count)
    session.post.assert_not_called()


@pytest.mark.parametrize("row_count", [1, 100000])
def test_row_count_accepts_positive_integers(row_count):
    session = _session_returning([FakeResponse()])
    client = _client(session, row_count=row_count)
    assert list(client.query_dataset("41000001", _w())) == [(0, None, [])]
    assert session.post.call_args.kwargs["json"]["rowCount"] == str(row_count)


def test_approved_aggregate_executes_once_and_never_splits():
    from observe_ingest.scope import predicate_hash
    from observe_ingest.types import Manifest

    opal = "statsby tests:count()"
    manifest = Manifest(
        version="test",
        route_id="baseline_7d",
        scope_kind="approved_reference_aggregate",
        approved_filter=opal,
        approved_opal_sha256=predicate_hash(opal),
    )
    sess = _session_returning([FakeResponse(200, '{"tests":1}\n', {})])
    client = _client(sess, row_count=1)
    with pytest.raises(IngestError) as error:
        list(client.query_dataset("41000020", _w(), opal, manifest=manifest))
    assert error.value.error_class is ErrorClass.pagination
    assert sess.post.call_count == 1


def test_approved_projection_requires_manifest_and_keeps_pinned_pipeline():
    from observe_ingest.types import Manifest

    opal = "pick_col test_time, status"
    sess = _session_returning([FakeResponse(200, '{"test_time":"x","status":"success"}\n', {})])
    client = _client(sess)
    with pytest.raises(ValueError):
        list(client.query_dataset("41000020", _w(), opal))
    manifest = Manifest(
        version="test",
        route_id="41000020",
        scope_kind="approved_projection",
        approved_filter=opal,
        approved_fields=("test_time", "status"),
    )
    assert len(list(client.query_dataset("41000020", _w(), opal, manifest=manifest))) == 1
    assert sess.post.call_args.kwargs["json"]["query"]["stages"][0]["pipeline"] == opal



def test_bau_day_feature_rows_keep_mixed_modes_for_loader_trim_and_stay_inside_the_request():
    manifest = load_feature_manifest("qoe-bau-7d-features-v1", bau_day=1)
    route = manifest.route("sdwan_edge_heartbeat_5m")
    assert route.replay_modes == ("as_of_event",)
    base = {"edge_key_material": "edge-a", "n_success_polls": 1}
    rows = [
        {**base, "bucket_start_utc": "2026-09-07T21:10:00Z", "bucket_end_utc": "2026-09-07T21:15:00Z",
         "tick_end_utc": "2026-09-07T21:15:00Z", "replay_mode": "as_of_event"},
        {**base, "bucket_start_utc": "2026-09-08T21:10:00Z", "bucket_end_utc": "2026-09-08T21:15:00Z",
         "tick_end_utc": "2026-09-08T21:15:00Z", "replay_mode": "as_of_event"},
        {**base, "bucket_start_utc": "2026-09-08T21:10:00Z", "bucket_end_utc": "2026-09-08T21:15:00Z",
         "tick_end_utc": "2026-09-08T21:15:00Z", "replay_mode": "as_known",
         "arrival_cutoff_utc": "2026-09-08T21:15:00Z"},
    ]
    site = '{"site_code_norm":"MEHOSP1","valid_from":"2026-09-01T00:00:00Z","valid_to":null}\n'
    response = "".join(json.dumps(row) + "\n" for row in rows)
    session = _session_returning([FakeResponse(200, site, {}), FakeResponse(200, response, {})])
    pages = list(_client(session).query_feature_route_rows(
        route.route_id, route.request_window, replay_mode="as_of_event",
        feature_manifest_version="qoe-bau-7d-features-v1", bau_day=1,
    ))
    output = [json.loads(line) for _, _, page in pages for line in page]
    assert [row["replay_mode"] for row in output] == ["as_of_event", "as_of_event", "as_known"]
    windows = [(call.kwargs["params"]["startTime"], call.kwargs["params"]["endTime"])
               for call in session.post.call_args_list]
    assert windows == [("2026-09-07T21:10:00Z", "2026-09-09T21:10:00Z")] * 2

    day_two_row = {**rows[1], "bucket_start_utc": "2026-09-09T21:10:00Z", "bucket_end_utc": "2026-09-09T21:15:00Z"}
    unknown_mode = {**rows[1], "replay_mode": "mystery"}
    for bad, reason in ((day_two_row, "request window"), (unknown_mode, "unknown replay mode")):
        bad_session = _session_returning([FakeResponse(200, site, {}), FakeResponse(200, json.dumps(bad) + "\n", {})])
        with pytest.raises(IngestError, match=reason):
            list(_client(bad_session).query_feature_route_rows(
                route.route_id, route.request_window, replay_mode="as_of_event",
                feature_manifest_version="qoe-bau-7d-features-v1", bau_day=1,
            ))


def test_source_request_start_callback_persists_the_captured_transport_time_after_post():
    events = []
    session = _session_returning([FakeResponse(200, '{"a":1}\n', {})])

    def post(*args, **kwargs):
        events.append(("post", datetime.now(timezone.utc)))
        return FakeResponse(200, '{"a":1}\n', {})

    session.post.side_effect = post
    client = _client(session)
    client.set_request_started_callback(lambda started_at: events.append(("source_request_started", started_at)))
    list(client.query_dataset("41000001", _w()))
    assert [event[0] for event in events] == ["post", "source_request_started"]
    assert events[1][1] <= events[0][1]
    assert events[0][1] - events[1][1] < timedelta(seconds=1)


def test_transport_failure_persists_captured_attempt_start_without_masking_or_retrying():
    events = []
    session = _session_returning([])

    def fail_post(*args, **kwargs):
        events.append(("post", datetime.now(timezone.utc)))
        raise TimeoutError("source transport timeout")

    def fail_marker(started_at):
        events.append(("source_start_marker", started_at))
        raise RuntimeError("marker write failed")

    session.post.side_effect = fail_post
    client = _client(session)
    client.set_request_started_callback(fail_marker)
    with pytest.raises(IngestError, match="request timeout: source transport timeout"):
        list(client.query_dataset("41000001", _w()))
    assert [event[0] for event in events] == ["post", "source_start_marker"]
    assert events[1][1] <= events[0][1]
    assert session.post.call_count == 1


def test_source_request_callback_failure_does_not_retry_or_return_response():
    closed = []
    session = _session_returning([FakeResponse(200, '{"a":1}\n', {})])
    response = FakeResponse(200, '{"a":1}\n', {})
    response.close = lambda: closed.append(True)
    session.post.side_effect = lambda *args, **kwargs: response
    client = _client(session)
    client.set_request_started_callback(lambda started_at: (_ for _ in ()).throw(RuntimeError("marker write failed")))
    with pytest.raises(RuntimeError, match="marker write failed"):
        list(client.query_dataset("41000001", _w()))
    assert session.post.call_count == 1
    assert closed == [True]


def test_catalog_probes_do_not_count_as_window_acquisition_start():
    events = []
    session = _session_returning([
        FakeResponse(200, '{"path_id":"path-one","source_count":"1"}\n', {}),
        FakeResponse(200, '{"source_count":"1"}\n', {}),
        FakeResponse(200, '{"a":1}\n', {}),
    ])
    client = _client(session)
    client.set_request_started_callback(lambda started_at: events.append(started_at))
    assert client.query_live_threshold_catalog(_w()) == ([{"path_id": "path-one", "source_count": "1"}], 1)
    assert not events
    list(client.query_dataset("41000013", _w()))
    assert len(events) == 1
    assert isinstance(events[0], datetime)
