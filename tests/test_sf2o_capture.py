import gzip
import hashlib
import json
from dataclasses import replace
from datetime import datetime, timezone

import pytest

import observe_publish.capture as capture_module
from observe_publish.capture import (
    CaptureError,
    CaptureIdentity,
    CaptureLimitError,
    CaptureLimits,
    CaptureRequest,
    DuplicateLogicalKeyError,
    RouteInput,
    RouteReceipt,
    SourceConflictError,
    capture_publication,
)
from observe_publish.contracts import ROUTES, build_event, canonical_json_bytes

TICK = datetime(2026, 11, 23, 12, 5, tzinfo=timezone.utc)
RUN_KEY = "run-s2-1"
CONTEXT_HASH = "a" * 64


def capture_identity(**changes):
    fields = {
        "publication_id": "publication-1",
        "source_capture_id": "capture-1",
        "source_snapshot_id": "snapshot-1",
        "source_revision": "revision-1",
        "run_key": RUN_KEY,
        "tick_end_utc": TICK,
        "incident_id": "INC-42",
        "definition_version": "qoe-v2.1",
        "parameter_version": "params-7",
        "input_context_hash": CONTEXT_HASH,
    }
    fields.update(changes)
    return CaptureIdentity(**fields)


def site_row(site_code="NW|é", **changes):
    row = {
        "run_key": RUN_KEY,
        "tick_end_utc": TICK,
        "site_code": site_code,
        "incident_id": "INC-42",
        "definition_version": "qoe-v2.1",
        "parameter_version": "params-7",
        "input_context_hash": CONTEXT_HASH,
        "site_score": None,
        "site_state": "UNKNOWN",
        "confidence": None,
        "measured_component_count": 0,
        "expected_component_count": 3,
        "weight_sum": None,
        "gate_cap": None,
        "band_key": "",
        "reason_code": "NO_MEASURED_COMPONENTS",
        "measured_component_set": [],
        "component_scores": {"wireless": None, "sdwan": 0.0},
        "component_states": {"wireless": "UNKNOWN", "sdwan": "UNAVAILABLE"},
        "component_reasons": {"wireless": "NO_DATA", "sdwan": "STALE"},
        "component_confidences": {"wireless": None, "sdwan": 0.0},
        "gated_component_scores": {"wireless": None, "sdwan": 0.0},
        "profile_key": "default",
        "parameter_status": "PROVISIONAL",
        "reference_version": "reference-3",
    }
    row.update(changes)
    return row


def component_row(site_code=None, **changes):
    row = {
        "run_key": RUN_KEY,
        "tick_end_utc": TICK,
        "site_code": site_code,
        "component": "WIRELESS",
        "record_grain": "SITE",
        "source_series_id": "*",
        "source_series_sub_type": "*",
        "incident_id": "INC-42",
        "definition_version": "qoe-v2.1",
        "parameter_version": "params-7",
        "input_context_hash": CONTEXT_HASH,
        "score_value": None,
        "component_state": "UNKNOWN",
        "provenance": "NO_DATA",
        "age_s": None,
        "expected_interval_s": 300,
        "max_age_s": 900,
        "confidence": None,
        "reason_code": "NO_SOURCE",
        "source_layer": "FEATURE",
        "freshness_state": "UNKNOWN",
        "freshness_basis": "TICK_END",
        "age_is_upper_bound": True,
        "parameter_status": "PROVISIONAL",
        "weight_profile": None,
        "join_method": "SITE",
        "join_confidence": 0.75,
        "attribution_scope": "SITE",
    }
    row.update(changes)
    return row


def edge_row(**changes):
    row = {
        "run_key": RUN_KEY,
        "tick_end_utc": TICK,
        "edge_id": "edge|北",
        "input_context_hash": CONTEXT_HASH,
        "incident_id": "INC-42",
        "definition_version": "qoe-v2.1",
        "parameter_version": "params-7",
        "site_code": None,
        "ha_group_id": None,
        "ha_role": "ACTIVE",
        "campus_home_id": "campus-1",
        "edge_score": None,
        "connectivity_score": 0.0,
        "connectivity_reason_code": "UNKNOWN",
        "availability_state": "UNAVAILABLE",
        "destination_count": 0,
        "active_path_count": 0,
        "standby_path_count": 0,
        "unresolved_path_count": 1,
        "link_state_match_count": 0,
        "link_state_unmatched_count": 0,
        "lowest_destination_id": None,
        "lowest_path_id": None,
        "lowest_destination_reason": None,
        "lowest_path_reason": None,
        "lowest_destination_confidence": None,
        "lowest_path_confidence": None,
        "topology_version": None,
        "topology_status": "MISSING",
        "rollup_input_hash": "b" * 64,
        "parameter_status": "PROVISIONAL",
        "confidence": None,
        "reason_code": "NO_DATA",
    }
    row.update(changes)
    return row


def path_row(**changes):
    row = {
        "run_key": RUN_KEY,
        "tick_end_utc": TICK,
        "path_id": "path|東京",
        "incident_id": "INC-42",
        "definition_version": "qoe-v2.1",
        "parameter_version": "params-7",
        "input_context_hash": CONTEXT_HASH,
        "edge_id": None,
        "path_score": None,
        "voice_score": None,
        "video_score": 0.0,
        "transactional_score": None,
        "score_coverage": "NO_DATA",
        "direction_coverage": "UNKNOWN",
        "confidence": None,
        "worst_metric": None,
        "worst_direction": None,
        "reason_code": "NO_PATH_DATA",
        "legacy_score_value": None,
        "legacy_score_status": "UNKNOWN",
        "parameter_status": "PROVISIONAL",
        "b9_edge_avg_rx_latency_ms": None,
        "b9_baseline_median_ms": None,
        "b9_latency_ratio": None,
        "b9_consecutive_ticks": None,
        "b9_status": "NOT_EVALUATED",
        "b9_triggered": None,
    }
    row.update(changes)
    return row


def default_rows():
    return {
        "site_qoe": (site_row(),),
        "component_score": (component_row(),),
        "edge_score": (edge_row(),),
        "path_score": (path_row(),),
    }


def projected_rowset_sha256(route, rows):
    events = [build_event(route, row) for row in rows]
    events.sort(key=lambda event: canonical_json_bytes(event.logical_key))
    return hashlib.sha256(b"".join(event.payload_bytes + b"\n" for event in events)).hexdigest()


def make_request(
    rows_by_route=None,
    *,
    identity=None,
    statuses=None,
    receipt_identities=None,
    route_order=None,
):
    identity = identity or capture_identity()
    rows_by_route = default_rows() if rows_by_route is None else rows_by_route
    statuses = {} if statuses is None else statuses
    receipt_identities = {} if receipt_identities is None else receipt_identities
    route_order = tuple(ROUTES) if route_order is None else route_order
    inputs = []
    for route in route_order:
        rows = tuple(rows_by_route[route])
        status = statuses.get(route, "complete" if rows else "empty_complete")
        evidence_id = f"accepted-receipt:{route}"
        receipt = RouteReceipt(
            route=route,
            identity=receipt_identities.get(route, identity),
            acceptance_evidence_id=evidence_id,
            acceptance_evidence_sha256=hashlib.sha256(evidence_id.encode("utf-8")).hexdigest(),
            projected_rowset_sha256=projected_rowset_sha256(route, rows),
            status=status,
            row_count=len(rows),
        )
        inputs.append(RouteInput(receipt=receipt, rows=rows))
    return CaptureRequest(identity=identity, route_inputs=tuple(inputs))


def make_limits(**changes):
    values = {
        "max_row_raw_bytes": 100_000,
        "max_row_gzip_bytes": 100_000,
        "max_chunk_raw_bytes": 100_000,
        "max_chunk_gzip_bytes": 100_000,
        "max_publication_raw_bytes": 1_000_000,
        "max_publication_gzip_bytes": 1_000_000,
    }
    values.update(changes)
    return CaptureLimits(**values)


def chunk_construction_routes(monkeypatch):
    built_routes = []
    original = capture_module._make_chunk

    def record(*args, **kwargs):
        built_routes.append(args[1])
        return original(*args, **kwargs)

    monkeypatch.setattr(capture_module, "_make_chunk", record)
    return built_routes


def test_four_route_capture_accepts_an_explicit_empty_receipt_and_preserves_null_scores():
    rows = default_rows()
    rows["component_score"] = ()
    request = make_request(rows, statuses={"component_score": "empty_complete"})
    publication = capture_publication(request, make_limits())

    assert tuple(route.route for route in publication.route_manifests) == tuple(ROUTES)
    assert tuple(route.raw_sha256 for route in publication.route_manifests) == tuple(
        route_input.receipt.projected_rowset_sha256 for route_input in request.route_inputs
    )
    empty = publication.route_manifests[1]
    assert empty.status == "empty_complete"
    assert empty.row_count == 0
    assert empty.chunk_ids == ()
    assert empty.raw_bytes_count == 0
    assert empty.gzip_bytes_count == 0
    assert len(publication.chunks) == 3
    site = next(chunk for chunk in publication.chunks if chunk.route == "site_qoe")
    site_payload = json.loads(site.raw_bytes[:-1])
    assert site_payload["values"]["site_score"] is None
    assert site_payload["values"]["site_state"] == "UNKNOWN"
    assert publication.row_count == 3


def test_all_empty_routes_require_and_retain_four_explicit_empty_receipts():
    request = make_request({route: () for route in ROUTES})
    publication = capture_publication(request, make_limits())
    assert publication.row_count == 0
    assert publication.chunks == ()
    assert all(route.status == "empty_complete" and route.row_count == 0 for route in publication.route_manifests)
    assert all(route.raw_bytes_count == 0 and route.gzip_bytes_count == 0 for route in publication.route_manifests)


def test_empty_capture_requires_an_explicit_aware_five_minute_tick():
    for tick in (datetime(2026, 11, 23, 12, 5), datetime(2026, 11, 23, 12, 6, tzinfo=timezone.utc)):
        identity = capture_identity(tick_end_utc=tick)
        request = make_request({route: () for route in ROUTES}, identity=identity)
        with pytest.raises(CaptureError):
            capture_publication(request, make_limits())


def test_missing_duplicate_failed_or_mismatched_receipts_reject_the_whole_capture():
    request = make_request()
    with pytest.raises(CaptureError):
        capture_publication(replace(request, route_inputs=request.route_inputs[:-1]), make_limits())
    duplicate_route = replace(
        request,
        route_inputs=request.route_inputs[:3] + (request.route_inputs[0],),
    )
    with pytest.raises(CaptureError):
        capture_publication(duplicate_route, make_limits())
    failed = replace(request.route_inputs[3].receipt, status="failed")
    failed_input = replace(request.route_inputs[3], receipt=failed)
    failed_request = replace(request, route_inputs=request.route_inputs[:3] + (failed_input,))
    with pytest.raises(CaptureError):
        capture_publication(failed_request, make_limits())
    other_identity = capture_identity(source_snapshot_id="snapshot-other")
    mismatched = replace(request.route_inputs[2].receipt, identity=other_identity)
    mismatched_input = replace(request.route_inputs[2], receipt=mismatched)
    mismatched_request = replace(
        request, route_inputs=request.route_inputs[:2] + (mismatched_input,) + request.route_inputs[3:]
    )
    with pytest.raises(CaptureError):
        capture_publication(mismatched_request, make_limits())


def test_receipt_projected_rowset_hash_must_match_the_exact_ndjson_rows():
    request = make_request()
    stale = replace(request.route_inputs[0].receipt, projected_rowset_sha256=hashlib.sha256(b"stale").hexdigest())
    stale_input = replace(request.route_inputs[0], receipt=stale)
    stale_request = replace(request, route_inputs=(stale_input,) + request.route_inputs[1:])
    with pytest.raises(CaptureError):
        capture_publication(stale_request, make_limits())


def test_receipt_counts_and_empty_status_cannot_turn_missing_rows_into_success():
    request = make_request()
    bad_count = replace(request.route_inputs[0].receipt, row_count=0)
    bad_count_input = replace(request.route_inputs[0], receipt=bad_count)
    bad_count_request = replace(request, route_inputs=(bad_count_input,) + request.route_inputs[1:])
    with pytest.raises(CaptureError):
        capture_publication(bad_count_request, make_limits())
    zero_complete = make_request({**default_rows(), "site_qoe": ()}, statuses={"site_qoe": "complete"})
    with pytest.raises(CaptureError):
        capture_publication(zero_complete, make_limits())
    nonempty_empty = make_request(statuses={"site_qoe": "empty_complete"})
    with pytest.raises(CaptureError):
        capture_publication(nonempty_empty, make_limits())


def test_every_row_matches_the_accepted_run_tick_and_context():
    rows = default_rows()
    rows["path_score"] = (path_row(run_key="other-run"),)
    with pytest.raises(CaptureError):
        capture_publication(make_request(rows), make_limits())
    rows = default_rows()
    rows["edge_score"] = (edge_row(input_context_hash="b" * 64),)
    with pytest.raises(CaptureError):
        capture_publication(make_request(rows), make_limits())


def test_duplicate_logical_key_is_rejected_even_for_identical_payloads():
    rows = default_rows()
    first = component_row(site_code=None)
    rows["component_score"] = (first, dict(first))
    with pytest.raises(DuplicateLogicalKeyError):
        capture_publication(make_request(rows), make_limits())


def test_changed_payload_with_the_same_physical_key_is_a_source_conflict():
    rows = default_rows()
    first = component_row(site_code=None, score_value=0.25)
    changed = dict(first, score_value=0.75)
    assert build_event("component_score", first).event_id != build_event("component_score", changed).event_id
    with pytest.raises(SourceConflictError):
        capture_publication(make_request({**rows, "component_score": (first, changed)}), make_limits())


def test_null_and_empty_component_site_keys_are_distinct_source_rows():
    rows = default_rows()
    rows["component_score"] = (component_row(site_code=None), component_row(site_code=""))
    publication = capture_publication(make_request(rows), make_limits())
    component_chunk = next(chunk for chunk in publication.chunks if chunk.route == "component_score")
    assert len(component_chunk.event_ids) == 2
    assert len(set(component_chunk.event_ids)) == 2
    assert component_chunk.raw_bytes.count(b'"type":"sql_null"') == 1
    assert component_chunk.raw_bytes.count(b'"value":""') == 1


def test_unicode_uses_utf8_sizes_and_each_ndjson_record_includes_its_newline():
    rows = default_rows()
    rows["site_qoe"] = (site_row(site_code="é界"),)
    publication = capture_publication(make_request(rows), make_limits())
    chunk = next(chunk for chunk in publication.chunks if chunk.route == "site_qoe")
    event = build_event("site_qoe", rows["site_qoe"][0])
    text_size = len(event.payload_bytes.decode("utf-8")) + 1
    wire_size = len(event.payload_bytes) + 1
    assert chunk.row_raw_bytes == (wire_size,)
    assert wire_size > text_size
    assert chunk.raw_bytes == event.payload_bytes + b"\n"
    assert gzip.decompress(chunk.gzip_bytes) == chunk.raw_bytes


def test_rows_routes_gzip_and_chunk_ids_are_deterministic_under_input_reordering():
    rows = default_rows()
    rows["site_qoe"] = (site_row(site_code="site-b"), site_row(site_code="site-a"))
    first = capture_publication(make_request(rows), make_limits())
    reordered = {route: tuple(reversed(rows[route])) for route in rows}
    second_request = make_request(reordered, route_order=tuple(reversed(tuple(ROUTES))))
    second = capture_publication(second_request, make_limits())
    assert first.manifest_bytes == second.manifest_bytes
    assert first.manifest_sha256 == second.manifest_sha256
    assert [(chunk.chunk_id, chunk.raw_bytes, chunk.gzip_bytes) for chunk in first.chunks] == [
        (chunk.chunk_id, chunk.raw_bytes, chunk.gzip_bytes) for chunk in second.chunks
    ]
    for chunk in first.chunks:
        assert len(chunk.raw_bytes) == chunk.raw_bytes_count
        assert len(chunk.gzip_bytes) == chunk.gzip_bytes_count
        assert hashlib.sha256(chunk.raw_bytes).hexdigest() == chunk.raw_sha256
        assert hashlib.sha256(chunk.gzip_bytes).hexdigest() == chunk.gzip_sha256
        assert gzip.decompress(chunk.gzip_bytes) == chunk.raw_bytes


def test_chunk_raw_bound_splits_only_between_complete_rows():
    rows = default_rows()
    rows["site_qoe"] = (site_row(site_code="AA"), site_row(site_code="BB"))
    site_wire_sizes = [len(build_event("site_qoe", row).payload_bytes) + 1 for row in rows["site_qoe"]]
    other_sizes = [len(build_event(route, rows[route][0]).payload_bytes) + 1 for route in ROUTES if route != "site_qoe"]
    cap = max(max(site_wire_sizes), max(other_sizes))
    assert cap < sum(site_wire_sizes)
    publication = capture_publication(
        make_request(rows),
        make_limits(max_chunk_raw_bytes=cap),
    )
    site_chunks = [chunk for chunk in publication.chunks if chunk.route == "site_qoe"]
    assert len(site_chunks) == 2
    assert all(chunk.raw_bytes_count <= cap for chunk in site_chunks)
    assert all(chunk.event_ids for chunk in site_chunks)


def test_chunk_gzip_cap_splits_between_records():
    rows = default_rows()
    scores_a = {f"metric-{index:03d}-north": index / 10 for index in range(60)}
    scores_b = {f"metric-{index:03d}-south": index / 10 for index in range(60)}
    rows["site_qoe"] = (
        site_row(site_code="site-north", component_scores=scores_a),
        site_row(site_code="site-south", component_scores=scores_b),
    )
    wire_rows = [
        build_event(route, row).payload_bytes + b"\n" for route, route_rows in rows.items() for row in route_rows
    ]
    single_gzip_sizes = [len(gzip.compress(wire, compresslevel=6, mtime=0)) for wire in wire_rows]
    site_wire = b"".join(build_event("site_qoe", row).payload_bytes + b"\n" for row in rows["site_qoe"])
    cap = max(single_gzip_sizes)
    assert len(gzip.compress(site_wire, compresslevel=6, mtime=0)) > cap
    publication = capture_publication(
        make_request(rows),
        make_limits(max_chunk_gzip_bytes=cap),
    )
    site_chunks = [chunk for chunk in publication.chunks if chunk.route == "site_qoe"]
    assert len(site_chunks) == 2
    assert all(chunk.gzip_bytes_count <= cap and len(chunk.event_ids) == 1 for chunk in site_chunks)


def test_whole_gzip_budget_stops_before_constructing_later_site_chunks(monkeypatch):
    rows = default_rows()
    rows["site_qoe"] = tuple(site_row(site_code=f"S{index:02d}") for index in range(6))
    one_row_raw_size = len(build_event("site_qoe", rows["site_qoe"][0]).payload_bytes) + 1
    built_routes = chunk_construction_routes(monkeypatch)
    limits = make_limits(max_chunk_raw_bytes=one_row_raw_size, max_publication_gzip_bytes=1)

    with pytest.raises(CaptureLimitError):
        capture_publication(make_request(rows), limits)

    assert built_routes == []


def test_whole_gzip_budget_includes_bytes_already_used_by_prior_routes(monkeypatch):
    request = make_request()
    baseline = capture_publication(request, make_limits())
    site_gzip_bytes = baseline.route_manifests[0].gzip_bytes_count
    built_routes = chunk_construction_routes(monkeypatch)

    with pytest.raises(CaptureLimitError):
        capture_publication(request, make_limits(max_publication_gzip_bytes=site_gzip_bytes))

    assert built_routes == ["site_qoe"]


def test_whole_gzip_budget_stops_between_compressed_bisection_children(monkeypatch):
    rows = default_rows()
    scores_a = {f"metric-{index:03d}-north": index / 10 for index in range(60)}
    scores_b = {f"metric-{index:03d}-south": index / 10 for index in range(60)}
    rows["site_qoe"] = (
        site_row(site_code="site-north", component_scores=scores_a),
        site_row(site_code="site-south", component_scores=scores_b),
    )
    site_wires = [build_event("site_qoe", row).payload_bytes + b"\n" for row in rows["site_qoe"]]
    single_gzip_sizes = [len(gzip.compress(wire, compresslevel=6, mtime=0)) for wire in site_wires]
    site_gzip_cap = max(single_gzip_sizes)
    assert len(gzip.compress(b"".join(site_wires), compresslevel=6, mtime=0)) > site_gzip_cap
    built_routes = chunk_construction_routes(monkeypatch)
    limits = make_limits(max_chunk_gzip_bytes=site_gzip_cap, max_publication_gzip_bytes=site_gzip_cap)

    with pytest.raises(CaptureLimitError):
        capture_publication(make_request(rows), limits)

    assert built_routes == ["site_qoe"]


def test_row_chunk_and_whole_publication_byte_limits_fail_closed():
    request = make_request()
    for cap_name in (
        "max_row_raw_bytes",
        "max_row_gzip_bytes",
        "max_chunk_raw_bytes",
        "max_chunk_gzip_bytes",
        "max_publication_raw_bytes",
        "max_publication_gzip_bytes",
    ):
        with pytest.raises(CaptureLimitError):
            capture_publication(request, make_limits(**{cap_name: 1}))


def test_large_single_fourth_route_row_rejects_the_entire_capture():
    rows = default_rows()
    rows["path_score"] = (
        path_row(
            path_id="p" * 256,
            edge_id="e" * 256,
            worst_metric="m" * 64,
            reason_code="r" * 64,
        ),
    )
    row_sizes = [
        len(build_event(route, route_rows[0]).payload_bytes) + 1 for route, route_rows in default_rows().items()
    ]
    cap = max(row_sizes)
    assert len(build_event("path_score", rows["path_score"][0]).payload_bytes) + 1 > cap
    with pytest.raises(CaptureLimitError):
        capture_publication(make_request(rows), make_limits(max_row_raw_bytes=cap))


def test_capture_bytes_do_not_follow_mutation_of_source_mappings():
    rows = default_rows()
    request = make_request(rows)
    publication = capture_publication(request, make_limits())
    manifest_bytes = publication.manifest_bytes
    chunks_before = tuple((chunk.raw_bytes, chunk.gzip_bytes, chunk.chunk_id) for chunk in publication.chunks)
    rows["site_qoe"][0]["component_scores"]["wireless"] = 0.5
    rows["site_qoe"][0]["measured_component_set"].append("NEW")
    assert publication.manifest_bytes == manifest_bytes
    assert tuple((chunk.raw_bytes, chunk.gzip_bytes, chunk.chunk_id) for chunk in publication.chunks) == chunks_before
    assert all(
        isinstance(chunk.raw_bytes, bytes) and isinstance(chunk.gzip_bytes, bytes) for chunk in publication.chunks
    )


def test_manifest_hash_covers_canonical_manifest_except_its_own_hash():
    publication = capture_publication(make_request(), make_limits())
    body = json.loads(publication.manifest_bytes)
    actual_hash = body.pop("manifest_sha256")
    assert actual_hash == hashlib.sha256(canonical_json_bytes(body)).hexdigest()
    assert actual_hash == publication.manifest_sha256


def test_capture_limits_reject_booleans_nonintegers_and_nonpositive_bytes():
    for value in (True, 1.5, 0, -1):
        with pytest.raises(ValueError):
            make_limits(max_chunk_raw_bytes=value)
