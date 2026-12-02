from datetime import timedelta

import pytest

from observe_ingest.feature_lineage import build_feature_source_identities, build_feature_source_lineage_rows
from observe_ingest.feature_manifest import load_feature_manifest
from observe_ingest.feature_site_resolution import build_site_reference_snapshot
from observe_ingest.hashing import build_context_hash, build_feature_context_hash, build_feature_materialization_id
from observe_ingest.types import Window


def test_feature_lineage_writes_one_row_per_unique_source_identity():
    manifest = load_feature_manifest()
    route = manifest.route("qoe_collector_guard_5m")
    identities = build_feature_source_identities(manifest, route)
    feature_context = build_feature_context_hash(identities)
    materialization_id = build_feature_materialization_id(
        feature_table=route.target_table,
        feature_version=manifest.feature_version,
        opal_sha256=route.opal_sha256,
        feature_context_hash=feature_context,
        replay_mode="as_of_event",
        window=route.feature_window,
        ingest_run_id="a" * 32,
    )

    rows = build_feature_source_lineage_rows(
        manifest=manifest,
        route=route,
        source_identities=identities,
        feature_context_hash=feature_context,
        feature_materialization_id=materialization_id,
        ingest_run_id="a" * 32,
    )

    assert len(rows) == len(route.source_dataset_ids) == len(identities)
    assert sorted(row["source_dataset_id"] for row in rows) == list(route.source_dataset_ids)
    assert all(row["feature_context_hash"] == feature_context for row in rows)
    assert all(row["feature_materialization_id"] == materialization_id for row in rows)
    assert all(row["ingest_run_id"] == "a" * 32 for row in rows)
    assert all(len(row["context_hash"]) == 64 for row in rows)
    assert sorted(row["source_ordinal"] for row in rows) == list(range(len(rows)))


def test_per_source_feature_lineage_rejects_missing_or_unknown_source():
    manifest = load_feature_manifest()
    route = manifest.route("controlup_test_5m")
    with pytest.raises(ValueError, match="requires one selected source dataset"):
        build_feature_source_identities(manifest, route)
    with pytest.raises(ValueError, match="selected source is not a valid per-source feature export"):
        build_feature_source_identities(manifest, route, source_dataset_id="99999999")


def test_combined_feature_lineage_rejects_selected_source():
    manifest = load_feature_manifest()
    route = manifest.route("qoe_collector_guard_5m")
    with pytest.raises(ValueError, match="selected source is not a valid per-source feature export"):
        build_feature_source_identities(manifest, route, source_dataset_id="41000001")


def test_feature_context_hash_is_identical_after_lineage_input_order_changes():
    manifest = load_feature_manifest()
    route = manifest.route("controlup_test_5m")
    identities = build_feature_source_identities(
        manifest, route, source_dataset_id="41000020"
    )

    assert build_feature_context_hash(identities) == build_feature_context_hash(tuple(reversed(identities)))


@pytest.mark.parametrize("scope_hash_present", [False, True])
def test_lineage_canonicalizes_missing_or_none_scope_hash(scope_hash_present):
    manifest = load_feature_manifest()
    route = manifest.route("qoe_collector_guard_5m")
    identity = {
        "source_dataset_id": "41000001",
        "route_id": route.source_inputs[0].route_id,
        "source_ordinal": 0,
        "scope_kind": "unscoped",
        "scope_version": "unscoped-v1",
        "context_hash": build_context_hash(
            source_dataset_id="41000001",
            route_id=route.source_inputs[0].route_id,
            manifest_version=manifest.version,
            incident_id=manifest.incident_id,
            window=route.request_window,
            scope_hash=None,
        ),
    }
    if scope_hash_present:
        identity["scope_hash"] = None
    feature_context = build_feature_context_hash([identity])

    rows = build_feature_source_lineage_rows(
        manifest=manifest,
        route=route,
        source_identities=[identity],
        feature_context_hash=feature_context,
        feature_materialization_id="b" * 64,
        ingest_run_id="c" * 32,
    )

    assert rows[0]["scope_hash"] == ""
    assert rows[0]["context_hash"] == identity["context_hash"]
    assert rows[0]["source_ordinal"] == 0


def test_controlup_lineage_includes_hive_and_site_reference_inputs():
    manifest = load_feature_manifest()
    route = manifest.route("controlup_test_5m")
    for dataset_id in ("41000020", "41000021"):
        identities = build_feature_source_identities(
            manifest, route, source_dataset_id=dataset_id
        )
        assert identities[0]["source_dataset_id"] == dataset_id
        assert identities[0]["source_ordinal"] == 0
        assert {"41000019", "41000018"}.issubset(
            {identity["source_dataset_id"] for identity in identities}
        )


def test_sdwan_edge_lineage_includes_site_and_registry_history_snapshots():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    reference = route.site_reference
    assert reference is not None
    site_reference_snapshot = build_site_reference_snapshot(
        [
            {"site_code_norm": "MEHOSP1", "valid_from": "2026-09-20T15:00:06Z", "valid_to": None},
            {"site_code_norm": "MECLIN1", "valid_from": "2026-09-21T15:00:00Z", "valid_to": None},
        ],
        reference_policy=reference.reference_policy,
        incident_start_utc=route.request_window.start,
        query_window=reference.fallback_search_window,
    )
    identities = build_feature_source_identities(
        manifest,
        route,
        site_reference_snapshot=site_reference_snapshot,
        registry_history=[{"logical_id": "edge-test", "edge_name": "MEHOSP1-edge"}],
    )

    assert {"41000006", "41000002"}.issubset({identity["source_dataset_id"] for identity in identities})
    assert len(identities) == 5
    site_reference_scopes = {
        identity["scope_kind"] for identity in identities if identity["source_dataset_id"] == "41000006"
    }
    registry_scopes = {
        identity["scope_kind"] for identity in identities if identity["source_dataset_id"] == "41000002"
    }
    assert site_reference_scopes == {"reference_history"}
    assert registry_scopes == {"as_of_reference", "reference_history"}


def test_sdwan_registry_history_lineage_uses_the_actual_bounded_query_window():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    reference = route.site_reference
    assert reference is not None
    site_reference_snapshot = build_site_reference_snapshot(
        [
            {"site_code_norm": "MEHOSP1", "valid_from": "2026-09-20T15:00:06Z", "valid_to": None},
            {"site_code_norm": "MECLIN1", "valid_from": "2026-09-21T15:00:00Z", "valid_to": None},
        ],
        reference_policy=reference.reference_policy,
        incident_start_utc=route.request_window.start,
        query_window=reference.fallback_search_window,
    )
    history_window = Window(
        route.request_window.start,
        max(site_reference_snapshot.reference_as_of_utc) + timedelta(seconds=1),
    )

    identities = build_feature_source_identities(
        manifest,
        route,
        site_reference_snapshot=site_reference_snapshot,
        registry_history=[{"logical_id": "edge-test", "edge_name": "MEHOSP1-edge"}],
    )
    history_identity = next(
        identity for identity in identities
        if identity["source_dataset_id"] == reference.history_source.dataset_id
        and identity["scope_kind"] == reference.history_source.scope_kind
    )
    expected_context = build_context_hash(
        source_dataset_id=reference.history_source.dataset_id,
        route_id=reference.history_source.route_id,
        manifest_version=reference.history_source.source_manifest_version,
        incident_id=manifest.incident_id,
        window=history_window,
        scope_hash=reference.history_source.scope_hash or None,
    )

    assert history_identity["context_hash"] == expected_context

    as_of_snapshot = build_site_reference_snapshot(
        [
            {"site_code_norm": "MEHOSP1", "valid_from": "2026-09-10T15:00:06Z", "valid_to": "2026-09-21T00:00:00Z"},
        ],
        reference_policy="as_of",
        incident_start_utc=route.request_window.start,
        query_window=route.request_window,
    )
    as_of_identities = build_feature_source_identities(
        manifest,
        route,
        site_reference_snapshot=as_of_snapshot,
    )
    assert not any(
        identity["source_dataset_id"] == reference.history_source.dataset_id
        and identity["scope_version"] == reference.history_source.scope_version
        for identity in as_of_identities
    )
    site_identity = next(
        identity for identity in as_of_identities
        if identity["source_dataset_id"] == reference.site_source.dataset_id
        and identity["scope_kind"] == reference.site_source.scope_kind
    )
    assert site_identity["context_hash"] == build_context_hash(
        source_dataset_id=reference.site_source.dataset_id,
        route_id=reference.site_source.route_id,
        manifest_version=reference.site_source.source_manifest_version,
        incident_id=manifest.incident_id,
        window=route.request_window,
        scope_hash=reference.site_source.scope_hash or None,
    )


def test_sidecar_detail_field_and_real_site_snapshot_response_hash_are_stable():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")
    reference = route.site_reference
    assert reference is not None
    rows = [
        {"site_code_norm": "MEHOSP1", "valid_from": "2026-09-20T15:00:06Z", "valid_to": None},
        {"site_code_norm": "MECLIN1", "valid_from": "2026-09-21T15:00:00Z", "valid_to": None},
    ]
    first = build_site_reference_snapshot(
        rows,
        reference_policy=reference.reference_policy,
        incident_start_utc=route.request_window.start,
        query_window=reference.fallback_search_window,
        pinned_probe_partial=True,
    )
    second = build_site_reference_snapshot(
        list(reversed(rows)),
        reference_policy=reference.reference_policy,
        incident_start_utc=route.request_window.start,
        query_window=reference.fallback_search_window,
        pinned_probe_partial=True,
    )
    assert first.response_row_set_hash == second.response_row_set_hash
    site = reference.site_source
    identities = build_feature_source_identities(
        manifest,
        route,
        site_reference_snapshot=first,
        registry_history=[{"logical_id": "edge-test", "edge_name": "MEHOSP1-edge"}],
        sidecar_details={site.input_name: {"response_row_set_hash": first.response_row_set_hash}},
    )
    site_identity = next(identity for identity in identities if identity["source_dataset_id"] == site.dataset_id)
    assert site_identity["source_detail"]["response_row_set_hash"] == first.response_row_set_hash
