import copy
import hashlib
import json
from pathlib import Path

import pytest

from observe_ingest.feature_manifest import load_feature_manifest
from observe_ingest.feature_rows import RAW_KEY_FIELDS


def test_feature_manifest_pins_seven_routes_and_their_opal_bytes():
    manifest = load_feature_manifest()

    assert manifest.version == "qoe-sample-features-v1"
    assert manifest.feature_version == "qoe-feat-v1"
    assert len(manifest.routes) == 7
    assert len({route.route_id for route in manifest.routes}) == 7
    assert len({route.target_table for route in manifest.routes}) == 7
    for route in manifest.routes:
        assert route.target_table.startswith("QOE_FEAT_") and route.target_table.endswith("_5M")
        assert route.grain_fields
        assert route.source_inputs
        assert not RAW_KEY_FIELDS.intersection(route.output_fields)
        assert hashlib.sha256(route.opal_text.encode("utf-8")).hexdigest() == route.opal_sha256
        assert all(source.dataset_id.isdigit() for source in route.source_inputs)


def test_feature_manifest_controlup_and_guard_keep_each_source_dataset():
    manifest = load_feature_manifest()

    controlup = manifest.route("controlup_test_5m")
    guard = manifest.route("qoe_collector_guard_5m")
    assert controlup.source_dataset_ids == ("41000018", "41000019", "41000020", "41000021")
    assert {"41000001", "41000003"}.issubset(guard.source_dataset_ids)
    assert controlup.grain_fields == ("scout_id", "sub_type", "site_code")
    controlup_fields = {
        "site_code",
        "login_duration_p50_ms",
        "login_duration_p95_ms",
        "query_duration_p50_ms",
        "query_duration_p95_ms",
    }
    assert controlup_fields.issubset(controlup.output_fields)
    assert controlup.key_spec["scout"]["dimensions"] == ["sub_type", "site_code"]
    assert {source.input_name for source in controlup.supporting_inputs} == {"hive", "scout_site"}
    assert controlup.source_execution_mode == "per_source"
    assert tuple(source.input_name for source in controlup.source_inputs) == ("src", "src")


def test_feature_manifest_rejects_non_list_supporting_inputs():
    source = copy.deepcopy(load_feature_manifest().raw)
    controlup = next(route for route in source["routes"] if route["feature_name"] == "controlup_test_5m")
    controlup["supporting_inputs"] = "hive"

    with pytest.raises(ValueError, match="feature supporting_inputs must be a list"):
        load_feature_manifest(source=source)


def test_feature_manifest_rejects_duplicate_supporting_input_aliases():
    source = copy.deepcopy(load_feature_manifest().raw)
    controlup = next(route for route in source["routes"] if route["feature_name"] == "controlup_test_5m")
    controlup["supporting_inputs"].append(copy.deepcopy(controlup["supporting_inputs"][0]))

    with pytest.raises(ValueError, match="feature supporting input names must be unique"):
        load_feature_manifest(source=source)


def test_feature_manifest_rejects_supporting_alias_collision_with_per_source_input():
    source = copy.deepcopy(load_feature_manifest().raw)
    controlup = next(route for route in source["routes"] if route["feature_name"] == "controlup_test_5m")
    controlup["supporting_inputs"][0]["input_name"] = "src"

    with pytest.raises(ValueError, match="feature supporting input names must be unique"):
        load_feature_manifest(source=source)


def test_link_and_path_use_d7_site_sidecar_without_pinned_sites_main_inputs():
    manifest = load_feature_manifest()
    heartbeat = manifest.route("sdwan_edge_heartbeat_5m")
    for route_id in ("sdwan_link_5m", "sdwan_path_5m"):
        route = manifest.route(route_id)
        assert {source.dataset_id for source in route.source_inputs} == {"41000001", "41000002", "41000018"}
        assert {source.input_name for source in route.source_inputs} == {"src", "reg", "scout_sites"}
        assert route.site_reference == heartbeat.site_reference
        assert "@sites {" not in route.opal_text
        assert "@fallback_sites {" not in route.opal_text
        assert "@reg_history" not in route.opal_text
        assert "edge_site_candidate1" in route.opal_text


def test_feature_manifest_pins_per_site_d7_reference_and_keeps_sites_off_main_query():
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_heartbeat_5m")

    assert route.source_dataset_ids == ("41000001", "41000002", "41000006", "41000018")
    assert {source.input_name for source in route.source_inputs} == {"src", "reg", "scout_sites"}
    assert route.site_reference is not None
    assert route.site_reference.reference_policy == "earliest_available_post_incident"
    assert route.site_reference.fallback_search_window.start.isoformat() == "2026-09-20T20:00:00+00:00"
    assert route.site_reference.site_source.dataset_id == "41000006"
    assert route.site_reference.history_source.dataset_id == "41000002"
    site_opal_sha = hashlib.sha256(route.site_reference.site_opal_text.encode()).hexdigest()
    history_opal_sha = hashlib.sha256(route.site_reference.history_opal_text.encode()).hexdigest()
    assert site_opal_sha == route.site_reference.site_opal_sha256
    assert history_opal_sha == route.site_reference.history_opal_sha256
    assert "@sites {" not in route.opal_text
    assert "@fallback_sites {" not in route.opal_text
    assert {"reference_as_of_utc", "reference_policy"}.issubset(route.output_fields)
    assert "edge_site_candidate1" in route.opal_text


def test_feature_manifest_rejects_tampered_opal_hash():
    manifest = load_feature_manifest()
    source = copy.deepcopy(manifest.raw)
    source["routes"][0]["opal_sha256"] = "0" * 64

    with pytest.raises(ValueError, match="OPAL SHA-256 mismatch"):
        load_feature_manifest(source=source)


def test_feature_manifest_rejects_raw_key_columns_in_target_fields():
    manifest = load_feature_manifest()
    source = copy.deepcopy(manifest.raw)
    source["routes"][0]["output_fields"].append("logical_id")

    with pytest.raises(ValueError, match="raw identity field"):
        load_feature_manifest(source=source)


def test_wireless_feature_emits_only_source_backed_d15_counts():
    root = Path(__file__).parent.parent.parent
    manifest = json.loads((root / "observe_ingest/routes/qoe_incident_sample_features_v1.json").read_text())
    wireless = next(route for route in manifest["routes"] if route["feature_name"] == "wireless_site_5m")
    opal = (root / "observe_ingest" / wireless["opal_file"]).read_text()

    assert "ap_device_down_count" not in opal.lower()
    assert "ap_device_down_count" not in wireless["output_fields"]
    assert "client_health_good_count:last(client_good_health_count)" in opal
    assert "network_device_count:last(network_device_count)" in opal
    assert "network_device_good_health_count:last(network_device_good_health_count)" in opal
    d15_fields = {
        "wireless_client_count",
        "client_health_good_count",
        "network_device_count",
        "network_device_good_health_count",
        "p1_issue_count",
        "p2_issue_count",
    }
    assert d15_fields.issubset(wireless["output_fields"])


def test_link_as_known_seeds_the_d1_roster_before_replay_aggregation():
    manifest = load_feature_manifest()
    opal = manifest.route("sdwan_link_5m").opal_text

    roster_seed = (
        "filter not is_null(value) and source_event_time_utc < query_start_time()+24h\n"
        "make_col link_roster_seed:int64(1)\n"
        "statsby link_roster_seed:max(link_roster_seed), group_by(edge_key_material,link_name_material"
    )
    assert roster_seed in opal
    assert "set_timestamp options(max_time_diff:24h), roster_seed_time" in opal
    assert "max(if(n_link_success_polls>0 or link_roster_seed>0,1,0))" in opal
    assert "filter link_roster_seen>0" in opal
    assert opal.count("link_roster_seed:int64(0)") == 2


def test_guard_prefix_columns_are_explicit_nulls_until_logic_is_implemented():
    manifest = load_feature_manifest()
    route = manifest.route("qoe_collector_guard_5m")
    opal = route.opal_text

    prefix_fields = {
        "largest_prefix_stale_share": "float64_null()",
        "stale_prefix_count": "int64_null()",
        "prefix_counts": "string_null()",
        "unresolved_prefix_stale_count": "int64_null()",
    }
    assert all(f"{field}:{expression}" in opal for field, expression in prefix_fields.items())
    assert all(field in route.output_fields for field in prefix_fields)


def test_path_peer_is_normalized_before_replay_aggregation():
    manifest = load_feature_manifest()
    opal = manifest.route("sdwan_path_5m").opal_text

    assert 'path_peer_material:trim(replace_regex(trim(path_peer),/^(Staged_[[:space:]]*)+/, ""))' in opal
    assert opal.count("group_by(edge_key_material,path_peer_material,site_code,edge_site_candidate1") == 2


def test_controlup_collection_time_stays_paired_with_latest_test_event():
    manifest = load_feature_manifest()
    opal = manifest.route("controlup_test_5m").opal_text

    paired_collection = (
        "last_collected_at_utc:window(max(if(bucket_last_test_time_utc=last_test_time_utc,"
        "bucket_last_collected_at_utc,timestamp_null())),group_by(scout_key_material,sub_type,site_code,last_test_time_utc),"
        "order_by(bucket_end_utc),frame(start:query_start_time()))"
    )
    assert opal.count(paired_collection) == 2
    assert "last_collected_at_utc:window(last_not_null(" not in opal
    assert "group_by(scout_key_material,sub_type,site_code,last_test_time_utc)" in opal


def test_controlup_site_and_nested_metrics_use_each_test_and_grain():
    manifest = load_feature_manifest()
    route = manifest.route("controlup_test_5m")
    opal = route.opal_text

    assert "leftjoin on(hive_id=@hive_norm.hive_id_norm and hive_type=@hive_norm.hive_type_norm)" in opal
    scout_site_join = (
        "leftjoin on(hive_site_code_norm=@scout_site_norm.site_code_norm), "
        "site_code:@scout_site_norm.site_code_norm"
    )
    assert scout_site_join in opal
    assert opal.count("group_by(scout_key_material,sub_type,site_code)") == 4
    assert "parse_json(string(metrics))" in opal
    for field in ("loginDuration", "queryDuration"):
        assert opal.count(f"metrics_object.{field}") == 4
    assert "collected_at <= bin_end_time(),float64(metrics_object.loginDuration)" in opal
    assert {"scout_id", "sub_type", "site_code"}.issubset(route.grain_fields)
