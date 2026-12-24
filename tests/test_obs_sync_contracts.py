import hashlib
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from observe_publish.contracts import ROUTES, build_event, canonical_json_bytes, source_ntz_as_utc

TICK = datetime(2026, 11, 23, 12, 5, tzinfo=timezone.utc)


def site_row(**changes):
    row = {
        "run_key": "run|west|α",
        "tick_end_utc": TICK,
        "site_code": "NW|福祉",
        "incident_id": "INC-42",
        "definition_version": "qoe-v2.1",
        "parameter_version": "params-7",
        "input_context_hash": "c" * 64,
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


def component_row(**changes):
    row = {
        "run_key": "run-component",
        "tick_end_utc": TICK,
        "site_code": None,
        "component": "WIRELESS",
        "record_grain": "SITE",
        "source_series_id": "*",
        "source_series_sub_type": "*",
        "incident_id": "INC-42",
        "definition_version": "qoe-v2.1",
        "parameter_version": "params-7",
        "input_context_hash": "d" * 64,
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
        "join_confidence": Decimal("0.7500"),
        "attribution_scope": "SITE",
    }
    row.update(changes)
    return row


def edge_row(**changes):
    row = {
        "run_key": "run-edge",
        "tick_end_utc": TICK,
        "edge_id": "edge|北",
        "input_context_hash": "a" * 64,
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
        "run_key": "run-path",
        "tick_end_utc": TICK,
        "path_id": "path|東京",
        "incident_id": "INC-42",
        "definition_version": "qoe-v2.1",
        "parameter_version": "params-7",
        "input_context_hash": "e" * 64,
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


def test_four_static_routes_use_physical_key_order_from_ddl():
    expected = {
        "site_qoe": ("NETOPS_DB.TELEMETRY_STG.QOE_V2_SITE_QOE", ("run_key", "tick_end_utc", "site_code")),
        "component_score": (
            "NETOPS_DB.TELEMETRY_STG.QOE_V2_COMPONENT_SCORE",
            (
                "run_key",
                "tick_end_utc",
                "site_code",
                "component",
                "record_grain",
                "source_series_id",
                "source_series_sub_type",
            ),
        ),
        "edge_score": (
            "NETOPS_DB.TELEMETRY_STG.QOE_V2_EDGE_SCORE",
            ("run_key", "tick_end_utc", "edge_id", "input_context_hash"),
        ),
        "path_score": ("NETOPS_DB.TELEMETRY_STG.QOE_V2_PATH_SCORE", ("run_key", "tick_end_utc", "path_id")),
    }
    assert set(ROUTES) == set(expected)
    assert {
        name: (route.source_table, tuple(field.name for field in route.key_fields)) for name, route in ROUTES.items()
    } == expected


def test_null_component_site_and_empty_string_have_distinct_typed_keys():
    null_site = build_event("component_score", component_row(site_code=None))
    empty_site = build_event("component_score", component_row(site_code=""))
    null_key = json.loads(null_site.payload_bytes)["logical_key"][2]
    empty_key = json.loads(empty_site.payload_bytes)["logical_key"][2]
    assert null_key == {"field": "site_code", "type": "sql_null", "value": None}
    assert empty_key == {"field": "site_code", "type": "string", "value": ""}
    assert null_site.event_id != empty_site.event_id


def test_delimiters_and_unicode_remain_unambiguous_in_identity_and_utf8_payload():
    first = build_event("site_qoe", site_row(run_key="r|one", site_code="α|β"))
    second = build_event("site_qoe", site_row(run_key="r", site_code="one|α|β"))
    assert first.event_id != second.event_id
    assert "α|β".encode("utf-8") in first.payload_bytes
    assert "α".encode("utf-8") in first.payload_bytes


def test_naive_timestamp_is_rejected_and_explicit_ntz_conversion_is_utc():
    naive = datetime(2026, 11, 23, 12, 5)
    with pytest.raises(ValueError):
        build_event("site_qoe", site_row(tick_end_utc=naive))
    converted = source_ntz_as_utc(naive)
    event = build_event("site_qoe", site_row(tick_end_utc=converted))
    assert json.loads(event.payload_bytes)["tick_end_utc"] == "2026-11-23T12:05:00.000000Z"
    offset_tick = datetime(2026, 11, 23, 17, 5, tzinfo=timezone(timedelta(hours=5)))
    assert (
        build_event("site_qoe", site_row(tick_end_utc=offset_tick)).payload_bytes
        == build_event("site_qoe", site_row()).payload_bytes
    )
    with pytest.raises(ValueError):
        source_ntz_as_utc(TICK)
    with pytest.raises(ValueError):
        build_event("site_qoe", site_row(tick_end_utc=datetime(2026, 11, 23, 12, 6, tzinfo=timezone.utc)))


def test_unknown_route_and_incomplete_projection_fail_closed():
    with pytest.raises(ValueError):
        build_event("unknown_route", site_row())
    with pytest.raises(TypeError):
        build_event("site_qoe", [])
    incomplete = site_row()
    del incomplete["site_score"]
    with pytest.raises(ValueError):
        build_event("site_qoe", incomplete)


def test_approved_unhealthy_and_null_scores_are_preserved():
    event = build_event("site_qoe", site_row(site_score=None, site_state="UNAVAILABLE"))
    payload = json.loads(event.payload_bytes)
    assert payload["values"]["site_score"] is None
    assert payload["values"]["site_state"] == "UNAVAILABLE"
    assert payload["values"]["band_key"] == ""
    component = build_event("component_score", component_row(score_value=None, component_state="UNKNOWN"))
    assert json.loads(component.payload_bytes)["values"]["score_value"] is None


def test_only_explicitly_allowlisted_fields_are_accepted():
    row = component_row()
    row["evidence"] = {"free_form": "not approved"}
    with pytest.raises(ValueError):
        build_event("component_score", row)
    row = site_row()
    row["component_details"] = [{"unreviewed": True}]
    with pytest.raises(ValueError):
        build_event("site_qoe", row)


def test_selected_nested_objects_are_canonical_and_array_order_is_preserved():
    first = site_row(component_scores={"wireless": None, "sdwan": 0.25})
    reordered = site_row(component_scores={"sdwan": 0.25, "wireless": None})
    left = build_event("site_qoe", first)
    right = build_event("site_qoe", reordered)
    assert left.payload_bytes == right.payload_bytes

    changed_order = site_row(measured_component_set=["SDWAN", "WIRELESS"])
    same_members_other_order = site_row(measured_component_set=["WIRELESS", "SDWAN"])
    assert (
        build_event("site_qoe", changed_order).payload_bytes
        != build_event("site_qoe", same_members_other_order).payload_bytes
    )


def test_nested_objects_reject_unknown_keys_and_values():
    with pytest.raises(TypeError):
        build_event("site_qoe", site_row(component_scores={"sdwan": [0.5]}))
    with pytest.raises(TypeError):
        build_event("site_qoe", site_row(component_states={1: "UNKNOWN"}))
    with pytest.raises(TypeError):
        canonical_json_bytes({1: "not a JSON object key"})
    with pytest.raises(TypeError):
        canonical_json_bytes(object())
    assert canonical_json_bytes({"b": [1, 2], "a": {"y": None, "x": 1}}) == b'{"a":{"x":1,"y":null},"b":[1,2]}'


def test_nonfinite_or_lossy_numeric_values_are_rejected():
    for value in (float("nan"), float("inf"), float("-inf"), Decimal("NaN"), Decimal("Infinity"), True):
        with pytest.raises((TypeError, ValueError)):
            build_event("site_qoe", site_row(site_score=value))
    with pytest.raises(TypeError):
        build_event("site_qoe", site_row(measured_component_count=1.0))
    with pytest.raises(ValueError):
        build_event("site_qoe", site_row(component_scores={"sdwan": float("nan")}))


def test_decimal_policy_preserves_exact_decimal_digits_and_normalizes_equivalent_finite_values():
    precise = Decimal("123456789012345678901234567890.1200")
    event = build_event("site_qoe", site_row(site_score=precise))
    text = event.payload_bytes.decode("utf-8")
    assert '"site_score":1.2345678901234567890123456789012e29' in text
    assert (
        build_event("site_qoe", site_row(site_score=Decimal("0.5000"))).payload_bytes
        == build_event("site_qoe", site_row(site_score=0.5)).payload_bytes
    )
    assert (
        build_event("site_qoe", site_row(measured_component_count=Decimal("0.00"))).payload_bytes
        == build_event("site_qoe", site_row(measured_component_count=0)).payload_bytes
    )


def test_content_revision_changes_event_id_without_changing_logical_key():
    original = build_event("site_qoe", site_row(site_score=0.25))
    revised = build_event("site_qoe", site_row(site_score=0.75))
    assert original.logical_key == revised.logical_key
    assert original.event_id != revised.event_id


def test_payload_hash_covers_canonical_full_envelope_except_its_own_field():
    event = build_event("edge_score", edge_row())
    envelope = json.loads(event.payload_bytes)
    stored_hash = envelope.pop("payload_hash")
    assert stored_hash == hashlib.sha256(canonical_json_bytes(envelope)).hexdigest()
    changed = build_event("edge_score", edge_row(definition_version="qoe-v2.2"))
    assert changed.payload_hash != event.payload_hash
    assert changed.event_id != event.event_id


_GOLDEN_VECTORS = {
    "site_qoe": (
        "b669ef3ec20911b180ffa3c0cb658512ed5467a75c74d2269e9853dcf8e6a906",
        "e2c84fc29db217b88f2d685a87a7390e97261ee484fed0e9ecce1e9a0b8704ff",
        (
            '{"context":{"definition_version":"qoe-v2.1","incident_id":"INC-42","inpu'
            't_context_hash":"ccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
            'ccccccccc","parameter_version":"params-7"},"environment":"dev","event_id'
            '":"b669ef3ec20911b180ffa3c0cb658512ed5467a75c74d2269e9853dcf8e6a906","lo'
            'gical_key":[{"field":"run_key","type":"string","value":"run|west|α"},{"f'
            'ield":"tick_end_utc","type":"utc_timestamp","value":"2026-11-23T12:05:00'
            '.000000Z"},{"field":"site_code","type":"string","value":"NW|福祉"}],"origi'
            'n":"snowflake","payload_hash":"e2c84fc29db217b88f2d685a87a7390e97261ee48'
            '4fed0e9ecce1e9a0b8704ff","route":"site_qoe","schema_version":1,"tick_end'
            '_utc":"2026-11-23T12:05:00.000000Z","values":{"band_key":"","component_c'
            'onfidences":{"sdwan":0,"wireless":null},"component_reasons":{"sdwan":"ST'
            'ALE","wireless":"NO_DATA"},"component_scores":{"sdwan":0,"wireless":null'
            '},"component_states":{"sdwan":"UNAVAILABLE","wireless":"UNKNOWN"},"confi'
            'dence":null,"expected_component_count":3,"gate_cap":null,"gated_componen'
            't_scores":{"sdwan":0,"wireless":null},"measured_component_count":0,"meas'
            'ured_component_set":[],"parameter_status":"PROVISIONAL","profile_key":"d'
            'efault","reason_code":"NO_MEASURED_COMPONENTS","reference_version":"refe'
            'rence-3","site_score":null,"site_state":"UNKNOWN","weight_sum":null}}'
        ),
    ),
    "component_score": (
        "62aa8b6d25fc3cc8d04eaf9f657e91df360465c549753a82ee553df4c09b83ba",
        "71865115f4967b158193c524811a5dfc501ef747b45580bb5d244279ee771b49",
        (
            '{"context":{"definition_version":"qoe-v2.1","incident_id":"INC-42","inpu'
            't_context_hash":"ddddddddddddddddddddddddddddddddddddddddddddddddddddddd'
            'ddddddddd","parameter_version":"params-7"},"environment":"dev","event_id'
            '":"62aa8b6d25fc3cc8d04eaf9f657e91df360465c549753a82ee553df4c09b83ba","lo'
            'gical_key":[{"field":"run_key","type":"string","value":"run-component"},'
            '{"field":"tick_end_utc","type":"utc_timestamp","value":"2026-11-23T12:05'
            ':00.000000Z"},{"field":"site_code","type":"sql_null","value":null},{"fie'
            'ld":"component","type":"string","value":"WIRELESS"},{"field":"record_gra'
            'in","type":"string","value":"SITE"},{"field":"source_series_id","type":"'
            'string","value":"*"},{"field":"source_series_sub_type","type":"string","'
            'value":"*"}],"origin":"snowflake","payload_hash":"71865115f4967b158193c5'
            '24811a5dfc501ef747b45580bb5d244279ee771b49","route":"component_score","s'
            'chema_version":1,"tick_end_utc":"2026-11-23T12:05:00.000000Z","values":{'
            '"age_is_upper_bound":true,"age_s":null,"attribution_scope":"SITE","compo'
            'nent_state":"UNKNOWN","confidence":null,"expected_interval_s":300,"fresh'
            'ness_basis":"TICK_END","freshness_state":"UNKNOWN","join_confidence":0.7'
            '5,"join_method":"SITE","max_age_s":900,"parameter_status":"PROVISIONAL",'
            '"provenance":"NO_DATA","reason_code":"NO_SOURCE","score_value":null,"sou'
            'rce_layer":"FEATURE","weight_profile":null}}'
        ),
    ),
    "edge_score": (
        "51a3985fb881adbf2e8c282352620b589b587c263cb1c8cf6a29d141aba8fc29",
        "b768fe6c655e571e693e8e9b51d20df6cc0e3df892535cafe9d8cea5cf7e5bec",
        (
            '{"context":{"definition_version":"qoe-v2.1","incident_id":"INC-42","para'
            'meter_version":"params-7"},"environment":"dev","event_id":"51a3985fb881a'
            'dbf2e8c282352620b589b587c263cb1c8cf6a29d141aba8fc29","logical_key":[{"fi'
            'eld":"run_key","type":"string","value":"run-edge"},{"field":"tick_end_ut'
            'c","type":"utc_timestamp","value":"2026-11-23T12:05:00.000000Z"},{"field'
            '":"edge_id","type":"string","value":"edge|北"},{"field":"input_context_ha'
            'sh","type":"string","value":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
            'aaaaaaaaaaaaaaaaaaaaa"}],"origin":"snowflake","payload_hash":"b768fe6c65'
            '5e571e693e8e9b51d20df6cc0e3df892535cafe9d8cea5cf7e5bec","route":"edge_sc'
            'ore","schema_version":1,"tick_end_utc":"2026-11-23T12:05:00.000000Z","va'
            'lues":{"active_path_count":0,"availability_state":"UNAVAILABLE","campus_'
            'home_id":"campus-1","confidence":null,"connectivity_reason_code":"UNKNOW'
            'N","connectivity_score":0,"destination_count":0,"edge_score":null,"ha_gr'
            'oup_id":null,"ha_role":"ACTIVE","link_state_match_count":0,"link_state_u'
            'nmatched_count":0,"lowest_destination_confidence":null,"lowest_destinati'
            'on_id":null,"lowest_destination_reason":null,"lowest_path_confidence":nu'
            'll,"lowest_path_id":null,"lowest_path_reason":null,"parameter_status":"P'
            'ROVISIONAL","reason_code":"NO_DATA","rollup_input_hash":"bbbbbbbbbbbbbbb'
            'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","site_code":null,"sta'
            'ndby_path_count":0,"topology_status":"MISSING","topology_version":null,"'
            'unresolved_path_count":1}}'
        ),
    ),
    "path_score": (
        "6e008b69fdaf6c771ec4f98b14c6710e490905e6bc68565ff127f162d59f2272",
        "fbe391cbd60b69fa918f95cf77f717e6dfab932f41ed2c51d07255db19b2c931",
        (
            '{"context":{"definition_version":"qoe-v2.1","incident_id":"INC-42","inpu'
            't_context_hash":"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'
            'eeeeeeeee","parameter_version":"params-7"},"environment":"dev","event_id'
            '":"6e008b69fdaf6c771ec4f98b14c6710e490905e6bc68565ff127f162d59f2272","lo'
            'gical_key":[{"field":"run_key","type":"string","value":"run-path"},{"fie'
            'ld":"tick_end_utc","type":"utc_timestamp","value":"2026-11-23T12:05:00.0'
            '00000Z"},{"field":"path_id","type":"string","value":"path|東京"}],"origin"'
            ':"snowflake","payload_hash":"fbe391cbd60b69fa918f95cf77f717e6dfab932f41e'
            'd2c51d07255db19b2c931","route":"path_score","schema_version":1,"tick_end'
            '_utc":"2026-11-23T12:05:00.000000Z","values":{"b9_baseline_median_ms":nu'
            'll,"b9_consecutive_ticks":null,"b9_edge_avg_rx_latency_ms":null,"b9_late'
            'ncy_ratio":null,"b9_status":"NOT_EVALUATED","b9_triggered":null,"confide'
            'nce":null,"direction_coverage":"UNKNOWN","edge_id":null,"legacy_score_st'
            'atus":"UNKNOWN","legacy_score_value":null,"parameter_status":"PROVISIONA'
            'L","path_score":null,"reason_code":"NO_PATH_DATA","score_coverage":"NO_D'
            'ATA","transactional_score":null,"video_score":0,"voice_score":null,"wors'
            't_direction":null,"worst_metric":null}}'
        ),
    ),
}


def test_exact_retry_bytes_and_all_four_golden_vectors():
    rows = {
        "site_qoe": site_row(),
        "component_score": component_row(join_confidence=0.75),
        "edge_score": edge_row(),
        "path_score": path_row(),
    }
    assert set(_GOLDEN_VECTORS) == set(ROUTES)
    for route, row in rows.items():
        expected_event_id, expected_hash, expected_payload = _GOLDEN_VECTORS[route]
        first = build_event(route, row)
        retry = build_event(route, row)
        assert first.payload_bytes == retry.payload_bytes
        assert first.payload_bytes.decode("utf-8") == expected_payload
        assert first.event_id == expected_event_id
        assert first.payload_hash == expected_hash
