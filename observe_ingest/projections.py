from __future__ import annotations

import re
from typing import Any

from observe_ingest.hashing import REFERENCE_AGGREGATE_GRAINS
from observe_ingest.route_manifest import E2E_EDGE_PREFIXES, E2E_PROJECTION_TABLES
from observe_ingest.types import Window

_SYNTHETIC_DATASET_IDS = {"41000020", "41000021"}
PROJECTION_TABLE_BY_DATASET_ID = {
    **{dataset_id: table for dataset_id, table in E2E_PROJECTION_TABLES.items() if table is not None},
    **{dataset_id: "QOE_SYNTHETIC_TEST" for dataset_id in _SYNTHETIC_DATASET_IDS},
}
_WIRELESS_FEATURES = (
    "ap_device_count",
    "ap_device_good_health_count",
    "ap_device_health_pct",
    "client_count",
    "client_data_usage_bytes",
    "client_good_health_count",
    "client_health_pct",
    "issue_count",
    "network_device_count",
    "network_device_good_health_count",
    "network_device_health_pct",
    "p1_issue_count",
    "p2_issue_count",
    "p3_issue_count",
    "p4_issue_count",
    "wireless_client_count",
    "wireless_client_good_health_count",
    "wireless_client_health_pct",
    "wireless_device_count",
    "wireless_device_good_health_count",
    "wireless_device_health_pct",
    "wlc_device_count",
    "wlc_device_good_health_count",
    "wlc_device_health_pct",
)
_SCORE_FIELDS = ("TransactionalScore", "VideoScore", "VoiceScore")
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def build_projection_merge(
    *,
    dataset_id: str,
    schema: str = "TELEMETRY_STG",
    edge_site_prefixes: tuple[str, ...] = E2E_EDGE_PREFIXES,
    scope_kind: str | None = None,
) -> str:
    if dataset_id not in PROJECTION_TABLE_BY_DATASET_ID:
        raise ValueError(f"dataset {dataset_id} has no typed projection")
    if not _IDENT.fullmatch(schema):
        raise ValueError(f"unsafe schema: {schema!r}")
    target = PROJECTION_TABLE_BY_DATASET_ID[dataset_id]
    if dataset_id in {*_SYNTHETIC_DATASET_IDS, "41000003", "41000001"} and scope_kind == "approved_reference_aggregate":
        target = "QOE_REFERENCE_SNAPSHOT"
    expressions, lateral = _projection_expressions(dataset_id, edge_site_prefixes, scope_kind)
    columns = tuple(expressions)
    select_list = ", ".join(f"{expressions[column]} AS {column}" for column in columns)
    run_table = f"{schema}.OBSERVE_INGEST_RUN"
    landing_table = f"{schema}.OBSERVE_RAW_LANDING"
    source = (
        f"SELECT {select_list} FROM {landing_table} AS l {lateral} "
        "WHERE l.SOURCE_DATASET_ID = %(source_dataset_id)s "
        "AND l.ROUTE_ID = %(route_id)s "
        "AND l.MANIFEST_VERSION = %(manifest_version)s "
        "AND l.INCIDENT_ID IS NOT DISTINCT FROM %(incident_id)s "
        "AND l.REQUEST_WINDOW_START = %(request_window_start)s "
        "AND l.REQUEST_WINDOW_END = %(request_window_end)s "
        "AND l.SCOPE_HASH IS NOT DISTINCT FROM %(scope_hash)s "
        "AND l.CONTEXT_HASH = %(context_hash)s "
        "AND EXISTS ("
        f"SELECT 1 FROM {run_table} AS r "
        "WHERE r.SOURCE_DATASET_ID = l.SOURCE_DATASET_ID "
        "AND r.ROUTE_ID = l.ROUTE_ID "
        "AND r.MANIFEST_VERSION = l.MANIFEST_VERSION "
        "AND r.INCIDENT_ID IS NOT DISTINCT FROM l.INCIDENT_ID "
        "AND r.REQUEST_WINDOW_START = l.REQUEST_WINDOW_START "
        "AND r.REQUEST_WINDOW_END = l.REQUEST_WINDOW_END "
        "AND r.SCOPE_HASH IS NOT DISTINCT FROM l.SCOPE_HASH "
        "AND r.CONTEXT_HASH = l.CONTEXT_HASH "
        "AND (r.STATUS = 'success' OR "
        "(r.RUN_ID = %(active_run_id)s AND r.STATUS = 'running')))"
    )
    insert_columns = ", ".join(columns)
    values = ", ".join(f"src.{column}" for column in columns)
    match = "tgt.RECORD_KEY = src.RECORD_KEY"
    if scope_kind == "approved_reference_aggregate":
        match += (
            " OR (tgt.SCOPE_KIND = 'approved_reference_aggregate' "
            "AND tgt.CONTEXT_HASH = src.CONTEXT_HASH "
            "AND tgt.REFERENCE_KEY_HASH = src.REFERENCE_KEY_HASH)"
        )
    return (
        f"MERGE INTO {schema}.{target} AS tgt USING ({source}) AS src "
        f"ON {match} "
        f"WHEN NOT MATCHED THEN INSERT ({insert_columns}) VALUES ({values})"
    )


def projection_params(
    *,
    dataset_id: str,
    manifest_version: str,
    incident_id: str | None,
    window: Window,
    scope_hash: str | None,
    scope_version: str,
    scope_kind: str,
    context_hash: str,
    route_id: str,
    run_id: str,
    edge_site_prefixes: tuple[str, ...] = E2E_EDGE_PREFIXES,
) -> dict[str, Any]:
    return {
        **{
            f"edge_site_prefix_{index}": code
            for index, code in enumerate(ordered_edge_site_prefixes(edge_site_prefixes))
        },
        "source_dataset_id": dataset_id,
        "route_id": route_id,
        "active_run_id": run_id,
        "manifest_version": manifest_version,
        "incident_id": incident_id,
        "request_window_start": window.start,
        "request_window_end": window.end,
        "scope_hash": scope_hash,
        "context_hash": context_hash,
    }


def _projection_expressions(
    dataset_id: str, edge_site_prefixes: tuple[str, ...], scope_kind: str | None = None,
) -> tuple[dict[str, str], str]:
    common = {
        "RECORD_KEY": "l.LANDING_KEY",
        "SOURCE_RUN_ID": "l.RUN_ID",
        "MANIFEST_VERSION": "l.MANIFEST_VERSION",
        "SOURCE_DATASET_ID": "l.SOURCE_DATASET_ID",
        "SOURCE_LANDING_KEY": "l.LANDING_KEY",
        "INCIDENT_ID": "l.INCIDENT_ID",
        "REQUEST_WINDOW_START": "l.REQUEST_WINDOW_START",
        "REQUEST_WINDOW_END": "l.REQUEST_WINDOW_END",
        "SCOPE_HASH": "l.SCOPE_HASH",
        "SCOPE_VERSION": "l.SCOPE_VERSION",
        "SCOPE_KIND": "l.SCOPE_KIND",
        "CONTEXT_HASH": "l.CONTEXT_HASH",
        "SOURCE_PAYLOAD_HASH": "l.PAYLOAD_HASH",
        "SOURCE_SCHEMA_HASH": "l.SCHEMA_HASH",
    }
    if dataset_id in {"41000003", "41000001"} and scope_kind == "approved_reference_aggregate":
        grain = REFERENCE_AGGREGATE_GRAINS[dataset_id]
        value_fields = (
            (*grain, "median", "p10", "p90", "poll_count") if dataset_id == "41000003"
            else (*grain, "median", "p16", "p84", "p95", "n")
        )
        return {
            **common,
            "SNAPSHOT_AT_UTC": "l.RETRIEVAL_TIME",
            "REFERENCE_KEY_HASH": _aggregate_reference_key(dataset_id),
            "REFERENCE_TYPE": "l.ROUTE_ID",
            "REFERENCE_VERSION": "l.MANIFEST_VERSION",
            "EFFECTIVE_FROM_UTC": "l.REQUEST_WINDOW_START",
            "EFFECTIVE_TO_UTC": "l.REQUEST_WINDOW_END",
            "REFERENCE_VALUE": _object_expr(value_fields),
            "DEFINITION_VERSION": "l.MANIFEST_VERSION",
        }, ""
    if dataset_id in _SYNTHETIC_DATASET_IDS:
        if scope_kind == "approved_reference_aggregate":
            return {
                **common,
                "SNAPSHOT_AT_UTC": "l.RETRIEVAL_TIME",
                "REFERENCE_KEY_HASH": _aggregate_reference_key(dataset_id),
                "REFERENCE_TYPE": "'baseline_7d'::VARCHAR",
                "REFERENCE_VERSION": "NULL::VARCHAR",
                "EFFECTIVE_FROM_UTC": "NULL::TIMESTAMP_NTZ",
                "EFFECTIVE_TO_UTC": "NULL::TIMESTAMP_NTZ",
                "REFERENCE_VALUE": _object_expr((
                    "scout_id", "sub_type", "tests", "first_test", "last_test",
                    "gap_p50_s", "gap_p95_s", "success_rate",
                )),
                "DEFINITION_VERSION": "NULL::VARCHAR",
            }, ""
        return {
            **common,
            "TEST_TIME_UTC": "l.SOURCE_EVENT_TIME",
            "COLLECTED_AT_UTC": (
                "COALESCE(" + _epoch_ns_expr('l.RAW_PAYLOAD:"collected_at"::VARCHAR')
                + ', TRY_TO_TIMESTAMP_NTZ(l.RAW_PAYLOAD:"collected_at"::VARCHAR))'
            ),
            "SCOUT_ID": 'l.RAW_PAYLOAD:"scout_id"::VARCHAR',
            "SUB_TYPE": 'l.RAW_PAYLOAD:"sub_type"::VARCHAR',
            "STATUS": 'l.RAW_PAYLOAD:"status"::VARCHAR',
            "LATENCY_MS": 'TRY_TO_DOUBLE(l.RAW_PAYLOAD:"latency_ms"::VARCHAR)',
            "RETRIEVED_AT_UTC": "l.RETRIEVAL_TIME",
            "EVENT_TIME_STATUS": "l.SOURCE_EVENT_TIME_STATUS",
        }, ""
    label_entity = (
        'COALESCE(l.RAW_PAYLOAD:"labels"."logical_id"::VARCHAR, '
        'l.RAW_PAYLOAD:"labels"."edge_name"::VARCHAR)'
    )
    label_entity_hash = _hash_expr(label_entity)
    label_edge = 'l.RAW_PAYLOAD:"labels"."edge_name"::VARCHAR'
    label_site_code = _edge_site_code(label_edge, edge_site_prefixes)
    if dataset_id == "41000001":
        return {
            **common,
            "SOURCE_EVENT_TIME_UTC": "l.SOURCE_EVENT_TIME",
            "RETRIEVED_AT_UTC": "l.RETRIEVAL_TIME",
            "ENTITY_KEY_HASH": label_entity_hash,
            "SITE_CODE": label_site_code,
            "METRIC_NAME": 'l.RAW_PAYLOAD:"metric"::VARCHAR',
            "DIRECTION": "NULL::VARCHAR",
            "METRIC_VALUE": 'TRY_TO_DOUBLE(l.RAW_PAYLOAD:"value"::VARCHAR)',
            "UNIT": "NULL::VARCHAR",
            "SAMPLE_COUNT": "NULL::NUMBER(18,0)",
            "MISSING_FLAG": '(l.RAW_PAYLOAD:"value" IS NULL OR IS_NULL_VALUE(l.RAW_PAYLOAD:"value"))',
            "EVENT_TIME_STATUS": "l.SOURCE_EVENT_TIME_STATUS",
            "DEFINITION_VERSION": "NULL::VARCHAR",
        }, ""
    if dataset_id in {"41000009", "41000010"}:
        bucket_end = (
            _epoch_ns_expr('l.RAW_PAYLOAD:"_c_valid_to"::VARCHAR')
            if dataset_id == "41000009"
            else "NULL::TIMESTAMP_NTZ"
        )
        return {
            **common,
            "BUCKET_START_UTC": "l.SOURCE_EVENT_TIME",
            "BUCKET_END_UTC": bucket_end,
            "ENTITY_KEY_HASH": label_entity_hash,
            "SITE_CODE": label_site_code,
            "FEATURE_NAME": 'l.RAW_PAYLOAD:"metric"::VARCHAR',
            "DIRECTION": "NULL::VARCHAR",
            "FEATURE_VALUE": 'TRY_TO_DOUBLE(l.RAW_PAYLOAD:"value"::VARCHAR)',
            "SAMPLE_COUNT": "NULL::NUMBER(18,0)",
            "COVERAGE_VALUE": "NULL::FLOAT",
            "MISSING_FLAG": '(l.RAW_PAYLOAD:"value" IS NULL OR IS_NULL_VALUE(l.RAW_PAYLOAD:"value"))',
            "EVENT_TIME_STATUS": "l.SOURCE_EVENT_TIME_STATUS",
            "DEFINITION_VERSION": "NULL::VARCHAR",
        }, ""
    if dataset_id == "41000003":
        features = ", ".join(f"'{field}', l.RAW_PAYLOAD:\"{field}\"" for field in _WIRELESS_FEATURES)
        lateral = f"CROSS JOIN LATERAL FLATTEN(INPUT => OBJECT_CONSTRUCT_KEEP_NULL({features})) AS f"
        expressions = {
            **common,
            "RECORD_KEY": _hash_expr("CONCAT_WS(CHR(31), l.LANDING_KEY, f.KEY::VARCHAR)"),
            "BUCKET_START_UTC": "l.SOURCE_EVENT_TIME",
            "BUCKET_END_UTC": "NULL::TIMESTAMP_NTZ",
            "ENTITY_KEY_HASH": _hash_expr('l.RAW_PAYLOAD:"site_id"::VARCHAR'),
            "SITE_CODE": 'l.RAW_PAYLOAD:"site_code"::VARCHAR',
            "FEATURE_NAME": "f.KEY::VARCHAR",
            "DIRECTION": "NULL::VARCHAR",
            "FEATURE_VALUE": "TRY_TO_DOUBLE(f.VALUE::VARCHAR)",
            "SAMPLE_COUNT": "NULL::NUMBER(18,0)",
            "COVERAGE_VALUE": "NULL::FLOAT",
            "MISSING_FLAG": "(f.VALUE IS NULL OR IS_NULL_VALUE(f.VALUE))",
            "EVENT_TIME_STATUS": "l.SOURCE_EVENT_TIME_STATUS",
            "DEFINITION_VERSION": "NULL::VARCHAR",
        }
        return expressions, lateral
    if dataset_id in {"41000011", "41000012", "41000014", "41000015"}:
        score_fields = ", ".join(f"'{field}', l.RAW_PAYLOAD:\"{field}\"" for field in _SCORE_FIELDS)
        lateral = f"CROSS JOIN LATERAL FLATTEN(INPUT => OBJECT_CONSTRUCT_KEEP_NULL({score_fields})) AS f"
        expressions = {
            **common,
            "RECORD_KEY": _hash_expr("CONCAT_WS(CHR(31), l.LANDING_KEY, f.KEY::VARCHAR)"),
            "SCORE_TIME_UTC": "l.SOURCE_EVENT_TIME",
            "ENTITY_KEY_HASH": label_entity_hash,
            "SITE_CODE": label_site_code,
            "COMPONENT": 'l.RAW_PAYLOAD:"metric_type"::VARCHAR',
            "TRAFFIC_CLASS": "f.KEY::VARCHAR",
            "SCORE_VALUE": "TRY_TO_DOUBLE(f.VALUE::VARCHAR)",
            "STATE": "NULL::VARCHAR",
            "CONFIDENCE_VALUE": "NULL::FLOAT",
            "GATE": "NULL::VARCHAR",
            "REASON_CODE": "NULL::VARCHAR",
            "EVENT_TIME_STATUS": "l.SOURCE_EVENT_TIME_STATUS",
            "DEFINITION_VERSION": "NULL::VARCHAR",
        }
        return expressions, lateral
    if dataset_id == "41000002":
        return {
            **common,
            "SNAPSHOT_AT_UTC": "l.RETRIEVAL_TIME",
            "ENTITY_KEY_HASH": _hash_expr('COALESCE(l.RAW_PAYLOAD:"id"::VARCHAR, l.RAW_PAYLOAD:"logicalId"::VARCHAR)'),
            "SITE_KEY_HASH": _hash_expr('l.RAW_PAYLOAD:"siteCode"::VARCHAR'),
            "SITE_CODE": _edge_site_code('l.RAW_PAYLOAD:"Name"::VARCHAR', edge_site_prefixes),
            "ENTITY_TYPE": "NULL::VARCHAR",
            "JOIN_METHOD": "'name_prefix'::VARCHAR",
            "JOIN_CONFIDENCE": "NULL::VARCHAR",
            "UNRESOLVED_REASON": "NULL::VARCHAR",
            "EFFECTIVE_FROM_UTC": _epoch_ns_expr('l.RAW_PAYLOAD:"Valid From"::VARCHAR'),
            "EFFECTIVE_TO_UTC": _epoch_ns_expr('l.RAW_PAYLOAD:"Valid To"::VARCHAR'),
        }, ""
    if dataset_id == "41000006":
        return {
            **common,
            "SNAPSHOT_AT_UTC": "l.RETRIEVAL_TIME",
            "ENTITY_KEY_HASH": _hash_expr('COALESCE(l.RAW_PAYLOAD:"id"::VARCHAR, l.RAW_PAYLOAD:"site_code"::VARCHAR)'),
            "SITE_KEY_HASH": _hash_expr('l.RAW_PAYLOAD:"site_code"::VARCHAR'),
            "SITE_CODE": 'l.RAW_PAYLOAD:"site_code"::VARCHAR',
            "ENTITY_TYPE": 'l.RAW_PAYLOAD:"site_type"::VARCHAR',
            "JOIN_METHOD": "'source_site_code'::VARCHAR",
            "JOIN_CONFIDENCE": "NULL::VARCHAR",
            "UNRESOLVED_REASON": "NULL::VARCHAR",
            "EFFECTIVE_FROM_UTC": _epoch_ns_expr('l.RAW_PAYLOAD:"Valid From"::VARCHAR'),
            "EFFECTIVE_TO_UTC": _epoch_ns_expr('l.RAW_PAYLOAD:"Valid To"::VARCHAR'),
        }, ""
    if dataset_id in {"41000008", "41000007", "41000013"}:
        if dataset_id == "41000013":
            key_expr = _hash_expr('l.RAW_PAYLOAD:"path_id"::VARCHAR')
            effective_from = _epoch_ns_expr('l.RAW_PAYLOAD:"_c_valid_from"::VARCHAR')
            effective_to = _epoch_ns_expr('l.RAW_PAYLOAD:"_c_valid_to"::VARCHAR')
            value_fields = (
                "path_id", "Direction", "Metric", "MetricName", "Transactional_Critical", "Transactional_Fair",
                "Video_Critical", "Video_Fair", "Voice_Critical", "Voice_Fair", "_c_valid_from", "_c_valid_to",
            )
        else:
            key_material = (
                "CONCAT_WS(CHR(31), "
                "COALESCE(l.RAW_PAYLOAD:\"MetricName\"::VARCHAR, ''), "
                "COALESCE(l.RAW_PAYLOAD:\"Direction\"::VARCHAR, ''))"
            )
            key_expr = _hash_expr(key_material)
            effective_from = "NULL::TIMESTAMP_NTZ"
            effective_to = "NULL::TIMESTAMP_NTZ"
            value_fields = (
                "Direction", "Metric", "MetricName", "Transactional_Critical", "Transactional_Fair",
                "Video_Critical", "Video_Fair", "Voice_Critical", "Voice_Fair",
            )
        reference_value = _object_expr(value_fields)
        return {
            **common,
            "SNAPSHOT_AT_UTC": "l.RETRIEVAL_TIME",
            "REFERENCE_KEY_HASH": key_expr,
            "REFERENCE_TYPE": "l.SOURCE_DATASET_ID",
            "REFERENCE_VERSION": "NULL::VARCHAR",
            "EFFECTIVE_FROM_UTC": effective_from,
            "EFFECTIVE_TO_UTC": effective_to,
            "REFERENCE_VALUE": reference_value,
            "DEFINITION_VERSION": "NULL::VARCHAR",
        }, ""
    raise ValueError(f"dataset {dataset_id} has no typed projection")


def _aggregate_reference_key(dataset_id: str) -> str:
    key_material = "CONCAT_WS(CHR(31), " + ", ".join(
        f"COALESCE(l.RAW_PAYLOAD:\"{name}\"::VARCHAR, '')" for name in REFERENCE_AGGREGATE_GRAINS[dataset_id]
    ) + ")"
    return _hash_expr(key_material)


def _hash_expr(expression: str) -> str:
    if not isinstance(expression, str):
        raise TypeError("hash input must be a single SQL expression")
    return f"LOWER(SHA2({expression}, 256))"


def ordered_edge_site_prefixes(prefixes: tuple[str, ...]) -> tuple[str, ...]:
    if not prefixes or any(not isinstance(code, str) or not code for code in prefixes):
        raise ValueError("edge site prefixes must be non-empty strings")
    return tuple(sorted(set(prefixes), key=lambda code: (-len(code), code)))


def _edge_site_code(expression: str, prefixes: tuple[str, ...]) -> str:
    branches = " ".join(
        f"WHEN STARTSWITH({expression}, %(edge_site_prefix_{index})s) THEN %(edge_site_prefix_{index})s"
        for index, _ in enumerate(ordered_edge_site_prefixes(prefixes))
    )
    return f"CASE {branches} END"


def _epoch_ns_expr(expression: str) -> str:
    return f"DATEADD(NANOSECOND, TRY_TO_NUMBER({expression}), '1970-01-01'::TIMESTAMP_NTZ)"


def _object_expr(fields: tuple[str, ...]) -> str:
    pairs = ", ".join(f"'{name}', l.RAW_PAYLOAD:\"{name}\"" for name in fields)
    return f"OBJECT_CONSTRUCT_KEEP_NULL({pairs})"
