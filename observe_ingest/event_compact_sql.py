from __future__ import annotations

from observe_ingest.snowflake_sql import _NUMBER_COLUMNS, _TIMESTAMP_COLUMNS, LANDING_COLUMNS, _check_ident

EVENT_COMPACT_CONTEXT_FIELDS = (
    "run_id",
    "source_dataset_id",
    "source_dataset_label",
    "request_window_start",
    "request_window_end",
    "manifest_version",
    "route_id",
    "incident_id",
    "scope_hash",
    "scope_version",
    "scope_kind",
    "context_hash",
)
EVENT_COMPACT_ROW_FIELDS = (
    "landing_key",
    "source_event_time",
    "source_event_time_status",
    "retrieval_time",
    "page_index",
    "page_cursor",
    "payload_hash",
    "schema_hash",
    "source_payload_json",
    "source_event_key",
    "source_ordinal",
)
EVENT_COMPACT_STAGE_COLUMNS = (
    *LANDING_COLUMNS,
    "batch_sequence",
    "source_payload_json",
    "source_event_key",
    "source_ordinal",
)
EVENT_COMPACT_MEMBER_COLUMNS = (
    "ingest_run_id",
    "landing_key",
    "payload_hash",
    "source_event_key",
    "source_payload_json",
)


def _variant_string(path: str) -> str:
    return f"CASE WHEN IS_NULL_VALUE({path}) THEN NULL::VARCHAR ELSE {path}::VARCHAR END"


def _landing_value(column: str, *, row_alias: str, envelope_alias: str) -> str:
    if column == "raw_payload":
        return f'PARSE_JSON({row_alias}.value:"source_payload_json"::VARCHAR)'
    if column in EVENT_COMPACT_CONTEXT_FIELDS:
        path = f'{envelope_alias}.envelope:"context":"{column}"'
    else:
        path = f'{row_alias}.value:"{column}"'
    if column in _TIMESTAMP_COLUMNS:
        return f"TRY_TO_TIMESTAMP_NTZ({path}::VARCHAR)"
    if column in _NUMBER_COLUMNS:
        return f"TRY_TO_NUMBER({path}::VARCHAR)"
    return _variant_string(path)


def build_event_compact_stage_create(schema: str, landing_table: str, stage_table: str) -> str:
    for name, value in (("schema", schema), ("landing table", landing_table), ("stage table", stage_table)):
        _check_ident(name, value)
    return (
        f"CREATE TEMPORARY TABLE {schema}.{stage_table} AS "
        f"SELECT landing.*, 0::NUMBER(10,0) AS batch_sequence, "
        "NULL::VARCHAR AS source_payload_json, NULL::VARCHAR AS source_event_key, "
        "0::NUMBER(38,0) AS source_ordinal "
        f"FROM {schema}.{landing_table} AS landing WHERE 1 = 0"
    )


def build_event_compact_stage_insert(schema: str, stage_table: str) -> str:
    _check_ident("schema", schema)
    _check_ident("stage table", stage_table)
    values = [
        f"{_landing_value(column, row_alias='f', envelope_alias='batch')} AS {column}"
        for column in LANDING_COLUMNS
    ]
    values.extend((
        "%(batch_sequence)s AS batch_sequence",
        _variant_string('f.value:"source_payload_json"') + " AS source_payload_json",
        _variant_string('f.value:"source_event_key"') + " AS source_event_key",
        'TRY_TO_NUMBER(f.value:"source_ordinal"::VARCHAR) AS source_ordinal',
    ))
    columns = ", ".join(EVENT_COMPACT_STAGE_COLUMNS)
    projection = ", ".join(values)
    return (
        f"INSERT INTO {schema}.{stage_table} ({columns}) "
        f"SELECT {projection} "
        "FROM (SELECT PARSE_JSON(%(batch_json)s) AS envelope) AS batch, "
        'LATERAL FLATTEN(INPUT => batch.envelope:"rows") AS f'
    )


def build_event_compact_member_insert(schema: str, member_table: str, stage_table: str) -> str:
    for name, value in (("schema", schema), ("member table", member_table), ("stage table", stage_table)):
        _check_ident(name, value)
    columns = ", ".join(EVENT_COMPACT_MEMBER_COLUMNS)
    return "\n".join((
        f"INSERT INTO {schema}.{member_table} ({columns})",
        "SELECT run_id, landing_key, payload_hash, source_event_key, source_payload_json",
        f"FROM {schema}.{stage_table}",
        ("QUALIFY ROW_NUMBER() OVER (PARTITION BY landing_key ORDER BY "
         "source_ordinal, batch_sequence, page_index, retrieval_time) = 1"),
    ))
