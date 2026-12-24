from __future__ import annotations

import re

LANDING_COLUMNS = (
    "run_id",
    "source_dataset_id",
    "source_dataset_label",
    "landing_key",
    "source_event_time",
    "source_event_time_status",
    "retrieval_time",
    "request_window_start",
    "request_window_end",
    "page_index",
    "page_cursor",
    "payload_hash",
    "schema_hash",
    "manifest_version",
    "route_id",
    "incident_id",
    "scope_hash",
    "scope_version",
    "scope_kind",
    "context_hash",
    "raw_payload",
)

RUN_INSERT_COLUMNS = (
    "run_id",
    "manifest_version",
    "raw_manifest",
    "source_dataset_id",
    "route_id",
    "incident_id",
    "request_window_start",
    "request_window_end",
    "scope_hash",
    "scope_version",
    "scope_kind",
    "context_hash",
    "started_at",
    "status",
    "last_watermark_before",
    "notebook_git_sha",
)

RUN_UPDATE_COLUMNS = (
    "status",
    "ended_at",
    "pages_fetched",
    "rows_landed",
    "rows_skipped_duplicate",
    "last_watermark_after",
    "error_class",
    "error_message_redacted",
)

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TIMESTAMP_COLUMNS = frozenset(("source_event_time", "retrieval_time", "request_window_start", "request_window_end"))
_NUMBER_COLUMNS = frozenset(("page_index",))


def _check_ident(name: str, value: str) -> None:
    if not isinstance(value, str) or not _IDENT.fullmatch(value):
        raise ValueError(f"unsafe {name}: {value!r}")


def build_landing_stage_create(schema: str, landing_table: str, stage_table: str) -> str:
    for name, value in (("schema", schema), ("landing table", landing_table), ("stage table", stage_table)):
        _check_ident(name, value)
    return (
        f"CREATE TEMPORARY TABLE {schema}.{stage_table} AS "
        f"SELECT landing.*, 0::NUMBER(10,0) AS BATCH_SEQUENCE "
        f"FROM {schema}.{landing_table} AS landing WHERE 1 = 0"
    )


def build_landing_stage_insert(schema: str, stage_table: str) -> str:
    _check_ident("schema", schema)
    _check_ident("stage table", stage_table)
    selected = []
    for column in LANDING_COLUMNS:
        path = f'f.value:"{column}"'
        if column in _TIMESTAMP_COLUMNS:
            expression = f"TRY_TO_TIMESTAMP_NTZ({path}::VARCHAR)"
        elif column in _NUMBER_COLUMNS:
            expression = f"TRY_TO_NUMBER({path}::VARCHAR)"
        elif column == "raw_payload":
            expression = path
        else:
            expression = f"CASE WHEN IS_NULL_VALUE({path}) THEN NULL::VARCHAR ELSE {path}::VARCHAR END"
        selected.append(f"{expression} AS {column}")
    columns = ", ".join((*LANDING_COLUMNS, "batch_sequence"))
    values = ", ".join(selected)
    return (
        f"INSERT INTO {schema}.{stage_table} ({columns}) "
        f"SELECT {values}, %(batch_sequence)s "
        "FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%(batch_json)s))) AS f"
    )


def build_landing_batch_merge(
    schema: str, landing_table: str, stage_table: str, *, aggregate_grain: tuple[str, ...] = (),
    all_batches: bool = False,
) -> str:
    for name, value in (("schema", schema), ("landing table", landing_table), ("stage table", stage_table)):
        _check_ident(name, value)
    target = f"{schema}.{landing_table}"
    stage = f"{schema}.{stage_table}"
    insert_cols = ", ".join(LANDING_COLUMNS)
    insert_vals = ", ".join(f"src.{column}" for column in LANDING_COLUMNS)
    select_cols = ", ".join(LANDING_COLUMNS)
    match = "tgt.landing_key = src.landing_key"
    if aggregate_grain:
        for name in aggregate_grain:
            _check_ident("aggregate grain", name)
        comparisons = " AND ".join(
            f'tgt.raw_payload:"{name}" IS NOT DISTINCT FROM src.raw_payload:"{name}"'
            for name in aggregate_grain
        )
        match += (
            " OR (tgt.scope_kind = 'approved_reference_aggregate' "
            "AND src.scope_kind = 'approved_reference_aggregate' "
            f"AND tgt.context_hash = src.context_hash AND {comparisons})"
        )
    return "\n".join((
        f"MERGE INTO {target} AS tgt",
        "USING (",
        f"    SELECT {select_cols} FROM {stage}",
        *(("    WHERE batch_sequence = %(batch_sequence)s",) if not all_batches else ()),
        "    QUALIFY ROW_NUMBER() OVER (PARTITION BY landing_key ORDER BY page_index, retrieval_time, run_id) = 1",
        ") AS src",
        f"ON {match}",
        f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})",
    ))


def build_landing_stage_drop(schema: str, stage_table: str) -> str:
    _check_ident("schema", schema)
    _check_ident("stage table", stage_table)
    return f"DROP TABLE IF EXISTS {schema}.{stage_table}"


def build_ingest_run_insert(schema: str, table: str) -> str:
    _check_ident("schema", schema)
    _check_ident("table", table)
    target = f"{schema}.{table}"
    cols = ", ".join(RUN_INSERT_COLUMNS)
    binds = ", ".join(
        "PARSE_JSON(%(raw_manifest)s)" if column == "raw_manifest" else f"%({column})s"
        for column in RUN_INSERT_COLUMNS
    )
    return f"INSERT INTO {target} ({cols}) SELECT {binds}"


def build_ingest_run_update(schema: str, table: str) -> str:
    _check_ident("schema", schema)
    _check_ident("table", table)
    target = f"{schema}.{table}"
    sets = ", ".join(f"{column} = %({column})s" for column in RUN_UPDATE_COLUMNS)
    return f"UPDATE {target} SET {sets} WHERE run_id = %(run_id)s"


FEATURE_COMMON_COLUMNS = (
    "incident_id", "bucket_start_utc", "bucket_end_utc", "tick_end_utc", "replay_mode",
    "arrival_cutoff_utc", "feature_version", "opal_sha256", "feature_materialization_id",
    "source_dataset_ids", "scope_hash", "context_hash", "created_at_utc",
)
FEATURE_JSON_TYPES = {
    "incident_id": "VARCHAR", "bucket_start_utc": "TIMESTAMP_NTZ", "bucket_end_utc": "TIMESTAMP_NTZ",
    "tick_end_utc": "TIMESTAMP_NTZ", "replay_mode": "VARCHAR", "arrival_cutoff_utc": "TIMESTAMP_NTZ",
    "feature_version": "VARCHAR", "opal_sha256": "VARCHAR", "feature_materialization_id": "VARCHAR",
    "source_dataset_ids": "ARRAY", "scope_hash": "VARCHAR", "context_hash": "VARCHAR",
    "created_at_utc": "TIMESTAMP_NTZ", "prefix_counts": "VARIANT", "link_up": "BOOLEAN",
    "link_silent": "BOOLEAN", "state_prefix": "VARCHAR", "site_code": "VARCHAR",
    "edge_id": "VARCHAR", "link_id": "VARCHAR", "path_id": "VARCHAR", "scout_id": "VARCHAR",
    "source_family": "VARCHAR", "sub_type": "VARCHAR", "latest_poll_outcome": "VARCHAR",
    "reference_policy": "VARCHAR", "reference_as_of_utc": "TIMESTAMP_NTZ",
    "last_success_ts_utc": "TIMESTAMP_NTZ", "last_test_time_utc": "TIMESTAMP_NTZ",
    "last_collected_at_utc": "TIMESTAMP_NTZ",
}
FEATURE_LINEAGE_COLUMNS = (
    "feature_materialization_id", "feature_table", "feature_version", "opal_sha256",
    "feature_context_hash", "source_dataset_id", "route", "source_ordinal", "scope_kind",
    "scope_version", "scope_hash", "context_hash", "ingest_run_id", "created_at_utc", "source_detail",
)
FEATURE_MATERIALIZATION_COLUMNS = (
    "feature_materialization_id", "feature_table", "feature_version", "opal_sha256",
    "feature_context_hash", "replay_mode", "window_start_utc", "window_end_utc", "ingest_run_id",
    "status", "started_at_utc", "completed_at_utc", "row_count", "row_set_hash",
)


def _feature_json_expr(column: str) -> str:
    json_path = f'f.value:"{column}"'
    kind = FEATURE_JSON_TYPES.get(column)
    if kind is None:
        if column.endswith("_value_present") or column in {"link_up", "link_silent"}:
            kind = "BOOLEAN"
        elif column.lower().endswith(("_utc", "_time")):
            kind = "TIMESTAMP_NTZ"
        elif column == "client_data_usage_bytes":
            kind = "NUMBER(20,0)"
        elif column.startswith("n_") or column.endswith(("_count", "_samples", "_age_s", "_s")) or column in {
            "age_s", "reporters_24h", "stale_count", "stale_prefix_count", "unresolved_prefix_stale_count",
            "ap_device_count", "ap_device_good_health_count", "client_count", "client_health_good_count",
            "wireless_client_count", "wireless_client_good_health_count", "issue_count", "p1_issue_count",
            "p2_issue_count", "network_device_count", "network_device_good_health_count",
        }:
            kind = "NUMBER"
        elif (
            column.endswith(("_pct", "_share", "_ms"))
            or "_pkts_" in column
            or column.startswith(("rx_", "tx_"))
            and any(tag in column for tag in ("_p50", "_p95", "_max", "_health_pct"))
        ):
            kind = "FLOAT"
        else:
            kind = "VARCHAR"
    if kind == "ARRAY":
        return f"{json_path}::ARRAY"
    if kind == "TIMESTAMP_NTZ":
        return f"{json_path}::TIMESTAMP_NTZ"
    if kind == "FLOAT":
        return f"{json_path}::FLOAT"
    if kind in {"NUMBER", "NUMBER(20,0)"}:
        return f"{json_path}::{kind}"
    if kind == "BOOLEAN":
        return f"{json_path}::BOOLEAN"
    if kind == "VARIANT":
        return f"IFF(IS_NULL_VALUE({json_path}), NULL, {json_path})"
    return f"CASE WHEN IS_NULL_VALUE({json_path}) THEN NULL::VARCHAR ELSE {json_path}::VARCHAR END"


def build_feature_batch_merge(
    table: str, columns: tuple[str, ...], key_columns: tuple[str, ...], stage_table: str = "QOE_FEATURE_STAGE"
) -> str:
    _check_ident("feature table", table)
    _check_ident("feature stage table", stage_table)
    if not columns or not key_columns or not set(key_columns).issubset(columns):
        raise ValueError("feature merge requires columns and declared key columns")
    for column in columns:
        _check_ident("feature column", column)
    for column in key_columns:
        _check_ident("feature key", column)
    target = f"TELEMETRY_STG.{table}"
    stage = f"TELEMETRY_STG.{stage_table}"
    col_sql = ", ".join(columns)
    src_sql = ", ".join(f"src.{column}" for column in columns)
    on_sql = " AND ".join(
        f"tgt.{column} IS NOT DISTINCT FROM src.{column}" for column in key_columns
    )
    update_columns = tuple(column for column in columns if column not in key_columns)
    update_sql = ", ".join(f"{column} = src.{column}" for column in update_columns)
    key_sql = ", ".join(key_columns)
    return "\n".join((
        f"MERGE INTO {target} tgt",
        f"USING (SELECT {col_sql} FROM {stage} WHERE batch_sequence = %(batch_sequence)s "
        f"QUALIFY ROW_NUMBER() OVER (PARTITION BY {key_sql} ORDER BY batch_sequence) = 1) src",
        f"ON {on_sql}",
        f"WHEN MATCHED THEN UPDATE SET {update_sql}",
        f"WHEN NOT MATCHED THEN INSERT ({col_sql}) VALUES ({src_sql})",
    ))


def build_feature_stage_insert(columns: tuple[str, ...], stage_table: str = "QOE_FEATURE_STAGE") -> str:
    _check_ident("feature stage table", stage_table)
    if not columns:
        raise ValueError("feature stage requires columns")
    for column in columns:
        _check_ident("feature column", column)
    expressions = ", ".join(f"{_feature_json_expr(column)} AS {column}" for column in columns)
    col_sql = ", ".join(columns)
    return (
        f"INSERT INTO TELEMETRY_STG.{stage_table} ({col_sql}, batch_sequence) "
        f"SELECT {expressions}, %(batch_sequence)s FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%(batch_json)s))) f"
    )


def build_feature_lineage_merge() -> str:
    columns = FEATURE_LINEAGE_COLUMNS
    keys = (
        "feature_materialization_id", "source_dataset_id", "route", "scope_kind",
        "scope_version", "scope_hash", "context_hash",
    )
    col_sql = ", ".join(columns)
    values = ", ".join(
        f"PARSE_JSON(%({column})s) AS {column}" if column == "source_detail"
        else f"%({column})s AS {column}"
        for column in columns
    )
    on_sql = " AND ".join(f"target.{column} = source.{column}" for column in keys)
    updates = ", ".join(
        f"{column} = source.{column}" for column in columns if column not in keys
    )
    return "\n".join((
        "MERGE INTO TELEMETRY_STG.QOE_FEAT_SOURCE_LINEAGE target",
        f"USING (SELECT {values}) source",
        f"ON {on_sql}",
        f"WHEN MATCHED THEN UPDATE SET {updates}",
        f"WHEN NOT MATCHED THEN INSERT ({col_sql}) VALUES ({', '.join(f'source.{column}' for column in columns)})",
    ))


def build_feature_materialization_merge() -> str:
    columns = FEATURE_MATERIALIZATION_COLUMNS
    key = "feature_materialization_id"
    col_sql = ", ".join(columns)
    values = ", ".join(f"%({column})s AS {column}" for column in columns)
    updates = ", ".join(f"{column} = source.{column}" for column in columns if column != key)
    return "\n".join((
        "MERGE INTO TELEMETRY_STG.QOE_FEAT_MATERIALIZATION target",
        f"USING (SELECT {values}) source",
        f"ON target.{key} = source.{key}",
        f"WHEN MATCHED AND target.status = 'STARTED' THEN UPDATE SET {updates}",
        f"WHEN NOT MATCHED THEN INSERT ({col_sql}) VALUES ({', '.join(f'source.{column}' for column in columns)})",
    ))


def build_feature_stage_create(table: str, stage_table: str) -> str:
    _check_ident("feature table", table)
    _check_ident("feature stage table", stage_table)
    return (
        f"CREATE TEMPORARY TABLE TELEMETRY_STG.{stage_table} AS "
        f"SELECT target.*, 0::NUMBER(10,0) AS BATCH_SEQUENCE "
        f"FROM TELEMETRY_STG.{table} target WHERE 1 = 0"
    )


def build_feature_stage_drop(stage_table: str) -> str:
    _check_ident("feature stage table", stage_table)
    return f"DROP TABLE IF EXISTS TELEMETRY_STG.{stage_table}"


FEATURE_ROW_SET_HASH_AGGREGATE = (
    "COALESCE(SHA2(TO_VARCHAR(ARRAY_AGG(F.CANONICAL_ROW_JSON) "
    "WITHIN GROUP (ORDER BY F.CANONICAL_ROW_JSON)),256),SHA2('[]',256))"
)
FEATURE_CANONICAL_ROW_EXPRESSIONS = {
    "QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M": (
        "'age_s', F.AGE_S, 'arrival_cutoff_utc', IFF(F.ARRIVAL_CUTOFF_UTC IS NULL,NULL,TO_CHAR(F.ARRIVAL_CUTO"
        'FF_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'bucket_end_utc\', IFF(F.BUCKET_END_UTC IS NULL,NULL,TO_CH'
        'AR(F.BUCKET_END_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'bucket_start_utc\', IFF(F.BUCKET_START_UTC I'
        'S NULL,NULL,TO_CHAR(F.BUCKET_START_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'context_hash\', F.CONTEXT'
        "_HASH, 'edge_id', F.EDGE_ID, 'feature_materialization_id', F.FEATURE_MATERIALIZATION_ID, 'feature_ve"
        "rsion', F.FEATURE_VERSION, 'incident_id', F.INCIDENT_ID, 'last_success_ts_utc', IFF(F.LAST_SUCCESS_T"
        'S_UTC IS NULL,NULL,TO_CHAR(F.LAST_SUCCESS_TS_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'latest_poll_ou'
        "tcome', F.LATEST_POLL_OUTCOME, 'n_null_placeholder_rows', F.N_NULL_PLACEHOLDER_ROWS, 'n_success_poll"
        "s', F.N_SUCCESS_POLLS, 'opal_sha256', F.OPAL_SHA256, 'reference_as_of_utc', IFF(F.REFERENCE_AS_OF_UT"
        'C IS NULL,NULL,TO_CHAR(F.REFERENCE_AS_OF_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'reference_policy\','
        " F.REFERENCE_POLICY, 'replay_mode', F.REPLAY_MODE, 'scope_hash', F.SCOPE_HASH, 'site_code', F.SITE_C"
        "ODE, 'source_dataset_ids', F.SOURCE_DATASET_IDS, 'state_prefix', F.STATE_PREFIX, 'tick_end_utc', IFF"
        '(F.TICK_END_UTC IS NULL,NULL,TO_CHAR(F.TICK_END_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\'))'
    ),
    "QOE_FEAT_SDWAN_LINK_5M": (
        "'arrival_cutoff_utc', IFF(F.ARRIVAL_CUTOFF_UTC IS NULL,NULL,TO_CHAR(F.ARRIVAL_CUTOFF_UTC,'YYYY-MM-DD"
        '"T"HH24:MI:SS.FF6"Z"\')), \'bucket_end_utc\', IFF(F.BUCKET_END_UTC IS NULL,NULL,TO_CHAR(F.BUCKET_END_UT'
        'C,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'bucket_start_utc\', IFF(F.BUCKET_START_UTC IS NULL,NULL,TO_CHA'
        'R(F.BUCKET_START_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'context_hash\', F.CONTEXT_HASH, \'edge_id\', '
        "F.EDGE_ID, 'feature_materialization_id', F.FEATURE_MATERIALIZATION_ID, 'feature_version', F.FEATURE_"
        "VERSION, 'incident_id', F.INCIDENT_ID, 'jitter_max_ms', F.JITTER_MAX_MS, 'jitter_p50_ms', F.JITTER_P"
        "50_MS, 'jitter_p95_ms', F.JITTER_P95_MS, 'latency_max_ms', F.LATENCY_MAX_MS, 'latency_p50_ms', F.LAT"
        "ENCY_P50_MS, 'latency_p95_ms', F.LATENCY_P95_MS, 'link_id', F.LINK_ID, 'link_silent', F.LINK_SILENT,"
        " 'link_up', F.LINK_UP, 'loss_max_pct', F.LOSS_MAX_PCT, 'loss_p50_pct', F.LOSS_P50_PCT, 'loss_p95_pct"
        "', F.LOSS_P95_PCT, 'loss_pkts_max', F.LOSS_PKTS_MAX, 'loss_pkts_p50', F.LOSS_PKTS_P50, 'loss_pkts_p9"
        "5', F.LOSS_PKTS_P95, 'n_jitter_samples', F.N_JITTER_SAMPLES, 'n_latency_samples', F.N_LATENCY_SAMPLE"
        "S, 'n_link_success_polls', F.N_LINK_SUCCESS_POLLS, 'n_loss_samples', F.N_LOSS_SAMPLES, 'opal_sha256'"
        ", F.OPAL_SHA256, 'reference_as_of_utc', IFF(F.REFERENCE_AS_OF_UTC IS NULL,NULL,TO_CHAR(F.REFERENCE_A"
        'S_OF_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'reference_policy\', F.REFERENCE_POLICY, \'replay_mode\', '
        "F.REPLAY_MODE, 'scope_hash', F.SCOPE_HASH, 'site_code', F.SITE_CODE, 'source_dataset_ids', F.SOURCE_"
        'DATASET_IDS, \'tick_end_utc\', IFF(F.TICK_END_UTC IS NULL,NULL,TO_CHAR(F.TICK_END_UTC,\'YYYY-MM-DD"T"HH'
        '24:MI:SS.FF6"Z"\'))'
    ),
    "QOE_FEAT_SDWAN_PATH_5M": (
        "'arrival_cutoff_utc', IFF(F.ARRIVAL_CUTOFF_UTC IS NULL,NULL,TO_CHAR(F.ARRIVAL_CUTOFF_UTC,'YYYY-MM-DD"
        '"T"HH24:MI:SS.FF6"Z"\')), \'bucket_end_utc\', IFF(F.BUCKET_END_UTC IS NULL,NULL,TO_CHAR(F.BUCKET_END_UT'
        'C,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'bucket_start_utc\', IFF(F.BUCKET_START_UTC IS NULL,NULL,TO_CHA'
        'R(F.BUCKET_START_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'context_hash\', F.CONTEXT_HASH, \'edge_id\', '
        "F.EDGE_ID, 'feature_materialization_id', F.FEATURE_MATERIALIZATION_ID, 'feature_version', F.FEATURE_"
        "VERSION, 'incident_id', F.INCIDENT_ID, 'n_rx_jitter_samples', F.N_RX_JITTER_SAMPLES, 'n_rx_latency_s"
        "amples', F.N_RX_LATENCY_SAMPLES, 'n_rx_loss_samples', F.N_RX_LOSS_SAMPLES, 'n_tx_jitter_samples', F."
        "N_TX_JITTER_SAMPLES, 'n_tx_latency_samples', F.N_TX_LATENCY_SAMPLES, 'n_tx_loss_samples', F.N_TX_LOS"
        "S_SAMPLES, 'opal_sha256', F.OPAL_SHA256, 'path_id', F.PATH_ID, 'reference_as_of_utc', IFF(F.REFERENC"
        'E_AS_OF_UTC IS NULL,NULL,TO_CHAR(F.REFERENCE_AS_OF_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'referenc'
        "e_policy', F.REFERENCE_POLICY, 'replay_mode', F.REPLAY_MODE, 'rx_jitter_age_s', F.RX_JITTER_AGE_S, '"
        "rx_jitter_latest_value_ts_utc', IFF(F.RX_JITTER_LATEST_VALUE_TS_UTC IS NULL,NULL,TO_CHAR(F.RX_JITTER"
        '_LATEST_VALUE_TS_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'rx_jitter_max_ms\', F.RX_JITTER_MAX_MS, \'rx'
        "_jitter_p50_ms', F.RX_JITTER_P50_MS, 'rx_jitter_p95_ms', F.RX_JITTER_P95_MS, 'rx_jitter_value_presen"
        "t', F.RX_JITTER_VALUE_PRESENT, 'rx_latency_age_s', F.RX_LATENCY_AGE_S, 'rx_latency_latest_value_ts_u"
        "tc', IFF(F.RX_LATENCY_LATEST_VALUE_TS_UTC IS NULL,NULL,TO_CHAR(F.RX_LATENCY_LATEST_VALUE_TS_UTC,'YYY"
        'Y-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'rx_latency_max_ms\', F.RX_LATENCY_MAX_MS, \'rx_latency_p50_ms\', F.RX_'
        "LATENCY_P50_MS, 'rx_latency_p95_ms', F.RX_LATENCY_P95_MS, 'rx_latency_value_present', F.RX_LATENCY_V"
        "ALUE_PRESENT, 'rx_loss_age_s', F.RX_LOSS_AGE_S, 'rx_loss_latest_value_ts_utc', IFF(F.RX_LOSS_LATEST_"
        'VALUE_TS_UTC IS NULL,NULL,TO_CHAR(F.RX_LOSS_LATEST_VALUE_TS_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), '
        "'rx_loss_max_pct', F.RX_LOSS_MAX_PCT, 'rx_loss_p50_pct', F.RX_LOSS_P50_PCT, 'rx_loss_p95_pct', F.RX_"
        "LOSS_P95_PCT, 'rx_loss_pkts_max', F.RX_LOSS_PKTS_MAX, 'rx_loss_pkts_p50', F.RX_LOSS_PKTS_P50, 'rx_lo"
        "ss_pkts_p95', F.RX_LOSS_PKTS_P95, 'rx_loss_value_present', F.RX_LOSS_VALUE_PRESENT, 'scope_hash', F."
        "SCOPE_HASH, 'site_code', F.SITE_CODE, 'source_dataset_ids', F.SOURCE_DATASET_IDS, 'tick_end_utc', IF"
        'F(F.TICK_END_UTC IS NULL,NULL,TO_CHAR(F.TICK_END_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'tx_jitter_'
        "age_s', F.TX_JITTER_AGE_S, 'tx_jitter_latest_value_ts_utc', IFF(F.TX_JITTER_LATEST_VALUE_TS_UTC IS N"
        'ULL,NULL,TO_CHAR(F.TX_JITTER_LATEST_VALUE_TS_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'tx_jitter_max_'
        "ms', F.TX_JITTER_MAX_MS, 'tx_jitter_p50_ms', F.TX_JITTER_P50_MS, 'tx_jitter_p95_ms', F.TX_JITTER_P95"
        "_MS, 'tx_jitter_value_present', F.TX_JITTER_VALUE_PRESENT, 'tx_latency_age_s', F.TX_LATENCY_AGE_S, '"
        "tx_latency_latest_value_ts_utc', IFF(F.TX_LATENCY_LATEST_VALUE_TS_UTC IS NULL,NULL,TO_CHAR(F.TX_LATE"
        'NCY_LATEST_VALUE_TS_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'tx_latency_max_ms\', F.TX_LATENCY_MAX_MS'
        ", 'tx_latency_p50_ms', F.TX_LATENCY_P50_MS, 'tx_latency_p95_ms', F.TX_LATENCY_P95_MS, 'tx_latency_va"
        "lue_present', F.TX_LATENCY_VALUE_PRESENT, 'tx_loss_age_s', F.TX_LOSS_AGE_S, 'tx_loss_latest_value_ts"
        "_utc', IFF(F.TX_LOSS_LATEST_VALUE_TS_UTC IS NULL,NULL,TO_CHAR(F.TX_LOSS_LATEST_VALUE_TS_UTC,'YYYY-MM"
        '-DD"T"HH24:MI:SS.FF6"Z"\')), \'tx_loss_max_pct\', F.TX_LOSS_MAX_PCT, \'tx_loss_p50_pct\', F.TX_LOSS_P50_P'
        "CT, 'tx_loss_p95_pct', F.TX_LOSS_P95_PCT, 'tx_loss_pkts_max', F.TX_LOSS_PKTS_MAX, 'tx_loss_pkts_p50'"
        ", F.TX_LOSS_PKTS_P50, 'tx_loss_pkts_p95', F.TX_LOSS_PKTS_P95, 'tx_loss_value_present', F.TX_LOSS_VAL"
        'UE_PRESENT'
    ),
    "QOE_FEAT_WIRELESS_SITE_5M": (
        "'ap_device_count', F.AP_DEVICE_COUNT, 'ap_device_good_health_count', F.AP_DEVICE_GOOD_HEALTH_COUNT, "
        "'arrival_cutoff_utc', IFF(F.ARRIVAL_CUTOFF_UTC IS NULL,NULL,TO_CHAR(F.ARRIVAL_CUTOFF_UTC,'YYYY-MM-DD"
        '"T"HH24:MI:SS.FF6"Z"\')), \'bucket_end_utc\', IFF(F.BUCKET_END_UTC IS NULL,NULL,TO_CHAR(F.BUCKET_END_UT'
        'C,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'bucket_start_utc\', IFF(F.BUCKET_START_UTC IS NULL,NULL,TO_CHA'
        'R(F.BUCKET_START_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'client_count\', F.CLIENT_COUNT, \'client_dat'
        "a_usage_bytes', F.CLIENT_DATA_USAGE_BYTES, 'client_health_good_count', F.CLIENT_HEALTH_GOOD_COUNT, '"
        "client_health_pct', F.CLIENT_HEALTH_PCT, 'context_hash', F.CONTEXT_HASH, 'feature_materialization_id"
        "', F.FEATURE_MATERIALIZATION_ID, 'feature_version', F.FEATURE_VERSION, 'incident_id', F.INCIDENT_ID,"
        " 'issue_count', F.ISSUE_COUNT, 'n_site_samples', F.N_SITE_SAMPLES, 'network_device_count', F.NETWORK"
        "_DEVICE_COUNT, 'network_device_good_health_count', F.NETWORK_DEVICE_GOOD_HEALTH_COUNT, 'opal_sha256'"
        ", F.OPAL_SHA256, 'p1_issue_count', F.P1_ISSUE_COUNT, 'p2_issue_count', F.P2_ISSUE_COUNT, 'replay_mod"
        "e', F.REPLAY_MODE, 'scope_hash', F.SCOPE_HASH, 'site_code', F.SITE_CODE, 'source_dataset_ids', F.SOU"
        'RCE_DATASET_IDS, \'tick_end_utc\', IFF(F.TICK_END_UTC IS NULL,NULL,TO_CHAR(F.TICK_END_UTC,\'YYYY-MM-DD"'
        'T"HH24:MI:SS.FF6"Z"\')), \'wireless_client_count\', F.WIRELESS_CLIENT_COUNT, \'wireless_client_good_heal'
        "th_count', F.WIRELESS_CLIENT_GOOD_HEALTH_COUNT, 'wireless_client_health_pct', F.WIRELESS_CLIENT_HEAL"
        'TH_PCT'
    ),
    "QOE_FEAT_CONTROLUP_TEST_5M": (
        "'arrival_cutoff_utc', IFF(F.ARRIVAL_CUTOFF_UTC IS NULL,NULL,TO_CHAR(F.ARRIVAL_CUTOFF_UTC,'YYYY-MM-DD"
        '"T"HH24:MI:SS.FF6"Z"\')), \'bucket_end_utc\', IFF(F.BUCKET_END_UTC IS NULL,NULL,TO_CHAR(F.BUCKET_END_UT'
        'C,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'bucket_start_utc\', IFF(F.BUCKET_START_UTC IS NULL,NULL,TO_CHA'
        'R(F.BUCKET_START_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'context_hash\', F.CONTEXT_HASH, \'duration_p'
        "50_ms', F.DURATION_P50_MS, 'duration_p95_ms', F.DURATION_P95_MS, 'feature_materialization_id', F.FEA"
        "TURE_MATERIALIZATION_ID, 'feature_version', F.FEATURE_VERSION, 'incident_id', F.INCIDENT_ID, 'last_c"
        "ollected_at_utc', IFF(F.LAST_COLLECTED_AT_UTC IS NULL,NULL,TO_CHAR(F.LAST_COLLECTED_AT_UTC,'YYYY-MM-"
        'DD"T"HH24:MI:SS.FF6"Z"\')), \'last_test_time_utc\', IFF(F.LAST_TEST_TIME_UTC IS NULL,NULL,TO_CHAR(F.LAS'
        'T_TEST_TIME_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'login_duration_p50_ms\', F.LOGIN_DURATION_P50_MS'
        ", 'login_duration_p95_ms', F.LOGIN_DURATION_P95_MS, 'n_duration_samples', F.N_DURATION_SAMPLES, 'n_f"
        "ail', F.N_FAIL, 'n_other', F.N_OTHER, 'n_success', F.N_SUCCESS, 'opal_sha256', F.OPAL_SHA256, 'query"
        "_duration_p50_ms', F.QUERY_DURATION_P50_MS, 'query_duration_p95_ms', F.QUERY_DURATION_P95_MS, 'repla"
        "y_mode', F.REPLAY_MODE, 'scope_hash', F.SCOPE_HASH, 'scout_id', F.SCOUT_ID, 'site_code', F.SITE_CODE"
        ", 'source_dataset_ids', F.SOURCE_DATASET_IDS, 'sub_type', F.SUB_TYPE, 'tick_end_utc', IFF(F.TICK_END"
        '_UTC IS NULL,NULL,TO_CHAR(F.TICK_END_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\'))'
    ),
    "QOE_FEAT_COLLECTOR_GUARD_5M": (
        "'arrival_cutoff_utc', IFF(F.ARRIVAL_CUTOFF_UTC IS NULL,NULL,TO_CHAR(F.ARRIVAL_CUTOFF_UTC,'YYYY-MM-DD"
        '"T"HH24:MI:SS.FF6"Z"\')), \'bucket_end_utc\', IFF(F.BUCKET_END_UTC IS NULL,NULL,TO_CHAR(F.BUCKET_END_UT'
        'C,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'bucket_start_utc\', IFF(F.BUCKET_START_UTC IS NULL,NULL,TO_CHA'
        'R(F.BUCKET_START_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')), \'context_hash\', F.CONTEXT_HASH, \'feature_ma'
        "terialization_id', F.FEATURE_MATERIALIZATION_ID, 'feature_version', F.FEATURE_VERSION, 'incident_id'"
        ", F.INCIDENT_ID, 'largest_prefix_stale_share', F.LARGEST_PREFIX_STALE_SHARE, 'opal_sha256', F.OPAL_S"
        "HA256, 'prefix_counts', F.PREFIX_COUNTS, 'replay_mode', F.REPLAY_MODE, 'reporters_24h', F.REPORTERS_"
        "24H, 'scope_hash', F.SCOPE_HASH, 'source_dataset_ids', F.SOURCE_DATASET_IDS, 'source_family', F.SOUR"
        "CE_FAMILY, 'stale_count', F.STALE_COUNT, 'stale_prefix_count', F.STALE_PREFIX_COUNT, 'stale_share', "
        'F.STALE_SHARE, \'tick_end_utc\', IFF(F.TICK_END_UTC IS NULL,NULL,TO_CHAR(F.TICK_END_UTC,\'YYYY-MM-DD"T"'
        'HH24:MI:SS.FF6"Z"\')), \'unresolved_prefix_stale_count\', F.UNRESOLVED_PREFIX_STALE_COUNT'
    ),
    "QOE_FEAT_SDWAN_EDGE_QUALITY_5M": (
        "'arrival_cutoff_utc',IFF(F.ARRIVAL_CUTOFF_UTC IS NULL,NULL,TO_CHAR(F.ARRIVAL_CUT"
        'OFF_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')),\'avg_jitter_ms\',F.AVG_JITTER_MS,\'avg_'
        "latency_ms',F.AVG_LATENCY_MS,'bucket_end_utc',IFF(F.BUCKET_END_UTC IS NULL,NULL,"
        'TO_CHAR(F.BUCKET_END_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')),\'bucket_start_utc\',I'
        'FF(F.BUCKET_START_UTC IS NULL,NULL,TO_CHAR(F.BUCKET_START_UTC,\'YYYY-MM-DD"T"HH24'
        ':MI:SS.FF6"Z"\')),\'context_hash\',F.CONTEXT_HASH,\'direction\',F.DIRECTION,\'edge_id\''
        ",F.EDGE_ID,'feature_materialization_id',F.FEATURE_MATERIALIZATION_ID,'feature_ve"
        "rsion',F.FEATURE_VERSION,'incident_id',F.INCIDENT_ID,'lost_pkts_sum',F.LOST_PKTS"
        "_SUM,'n_jitter_samples',F.N_JITTER_SAMPLES,'n_latency_samples',F.N_LATENCY_SAMPL"
        "ES,'n_loss_samples',F.N_LOSS_SAMPLES,'opal_sha256',F.OPAL_SHA256,'reference_as_o"
        "f_utc',IFF(F.REFERENCE_AS_OF_UTC IS NULL,NULL,TO_CHAR(F.REFERENCE_AS_OF_UTC,'YYY"
        'Y-MM-DD"T"HH24:MI:SS.FF6"Z"\')),\'reference_policy\',F.REFERENCE_POLICY,\'replay_mod'
        "e',F.REPLAY_MODE,'scope_hash',F.SCOPE_HASH,'site_code',F.SITE_CODE,'source_datas"
        "et_ids',F.SOURCE_DATASET_IDS,'state_prefix',F.STATE_PREFIX,'tick_end_utc',IFF(F."
        'TICK_END_UTC IS NULL,NULL,TO_CHAR(F.TICK_END_UTC,\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"'
        "'))"
    ),
}


def build_feature_row_set_verification_query(
    table: str, source_table: str | None = None, *, stage_batch_sequence: int | None = None
) -> str:
    _check_ident("feature table", table)
    if source_table is not None:
        _check_ident("feature source table", source_table)
    source = source_table or table
    where = "F.FEATURE_MATERIALIZATION_ID = %(feature_materialization_id)s"
    if stage_batch_sequence is not None:
        if source_table is None or type(stage_batch_sequence) is not int or stage_batch_sequence < 0:
            raise ValueError("staged verification requires a source stage and nonnegative batch sequence")
        where += f" AND F.BATCH_SEQUENCE = {stage_batch_sequence}"
    try:
        expression = FEATURE_CANONICAL_ROW_EXPRESSIONS[table]
    except KeyError:
        raise ValueError("feature table has no canonical row expression") from None
    return "\n".join((
        f"WITH CANONICAL_ROWS AS (SELECT TO_VARCHAR(OBJECT_CONSTRUCT_KEEP_NULL({expression})) AS CANONICAL_ROW_JSON "
        f"FROM TELEMETRY_STG.{source} F WHERE {where})",
        "SELECT COUNT(F.CANONICAL_ROW_JSON) AS ROW_COUNT, "
        + FEATURE_ROW_SET_HASH_AGGREGATE
        + " AS ROW_SET_HASH FROM CANONICAL_ROWS F",
    ))
