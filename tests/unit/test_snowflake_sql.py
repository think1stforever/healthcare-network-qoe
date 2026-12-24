import pytest

from observe_ingest.snowflake_sql import (
    LANDING_COLUMNS,
    RUN_INSERT_COLUMNS,
    RUN_UPDATE_COLUMNS,
    build_ingest_run_insert,
    build_ingest_run_update,
    build_landing_batch_merge,
    build_landing_stage_create,
    build_landing_stage_drop,
    build_landing_stage_insert,
)


def test_landing_columns_include_context_and_immutable_payload():
    assert LANDING_COLUMNS == (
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


def test_landing_stage_create_and_insert_are_chunk_based():
    create_sql = build_landing_stage_create("TELEMETRY_STG", "OBSERVE_RAW_LANDING", "QOE_STAGE_R1")
    insert_sql = build_landing_stage_insert("TELEMETRY_STG", "QOE_STAGE_R1")
    assert "CREATE TEMPORARY TABLE TELEMETRY_STG.QOE_STAGE_R1" in create_sql
    assert "WHERE 1 = 0" in create_sql
    assert "INSERT INTO TELEMETRY_STG.QOE_STAGE_R1" in insert_sql
    assert "FLATTEN(INPUT => PARSE_JSON(%(batch_json)s))" in insert_sql
    assert "%(batch_sequence)s" in insert_sql
    assert 'f.value:"raw_payload" AS raw_payload' in insert_sql


def test_landing_batch_merge_is_one_deduplicated_set_based_merge():
    sql = build_landing_batch_merge("TELEMETRY_STG", "OBSERVE_RAW_LANDING", "QOE_STAGE_R1")
    assert "MERGE INTO TELEMETRY_STG.OBSERVE_RAW_LANDING" in sql
    assert "USING (" in sql
    assert "WHERE batch_sequence = %(batch_sequence)s" in sql
    assert "ROW_NUMBER() OVER (PARTITION BY landing_key" in sql
    assert "ON tgt.landing_key = src.landing_key" in sql
    assert "WHEN NOT MATCHED THEN INSERT" in sql
    assert "WHEN MATCHED" not in sql
    assert "%(run_id)s AS run_id" not in sql


def test_landing_stage_builders_reject_unsafe_identifiers():
    with pytest.raises(ValueError):
        build_landing_stage_create("QOE; DROP", "OBSERVE_RAW_LANDING", "QOE_STAGE_R1")
    with pytest.raises(ValueError):
        build_landing_batch_merge("TELEMETRY_STG", "OBSERVE_RAW_LANDING", "X;DROP")
    with pytest.raises(ValueError):
        build_landing_stage_drop("TELEMETRY_STG", "X;DROP")


def test_landing_stage_drop_only_names_the_generated_stage():
    assert (
        build_landing_stage_drop("TELEMETRY_STG", "QOE_STAGE_R1") == "DROP TABLE IF EXISTS TELEMETRY_STG.QOE_STAGE_R1"
    )


def test_build_ingest_run_insert_has_named_context_bindings():
    sql = build_ingest_run_insert("TELEMETRY_STG", "OBSERVE_INGEST_RUN")
    assert "INSERT INTO TELEMETRY_STG.OBSERVE_INGEST_RUN" in sql
    for col in RUN_INSERT_COLUMNS:
        assert col in sql
    for col in ("route_id", "scope_hash", "scope_version", "scope_kind", "context_hash"):
        assert col in RUN_INSERT_COLUMNS


def test_build_ingest_run_insert_uses_select_for_parse_json():
    sql = build_ingest_run_insert("TELEMETRY_STG", "OBSERVE_INGEST_RUN")
    assert "PARSE_JSON(%(raw_manifest)s)" in sql
    assert " SELECT " in sql
    assert " VALUES (" not in sql


def test_build_ingest_run_update_has_named_bindings():
    sql = build_ingest_run_update("TELEMETRY_STG", "OBSERVE_INGEST_RUN")
    assert "UPDATE TELEMETRY_STG.OBSERVE_INGEST_RUN SET" in sql
    for col in RUN_UPDATE_COLUMNS:
        assert col in sql
    assert "WHERE run_id = %(run_id)s" in sql


def test_landing_stage_insert_converts_variant_json_null_to_sql_null():
    sql = build_landing_stage_insert("TELEMETRY_STG", "TEMP_BATCH")
    assert 'CASE WHEN IS_NULL_VALUE(f.value:"incident_id") THEN NULL::VARCHAR' in sql
    assert 'ELSE f.value:"incident_id"::VARCHAR END AS incident_id' in sql


def test_stage_numeric_variant_is_cast_to_string_for_try_conversion():
    from observe_ingest.snowflake_sql import build_landing_stage_insert

    sql = build_landing_stage_insert("TELEMETRY_STG", "TEMP_BATCH")
    assert 'TRY_TO_NUMBER(f.value:"page_index"::VARCHAR)' in sql
