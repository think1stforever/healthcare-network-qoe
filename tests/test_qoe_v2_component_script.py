import re
from pathlib import Path

ROOT = Path(__file__).parents[1]
SCRIPT = ROOT / "db/migrations/R__QOE_V2_60_components.sql"
FIXTURE = ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_60.sql"


def assert_tokens(text, tokens):
    assert all(token in text for token in tokens)


def test_component_script_owns_repeatable_ddl_and_tick_stage():
    sql = SCRIPT.read_text().upper()
    assert_tokens(sql, (
        "CREATE TABLE IF NOT EXISTS QOE_V2_COMPONENT_REGISTRY",
        "CREATE TABLE IF NOT EXISTS QOE_V2_COMPONENT_SCORE",
        "CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_COMPONENTS(P_RUN_KEY VARCHAR, P_TICK_END_UTC TIMESTAMP_NTZ)",
        "RETURNS VARIANT", "DELETE FROM QOE_V2_COMPONENT_SCORE", "TICK_END_UTC = :P_TICK_END_UTC",
        "EXCEPTION", "WHEN OTHER THEN",
    ))
    assert "MERGE INTO" not in sql
    assert "QOE_V2_REPLAY_TICK" not in sql
    assert sql.index("DECISION 116") < sql.index("DELETE FROM QOE_V2_COMPONENT_SCORE") < sql.index("LET V_RUN_CONTEXT")
    assert not re.search(r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:VIEW|FUNCTION|TASK)\b", sql)


def test_component_stage_reads_only_run_bound_feature_and_reference_inputs():
    sql = SCRIPT.read_text().upper()
    assert_tokens(sql, (
        "QOE_V2_INPUT_BINDING", "QOE_V2_RUN_FEATURE_SOURCE", "QOE_V2_RUN_SOURCE",
        "FEAT_SOURCE_LINEAGE", "IDENTIFIER(:V_WIRELESS_TABLE)", "IDENTIFIER(:V_REFERENCE_TABLE)",
        "IDENTIFIER(:V_LINEAGE_TABLE)", "FEATURE_MATERIALIZATION_ID", "FEATURE_CONTEXT_HASH", "INGEST_RUN_ID",
        "RS.SOURCE_RUN_ID = REF.SOURCE_RUN_ID", "RS.ROUTE_ID = REF.REFERENCE_TYPE",
    ))
    assert not re.search(r"\b(?:FROM|JOIN)\s+(?:HEALTH_OPS_DB\.)?STG_OBSERVE\.QOE_FEAT_", sql)
    assert not re.search(r"\b(?:FROM|JOIN)\s+QOE_FEAT_", sql)
    assert "QOE_FEAT_CONTROLUP_TEST_5M" not in sql


def test_component_registry_and_score_contract():
    sql = SCRIPT.read_text().upper()
    assert_tokens(sql, (
        "NETWORK", "WIRELESS", "IDENTITY", "APPLICATIONS", "VOICE_TEAMS", "SOURCE_LAYER", "SCORE_METHOD",
        "SUPPORTED_STATES", "CONFIDENCE_METHOD", "COMPONENT_OWNER", "READINESS", "WEIGHT_PROFILE",
        "SOURCE_DATASET_IDS", "PROVENANCE", "ENTRA_ID", "NET_HTTP", "INTERIM", "DEFERRED", "41000029",
        "SOURCE_EVENT_TIME_BOUND_UTC", "INGEST_RUN_ID", "PARAMETER_STATUS", "JOIN_METHOD", "JOIN_CONFIDENCE",
        "FRESHNESS_STATE", "FRESHNESS_BASIS", "AGE_IS_UPPER_BOUND", "EVIDENCE", "REASON_CODE",
        "QOE_V2_SITE_NETWORK_SCORE", "QOE_V2_SITE_STATE", "QOE_V2_QUALITY_STATE", "ENTITY_GRAIN", "FLAPPING",
        "WINDOW_START_UTC", "WINDOW_END_UTC", "P_TICK_END_UTC",
    ))
    assert "PHASE" not in sql


def test_wireless_uses_all_measurements_baseline_and_b13_state_from_w20():
    sql = SCRIPT.read_text().upper()
    assert_tokens(sql, (
        "AP_DEVICE_COUNT", "AP_DEVICE_GOOD_HEALTH_COUNT", "WIRELESS_CLIENT_COUNT", "CLIENT_HEALTH_GOOD_COUNT",
        "NETWORK_DEVICE_COUNT", "NETWORK_DEVICE_GOOD_HEALTH_COUNT", "P1_ISSUE_COUNT", "P2_ISSUE_COUNT",
        "WIRELESS_AP_BASELINE_7D", "PENDING_ARRIVAL_FIELD", "SOURCE_EVENT_TIME_NOT_EXPOSED",
        "BASELINE_NOT_PINNED", "NO_DATA",
        "DEVICE_FAMILY = 'WIRELESS'", "ISSUE_PENALTY_STATUS", "BUCKET_BOUND",
    ))
    assert "AP_DEVICE_DOWN_COUNT" not in sql


def test_component_stage_fails_closed_and_uses_end_labelled_window():
    sql = SCRIPT.read_text().upper()
    handler = sql[sql.index("EXCEPTION"):]
    assert "DELETE FROM QOE_V2_COMPONENT_SCORE" in handler and "'ROWS_WRITTEN', 0" in handler
    assert "F.BUCKET_END_UTC > FS.FEATURE_WINDOW_START_UTC" in sql
    assert "F.BUCKET_END_UTC <= FS.FEATURE_WINDOW_END_UTC" in sql
    assert "RUN_STATUS = 'VALIDATED'" in sql
    assert "'NULL_REASON_COUNTS'" in sql
    assert "EFFECTIVE_FROM_UTC <= :V_RUN_CREATED_AT" not in sql
    assert "10.0 * F.WIRELESS_CLIENT_GOOD_HEALTH_COUNT / F.WIRELESS_CLIENT_COUNT" in sql
    assert "F.N_SITE_SAMPLES > 0" in sql
    assert "WEIGHT_VALUE > 0" in sql and "WEIGHT_PARAMETERS_INVALID" in sql


def test_stage_fixture_returns_aggregate_results_and_fixed_failed_checks():
    sql = FIXTURE.read_text().upper()
    assert_tokens(sql, (
        "QOE_V2_FX_WIRELESS_SITE_5M_60", "QOE_V2_FX_REFERENCE_SNAPSHOT_60", "QOE_V2_FX_SOURCE_LINEAGE_60",
        "'FIXTURE-60'", "QOE_V2_TEST_W60()", "QOE_V2_BUILD_COMPONENTS(:V_RUN_KEY",
        "SITE-FX-001", "FAILED_CHECKS", "'STATUS'",
        "WIRELESS_SCORE_MISMATCH", "WIRELESS_STATE_MISMATCH", "WIRELESS_MISSING_ROW_MISMATCH",
        "WIRELESS_WINDOW_END_TICK_MISSING", "NETWORK_SCORE_MISMATCH", "NETWORK_WORST_STATE_MISMATCH",
        "REGISTRY_ROW_COUNT_MISMATCH", "UNSUPPORTED_COMPONENT_STATE", "RAW_ID_EVIDENCE_LEAK",
        "WIRELESS_UNPINNED_BASELINE", "SELECTOR_GAP_NULLS_ONLY_WIRELESS", "CAMPUS_FRESHNESS_MISSING",
        "WIRELESS_WEIGHTS_NOT_VALIDATED",
        "QOE_V2_FX_WIRELESS_SITE_5M_60_NEXT", "21:20:00.123", "FAILED_CALL_KEPT_ROWS",
        "BLOCKED_RETRY_KEPT_STALE_ROWS", "NO_WIRELESS_FEATURE_ROW", "BASELINE_NOT_PINNED",
        "WIRELESS_AP_BASELINE_7D", "LATENCY_BASELINE_7D",
    ))
    assert "('FIXTURE'," not in sql
    assert "'SCOUT-FX-001'" not in sql
