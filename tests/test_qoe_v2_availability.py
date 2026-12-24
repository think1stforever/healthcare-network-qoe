import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "db/migrations/R__QOE_V2_20_availability.sql"
FIXTURE = ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_20.sql"


def test_availability_owns_repeatable_objects_and_one_tick_stage():
    sql = SCRIPT.read_text()
    for table in ("QOE_V2_AVAILABILITY", "QOE_V2_SITE_STATE"):
        assert re.search(rf"CREATE TABLE IF NOT EXISTS {table}\b", sql, re.IGNORECASE)
    signature = (
        "CREATE OR REPLACE PROCEDURE "
        "QOE_V2_BUILD_AVAILABILITY(P_RUN_KEY VARCHAR, P_TICK_END_UTC TIMESTAMP_NTZ)"
    )
    assert signature in sql
    assert "RETURNS VARIANT" in sql
    assert "DELETE FROM QOE_V2_AVAILABILITY WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC" in sql
    assert "DELETE FROM QOE_V2_SITE_STATE WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC" in sql
    assert not re.search(r"CREATE\s+(?:OR REPLACE\s+)?(?:VIEW|FUNCTION|TASK)\b", sql, re.IGNORECASE)


def test_availability_does_not_write_context_grain_edge_dim():
    sql = SCRIPT.read_text().upper()
    assert "CREATE TABLE IF NOT EXISTS QOE_V2_EDGE_DIM" not in sql
    assert "INSERT INTO QOE_V2_EDGE_DIM" not in sql
    assert "JOIN QOE_V2_EDGE_DIM D" in sql


def test_availability_requires_validated_run_and_carries_parameter_status():
    sql = SCRIPT.read_text().upper()
    assert "RUN_KEY = :P_RUN_KEY AND RUN_STATUS = 'VALIDATED'" in sql
    assert "P_TICK_END_UTC <= V_WINDOW_START OR P_TICK_END_UTC > V_WINDOW_END" in sql
    assert sql.count("PARAMETER_STATUS VARCHAR(16) NOT NULL") == 2
    assert sql.count("PARAMETER_STATUS") >= 6
    assert "CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ" in sql


def test_availability_reads_pinned_baseline_and_edge_history():
    sql = SCRIPT.read_text().upper()
    assert "FROM QOE_V2_RUN_SOURCE RS" in sql
    assert "RS.RUN_KEY = :P_RUN_KEY" in sql
    assert "RS.ROUTE_ID = 'WIRELESS_AP_BASELINE_7D'" in sql
    assert "BASELINE_NOT_PINNED" in sql and "BP.PIN_COUNT = 1" in sql
    assert "FROM EDGE_UN_GUARDED_PREVIOUS" in sql
    assert "TRY_TO_DOUBLE(PARAM_VALUE::VARCHAR)" in sql
    assert "TRY_TO_DOUBLE(R.REFERENCE_VALUE:MEDIAN::VARCHAR)" in sql


def test_availability_history_uses_consecutive_clear_and_link_dwell():
    sql = SCRIPT.read_text().upper()
    assert "LAST_CLEARED_RN" in sql
    assert "LAST_CLEARED_RN IS NULL OR LAST_CLEARED_RN < LAST_TRIP_RN" in sql
    assert "LINK_THRESHOLD_STREAK >= LINK_TICKS" in sql
    assert "A.TICK_END_UTC <= :P_TICK_END_UTC" not in sql
    assert "LEFT JOIN EDGE_STATES E ON E.EDGE_ID = L.EDGE_ID AND E.TICK_END_UTC = L.TICK_END_UTC" in sql
    assert "C.MISS_SEGMENT = P.MISS_SEGMENT" in sql
    assert "C.RECOVERY_SEGMENT = P.RECOVERY_SEGMENT" in sql
    assert "PARTITION BY SITE_CODE, SUSPECTED_SEGMENT" in sql
    assert "WHERE S.TICK_END_UTC = :P_TICK_END_UTC" in sql


def test_fixture_asserts_real_stage_outputs_for_boundaries_and_guards():
    fixture = FIXTURE.read_text().upper()
    for scenario in (
        "STAGE_CALL_FAILURE",
        "PREFIX_DATA_UNAVAILABLE",
        "EDGE_GUARD_HARD_TRIP",
        "EDGE_GUARD_CLEAR",
        "EDGE_GUARD_NO_RETRIP",
        "EDGE_GUARDED_ONSET",
        "EDGE_FRESH_DURING_GUARD",
        "EDGE_K_E_5_BEFORE",
        "EDGE_K_E_5_AT",
        "EDGE_K_E_8_FLAPPING",
        "EDGE_K_E_8_SUSPECTED",
        "EDGE_FINAL_SUSPECTED",
        "LINK_NOT_DEGRADED_FIRST_TICK",
        "LINK_LOSS_STATE_FINAL",
        "WIRELESS_DEGRADED",
        "WIRELESS_BASELINE_PINNED",
        "SITE_LINK_TWO_TICKS",
        "SITE_LINK_ISOLATED_CALL",
        "REBUILD_MATCHES_ISOLATED_CALL",
    ):
        assert scenario in fixture
    assert "EDGE-FX-006" in fixture and "EDGE-FX-007" in fixture
    assert "FROM QOE_V2_AVAILABILITY" in fixture and "FROM QOE_V2_SITE_STATE" in fixture
    assert "SELECT COUNT(*) INTO" not in fixture
    assert "OWNER,EFFECTIVE_FROM_UTC" not in fixture


def test_fixture_uses_checker_safe_bindings_and_aggregate_let_evidence():
    fixture = FIXTURE.read_text().upper()
    assert "INSERT INTO QOE_V2_INPUT_BINDING" in fixture
    assert "OWNER,EFFECTIVE_FROM_UTC" not in fixture
    assert "FROM (SELECT COLUMN1" not in fixture
    assert "SELECT COUNT(*) INTO" not in fixture
    assert "LET V_FAILED_CHECKS ARRAY := ARRAY_CONSTRUCT_COMPACT(" in fixture
    assert len(re.findall(r"\bVALUES\b", fixture)) == 1
    assert "'FAILED_CHECKS'" in fixture
    assert "LET V_STAGE_RESULT VARIANT := NULL" in fixture
    assert "INTO :V_STAGE_RESULT" in fixture
    assert "EQUAL_NULL(V_STAGE_RESULT:STATUS::VARCHAR, 'OK')" in fixture


def test_fixture_checks_suspected_dwell_and_guarded_fresh_edges():
    fixture = FIXTURE.read_text().upper()
    for scenario in (
        "EDGE_K_E_5_BEFORE",
        "EDGE_K_E_5_AT",
        "EDGE_K_E_8_FLAPPING",
        "EDGE_K_E_8_SUSPECTED",
        "EDGE_GUARDED_ONSET",
        "EDGE_FRESH_DURING_GUARD",
        "LINK_NOT_DEGRADED_FIRST_TICK",
        "WIRELESS_BASELINE_PINNED",
        "PREFIX_DATA_UNAVAILABLE",
    ):
        assert scenario in fixture


def test_availability_uses_pinned_logical_bindings_and_clear_entity_ids():
    sql = SCRIPT.read_text().upper()
    for token in (
        "FEAT_SDWAN_EDGE_HEARTBEAT_5M",
        "FEAT_SDWAN_LINK_5M",
        "FEAT_WIRELESS_SITE_5M",
        "FEAT_COLLECTOR_GUARD_5M",
        "REFERENCE_SNAPSHOT",
        "QOE_V2_RUN_FEATURE_SOURCE",
        "QOE_V2_RUN_SOURCE",
        "QOE_V2_INPUT_BINDING",
        "BINDING_SET",
        "IDENTIFIER(:",
        "EDGE_ID",
        "LINK_ID",
        "ENTITY_ID VARCHAR(512)",
    ):
        assert token in sql
    for retired in ("EDGE_KEY_HASH", "LINK_KEY_HASH", "EDGE_KEY_VERSION", "LINK_KEY_VERSION", "ENTITY_KEY_VERSION"):
        assert retired not in sql
    assert not re.search(r"\bFROM\s+(?:QOE_FEAT_|QOE_REFERENCE_SNAPSHOT)", sql)
    for legacy in ("QOE_NORMALIZED_METRIC", "QOE_FEATURE_5M", "QOE_COMPONENT_SCORE"):
        assert legacy not in sql


def test_availability_state_contract_keeps_missing_guarded_and_link_evidence_separate():
    sql = SCRIPT.read_text().upper()
    for token in (
        "N_SUCCESS_POLLS",
        "N_NULL_PLACEHOLDER_ROWS",
        "LATEST_POLL_OUTCOME",
        "NO_ROW",
        "UNKNOWN_COLLECTOR",
        "GUARD_TRIPPED",
        "UNRESOLVED_PREFIX_STALE_COUNT",
        "EDGE_Q_E",
        "EDGE_K_E",
        "Q_E_MISSING",
        "FLAPPING",
        "LINK_LOSS",
        "SUSPECTED_UNCONFIRMED",
        "STATE_ASOF",
        "STATE_FINAL",
        "CONFIDENCE",
    ):
        assert token in sql
    assert "STATE_ASOF = 'UNAVAILABLE_SUSPECTED'" in sql
    assert "STATE_FINAL" in sql
    assert "WIRELESS_DEGRADED_RATIO" in sql and "WIRELESS_UNAVAILABLE_RATIO" in sql
    assert "LINK_TICKS" in sql and "SITE_EDGE_FRACTION" in sql and "SITE_EDGE_MIN" in sql


def test_feature_input_fixture_runs_only_in_scratch_and_reports_aggregates():
    fixture = FIXTURE.read_text().upper()
    assert "CREATE TABLE IF NOT EXISTS QOE_V2_FX_" in fixture
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W20()" in fixture
    assert "INSERT INTO QOE_V2_INPUT_BINDING" in fixture
    assert "INSERT INTO QOE_V2_EDGE_DIM" in fixture
    assert "EDGE-FX-001" in fixture and "LINK-FX-001" in fixture
    assert "EDGE_GUARD_HARD_TRIP" in fixture
    assert "EDGE_GUARD_CLEAR" in fixture
    assert "EDGE_K_E_5_AT" in fixture
    assert "EDGE_FINAL_SUSPECTED" in fixture
    assert "LINK_LOSS_STATE_FINAL" in fixture
    assert "WIRELESS_BASELINE_PINNED" in fixture
    assert "INSERT INTO QOE_FEAT_" not in fixture
    assert "LEFT(EDGE_ID" not in fixture
