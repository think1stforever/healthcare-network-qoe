import re
from pathlib import Path


def _migration():
    path = Path(__file__).resolve().parents[1] / "db/migrations/R__QOE_V2_40_class_scores.sql"
    return path.read_text()

def test_class_score_schema_matches_the_design_contract_and_provisional_status():
    sql = _migration()
    assert re.search(r"CREATE TABLE IF NOT EXISTS QOE_V2_CLASS_SCORE", sql, re.IGNORECASE)
    table_ddl = sql.split("CREATE OR REPLACE PROCEDURE", maxsplit=1)[0]
    for column in (
        "RUN_KEY",
        "TICK_END_UTC",
        "PATH_ID",
        "TRAFFIC_CLASS",
        "RX_SCORE",
        "TX_SCORE",
        "DIRECTION_COVERAGE",
        "CLASS_SCORE",
        "VETO_KEY",
        "VETO_APPLIED",
        "REASON_CODE",
        "PARAMETER_STATUS",
    ):
        assert re.search(rf"\b{column}\b", table_ddl)

def test_class_builder_is_run_pinned_and_reads_governed_scores_weights_and_vetoes():
    sql = _migration().upper()
    assert re.search(
        r"CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_CLASSES\s*\(P_RUN_KEY VARCHAR, P_TICK_END_UTC TIMESTAMP_NTZ\)", sql
    )
    assert "FROM QOE_V2_RUN" in sql
    assert "FROM QOE_V2_METRIC_SCORE" in sql
    assert "FROM QOE_V2_PARAM_WEIGHT" in sql
    assert "FROM QOE_V2_PARAM_VETO" in sql
    assert "FROM QOE_V2_PARAM_STATE" in sql
    assert "DIRECTION_AGG_METHOD" in sql
    assert "DIRECTION_MISSING_RULE" in sql
    assert "SITE_CODE = '*'" in sql
    assert "PARAMETER_VERSION" in sql
    assert "PROFILE_KEY = 'POC_DEFAULT'" in sql
    assert "WEIGHT_LAYER = 'METRIC_IN_CLASS'" in sql
    assert "M.TRAFFIC_CLASS || ':' || M.METRIC_NAME" in sql
    assert all(
        name in sql
        for name in (
            "CLASS_AGG_METHOD", "CLASS_AGG_P", "CLASS_AGG_FLOOR", "POWER_MEAN", "MIN_BLEND",
            "SOURCE_FAMILY = 'NETWORK'", "GRAIN = 'PATH'", "CLASS_KEY = 'ALL'",
            "M.REASON_CODE AS METRIC_REASON_CODE", "LOSS_PCT_UNAVAILABLE",
        )
    )
    assert "GREATEST(" in sql and ("CLASS_ZERO_COUNT" in sql or "ZERO_SCORE_COUNT" in sql)

def test_direction_combination_and_missing_direction_semantics_are_explicit():
    sql = _migration().upper()
    assert "LEAST(RX_SCORE, TX_SCORE)" in sql
    assert "DIRECTION_COVERAGE" in sql
    assert "'PARTIAL'" in sql
    assert "'NO_DATA'" in sql
    assert not re.search(r"COALESCE\s*\(\s*TX_SCORE\s*,\s*10(?:\.0)?\s*\)", sql)
    assert not re.search(r"COALESCE\s*\(\s*RX_SCORE\s*,\s*10(?:\.0)?\s*\)", sql)

def test_versioned_veto_reasons_and_provisional_parameter_status_are_persisted():
    sql = _migration().upper()
    assert "VETO_APPLIED" in sql
    assert "VETO_KEY" in sql
    assert "REASON_CODE" in sql
    assert "ROW_HASH" in sql
    assert "APPROVAL_STATUS" in sql
    assert "PARAMETER_STATUS" in sql
    assert "'PROVISIONAL'" in sql
    assert "WHEN MATCHED THEN UPDATE" not in sql
    assert "DELETE FROM QOE_V2_CLASS_SCORE" in sql

def test_migration_does_not_create_views_functions_tasks_or_write_track1():
    sql = _migration().upper()
    assert not re.search(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:VIEW|FUNCTION|TASK)\b", sql)
    assert not re.search(r"\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM|MERGE\s+INTO)\s+(?:OBSERVE_|QOE_(?!V2_))", sql)

def _fixture():
    path = Path(__file__).resolve().parents[1] / "db/tests/qoe_v2/fixtures/F__QOE_V2_40.sql"
    return path.read_text()

def test_fixture_uses_a_bound_synthetic_feature_row_and_runs_class_acceptance_checks():
    sql = _fixture().upper()
    assert "FROM VALUES ('FIXTURE-40', 'FEAT_SDWAN_PATH_5M', 'QOE_V2_FX_W40_SDWAN_PATH_5M')" in sql
    assert "CREATE TABLE IF NOT EXISTS QOE_V2_FX_W40_SDWAN_PATH_5M" in sql
    assert "'FIXTURE-40', 'VALIDATED'" in sql
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W40()" in sql
    assert "CALL QOE_V2_BUILD_CLASSES" in sql
    assert "DIRECTION_COVERAGE = 'PARTIAL'" in sql
    assert "VETO_APPLIED" in sql
    assert "PARAMETER_STATUS = 'PROVISIONAL'" in sql
    assert "FAILED_CHECKS" in sql and "ARRAY_CONSTRUCT_COMPACT" in sql
    assert "PATH_ID VARCHAR(256) NOT NULL" in _migration()
    assert "'PATH-FX-001'" in sql

def test_class_stage_uses_the_canonical_run_and_tick_signature_and_status_payload():
    sql = _migration().upper()
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_CLASSES(P_RUN_KEY VARCHAR, P_TICK_END_UTC TIMESTAMP_NTZ)" in sql
    assert "RETURNS VARIANT" in sql
    assert "OBJECT_CONSTRUCT_KEEP_NULL('STATUS'" in sql
    assert "'ROWS_WRITTEN'" in sql
    assert "'REASON'" in sql
    assert "V_WINDOW_START_UTC" in sql and "V_WINDOW_END_UTC" in sql
    assert "TICK_OUTSIDE_RUN_OR_INVALID_GRID" in sql
    assert all(name not in sql for name in ("QOE_V2_REPLAY_TICK", "QOE_V2_REPLAY_SNAPSHOT", "QOE_V2_STAGE_STATUS"))

def test_fixture_covers_jitter_veto_and_loss_pct_unavailable_without_firing_loss_veto():
    sql = _fixture().upper()
    assert "PATH-FX-002" in sql
    assert "PATH-FX-003" in sql
    assert "CRITICAL_JITTER" in sql
    assert "LOSS_PCT_UNAVAILABLE" in sql
    assert "CRITICAL_JITTER_VETO" in sql
    assert "CRITICAL_LOSS_VETO" in sql
    assert "CLASS_SCORE IS NULL" in sql and "REASON_CODE = 'NO_DATA'" in sql


def test_class_stage_deletes_its_run_tick_first_and_reports_decision_78_status():
    sql = _migration().upper()
    body = sql.split("BEGIN", maxsplit=1)[1]
    assert body.index("DELETE FROM QOE_V2_CLASS_SCORE") < body.index("RETURN")
    assert "DECISION 116" in body.split("DELETE FROM QOE_V2_CLASS_SCORE", maxsplit=1)[0]
    assert "WHERE RUN_KEY = :P_RUN_KEY\n      AND TICK_END_UTC = :P_TICK_END_UTC" in sql
    assert "'NO_DATA', 'ROWS_WRITTEN', 0, 'REASON', 'NO_METRIC_INPUT_ROWS'" in sql
    assert "'BLOCKED', 'ROWS_WRITTEN', V_ROWS_WRITTEN, 'REASON', 'NO_CLASS_SCORE_COMPUTED'" in sql
    assert "'NULL_REASON_COUNTS', V_NULL_REASON_COUNTS" in sql
    assert "EXCEPTION" in sql and "LEFT(SQLERRM, 500)" in sql and "SQLSTATE" in sql
    assert "ALREADY_BUILT" not in sql


def test_veto_join_matches_the_final_any_direction_unit_and_reason_contract():
    sql = _migration().upper()
    fixture = _fixture().upper()
    assert "DIRECTION = 'ANY'" in sql
    assert "M.UNIT = UPPER(V.UNIT)" in sql
    assert "V_VETO_DISTINCT_COUNT <> 5" in sql
    assert "UNIT NOT IN ('PCT', 'MS')" in sql
    assert "'CRITICAL_LOSS_VETO'" in fixture
    assert "'CRITICAL_JITTER_VETO'" in fixture
    assert "'LOSS', 'VOICE', 'PCT'" in fixture
    assert "'JITTER', 'VOICE', 'MS'" in fixture
    assert "'ANY', V.UNIT" in fixture


def test_procedures_use_unique_scripting_variable_declarations():
    for sql in (_migration().upper(), _fixture().upper()):
        assert "DECLARE" not in sql
        names = re.findall(r"\bLET\s+(V_[A-Z0-9_]+)\b", sql)
        assert len(names) == len(set(names))


def test_fixture_returns_only_fixed_aggregate_failure_codes():
    sql = _fixture().upper()
    assert "FAILED_CHECKS" in sql
    assert "ARRAY_CONSTRUCT_COMPACT" in sql
    assert "BLOCKED_RETRY_ROWS" in sql
    assert "VIDEO_LOSS_VETO" in sql
    assert "PATH2_JITTER_VETO" in sql
    assert "LOSS_PCT_NO_VETO" in sql
    assert "PASS_COUNT" not in sql and "FAIL_COUNT" not in sql



def test_stage_failure_reason_is_bounded_and_only_returned_to_the_replay():
    sql = _migration().upper()
    assert "OBJECT_CONSTRUCT_KEEP_NULL('STATUS', 'FAILED'" in sql
    assert "LEFT(SQLERRM, 500)" in sql
    assert "SQLSTATE" in sql
    assert "FAILED_CHECKS" not in sql


def test_fixture_codes_are_declared_outside_the_procedure_body():
    sql = _fixture().upper()
    declarations = sql.split("CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W40()", maxsplit=1)[0]
    codes = {
        "STAGE_STATUS", "CLASS_ROW_COUNT", "VOICE_CLASS_SCORE", "VIDEO_LOSS_VETO",
        "TRANSACTIONAL_CLASS_SCORE", "NO_DATA_CLASS_STATUS", "PATH2_VOICE_SCORE", "PATH2_JITTER_VETO",
        "LOSS_PCT_NO_VETO", "STALE_VALUE_NO_VETO", "BLOCKED_RETRY_STATUS", "BLOCKED_RETRY_ROWS",
        "MEASURED_UNSCORED_NO_VETO", "INVALID_SCORE_NULLS_CLASS", "PENDING_RUN_STATUS", "FRACTIONAL_TICK_BLOCKED",
        "FLOOR_ABOVE_MAX_BLOCKED", "VOICE_DIRECTION_SCORES", "ZERO_SCORE_PRESERVED", "MIN_BLEND_CLASS_SCORE",
        "MIN_BLEND_DIRECTION_SCORES",
    }
    assert all(f"'{code}'" in declarations for code in codes)
    assert "WHERE FALSE" in declarations
    failed_checks = sql.split("ARRAY_CONSTRUCT_COMPACT(", maxsplit=1)[1].split(");", maxsplit=1)[0]
    assert codes <= set(re.findall(r"'([A-Z0-9_]{1,40})'", failed_checks))


def test_stage_binds_variables_validates_run_and_grid_and_applies_fresh_capped_vetoes():
    sql = _migration().upper()
    assert "WHERE RUN_KEY = :P_RUN_KEY" in sql
    assert "RUN_STATUS <> 'VALIDATED'" in sql
    assert "P_TICK_END_UTC <= V_WINDOW_START_UTC" in sql
    assert "P_TICK_END_UTC > V_WINDOW_END_UTC" in sql
    assert "DATE_PART('SECOND', P_TICK_END_UTC) <> 0" in sql
    assert "MOD(DATE_PART('MINUTE', P_TICK_END_UTC), 5) <> 0" in sql
    assert "P_TICK_END_UTC <> DATE_TRUNC('SECOND', P_TICK_END_UTC)" in sql
    assert "M.COVERAGE_STATUS = 'MEASURED'" in sql
    assert "LEAST(S.CLASS_SCORE_BEFORE_VETO, V.VETO_RESULT_SCORE)" in sql
    assert "M.PARAMETER_STATUS" in sql and "ANY_METRIC_PROVISIONAL" in sql
    procedure = sql.split("$$")[1]
    statements = [s for s in procedure.split(";") if re.search(r"\b(?:FROM|INTO)\b", s)]
    for statement in statements:
        sql_text = re.sub(r"^\s*(?:--[^\n]*\n\s*)*(?:LET\s+V_[A-Z0-9_]+\s+\w+\s*:=)?", "", statement)
        assert not re.search(r"(?<![:\w])[PV]_[A-Z0-9_]+", sql_text), statement


def test_fixture_run_metadata_and_stage_result_follow_final_runner_contract():
    sql = _fixture().upper()
    assert "RUN_LABEL" in sql and "PARAMETER_STATUS" in sql
    assert "'FIXTURE-W40'" in sql and "'PROVISIONAL'" in sql
    assert "2026-09-15 21:25:00" in sql
    assert "CALL QOE_V2_BUILD_CLASSES" in sql and "INTO :V_STAGE_RESULT" in sql
    assert "'FIXTURE-40 BLOCKED RETRY'" in sql and "V_RETRY_ROW_COUNT = 0" in sql
    top_level = sql.split("CREATE OR REPLACE PROCEDURE", maxsplit=1)[0]
    assert "DELETE FROM QOE_V2_CLASS_SCORE" in top_level and "DELETE FROM QOE_V2_PARAM_STATE" in top_level
    assert "CURRENT_TIMESTAMP" not in sql
    assert "FAILED_CHECKS" in sql and "ARRAY_CONSTRUCT_COMPACT" in sql
    assert "OBJECT_CONSTRUCT_KEEP_NULL('STATUS'" in sql


def test_veto_needs_a_valid_aggregate_and_status_keeps_the_run_parameter_status():
    sql = _migration().upper()
    fixture = _fixture().upper()
    assert "AND S.CLASS_SCORE_BEFORE_VETO IS NOT NULL" in sql
    assert "V_FLOOR <= 0 OR V_FLOOR > 10" in sql
    veto_join = sql.split("JOIN QOE_V2_PARAM_VETO V", maxsplit=1)[1].split("WHERE", maxsplit=1)[0]
    assert "V.METRIC_NAME = 'JITTER' AND V.TRAFFIC_CLASS IN ('VOICE', 'VIDEO')" in veto_join
    assert "'LATENCY', 'VOICE', 'MS', 10.0, 'UNGUARDED_LATENCY_RULE'" in fixture
    assert "COUNT_IF(INVALID_SCORE_COUNT > 0 OR INVALID_WEIGHT_COUNT > 0 OR (COMBINED_SCORE IS NOT NULL" in sql
    assert "IFF(V_AGG_PROVISIONAL_COUNT > 0, 'PROVISIONAL', V_RUN_PARAMETER_STATUS)" in sql
    assert "'APPROVED'\n        )" not in sql
    for code in ("MEASURED_UNSCORED_NO_VETO", "INVALID_SCORE_NULLS_CLASS", "PENDING_RUN_STATUS"):
        assert f"'{code}'" in fixture
    assert "'FIXTURE-40-APPROVED', 'PENDING', 'FIXTURE-40', 'VALIDATED'" in fixture


def test_fixture_pins_direction_scores_zero_preservation_and_min_blend():
    sql = _fixture().upper()
    assert "ABS(RX_SCORE - 8.264405317802) < 0.000001 AND ABS(TX_SCORE - 6.656402354703) < 0.000001" in sql
    assert "'PATH-FX-005', 'TRANSACTIONAL', 'LATENCY', 'RX', 900, 'MS', 0, 'MEASURED'" in sql
    assert "CLASS_SCORE = 0 AND RX_SCORE = 0 AND TX_SCORE IS NULL AND NOT VETO_APPLIED AND VETO_KEY IS NULL" in sql
    assert "PARSE_JSON('\"MIN_BLEND\"')" in sql and "'FIXTURE-40-MINBLEND-RUN'" in sql
    assert "ABS(CLASS_SCORE - 6.6) < 0.000001" in sql
    assert "ABS(RX_SCORE - 8.15) < 0.000001 AND ABS(TX_SCORE - 6.428571428571) < 0.000001" in sql
