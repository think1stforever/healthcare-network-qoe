import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _migration():
    return (ROOT / "db/migrations/R__QOE_V2_45_path_score.sql").read_text()


def _fixture():
    return (ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_45.sql").read_text()


def test_path_score_ddl_stays_with_script_30_and_only_script_45_writes_it():
    path_sql = _migration().upper()
    metric_sql = (ROOT / "db/migrations/R__QOE_V2_30_metric_scoring.sql").read_text().upper()
    assert "CREATE TABLE IF NOT EXISTS QOE_V2_PATH_SCORE" in metric_sql
    assert "INSERT INTO QOE_V2_PATH_SCORE" not in metric_sql
    assert "CREATE TABLE" not in path_sql
    assert path_sql.count("INSERT INTO QOE_V2_PATH_SCORE") == 1


def test_path_stage_uses_the_canonical_signature_and_reads_classes_metrics_and_governed_rows():
    sql = _migration().upper()
    assert (
        "CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_PATH_SCORES"
        "(P_RUN_KEY VARCHAR, P_TICK_END_UTC TIMESTAMP_NTZ)"
    ) in sql
    assert "RETURNS VARIANT" in sql
    for source in (
        "QOE_V2_RUN", "QOE_V2_CLASS_SCORE", "QOE_V2_METRIC_SCORE",
        "QOE_V2_PARAM_STATE", "QOE_V2_PARAM_WEIGHT",
    ):
        assert f"FROM {source}" in sql
    assert "PARAMETER_NAME = 'PATH_AGG_METHOD'" in sql
    assert "WEIGHT_LAYER = 'CLASS_IN_PATH'" in sql
    assert "ITEM_KEY IN ('VOICE', 'VIDEO', 'TRANSACTIONAL')" in sql
    assert all(name not in sql for name in ("QOE_V2_REPLAY_TICK", "QOE_V2_REPLAY_SNAPSHOT", "QOE_V2_STAGE_STATUS"))


def test_stage_deletes_first_and_validates_run_end_labelled_tick_and_parameters():
    sql = _migration().upper()
    body = sql.split("BEGIN", maxsplit=1)[1]
    assert body.index("DELETE FROM QOE_V2_PATH_SCORE") < body.index("RETURN")
    assert "DECISION 116" in body.split("DELETE FROM QOE_V2_PATH_SCORE", maxsplit=1)[0]
    assert "RUN_STATUS <> 'VALIDATED'" in sql
    assert "P_TICK_END_UTC <= V_WINDOW_START_UTC OR P_TICK_END_UTC > V_WINDOW_END_UTC" in sql
    assert "P_TICK_END_UTC <> DATE_TRUNC('SECOND', P_TICK_END_UTC)" in sql
    assert "MOD(DATE_PART('MINUTE', P_TICK_END_UTC), 5) <> 0" in sql
    assert "V_PATH_AGG_ROW_COUNT <> 1 OR NOT EQUAL_NULL(V_PATH_AGG_METHOD, 'WEIGHTED_MEAN')" in sql
    assert "V_WEIGHT_ROW_COUNT <> 3 OR V_WEIGHT_DISTINCT_COUNT <> 3 OR V_INVALID_WEIGHT_COUNT > 0" in sql
    assert "WEIGHT_VALUE IS NULL OR WEIGHT_VALUE <= 0" in sql


def test_weighted_mean_uses_only_validated_weights_and_propagates_invalid_classes():
    sql = _migration().upper()
    assert "JOIN QOE_V2_PARAM_WEIGHT" not in sql
    assert "WHEN 'VOICE' THEN :V_VOICE_WEIGHT" in sql
    assert "SUM(IFF(VALID_SCORE IS NULL, 0, WEIGHT_VALUE * VALID_SCORE))" in sql
    assert "IFF(P.INVALID_CLASS_COUNT > 0 OR P.SCORED_CLASS_COUNT = 0, NULL, P.WEIGHTED_SUM / P.WEIGHT_SUM)" in sql
    assert "CLASS_ROW_COUNT > 1 OR CLASS_SCORE < 0 OR CLASS_SCORE > 10" in sql
    assert "'INVALID_CLASS_SCORE'" in sql and "'NO_CLASS_SCORE'" in sql
    assert not re.search(r"COALESCE\s*\(\s*\w*SCORE\s*,\s*10", sql)


def test_decision_35_fields_and_parameter_status():
    sql = _migration().upper()
    assert "ELSE 'PATH_SCORED'" in sql and "'NOT_COMPARED'" in sql and "LEGACY_KEY_NONCANONICAL" not in sql
    assert "'NOT_EVALUATED'" in sql
    assert "COVERAGE_STATUS = 'MEASURED'" in sql
    assert "G.METRIC_NAME <> 'LOSS' OR C.HAS_RAW_VALUE = 1" in sql
    assert "MAX(IFF(RAW_VALUE IS NOT NULL, 1, 0)) AS HAS_RAW_VALUE" in sql
    assert "C.FRESH_CELLS / C.EXPECTED_CELLS" in sql
    assert "CASE M.METRIC_NAME WHEN 'LOSS' THEN 1 WHEN 'LATENCY' THEN 2 ELSE 3 END" in sql
    assert "C.VALID_SCORE = P.MIN_CLASS_SCORE" in sql
    assert "IFF(V_PATH_AGG_PROVISIONAL_COUNT > 0, 'PROVISIONAL', V_RUN_PARAMETER_STATUS)" in sql
    assert "IFF(P.INPUT_IS_PROVISIONAL = 1, 'PROVISIONAL', :V_PARAMETER_STATUS)" in sql
    assert (
        "MAX(IFF(CLASS_IS_PROVISIONAL = 1 OR "
        "(VALID_SCORE IS NOT NULL AND WEIGHT_STATUS = 'PROVISIONAL'), 1, 0))"
    ) in sql
    assert "'APPROVED'\n" not in sql.split("INSERT INTO QOE_V2_PATH_SCORE", maxsplit=1)[1]


def test_stage_reports_decision_78_status_and_bounded_failures():
    sql = _migration().upper()
    assert "'NO_DATA', 'ROWS_WRITTEN', 0, 'REASON', 'NO_CLASS_INPUT_ROWS'" in sql
    assert "'BLOCKED', 'ROWS_WRITTEN', V_ROWS_WRITTEN, 'REASON', 'NO_PATH_SCORE_COMPUTED'" in sql
    assert "'NULL_REASON_COUNTS', V_NULL_REASON_COUNTS" in sql
    assert "OBJECT_CONSTRUCT_KEEP_NULL('STATUS', 'FAILED'" in sql and "LEFT(SQLERRM, 500)" in sql
    returns = re.findall(r"\bRETURN\s+(\w+)", sql.split("$$")[1])
    assert returns and set(returns) == {"OBJECT_CONSTRUCT_KEEP_NULL"}


def test_stage_binds_every_variable_used_inside_sql_statements():
    procedure = _migration().upper().split("$$")[1]
    statements = [s for s in procedure.split(";") if re.search(r"\b(?:FROM|INTO)\b", s)]
    for statement in statements:
        sql_text = re.sub(r"^\s*(?:--[^\n]*\n\s*)*(?:LET\s+V_[A-Z0-9_]+\s+\w+\s*:=)?", "", statement)
        assert not re.search(r"(?<![:\w])[PV]_[A-Z0-9_]+", sql_text), statement


def test_migration_does_not_create_views_functions_tasks_or_write_track1():
    sql = _migration().upper()
    assert not re.search(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:VIEW|FUNCTION|TASK)\b", sql)
    assert not re.search(r"\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM|MERGE\s+INTO)\s+(?:OBSERVE_|QOE_(?!V2_))", sql)
    assert "ARRAY_CONSTRUCT_KEEP_NULL" not in sql


def test_fixture_seeds_class_rows_and_runs_a_uniquely_named_test_procedure():
    sql = _fixture().upper()
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W40_PATH_SCORE()" in sql
    assert "QOE_V2_TEST_W40()" not in sql
    assert "INSERT INTO QOE_V2_CLASS_SCORE" in sql
    assert "CALL QOE_V2_BUILD_PATH_SCORES" in sql and "INTO :V_STAGE_RESULT" in sql
    assert "FROM VALUES ('FIXTURE-45', 'FEAT_SDWAN_PATH_5M', 'QOE_V2_FX_W45_SDWAN_PATH_5M') AS S(" in sql
    top_level = sql.split("CREATE OR REPLACE PROCEDURE", maxsplit=1)[0]
    for table in (
        "QOE_V2_PATH_SCORE", "QOE_V2_CLASS_SCORE", "QOE_V2_METRIC_SCORE",
        "QOE_V2_RUN", "QOE_V2_PARAM_STATE", "QOE_V2_PARAM_WEIGHT", "QOE_V2_PATH_DIM",
    ):
        assert f"DELETE FROM {table}" in top_level
    assert "CURRENT_TIMESTAMP" not in sql
    assert "ABS(PATH_SCORE - 5.6) < 0.0001" in sql and "ABS(CONFIDENCE - 0.8) < 0.0001" in sql
    assert "'FIXTURE-45 BLOCKED RETRY'" in sql and "V_RETRY_ROW_COUNT = 0" in sql
    assert "CALL QOE_V2_BUILD_PATH_SCORES('FIXTURE-45-NULL-RUN'" in sql
    assert "EQUAL_NULL(V_NULL_ONLY_REASON, 'NO_PATH_SCORE_COMPUTED')" in sql
    assert "'PATH-FX-204', 'VOICE', 12, 'FULL', 'CLASS_SCORED', 'PROVISIONAL'" in sql


def test_fixture_codes_are_declared_outside_the_procedure_body():
    sql = _fixture().upper()
    declarations = sql.split("CREATE OR REPLACE PROCEDURE", maxsplit=1)[0]
    declared = set(re.findall(r"'([A-Z0-9_]{1,40})'", declarations.split("WHERE FALSE;", maxsplit=1)[0]))
    failed_checks = sql.split("ARRAY_CONSTRUCT_COMPACT(", maxsplit=1)[1].split(");", maxsplit=1)[0]
    used = set(re.findall(r"NULL, '([A-Z0-9_]{1,40})'\)", failed_checks))
    assert used and used == declared
    assert "OBJECT_CONSTRUCT_KEEP_NULL('STATUS'" in sql


def test_procedures_use_unique_scripting_variable_declarations():
    assert "DECLARE" not in _fixture().upper()
    for sql in (_migration().upper(), _fixture().upper()):
        names = re.findall(r"\bLET\s+(V_[A-Z0-9_]+)\b", sql)
        assert len(names) == len(set(names))


def test_design_doc_maps_the_path_score_stage_to_script_45():
    doc = (ROOT / "docs/QOE_V2_SNOWFLAKE_DESIGN.md").read_text()
    assert "| `QOE_V2_BUILD_PATH_SCORES` |" in doc
    assert "`R__QOE_V2_45_path_score.sql`" in doc


def test_failed_call_deletes_the_tick_rows():
    handler = _migration().upper().split("EXCEPTION", maxsplit=1)[1]
    assert "DELETE FROM QOE_V2_PATH_SCORE WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC" in handler
    assert handler.index("V_ERROR_MESSAGE := LEFT(SQLERRM, 500)") < handler.index("DELETE FROM")


def test_missing_loss_sample_does_not_lower_confidence():
    fixture = _fixture().upper()
    assert "('LOSS', 'RX', NULL, 'PCT', NULL, 'NO_DATA', 'NO_SAMPLE')" in fixture
    assert "PATH_ID = 'PATH-FX-102' AND CONFIDENCE = 1" in fixture
    assert "'MISSING_LOSS_KEEPS_CONFIDENCE'" in fixture
