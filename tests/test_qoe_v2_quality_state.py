import re
from pathlib import Path

from scripts.qoe_v2_sql_check import split_sql_statements

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "db/migrations/R__QOE_V2_55_quality_state.sql"
FIXTURE = ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_55.sql"


def _code(sql: str) -> str:
    return re.sub(r"--[^\n]*", "", sql).upper()


def test_quality_script_owns_one_table_and_one_tick_stage():
    statements = split_sql_statements(SCRIPT.read_text())
    assert len(statements) == 2
    assert statements[0].upper().startswith("CREATE TABLE IF NOT EXISTS QOE_V2_QUALITY_STATE")
    assert statements[1].startswith(
        "CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_QUALITY_STATE(P_RUN_KEY VARCHAR, P_TICK_END_UTC TIMESTAMP_NTZ)"
    )


def test_stage_deletes_tick_before_guards_and_in_failure_handler():
    sql = SCRIPT.read_text()
    delete = "DELETE FROM QOE_V2_QUALITY_STATE WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC;"
    body = sql[sql.index("BEGIN") :]
    assert body.index(delete) < body.index("RETURN")
    assert "-- Decision 116:" in body[: body.index(delete)]
    assert delete in body[body.index("EXCEPTION") :]
    assert "RUN_KEY = :P_RUN_KEY AND RUN_STATUS = 'VALIDATED'" in sql
    assert "P_TICK_END_UTC <= v_window_start OR P_TICK_END_UTC > v_window_end" in sql
    assert "P_TICK_END_UTC <> TIME_SLICE(P_TICK_END_UTC, 5, 'MINUTE')" in sql
    assert (
        "DATEDIFF('second', TIME_SLICE(v_window_start, 5, 'MINUTE'), TIME_SLICE(v_window_end, 5, 'MINUTE')) > 96 * 300"
        in sql
    )
    assert "'WINDOW_TOO_LONG'" in sql


def test_stage_reads_rollups_topology_and_pinned_b9_baseline():
    sql = _code(SCRIPT.read_text())
    for source in (
        "QOE_V2_EDGE_SCORE",
        "QOE_V2_SITE_NETWORK_SCORE",
        "QOE_V2_TOPOLOGY",
        "QOE_V2_METRIC_SCORE",
        "QOE_V2_PATH_BASELINE",
    ):
        assert f"FROM {source}" in sql or f"JOIN {source}" in sql
    assert "QOE_V2_PATH_SCORE" not in sql
    assert "RS.ROUTE_ID = 'LATENCY_BASELINE_7D'" in sql
    assert "SOURCE_HASH = :V_BASELINE_SOURCE_HASH" in sql
    assert "'BASELINE_NOT_PINNED'" in sql
    assert "M.COVERAGE_STATUS = 'MEASURED'" in sql
    assert "B.UTC_HOUR = DATE_PART('HOUR', G.TICK_END_UTC)" in sql


def test_stage_follows_status_and_sql_conventions():
    sql = _code(SCRIPT.read_text())
    assert "OBJECT_CONSTRUCT(" not in sql
    assert "ARRAY_CONSTRUCT_KEEP_NULL" not in sql
    for status in ("'BLOCKED'", "'NO_DATA'", "'OK'", "'FAILED'"):
        assert status in sql
    assert "'NULL_REASON_COUNTS'" in sql
    assert "SELECT COUNT(*) INTO" not in sql
    assert not re.search(r"\b(?:UPDATE|MERGE)\b", sql)
    for name in (
        "EWMA_ALPHA",
        "DEGRADED_ENTER",
        "DEGRADED_EXIT",
        "CRITICAL_ENTER",
        "CRITICAL_EXIT",
        "ENTER_DWELL",
        "EXIT_DWELL",
        "LATENCY_LEAD_FACTOR",
        "LATENCY_LEAD_TICKS",
        "SITE_EDGE_FRACTION",
        "SITE_EDGE_MIN",
    ):
        assert f"'{name}'" in sql


def test_fixture_uses_own_binding_set_and_declares_failed_check_codes():
    fixture = FIXTURE.read_text()
    body_start = fixture.index("$$")
    top_level = fixture[:body_start]
    assert "('fixture-55','FEAT_SDWAN_PATH_5M','QOE_V2_FX_PATH_55'" in top_level
    assert "'fixture-55', 'VALIDATED'" in top_level
    declared = re.search(r"^SELECT ((?:'[A-Z0-9_]+',? ?)+) WHERE FALSE;$", top_level, re.MULTILINE)
    assert declared
    codes = set(re.findall(r"'([A-Z0-9_]+)'", declared.group(1)))
    assert set(re.findall(r"NULL, '([A-Z0-9_]+)'\)", fixture)) <= codes
    assert {
        "BLOCKED_RETRY_CLEARS_TICK",
        "REBUILD_MATCHES_ISOLATED_CALL",
        "B9_EDGE_DEGRADED",
        "B9_CRITICAL_EXIT_CAPPED",
        "B9_BASELINE_NOT_PINNED",
        "B9_BASELINE_PIN_AMBIGUOUS",
        "CAMPUS_HOME_UNRESOLVED",
        "B9_SITE_FRACTION",
        "WINDOW_TOO_LONG_BLOCKED",
        "B9_MISSING_ROLLUP_UNKNOWN",
        "MIXED_SEVERITY_DEGRADED",
        "B9_KEEPS_CRITICAL_EVIDENCE",
        "OFF_GRID_START_KEEPS_FIRST_TICK",
        "TICK_FRACTIONAL_SECOND_REJECTED",
        "WINDOW_96_TICKS_ACCEPTED",
    } <= codes
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W55()" in fixture
    assert "'failed_checks', v_failed_checks" in fixture


def test_fixture_values_have_no_function_calls():
    fixture = FIXTURE.read_text()
    for values in re.findall(r"\bVALUES\b(.*?);", fixture, re.DOTALL):
        assert not re.search(r"\b[A-Z_]{3,}\(", values)


def test_design_doc_records_quality_contract():
    design = (ROOT / "docs/QOE_V2_SNOWFLAKE_DESIGN.md").read_text()
    rows = {line.split("|")[1].strip(): line for line in design.splitlines() if line.startswith("| `")}
    state_row = rows["`QOE_V2_QUALITY_STATE`"]
    for column in (
        "ENTITY_ID VARCHAR(256)",
        "CONFIDENCE FLOAT",
        "D1 FLOAT",
        "ENTER_DWELL_COUNT",
        "EXIT_DWELL_COUNT",
        "B9_STATUS",
        "B9_TRIGGERED",
    ):
        assert column in state_row
    assert "R__QOE_V2_55_quality_state.sql" in rows["`QOE_V2_BUILD_QUALITY_STATE`"]
    assert "R__QOE_V2_55_quality_state.sql" in rows["`W55` velocity/hysteresis"]
