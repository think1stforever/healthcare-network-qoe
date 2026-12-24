import re
from pathlib import Path

from scripts.qoe_v2_sql_check import split_sql_statements

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "db/migrations/R__QOE_V2_80_replay.sql"
FIXTURE = ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_80.sql"
STAGE_CALLS = (
    "QOE_V2_BUILD_AVAILABILITY",
    "QOE_V2_BUILD_BASELINES_AND_METRICS",
    "QOE_V2_BUILD_CLASSES",
    "QOE_V2_BUILD_PATH_SCORES",
    "QOE_V2_BUILD_NETWORK_ROLLUPS",
    "QOE_V2_BUILD_QUALITY_STATE",
    "QOE_V2_BUILD_COMPONENTS",
    "QOE_V2_BUILD_COVERAGE",
    "QOE_V2_BUILD_SITE_QOE",
)


def _code(sql: str) -> str:
    return re.sub(r"--[^\n]*", "", sql).upper()


def _replay_body() -> str:
    statements = split_sql_statements(SCRIPT.read_text())
    return _code(next(s for s in statements if s.upper().startswith("CREATE OR REPLACE PROCEDURE QOE_V2_REPLAY(")))


def _table(name: str) -> str:
    match = re.search(rf"CREATE TABLE IF NOT EXISTS {name} \((.*?)\n\);", SCRIPT.read_text(), re.DOTALL)
    assert match
    return match.group(1)


def test_replay_owns_tick_snapshot_and_stage_status_tables():
    for column in (
        "TICK_START_UTC",
        "REPLAY_STEP",
        "PHASE",
        "EVENT_LOOKUP_STATUS",
        "MAX_SOURCE_EVENT_TIME_UTC",
        "TICK_STATUS",
        "STAGE_RESULTS",
    ):
        assert column in _table("QOE_V2_REPLAY_TICK")
    snapshot = _table("QOE_V2_REPLAY_SNAPSHOT")
    for column in (
        "EVENT_ID",
        "EVENT_DEFINITION_VERSION",
        "EVENT_SCOPE_HASH",
        "AFFECTED_SCOPE_HASH",
        "OUTPUT_GRAIN",
        "OUTPUT_ROW_COUNT",
        "OUTPUT_HASH",
    ):
        assert column in snapshot
    for identifier in ("EDGE_ID", "LINK_ID", "PATH_ID", "SITE_CODE"):
        assert identifier not in snapshot
    status = _table("QOE_V2_STAGE_STATUS")
    for column in (
        "STAGE_NAME",
        "STATUS",
        "ROWS_WRITTEN",
        "SQLSTATE",
        "REASON VARCHAR(500)",
        "STARTED_AT_UTC",
        "ENDED_AT_UTC",
    ):
        assert column in status


def test_replay_gates_on_validated_run_and_calls_stages_in_one_order():
    body = _replay_body()
    assert "RUN_STATUS = 'VALIDATED'" in body and "'RUN_NOT_VALIDATED'" in body
    assert "QOE_V2_VALIDATE_CONTEXT" not in body
    assert body.index("CALL QOE_V2_BUILD_TOPOLOGY") < body.index("FOR K IN 1 TO V_TICK_COUNT DO")
    positions = [body.index(f"CALL {name}(") for name in STAGE_CALLS]
    assert positions == sorted(positions)
    for deferred in ("SYNTHETIC_COMPONENTS", "CONTROLUP"):
        assert deferred not in body


def test_replay_uses_end_labelled_ticks_and_per_tick_event_phase():
    body = _replay_body()
    assert "TIME_SLICE(V_WINDOW_START, 5, 'MINUTE')" in body
    assert "DATEADD('SECOND', 300 * K, V_GRID_START)" in body
    assert "E.PHASE_START_UTC < :V_TICK AND :V_TICK <= E.PHASE_END_UTC" in body
    assert "COUNT(DISTINCT E.EVENT_ID, E.DEFINITION_VERSION)" in body
    assert "E.EFFECTIVE_FROM_UTC <= :V_RUN_CREATED_AT" in body
    for status in ("'EVENT_NOT_FOUND'", "'EVENT_AMBIGUOUS'", "'RESOLVED'"):
        assert status in body


def test_replay_skips_completed_ticks_and_never_rewrites_them():
    sql = _code(SCRIPT.read_text())
    body = _replay_body()
    assert "IF (V_TICK_DONE > 0) THEN" in body and "CONTINUE;" in body
    assert "QOE_V2_REPLAY(P_RUN_KEY VARCHAR, P_MAX_TICKS NUMBER DEFAULT 12)" in body
    assert "IF (V_TICKS_PROCESSED >= P_MAX_TICKS) THEN" in body and "BREAK;" in body
    assert "'IN_PROGRESS', 'COMPLETE'" in body
    assert "V_COMPLETED_TICKS = 0 OR V_EDGE_DIM_ROWS = 0" in body
    assert body.index("INSERT INTO QOE_V2_REPLAY_SNAPSHOT") < body.index("INSERT INTO QOE_V2_REPLAY_TICK")
    assert not re.search(r"\b(?:UPDATE|MERGE)\b", sql)
    assert "OBJECT_CONSTRUCT(" not in sql and "ARRAY_CONSTRUCT_KEEP_NULL" not in sql
    assert not re.search(r"\b(?:INSERT INTO|DELETE FROM)\s+QOE_(?:FEAT_|REFERENCE_SNAPSHOT)", sql)


def test_fixture_seeds_own_binding_set_and_declares_check_codes():
    fixture = FIXTURE.read_text()
    body_start = fixture.index("$$")
    top_level = fixture[:body_start]
    for logical_input in (
        "FEAT_SDWAN_EDGE_HEARTBEAT_5M",
        "FEAT_SDWAN_LINK_5M",
        "FEAT_SDWAN_PATH_5M",
        "FEAT_WIRELESS_SITE_5M",
        "FEAT_COLLECTOR_GUARD_5M",
        "FEAT_SDWAN_EDGE_QUALITY_5M",
    ):
        assert f"('fixture-80','{logical_input}'," in top_level
    assert "CONTROLUP" not in fixture.upper()
    declared = re.search(r"^SELECT ((?:'[A-Z0-9_]+',? ?)+) WHERE FALSE;$", top_level, re.MULTILINE)
    assert declared
    codes = set(re.findall(r"'([A-Z0-9_]+)'", declared.group(1)))
    assert set(re.findall(r"NULL, '([A-Z0-9_]+)'\)", fixture)) <= codes
    for code in (
        "PHASE_GAP_NOT_FOUND",
        "RERUN_NOT_IDEMPOTENT",
        "BLOCKED_STAGE_RECORDED",
        "EVENT_AMBIGUOUS_RUN",
        "MAX_TICKS_NOT_BOUNDED",
        "RESUME_NOT_DETERMINISTIC",
        "FAILED_STAGE_NOT_STOPPED",
    ):
        assert code in codes
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W80()" in fixture
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W80_RUNS()" in fixture
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W80_EDGES()" in fixture


RUN_ENVELOPE = {
    "RUN_KEY", "INCIDENT_ID", "TICK_END_UTC", "DEFINITION_VERSION",
    "PARAMETER_VERSION", "INPUT_CONTEXT_HASH", "CREATED_AT_UTC",
}


def _columns(table: str) -> set[str]:
    for script in sorted((ROOT / "db/migrations").glob("R__QOE_V2_*.sql")):
        match = re.search(rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)\n\);", script.read_text(), re.DOTALL)
        if match:
            body = re.sub(r"PRIMARY KEY\s*\([^)]*\)", "", re.sub(r"--[^\n]*", "", match.group(1)))
            body = re.sub(r"\([^)]*\)", "", body)
            return {column.split()[0] for column in body.split(",") if column.strip()}
    raise AssertionError(table)


def test_snapshot_row_hash_covers_every_output_column_except_run_envelope():
    grains = re.findall(
        r"SELECT '([A-Z_]+)' AS OUTPUT_GRAIN, .*?HASH\((.*?)\)\) AS OUTPUT_ROW_HASH\s+FROM (QOE_V2_[A-Z_]+)",
        SCRIPT.read_text(),
    )
    assert len(grains) == 12
    for grain, hashed, table in grains:
        hashed = hashed.replace("REPLACE(HUB_OUTAGE_DEDUP_KEY, CONCAT(RUN_KEY, '|'), '')", "HUB_OUTAGE_DEDUP_KEY")
        assert {column.strip() for column in hashed.split(",")} == _columns(table) - RUN_ENVELOPE, grain
        assert "RUN_KEY" not in hashed.replace("HUB_OUTAGE_DEDUP_KEY", ""), grain


def test_snapshot_inputs_are_independent_of_run_label():
    body = _replay_body()
    assert body.count("REPLACE(HUB_OUTAGE_DEDUP_KEY, CONCAT(RUN_KEY, '|'), '')") == 3
    components = _code((ROOT / "db/migrations/R__QOE_V2_60_components.sql").read_text())
    aggregates = re.findall(r"ARRAY_AGG\(DISTINCT ([A-Z_.]+)\)( WITHIN GROUP \(ORDER BY ([A-Z_.]+)\))?", components)
    assert aggregates and all(order == column for column, _, order in aggregates)


def test_replay_lease_is_per_input_context_and_source_counters_match_pinned_identity():
    body = _replay_body()
    assert "PRIMARY KEY (INPUT_CONTEXT_HASH, LEASE_TOKEN)" in _table("QOE_V2_REPLAY_LEASE")
    assert body.index("'REPLAY_IN_PROGRESS'") < body.index("CALL QOE_V2_BUILD_TOPOLOGY")
    assert "QOE_V2_REPLAY_LEASE WHERE RUN_KEY" not in body
    release = (
        "DELETE FROM QOE_V2_REPLAY_LEASE WHERE INPUT_CONTEXT_HASH = :V_INPUT_CONTEXT_HASH "
        "AND LEASE_TOKEN = :V_LEASE_TOKEN;"
    )
    leased = body[body.index("INSERT INTO QOE_V2_REPLAY_LEASE") :].splitlines()
    returns = [i for i, line in enumerate(leased) if line.strip().startswith("RETURN ")]
    assert returns and all(leased[i - 1].strip() == release for i in returns)
    identity = (
        "AND F.FEATURE_VERSION = S.FEATURE_VERSION AND F.OPAL_SHA256 = S.OPAL_SHA256 "
        "AND F.CONTEXT_HASH = S.FEATURE_CONTEXT_HASH AND F.SCOPE_HASH = S.SCOPE_HASH"
    )
    assert body.count("JOIN QOE_V2_RUN_FEATURE_SOURCE AS S") == body.count(identity) == 6
    assert "V_LEASE_TOKEN := UUID_STRING();" in body
    declare = body[: body.index("BEGIN")]
    handler = body[body.index("EXCEPTION\n    WHEN OTHER") :]
    assert set(re.findall(r"\bV_[A-Z_]+", handler)) <= set(re.findall(r"\bV_[A-Z_]+", declare))
