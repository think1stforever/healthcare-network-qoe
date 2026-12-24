import re
from pathlib import Path

from scripts.qoe_v2_sql_check import split_sql_statements

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "db/migrations/R__QOE_V2_52_rollups.sql"
FIXTURE = ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_52.sql"


def test_rollup_outputs_keep_score_state_confidence_and_lineage_separate():
    sql = SCRIPT.read_text().upper()
    for table in ("QOE_V2_DESTINATION_SCORE", "QOE_V2_EDGE_SCORE", "QOE_V2_SITE_NETWORK_SCORE"):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql
    for column in (
        "DESTINATION_SCORE",
        "BEST_STANDBY_SCORE",
        "EDGE_SCORE",
        "NETWORK_SCORE",
        "CONFIDENCE",
        "REASON_CODE",
        "PARAMETER_STATUS",
        "INPUT_CONTEXT_HASH",
        "ROLLUP_INPUT_HASH",
    ):
        assert column in sql


def test_network_rollup_is_per_tick_idempotent_and_governed():
    sql = re.sub(r"--[^\n]*", "", SCRIPT.read_text().upper())
    assert (
        "CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_NETWORK_ROLLUPS(RUN_KEY VARCHAR, TICK_END_UTC TIMESTAMP_NTZ)" in sql
    )
    assert "RETURNS VARIANT" in sql
    assert "DELETE FROM QOE_V2_DESTINATION_SCORE" in sql
    assert "DELETE FROM QOE_V2_EDGE_SCORE" in sql
    assert "DELETE FROM QOE_V2_SITE_NETWORK_SCORE" in sql
    assert "EDGE_AGG_METHOD" in sql and "EDGE_AGG_P" in sql and "EDGE_AGG_FLOOR" in sql
    assert "SITE_NET_AGG_METHOD" in sql and "SITE_NET_AGG_P" in sql
    assert "POWER(D.POWER_SUM / D.WEIGHT_SUM, 1 / :V_EDGE_P)" in sql
    assert "POWER(AVG(IFF(HA_ROLE = 'ACTIVE'" in sql
    assert "LINK_METRIC_PRESENT" not in sql
    assert "NO_TIME_VARYING_ROLE_SOURCE" in sql
    assert "TOPOLOGY_GRAIN = 'SITE'" in sql
    assert "QOE_V2_PARAM_WEIGHT" in sql
    assert "W.EFFECTIVE_FROM_UTC <= :V_RUN_START_UTC" in sql
    assert "R.EFFECTIVE_FROM_UTC <= K.TICK_END_UTC" in sql
    assert "EXCEPTION" in sql and "WHEN OTHER" in sql
    assert "LEFT(SQLERRM, 500)" in sql and "SQLSTATE" in sql


def test_link_up_is_presence_only_and_does_not_determine_topology_role():
    sql = SCRIPT.read_text().upper()
    assert "LINK_FEATURE.LINK_UP AS LINK_UP" in sql
    assert "COALESCE(TO_VARCHAR(LINK_UP), 'NULL')" in sql
    assert "LINK_METRIC_PRESENT" not in sql
    assert "TICK_ROLE.LINK_ROLE" in sql
    assert "LINK_FEATURE.LINK_UP = TRUE" not in sql
    assert "LINK_FEATURE.LINK_UP = FALSE" not in sql
    assert "QOE_V2_QUALITY_STATE" not in sql


def test_entity_keys_are_clear_ids_only_inside_dev_objects():
    sql = SCRIPT.read_text().upper()
    for removed in (
        "EDGE_KEY_HASH",
        "PATH_KEY_HASH",
        "LINK_KEY_HASH",
        "DESTINATION_KEY_HASH",
        "HA_GROUP_HASH",
        "CAMPUS_HOME_HASH",
        "_KEY_VERSION",
    ):
        assert removed not in sql
    assert "EDGE_ID VARCHAR(256)" in sql
    assert "PATH_ID VARCHAR(256)" in sql
    assert "LINK_ID VARCHAR(256)" in sql
    assert not re.search(
        r"\b(?:INSERT|UPDATE|DELETE|MERGE)\s+(?:INTO\s+)?(?:QOE_FEAT_|QOE_REFERENCE_SNAPSHOT|QOE_COMPONENT_SCORE)",
        sql,
    )
    assert not re.search(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:VIEW|FUNCTION|TASK)\b", sql)


def test_rollup_fixture_returns_counts_and_hashes_without_entity_ids():
    fixture = FIXTURE.read_text().upper()
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W52()" in fixture
    assert "QOE_V2_BUILD_TOPOLOGY" in fixture
    assert "QOE_V2_BUILD_NETWORK_ROLLUPS" in fixture
    assert "IDENTIFIER(:V_LINK_TABLE)" in fixture or "QOE_V2_INPUT_BINDING" in fixture
    assert "'ROW_SET_HASH'" in fixture
    result = fixture[fixture.rfind("RETURN OBJECT_CONSTRUCT_KEEP_NULL(") :]
    for entity_column in ("'EDGE_ID'", "'PATH_ID'", "'LINK_ID'", "'SITE_CODE'", "'DESTINATION_ID'"):
        assert entity_column not in result


def test_rollup_script_splits_to_owned_tables_and_one_stage_procedure():
    statements = split_sql_statements(SCRIPT.read_text())
    assert len(statements) == 4
    assert all(statement.upper().startswith("CREATE TABLE IF NOT EXISTS QOE_V2_") for statement in statements[:3])
    assert statements[-1].upper().startswith("CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_NETWORK_ROLLUPS")
