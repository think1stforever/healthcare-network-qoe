import re
from pathlib import Path

from scripts.qoe_v2_sql_check import split_sql_statements, validate_inputs

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "db/migrations/R__QOE_V2_50_topology.sql"
FIXTURE = ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_50.sql"


def test_topology_schema_has_run_grain_inventory_and_versioned_reference_rows():
    sql = SCRIPT.read_text().upper()
    for name in ("QOE_V2_TOPOLOGY_REF", "QOE_V2_TOPOLOGY", "QOE_V2_TOPOLOGY_RESOLUTION_QUEUE"):
        assert f"CREATE TABLE IF NOT EXISTS {name}" in sql
    for column in (
        "REF_VERSION",
        "REF_KIND",
        "MATCH_EDGE_ID",
        "MATCH_PATH_ID",
        "MATCH_LINK_ID",
        "MATCH_SITE_CODE",
        "MATCH_PEER_PATTERN",
        "REF_VALUE VARIANT",
        "APPROVAL_STATUS",
        "EFFECTIVE_FROM_UTC",
        "EFFECTIVE_TO_UTC",
        "SOURCE_REFERENCE",
        "OWNER",
        "RATIONALE",
        "ROW_HASH",
    ):
        assert column in sql
    assert "PRIMARY KEY (RUN_KEY, TOPOLOGY_GRAIN, ENTITY_ID)" in sql
    assert "SELECT 'PATH' AS TOPOLOGY_GRAIN" in sql
    assert "SELECT 'LINK'" in sql
    assert "SELECT 'EDGE'" in sql
    assert "SELECT 'SITE'" in sql


def test_topology_stage_reads_pinned_feature_bindings_and_governed_refs_without_scores():
    sql = SCRIPT.read_text().upper()
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_TOPOLOGY(RUN_KEY VARCHAR)" in sql
    assert "QOE_V2_INPUT_BINDING" in sql
    assert "SELECT MAX_BY(B.PHYSICAL_TABLE, B.EFFECTIVE_FROM_UTC) FROM QOE_V2_INPUT_BINDING AS B" in sql
    assert "AND B.LOGICAL_INPUT = 'FEAT_SDWAN_PATH_5M'" in sql
    assert "AND B.LOGICAL_INPUT = 'FEAT_SDWAN_LINK_5M'" in sql
    assert "AND B.LOGICAL_INPUT = 'FEAT_SDWAN_EDGE_HEARTBEAT_5M'" in sql
    assert "AND B.LOGICAL_INPUT = 'FEAT_WIRELESS_SITE_5M'" in sql
    assert "QOE_V2_RUN_FEATURE_SOURCE" in sql
    assert "IDENTIFIER(:V_PATH_TABLE)" in sql
    assert "IDENTIFIER(:V_LINK_TABLE)" in sql
    assert "IDENTIFIER(:V_EDGE_TABLE)" in sql
    assert "IDENTIFIER(:V_WIRELESS_TABLE)" in sql
    assert "TOPOLOGY_REF_VERSION" in sql
    assert "R.APPROVAL_STATUS = 'APPROVED'" in sql
    assert "QOE_V2_PATH_SCORE" not in sql
    assert "QOE_V2_METRIC_SCORE" not in sql
    assert "EXCEPTION" in sql and "WHEN OTHER" in sql


def test_topology_stage_records_unknowns_and_uses_clear_dev_ids():
    sql = SCRIPT.read_text().upper()
    for column in (
        "EDGE_ID VARCHAR(256)",
        "PATH_ID VARCHAR(256)",
        "LINK_ID VARCHAR(256)",
        "UNRESOLVED_REF_KIND",
        "UNRESOLVED_REASON",
    ):
        assert column in sql
    for removed in ("EDGE_KEY_HASH", "PATH_KEY_HASH", "LINK_KEY_HASH", "SCOUT_KEY_HASH", "_KEY_VERSION", "HMAC"):
        assert removed not in sql
    assert "INSERT INTO QOE_V2_TOPOLOGY_RESOLUTION_QUEUE" in sql
    assert "TOPOLOGY_REFERENCES_UNRESOLVED" in sql


def test_topology_stage_builds_path_dim_from_the_topology_path_rows():
    sql = SCRIPT.read_text().upper()
    insert = sql[sql.index("INSERT INTO QOE_V2_PATH_DIM") :]
    insert = insert[: insert.index(";")]
    assert sql.index("DELETE FROM QOE_V2_PATH_DIM") < sql.index("INSERT INTO QOE_V2_PATH_DIM")
    assert "WHERE RUN_KEY = :RUN_KEY AND TOPOLOGY_GRAIN = 'PATH'" in insert
    assert "'PATH_FEATURE_INVENTORY'" in insert
    assert "'PATH_DIM_ROWS', V_PATH_DIM_ROWS" in sql


def test_topology_fixture_uses_synthetic_ids_and_aggregate_only_result():
    fixture = FIXTURE.read_text().upper()
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W50()" in fixture
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W50_2()" in fixture
    assert "QOE_V2_BUILD_TOPOLOGY" in fixture
    assert "QOE_V2_TOPOLOGY_REF" in fixture
    assert "QOE_V2_INPUT_BINDING" in fixture
    assert "QOE_V2_RUN_FEATURE_SOURCE" in fixture
    assert "'ROW_SET_HASH'" in fixture
    result = fixture[fixture.rfind("RETURN OBJECT_CONSTRUCT_KEEP_NULL(") :]
    for identifier in ("'EDGE_ID'", "'PATH_ID'", "'LINK_ID'", "'SITE_CODE'"):
        assert identifier not in result
    assert re.search(r"EDGE-FX-00[1-3]", fixture)


def test_topology_script_has_three_tables_and_one_run_level_procedure():
    statements = split_sql_statements(SCRIPT.read_text())
    assert len(statements) == 4
    assert all(statement.upper().startswith("CREATE TABLE IF NOT EXISTS QOE_V2_") for statement in statements[:3])
    assert statements[-1].upper().startswith("CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_TOPOLOGY")
    assert not re.search(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:VIEW|FUNCTION|TASK)\b", SCRIPT.read_text(), re.I)


def test_topology_script_and_fixture_pass_the_sql_check_validator():
    validate_inputs(
        "db/migrations/R__QOE_V2_[15]0_*.sql",
        "t1",
        "QOE_V2_TEST_W50_2",
        ROOT,
        "0" * 40,
        "db/tests/qoe_v2/fixtures/F__QOE_V2_50.sql",
    )
