import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MIGRATION = ROOT / "db/migrations/R__QOE_V2_30_metric_scoring.sql"
FIXTURE = ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_30.sql"


def sql_text():
    return MIGRATION.read_text().upper()


def test_stage_contract_and_owned_tables():
    sql = sql_text()
    for name in ("PATH_BASELINE", "METRIC_SCORE", "PATH_SCORE"):
        assert f"CREATE TABLE IF NOT EXISTS QOE_V2_{name}" in sql
    assert "QOE_V2_BUILD_BASELINES_AND_METRICS(P_RUN_KEY VARCHAR," in sql
    assert "P_TICK_END_UTC TIMESTAMP_NTZ)" in sql
    assert "RETURNS VARIANT" in sql
    assert "INSERT INTO QOE_V2_PATH_SCORE" not in sql
    assert sql.index("DELETE FROM QOE_V2_METRIC_SCORE") < sql.index("LET V_RUN_CONTEXT")
    assert "P_TICK_END_UTC <= V_WINDOW_START_UTC OR P_TICK_END_UTC > V_WINDOW_END_UTC" in sql
    assert "LEFT(SQLERRM, 500)" in sql and "SQLSTATE" in sql
    assert "OBJECT_CONSTRUCT_KEEP_NULL" in sql
    assert not any(term in sql for term in ("CREATE OR REPLACE TABLE", "CREATE VIEW", "CREATE FUNCTION", "CREATE TASK"))


def test_inputs_are_bound_and_baseline_uses_site_direction_hour():
    sql = sql_text()
    for term in (
        "QOE_V2_INPUT_BINDING",
        "LOGICAL_INPUT = 'FEAT_SDWAN_PATH_5M'",
        "LOGICAL_INPUT = 'REFERENCE_SNAPSHOT'",
    ):
        assert term in sql
    assert "IDENTIFIER(:V_PATH_TABLE)" in sql and "IDENTIFIER(:V_REFERENCE_TABLE)" in sql
    assert not re.search(r"FROM\s+(?:QOE_FEAT_SDWAN_PATH_5M|QOE_REFERENCE_SNAPSHOT)\b", sql)
    assert "BASELINE_GRAIN" in sql and "EDGE_FALLBACK" in sql
    assert "SITE_CODE" in sql and "UTC_HOUR" in sql
    baseline_ddl_start = sql.index("CREATE TABLE IF NOT EXISTS QOE_V2_PATH_BASELINE")
    baseline_ddl_end = sql.index("CREATE TABLE IF NOT EXISTS QOE_V2_METRIC_SCORE")
    baseline_ddl = sql[baseline_ddl_start:baseline_ddl_end]
    baseline_insert_start = sql.index("INSERT INTO QOE_V2_PATH_BASELINE")
    baseline_insert_end = sql.index("INSERT INTO QOE_V2_METRIC_SCORE")
    baseline_insert = sql[baseline_insert_start:baseline_insert_end]
    assert "PATH_ID VARCHAR(256) NOT NULL" in baseline_ddl
    assert re.search(r"PRIMARY KEY\s*\([\s\S]*?\bPATH_ID\b", baseline_ddl)
    assert "'EDGE_FALLBACK',\n        '*',\n        SITE_CODE" in baseline_insert
    assert all(term not in sql for term in ("PATH_KEY_HASH", "EDGE_KEY_HASH"))
    projection = (ROOT / "observe_ingest/projections.py").read_text()
    hashing = (ROOT / "observe_ingest/hashing.py").read_text()
    assert "_aggregate_reference_key(dataset_id)" in projection
    assert "CONCAT_WS(CHR(31)" in projection
    assert '("site_code", "direction", "utc_hour")' in hashing
    assert "CHR(31)" in sql and "SOURCE_PAYLOAD_HASH" in sql


def test_b7_d8_and_missing_metrics_are_explicit():
    sql = sql_text()
    for name in ("PATH_TTL_S", "PATH_TTL_CAP_S", "NO_RECENT_VALUE"):
        assert name in sql
    for name in ("LOSS_PKTS_P50", "LOSS_PKTS_P95", "LOSS_PKTS_MAX", "LOSS_PCT_UNAVAILABLE"):
        assert name in sql
    assert all(term in sql for term in ("S.PACKET_COUNT_VALUE", "S.PACKET_COUNT_P95", "S.PACKET_COUNT_MAX"))


def test_versioned_knots_enforce_monotonicity_and_owner_parameters():
    sql = sql_text()
    for term in (
        "KNOT_SCOPE = 'ABSOLUTE'",
        "KNOT_SCOPE = 'RELATIVE'",
        "K.PATH_ID = C.KNOT_PATH_ID",
        "K.PATH_ID = M.PATH_ID OR K.PATH_ID = '*'",
        "TRAFFIC_CLASS",
    ):
        assert term in sql
    fixture = FIXTURE.read_text().upper()
    assert "'GENERIC_KNOT_FALLBACK'" in fixture
    assert "'PATH-FX-001'" in fixture and "PATH-SPECIFIC MONOTONE LATENCY CURVE" in fixture
    assert "NEXT_SCORE_VALUE > SCORE_VALUE" in sql
    assert "INVALID_ZERO_FLOOR" in sql and "TAIL_CAPPED" in sql and "BASELINE_NOT_READY_ABSOLUTE_ONLY" in sql
    assert "BASELINE_NOT_PINNED" in sql
    assert "RELATIVE_SCORE_FLOOR" in sql and "LATENCY_LEAD_FACTOR" in sql
    assert "K.TRAFFIC_CLASS = 'ALL'" in sql


def test_path_score_ddl_carries_explanation_and_downstream_status():
    sql = sql_text()
    for name in (
        "WORST_METRIC",
        "WORST_DIRECTION",
        "LEGACY_SCORE_VALUE",
        "LEGACY_SCORE_STATUS",
        "DIRECTION_COVERAGE",
        "PARAMETER_STATUS",
        "B9_STATUS VARCHAR(24) NOT NULL",
        "B9_TRIGGERED BOOLEAN,",
    ):
        assert name in sql


def test_sql_check_fixture_is_synthetic_and_aggregate_only():
    fixture = FIXTURE.read_text().upper()
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W30()" in fixture
    assert "OBJECT_CONSTRUCT_KEEP_NULL" in fixture
    assert "QOE_V2_FX_FEAT_SDWAN_PATH_5M" in fixture
    assert "QOE_V2_FX_REFERENCE_SNAPSHOT" in fixture
    assert "SCENARIO AS" in fixture and "BINDING_SET" in fixture
    assert "FIXTURE_INCIDENT" in fixture
    assert "INC0010001" not in fixture
    assert "41000001" not in fixture and "41000015" not in fixture
    assert not re.search(r"SELECT[^;)]*\bINTO\b", fixture, re.IGNORECASE | re.DOTALL)


def test_loss_sample_presence_and_freshness_come_before_the_missing_percentage_reason():
    sql = (Path(__file__).resolve().parents[1] / "db/migrations/R__QOE_V2_30_metric_scoring.sql").read_text().upper()
    reasons = sql.split("DECISION 121", maxsplit=1)[1].split("END AS VALUE_REASON", maxsplit=1)[0]
    assert "WHEN M.RAW_VALUE IS NULL AND M.METRIC_NAME <> 'LOSS' THEN 'NO_SAMPLE'" in reasons
    fallback = reasons.index("WHEN M.RAW_VALUE IS NULL THEN 'LOSS_PCT_UNAVAILABLE'")
    for branch in (
        "WHEN COALESCE(M.VALUE_PRESENT, FALSE) = FALSE THEN 'NO_SAMPLE'",
        "WHEN M.AGE_S IS NULL OR M.AGE_S < 0 THEN 'NO_RECENT_VALUE'",
        "WHEN M.AGE_S > :V_PATH_TTL_S OR M.AGE_S > :V_PATH_TTL_CAP_S THEN 'NO_RECENT_VALUE'",
    ):
        assert reasons.index(branch) < fallback
    fixture = (Path(__file__).resolve().parents[1] / "db/tests/qoe_v2/fixtures/F__QOE_V2_30.sql").read_text().upper()
    assert "'LOSS_SAMPLE_REASON'" in fixture.split("CREATE OR REPLACE PROCEDURE", maxsplit=1)[0]
    assert "REASON_CODE = 'NO_SAMPLE' AND COVERAGE_STATUS = 'NO_DATA'" in fixture
