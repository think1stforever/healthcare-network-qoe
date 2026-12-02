import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "db/migrations/R__QOE_V2_70_coverage.sql"
FIXTURE = ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_70.sql"


def test_coverage_stage_signature_and_rerun_contract():
    sql = SCRIPT.read_text()
    assert re.search(
        r"CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_COVERAGE"
        r"\(P_RUN_KEY VARCHAR, P_TICK_END_UTC TIMESTAMP_NTZ\)\s*RETURNS VARIANT",
        sql,
    )
    body = sql.split("BEGIN", 1)[1]
    first_statement = body.split(";", 1)[0]
    assert "Decision 116" in body.split("DELETE FROM QOE_V2_COVERAGE", 1)[0]
    assert "DELETE FROM QOE_V2_COVERAGE" in first_statement
    assert "DELETE FROM QOE_V2_COVERAGE" in sql.split("EXCEPTION", 1)[1]
    assert "RUN_STATUS = 'VALIDATED'" in sql
    assert "QOE_V2_STAGE_STATUS" not in sql
    assert not re.search(r"\b(MERGE|UPDATE)\b", sql)


def test_coverage_reads_inputs_through_run_bindings_only():
    sql = SCRIPT.read_text().upper()
    assert "IDENTIFIER(:V_LINEAGE_TABLE)" in sql
    assert "FEAT_CONTROLUP" not in sql
    assert not re.search(r"\b(?:INSERT\s+INTO|DELETE\s+FROM)\s+(?:\w+\.)*QOE_FEAT_", sql)


def test_fixture_uses_its_own_binding_set():
    fixture = FIXTURE.read_text()
    bindings = re.findall(r"\('(fixture[^']*)','(?:FEAT_[A-Z0-9_]+)'", fixture)
    assert bindings and set(bindings) == {"fixture-70"}
    assert "PROCEDURE QOE_V2_TEST_W70()" in fixture
