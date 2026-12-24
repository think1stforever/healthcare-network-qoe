from pathlib import Path

from scripts.qoe_v2_sql_check import split_sql_statements, validate_inputs

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "db/migrations/R__QOE_V2_51_topology_refs.sql"


def test_topology_ref_derivation_is_one_procedure_that_replaces_only_its_derived_rows():
    sql = SCRIPT.read_text().upper()
    statements = split_sql_statements(SCRIPT.read_text())
    assert len(statements) == 1
    signature = "CREATE OR REPLACE PROCEDURE QOE_V2_DERIVE_TOPOLOGY_REFS(P_RUN_KEY VARCHAR, P_REF_VERSION VARCHAR)"
    assert signature in statements[0].upper()
    delete = sql.index("DELETE FROM QOE_V2_TOPOLOGY_REF")
    assert delete < sql.index("INSERT INTO QOE_V2_TOPOLOGY_REF")
    assert "WHERE REF_VERSION = :P_REF_VERSION AND REF_VALUE:REF_SOURCE::VARCHAR = 'DERIVED';" in sql[delete:]
    assert "LEFT JOIN OWNED AS O" in sql and "WHERE O.ENTITY_ID IS NULL" in sql


def test_topology_ref_script_and_fixture_pass_the_sql_check_validator():
    validate_inputs(
        "db/migrations/R__QOE_V2_[15][01]_*.sql",
        "t1",
        "QOE_V2_TEST_W50_REFS",
        ROOT,
        "0" * 40,
        "db/tests/qoe_v2/fixtures/F__QOE_V2_51.sql",
    )
