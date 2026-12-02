import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "db/migrations/R__QOE_V2_71_site_qoe.sql"


def test_site_qoe_stage_signature_and_rerun_contract():
    sql = SCRIPT.read_text()
    assert re.search(
        r"CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_SITE_QOE"
        r"\(P_RUN_KEY VARCHAR, P_TICK_END_UTC TIMESTAMP_NTZ\)\s*RETURNS VARIANT",
        sql,
    )
    first_statement = sql.split("BEGIN", 1)[1].split(";", 1)[0]
    assert "Decision 116" in first_statement
    assert "DELETE FROM QOE_V2_SITE_QOE" in first_statement
    assert "DELETE FROM QOE_V2_SITE_QOE" in sql.split("EXCEPTION", 1)[1]
    assert "RUN_STATUS = 'VALIDATED'" in sql
    assert "QOE_V2_STAGE_STATUS" not in sql
    assert not re.search(r"\b(MERGE|UPDATE)\b", sql)
