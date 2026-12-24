from pathlib import Path

REPO = Path(__file__).parents[2]


def test_v120_migration_adds_scope_and_context_lineage_without_deleting_rows():
    migration = REPO / "db" / "migrations" / "V1.2.0__immutable_landing_context_and_projections.sql"
    sql = migration.read_text().upper()
    for table in ("OBSERVE_RAW_LANDING", "OBSERVE_INGEST_RUN"):
        assert f"ALTER TABLE {table}" in sql
        for column in ("INCIDENT_ID", "ROUTE_ID", "SCOPE_HASH", "SCOPE_VERSION", "SCOPE_KIND", "CONTEXT_HASH"):
            assert column in sql
    for table in (
        "QOE_NORMALIZED_METRIC", "QOE_FEATURE_5M", "QOE_COMPONENT_SCORE", "QOE_ENTITY_SNAPSHOT",
        "QOE_REFERENCE_SNAPSHOT",
    ):
        assert f"ALTER TABLE {table}" in sql
        for column in (
            "SOURCE_LANDING_KEY", "INCIDENT_ID", "REQUEST_WINDOW_START", "REQUEST_WINDOW_END",
            "SCOPE_HASH", "SCOPE_VERSION", "SCOPE_KIND", "CONTEXT_HASH",
        ):
            assert column in sql
    assert "SOURCE_SCHEMA_HASH" in sql
    assert "BUCKET_START_UTC DROP NOT NULL" in sql
    assert "BUCKET_END_UTC DROP NOT NULL" in sql
    assert "FEATURE_NAME DROP NOT NULL" in sql
    assert "METRIC_NAME DROP NOT NULL" in sql
    assert "ENTITY_KEY_HASH DROP NOT NULL" in sql
    assert "DROP TABLE" not in sql
    assert "DELETE FROM" not in sql
    assert "TRUNCATE TABLE" not in sql


def test_v120_migration_backfills_legacy_context_from_the_first_seen_run():
    migration = REPO / "db" / "migrations" / "V1.2.0__immutable_landing_context_and_projections.sql"
    sql = migration.read_text().upper()
    assert "RAW_MANIFEST:ROUTE_ID" in sql
    assert "COALESCE(RAW_MANIFEST:ROUTE_ID::STRING, SOURCE_DATASET_ID)" in sql
    assert "LANDING.RUN_ID = RUN.RUN_ID" in sql
    assert "INCIDENT_ID = RUN.INCIDENT_ID" in sql
    assert "SCOPE_HASH = RUN.SCOPE_HASH" in sql



def test_v140_alert_table_contract_is_table_only_and_nondestructive():
    import re

    sql = (REPO / "db/migrations/V1.4.0__observe_ingest_alert.sql").read_text().upper()
    assert "CREATE TABLE IF NOT EXISTS OBSERVE_INGEST_ALERT" in sql
    assert len(re.findall(r"CREATE TABLE", sql)) == 1
    required = {
        "ALERT_KEY": r"VARCHAR\(64\)\s+NOT NULL PRIMARY KEY",
        "RUN_ID": r"VARCHAR\(64\)\s+NOT NULL",
        "SOURCE_DATASET_ID": r"VARCHAR\(32\)\s+NOT NULL",
        "ROUTE_ID": r"VARCHAR\(128\),",
        "MANIFEST_VERSION": r"VARCHAR\(32\)\s+NOT NULL",
        "ALERT_TYPE": r"VARCHAR\(16\)\s+NOT NULL",
        "STARTED_AT": r"TIMESTAMP_NTZ\s+NOT NULL",
        "ENDED_AT": r"TIMESTAMP_NTZ,",
        "DURATION_S": r"NUMBER\(20,9\)\s+NOT NULL",
        "THRESHOLD_S": r"NUMBER\(20,9\)\s+NOT NULL",
        "DETECTED_AT": r"TIMESTAMP_NTZ\s+NOT NULL",
        "DETECTED_BY_RUN_ID": r"VARCHAR\(64\),",
        "NOTIFIED": r"BOOLEAN\s+NOT NULL DEFAULT FALSE",
    }
    for column, declaration in required.items():
        assert re.search(rf"\b{column}\s+{declaration}", sql)
    for forbidden in ("DROP", "DELETE", "TRUNCATE", "ALTER", "GRANT", "REVOKE", "INSERT", "UPDATE"):
        assert not re.search(rf"\b{forbidden}\b", sql)
    for object_type in ("TASK", "PROCEDURE", "VIEW", "NOTEBOOK", "STAGE"):
        assert f"CREATE {object_type}" not in sql
