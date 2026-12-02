import re
from pathlib import Path

from observe_ingest.feature_manifest import load_feature_manifest

REPO = Path(__file__).parents[2]
MIGRATION = REPO / "db" / "migrations" / "V1.5.0__qoe_feature_tables.sql"
EDGE_QUALITY_MIGRATION = REPO / "db" / "migrations" / "V1.5.3__qoe_sdwan_edge_quality.sql"
ENVELOPE = {
    "INCIDENT_ID", "BUCKET_START_UTC", "BUCKET_END_UTC", "TICK_END_UTC", "REPLAY_MODE",
    "ARRIVAL_CUTOFF_UTC", "FEATURE_VERSION", "OPAL_SHA256", "FEATURE_MATERIALIZATION_ID",
    "SOURCE_DATASET_IDS", "SCOPE_HASH", "CONTEXT_HASH", "CREATED_AT_UTC",
}
PK_SUFFIX = (
    "BUCKET_END_UTC", "REPLAY_MODE", "FEATURE_VERSION", "SCOPE_HASH", "CONTEXT_HASH",
    "FEATURE_MATERIALIZATION_ID",
)
PKS = {
    "sdwan_edge_heartbeat_5m": ("INCIDENT_ID", "EDGE_ID", *PK_SUFFIX),
    "sdwan_link_5m": ("INCIDENT_ID", "EDGE_ID", "LINK_ID", *PK_SUFFIX),
    "sdwan_path_5m": ("INCIDENT_ID", "EDGE_ID", "PATH_ID", *PK_SUFFIX),
    "wireless_site_5m": ("INCIDENT_ID", "SITE_CODE", *PK_SUFFIX),
    "controlup_test_5m": ("INCIDENT_ID", "SCOUT_ID", "SUB_TYPE", "SITE_CODE", *PK_SUFFIX),
    "qoe_collector_guard_5m": ("INCIDENT_ID", "SOURCE_FAMILY", *PK_SUFFIX),
    "sdwan_edge_quality_5m": ("INCIDENT_ID", "EDGE_ID", "DIRECTION", *PK_SUFFIX),
}


def _table(sql: str, name: str) -> str:
    match = re.search(rf"CREATE TABLE IF NOT EXISTS {name} \((.*?)\n\);", sql, re.S)
    assert match, f"missing table {name}"
    return match.group(1)


def _columns(body: str) -> set[str]:
    return {
        line.strip().split()[0].upper()
        for line in body.splitlines()
        if line.strip()
        and not line.strip().upper().startswith("CONSTRAINT ")
        and not line.strip().startswith("(")
    }


def test_feature_migrations_create_the_contract_feature_tables_and_clear_id_grains():
    sql = (MIGRATION.read_text() + EDGE_QUALITY_MIGRATION.read_text()).upper()
    manifest = load_feature_manifest()
    for route in manifest.routes:
        body = _table(sql, route.target_table)
        columns = _columns(body)
        expected = ENVELOPE | {field.upper() for field in route.output_fields}
        if route.feature_name in {
            "sdwan_edge_heartbeat_5m", "sdwan_link_5m", "sdwan_path_5m"
        }:
            expected -= {"REFERENCE_AS_OF_UTC", "REFERENCE_POLICY"}
        if route.feature_name == "sdwan_link_5m":
            expected |= {"LOSS_PKTS_P50", "LOSS_PKTS_P95", "LOSS_PKTS_MAX"}
        if route.feature_name == "sdwan_path_5m":
            expected |= {
                f"{direction}_LOSS_PKTS_{percentile}"
                for direction in ("RX", "TX") for percentile in ("P50", "P95", "MAX")
            }
        assert expected <= columns
        assert "FEATURE_MATERIALIZATION_ID" in columns
        for old_hash in ("EDGE_KEY_HASH", "LINK_KEY_HASH", "PATH_KEY_HASH", "SCOUT_KEY_HASH"):
            assert old_hash not in columns
        pk = re.search(r"PRIMARY KEY\s*\((.*?)\)", body, re.S)
        assert pk
        pk_columns = tuple(part.strip() for part in pk.group(1).replace("\n", " ").split(","))
        assert pk_columns == PKS[route.feature_name]
        for column in pk_columns:
            definition = re.search(rf"^\s*{column}\s+[^,]+", body, re.M)
            assert definition and " NOT NULL" in definition.group(0)
        site_code = re.search(r"^\s*SITE_CODE\s+[^,]+", body, re.M)
        if route.feature_name in {"sdwan_edge_heartbeat_5m", "sdwan_link_5m", "sdwan_path_5m", "sdwan_edge_quality_5m"}:
            assert site_code and " NOT NULL" not in site_code.group(0)
        if route.feature_name == "controlup_test_5m":
            assert site_code and " NOT NULL" in site_code.group(0)


def test_v150_lineage_and_materialization_contracts_are_pinned_and_non_destructive():
    sql = MIGRATION.read_text().upper()
    lineage = _columns(_table(sql, "QOE_FEAT_SOURCE_LINEAGE"))
    assert lineage == {
        "FEATURE_MATERIALIZATION_ID", "FEATURE_TABLE", "FEATURE_VERSION", "OPAL_SHA256",
        "FEATURE_CONTEXT_HASH", "SOURCE_DATASET_ID", "ROUTE", "SOURCE_ORDINAL", "SCOPE_KIND", "SCOPE_VERSION",
        "SCOPE_HASH", "CONTEXT_HASH", "INGEST_RUN_ID", "CREATED_AT_UTC",
    }
    lineage_body = _table(sql, "QOE_FEAT_SOURCE_LINEAGE")
    lineage_pk = re.search(r"PRIMARY KEY\s*\((.*?)\)", lineage_body, re.S)
    assert lineage_pk
    lineage_pk_columns = tuple(
        part.strip() for part in lineage_pk.group(1).replace("\n", " ").split(",")
    )
    assert lineage_pk_columns == (
        "FEATURE_MATERIALIZATION_ID", "SOURCE_DATASET_ID", "ROUTE", "SCOPE_KIND",
        "SCOPE_VERSION", "SCOPE_HASH", "CONTEXT_HASH",
    )
    for column in lineage_pk_columns:
        definition = re.search(rf"^\s*{column}\s+[^,]+", lineage_body, re.M)
        assert definition and " NOT NULL" in definition.group(0)
    materialization = _columns(_table(sql, "QOE_FEAT_MATERIALIZATION"))
    assert materialization == {
        "FEATURE_MATERIALIZATION_ID", "FEATURE_TABLE", "FEATURE_VERSION", "OPAL_SHA256",
        "FEATURE_CONTEXT_HASH", "REPLAY_MODE", "WINDOW_START_UTC", "WINDOW_END_UTC", "INGEST_RUN_ID",
        "STATUS", "STARTED_AT_UTC", "COMPLETED_AT_UTC", "ROW_COUNT", "ROW_SET_HASH",
    }
    assert re.search(r"FEATURE_MATERIALIZATION_ID VARCHAR\(64\) NOT NULL PRIMARY KEY", sql)
    assert "STATUS IN ('STARTED', 'COMPLETED', 'FAILED')" in sql
    assert "WINDOW_START_UTC < WINDOW_END_UTC" in sql
    assert len(re.findall(r"CREATE TABLE IF NOT EXISTS", sql)) == 8
    for forbidden in ("DROP ", "DELETE ", "TRUNCATE ", "ALTER ", "GRANT ", "REVOKE ", "INSERT ", "UPDATE "):
        assert forbidden not in sql


def test_v151_adds_only_nullable_source_detail_to_lineage():
    migration = REPO / "db" / "migrations" / "V1.5.1__qoe_feature_lineage_source_detail.sql"
    sql = migration.read_text().upper()
    assert "ALTER TABLE QOE_FEAT_SOURCE_LINEAGE" in sql
    assert "ADD COLUMN IF NOT EXISTS SOURCE_DETAIL VARIANT" in sql
    for table in (
        "QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M",
        "QOE_FEAT_SDWAN_LINK_5M",
        "QOE_FEAT_SDWAN_PATH_5M",
    ):
        assert f"ALTER TABLE {table}" in sql
        assert "ADD COLUMN IF NOT EXISTS REFERENCE_AS_OF_UTC TIMESTAMP_NTZ" in sql
        assert "ADD COLUMN IF NOT EXISTS REFERENCE_POLICY VARCHAR(64)" in sql
    for forbidden in ("DROP ", "DELETE ", "TRUNCATE ", "GRANT ", "REVOKE ", "INSERT ", "UPDATE "):
        assert forbidden not in sql


def test_current_manifest_output_fields_exist_in_v150_plus_v151():
    migration = (MIGRATION.read_text() + EDGE_QUALITY_MIGRATION.read_text()).upper()
    additive = (REPO / "db/migrations/V1.5.1__qoe_feature_lineage_source_detail.sql").read_text().upper()
    manifest = load_feature_manifest()
    for route in manifest.routes:
        body = _table(migration, route.target_table)
        columns = _columns(body)
        for field in route.output_fields:
            name = field.upper()
            if name not in columns:
                assert re.search(
                    rf"ALTER TABLE {route.target_table}.*?ADD COLUMN IF NOT EXISTS {name}\s+",
                    additive,
                    re.S,
                )


def test_v152_relaxes_only_guard_prefix_metrics_to_nullable():
    migration = (REPO / "db/migrations/V1.5.2__qoe_guard_nullable_prefix_metrics.sql").read_text().upper()
    assert migration.count("ALTER TABLE QOE_FEAT_COLLECTOR_GUARD_5M") == 4
    for column in (
        "LARGEST_PREFIX_STALE_SHARE", "STALE_PREFIX_COUNT", "PREFIX_COUNTS", "UNRESOLVED_PREFIX_STALE_COUNT"
    ):
        assert f"ALTER COLUMN {column} DROP NOT NULL" in migration
    assert "ADD COLUMN" not in migration
    for forbidden in ("DROP TABLE", "DELETE ", "TRUNCATE ", "GRANT ", "REVOKE ", "INSERT ", "UPDATE "):
        assert forbidden not in migration


def test_v153_edge_quality_contract_types_nullability_and_primary_key():
    migration = REPO / "db" / "migrations" / "V1.5.3__qoe_sdwan_edge_quality.sql"
    sql = migration.read_text().upper()
    body = _table(sql, "QOE_FEAT_SDWAN_EDGE_QUALITY_5M")
    expected_types = {
        "INCIDENT_ID": "VARCHAR(32) NOT NULL",
        "BUCKET_START_UTC": "TIMESTAMP_NTZ NOT NULL",
        "BUCKET_END_UTC": "TIMESTAMP_NTZ NOT NULL",
        "TICK_END_UTC": "TIMESTAMP_NTZ NOT NULL",
        "REPLAY_MODE": "VARCHAR(16) NOT NULL",
        "ARRIVAL_CUTOFF_UTC": "TIMESTAMP_NTZ",
        "FEATURE_VERSION": "VARCHAR(64) NOT NULL",
        "OPAL_SHA256": "VARCHAR(64) NOT NULL",
        "FEATURE_MATERIALIZATION_ID": "VARCHAR(64) NOT NULL",
        "SOURCE_DATASET_IDS": "ARRAY NOT NULL",
        "SCOPE_HASH": "VARCHAR(64) NOT NULL",
        "CONTEXT_HASH": "VARCHAR(64) NOT NULL",
        "CREATED_AT_UTC": "TIMESTAMP_NTZ NOT NULL",
        "EDGE_ID": "VARCHAR(256) NOT NULL",
        "SITE_CODE": "VARCHAR(32)",
        "STATE_PREFIX": "VARCHAR(8) NOT NULL",
        "DIRECTION": "VARCHAR(2) NOT NULL",
        "AVG_LATENCY_MS": "FLOAT",
        "N_LATENCY_SAMPLES": "INTEGER NOT NULL",
        "AVG_JITTER_MS": "FLOAT",
        "N_JITTER_SAMPLES": "INTEGER NOT NULL",
        "LOST_PKTS_SUM": "FLOAT",
        "N_LOSS_SAMPLES": "INTEGER NOT NULL",
        "REFERENCE_AS_OF_UTC": "TIMESTAMP_NTZ",
        "REFERENCE_POLICY": "VARCHAR",
    }
    assert _columns(body) == set(expected_types)
    for column, definition in expected_types.items():
        assert re.search(rf"^\s*{column}\s+{re.escape(definition)}(?:,|$)", body, re.M)
    pk = re.search(r"PRIMARY KEY\s*\((.*?)\)", body, re.S)
    assert pk
    assert tuple(part.strip() for part in pk.group(1).replace("\n", " ").split(",")) == (
        "INCIDENT_ID", "EDGE_ID", "DIRECTION", "BUCKET_END_UTC", "REPLAY_MODE",
        "FEATURE_VERSION", "SCOPE_HASH", "CONTEXT_HASH", "FEATURE_MATERIALIZATION_ID",
    )
    assert "DIRECTION IN ('RX', 'TX')" in body
