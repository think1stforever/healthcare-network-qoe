import re
from pathlib import Path

from observe_publish import contracts

ROOT = Path(__file__).resolve().parents[1]
BOOTSTRAP = ROOT / "db" / "bootstrap" / "observe_sync"
BOOTSTRAP_FILES = (
    "01_admin_health_ops_setup.sql",
    "02_post_object_grants_admin.sql",
    "03_rollback_admin.sql",
    "04_read_only_grant_audit.sql",
)
PUBLISHER_DB_ROLE = "NETOPS_DB.OBS_SYNC_PUBLISHER_DR"
EXPORT_SQL = ROOT / "db" / "migrations" / "R__OBS_SYNC_10_export_views.sql"
DEPLOY_WORKFLOW = ROOT / ".github" / "workflows" / "deploy_obs_sync.yml"
RUN_WORKFLOW = ROOT / ".github" / "workflows" / "obs_sync_publish_run.yml"
GENERAL_WORKFLOW = ROOT / ".github" / "workflows" / "deploy_snowflake_schema.yml"
EXPECTED_SOURCES = {
    "V_OBS_EXPORT_SITE_QOE": "QOE_V2_SITE_QOE",
    "V_OBS_EXPORT_COMPONENT_SCORE": "QOE_V2_COMPONENT_SCORE",
    "V_OBS_EXPORT_EDGE_SCORE": "QOE_V2_EDGE_SCORE",
    "V_OBS_EXPORT_PATH_SCORE": "QOE_V2_PATH_SCORE",
}
VIEW_STATEMENT = re.compile(
    r"\bCREATE\s+(?:OR\s+REPLACE\s+)?SECURE\s+VIEW\s+([A-Z0-9_.]+)\b(.*?);",
    re.IGNORECASE | re.DOTALL,
)


def _bootstrap_sql():
    return "\n".join((BOOTSTRAP / name).read_text() for name in BOOTSTRAP_FILES)


def _view_statements():
    matches = VIEW_STATEMENT.findall(EXPORT_SQL.read_text())
    return {name.rsplit(".", 1)[-1].upper(): f"{name} {body}".upper() for name, body in matches}


def test_bootstrap_requires_zero_accountadmin_useradmin_or_sysadmin():
    sql = _bootstrap_sql().upper()
    assert "USE ROLE ACCOUNTADMIN" not in sql
    assert "USE ROLE HEALTH_OPS_USERADMIN_ROLE" not in sql
    assert "USE ROLE USERADMIN" not in sql
    assert "USE ROLE SYSADMIN" not in sql
    assert "CREATE EXTERNAL ACCESS INTEGRATION" not in sql
    assert "CREATE NETWORK RULE" not in sql
    assert "ALTER USER" not in sql
    assert "SECRET_STRING" not in sql
    assert "QOE_OBSERVE_EAI" not in sql
    assert not re.search(r"\bAUTHORIZATION\b.{0,80}\bBEARER\s+[A-Z0-9._~+/-]{12,}", sql, re.DOTALL)


def test_publisher_database_role_grants_are_least_privilege_and_exclude_prod_and_raw_tables():
    sql = _bootstrap_sql().upper()
    assert f"CREATE DATABASE ROLE IF NOT EXISTS {PUBLISHER_DB_ROLE}" in sql
    grants = re.findall(r"\bGRANT\b.*?;", sql, flags=re.DOTALL)
    dr_grants = [stmt for stmt in grants if f"TO DATABASE ROLE {PUBLISHER_DB_ROLE}" in stmt]
    assert len(dr_grants) == 11
    for statement in dr_grants:
        assert "NETOPS_DB_PROD" not in statement
        assert not re.search(r"\b(?:ALL\s+|FUTURE\s+)?TABLES?\s+IN\s+SCHEMA\b", statement)
        assert not re.search(r"\bQOE_V2_(?:SITE_QOE|COMPONENT_SCORE|EDGE_SCORE|PATH_SCORE)\b", statement)
        assert "QOE_V2_REPLAY_TICK" not in statement
        assert "DELETE" not in statement
    assert f"GRANT DATABASE ROLE {PUBLISHER_DB_ROLE} TO ROLE {{{{OBS_SYNC_PUBLISHER_ROLE}}}}" in sql
    assert "GRANT USAGE ON WAREHOUSE NETOPS_WH_S TO ROLE {{OBS_SYNC_PUBLISHER_ROLE}}" in sql
    assert f"REVOKE DATABASE ROLE {PUBLISHER_DB_ROLE} FROM ROLE {{{{OBS_SYNC_PUBLISHER_ROLE}}}}" in sql


def test_export_views_and_versioned_config_gate_eligible_ticks():
    views = _view_statements()
    assert set(views) == set(EXPECTED_SOURCES)
    for name, source in EXPECTED_SOURCES.items():
        statement = views[name]
        assert all(
            contract in statement
            for contract in (
                "COPY GRANTS",
                source,
                "QOE_V2_REPLAY_TICK",
            )
        )
        # Allowlist gating must live outside the time-traveled view so approvals
        # committed after AS_OF_TIMESTAMP are never hidden by AT(TIMESTAMP => ?).
        assert "OBS_SYNC_RUN_ALLOWLIST" not in statement

    config_path = ROOT / "db" / "migrations" / "V1.7.0__obs_sync_config_and_allowlist.sql"
    config_sql = " ".join(config_path.read_text().upper().split())
    route_config = re.search(r"OBS_SYNC_ROUTE_CONFIG\s*\((.*?)\);", config_sql).group(1)
    allowlist = re.search(r"OBS_SYNC_RUN_ALLOWLIST\s*\((.*?)\);", config_sql).group(1)
    assert all(
        contract in route_config
        for contract in (
            "CONFIG_VERSION NUMBER(18, 0) NOT NULL",
            "EFFECTIVE_FROM_UTC TIMESTAMP_NTZ NOT NULL",
            "PRIMARY KEY (ROUTE, CONFIG_VERSION)",
        )
    )
    assert all(
        contract in allowlist
        for contract in (
            "ALLOWLIST_VERSION NUMBER(18, 0) NOT NULL",
            "EFFECTIVE_FROM_UTC TIMESTAMP_NTZ NOT NULL",
            "IS_ACTIVE BOOLEAN NOT NULL",
            "PRIMARY KEY (TICK_END_UTC, ALLOWLIST_VERSION)",
        )
    )

    send_sql_path = ROOT / "db" / "observe_sync" / "V1.0.0__obs_sync_usage_and_chunk_ledger.sql"
    send_sql = " ".join(send_sql_path.read_text().upper().split())
    route_usage = re.search(r"OBS_SYNC_ROUTE_USAGE\s*\((.*?)\);", send_sql).group(1)
    chunk_ledger = re.search(r"OBS_SYNC_CHUNK_LEDGER\s*\((.*?)\);", send_sql).group(1)
    assert "CONFIG_VERSION NUMBER(18, 0)" in route_usage
    assert "PRIMARY KEY (ROUTE, WINDOW_START_UTC)" in route_usage
    assert "CONFIG_VERSION NUMBER(18, 0)" in chunk_ledger
    assert "ALLOWLIST_VERSION NUMBER(18, 0)" in chunk_ledger
    assert "PRIMARY KEY (ROUTE, RUN_KEY, TICK_END_UTC, CHUNK_NO)" in chunk_ledger

    ledger_sql = " ".join((ROOT / "observe_publish" / "sf_ledger.py").read_text().upper().split())
    assert all(
        contract in ledger_sql
        for contract in (
            "SELECT ROUTE, CONFIG_VERSION, EFFECTIVE_FROM_UTC",
            "ORDER BY ROUTE, EFFECTIVE_FROM_UTC, CONFIG_VERSION",
            "F.VALUE:CONFIG_VERSION::NUMBER CONFIG_VERSION",
            "F.VALUE:ALLOWLIST_VERSION::NUMBER ALLOWLIST_VERSION",
            "DEF LAST_SENT_STATE(",
            "SELECT MAX(TICK_END_UTC) AS LAST_SENT_TICK_UTC",
            "WHERE STATUS = 'SENT'",
            "SELECT ROUTE, CONFIG_VERSION, ALLOWLIST_VERSION",
            "WHERE EXISTS (SELECT 1 FROM {RUN_ALLOWLIST_TABLE} AS A",
            "AND A.IS_ACTIVE = TRUE AND A.EFFECTIVE_FROM_UTC <= CURRENT_TIMESTAMP()",
        )
    )


def test_export_views_select_exact_contract_projection():
    statements = {
        name.rsplit(".", 1)[-1].upper(): body for name, body in VIEW_STATEMENT.findall(EXPORT_SQL.read_text())
    }
    assert set(statements) == set(EXPECTED_SOURCES)
    for view_name in EXPECTED_SOURCES:
        route_name = view_name.removeprefix("V_OBS_EXPORT_").lower()
        definition = contracts.ROUTES[route_name]
        match = re.search(
            rf"\bAS\s+SELECT\b(.*?)\bFROM\s+{re.escape(definition.source_table)}\s+AS\s+S\b",
            statements[view_name],
            re.IGNORECASE | re.DOTALL,
        )
        assert match is not None, view_name
        actual = []
        for item in match.group(1).split(","):
            projection = re.fullmatch(
                r'S\s*\.\s*([A-Z_][A-Z0-9_]*)\s+AS\s+"([^"]+)"',
                item.strip(),
                re.IGNORECASE,
            )
            assert projection is not None, (view_name, item)
            actual.append((projection.group(1).casefold(), projection.group(2)))
        fields = definition.key_fields + definition.context_fields + definition.value_fields
        expected = [(field.name.casefold(), field.name) for field in fields]
        assert actual == expected


def test_export_views_reject_known_hash_collisions():
    sql = EXPORT_SQL.read_text().upper()
    assert not re.search(r"\bSHA256\s*\(", sql)
    assert not re.search(r"COALESCE\s*\(\s*SITE_CODE\s*,\s*''\s*\)", sql)


def test_send_deploy_workflow_is_manual_and_uses_separate_history():
    workflow = DEPLOY_WORKFLOW.read_text()
    assert re.search(r"(?m)^\s*workflow_dispatch:", workflow)
    assert not re.search(r"(?m)^\s*(?:push|pull_request):", workflow)
    assert re.search(r"(?m)^\s*apply:\s*$", workflow)
    assert re.search(r"(?m)^\s*default:\s*false\s*$", workflow)
    assert "NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_SCHEMACHANGE_HISTORY" in workflow
    assert '--snowflake-warehouse "$SF_WAREHOUSE"' in workflow
    assert re.search(r"--root-folder\s+observe_sync", workflow)
    assert re.search(r'--change-history-table\s+"?\$SF_HISTORY"?', workflow)
    assert re.search(r"(?m)^\s*environment:\s*snowflake-obs_sync-send", workflow)
    assert "/tmp/sf_pkey.pem" not in workflow
    assert "umask 077" in workflow
    assert "mktemp" in workflow
    assert not re.search(r"\bALTER\s+TASK\b", workflow, re.IGNORECASE)
    general = GENERAL_WORKFLOW.read_text()
    assert "db/observe_sync/**" not in general
    assert "OBS_SYNC_SCHEMACHANGE_HISTORY" not in general
    assert not re.search(r"\bALTER\s+TASK\b[^;]*\bRESUME\b", general, re.IGNORECASE | re.DOTALL)


def test_publish_run_workflow_defaults_to_preflight_and_isolates_token():
    workflow = RUN_WORKFLOW.read_text()
    assert re.search(r"(?m)^\s*workflow_dispatch:", workflow)
    assert not re.search(r"(?m)^\s*(?:push|pull_request|schedule):", workflow)
    assert re.search(r"(?m)^\s*preflight_only:\s*$", workflow)
    assert re.search(r"(?m)^\s*default:\s*true\s*$", workflow)
    assert "environment: snowflake-obs_sync-send" in workflow
    assert "python -m observe_publish.runner --preflight-only" in workflow
    assert "python -m observe_publish.runner\n" in workflow
    assert "OBSERVE_INGEST_TOKEN: ${{ secrets.OBS_SYNC_OBSERVE_INGEST_TOKEN_DEV }}" in workflow
    assert "OBS_SYNC_OBSERVE_INGEST_TOKEN_DEV" not in workflow.split("Run OBS_SYNC external publisher once")[0]
    assert "vars.OBS_SYNC_PUBLISHER_ROLE ||" not in workflow
    assert "SNOWFLAKE_ROLE: ${{ vars.OBS_SYNC_PUBLISHER_ROLE }}" in workflow
    assert "Validate audited OBS_SYNC runtime role" in workflow


def test_schemachange_names_are_valid_and_versions_unique_within_each_root():
    pattern = re.compile(r"(?:V(?P<version>\d+\.\d+\.\d+)__[A-Za-z0-9_-]+|R__[A-Za-z0-9_-]+)\.sql")
    for root in (ROOT / "db" / "migrations", ROOT / "db" / "observe_sync"):
        migrations = sorted(root.glob("*.sql"))
        assert migrations
        versions = []
        for path in migrations:
            match = pattern.fullmatch(path.name)
            assert match, path.name
            if match.group("version"):
                versions.append(match.group("version"))
        assert len(versions) == len(set(versions)), root
