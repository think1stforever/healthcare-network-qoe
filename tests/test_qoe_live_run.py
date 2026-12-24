from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pytest

from scripts import qoe_live_run

_NOTEBOOK_SECRET_BINDING = "'cred' = NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET"


def _mock_snowflake_connector(monkeypatch, connector) -> None:
    original_import_module = qoe_live_run.importlib.import_module
    monkeypatch.setattr(
        qoe_live_run.importlib,
        "import_module",
        lambda name: connector if name == "snowflake.connector" else original_import_module(name),
    )


def _write_variables_file(path: Path) -> None:
    path.write_text(
        "\n".join([
            'variable "azure_subscription_id" {',
            '  default = "00000000-0000-0000-0000-000000000000"',
            "}",
            'variable "observe_customer_id" {',
            '  default = "123456789012"',
            "}",
            'variable "key_vault_name" {',
            '  default = "kv-default"',
            "}",
            'variable "key_vault_resource_group_name" {',
            '  default = "rg-default"',
            "}",
            'variable "observe_api_token_secret_name" {',
            '  default = "observe-token"',
            "}",
        ]) + "\n",
        encoding="utf-8",
    )


def test_parse_stories_returns_canonical_unique_story_ids():
    assert qoe_live_run.parse_stories("STG0101,0201,STG0102,0201") == [
        "STG0101",
        "STG0201",
        "STG0102",
    ]


def test_parse_stories_rejects_unapproved_story_ids():
    with pytest.raises(ValueError, match="unsupported story"):
        qoe_live_run.parse_stories("STG02010")










def test_build_plan_selects_existing_run_py_and_snowflake_stories(tmp_path: Path):
    analysis_root = tmp_path / "analysis"
    folder = analysis_root / "STG0101_latency_threshold_validation"
    folder.mkdir(parents=True)
    (folder / "run.py").write_text("pass\n")
    plan = qoe_live_run.build_plan(
        "STG0101,STG0102,STG0202",
        "2026-09-15T21:15:00Z",
        "2026-09-16T04:15:00Z",
        "as_known",
        analysis_root,
    )
    assert plan["analysis_dirs"] == ["STG0101_latency_threshold_validation"]
    assert plan["analysis_skipped"] == ["STG0102"]
    assert plan["snowflake_selected"] is True
    assert plan["window_start_utc"] == "2026-09-15T21:15:00Z"


def test_build_plan_requires_utc_and_accepts_full_inc_replay_window(tmp_path: Path):
    with pytest.raises(ValueError, match="UTC Z"):
        qoe_live_run.build_plan(
            "STG0201", "2026-09-15T23:15:00+00:00", "2026-09-15T23:20:00Z", "as_known", tmp_path
        )
    plan = qoe_live_run.build_plan(
        "STG0201",
        "2026-09-15T21:15:00Z",
        "2026-09-16T04:15:00Z",
        "as_known",
        tmp_path,
    )
    assert plan["window_start_utc"] == "2026-09-15T21:15:00Z"
    assert plan["window_end_utc"] == "2026-09-16T04:15:00Z"


def test_terraform_settings_read_defaults_and_tfvars_overrides(tmp_path: Path):
    variables = tmp_path / "variables.tf"
    variables.write_text(
        '''variable "azure_subscription_id" {
  default = "00000000-0000-0000-0000-000000000000"
}
variable "observe_customer_id" {
  default = "123456789012"
}
variable "key_vault_name" {
  default = "kv-default"
}
variable "key_vault_resource_group_name" {
  default = "rg-default"
}
variable "observe_api_token_secret_name" {
  default = "observe-token"
}
'''
    )
    tfvars = tmp_path / "terraform.tfvars"
    tfvars.write_text('key_vault_name = "kv-override"\n')
    assert qoe_live_run.terraform_settings(variables, tfvars) == {
        "azure_subscription_id": "00000000-0000-0000-0000-000000000000",
        "observe_customer_id": "123456789012",
        "key_vault_name": "kv-override",
        "key_vault_resource_group_name": "rg-default",
        "observe_api_token_secret_name": "observe-token",
    }


def test_snowflake_preflight_requires_read_on_the_notebook_secret():
    class Cursor:
        description = (("privilege",), ("granted_on",), ("name",))

        def __init__(self):
            self.statement = None

        def execute(self, sql):
            self.statement = sql

        def fetchall(self):
            return [
                ("USAGE", "SECRET", "NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET"),
                ("USAGE", "INTEGRATION", "QOE_OBSERVE_EAI"),
                ("OWNERSHIP", "NOTEBOOK", "NETOPS_DB.TELEMETRY_STG.OBSERVE_INGEST_QOE"),
            ]

    cursor = Cursor()
    with pytest.raises(qoe_live_run.SnowflakePrivilegeError) as error:
        qoe_live_run._preflight_snowflake_privileges(cursor)
    assert cursor.statement == "SHOW GRANTS TO ROLE NETOPS_ENG_ROLE"
    assert str(error.value) == (
        "Missing required Snowflake grants for role NETOPS_ENG_ROLE: "
        "READ ON SECRET NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET"
    )


def test_format_private_key_matches_deploy_workflow_pattern():
    raw = "-----BEGIN PRIVATE KEY-----\nYWJjZGVm\n-----END PRIVATE KEY-----"
    assert qoe_live_run.format_private_key(raw) == raw + "\n"


def test_redaction_gate_detects_ip_logical_id_and_token_without_echoing_them(tmp_path: Path):
    artifact = tmp_path / "run.json"
    artifact.write_text('{"address":"192.0.2.17","logicalId":"edge-secret-001"}\n')
    findings = qoe_live_run.redaction_findings(tmp_path, "token-value-xyz")
    assert [(item["path"], item["rule"]) for item in findings] == [
        ("run.json", "ipv4"),
        ("run.json", "logical_id"),
    ]
    artifact.write_text("safe summary\n")
    (tmp_path / "token.txt").write_text("token-value-xyz")
    token_findings = qoe_live_run.redaction_findings(tmp_path, "token-value-xyz")
    assert token_findings == [{"path": "token.txt", "rule": "token"}]
    assert "token-value-xyz" not in json.dumps(token_findings)


def test_redaction_gate_checks_normalized_observe_token_and_bare_token_part(tmp_path: Path):
    (tmp_path / "normalized.txt").write_text("customer-id bare-token-value")
    (tmp_path / "bare.txt").write_text("bare-token-value")
    assert qoe_live_run.redaction_findings(tmp_path, "customer-id bare-token-value") == [
        {"path": "bare.txt", "rule": "token"},
        {"path": "normalized.txt", "rule": "token"},
    ]


def test_redaction_gate_allows_safe_hashes_and_logical_id_prose(tmp_path: Path):
    artifact = tmp_path / "report.md"
    artifact.write_text("Canonical edge key: `logicalId`.\nsite_key_hash=abcdef012345\n")
    assert qoe_live_run.redaction_findings(tmp_path, "") == []


def test_execute_notebook_sql_passes_only_escaped_string_parameters():
    sql = qoe_live_run.build_execute_notebook_sql({
        "DATASET_ID": "41000001",
        "WINDOW_START_UTC": "2026-09-15T23:15:00Z",
        "OPAL_PIPELINE": "filter metric = 'broken",
    })
    assert sql.startswith("EXECUTE NOTEBOOK NETOPS_DB.TELEMETRY_STG.OBSERVE_INGEST_QOE(")
    assert "filter metric = ''broken" in sql


def test_snowflake_command_rejects_user_window_instead_of_manifest_window(tmp_path: Path):
    with pytest.raises(ValueError, match="match the E2E manifest-pinned window"):
        qoe_live_run.run_snowflake_workflow(
            stories="STG0201",
            start="2026-09-15T21:15:00Z",
            end="2026-09-16T04:15:00Z",
            mode="as_known",
            plan_only=True,
            summary_path=tmp_path / "summary.json",
            variables_file=tmp_path / "variables.tf",
            tfvars_file=None,
        )


def test_write_private_key_uses_restricted_file_mode(tmp_path: Path, monkeypatch):
    import os
    import stat

    seen_modes = []
    real_open = os.open

    def tracking_open(path, flags, mode=0o777):
        seen_modes.append(mode)
        return real_open(path, flags, mode)

    monkeypatch.setattr(os, "open", tracking_open)
    target = tmp_path / "private-key.pem"
    qoe_live_run.write_private_key("-----BEGIN PRIVATE KEY-----\nYWJjZA==\n-----END PRIVATE KEY-----", target)
    assert seen_modes == [stat.S_IRUSR | stat.S_IWUSR]
    if os.name != "nt":
        assert target.stat().st_mode & 0o777 == 0o600


def test_write_private_key_refuses_preexisting_file_without_overwriting(tmp_path: Path):
    target = tmp_path / "private-key.pem"
    target.write_text("keep this file", encoding="utf-8")
    with pytest.raises(FileExistsError):
        qoe_live_run.write_private_key("-----BEGIN PRIVATE KEY-----\nYWJjZA==\n-----END PRIVATE KEY-----", target)
    assert target.read_text(encoding="utf-8") == "keep this file"


def test_write_private_key_refuses_symlink_without_writing_through(tmp_path: Path):
    target = tmp_path / "private-key.pem"
    destination = tmp_path / "destination.pem"
    destination.write_text("keep destination", encoding="utf-8")
    try:
        target.symlink_to(destination)
    except OSError as exc:
        if getattr(exc, "winerror", None) == 1314:
            pytest.skip("Windows symlink privilege (winerror 1314) not available")
        raise
    with pytest.raises(FileExistsError):
        qoe_live_run.write_private_key("-----BEGIN PRIVATE KEY-----\nYWJjZA==\n-----END PRIVATE KEY-----", target)
    assert target.is_symlink()
    assert destination.read_text(encoding="utf-8") == "keep destination"


def test_snowflake_plan_only_verifies_existing_notebook_without_writes(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("GITHUB_SHA", "a" * 40)

    class Cursor:
        def __init__(self):
            self.description = ()
            self.statements = []
            self.closed = False

        def execute(self, sql, parameters=None):
            self.statements.append(sql)
            if sql.startswith("SHOW GRANTS"):
                self.description = (("privilege",), ("granted_on",), ("name",))
            elif sql.startswith("SHOW NOTEBOOKS"):
                self.description = (("name",), ("comment",))
            elif sql.startswith("DESCRIBE NOTEBOOK"):
                self.description = tuple((name,) for name in (
                    "query_warehouse", "code_warehouse", "runtime_name", "main_file",
                    "external_access_integrations", "external_access_secrets",
                ))
            return self

        def fetchone(self):
            if self.statements[-1].startswith("DESCRIBE NOTEBOOK"):
                return (
                    "NETOPS_WH_S", "NETOPS_WH_S", "SYSTEM$WAREHOUSE_RUNTIME",
                    "OBSERVE_INGEST_QOE.ipynb", "QOE_OBSERVE_EAI", _NOTEBOOK_SECRET_BINDING,
                )
            return ("NETOPS_ENG_ROLE", "NETOPS_DB", "TELEMETRY_STG", "NETOPS_WH_S")

        def fetchall(self):
            if self.statements[-1].startswith("SHOW NOTEBOOKS"):
                return [("OBSERVE_INGEST_QOE", json.dumps({"build_sha": "a" * 40, "run_id_param": True}))]
            return [
                ("USAGE", "SECRET", "NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET"),
                ("READ", "SECRET", "NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET"),
                ("USAGE", "INTEGRATION", "QOE_OBSERVE_EAI"),
                ("OWNERSHIP", "NOTEBOOK", "NETOPS_DB.TELEMETRY_STG.OBSERVE_INGEST_QOE"),
            ]

        def close(self):
            self.closed = True

    class Connection:
        def __init__(self):
            self.cursor_value = Cursor()
            self.closed = False

        def cursor(self):
            return self.cursor_value

        def close(self):
            self.closed = True

    connection = Connection()

    class Connector:
        def connect(self, **kwargs):
            assert kwargs["role"] == "NETOPS_ENG_ROLE"
            return connection

    _mock_snowflake_connector(monkeypatch, Connector())
    key = tmp_path / "private-key.pem"
    key.write_text("not-used-by-mock")
    variables = tmp_path / "variables.tf"
    _write_variables_file(variables)
    monkeypatch.setenv("SNOWFLAKE_DDL_USERNAME_NONPROD", "ddl-user")
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PATH", str(key))
    summary_path = tmp_path / "artifacts" / "snowflake-summary.json"
    exit_code = qoe_live_run.run_snowflake_workflow(
        stories="STG0201",
        start="2026-09-15T20:45:00Z",
        end="2026-09-16T04:15:00Z",
        mode="as_known",
        plan_only=True,
        summary_path=summary_path,
        variables_file=variables,
        tfvars_file=None,
    )
    summary = json.loads(summary_path.read_text())
    assert exit_code == 0
    assert summary["status"] == "plan_only"
    assert summary["window_start_utc"] == "2026-09-15T20:45:00Z"
    assert summary["window_end_utc"] == "2026-09-16T04:15:00Z"
    assert summary["required_privileges_verified"] is True
    assert summary["notebook_verified"] is True
    assert qoe_live_run._valid_snowflake_summary(summary)
    assert connection.closed
    assert connection.cursor_value.closed
    assert connection.cursor_value.statements == [
        "SELECT CURRENT_ROLE(), CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_WAREHOUSE()",
        "SHOW GRANTS TO ROLE NETOPS_ENG_ROLE",
        "DESCRIBE NOTEBOOK NETOPS_DB.TELEMETRY_STG.OBSERVE_INGEST_QOE",
        "SHOW NOTEBOOKS LIKE 'OBSERVE_INGEST_QOE' IN SCHEMA NETOPS_DB.TELEMETRY_STG",
    ]


def test_redaction_gate_also_detects_entity_salt(tmp_path: Path):
    (tmp_path / "summary.json").write_text("salt-value-12345678")
    assert qoe_live_run.redaction_findings(tmp_path, "api-token", ("salt-value-12345678",)) == [
        {"path": "summary.json", "rule": "secret"}
    ]


def test_artifact_schema_rejects_unapproved_outputs_and_freeform_values(tmp_path: Path):
    metadata = {
        "workflow": "qoe_live_run",
        "story_ids": ["STG0201"],
        "analysis_dirs": [],
        "analysis_skipped": [],
        "snowflake_selected": True,
        "window_start_utc": "2026-09-15T21:15:00Z",
        "window_end_utc": "2026-09-16T04:15:00Z",
        "snowflake_window_start_utc": "2026-09-15T20:45:00Z",
        "snowflake_window_end_utc": "2026-09-16T04:15:00Z",
        "mode": "as_known",
    }
    (tmp_path / "run_metadata.json").write_text(json.dumps(metadata))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == []
    metadata["mode"] = "user@example.com"
    (tmp_path / "run_metadata.json").write_text(json.dumps(metadata))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "run_metadata.json", "rule": "schema"}
    ]
    (tmp_path / "run_metadata.json").write_text(
        '{"workflow":"qoe_live_run","workflow":"user@example.com"}'
    )
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "run_metadata.json", "rule": "schema"}
    ]
    (tmp_path / "run_metadata.json").unlink()
    (tmp_path / "unreviewed.txt").write_text("safe-looking content")
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "unreviewed.txt", "rule": "schema"}
    ]


def test_artifact_schema_accepts_explicit_aggregate_csv(tmp_path: Path):
    folder = tmp_path / "STG0102_entity_resolution"
    folder.mkdir()
    (folder / "census_by_method.csv").write_text(
        "join_method,join_confidence,edges,pct\nsites_site_code,high,12,100.0\n"
    )
    assert qoe_live_run.artifact_schema_findings(tmp_path) == []
    (folder / "census_by_method.csv").write_text(
        "join_method,join_confidence,edges,pct,email\nsites_site_code,high,12,100.0,user@example.com\n"
    )
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "STG0102_entity_resolution/census_by_method.csv", "rule": "schema"}
    ]


def test_run_dataset_verification_checks_first_and_per_run_landing_counts(monkeypatch):
    class Cursor:
        pass

    plan = {"window_start_utc": "2026-09-15T21:15:00Z", "window_end_utc": "2026-09-16T04:15:00Z", "mode": "as_known"}
    landings = iter([5, 7, 7])
    run_counts = iter([2, 0, 0])
    runs = iter([
        {"run_id": "first", "status": "success", "rows_landed": 2, "rows_skipped_duplicate": 0},
        {"run_id": "replay", "status": "success", "rows_landed": 0, "rows_skipped_duplicate": 2,
         "last_watermark_after": "watermark"},
        {"run_id": "failure", "status": "failure", "rows_landed": 0,
         "last_watermark_before": "watermark", "last_watermark_after": "watermark"},
    ])
    parameters_by_run = []

    def run_notebook(cursor, parameters, *args, **kwargs):
        parameters_by_run.append(dict(parameters))
        return next(runs)

    monkeypatch.setattr(qoe_live_run, "_landing_count", lambda *args: next(landings))
    monkeypatch.setattr(qoe_live_run, "_run_landing_count", lambda *args: next(run_counts))
    monkeypatch.setattr(qoe_live_run, "_run_notebook", run_notebook)
    result = qoe_live_run._run_dataset_verification(Cursor(), "41000001", plan, "123456789012")
    assert [params["ROW_COUNT"] for params in parameters_by_run] == ["100000", "100000", "1"]
    assert all(params["OPAL_PIPELINE"] == "" for params in parameters_by_run)
    assert result["row_counts_verified"] is True
    assert result["first_run"]["landing_rows"] == result["first_run"]["rows_landed"]
    assert result["first_run"]["source_rows"] == 2
    assert result["first_run"]["landing_total_after"] - result["landing_rows_before_first_run"] == 2
    assert result["replay_run"]["duplicate_check_passed"] is True
    assert result["forced_failure_run"]["landing_rows"] == 0


def test_run_dataset_verification_fails_on_inconsistent_landing_count(monkeypatch):
    class Cursor:
        pass

    plan = {"window_start_utc": "2026-09-15T21:15:00Z", "window_end_utc": "2026-09-16T04:15:00Z", "mode": "as_known"}
    landings = iter([5, 7])
    run_counts = iter([1])
    run = {"run_id": "first", "status": "success", "rows_landed": 2, "rows_skipped_duplicate": 0}
    monkeypatch.setattr(qoe_live_run, "_landing_count", lambda *args: next(landings))
    monkeypatch.setattr(qoe_live_run, "_run_landing_count", lambda *args: next(run_counts))
    monkeypatch.setattr(qoe_live_run, "_run_notebook", lambda *args, **kwargs: run)
    with pytest.raises(RuntimeError, match="landing row-count verification"):
        qoe_live_run._run_dataset_verification(Cursor(), "41000001", plan, "123456789012")


def test_snowflake_live_workflow_describes_before_verifying_both_datasets_and_closes(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("GITHUB_SHA", "a" * 40)

    class Cursor:
        def __init__(self):
            self.description = ()
            self.statements = []
            self.closed = False

        def execute(self, sql, parameters=None):
            self.statements.append(sql)
            if sql.startswith("SHOW GRANTS"):
                self.description = (("privilege",), ("granted_on",), ("name",))
            elif sql.startswith("SHOW NOTEBOOKS"):
                self.description = (("name",), ("comment",))
            elif sql.startswith("DESCRIBE NOTEBOOK"):
                self.description = tuple((name,) for name in (
                    "query_warehouse", "code_warehouse", "runtime_name", "main_file",
                    "external_access_integrations", "external_access_secrets",
                ))
            return self

        def fetchone(self):
            if self.statements[-1].startswith("DESCRIBE NOTEBOOK"):
                return (
                    "NETOPS_WH_S", "NETOPS_WH_S", "SYSTEM$WAREHOUSE_RUNTIME",
                    "OBSERVE_INGEST_QOE.ipynb", "QOE_OBSERVE_EAI", _NOTEBOOK_SECRET_BINDING,
                )
            return ("NETOPS_ENG_ROLE", "NETOPS_DB", "TELEMETRY_STG", "NETOPS_WH_S")

        def fetchall(self):
            if self.statements[-1].startswith("SHOW NOTEBOOKS"):
                return [("OBSERVE_INGEST_QOE", json.dumps({"build_sha": "a" * 40, "run_id_param": True}))]
            return [
                ("USAGE", "SECRET", "NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET"),
                ("READ", "SECRET", "NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET"),
                ("USAGE", "INTEGRATION", "QOE_OBSERVE_EAI"),
                ("OWNERSHIP", "NOTEBOOK", "NETOPS_DB.TELEMETRY_STG.OBSERVE_INGEST_QOE"),
            ]

        def close(self):
            self.closed = True

    class Connection:
        def __init__(self):
            self.cursor_value = Cursor()
            self.closed = False

        def cursor(self):
            return self.cursor_value

        def close(self):
            self.closed = True

    connection = Connection()
    calls = []

    class Connector:
        def connect(self, **kwargs):
            return connection

    def verify(cursor, dataset_id, plan, customer_id):
        calls.append(dataset_id)
        return {
            "dataset_id": dataset_id,
            "landing_rows_before_first_run": 0,
            "row_counts_verified": True,
            "first_run": {
                "status": "success", "rows_landed": 1, "rows_skipped_duplicate": 0,
                "source_rows": 1, "landing_rows": 1, "landing_total_after": 1,
            },
            "replay_run": {
                "status": "success", "rows_landed": 0, "rows_skipped_duplicate": 1,
                "landing_rows": 0, "landing_total_after": 1, "duplicate_check_passed": True,
            },
            "forced_failure_run": {
                "status": "failure", "rows_landed": 0, "landing_rows": 0,
                "watermark_unchanged": True,
            },
        }

    _mock_snowflake_connector(monkeypatch, Connector())
    monkeypatch.setattr(qoe_live_run, "_run_dataset_verification", verify)
    key = tmp_path / "private-key.pem"
    key.write_text("mock-key")
    variables = tmp_path / "variables.tf"
    _write_variables_file(variables)
    monkeypatch.setenv("SNOWFLAKE_DDL_USERNAME_NONPROD", "ddl-user")
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PATH", str(key))
    summary_path = tmp_path / "artifacts" / "summary.json"
    code = qoe_live_run.run_snowflake_workflow(
        stories="STG0201,STG0202",
        start="2026-09-15T20:45:00Z",
        end="2026-09-16T04:15:00Z",
        mode="as_known",
        plan_only=False,
        summary_path=summary_path,
        variables_file=variables,
        tfvars_file=None,
    )
    statements = connection.cursor_value.statements
    assert code == 0
    assert calls == list(qoe_live_run.SNOWFLAKE_DATASETS)
    assert statements == [
        "SELECT CURRENT_ROLE(), CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_WAREHOUSE()",
        "SHOW GRANTS TO ROLE NETOPS_ENG_ROLE",
        "DESCRIBE NOTEBOOK NETOPS_DB.TELEMETRY_STG.OBSERVE_INGEST_QOE",
        "SHOW NOTEBOOKS LIKE 'OBSERVE_INGEST_QOE' IN SCHEMA NETOPS_DB.TELEMETRY_STG",
    ]
    assert not any(statement.startswith(("CREATE", "PUT", "ALTER")) for statement in statements)
    summary = json.loads(summary_path.read_text())
    assert summary["status"] == "verified"
    assert summary["notebook_verified"] is True
    assert qoe_live_run._valid_snowflake_summary(summary)
    assert summary["verification"] == {
        "notebook_verified": True,
        "row_counts": True,
        "run_status": True,
        "duplicate_check": True,
        "watermark_unchanged": True,
    }
    assert connection.cursor_value.closed
    assert connection.closed


@pytest.mark.parametrize("failure_stage", ["dataset", "build"])
def test_snowflake_live_workflow_failure_closes_cursor_connection_and_writes_failed_summary(
    monkeypatch, tmp_path: Path, capsys, failure_stage
):
    monkeypatch.setenv("GITHUB_SHA", "a" * 40)

    class Cursor:
        def __init__(self):
            self.description = ()
            self.statements = []
            self.closed = False

        def execute(self, sql, parameters=None):
            self.statements.append(sql)
            if sql.startswith("SHOW GRANTS"):
                self.description = (("privilege",), ("granted_on",), ("name",))
            elif sql.startswith("SHOW NOTEBOOKS"):
                self.description = (("name",), ("comment",))
            elif sql.startswith("DESCRIBE NOTEBOOK"):
                self.description = tuple((name,) for name in (
                    "query_warehouse", "code_warehouse", "runtime_name", "main_file",
                    "external_access_integrations", "external_access_secrets",
                ))
            return self

        def fetchone(self):
            if self.statements[-1].startswith("DESCRIBE NOTEBOOK"):
                return (
                    "NETOPS_WH_S", "NETOPS_WH_S", "SYSTEM$WAREHOUSE_RUNTIME",
                    "OBSERVE_INGEST_QOE.ipynb", "QOE_OBSERVE_EAI", _NOTEBOOK_SECRET_BINDING,
                )
            return ("NETOPS_ENG_ROLE", "NETOPS_DB", "TELEMETRY_STG", "NETOPS_WH_S")

        def fetchall(self):
            if self.statements[-1].startswith("SHOW NOTEBOOKS"):
                return [("OBSERVE_INGEST_QOE", None if failure_stage == "build" else json.dumps({
                    "build_sha": "a" * 40, "run_id_param": True,
                }))]
            return [
                ("USAGE", "SECRET", "NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET"),
                ("READ", "SECRET", "NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET"),
                ("USAGE", "INTEGRATION", "QOE_OBSERVE_EAI"),
                ("OWNERSHIP", "NOTEBOOK", "NETOPS_DB.TELEMETRY_STG.OBSERVE_INGEST_QOE"),
            ]

        def close(self):
            self.closed = True

    class Connection:
        def __init__(self):
            self.cursor_value = Cursor()
            self.closed = False

        def cursor(self):
            return self.cursor_value

        def close(self):
            self.closed = True

    connection = Connection()

    class Connector:
        def connect(self, **kwargs):
            return connection

    _mock_snowflake_connector(monkeypatch, Connector())

    dataset_calls = []

    def fail_verification(*args):
        dataset_calls.append(True)
        raise RuntimeError("mock failure")

    monkeypatch.setattr(qoe_live_run, "_run_dataset_verification", fail_verification)
    key = tmp_path / "private-key.pem"
    key.write_text("mock-key")
    variables = tmp_path / "variables.tf"
    _write_variables_file(variables)
    monkeypatch.setenv("SNOWFLAKE_DDL_USERNAME_NONPROD", "ddl-user")
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PATH", str(key))
    summary_path = tmp_path / "artifacts" / "summary.json"
    code = qoe_live_run.run_snowflake_workflow(
        stories="STG0201",
        start="2026-09-15T20:45:00Z",
        end="2026-09-16T04:15:00Z",
        mode="as_known",
        plan_only=False,
        summary_path=summary_path,
        variables_file=variables,
        tfvars_file=None,
    )
    assert code == 1
    summary = json.loads(summary_path.read_text())
    assert summary["status"] == "failed"
    assert summary["notebook_verified"] is (failure_stage == "dataset")
    if failure_stage == "build":
        assert dataset_calls == []
        assert qoe_live_run.NOTEBOOK_REDEPLOY_MESSAGE in capsys.readouterr().out
        assert qoe_live_run._valid_snowflake_summary(summary)
    assert connection.cursor_value.closed
    assert connection.closed




def test_artifact_schema_validates_redacted_record_jsonl_and_rejects_unknown_keys(tmp_path: Path):
    folder = tmp_path / "STG0104_component_registry"
    folder.mkdir()
    record = {
        "record_version": "qoe-record-v0.1.0",
        "definition_version": "qoe-components-v0.1.0",
        "weight_profile_id": "balanced-v0",
        "site_key_hash": "0123456789ab",
        "ts_utc": "2026-09-15T21:15:00Z",
        "incident_id": "INC0010001",
        "replay_run_id": "replay-INC0010001",
        "replay_phase": "baseline",
        "replay_clock_utc": "2026-09-15T21:20:00Z",
        "source_event_time_bound_utc": "2026-09-15T21:20:00Z",
        "join_method": "sites_site_code",
        "join_confidence": "high",
        "unresolved_reason": None,
        "overall": {
            "state": "no_data",
            "score": None,
            "confidence": 0.0,
            "band": None,
            "gate_reason": None,
            "components_measured": 0,
            "components_total": 1,
        },
        "components": [{
            "component": "network",
            "registry_ref": "qoe-components-v0.1.0/network",
            "provenance": "measured",
            "source_layer": "observe_feature",
            "source_dataset_ids": ["41000009"],
            "ingestion_run": None,
            "state": "no_data",
            "score": None,
            "confidence": 0.0,
            "weight_used": 1.0,
            "no_data": True,
            "evidence": [{
                "metric": "vcePathRxAveLatency",
                "value": None,
                "value_max": None,
                "value_last": None,
                "baseline": None,
                "threshold": None,
                "contribution": None,
                "samples": None,
                "expected_paths": None,
                "present_paths": None,
                "missing_paths": None,
                "missing_path_keys": [],
                "missing": True,
                "consecutive_miss": 1,
                "age_s": 300.0,
                "fleet_guard_fired": False,
                "unavailable": False,
            }],
        }],
        "lineage": {
            "entity_resolution_version": "STG0102@recorded-window",
            "grid_version": "STG0103@replay-window",
            "reference_table_versions": {
                "qoe_ref_components": "qoe-components-v0.1.0",
                "qoe_ref_weight_profiles": "balanced-v0",
                "grid": "STG0103@replay-window",
                "entity_resolution": "STG0102@recorded-window",
            },
            "source_dataset_ids": ["41000009"],
        },
    }
    target = folder / "records.jsonl"
    target.write_text(json.dumps(record) + "\n")
    assert qoe_live_run.artifact_schema_findings(tmp_path) == []
    record["components"][0]["email"] = "user@example.com"
    target.write_text(json.dumps(record) + "\n")
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "STG0104_component_registry/records.jsonl", "rule": "schema"}
    ]
    target.write_text("{}\n")
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "STG0104_component_registry/records.jsonl", "rule": "schema"}
    ]


def test_snowflake_summary_schema_accepts_read_only_plan_and_rejects_freeform_values(tmp_path: Path):
    summary = {
        "status": "plan_only",
        "plan_only": True,
        "stories": ["STG0201"],
        "mode": "as_known",
        "window_start_utc": "2026-09-15T20:45:00Z",
        "window_end_utc": "2026-09-16T04:15:00Z",
        "database": qoe_live_run.SNOWFLAKE_DATABASE,
        "schema": qoe_live_run.SNOWFLAKE_SCHEMA,
        "role": qoe_live_run.SNOWFLAKE_ROLE,
        "warehouse": qoe_live_run.SNOWFLAKE_WAREHOUSE,
        "datasets": [],
        "snowflake_context_verified": True,
        "notebook_verified": True,
        "required_privileges_verified": True,
        "planned_operations": [
            "DESCRIBE the existing OBSERVE_INGEST_QOE notebook",
            "EXECUTE the existing notebook for raw datasets 41000001 and 41000016",
            "run read-only row-count, status, duplicate, and watermark SELECTs",
        ],
    }
    target = tmp_path / "snowflake-summary.json"
    target.write_text(json.dumps(summary))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == []
    summary["status"] = "verified"
    summary["plan_only"] = False
    summary.pop("planned_operations")
    summary["datasets"] = [{
        "dataset_id": "41000001",
        "landing_rows_before_first_run": 2,
        "row_counts_verified": True,
        "first_run": {
            "status": "success", "rows_landed": 0, "rows_skipped_duplicate": 2,
            "source_rows": 2, "landing_rows": 0, "landing_total_after": 2,
        },
        "replay_run": {
            "status": "success", "rows_landed": 0, "rows_skipped_duplicate": 2,
            "landing_rows": 0, "landing_total_after": 2, "duplicate_check_passed": True,
        },
        "forced_failure_run": {
            "status": "failure", "rows_landed": 0, "landing_rows": 0,
            "watermark_unchanged": True,
        },
    }]
    summary["verification"] = {
        "notebook_verified": True, "row_counts": True, "run_status": True,
        "duplicate_check": True, "watermark_unchanged": True,
    }
    target.write_text(json.dumps(summary))
    schema_error = [{"path": "snowflake-summary.json", "rule": "schema"}]
    assert qoe_live_run.artifact_schema_findings(tmp_path) == schema_error
    second_dataset = json.loads(json.dumps(summary["datasets"][0]))
    second_dataset["dataset_id"] = "41000016"
    summary["datasets"].append(second_dataset)
    target.write_text(json.dumps(summary))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == []
    summary["datasets"][1]["dataset_id"] = "41000001"
    target.write_text(json.dumps(summary))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == schema_error
    summary["datasets"][1]["dataset_id"] = "41000016"
    summary["datasets"][0]["first_run"]["source_rows"] = 0
    summary["datasets"][0]["first_run"]["rows_skipped_duplicate"] = 0
    summary["datasets"][0]["replay_run"]["rows_skipped_duplicate"] = 0
    target.write_text(json.dumps(summary))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "snowflake-summary.json", "rule": "schema"}
    ]
    summary["role"] = "user@example.com"
    target.write_text(json.dumps(summary))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "snowflake-summary.json", "rule": "schema"}
    ]


def test_deployed_track1_notebook_is_verified_without_creation():
    class Cursor:
        description = (
            ("query_warehouse",),
            ("code_warehouse",),
            ("runtime_name",),
            ("main_file",),
            ("external_access_integrations",),
            ("external_access_secrets",),
        )

        def __init__(
            self,
            alias="cred",
            secret="NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET",
            integrations="QOE_OBSERVE_EAI",
            extra_secrets="",
        ):
            self.statement = None
            self.alias = alias
            self.secret = secret
            self.integrations = integrations
            self.extra_secrets = extra_secrets

        def execute(self, statement):
            self.statement = statement

        def fetchone(self):
            return (
                "NETOPS_WH_S",
                "NETOPS_WH_S",
                "SYSTEM$WAREHOUSE_RUNTIME",
                "OBSERVE_INGEST_QOE.ipynb",
                self.integrations,
                f"'{self.alias}' = {self.secret}{self.extra_secrets}",
            )

    cursor = Cursor()
    qoe_live_run._verify_existing_notebook(cursor)
    assert cursor.statement == "DESCRIBE NOTEBOOK NETOPS_DB.TELEMETRY_STG.OBSERVE_INGEST_QOE"
    with pytest.raises(RuntimeError, match="secret configuration"):
        qoe_live_run._verify_existing_notebook(Cursor(alias="wrong"))
    with pytest.raises(RuntimeError, match="secret configuration"):
        qoe_live_run._verify_existing_notebook(Cursor(alias="credential"))
    with pytest.raises(RuntimeError, match="secret configuration"):
        qoe_live_run._verify_existing_notebook(Cursor(secret="NETOPS_DB.TELEMETRY_STG.WRONG_SECRET"))
    with pytest.raises(RuntimeError, match="secret configuration"):
        qoe_live_run._verify_existing_notebook(
            Cursor(extra_secrets=", 'other' = NETOPS_DB.TELEMETRY_STG.OTHER_SECRET")
        )
    with pytest.raises(RuntimeError, match="integration configuration"):
        qoe_live_run._verify_existing_notebook(Cursor(integrations="QOE_OBSERVE_EAI, OTHER_EAI"))



def test_notebook_parameters_use_deployed_entrypoint_without_staging():
    parameters = qoe_live_run._notebook_parameters(
        "41000001",
        "2026-09-15T21:15:00Z",
        "2026-09-16T04:15:00Z",
        "as_known",
        "123456789012",
    )
    assert "QOE_WHEEL_STAGE" not in parameters
    assert parameters["DATASET_ID"] == "41000001"
    assert parameters["MANIFEST_VERSION"] == qoe_live_run.E2E_MANIFEST_VERSION
    assert "MANIFEST_VERSION" in qoe_live_run.SNOWFLAKE_NOTEBOOK_ARGUMENTS
    assert qoe_live_run.SNOWFLAKE_NOTEBOOK.endswith("OBSERVE_INGEST_QOE")
    assert qoe_live_run.OBSERVE_SECRET_ALIAS == "cred"

@pytest.mark.parametrize(
    ("first_landed", "first_skipped", "replay_skipped"),
    [(2, 0, 1), (0, 0, 0)],
)
def test_run_dataset_verification_rejects_incomplete_or_empty_duplicate_replay(
    monkeypatch, first_landed, first_skipped, replay_skipped
):
    class Cursor:
        pass

    plan = {"window_start_utc": "2026-09-15T21:15:00Z", "window_end_utc": "2026-09-16T04:15:00Z", "mode": "as_known"}
    landings = iter([5, 5 + first_landed, 5 + first_landed])
    run_counts = iter([first_landed, 0, 0])
    runs = iter([
        {
            "run_id": "first", "status": "success", "rows_landed": first_landed,
            "rows_skipped_duplicate": first_skipped,
        },
        {"run_id": "replay", "status": "success", "rows_landed": 0,
         "rows_skipped_duplicate": replay_skipped, "last_watermark_after": "watermark"},
        {"run_id": "failure", "status": "failure", "rows_landed": 0,
         "rows_skipped_duplicate": 0, "last_watermark_before": "watermark",
         "last_watermark_after": "watermark"},
    ])
    monkeypatch.setattr(qoe_live_run, "_landing_count", lambda *args: next(landings))
    monkeypatch.setattr(qoe_live_run, "_run_landing_count", lambda *args: next(run_counts))
    monkeypatch.setattr(qoe_live_run, "_run_notebook", lambda *args, **kwargs: next(runs))
    with pytest.raises(RuntimeError, match="replay or watermark verification"):
        qoe_live_run._run_dataset_verification(Cursor(), "41000001", plan, "123456789012")


def test_run_dataset_verification_accepts_duplicate_only_first_run_when_rows_already_exist(monkeypatch):
    class Cursor:
        pass

    plan = {"window_start_utc": "2026-09-15T21:15:00Z", "window_end_utc": "2026-09-16T04:15:00Z", "mode": "as_known"}
    landings = iter([2, 2, 2])
    run_counts = iter([0, 0, 0])
    runs = iter([
        {"run_id": "first", "status": "success", "rows_landed": 0, "rows_skipped_duplicate": 2},
        {"run_id": "replay", "status": "success", "rows_landed": 0,
         "rows_skipped_duplicate": 2, "last_watermark_after": "watermark"},
        {"run_id": "failure", "status": "failure", "rows_landed": 0,
         "rows_skipped_duplicate": 0, "last_watermark_before": "watermark",
         "last_watermark_after": "watermark"},
    ])
    monkeypatch.setattr(qoe_live_run, "_landing_count", lambda *args: next(landings))
    monkeypatch.setattr(qoe_live_run, "_run_landing_count", lambda *args: next(run_counts))
    monkeypatch.setattr(qoe_live_run, "_run_notebook", lambda *args, **kwargs: next(runs))
    result = qoe_live_run._run_dataset_verification(Cursor(), "41000001", plan, "123456789012")
    assert result["row_counts_verified"] is True
    assert result["landing_rows_before_first_run"] == 2
    assert result["first_run"]["source_rows"] == 2
    assert result["replay_run"]["duplicate_check_passed"] is True
    assert result["forced_failure_run"]["watermark_unchanged"] is True


@pytest.mark.parametrize("class_name", ["DatabaseError", "ProgrammingError", "UnexpectedConnectorError"])
def test_connector_failure_summary_passes_artifact_gate_without_error_text(tmp_path, monkeypatch, class_name):
    error_type = type(class_name, (Exception,), {})

    class Connector:
        def connect(self, **kwargs):
            raise error_type("sensitive connection details")

    _mock_snowflake_connector(monkeypatch, Connector())
    key = tmp_path / "key.pem"
    key.write_text("mock-key")
    monkeypatch.setenv("SNOWFLAKE_DDL_USERNAME_NONPROD", "mock-user")
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PATH", str(key))
    variables = tmp_path / "variables.tf"
    _write_variables_file(variables)
    root = tmp_path / "artifacts"
    summary_path = root / "snowflake-summary.json"
    assert qoe_live_run.run_snowflake_workflow(
        stories="STG0201", start="2026-09-15T20:45:00Z", end="2026-09-16T04:15:00Z",
        mode="as_known", plan_only=True, summary_path=summary_path,
        variables_file=variables, tfvars_file=None,
    ) == 1
    summary = json.loads(summary_path.read_text())
    assert summary["status"] == "failed"
    assert summary["error_class"] == "RuntimeError"
    assert "sensitive connection details" not in summary_path.read_text()
    assert qoe_live_run.artifact_schema_findings(root) == []


def test_snowflake_preflight_requires_notebook_ownership():
    class Cursor:
        description = (("privilege",), ("granted_on",), ("name",))

        def execute(self, sql):
            assert sql == "SHOW GRANTS TO ROLE NETOPS_ENG_ROLE"

        def fetchall(self):
            return [
                ("USAGE", "SECRET", qoe_live_run.OBSERVE_SECRET),
                ("READ", "SECRET", qoe_live_run.OBSERVE_SECRET),
                ("USAGE", "INTEGRATION", qoe_live_run.OBSERVE_EAI),
            ]

    with pytest.raises(qoe_live_run.SnowflakePrivilegeError, match="OWNERSHIP ON NOTEBOOK"):
        qoe_live_run._preflight_snowflake_privileges(Cursor())


@pytest.mark.parametrize("terminal_status", ["success", "failure"])
def test_ingest_polling_accepts_exact_run_without_clock_bounds(monkeypatch, terminal_status):
    run_id = "a" * 32
    start = datetime(2026, 9, 15, 20, 45)
    end = datetime(2026, 9, 16, 4, 15)
    rows = iter([[], [(run_id, terminal_status, 2, 1, "before", "after")]])
    statements = []

    class Cursor:
        def execute(self, sql, parameters):
            statements.append((sql, parameters))

        def fetchall(self):
            return next(rows)

    clock = iter([0, 1, 2])
    monkeypatch.setattr(qoe_live_run.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(qoe_live_run.time, "sleep", lambda _: None)
    result = qoe_live_run._wait_for_ingest_run(Cursor(), "41000001", start, end, run_id)
    assert result["run_id"] == run_id
    assert result["status"] == terminal_status
    assert result["rows_landed"] == 2
    assert result["rows_skipped_duplicate"] == 1
    assert len(statements) == 2
    assert all("RUN_ID = %s" in sql and "STARTED_AT" not in sql for sql, _ in statements)
    assert all(params == (run_id, "41000001", "INC0010001", start, end) for _, params in statements)


@pytest.mark.parametrize("rows", [
    [],
    [("b" * 32, "success", 1, 0, None, None)],
    [("a" * 32, "success", 1, 0, None, None)] * 2,
])
def test_ingest_polling_fails_closed_for_missing_unrelated_or_duplicate_run(monkeypatch, rows):
    class Cursor:
        def execute(self, sql, parameters):
            pass

        def fetchall(self):
            return rows

    clock = iter([0, 1, 300])
    monkeypatch.setattr(qoe_live_run.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(qoe_live_run.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="ambiguous run correlation"):
        qoe_live_run._wait_for_ingest_run(
            Cursor(), "41000001", datetime(2026, 9, 15), datetime(2026, 9, 16), "a" * 32,
        )




def test_analysis_only_plan_accepts_incident_subwindow(tmp_path):
    plan = qoe_live_run.build_plan(
        "STG0101", "2026-09-15T23:15:00Z", "2026-09-15T23:20:00Z", "as_known", tmp_path,
    )
    assert plan["snowflake_selected"] is False
    assert plan["window_end_utc"] == "2026-09-15T23:20:00Z"


@pytest.mark.parametrize("directory,filenames", [
    ("STG0101_latency_threshold_validation", ["acceptance-evidence.json", "analysis-summary.json"]),
    ("STG0102_entity_resolution", ["acceptance-evidence.json", "analysis-summary.json"]),
    ("STG0103_five_minute_grid", ["acceptance-evidence.json", "analysis-summary.json"]),
    ("STG0104_component_registry", ["acceptance-evidence.json", "analysis-summary.json"]),
    ("STG0105_event_registry", ["acceptance-evidence.json", "analysis-summary.json"]),
])
def test_artifact_gate_requires_selected_analysis_evidence_files(tmp_path, directory, filenames):
    metadata = {
        "workflow": "qoe_live_run", "story_ids": [directory.split("_")[0]],
        "analysis_dirs": [directory], "analysis_skipped": [], "snowflake_selected": False,
        "window_start_utc": "2026-09-15T21:15:00Z", "window_end_utc": "2026-09-16T04:15:00Z",
        "snowflake_window_start_utc": None, "snowflake_window_end_utc": None,
        "mode": "as_known",
    }
    (tmp_path / "run_metadata.json").write_text(json.dumps(metadata))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": f"{directory}/{name}", "rule": "schema"} for name in filenames
    ]


def test_artifact_gate_accepts_complete_selection_and_detects_one_missing_file(tmp_path):
    directory = "STG0102_entity_resolution"
    metadata = {
        "workflow": "qoe_live_run", "story_ids": ["STG0102"], "analysis_dirs": [directory],
        "analysis_skipped": [], "snowflake_selected": False,
        "window_start_utc": "2026-09-15T21:15:00Z", "window_end_utc": "2026-09-16T04:15:00Z",
        "snowflake_window_start_utc": None, "snowflake_window_end_utc": None,
        "mode": "as_known",
    }
    (tmp_path / "run_metadata.json").write_text(json.dumps(metadata))
    (tmp_path / directory).mkdir()
    relative = f"{directory}/analysis-summary.json"
    (tmp_path / relative).write_text(json.dumps({
        "story_id": "STG0102", "source_file": "census_by_method.csv",
        "source_records": 1, "counts": {"edges": 2},
    }))
    (tmp_path / directory / "acceptance-evidence.json").write_text(
        json.dumps(_wave0_acceptance_evidence(directory)),
    )
    assert qoe_live_run.artifact_schema_findings(tmp_path) == []
    (tmp_path / relative).unlink()
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [{"path": relative, "rule": "schema"}]
    (tmp_path / relative).mkdir()
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [{"path": relative, "rule": "schema"}]


def test_artifact_gate_does_not_require_skipped_analysis_evidence(tmp_path):
    metadata = {
        "workflow": "qoe_live_run", "story_ids": ["STG0102"], "analysis_dirs": [],
        "analysis_skipped": ["STG0102"], "snowflake_selected": False,
        "window_start_utc": "2026-09-15T21:15:00Z", "window_end_utc": "2026-09-16T04:15:00Z",
        "snowflake_window_start_utc": None, "snowflake_window_end_utc": None,
        "mode": "as_known",
    }
    (tmp_path / "run_metadata.json").write_text(json.dumps(metadata))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == []

def test_snowflake_summary_rejects_unbounded_error_class():
    summary = {
        "status": "failed",
        "plan_only": True,
        "stories": ["STG0201"],
        "mode": "as_known",
        "window_start_utc": "2026-09-15T20:45:00Z",
        "window_end_utc": "2026-09-16T04:15:00Z",
        "database": qoe_live_run.SNOWFLAKE_DATABASE,
        "schema": qoe_live_run.SNOWFLAKE_SCHEMA,
        "role": qoe_live_run.SNOWFLAKE_ROLE,
        "warehouse": qoe_live_run.SNOWFLAKE_WAREHOUSE,
        "datasets": [],
        "notebook_verified": False,
        "error_class": "user@example.com",
    }
    assert not qoe_live_run._valid_snowflake_summary(summary)

def test_build_plan_uses_manifest_window_for_snowflake_without_changing_analysis_window(tmp_path: Path):
    analysis_root = tmp_path / "analysis"
    folder = analysis_root / "STG0101_latency_threshold_validation"
    folder.mkdir(parents=True)
    (folder / "run.py").write_text("pass\n")
    plan = qoe_live_run.build_plan(
        "STG0101,STG0201",
        "2026-09-15T23:15:00Z",
        "2026-09-15T23:20:00Z",
        "as_known",
        analysis_root,
    )
    assert plan["analysis_dirs"] == ["STG0101_latency_threshold_validation"]
    assert plan["window_start_utc"] == "2026-09-15T23:15:00Z"
    assert plan["window_end_utc"] == "2026-09-15T23:20:00Z"
    assert plan["snowflake_window_start_utc"] == "2026-09-15T20:45:00Z"
    assert plan["snowflake_window_end_utc"] == "2026-09-16T04:15:00Z"
    output = tmp_path / "github-output"
    qoe_live_run.write_plan_outputs(plan, output)
    values = dict(line.split("=", 1) for line in output.read_text().splitlines())
    assert values["snowflake_window_start_utc"] == plan["snowflake_window_start_utc"]
    assert values["snowflake_window_end_utc"] == plan["snowflake_window_end_utc"]
    assert json.loads(values["analysis_matrix"]) == [{
        "story_id": "STG0101", "directory": "STG0101_latency_threshold_validation",
    }]


def test_build_plan_fails_if_manifest_window_does_not_cover_council_replay(
    monkeypatch, tmp_path: Path
):
    class Manifest:
        incident_window = {
            "start_utc": "2026-09-15T21:16:00Z",
            "end_utc": "2026-09-16T04:15:00Z",
        }

    monkeypatch.setattr(qoe_live_run, "load_route_manifest", lambda **kwargs: Manifest(), raising=False)
    with pytest.raises(ValueError, match="pinned E2E manifest window must contain the council replay window"):
        qoe_live_run.build_plan(
            "STG0201",
            "2026-09-15T21:15:00Z",
            "2026-09-16T04:15:00Z",
            "as_known",
            tmp_path,
        )





@pytest.mark.parametrize("directory,source_name,fields", [
    ("STG0101_latency_threshold_validation", "dynamic_threshold_summary.csv", ("n",)),
    ("STG0102_entity_resolution", "census_by_method.csv", ("edges",)),
    ("STG0103_five_minute_grid", "snowflake_reconciliation_projection.csv",
     ("expected_rows", "observed_rows", "missing_rows", "guarded_rows")),
    ("STG0104_component_registry", "summary.json",
     ("site_count", "tick_count", "site_record_count", "component_record_count")),
    ("STG0105_event_registry", "primary_site_sdwan_successful_polls_5m.csv",
     ("successful_edge_count", "successful_metric_rows")),
])
def test_staged_native_analysis_contract_exports_only_reviewed_counts(tmp_path, directory, source_name, fields):
    staging = tmp_path / "staging"
    artifacts = tmp_path / "artifacts"
    native = staging / directory
    native.mkdir(parents=True)
    artifacts.mkdir()
    metadata = {
        "workflow": "qoe_live_run", "story_ids": [directory.split("_")[0]],
        "analysis_dirs": [directory], "analysis_skipped": [], "snowflake_selected": False,
        "window_start_utc": "2026-09-15T21:15:00Z", "window_end_utc": "2026-09-16T04:15:00Z",
        "snowflake_window_start_utc": None, "snowflake_window_end_utc": None,
        "mode": "as_known",
    }
    (artifacts / "run_metadata.json").write_text(json.dumps(metadata))
    if source_name.endswith(".json"):
        (native / source_name).write_text(json.dumps({**dict.fromkeys(fields, 2), "unreviewed": "private-value"}))
    else:
        headers = sorted(qoe_live_run.ANALYSIS_COUNT_CSV_HEADERS[directory])
        row = ",".join("2" if field in fields else "private-value" for field in headers)
        (native / source_name).write_text(",".join(headers) + "\n" + row + "\n" + row + "\n")
    (native / "acceptance-evidence.json").write_text(
        json.dumps(_wave0_acceptance_evidence(directory)), encoding="utf-8",
    )
    (native / "unreviewed.json").write_text('{"payload":"private-value"}')
    assert qoe_live_run.main(["export-analysis", "--staging-root", str(staging), "--root", str(artifacts)]) == 0
    exported = artifacts / directory / "analysis-summary.json"
    value = json.loads(exported.read_text())
    assert value["counts"] == dict.fromkeys(fields, 2 if source_name.endswith(".json") else 4)
    assert value["source_file"] == source_name
    assert value["source_records"] == (1 if source_name.endswith(".json") else 2)
    assert "private-value" not in exported.read_text()
    assert sorted(p.relative_to(artifacts).as_posix() for p in artifacts.rglob("*") if p.is_file()) == [
        f"{directory}/acceptance-evidence.json", f"{directory}/analysis-summary.json", "run_metadata.json",
    ]
    assert qoe_live_run.artifact_schema_findings(artifacts) == []
    assert qoe_live_run.redaction_findings(artifacts, "") == []
    value["counts"][fields[0]] = True
    exported.write_text(json.dumps(value))
    assert qoe_live_run.artifact_schema_findings(artifacts) == [
        {"path": f"{directory}/analysis-summary.json", "rule": "schema"},
    ]


@pytest.mark.parametrize("payload", [None, "n\n1.5\n", "n\nTrue\n", "n,n\n1,2\n", "other\n2\n"])
def test_analysis_export_fails_closed_for_missing_or_invalid_native_counts(tmp_path, payload):
    staging = tmp_path / "staging"
    artifacts = tmp_path / "artifacts"
    directory = "STG0101_latency_threshold_validation"
    native = staging / directory
    native.mkdir(parents=True)
    artifacts.mkdir()
    (artifacts / "run_metadata.json").write_text(json.dumps({
        "workflow": "qoe_live_run", "story_ids": ["STG0101"], "analysis_dirs": [directory],
        "analysis_skipped": [], "snowflake_selected": False,
        "window_start_utc": "2026-09-15T21:15:00Z", "window_end_utc": "2026-09-16T04:15:00Z",
        "snowflake_window_start_utc": None, "snowflake_window_end_utc": None,
        "mode": "as_known",
    }))
    if payload is not None:
        (native / "dynamic_threshold_summary.csv").write_text(payload)
    with pytest.raises(ValueError):
        qoe_live_run.export_analysis_evidence(staging, artifacts)
    assert not (artifacts / directory / "analysis-summary.json").exists()


@pytest.mark.parametrize("count", ["1.5", "True", "-1", "1000000000000001"])
def test_native_csv_export_rejects_invalid_count_with_complete_header(tmp_path, count):
    directory = "STG0102_entity_resolution"
    staging = tmp_path / "staging"
    artifacts = tmp_path / "artifacts"
    (staging / directory).mkdir(parents=True)
    artifacts.mkdir()
    (artifacts / "run_metadata.json").write_text(json.dumps({
        "workflow": "qoe_live_run", "story_ids": ["STG0102"], "analysis_dirs": [directory],
        "analysis_skipped": [], "snowflake_selected": False,
        "window_start_utc": "2026-09-15T21:15:00Z", "window_end_utc": "2026-09-16T04:15:00Z",
        "snowflake_window_start_utc": None, "snowflake_window_end_utc": None,
        "mode": "as_known",
    }))
    (staging / directory / "census_by_method.csv").write_text(
        "join_method,join_confidence,edges,pct\nsites_site_code,high," + count + ",100\n",
    )
    with pytest.raises(ValueError):
        qoe_live_run.export_analysis_evidence(staging, artifacts)
    assert not (artifacts / directory).exists()


@pytest.mark.parametrize("count", [True, -1, 1.5, None, 1000000000000001])
def test_native_json_export_rejects_invalid_count(tmp_path, count):
    directory = "STG0104_component_registry"
    staging = tmp_path / "staging"
    artifacts = tmp_path / "artifacts"
    (staging / directory).mkdir(parents=True)
    artifacts.mkdir()
    (artifacts / "run_metadata.json").write_text(json.dumps({
        "workflow": "qoe_live_run", "story_ids": ["STG0104"], "analysis_dirs": [directory],
        "analysis_skipped": [], "snowflake_selected": False,
        "window_start_utc": "2026-09-15T21:15:00Z", "window_end_utc": "2026-09-16T04:15:00Z",
        "snowflake_window_start_utc": None, "snowflake_window_end_utc": None,
        "mode": "as_known",
    }))
    (staging / directory / "summary.json").write_text(json.dumps({
        "site_count": count, "tick_count": 2, "site_record_count": 2, "component_record_count": 2,
    }))
    with pytest.raises(ValueError):
        qoe_live_run.export_analysis_evidence(staging, artifacts)
    assert not (artifacts / directory).exists()


@pytest.mark.parametrize("value", [True, False, 0, -1])
@pytest.mark.parametrize("field", [
    "landing_rows_before_first_run", "first_run.rows_landed", "first_run.rows_skipped_duplicate",
    "first_run.source_rows", "first_run.landing_rows", "first_run.landing_total_after",
    "replay_run.rows_landed", "replay_run.rows_skipped_duplicate", "replay_run.landing_rows",
    "replay_run.landing_total_after", "forced_failure_run.rows_landed", "forced_failure_run.landing_rows",
])
def test_snowflake_summary_count_types_and_nonnegative_bounds(tmp_path, field, value):
    dataset = {
        "dataset_id": "41000001", "landing_rows_before_first_run": 0, "row_counts_verified": False,
        "first_run": {
            "status": "success", "rows_landed": 0, "rows_skipped_duplicate": 0,
            "source_rows": 0, "landing_rows": 0, "landing_total_after": 0,
        },
        "replay_run": {
            "status": "success", "rows_landed": 0, "rows_skipped_duplicate": 0,
            "landing_rows": 0, "landing_total_after": 0, "duplicate_check_passed": False,
        },
        "forced_failure_run": {
            "status": "failure", "rows_landed": 0, "landing_rows": 0, "watermark_unchanged": True,
        },
    }
    summary = {
        "status": "failed", "plan_only": False, "stories": ["STG0201"], "mode": "as_known",
        "window_start_utc": "2026-09-15T20:45:00Z", "window_end_utc": "2026-09-16T04:15:00Z",
        "database": qoe_live_run.SNOWFLAKE_DATABASE, "schema": qoe_live_run.SNOWFLAKE_SCHEMA,
        "role": qoe_live_run.SNOWFLAKE_ROLE, "warehouse": qoe_live_run.SNOWFLAKE_WAREHOUSE,
        "datasets": [dataset],
    }
    assert qoe_live_run._valid_snowflake_summary(summary)
    if "." in field:
        run, key = field.split(".")
        dataset[run][key] = value
        if field in {"first_run.rows_landed", "first_run.rows_skipped_duplicate"}:
            dataset["first_run"]["source_rows"] = int(value)
        elif field == "first_run.source_rows":
            dataset["first_run"]["rows_landed"] = int(value)
    else:
        dataset[field] = value
    (tmp_path / "snowflake-summary.json").write_text(json.dumps(summary))
    expected = [] if type(value) is int and value == 0 else [{"path": "snowflake-summary.json", "rule": "schema"}]
    assert qoe_live_run.artifact_schema_findings(tmp_path) == expected


@pytest.mark.parametrize("value", [True, False, 0, -1])
def test_analysis_manifest_count_types_and_nonnegative_bounds(value):
    manifest = {
        "story": "STG0101", "window": {"start": "2026-09-15T21:15:00Z", "end": "2026-09-16T04:15:00Z"},
        "datasets": {
            "dynamic_threshold_summary": {"dataset_id": "41000013", "row_count": value, "truncated": False},
            "static_reference": {"dataset_id": "41000008", "row_count_redacted": 0, "truncated": False},
            "score_sample": {"dataset_id": "41000014", "row_count_redacted": 0, "truncated": False},
        },
    }
    assert qoe_live_run._valid_analysis_manifest(manifest) == (type(value) is int and value == 0)

def test_notebook_invocations_get_unique_ids_and_poll_exact_run(monkeypatch):
    start = "2026-09-15T20:45:00Z"
    end = "2026-09-16T04:15:00Z"
    ids = iter(["a" * 32, "b" * 32])
    monkeypatch.setattr(qoe_live_run, "new_run_id", lambda: next(ids))

    class Cursor:
        description = None

        def __init__(self):
            self.statements = []

        def execute(self, sql, parameters=None):
            self.statements.append((sql, parameters))

        def fetchall(self):
            sql, params = self.statements[-1]
            assert "RUN_ID = %s" in sql
            return [(params[0], "success", 1, 0, None, None)]

    cursor = Cursor()
    parameters = {"DATASET_ID": "41000001", "WINDOW_START_UTC": start, "WINDOW_END_UTC": end, "OPAL_PIPELINE": ""}
    results = [qoe_live_run._run_notebook(cursor, parameters, "41000001", start, end) for _ in range(2)]
    assert [result["run_id"] for result in results] == ["a" * 32, "b" * 32]
    invocations = [sql for sql, _ in cursor.statements if sql.startswith("EXECUTE NOTEBOOK")]
    assert len(invocations) == 2
    assert f"RUN_ID={'a' * 32}" in invocations[0]
    assert f"RUN_ID={'b' * 32}" in invocations[1]
    assert "RUN_ID" not in parameters
    assert all("CURRENT_TIMESTAMP" not in sql for sql, _ in cursor.statements)









@pytest.mark.parametrize("directory", ["STG0103_cadence_coverage", "STG0101_unreviewed", "../other"])
def test_unknown_analysis_commands_fail_closed(directory):
    with pytest.raises(ValueError, match="unsupported analysis directory"):
        qoe_live_run.analysis_command_args(directory, "start", "end", "out", "report.md")


def test_build_plan_does_not_select_unreviewed_directory(tmp_path):
    directory = tmp_path / "STG0101_unreviewed"
    directory.mkdir()
    (directory / "run.py").write_text("pass\n")
    plan = qoe_live_run.build_plan(
        "STG0101", "2026-09-15T21:15:00Z", "2026-09-16T04:15:00Z", "as_known", tmp_path,
    )
    assert plan["analysis_dirs"] == []
    assert plan["analysis_skipped"] == ["STG0101"]


@pytest.mark.parametrize("marker", [
    None, "", "not-json", "[]", "{}", '{"run_id_param":false}',
    '{"build_sha":"invalid","run_id_param":true}',
    json.dumps({"build_sha": "b" * 40, "run_id_param": True}),
    json.dumps({"build_sha": "a" * 40, "run_id_param": 1}),
])
def test_notebook_build_preflight_rejects_missing_invalid_or_mismatched_marker(monkeypatch, marker):
    monkeypatch.setenv("GITHUB_SHA", "a" * 40)

    class Cursor:
        description = (("name",), ("comment",))

        def execute(self, sql):
            self.sql = sql

        def fetchall(self):
            return [("OBSERVE_INGEST_QOE", marker)]

    with pytest.raises(RuntimeError, match=qoe_live_run.NOTEBOOK_REDEPLOY_MESSAGE):
        qoe_live_run._verify_notebook_build(Cursor())


def test_notebook_build_preflight_accepts_exact_dispatched_commit(monkeypatch):
    monkeypatch.setenv("GITHUB_SHA", "a" * 40)

    class Cursor:
        description = (("name",), ("comment",))

        def execute(self, sql):
            self.sql = sql

        def fetchall(self):
            return [("OBSERVE_INGEST_QOE", json.dumps({"build_sha": "a" * 40, "run_id_param": True}))]

    cursor = Cursor()
    qoe_live_run._verify_notebook_build(cursor)
    assert cursor.sql == "SHOW NOTEBOOKS LIKE 'OBSERVE_INGEST_QOE' IN SCHEMA NETOPS_DB.TELEMETRY_STG"


@pytest.mark.parametrize("rows,description", [
    ([], (("name",), ("comment",))),
    ([("OBSERVE_INGEST_QOE", "{}"), ("OBSERVE_INGEST_QOE", "{}")], (("name",), ("comment",))),
    ([("OTHER_NOTEBOOK", "{}")], (("name",), ("comment",))),
    ([("OBSERVE_INGEST_QOE",)], (("name",),)),
])
def test_notebook_build_preflight_requires_one_named_notebook_and_comment(monkeypatch, rows, description):
    monkeypatch.setenv("GITHUB_SHA", "a" * 40)

    class Cursor:
        def execute(self, sql):
            pass

        def fetchall(self):
            return rows

    cursor = Cursor()
    cursor.description = description
    with pytest.raises(RuntimeError, match="redeploy OBSERVE_INGEST_QOE"):
        qoe_live_run._verify_notebook_build(cursor)


@pytest.mark.parametrize("sha", [None, "", "invalid", "A" * 40])
def test_notebook_build_preflight_rejects_missing_or_invalid_dispatch_sha(monkeypatch, sha):
    if sha is None:
        monkeypatch.delenv("GITHUB_SHA", raising=False)
    else:
        monkeypatch.setenv("GITHUB_SHA", sha)

    class Cursor:
        description = (("name",), ("comment",))

        def execute(self, sql):
            pass

        def fetchall(self):
            return [("OBSERVE_INGEST_QOE", json.dumps({"build_sha": "a" * 40, "run_id_param": True}))]

    with pytest.raises(RuntimeError, match="redeploy OBSERVE_INGEST_QOE"):
        qoe_live_run._verify_notebook_build(Cursor())




def test_entity_resolution_ci_run_is_pinned_to_incident_date():
    args = qoe_live_run.analysis_command_args(
        "STG0102_entity_resolution",
        "2026-09-15T21:15:00Z",
        "2026-09-16T04:15:00Z",
        "/tmp/native",
        "/tmp/native/report.md",
    )

    assert args[args.index("--as-of") + 1] == "2026-09-15"


def _wave0_acceptance_evidence(directory):
    primary = sorted(qoe_live_run.ACCEPTANCE_PRIMARY_SITES)
    secondary = sorted(qoe_live_run.ACCEPTANCE_SECONDARY_SITES)
    sites = sorted(qoe_live_run.ACCEPTANCE_SITE_CODES)
    if directory == "STG0101_latency_threshold_validation":
        return {
            "story_id": "STG0101",
            "selection": {
                "status": "PARTIAL", "full_fleet_path_count": 0,
                "nonzero_baseline_path_count": 0, "zero_baseline_path_count": 0,
                "baseline_p10_ms": None, "baseline_p90_ms": None, "baseline_p95_ms": None,
                "baseline_p99_ms": None,
                "low": {"selected": False, "baseline_p50_ms": None, "baseline_n": 0},
                "high": {"selected": False, "baseline_p50_ms": None, "baseline_n": 0},
            },
            "decision_table": {"status": "BLOCKED-ON-OWNER", "row_count": 4, "pending_owner_count": 4},
        }
    if directory == "STG0102_entity_resolution":
        scope_sites = sorted(qoe_live_run.ACCEPTANCE_EDGE_SCOPE_SITES)
        return {
            "story_id": "STG0102",
            "census": {
                "as_of_date": "2026-09-15",
                "reference_as_of": "2026-09-20T15:00:06.044381Z",
                "reference_policy": "earliest_available_post_incident",
                "eligible_edge_count": 0, "resolved_edge_count": 0,
                "unresolved_edge_count": 0, "resolved_pct": 0.0,
                "join_method_counts": {"sites": 0, "scout": 0, "fallback": 0, "manual_override": 0, "unresolved": 0},
            },
            "incident_scope": {
                "as_of_date": "2026-09-15", "expected_site_count": 11, "resolved_site_count": 0,
                "unresolved_site_codes": scope_sites, "backfill_flag_counts": {"backfilled": 0, "not_backfilled": 0},
                "sites": [{"site_code": code, "edge_count": 0, "resolved_edge_count": 0,
                           "backfilled_edge_count": 0} for code in scope_sites],
            },
        }
    if directory == "STG0103_five_minute_grid":
        return {
            "story_id": "STG0103",
            "incident_window": {"start_utc": "2026-09-15T21:15:00Z", "end_utc": "2026-09-16T04:15:00Z"},
            "consecutive_miss_by_edge_tick": [],
            "primary_site_timeline": {code: {"first_unavailable_suspected_tick": None, "last_success_tick": None,
                                              "recovery_tick": None, "link_loss_first_tick": None} for code in primary},
            "incident_guard_trips": {"count": 0, "by_source_family": {}},
            "secondary_sdwan_state_counts": {code: {} for code in secondary},
            "b13_site_worst_state_counts": {code: {} for code in sites},
            "wireless_suspected_ticks": {"MEDIAG2": [], "MEDIAG1": []},
        }
    if directory == "STG0104_component_registry":
        modes = sorted(qoe_live_run.ACCEPTANCE_MODES)
        return {
            "story_id": "STG0104",
            "site_state_counts": {
                code: {phase: {mode: {} for mode in modes} for phase in sorted(qoe_live_run.ACCEPTANCE_PHASES)}
                for code in ("MECLIN5", "MEHOSP1", "MEDIAG1")
            },
            "component_counts": {
                component: {"freshness_state_counts": {}, "state_asof_counts": {}, "state_final_counts": {}}
                for component in sorted(qoe_live_run.ACCEPTANCE_COMPONENTS)
            },
            "controlup_counts_by_mode": {
                mode: {"pending": 0, "measured": 0,
                       "components": {component: {"pending": 0, "measured": 0}
                                      for component in ("identity", "application")}}
                for mode in modes
            },
        }
    return {
        "story_id": "STG0105",
        "successful_poll_gaps_by_primary_site": {code: [] for code in primary},
    }


@pytest.mark.parametrize("directory", sorted(qoe_live_run.ARTIFACT_ANALYSIS_DIRS))
def test_acceptance_evidence_contracts_are_story_specific_and_redacted(directory):
    evidence = _wave0_acceptance_evidence(directory)

    assert qoe_live_run._valid_acceptance_evidence(evidence, directory)
    evidence["logical_id"] = "private-logical-id"
    assert not qoe_live_run._valid_acceptance_evidence(evidence, directory)


def test_analysis_export_passes_acceptance_evidence_through_redaction_schema(tmp_path):
    directory = "STG0103_five_minute_grid"
    staging = tmp_path / "staging"
    artifacts = tmp_path / "artifacts"
    native = staging / directory
    native.mkdir(parents=True)
    artifacts.mkdir()
    (artifacts / "run_metadata.json").write_text(json.dumps({
        "workflow": "qoe_live_run", "story_ids": ["STG0103"], "analysis_dirs": [directory],
        "analysis_skipped": [], "snowflake_selected": False,
        "window_start_utc": "2026-09-15T21:15:00Z", "window_end_utc": "2026-09-16T04:15:00Z",
        "snowflake_window_start_utc": None, "snowflake_window_end_utc": None, "mode": "as_known",
    }))
    fields = sorted(qoe_live_run.ANALYSIS_COUNT_CSV_HEADERS[directory])
    row = {field: "0" if field in {"expected_rows", "observed_rows", "missing_rows", "guarded_rows"} else "x"
           for field in fields}
    (native / "snowflake_reconciliation_projection.csv").write_text(
        ",".join(fields) + "\n" + ",".join(row[field] for field in fields) + "\n", encoding="utf-8",
    )
    evidence = _wave0_acceptance_evidence(directory)
    (native / "acceptance-evidence.json").write_text(json.dumps(evidence), encoding="utf-8")

    qoe_live_run.export_analysis_evidence(staging, artifacts)

    exported = artifacts / directory / "acceptance-evidence.json"
    assert json.loads(exported.read_text()) == evidence
    assert qoe_live_run.artifact_schema_findings(artifacts) == []
    assert qoe_live_run.redaction_findings(artifacts, "") == []
    mismatched = json.loads(json.dumps(evidence))
    mismatched["incident_window"] = {
        "start_utc": "2026-09-15T23:15:00Z", "end_utc": "2026-09-15T23:30:00Z",
    }
    (native / "acceptance-evidence.json").write_text(json.dumps(mismatched), encoding="utf-8")
    with pytest.raises(ValueError, match="acceptance evidence"):
        qoe_live_run.export_analysis_evidence(staging, artifacts)
    exported.write_text(json.dumps(mismatched), encoding="utf-8")
    assert any(finding["path"] == f"{directory}/acceptance-evidence.json"
               for finding in qoe_live_run.artifact_schema_findings(artifacts))
    evidence["edge_name"] = "private-edge-name"
    (native / "acceptance-evidence.json").write_text(json.dumps(evidence), encoding="utf-8")
    with pytest.raises(ValueError, match="acceptance evidence"):
        qoe_live_run.export_analysis_evidence(staging, artifacts)


def test_acceptance_window_schema_tracks_subwindows_and_rejects_outside_bounds():
    directory = "STG0103_five_minute_grid"
    evidence = _wave0_acceptance_evidence(directory)
    evidence["incident_window"] = {
        "start_utc": "2026-09-15T23:15:00Z", "end_utc": "2026-09-15T23:30:00Z",
    }

    assert qoe_live_run._valid_acceptance_evidence(evidence, directory)
    evidence["incident_window"]["start_utc"] = "2026-09-15T21:10:00Z"
    assert not qoe_live_run._valid_acceptance_evidence(evidence, directory)


def test_acceptance_schema_rejects_null_successful_poll_gap_boundaries():
    directory = "STG0105_event_registry"
    evidence = _wave0_acceptance_evidence(directory)
    evidence["successful_poll_gaps_by_primary_site"]["MECLIN5"] = [
        {"start_utc": None, "end_utc": "2026-09-15T21:30:00Z", "missed_ticks": 1},
    ]

    assert not qoe_live_run._valid_acceptance_evidence(evidence, directory)


def test_entity_resolution_schema_derives_count_from_site_scope(monkeypatch):
    directory = "STG0102_entity_resolution"
    evidence = _wave0_acceptance_evidence(directory)
    scope_sites = sorted(qoe_live_run.ACCEPTANCE_EDGE_SCOPE_SITES)[:-1]
    monkeypatch.setattr(qoe_live_run, "ACCEPTANCE_EDGE_SCOPE_SITES", frozenset(scope_sites))
    evidence["incident_scope"]["expected_site_count"] = len(scope_sites)
    evidence["incident_scope"]["unresolved_site_codes"] = scope_sites
    evidence["incident_scope"]["sites"] = [
        site for site in evidence["incident_scope"]["sites"] if site["site_code"] in scope_sites
    ]

    assert qoe_live_run._valid_acceptance_evidence(evidence, directory)


def test_entity_resolution_schema_requires_pinned_census_date():
    directory = "STG0102_entity_resolution"
    evidence = _wave0_acceptance_evidence(directory)
    evidence["census"]["as_of_date"] = "2026-09-29"

    assert not qoe_live_run._valid_acceptance_evidence(evidence, directory)


@pytest.mark.parametrize("census_updates", [
    {
        "eligible_edge_count": 10, "resolved_edge_count": 10, "unresolved_edge_count": 0,
        "resolved_pct": 100.0,
        "join_method_counts": {"sites": 0, "scout": 0, "fallback": 0, "manual_override": 0, "unresolved": 0},
    },
    {
        "eligible_edge_count": 10, "resolved_edge_count": 10, "unresolved_edge_count": 0,
        "resolved_pct": 99.0,
        "join_method_counts": {"sites": 10, "scout": 0, "fallback": 0, "manual_override": 0, "unresolved": 0},
    },
    {
        "eligible_edge_count": 10, "resolved_edge_count": 8, "unresolved_edge_count": 1,
        "resolved_pct": 80.0,
        "join_method_counts": {"sites": 9, "scout": 0, "fallback": 0, "manual_override": 0, "unresolved": 1},
    },
])
def test_entity_resolution_schema_rejects_inconsistent_census_totals(census_updates):
    directory = "STG0102_entity_resolution"
    evidence = _wave0_acceptance_evidence(directory)
    evidence["census"].update(census_updates)

    assert not qoe_live_run._valid_acceptance_evidence(evidence, directory)


def test_entity_resolution_schema_accepts_consistent_census_totals():
    directory = "STG0102_entity_resolution"
    evidence = _wave0_acceptance_evidence(directory)
    evidence["census"].update({
        "eligible_edge_count": 10, "resolved_edge_count": 9, "unresolved_edge_count": 1,
        "resolved_pct": 90.0,
        "join_method_counts": {"sites": 7, "scout": 1, "fallback": 1, "manual_override": 0, "unresolved": 1},
    })

    assert qoe_live_run._valid_acceptance_evidence(evidence, directory)


def test_wireless_suspected_ticks_require_utc_strings():
    directory = "STG0103_five_minute_grid"
    evidence = _wave0_acceptance_evidence(directory)
    evidence["wireless_suspected_ticks"]["MEDIAG2"] = [None]

    assert not qoe_live_run._valid_acceptance_evidence(evidence, directory)


@pytest.mark.parametrize("gap", [
    {"start_utc": "2026-09-15T21:15:00Z", "end_utc": "2026-09-15T21:25:00Z", "missed_ticks": 1},
    {"start_utc": "2026-09-15T21:16:00Z", "end_utc": "2026-09-15T21:21:00Z", "missed_ticks": 1},
])
def test_successful_poll_gap_requires_grid_alignment_and_matching_tick_count(gap):
    directory = "STG0105_event_registry"
    evidence = _wave0_acceptance_evidence(directory)
    evidence["successful_poll_gaps_by_primary_site"]["MECLIN5"] = [gap]

    assert not qoe_live_run._valid_acceptance_evidence(evidence, directory)


def test_successful_poll_gap_boundaries_are_parsed_once(monkeypatch):
    directory = "STG0105_event_registry"
    evidence = _wave0_acceptance_evidence(directory)
    evidence["successful_poll_gaps_by_primary_site"]["MECLIN5"] = [
        {"start_utc": "2026-09-15T21:15:00Z", "end_utc": "2026-09-15T21:20:00Z", "missed_ticks": 1},
    ]
    parsed = []
    original_parse_utc = qoe_live_run.parse_utc

    def tracked_parse_utc(value):
        parsed.append(value)
        return original_parse_utc(value)

    monkeypatch.setattr(qoe_live_run, "parse_utc", tracked_parse_utc)

    assert qoe_live_run._valid_acceptance_evidence(evidence, directory)
    assert parsed == ["2026-09-15T21:15:00Z", "2026-09-15T21:20:00Z"]


@pytest.mark.parametrize("aggregate", ["unresolved", "backfill"])
def test_entity_resolution_schema_ties_site_aggregates_to_site_rows(aggregate):
    directory = "STG0102_entity_resolution"
    evidence = _wave0_acceptance_evidence(directory)
    scope = evidence["incident_scope"]
    scope["sites"][0].update(edge_count=2, resolved_edge_count=2, backfilled_edge_count=1)
    scope["sites"][1].update(edge_count=1, resolved_edge_count=0, backfilled_edge_count=0)
    for site in scope["sites"][2:]:
        site.update(edge_count=1, resolved_edge_count=1, backfilled_edge_count=0)
    unresolved_site = scope["sites"][1]["site_code"]
    scope["resolved_site_count"] = len(scope["sites"]) - 1
    scope["unresolved_site_codes"] = [unresolved_site]
    scope["backfill_flag_counts"] = {"backfilled": 1, "not_backfilled": 11}

    assert qoe_live_run._valid_acceptance_evidence(evidence, directory)

    if aggregate == "unresolved":
        scope["unresolved_site_codes"] = [scope["sites"][0]["site_code"]]
    else:
        scope["backfill_flag_counts"] = {"backfilled": 2, "not_backfilled": 10}

    assert not qoe_live_run._valid_acceptance_evidence(evidence, directory)


@pytest.mark.parametrize("gap", [
    {"start_utc": "2026-09-15T20:00:00Z", "end_utc": "2026-09-15T20:05:00Z", "missed_ticks": 1},
    {"start_utc": "2026-09-16T04:15:00Z", "end_utc": "2026-09-16T04:20:00Z", "missed_ticks": 1},
])
def test_successful_poll_gap_must_fit_pinned_replay_window(gap):
    directory = "STG0105_event_registry"
    evidence = _wave0_acceptance_evidence(directory)
    evidence["successful_poll_gaps_by_primary_site"]["MECLIN5"] = [gap]

    assert not qoe_live_run._valid_acceptance_evidence(evidence, directory)
def test_qoe_v2_sql_summary_schema_allows_only_redacted_counts(tmp_path: Path):
    summary = {
        "workflow": "qoe_v2_sql_check",
        "status": "passed",
        "suffix": "s9",
        "source_sha": "a" * 40,
        "scripts": ["R__QOE_V2_10_reference.sql"],
        "fixtures": ["F__QOE_V2_10.sql"],
        "objects_created": [
            {"kind": "table", "name": "QOE_V2_T_s9_STATE", "signature": ""},
            {"kind": "procedure", "name": "QOE_V2_T_s9_SCORE", "signature": ""},
        ],
        "table_row_counts": [{"table": "QOE_V2_T_s9_STATE", "row_count": 24}],
        "evidence_procedure": "QOE_V2_T_s9_SCORE",
        "procedure_return_value": "SUCCEEDED",
        "durations_seconds": {"scripts": 1.0, "procedure": 0.2, "row_counts": 0.1, "total": 1.3},
        "error_class": None,
        "error_errno": None,
        "error_sqlstate": None,
        "failed_statement_index": None,
        "failed_statement_kind": None,
        "close_error": False,
    }
    summary_path = tmp_path / "qoe-v2-sql-summary.json"
    summary_path.write_text(json.dumps(summary))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == []
    summary["fixtures"] = ["../F__QOE_V2_10.sql"]
    summary_path.write_text(json.dumps(summary))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "qoe-v2-sql-summary.json", "rule": "schema"}
    ]
    summary["fixtures"] = ["F__QOE_V2_10.sql"]
    summary["objects_created"][0]["name"] = "QOE_COMPONENT_SCORE"
    summary_path.write_text(json.dumps(summary))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "qoe-v2-sql-summary.json", "rule": "schema"}
    ]
    summary["objects_created"][0]["name"] = "QOE_V2_T_s9_STATE"
    summary["raw_rows"] = [{"key": "not allowed"}]
    summary_path.write_text(json.dumps(summary))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "qoe-v2-sql-summary.json", "rule": "schema"}
    ]
    summary.pop("raw_rows")
    summary["procedure_return_value"] = 42
    summary_path.write_text(json.dumps(summary))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "qoe-v2-sql-summary.json", "rule": "schema"}
    ]
    summary["procedure_return_value"] = "SUCCEEDED"
    summary["status"] = "failed"
    summary["error_class"] = "ProgrammingError"
    summary["error_errno"] = 1003
    summary["error_sqlstate"] = "42000"
    summary["failed_statement_index"] = 2
    summary["failed_statement_kind"] = "INSERT"
    summary_path.write_text(json.dumps(summary))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == []
    summary["error_sqlstate"] = "account-secret"
    summary_path.write_text(json.dumps(summary))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "qoe-v2-sql-summary.json", "rule": "schema"}
    ]


def test_qoe_v2_sql_summary_rejects_unsafe_error_metadata(tmp_path: Path):
    summary = {
        "workflow": "qoe_v2_sql_check",
        "status": "failed",
        "suffix": "s9",
        "source_sha": "a" * 40,
        "scripts": ["R__QOE_V2_10_reference.sql"],
        "fixtures": ["F__QOE_V2_10_seed.sql"],
        "objects_created": [],
        "table_row_counts": [],
        "evidence_procedure": None,
        "procedure_return_value": None,
        "durations_seconds": {"scripts": 1.0, "procedure": 0.0, "row_counts": 0.0, "total": 1.0},
        "error_class": "ProgrammingError",
        "error_errno": 1003,
        "error_sqlstate": "42000",
        "failed_statement_index": 2,
        "failed_statement_kind": "INSERT",
        "close_error": False,
    }
    invalid_updates = (
        {"status": "passed", "error_class": None},
        {"error_errno": True},
        {"error_errno": -1},
        {"error_errno": "1003"},
        {"error_sqlstate": "private-data"},
        {"failed_statement_index": None},
        {"failed_statement_index": -1},
        {"failed_statement_index": True},
        {"failed_statement_kind": "unredacted SQL statement"},
    )
    summary_path = tmp_path / "qoe-v2-sql-summary.json"
    expected = [{"path": "qoe-v2-sql-summary.json", "rule": "schema"}]
    for update in invalid_updates:
        candidate = {**summary, **update}
        summary_path.write_text(json.dumps(candidate))
        assert qoe_live_run.artifact_schema_findings(tmp_path) == expected
    summary_path.unlink()


def test_qoe_v2_cleanup_state_schema_allows_only_exact_scratch_objects(tmp_path: Path):
    state = {
        "version": 1,
        "suffix": "s9",
        "objects": [
            {"kind": "table", "name": "QOE_V2_T_s9_STATE", "signature": "", "status": "created"},
            {
                "kind": "procedure",
                "name": "QOE_V2_T_s9_SCORE",
                "signature": "NUMBER(38,0), VARCHAR",
                "status": "pending",
            },
        ],
    }
    (tmp_path / "qoe-v2-sql-cleanup-state.json").write_text(json.dumps(state))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == []
    state["objects"][0]["name"] = "QOE_COMPONENT_SCORE"
    (tmp_path / "qoe-v2-sql-cleanup-state.json").write_text(json.dumps(state))
    assert qoe_live_run.artifact_schema_findings(tmp_path) == [
        {"path": "qoe-v2-sql-cleanup-state.json", "rule": "schema"}
    ]
