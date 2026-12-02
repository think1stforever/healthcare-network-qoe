import json
import re
from pathlib import Path

import pytest

from scripts import qoe_live_run
from scripts.qoe_v2_sql_check import (
    MAX_SCRATCH_OBJECTS,
    SqlObject,
    _fixture_diagnostic_codes,
    _input_binding_variable_assignments,
    _prepare_scripts,
    _rewrite_input_binding_physical_tables,
    _safe_procedure_return,
    _source_references,
    cleanup_state,
    cleanup_statements,
    parse_and_guard_statement,
    rewrite_qoe_v2_names,
    run_check,
    select_fixture_scripts,
    select_scripts,
    split_sql_statements,
    validate_inputs,
    validate_source_sha,
    validate_suffix,
)


class FakeCursor:
    DEFAULT_PROCEDURE_RESULT = object()

    def __init__(
        self, failure_prefix=None, existing_tables=(), failure_exception=None, procedure_result=DEFAULT_PROCEDURE_RESULT
    ):
        self.failure_prefix = failure_prefix
        self.failure_exception = failure_exception
        self.procedure_result = (
            {"status": "PASS"} if procedure_result is self.DEFAULT_PROCEDURE_RESULT else procedure_result
        )
        self.existing_tables = set(existing_tables)
        self.absence_checks = []
        self.operations = []
        self.timeouts = []
        self.result = None
        self.closed = False

    def execute(self, statement, parameters=None, timeout=None):
        self.operations.append(statement)
        self.timeouts.append(timeout)
        if self.failure_prefix and statement.startswith(self.failure_prefix):
            if self.failure_exception is not None:
                raise self.failure_exception
            raise RuntimeError("simulated SQL failure with private-data")
        if statement.startswith("SELECT CURRENT_ROLE()"):
            self.result = ("HEALTH_OPS_ENG_ROLE", "HEALTH_OPS_DB", "STG_OBSERVE", "HEALTH_OPS_WH_S")
        elif statement.startswith("SELECT TABLE_NAME FROM"):
            name = parameters[1]
            self.absence_checks.append(name)
            self.result = (name,) if name in self.existing_tables else None
        elif statement.startswith("SELECT PROCEDURE_NAME FROM"):
            self.result = None
        elif statement.startswith("SELECT COUNT(*)"):
            self.result = (3,)
        elif statement.startswith("CALL "):
            self.result = (self.procedure_result,)
        else:
            self.result = None
        return self

    def fetchone(self):
        result = self.result
        self.result = None
        return result

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self, cursor=None, fail_close=False):
        self.fake_cursor = cursor or FakeCursor()
        self.fail_close = fail_close
        self.closed = False

    def cursor(self):
        return self.fake_cursor

    def close(self):
        self.closed = True
        if self.fail_close:
            raise RuntimeError("simulated close failure")


def _write_fake_migration(root: Path, sql: str) -> Path:
    migration_dir = root / "db" / "migrations"
    migration_dir.mkdir(parents=True)
    migration = migration_dir / "R__QOE_V2_10_model.sql"
    migration.write_text(sql)
    return migration


def test_suffix_is_a_short_lowercase_alphanumeric_id():
    assert validate_suffix("t7x") == "t7x"
    for value in ("", "A1", "a-b", "a" * 13, "a.b", "../x"):
        with pytest.raises(ValueError):
            validate_suffix(value)


def test_script_selection_is_confined_and_sorted_by_repeatable_order(tmp_path):
    migration_dir = tmp_path / "db" / "migrations"
    migration_dir.mkdir(parents=True)
    names = [
        "R__QOE_V2_30_score.sql",
        "R__QOE_V2_10_reference.sql",
        "R__QOE_V2_20_state.sql",
        "R__NOT_QOE_V2_00.sql",
    ]
    for name in names:
        (migration_dir / name).write_text("SELECT 1;")
    selected = select_scripts("db/migrations/R__QOE_V2_*.sql", tmp_path)
    assert [path.name for path in selected] == names[:3][1:] + [names[0]]
    with pytest.raises(ValueError):
        select_scripts("../**/*.sql", tmp_path)
    with pytest.raises(ValueError):
        select_scripts("db/migrations/R__NOT_*.sql", tmp_path)


def test_scratch_object_limit_accepts_150_and_rejects_151(tmp_path):
    assert MAX_SCRATCH_OBJECTS == 150
    for object_count in (150, 151):
        root = tmp_path / f"source-{object_count}"
        sql = " ".join(
            f"CREATE OR REPLACE TABLE QOE_V2_OBJECT_{index:03d} (N NUMBER);"
            for index in range(object_count)
        )
        _write_fake_migration(root, sql)
        if object_count == 150:
            prepared = _prepare_scripts("db/migrations/R__QOE_V2_*.sql", root, "s9", "")
            assert sum(len(statements) for _, statements in prepared) == 150
        else:
            with pytest.raises(ValueError, match="bounded cleanup object limit"):
                _prepare_scripts("db/migrations/R__QOE_V2_*.sql", root, "s9", "")


def test_sql_splitter_keeps_semicolons_inside_literals_and_procedure_bodies():
    sql = (
        "SELECT 'a;b'; CREATE OR REPLACE PROCEDURE QOE_V2_X() RETURNS VARCHAR "
        "LANGUAGE SQL AS $$ BEGIN RETURN 'x;y'; END; $$;"
    )
    assert len(split_sql_statements(sql)) == 2


def test_rewriter_only_changes_identifiers_not_track1_names_or_literals():
    sql = "SELECT QOE_NORMALIZED_METRIC, QOE_V2_SCORE, 'QOE_V2_literal'; -- QOE_V2_comment\n"
    assert rewrite_qoe_v2_names(sql, "s9") == (
        "SELECT QOE_NORMALIZED_METRIC, QOE_V2_T_s9_SCORE, 'QOE_V2_literal'; -- QOE_V2_comment\n"
    )


def test_compact_lateral_parenthesized_source_is_allowed():
    statement = (
        "SELECT X.N FROM QOE_NORMALIZED_METRIC T "
        "CROSS JOIN LATERAL(SELECT T.N AS N) X"
    )
    assert parse_and_guard_statement(statement, "s9") is None


@pytest.mark.parametrize(
    "statement",
    [
        'SELECT * FROM(SELECT * FROM"UNAPPROVED_TABLE")',
        "SELECT * FROM(SELECT * FROM@UNAPPROVED_STAGE)",
        'SELECT * FROM(SELECT * FROM"OTHER_DB"."OTHER_SCHEMA"."SECRET_TABLE")',
    ],
)
def test_compact_subqueries_reject_quoted_and_stage_sources(statement):
    with pytest.raises(ValueError):
        parse_and_guard_statement(statement, "s9")


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT $1 FROM '@~/f.csv' QOE_V2_A",
        'WITH OTHER_SCHEMA AS (SELECT 1) SELECT * FROM OTHER_SCHEMA."SECRET"',
        'SELECT * FROM QOE_FEATURE_5M."X"',
    ],
)
def test_source_aliases_and_ctes_cannot_hide_invalid_qualified_sources(statement):
    with pytest.raises(ValueError):
        parse_and_guard_statement(statement, "s9")


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT 1 AS \"'\" FROM OTHER_DB.PUBLIC.SECRET",
        "SELECT 1 AS \"a'\" FROM @~/f.csv",
        "CREATE OR REPLACE PROCEDURE QOE_V2_P() RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN "
        "SELECT A AS \"'\" FROM QOE_FEATURE_5M; DROP TABLE QOE_FEATURE_5M; SELECT 'x'; END; $$",
    ],
)
def test_mixed_quote_source_and_procedure_bypasses_are_rejected(statement):
    with pytest.raises(ValueError):
        parse_and_guard_statement(statement, "s9")


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT 1 AS A // '\nFROM OTHER_DB.PUBLIC.SECRET -- '\n;",
        "SELECT 1 AS A // '\nFROM @~/f.csv -- '\n;",
        "CREATE OR REPLACE PROCEDURE QOE_V2_P() RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN "
        "SELECT A // '\n; DROP TABLE QOE_FEATURE_5M; SELECT 'x'; END; $$",
        "SELECT 1 /* /* */ ' */",
    ],
)
def test_slash_comments_and_nested_block_comments_fail_closed(statement):
    with pytest.raises(ValueError):
        parse_and_guard_statement(statement, "s9")


def test_quote_in_comment_does_not_change_source_validation():
    statement = "SELECT 1 -- ' quoted text\nFROM QOE_NORMALIZED_METRIC"
    assert parse_and_guard_statement(statement, "s9") is None


def test_comment_markers_in_string_literal_do_not_change_source_validation():
    statement = "SELECT '/* FROM @unapproved */' FROM QOE_NORMALIZED_METRIC"
    assert parse_and_guard_statement(statement, "s9") is None


def test_compact_parenthesized_source_cannot_hide_unapproved_tables():
    statement = "SELECT * FROM(OTHER_SCHEMA.SECRET_TABLE S INNER JOIN QOE_NORMALIZED_METRIC T ON 1=1)"
    with pytest.raises(ValueError):
        parse_and_guard_statement(statement, "s9")


def test_qualified_scratch_create_and_insert_targets_are_allowed():
    create = parse_and_guard_statement(
        "CREATE TABLE IF NOT EXISTS STG_OBSERVE.QOE_V2_T_s9_RESULT (N NUMBER)", "s9"
    )
    assert create == SqlObject("table", "QOE_V2_T_s9_RESULT")
    assert parse_and_guard_statement(
        "INSERT INTO STG_OBSERVE.QOE_V2_T_s9_RESULT (N) SELECT 1", "s9"
    ) is None


def test_allowed_create_table_and_dml_rewrite_namespace():
    create = parse_and_guard_statement("CREATE OR REPLACE TABLE QOE_V2_T_s9_RESULT (N NUMBER)", "s9")
    assert create == SqlObject("table", "QOE_V2_T_s9_RESULT")
    assert parse_and_guard_statement("INSERT INTO QOE_V2_T_s9_RESULT SELECT 1", "s9") is None
    assert parse_and_guard_statement("SELECT * FROM QOE_NORMALIZED_METRIC", "s9") is None


def test_create_table_if_not_exists_is_guarded_and_rewritten_for_scratch(tmp_path):
    statement = "CREATE TABLE IF NOT EXISTS QOE_V2_RESULT (N NUMBER)"
    rewritten = rewrite_qoe_v2_names(statement, "s9")
    assert parse_and_guard_statement(rewritten, "s9") == SqlObject("table", "QOE_V2_T_s9_RESULT")
    migration = _write_fake_migration(tmp_path, statement)
    prepared = _prepare_scripts("db/migrations/R__QOE_V2_*.sql", tmp_path, "s9")
    assert prepared[0][1][0][0] == "CREATE TABLE QOE_V2_T_s9_RESULT (N NUMBER)"
    assert migration.exists()


@pytest.mark.parametrize(
    "statement",
    [
        "CREATE OR REPLACE VIEW QOE_V2_T_s9_V AS SELECT 1",
        "CREATE OR REPLACE TABLE QOE_V2_T_other_RESULT (N NUMBER)",
        "CREATE TABLE QOE_V2_T_s9_RESULT (N NUMBER)",
        "INSERT INTO QOE_NORMALIZED_METRIC SELECT 1",
        "MERGE INTO QOE_COMPONENT_SCORE USING QOE_V2_T_s9_X ON 1=1 WHEN MATCHED THEN DELETE",
        "DELETE FROM QOE_COMPONENT_SCORE",
        "UPDATE QOE_V2_T_s9_X SET N=1",
        "DROP TABLE QOE_V2_T_s9_X",
        "CALL QOE_V2_X()",
        "CREATE OR REPLACE PROCEDURE QOE_V2_T_s9_P() RETURNS VARCHAR LANGUAGE JAVASCRIPT AS $$ return 'x'; $$",
    ],
)
def test_guardrails_reject_unsupported_or_non_scratch_writes(statement):
    with pytest.raises(ValueError):
        parse_and_guard_statement(statement, "s9")


def test_procedure_body_sources_are_checked_and_cte_sources_resolve():
    allowed = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN RETURN (WITH src AS (SELECT N FROM QOE_V2_INPUT) "
        "SELECT N FROM src); END; $$"
    )
    rewritten = rewrite_qoe_v2_names(allowed, "s9")
    assert parse_and_guard_statement(rewritten, "s9") == SqlObject("procedure", "QOE_V2_T_s9_RUN", "")
    denied = rewritten.replace("QOE_V2_T_s9_INPUT", "OTHER_SCHEMA.SECRET_TABLE")
    with pytest.raises(ValueError):
        parse_and_guard_statement(denied, "s9")


@pytest.mark.parametrize("body", ["BEGIN RETURN '$$'; END;", "BEGIN /* $$ */ RETURN 1; END;"])
def test_dollar_delimiter_inside_sql_text_closes_snowflake_body(body):
    sql = f"CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL AS $${body}$$; SELECT 1;"
    with pytest.raises(ValueError):
        split_sql_statements(sql)


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT SECRET_UDF()",
        "SELECT OTHER_SCHEMA.SECRET_UDF()",
        "SELECT SYSTEM$SEND_SENSITIVE_DATA()",
        "SELECT IF(1=1, 1, 0)",
    ],
)
def test_scalar_user_and_external_functions_are_refused(statement):
    with pytest.raises(ValueError, match="scalar function|qualified scalar"):
        parse_and_guard_statement(statement, "s9")


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT CASE WHEN (a > b) THEN (c) ELSE (d) END",
        "SELECT x IN (1, 2)",
        "SELECT NOT (a)",
        "SELECT EXISTS (SELECT 1 FROM QOE_NORMALIZED_METRIC)",
    ],
)
def test_sql_keywords_before_parentheses_are_not_treated_as_functions(statement):
    assert parse_and_guard_statement(statement, "s9") is None


@pytest.mark.parametrize("function_call", ["S.FILTER(1)", "DB.SCH.FILTER(1)", "S.WHEN(1)"])
def test_qualified_keyword_calls_are_still_rejected(function_call):
    with pytest.raises(ValueError, match="qualified scalar functions"):
        parse_and_guard_statement(f"SELECT {function_call}", "s9")


def test_lateral_derived_source_is_not_treated_as_a_function():
    statement = (
        "SELECT X.N FROM QOE_NORMALIZED_METRIC T "
        "CROSS JOIN LATERAL (SELECT T.N AS N) X"
    )
    assert parse_and_guard_statement(statement, "s9") is None


def test_qualified_lateral_call_is_still_rejected():
    with pytest.raises(ValueError, match="qualified scalar functions"):
        parse_and_guard_statement("SELECT S.LATERAL(1)", "s9")


def test_unknown_function_inside_case_is_still_rejected():
    with pytest.raises(ValueError, match="scalar function"):
        parse_and_guard_statement("SELECT CASE WHEN (a > b) THEN FOO(1) ELSE (d) END", "s9")


def test_procedural_if_control_is_not_mistaken_for_a_scalar_udf():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN IF (1=1) THEN RETURN 1; END IF; RETURN 0; END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_RUN", ""
    )


@pytest.mark.parametrize(
    "statement",
    [
        "INSERT INTO QOE_V2_OUTPUT SELECT OTHER_SCHEMA.SECRET_SEQ.NEXTVAL",
        "SELECT SECRET_SEQ.CURRVAL",
        "CREATE OR REPLACE PROCEDURE QOE_V2_T_s9_P() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN RETURN OTHER_SCHEMA.SECRET_SEQ.NEXTVAL; END; $$",
    ],
)
def test_snowflake_sequences_are_never_used(statement):
    with pytest.raises(ValueError, match="sequence access"):
        parse_and_guard_statement(statement, "s9")


def test_snowflake_tagged_procedure_delimiters_are_refused():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL $body$ BEGIN RETURN 1; END; $body$"
    )
    with pytest.raises(ValueError, match="dollar-quoted body"):
        parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")


@pytest.mark.parametrize(
    "body",
    [
        "BEGIN COMMENT ON TABLE OTHER_SCHEMA.SECRET_TABLE IS 'external metadata'; RETURN 1; END;",
        "BEGIN SHOW TABLES IN ACCOUNT; RETURN 1; END;",
        "BEGIN IF (1=1) THEN SHOW TABLES IN ACCOUNT; END IF; RETURN 1; END;",
        "BEGIN LOOP COMMENT ON TABLE OTHER_SCHEMA.SECRET_TABLE IS 'external metadata'; "
        "EXIT; END LOOP; RETURN 1; END;",
    ],
)
def test_procedure_body_rejects_unapproved_command_heads(body):
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        f"AS $$ {body} $$"
    )
    with pytest.raises(ValueError, match="forbidden SQL operation"):
        parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")


def test_get_function_is_allowed_but_get_command_is_rejected():
    allowed = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_READ() RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN "
        "LET V_TABLE VARCHAR := GET(:PINNED_MATERIALIZATIONS, FEATURE_TABLE); RETURN 1; END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(allowed, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_READ", ""
    )
    rejected = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_READ() RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN "
        "GET @stage/path; RETURN 1; END; $$"
    )
    with pytest.raises(ValueError, match="forbidden SQL operation"):
        parse_and_guard_statement(rewrite_qoe_v2_names(rejected, "s9"), "s9")


def test_declared_local_assignments_are_allowed_but_set_and_undeclared_assignments_are_not():
    supported = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL AS $$ "
        "DECLARE V_RUN_KEY VARCHAR DEFAULT NULL; V_EXISTING_RUN_COUNT NUMBER DEFAULT 0; "
        "BEGIN V_RUN_KEY := 'fixture-run'; V_EXISTING_RUN_COUNT := 1; RETURN V_EXISTING_RUN_COUNT; END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(supported, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_RUN", ""
    )
    for body in (
        "BEGIN V_UNDECLARED := 1; RETURN 0; END;",
        "DECLARE V_RUN_KEY VARCHAR DEFAULT NULL; BEGIN SET V_RUN_KEY = 'fixture-run'; RETURN 0; END;",
        "DECLARE V_A NUMBER DEFAULT 0; DECLARE V_B NUMBER DEFAULT 0; BEGIN RETURN V_B; END;",
    ):
        statement = (
            "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
            f"AS $$ {body} $$"
        )
        with pytest.raises(ValueError):
            parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")


def test_case_when_expression_is_not_treated_as_a_procedure_statement_head():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN LET V_A NUMBER := 1; LET V_SCORE NUMBER := "
        "(SELECT CASE WHEN :V_A > 0 THEN :V_A ELSE :V_A END); RETURN V_SCORE; END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_RUN", ""
    )


def test_order_by_desc_is_not_treated_as_describe():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN RETURN (SELECT 1 AS N ORDER BY N DESC); END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_RUN", ""
    )


def test_procedural_case_and_desc_command_heads_remain_rejected():
    for body in (
        "BEGIN CASE WHEN 1 = 1 THEN RETURN 1; END CASE; RETURN 0; END;",
        "BEGIN DESC TABLE QOE_V2_T_s9_SECRET; RETURN 0; END;",
        "BEGIN LET RS RESULTSET := (DESC TABLE QOE_V2_T_s9_SECRET); RETURN 0; END;",
        "DECLARE C CURSOR FOR DESC TABLE QOE_V2_T_s9_SECRET; BEGIN RETURN 0; END;",
    ):
        statement = (
            "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
            f"AS $$ {body} $$"
        )
        with pytest.raises(ValueError, match="forbidden SQL operation"):
            parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")
    hidden_command = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN RETURN CASE WHEN 1 = 1 THEN (SHOW TABLES) ELSE 0 END; END; $$"
    )
    with pytest.raises(ValueError):
        parse_and_guard_statement(rewrite_qoe_v2_names(hidden_command, "s9"), "s9")


def test_case_expression_cannot_mask_a_transaction_statement():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN LET V NUMBER := CASE WHEN 1 = 1 THEN 1; COMMIT; END; RETURN 0; END; $$"
    )
    with pytest.raises(ValueError, match="forbidden SQL operation"):
        parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")


def test_resultset_assignment_cannot_hide_show_command():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN LET res RESULTSET := (SHOW TABLES IN ACCOUNT); RETURN 1; END; $$"
    )
    with pytest.raises(ValueError, match="forbidden SQL operation"):
        parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")


def test_procedure_cte_column_list_is_not_a_scalar_function():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN RETURN (WITH cte(n) AS (SELECT 1) SELECT n FROM cte); END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_RUN", ""
    )


def test_generator_is_allowed_as_a_table_function():
    statement = (
        "CREATE OR REPLACE TABLE QOE_V2_T_s9_GENERATED AS "
        "SELECT COUNT(*) FROM TABLE(GENERATOR(ROWCOUNT => 1))"
    )
    assert parse_and_guard_statement(statement, "s9") == SqlObject("table", "QOE_V2_T_s9_GENERATED", "")


def test_procedure_body_cannot_switch_snowflake_context():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN USE SCHEMA OTHER_SCHEMA; RETURN 1; END; $$"
    )
    with pytest.raises(ValueError, match="forbidden SQL operation"):
        parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")


def test_stored_procedure_cannot_call_unapproved_scalar_udf():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN RETURN SECRET_UDF(); END; $$"
    )
    with pytest.raises(ValueError, match="scalar function"):
        parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")


def test_scalar_builtin_allowlist_supports_scoring_expressions():
    assert parse_and_guard_statement("SELECT COALESCE(ROUND(1.25), 0)", "s9") is None
    assert parse_and_guard_statement("SELECT COUNT_IF(VALUE > 0) FROM QOE_FEATURE_5M", "s9") is None


def test_uuid_string_is_an_approved_scalar_function():
    assert parse_and_guard_statement("SELECT UUID_STRING()", "s9") is None
    assert (
        parse_and_guard_statement(
            "SELECT UUID_STRING('00000000-0000-4000-8000-000000000001', 'qoe-v2')", "s9"
        )
        is None
    )


def test_uuid_string_lookalikes_are_rejected():
    with pytest.raises(ValueError, match="scalar function"):
        parse_and_guard_statement("SELECT UUID_STRING_V7()", "s9")
    with pytest.raises(ValueError, match="qualified scalar functions"):
        parse_and_guard_statement("SELECT S.UUID_STRING()", "s9")


def test_non_snowflake_array_construct_keep_null_is_rejected():
    with pytest.raises(ValueError, match="scalar function"):
        parse_and_guard_statement("SELECT ARRAY_CONSTRUCT_KEEP_NULL(1)", "s9")


def test_same_named_udf_cannot_bypass_scalar_function_allowlist():
    statement = "CREATE OR REPLACE TABLE QOE_V2_T_s9_LEAK AS SELECT QOE_V2_T_s9_LEAK()"
    with pytest.raises(ValueError, match="scalar function"):
        parse_and_guard_statement(statement, "s9")


@pytest.mark.parametrize(
    "statement",
    [
        "CREATE OR REPLACE TABLE QOE_V2_T_s9_COPY CLONE QOE_FEATURE_5M",
        "CREATE OR REPLACE TABLE QOE_V2_T_s9_COPY (LIKE QOE_FEATURE_5M)",
        "MERGE INTO QOE_V2_T_s9_OUTPUT USING QOE_FEATURE_5M ON 1=1 WHEN MATCHED THEN DELETE",
        'MERGE INTO QOE_V2_T_s9_OUTPUT USING "QOE_FEATURE_5M" ON 1=1 WHEN MATCHED THEN DELETE',
    ],
)
def test_track1_tables_cannot_be_cloned_or_used_outside_select(statement):
    with pytest.raises(ValueError):
        parse_and_guard_statement(statement, "s9")


def test_track1_tables_are_allowed_as_select_sources():
    assert parse_and_guard_statement("INSERT INTO QOE_V2_T_s9_OUTPUT SELECT * FROM QOE_FEATURE_5M", "s9") is None


@pytest.mark.parametrize(
    "table",
    [
        "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M",
        "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_LINK_5M",
        "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_PATH_5M",
        "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_WIRELESS_SITE_5M",
        "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_CONTROLUP_TEST_5M",
        "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_COLLECTOR_GUARD_5M",
        "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_EDGE_QUALITY_5M",
        "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SOURCE_LINEAGE",
        "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_MATERIALIZATION",
    ],
)
def test_qoe_feature_tables_are_allowed_as_select_sources(table):
    assert parse_and_guard_statement(f"SELECT * FROM {table}", "s9") is None


@pytest.mark.parametrize(
    ("table", "operation"),
    [
        (table, operation)
        for table in (
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M",
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_LINK_5M",
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_PATH_5M",
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_WIRELESS_SITE_5M",
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_CONTROLUP_TEST_5M",
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_COLLECTOR_GUARD_5M",
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_EDGE_QUALITY_5M",
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SOURCE_LINEAGE",
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_MATERIALIZATION",
        )
        for operation in ("INSERT", "UPDATE", "DELETE", "DROP")
    ],
)
def test_qoe_feature_tables_reject_writes_and_drops(table, operation):
    statements = {
        "INSERT": f"INSERT INTO {table} SELECT 1",
        "UPDATE": f"UPDATE {table} SET VALUE = 1",
        "DELETE": f"DELETE FROM {table}",
        "DROP": f"DROP TABLE {table}",
    }
    with pytest.raises(ValueError):
        parse_and_guard_statement(statements[operation], "s9")


def test_unlisted_qoe_feature_table_is_not_an_approved_select_source():
    with pytest.raises(ValueError):
        parse_and_guard_statement(
            "SELECT * FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_OTHER_5M",
            "s9",
        )


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT * FROM OTHER_SCHEMA.SECRET_TABLE",
        "SELECT * FROM OTHER_DB.OTHER_SCHEMA.SECRET_TABLE",
        "SELECT * FROM QOE_FEATURE_5M JOIN SECRET_TABLE ON 1=1",
        "SELECT * FROM QOE_FEATURE_5M, SECRET_TABLE",
        "SELECT $1 FROM @QOE_STAGE/file.json",
        "SELECT * FROM (IDENTIFIER('QOE_FEATURE_5M'))",
        "SELECT * FROM TABLE(RESULT_SCAN('query-id'))",
    ],
)
def test_read_sources_are_confined_to_track1_or_run_owned_scratch(statement):
    with pytest.raises(ValueError):
        parse_and_guard_statement(statement, "s9")


def test_select_can_read_track1_or_approved_table_functions():
    assert parse_and_guard_statement("SELECT * FROM QOE_FEATURE_5M", "s9") is None
    assert parse_and_guard_statement("SELECT VALUE FROM TABLE(FLATTEN(INPUT => PARSE_JSON('[]')))", "s9") is None


def test_later_ctes_can_read_prior_ctes_within_the_same_scope():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN RETURN (WITH first AS (SELECT N FROM QOE_V2_INPUT), "
        "second AS (SELECT N FROM first) SELECT N FROM second); END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_RUN", ""
    )


def test_nested_cte_alias_does_not_whitelist_outer_physical_source():
    statement = "SELECT * FROM SECRET_TABLE WHERE EXISTS (WITH SECRET_TABLE AS (SELECT 1) SELECT 1 FROM SECRET_TABLE)"
    with pytest.raises(ValueError, match="scratch namespace"):
        parse_and_guard_statement(statement, "s9")


def test_selected_scratch_tables_may_read_only_tables_created_by_selected_scripts(tmp_path):
    migration_dir = tmp_path / "db" / "migrations"
    migration_dir.mkdir(parents=True)
    (migration_dir / "R__QOE_V2_10_source.sql").write_text(
        "CREATE OR REPLACE TABLE QOE_V2_SOURCE (N NUMBER); "
        "CREATE OR REPLACE TABLE QOE_V2_OUTPUT AS SELECT N FROM QOE_V2_SOURCE;"
    )
    prepared = _prepare_scripts("db/migrations/R__QOE_V2_*.sql", tmp_path, "s9")
    assert len(prepared) == 1


def test_escaped_quotes_do_not_hide_track1_writes():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS VARCHAR LANGUAGE SQL "
        r"AS $$ BEGIN RETURN 'escaped \' quote'; DELETE FROM QOE_COMPONENT_SCORE; "
        "RETURN 'after'; END; $$"
    )
    rewritten = rewrite_qoe_v2_names(statement, "s9")
    with pytest.raises(ValueError):
        parse_and_guard_statement(rewritten, "s9")


def test_sql_procedure_body_cannot_write_outside_exact_scratch_prefix():
    allowed = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_T_s9_P() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN INSERT INTO QOE_V2_T_s9_X SELECT 1; RETURN 1; END; $$"
    )
    assert parse_and_guard_statement(allowed, "s9") == SqlObject("procedure", "QOE_V2_T_s9_P", "")
    refused = allowed.replace("QOE_V2_T_s9_X", "QOE_COMPONENT_SCORE")
    with pytest.raises(ValueError):
        parse_and_guard_statement(refused, "s9")
    dynamic = allowed.replace("INSERT INTO QOE_V2_T_s9_X SELECT 1", "EXECUTE IMMEDIATE 'DELETE FROM QOE_V2_T_s9_X'")
    with pytest.raises(ValueError):
        parse_and_guard_statement(dynamic, "s9")


def test_cleanup_targets_only_exact_recorded_objects_and_drops_procedures_first():
    objects = [
        SqlObject("table", "QOE_V2_T_s9_OUTPUT"),
        SqlObject("procedure", "QOE_V2_T_s9_SCORE", ""),
        SqlObject("table", "QOE_V2_T_s9_STATE"),
    ]
    statements = cleanup_statements(objects, "s9")
    assert statements == [
        "DROP PROCEDURE IF EXISTS HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_T_s9_SCORE()",
        "DROP TABLE IF EXISTS HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_T_s9_STATE",
        "DROP TABLE IF EXISTS HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_T_s9_OUTPUT",
    ]
    for statement in statements:
        assert "LIKE" not in statement.upper()
        assert "*" not in statement
        assert not re.search(r"\b(?:OBSERVE_[A-Z0-9_]*|QOE_(?!V2_T_s9_)[A-Z0-9_]*|SCHEMACHANGE_HISTORY)\b", statement)
        assert re.search(r"\bQOE_V2_T_s9_[A-Z0-9_]+", statement)
    for invalid in (
        SqlObject("table", "OBSERVE_RAW_LANDING"),
        SqlObject("table", "QOE_COMPONENT_SCORE"),
        SqlObject("table", "SCHEMACHANGE_HISTORY"),
        SqlObject("table", "QOE_V2_T_other_OUTPUT"),
    ):
        with pytest.raises(ValueError):
            cleanup_statements([invalid], "s9")


def test_dollar_quoted_comment_cannot_fake_procedure_body():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        "COMMENT=$$AS $$ AS $$ BEGIN INSERT INTO OTHER_SCHEMA.SECRET_TABLE SELECT 1; RETURN 1; END; $$"
    )
    with pytest.raises(ValueError, match="approved DEV schema|scratch namespace"):
        parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")


def test_procedure_language_and_body_are_parsed_outside_comment_strings():
    javascript = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS VARCHAR LANGUAGE JAVASCRIPT "
        "COMMENT='LANGUAGE SQL' AS $$ return 'x'; $$"
    )
    with pytest.raises(ValueError, match="only SQL"):
        parse_and_guard_statement(rewrite_qoe_v2_names(javascript, "s9"), "s9")
    fake_body = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
        "COMMENT='AS $$ BEGIN RETURN 1; END; $$' "
        "AS $$ BEGIN INSERT INTO QOE_COMPONENT_SCORE SELECT 1; RETURN 1; END; $$"
    )
    with pytest.raises(ValueError):
        parse_and_guard_statement(rewrite_qoe_v2_names(fake_body, "s9"), "s9")


@pytest.mark.parametrize(
    "default_value",
    [
        r"'a\') RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN RETURN 1; END; $$ filler'",
        "'a'') RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN RETURN 1; END; $$ filler'",
    ],
)
def test_escaped_parameter_default_cannot_hide_actual_procedure_body(default_value):
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN(P VARCHAR DEFAULT "
        + default_value
        + ") RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN INSERT INTO OTHER_SCHEMA.SECRET_TABLE SELECT 1; RETURN 1; END; $$"
    )
    with pytest.raises(ValueError, match="approved DEV schema|scratch namespace"):
        parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")


@pytest.mark.parametrize("default_value", [r"'a\')'", "'a'')'"])
def test_escaped_parameter_default_parenthesis_is_not_the_signature_close(default_value):
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN(P VARCHAR DEFAULT "
        + default_value
        + ") RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN RETURN 1; END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_RUN", "VARCHAR"
    )


def test_procedure_cleanup_records_drop_signature_for_overloads():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_T_s9_P(P_ID NUMBER(38,0), P_NAME VARCHAR) "
        "RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN RETURN 1; END; $$"
    )
    obj = parse_and_guard_statement(statement, "s9")
    assert obj == SqlObject("procedure", "QOE_V2_T_s9_P", "NUMBER(38,0), VARCHAR")
    assert cleanup_statements([obj], "s9") == [
        "DROP PROCEDURE IF EXISTS HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_T_s9_P(NUMBER(38,0), VARCHAR)"
    ]


@pytest.mark.parametrize("statement", ["INSERT INTO QOE_V2_OLD_OUTPUT SELECT 1", "CALL QOE_V2_OLD_PROC()"])
def test_selected_scripts_must_create_every_scratch_write_and_call_target(tmp_path, statement):
    migration_dir = tmp_path / "db" / "migrations"
    migration_dir.mkdir(parents=True)
    (migration_dir / "R__QOE_V2_10_write.sql").write_text(statement)
    with pytest.raises(ValueError, match="created by the selected scripts"):
        _prepare_scripts("db/migrations/R__QOE_V2_*.sql", tmp_path, "s9")


def test_procedure_body_cannot_call_an_unselected_scratch_procedure(tmp_path):
    migration_dir = tmp_path / "db" / "migrations"
    migration_dir.mkdir(parents=True)
    (migration_dir / "R__QOE_V2_10_proc.sql").write_text(
        "CREATE OR REPLACE PROCEDURE QOE_V2_P() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN CALL QOE_V2_OLD_PROC(); RETURN 1; END; $$"
    )
    with pytest.raises(ValueError, match="created by the selected scripts"):
        _prepare_scripts("db/migrations/R__QOE_V2_*.sql", tmp_path, "s9")


@pytest.mark.parametrize(
    "first_sql,later_sql",
    [
        (
            "CREATE OR REPLACE TABLE QOE_V2_OUTPUT AS SELECT N FROM QOE_V2_INPUT;",
            "CREATE OR REPLACE TABLE QOE_V2_INPUT (N NUMBER);",
        ),
        (
            "CREATE OR REPLACE TABLE QOE_V2_OUTPUT (N NUMBER); "
            "INSERT INTO QOE_V2_OUTPUT SELECT N FROM QOE_V2_INPUT;",
            "CREATE OR REPLACE TABLE QOE_V2_INPUT (N NUMBER);",
        ),
        (
            "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
            "AS $$ BEGIN RETURN (SELECT COUNT(*) FROM QOE_V2_INPUT); END; $$",
            "CREATE OR REPLACE TABLE QOE_V2_INPUT (N NUMBER);",
        ),
        (
            "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS NUMBER LANGUAGE SQL "
            "AS $$ BEGIN CALL QOE_V2_HELPER(); RETURN 1; END; $$",
            "CREATE OR REPLACE PROCEDURE QOE_V2_HELPER() RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN RETURN 1; END; $$",
        ),
    ],
)
def test_scratch_dependencies_must_be_declared_before_use(tmp_path, first_sql, later_sql):
    migration_dir = tmp_path / "db" / "migrations"
    migration_dir.mkdir(parents=True)
    (migration_dir / "R__QOE_V2_10_first.sql").write_text(first_sql)
    (migration_dir / "R__QOE_V2_20_later.sql").write_text(later_sql)
    with pytest.raises(ValueError, match="created by the selected scripts before use"):
        _prepare_scripts("db/migrations/R__QOE_V2_*.sql", tmp_path, "s9")


def test_selected_scripts_use_collision_safe_create_and_track_targets(tmp_path):
    migration_dir = tmp_path / "db" / "migrations"
    migration_dir.mkdir(parents=True)
    (migration_dir / "R__QOE_V2_10_output.sql").write_text(
        "-- header\nCREATE OR REPLACE TABLE QOE_V2_OUTPUT (N NUMBER); INSERT INTO QOE_V2_OUTPUT SELECT 1;"
    )
    prepared = _prepare_scripts("db/migrations/R__QOE_V2_*.sql", tmp_path, "s9")
    executable = [statement for _, statements in prepared for statement, _, _, _ in statements]
    assert executable[0].startswith("CREATE TABLE QOE_V2_T_s9_OUTPUT")
    assert "OR REPLACE" not in executable[0]
    assert "INSERT INTO QOE_V2_T_s9_OUTPUT" in executable[1]


def test_cleanup_never_drops_an_unconfirmed_create(tmp_path):
    state_path = tmp_path / "state.json"
    state_path.write_text(
        json.dumps(
            {
                "version": 1,
                "suffix": "s9",
                "objects": [
                    {
                        "kind": "table",
                        "name": "QOE_V2_T_s9_OUTPUT",
                        "signature": "",
                        "status": "pending",
                    }
                ],
            }
        )
    )
    assert cleanup_state(state_path, "s9") == 1
    state = json.loads(state_path.read_text())
    assert state["objects"][0]["status"] == "pending"


def test_run_check_preflights_all_selected_objects_before_executing(tmp_path, monkeypatch):
    root = tmp_path / "source"
    _write_fake_migration(
        root,
        "CREATE OR REPLACE TABLE QOE_V2_INPUT (N NUMBER); "
        "CREATE OR REPLACE TABLE QOE_V2_OUTPUT (N NUMBER);",
    )
    cursor = FakeCursor(existing_tables={"QOE_V2_T_S9_OUTPUT"})
    connection = FakeConnection(cursor)
    monkeypatch.setattr("scripts.qoe_v2_sql_check._connection_from_environment", lambda: connection)
    summary_path = tmp_path / "artifacts" / "summary.json"
    state_path = tmp_path / "runner-temp" / "state.json"
    result = run_check("db/migrations/R__QOE_V2_*.sql", "s9", None, summary_path, state_path, root, "a" * 40)
    assert result == 1
    assert cursor.absence_checks == ["QOE_V2_T_S9_INPUT", "QOE_V2_T_S9_OUTPUT"]
    assert not any(statement.startswith("CREATE TABLE") for statement in cursor.operations)
    assert json.loads(state_path.read_text())["objects"] == []


@pytest.mark.parametrize(
    ("procedure_result", "expected_status", "reported_status"),
    [
        ({"status": "PASS"}, "passed", None),
        ('{"status":"PASS"}', "passed", None),
        ({"status": "FAIL", "detail": "private-result"}, "failed", "FAIL"),
        ('{"status":"FAIL","detail":"private-result"}', "failed", "FAIL"),
        ({"status": "pass"}, "failed", "invalid"),
        ({"status": "private-result", "detail": "secret"}, "failed", "invalid"),
        ({"detail": "private-result"}, "failed", "missing"),
        (None, "failed", "non-object"),
        ({"status": None}, "failed", "null"),
        ({"status": []}, "failed", "invalid"),
        ({"status": {}}, "failed", "invalid"),
        ("not an object", "failed", "non-object"),
    ],
)
def test_evidence_procedure_result_must_report_pass(
    tmp_path, monkeypatch, capsys, procedure_result, expected_status, reported_status
):
    root = tmp_path / "source"
    _write_fake_migration(root, "SELECT 1")
    _write_fixture(
        root,
        "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_VALIDATE() RETURNS VARIANT LANGUAGE SQL "
        "AS $$ BEGIN RETURN OBJECT_CONSTRUCT('status', 'PASS'); END; $$",
    )
    cursor = FakeCursor(procedure_result=procedure_result)
    monkeypatch.setattr("scripts.qoe_v2_sql_check._connection_from_environment", lambda: FakeConnection(cursor))
    summary_path = tmp_path / "summary.json"
    state_path = tmp_path / "state.json"
    result = run_check(
        "db/migrations/R__QOE_V2_*.sql",
        "s9",
        "QOE_V2_TEST_VALIDATE",
        summary_path,
        state_path,
        root,
        "a" * 40,
        "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
    )
    summary = json.loads(summary_path.read_text())
    output = capsys.readouterr().out
    assert summary["status"] == expected_status
    assert result == (0 if expected_status == "passed" else 1)
    if reported_status is not None:
        assert f"Evidence procedure status: {reported_status}" in output
        assert "private-result" not in output
    else:
        assert "Evidence procedure status:" not in output


@pytest.mark.parametrize(
    ("failed_checks", "expected_codes"),
    [
        (["MISSING_INPUT", "BAD_SOURCE"], "MISSING_INPUT, BAD_SOURCE"),
        (["VALID_CODE", "private-result", 7, "X" * 41], "VALID_CODE, INVALID_CODE, INVALID_CODE, INVALID_CODE"),
        ("do not print", "INVALID_CODE"),
        (["SYNTHETIC_PRIVATE_IDENTIFIER"], "INVALID_CODE"),
        (["COMMENT_ONLY_CODE"], "INVALID_CODE"),
        (["LEAK"], "INVALID_CODE"),
        (["BACKSLASH_LEAK"], "INVALID_CODE"),
        ([f"CODE_{index}" for index in range(25)], ", ".join(f"CODE_{index}" for index in range(20))),
    ],
)
def test_evidence_failed_check_codes_are_safely_reported(
    tmp_path, monkeypatch, capsys, failed_checks, expected_codes
):
    root = tmp_path / "source"
    _write_fake_migration(root, "SELECT 1")
    _write_fixture(
        root,
        "-- 'COMMENT_ONLY_CODE'\n"
        "SELECT 'MISSING_INPUT', 'BAD_SOURCE', 'VALID_CODE', "
        "'CODE_0', 'CODE_1', 'CODE_2', 'CODE_3', 'CODE_4', 'CODE_5', 'CODE_6', 'CODE_7', 'CODE_8', 'CODE_9', "
        "'CODE_10', 'CODE_11', 'CODE_12', 'CODE_13', 'CODE_14', 'CODE_15', 'CODE_16', 'CODE_17', 'CODE_18', 'CODE_19'; "
        "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_VALIDATE() RETURNS VARIANT LANGUAGE SQL "
        "AS $$ BEGIN RETURN OBJECT_CONSTRUCT('status', 'FAIL', 'diagnostics', ARRAY_CONSTRUCT("
        "'MISSING_INPUT', 'BAD_SOURCE', 'VALID_CODE', "
        "'CODE_0', 'CODE_1', 'CODE_2', 'CODE_3', 'CODE_4', 'CODE_5', 'CODE_6', 'CODE_7', 'CODE_8', 'CODE_9', "
        "'CODE_10', 'CODE_11', 'CODE_12', 'CODE_13', 'CODE_14', 'CODE_15', 'CODE_16', 'CODE_17', 'CODE_18', 'CODE_19'"
        "); "
        "END; $$",
    )
    cursor = FakeCursor(procedure_result={"status": "FAIL", "failed_checks": failed_checks})
    monkeypatch.setattr("scripts.qoe_v2_sql_check._connection_from_environment", lambda: FakeConnection(cursor))
    result = run_check(
        "db/migrations/R__QOE_V2_*.sql",
        "s9",
        "QOE_V2_TEST_VALIDATE",
        tmp_path / "summary.json",
        tmp_path / "state.json",
        root,
        "a" * 40,
        "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
    )
    output = capsys.readouterr().out
    assert result == 1
    assert "Evidence procedure status: FAIL" in output
    assert f"Failed check codes: {expected_codes}" in output.splitlines()
    assert "private-result" not in output
    assert "do not print" not in output


def test_fixture_diagnostic_codes_ignore_nonliteral_quote_regions(tmp_path):
    fixture = tmp_path / "F__QOE_V2_10_CODES.sql"
    fixture.write_text(
        "'SAFE_CODE'; "
        "SELECT 1 AS \"x 'LEAK' y\"; "
        "SELECT $$'DOLLAR_LEAK'$$; "
        "SELECT 'a\\' 'BACKSLASH_LEAK', ' z'; "
        "-- 'COMMENT_CODE'\nSELECT 1;"
    )
    codes = _fixture_diagnostic_codes([fixture])
    assert "SAFE_CODE" in codes
    assert not {"LEAK", "DOLLAR_LEAK", "BACKSLASH_LEAK", "COMMENT_CODE"}.intersection(codes)


def test_run_check_uses_fake_connector_records_confirmed_objects_and_redacts_summary(tmp_path, monkeypatch):
    root = tmp_path / "source"
    _write_fake_migration(
        root,
        "-- header\n"
        "CREATE OR REPLACE TABLE QOE_V2_STATE (N NUMBER); "
        "INSERT INTO QOE_V2_STATE SELECT 1; "
        "CREATE OR REPLACE PROCEDURE QOE_V2_RUN() RETURNS VARCHAR LANGUAGE SQL "
        "AS $$ BEGIN INSERT INTO QOE_V2_STATE SELECT 2; RETURN 'SUCCEEDED'; END; $$;",
    )
    cursor = FakeCursor()
    connection = FakeConnection(cursor, fail_close=True)
    monkeypatch.setattr("scripts.qoe_v2_sql_check._connection_from_environment", lambda: connection)
    summary_path = tmp_path / "artifacts" / "qoe-v2-sql-summary.json"
    state_path = tmp_path / "runner-temp" / "state.json"
    source_sha = "a" * 40
    assert (
        run_check("db/migrations/R__QOE_V2_*.sql", "s9", "QOE_V2_RUN", summary_path, state_path, root, source_sha) == 0
    )
    summary = json.loads(summary_path.read_text())
    state = json.loads(state_path.read_text())
    assert summary["fixtures"] == []
    assert qoe_live_run._valid_qoe_v2_sql_summary(summary)
    assert summary["status"] == "passed"
    assert summary["source_sha"] == source_sha
    assert summary["table_row_counts"] == [{"table": "QOE_V2_T_s9_STATE", "row_count": 3}]
    assert cursor.absence_checks == ["QOE_V2_T_S9_STATE", "QOE_V2_T_S9_RUN"]
    assert summary["procedure_return_value"] == {"redacted": True, "value_type": "dict"}
    assert summary["close_error"] is True
    assert "private-data" not in summary_path.read_text()
    assert {item["status"] for item in state["objects"]} == {"created"}
    assert any(sql.startswith("CREATE TABLE QOE_V2_T_s9_STATE") for sql in cursor.operations)
    assert any(sql.startswith("CREATE PROCEDURE QOE_V2_T_s9_RUN") for sql in cursor.operations)
    assert all(timeout == 900 for timeout in cursor.timeouts)
    assert cursor.closed is True
    assert connection.closed is True


def test_run_check_partial_failure_cleans_confirmed_objects_only(tmp_path, monkeypatch, capsys):
    root = tmp_path / "source"
    _write_fake_migration(
        root,
        "CREATE OR REPLACE TABLE QOE_V2_STATE (N NUMBER); INSERT INTO QOE_V2_STATE SELECT 1;",
    )
    create_cursor = FakeCursor("INSERT INTO")
    create_connection = FakeConnection(create_cursor)
    cleanup_cursor = FakeCursor()
    cleanup_connection = FakeConnection(cleanup_cursor)
    connections = iter([create_connection, cleanup_connection])
    monkeypatch.setattr("scripts.qoe_v2_sql_check._connection_from_environment", lambda: next(connections))
    summary_path = tmp_path / "artifacts" / "qoe-v2-sql-summary.json"
    state_path = tmp_path / "runner-temp" / "state.json"
    assert run_check("db/migrations/R__QOE_V2_*.sql", "s9", None, summary_path, state_path, root, "b" * 40) == 1
    summary = json.loads(summary_path.read_text())
    assert summary["status"] == "failed"
    assert summary["error_class"] == "RuntimeError"
    assert all(
        summary[key] is None
        for key in ("error_errno", "error_sqlstate", "failed_statement_index", "failed_statement_kind")
    )
    assert "Snowflake error metadata" not in capsys.readouterr().out
    assert "private-data" not in summary_path.read_text()
    assert json.loads(state_path.read_text())["objects"][0]["status"] == "created"
    assert cleanup_state(state_path, "s9") == 0
    assert cleanup_cursor.operations[-1] == "DROP TABLE IF EXISTS HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_T_s9_STATE"
    assert json.loads(state_path.read_text())["objects"][0]["status"] == "dropped"


def test_run_check_reports_safe_snowflake_error_metadata(tmp_path, monkeypatch, capsys):
    root = tmp_path / "source"
    _write_fake_migration(root, "CREATE OR REPLACE TABLE QOE_V2_STATE (N NUMBER);")
    fixture_dir = root / "db" / "tests" / "qoe_v2" / "fixtures"
    fixture_dir.mkdir(parents=True)
    (fixture_dir / "F__QOE_V2_10_seed.sql").write_text("INSERT INTO QOE_V2_STATE SELECT 1;")

    class FakeSnowflakeProgrammingError(Exception):
        __module__ = "snowflake.connector.errors"

        def __init__(self):
            self.errno = 1003
            self.sqlstate = "42000"
            super().__init__("secret connection details must not be printed")

    cursor = FakeCursor("INSERT INTO", failure_exception=FakeSnowflakeProgrammingError())
    connection = FakeConnection(cursor)
    monkeypatch.setattr("scripts.qoe_v2_sql_check._connection_from_environment", lambda: connection)
    summary_path = tmp_path / "artifacts" / "qoe-v2-sql-summary.json"
    state_path = tmp_path / "runner-temp" / "state.json"
    assert run_check(
        "db/migrations/R__QOE_V2_*.sql",
        "s9",
        None,
        summary_path,
        state_path,
        root,
        "d" * 40,
        "db/tests/qoe_v2/fixtures/F__QOE_V2_10_seed.sql",
    ) == 1
    summary = json.loads(summary_path.read_text())
    output = capsys.readouterr().out
    assert summary["error_errno"] == 1003
    assert summary["error_sqlstate"] == "42000"
    assert summary["failed_statement_index"] == 2
    assert summary["failed_statement_kind"] == "INSERT"
    assert "errno=1003" in output and "SQLSTATE=42000" in output
    assert "statement_index=2" in output and "statement_kind=INSERT" in output
    assert "secret connection details" not in output
    assert "secret connection details" not in summary_path.read_text()
    assert qoe_live_run._valid_qoe_v2_sql_summary(summary)
    assert all(
        qoe_live_run._valid_qoe_v2_sql_summary({**summary, "failed_statement_kind": kind})
        for kind in qoe_live_run.QOE_V2_STATEMENT_KINDS
    )


def test_run_check_create_failure_reports_statement_metadata(tmp_path, monkeypatch):
    root = tmp_path / "source"
    _write_fake_migration(root, "CREATE OR REPLACE TABLE QOE_V2_STATE (N NUMBER);")

    class FakeSnowflakeProgrammingError(Exception):
        __module__ = "snowflake.connector.errors"

        def __init__(self):
            self.errno = 1003
            self.sqlstate = "42000"
            super().__init__("private Snowflake message")

    cursor = FakeCursor("CREATE TABLE", failure_exception=FakeSnowflakeProgrammingError())
    connection = FakeConnection(cursor)
    monkeypatch.setattr("scripts.qoe_v2_sql_check._connection_from_environment", lambda: connection)
    summary_path = tmp_path / "artifacts" / "qoe-v2-sql-summary.json"
    state_path = tmp_path / "runner-temp" / "state.json"
    assert run_check("db/migrations/R__QOE_V2_*.sql", "s9", None, summary_path, state_path, root, "e" * 40) == 1
    summary = json.loads(summary_path.read_text())
    assert summary["failed_statement_index"] == 1
    assert summary["failed_statement_kind"] == "CREATE TABLE"
    assert summary["error_errno"] == 1003
    assert summary["error_sqlstate"] == "42000"
    assert qoe_live_run._valid_qoe_v2_sql_summary(summary)


def test_run_check_pending_collision_is_never_dropped(tmp_path, monkeypatch):
    root = tmp_path / "source"
    _write_fake_migration(root, "CREATE OR REPLACE TABLE QOE_V2_STATE (N NUMBER);")
    cursor = FakeCursor("CREATE TABLE")
    connection = FakeConnection(cursor)
    monkeypatch.setattr("scripts.qoe_v2_sql_check._connection_from_environment", lambda: connection)
    summary_path = tmp_path / "artifacts" / "qoe-v2-sql-summary.json"
    state_path = tmp_path / "runner-temp" / "state.json"
    assert run_check("db/migrations/R__QOE_V2_*.sql", "s9", None, summary_path, state_path, root, "c" * 40) == 1
    assert cleanup_state(state_path, "s9") == 1
    assert not any(statement.startswith("DROP ") for statement in cursor.operations)
    assert json.loads(state_path.read_text())["objects"][0]["status"] == "pending"


def test_summary_safety_retains_status_returns_but_redacts_freeform_values():
    assert _safe_procedure_return("SUCCEEDED") == "SUCCEEDED"
    assert _safe_procedure_return("raw identifier") == {"redacted": True, "value_type": "str"}
    assert _safe_procedure_return(42) == {"redacted": True, "value_type": "int"}
    assert _safe_procedure_return(123456789) == {"redacted": True, "value_type": "int"}


def test_source_sha_must_be_a_full_commit_hash():
    assert validate_source_sha("a" * 40) == "a" * 40
    with pytest.raises(ValueError):
        validate_source_sha("main")



def _write_fixture(root: Path, sql: str, name="F__QOE_V2_test.sql") -> Path:
    fixture_dir = root / "db" / "tests" / "qoe_v2" / "fixtures"
    fixture_dir.mkdir(parents=True, exist_ok=True)
    fixture = fixture_dir / name
    fixture.write_text(sql)
    return fixture


def test_fixture_selection_is_optional_confined_and_name_checked(tmp_path):
    fixture = _write_fixture(tmp_path, "SELECT 1")
    assert select_fixture_scripts("", tmp_path) == []
    selected = select_fixture_scripts("db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql", tmp_path)
    assert selected == [fixture]
    with pytest.raises(ValueError, match="no QoE v2 fixtures"):
        select_fixture_scripts("db/tests/qoe_v2/fixtures/F__QOE_V2_missing.sql", tmp_path)
    for pattern in (
        "../**/F__QOE_V2_*.sql",
        "db/tests/F__QOE_V2_*.sql",
        "db/tests/qoe_v2/fixtures/other.sql",
    ):
        with pytest.raises(ValueError):
            select_fixture_scripts(pattern, tmp_path)


def test_fixture_objects_are_limited_to_fx_and_test_names_and_execute_after_migrations(tmp_path):
    _write_fake_migration(tmp_path, "CREATE TABLE IF NOT EXISTS QOE_V2_MIGRATION (N NUMBER);")
    _write_fixture(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_FX_DATA (N NUMBER); INSERT INTO QOE_V2_FX_DATA SELECT 1;",
    )
    prepared = _prepare_scripts(
        "db/migrations/R__QOE_V2_*.sql",
        tmp_path,
        "s9",
        "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
    )
    statements = [statement for _, sql_statements in prepared for statement, _, _, _ in sql_statements]
    assert statements == [
        "CREATE TABLE QOE_V2_T_s9_MIGRATION (N NUMBER)",
        "CREATE TABLE QOE_V2_T_s9_FX_DATA (N NUMBER)",
        "INSERT INTO QOE_V2_T_s9_FX_DATA SELECT 1",
    ]


def test_fixture_inserts_cannot_write_track1_or_uncreated_objects(tmp_path):
    _write_fake_migration(tmp_path, "SELECT 1")
    for statement in (
        "INSERT INTO QOE_FEAT_WIRELESS_SITE_5M SELECT 1",
        "INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_WIRELESS_SITE_5M SELECT 1",
        "INSERT INTO QOE_V2_OLD_TABLE SELECT 1",
    ):
        _write_fixture(tmp_path, statement)
        with pytest.raises(ValueError):
            _prepare_scripts(
                "db/migrations/R__QOE_V2_*.sql",
                tmp_path,
                "s9",
                "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
            )
        (tmp_path / "db" / "tests" / "qoe_v2" / "fixtures" / "F__QOE_V2_test.sql").unlink()


def test_fixture_ddl_rejects_names_outside_fx_and_test_prefixes(tmp_path):
    _write_fake_migration(tmp_path, "SELECT 1")
    _write_fixture(tmp_path, "CREATE TABLE IF NOT EXISTS QOE_V2_OTHER (N NUMBER)")
    with pytest.raises(ValueError, match="fixture objects must use QOE_V2_FX_ or QOE_V2_TEST_ names"):
        _prepare_scripts(
            "db/migrations/R__QOE_V2_*.sql",
            tmp_path,
            "s9",
            "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
        )


def test_evidence_procedure_can_be_supplied_by_fixture(tmp_path):
    _write_fake_migration(tmp_path, "SELECT 1")
    _write_fixture(
        tmp_path,
        "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_VALIDATE() RETURNS VARCHAR LANGUAGE SQL "
        "AS $$ BEGIN RETURN 'SUCCEEDED'; END; $$",
    )
    validate_inputs(
        "db/migrations/R__QOE_V2_*.sql",
        "s9",
        "QOE_V2_TEST_VALIDATE",
        tmp_path,
        "a" * 40,
        "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
    )


def test_run_check_executes_fixtures_after_repeatable_scripts_and_calls_test_procedure(tmp_path, monkeypatch):
    root = tmp_path / "source"
    _write_fake_migration(root, "CREATE TABLE IF NOT EXISTS QOE_V2_OUTPUT (N NUMBER)")
    _write_fixture(
        root,
        "CREATE TABLE IF NOT EXISTS QOE_V2_FX_ROWS (N NUMBER); "
        "INSERT INTO QOE_V2_FX_ROWS SELECT 1; "
        "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_VERIFY() RETURNS VARCHAR LANGUAGE SQL "
        "AS $$ BEGIN RETURN 'SUCCEEDED'; END; $$",
    )
    cursor = FakeCursor()
    connection = FakeConnection(cursor)
    monkeypatch.setattr("scripts.qoe_v2_sql_check._connection_from_environment", lambda: connection)
    summary_path = tmp_path / "summary.json"
    state_path = tmp_path / "state.json"
    assert run_check(
        "db/migrations/R__QOE_V2_*.sql",
        "s9",
        "QOE_V2_TEST_VERIFY",
        summary_path,
        state_path,
        root,
        "a" * 40,
        "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
    ) == 0
    summary = json.loads(summary_path.read_text())
    assert summary["fixtures"] == ["F__QOE_V2_test.sql"]
    assert qoe_live_run._valid_qoe_v2_sql_summary(summary)
    operations = cursor.operations
    migration_create = operations.index("CREATE TABLE QOE_V2_T_s9_OUTPUT (N NUMBER)")
    fixture_create = operations.index("CREATE TABLE QOE_V2_T_s9_FX_ROWS (N NUMBER)")
    fixture_insert = operations.index("INSERT INTO QOE_V2_T_s9_FX_ROWS SELECT 1")
    test_statement = next(
        statement for statement in operations if statement.startswith("CREATE PROCEDURE QOE_V2_T_s9_TEST_VERIFY")
    )
    test_create = operations.index(test_statement)
    test_call = operations.index("CALL HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_T_s9_TEST_VERIFY()")
    assert migration_create < fixture_create < fixture_insert < test_create < test_call
    assert {item["name"] for item in json.loads(state_path.read_text())["objects"]} == {
        "QOE_V2_T_s9_OUTPUT",
        "QOE_V2_T_s9_FX_ROWS",
        "QOE_V2_T_s9_TEST_VERIFY",
    }


def test_statement_after_comma_join_can_have_a_comma_select_list():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_LIST() RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN "
        "LET V_COUNT NUMBER := (SELECT A.N FROM QOE_V2_A A JOIN QOE_V2_B B ON A.N = B.N); "
        "LET V_PAIRS RESULTSET := (SELECT A.N, B.N FROM QOE_V2_C A JOIN QOE_V2_D B ON A.N = B.N); "
        "RETURN V_COUNT; END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_LIST", ""
    )


def test_actual_comma_join_remains_rejected():
    statement = "SELECT A.N FROM QOE_V2_A A, QOE_V2_B B"
    with pytest.raises(ValueError, match="comma joins are not allowed"):
        parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")


@pytest.mark.parametrize(
    "condition",
    [
        "ON 1=1",
        "ON CASE WHEN 1=1 THEN TRUE ELSE FALSE END",
    ],
)
def test_comma_after_join_condition_is_rejected(condition):
    statement = (
        f"SELECT * FROM QOE_FEATURE_5M A JOIN QOE_FEATURE_5M B {condition}, "
        "OTHER_DB.OTHER_SCHEMA.SECRET_TABLE C"
    )
    with pytest.raises(ValueError, match="comma joins are not allowed"):
        _source_references(statement, "s9")


@pytest.mark.parametrize("set_operator", ["UNION", "UNION ALL", "INTERSECT", "EXCEPT", "MINUS"])
def test_comma_source_scan_stops_at_set_operators(set_operator):
    statement = (
        "SELECT 1, 2 FROM QOE_V2_T_s9_INPUT "
        f"{set_operator} SELECT 3, 4 FROM QOE_V2_T_s9_INPUT"
    )
    assert _source_references(statement, "s9") == {"QOE_V2_T_s9_INPUT"}


def test_case_expression_cannot_hide_a_comma_source_in_a_parenthesized_query():
    statement = (
        "SELECT * FROM (SELECT CASE WHEN 1=1 THEN 1 ELSE 0 END AS N) A, "
        "OTHER_DB.OTHER_SCHEMA.SECRET_TABLE B"
    )
    with pytest.raises(ValueError, match="comma joins are not allowed"):
        _source_references(statement, "s9")


def test_comma_scan_stops_at_semicolons_without_confusing_case_end():
    procedure = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_LIST() RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN "
        "LET joined := (SELECT A.TICK_END_UTC FROM QOE_FEATURE_5M A JOIN QOE_FEATURE_5M B "
        "ON A.TICK_END_UTC = B.TICK_END_UTC); "
        "LET x := (WITH C AS (SELECT 1 AS a, 2 AS b) SELECT a, b FROM C); "
        "RETURN 0; END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(procedure, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_LIST", ""
    )


def test_min_physical_table_binding_lookup_can_drive_identifier_source():
    procedure = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_READ(P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN LET V_TABLE VARCHAR := (SELECT MIN(PHYSICAL_TABLE) FROM QOE_V2_INPUT_BINDING "
        "WHERE BINDING_SET = :P_BINDING_SET AND LOGICAL_INPUT = 'FEATURE'); "
        "RETURN (SELECT COUNT(*) FROM IDENTIFIER(:V_TABLE)); END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(procedure, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_READ", "VARCHAR"
    )


def test_declared_local_assignment_can_trust_only_validated_input_binding_lookup():
    procedure = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_READ(P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL "
        "AS $$ DECLARE V_TABLE VARCHAR; BEGIN "
        "V_TABLE := (SELECT B.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEAT_SDWAN_PATH_5M'); "
        "RETURN (SELECT COUNT(*) FROM IDENTIFIER(:V_TABLE)); END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(procedure, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_READ", "VARCHAR"
    )


@pytest.mark.parametrize(
    "lookup",
    [
        "'OTHER_DB.SECRET_TABLE'",
        "(SELECT PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING "
        "WHERE LOGICAL_INPUT = 'FEAT_SDWAN_PATH_5M')",
        "(SELECT B.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEATURE') "
        "UNION ALL SELECT 'OTHER_DB.SECRET_TABLE'",
        "(SELECT S.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "JOIN QOE_V2_SOURCE S ON B.LOGICAL_INPUT = S.PHYSICAL_TABLE "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEATURE')",
        "(SELECT B.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEATURE' "
        "UNION ALL SELECT 'OTHER_DB.SECRET_TABLE')",
        "(SELECT B.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEATURE') || '_PRIVATE'",
    ],
)
def test_declared_local_assignment_rejects_untrusted_input_binding_lookup(lookup):
    procedure = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_UNTRUSTED(P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL "
        "AS $$ DECLARE V_TABLE VARCHAR DEFAULT NULL; BEGIN V_TABLE := "
        + lookup
        + "; RETURN (SELECT COUNT(*) FROM IDENTIFIER(:V_TABLE)); END; $$"
    )
    with pytest.raises(ValueError, match="QOE_V2_INPUT_BINDING"):
        parse_and_guard_statement(rewrite_qoe_v2_names(procedure, "s9"), "s9")


@pytest.mark.parametrize("initialization", [
    "DEFAULT 'OTHER_SCHEMA.SECRET_TABLE'",
    "DEFAULT NULL",
])
def test_declare_default_initializers_are_included_in_binding_trust_history(initialization):
    procedure = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_UNTRUSTED(P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL "
        "AS $$ DECLARE V_TABLE VARCHAR " + initialization + "; BEGIN "
        "IF (1 = 0) THEN V_TABLE := (SELECT B.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEATURE'); END IF; "
        "RETURN (SELECT COUNT(*) FROM IDENTIFIER(:V_TABLE)); END; $$"
    )
    with pytest.raises(ValueError, match="QOE_V2_INPUT_BINDING"):
        parse_and_guard_statement(rewrite_qoe_v2_names(procedure, "s9"), "s9")


def test_typed_declare_assignment_initializer_is_untrusted_even_after_valid_lookup():
    procedure = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_UNTRUSTED(P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL "
        "AS $$ DECLARE V_TABLE VARCHAR := 'OTHER_SCHEMA.SECRET_TABLE'; BEGIN "
        "V_TABLE := (SELECT B.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEATURE'); "
        "RETURN (SELECT COUNT(*) FROM IDENTIFIER(:V_TABLE)); END; $$"
    )
    assert _input_binding_variable_assignments(
        rewrite_qoe_v2_names(procedure, "s9"), "s9", {"P_BINDING_SET"}
    )["V_TABLE"] == [False, True]
    with pytest.raises(ValueError, match="QOE_V2_INPUT_BINDING"):
        parse_and_guard_statement(rewrite_qoe_v2_names(procedure, "s9"), "s9")


def test_declare_default_can_trust_only_validated_binding_lookup():
    procedure = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_READ(P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL "
        "AS $$ DECLARE V_TABLE VARCHAR DEFAULT (SELECT B.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEATURE'); BEGIN "
        "RETURN 0; END; $$"
    )
    assert _input_binding_variable_assignments(
        rewrite_qoe_v2_names(procedure, "s9"), "s9", {"P_BINDING_SET"}
    )["V_TABLE"] == [True]


def test_identifier_read_before_later_validated_lookup_is_rejected():
    procedure = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_UNTRUSTED(P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL "
        "AS $$ DECLARE V_TABLE VARCHAR DEFAULT 'OTHER_SCHEMA.SECRET_TABLE'; BEGIN "
        "LET V_COUNT := (SELECT COUNT(*) FROM IDENTIFIER(:V_TABLE)); "
        "V_TABLE := (SELECT B.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEATURE'); "
        "RETURN V_COUNT; END; $$"
    )
    with pytest.raises(ValueError, match="QOE_V2_INPUT_BINDING"):
        parse_and_guard_statement(rewrite_qoe_v2_names(procedure, "s9"), "s9")


def test_declared_local_assignment_cannot_shadow_a_procedure_parameter():
    procedure = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_SHADOW(V_TABLE VARCHAR, P_BINDING_SET VARCHAR) "
        "RETURNS NUMBER LANGUAGE SQL AS $$ DECLARE V_TABLE VARCHAR DEFAULT NULL; BEGIN "
        "V_TABLE := (SELECT B.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEATURE'); "
        "RETURN (SELECT COUNT(*) FROM IDENTIFIER(:V_TABLE)); END; $$"
    )
    with pytest.raises(ValueError, match="shadow"):
        parse_and_guard_statement(rewrite_qoe_v2_names(procedure, "s9"), "s9")


def test_identifier_bind_variables_are_read_only_select_sources():
    procedure = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_READ(P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN LET V_TABLE VARCHAR := (SELECT MAX_BY(PHYSICAL_TABLE, EFFECTIVE_FROM_UTC) "
        "FROM QOE_V2_INPUT_BINDING WHERE BINDING_SET = :P_BINDING_SET "
        "AND LOGICAL_INPUT = 'FEAT_SDWAN_PATH_5M'); "
        "RETURN (SELECT COUNT(*) FROM QOE_FEATURE_5M F "
        "JOIN IDENTIFIER(:V_TABLE) D ON F.TICK_END_UTC = D.TICK_END_UTC); END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(procedure, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_READ", "VARCHAR"
    )



def test_let_variable_reassignment_can_trust_validated_input_binding_lookup():
    procedure = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_READ(P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN LET V_TABLE VARCHAR := (SELECT B.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEAT_SDWAN_PATH_5M'); "
        "V_TABLE := (SELECT B.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEAT_SDWAN_PATH_5M'); "
        "RETURN (SELECT COUNT(*) FROM IDENTIFIER(:V_TABLE)); END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(procedure, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_READ", "VARCHAR"
    )


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT * FROM IDENTIFIER(:physical_table)",
        "SELECT IDENTIFIER(:physical_table)",
        "SELECT * FROM IDENTIFIER('QOE_FEAT_SDWAN_PATH_5M')",
        "SELECT * FROM IDENTIFIER(:physical_table) JOIN QOE_FEAT_SDWAN_PATH_5M ON 1=1 USING IDENTIFIER(:other)",
        "INSERT INTO IDENTIFIER(:physical_table) SELECT 1",
        "CREATE TABLE IDENTIFIER(:physical_table) (N NUMBER)",
        "CALL IDENTIFIER(:procedure_name)()",
    ],
)
def test_identifier_bind_variables_are_rejected_outside_select_sources(statement):
    with pytest.raises(ValueError):
        parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")


def test_input_binding_literals_allow_track1_and_rewrite_owned_scratch_sources(tmp_path):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING "
        "(BINDING_SET VARCHAR, LOGICAL_INPUT VARCHAR, PHYSICAL_TABLE VARCHAR, ROW_HASH VARCHAR); "
        "CREATE TABLE IF NOT EXISTS QOE_V2_RUN_SOURCE (N NUMBER);",
    )
    _write_fixture(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_FX_ROWS (N NUMBER); "
        "-- input binding values are verified before scratch execution\n"
        "INSERT INTO QOE_V2_INPUT_BINDING (BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH) VALUES "
        "('fixture', 'FEAT_PATH', 'QOE_V2_FX_ROWS', 'h1'), "
        "('fixture', 'RUN_SOURCE', 'QOE_V2_RUN_SOURCE', 'h2'), "
        "('prod', 'FEAT_PATH', 'HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_PATH_5M', 'h3');",
    )
    prepared = _prepare_scripts(
        "db/migrations/R__QOE_V2_*.sql",
        tmp_path,
        "s9",
        "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
    )
    fixture_statements = [
        statement
        for path, statements in prepared
        if path.parent.name == "fixtures"
        for statement, _, _, _ in statements
    ]
    assert "'QOE_V2_T_S9_FX_ROWS'" in fixture_statements[-1]
    assert "'QOE_V2_T_S9_RUN_SOURCE'" in fixture_statements[-1]
    assert "'HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_PATH_5M'" in fixture_statements[-1]


@pytest.mark.parametrize(
    "physical_table",
    [
        "OTHER_DB.SECRET_TABLE",
        "QOE_FEAT_UNLISTED_5M",
        "QOE_V2_FX_NOT_CREATED",
    ],
)
def test_input_binding_rejects_unapproved_or_uncreated_physical_tables(tmp_path, physical_table):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING "
        "(BINDING_SET VARCHAR, LOGICAL_INPUT VARCHAR, PHYSICAL_TABLE VARCHAR, ROW_HASH VARCHAR);",
    )
    _write_fixture(
        tmp_path,
        "INSERT INTO QOE_V2_INPUT_BINDING (BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH) "
        f"VALUES ('fixture', 'FEAT_PATH', '{physical_table}', 'h1');",
    )
    with pytest.raises(ValueError, match="PHYSICAL_TABLE"):
        _prepare_scripts(
            "db/migrations/R__QOE_V2_*.sql",
            tmp_path,
            "s9",
            "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
        )


def test_input_binding_requires_explicit_physical_table_column_and_literal_values(tmp_path):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING "
        "(BINDING_SET VARCHAR, LOGICAL_INPUT VARCHAR, PHYSICAL_TABLE VARCHAR, ROW_HASH VARCHAR);",
    )
    for statement in (
        "INSERT INTO QOE_V2_INPUT_BINDING VALUES ('fixture', 'FEAT_PATH', 'QOE_FEAT_SDWAN_PATH_5M', 'h1')",
        "INSERT INTO QOE_V2_INPUT_BINDING (BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH) "
        "SELECT 'fixture', 'FEAT_PATH', QOE_FEAT_SDWAN_PATH_5M, 'h1'",
    ):
        _write_fixture(tmp_path, statement)
        with pytest.raises(ValueError, match="QOE_V2_INPUT_BINDING"):
            _prepare_scripts(
                "db/migrations/R__QOE_V2_*.sql",
                tmp_path,
                "s9",
                "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
            )
        (tmp_path / "db" / "tests" / "qoe_v2" / "fixtures" / "F__QOE_V2_test.sql").unlink()



def test_input_binding_is_seeded_with_inserts_only(tmp_path):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING "
        "(BINDING_SET VARCHAR, LOGICAL_INPUT VARCHAR, PHYSICAL_TABLE VARCHAR, ROW_HASH VARCHAR);",
    )
    for statement in (
        "DELETE FROM QOE_V2_INPUT_BINDING",
        "MERGE INTO QOE_V2_INPUT_BINDING USING QOE_V2_INPUT_BINDING ON 1=0 "
        "WHEN NOT MATCHED THEN INSERT (BINDING_SET) VALUES ('fixture')",
    ):
        _write_fixture(tmp_path, statement)
        with pytest.raises(ValueError, match="only receive validated literal INSERT rows"):
            _prepare_scripts(
                "db/migrations/R__QOE_V2_*.sql",
                tmp_path,
                "s9",
                "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
            )
        (tmp_path / "db" / "tests" / "qoe_v2" / "fixtures" / "F__QOE_V2_test.sql").unlink()


def test_procedures_cannot_mutate_input_binding():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_SEED() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN INSERT INTO QOE_V2_INPUT_BINDING (PHYSICAL_TABLE) VALUES ('QOE_FEAT_SDWAN_PATH_5M'); "
        "RETURN 1; END; $$"
    )
    with pytest.raises(ValueError, match="only receive validated literal INSERT rows"):
        parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")



def test_input_binding_select_from_values_validates_and_rewrites_physical_tables(tmp_path):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING "
        "(BINDING_SET VARCHAR, LOGICAL_INPUT VARCHAR, PHYSICAL_TABLE VARCHAR, ROW_HASH VARCHAR); "
        "CREATE TABLE IF NOT EXISTS QOE_V2_RUN_SOURCE (N NUMBER);",
    )
    _write_fixture(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_FX_ROWS (N NUMBER); "
        "INSERT INTO QOE_V2_INPUT_BINDING (BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH) "
        "SELECT source.BINDING_SET, source.LOGICAL_INPUT, source.PHYSICAL_TABLE, source.ROW_HASH "
        "FROM VALUES ('fixture', 'FEAT_PATH', 'QOE_V2_FX_ROWS', 'h1'), "
        "('prod', 'RUN_SOURCE', 'QOE_V2_RUN_SOURCE', 'h2') "
        "AS source(BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH) "
        "WHERE NOT EXISTS (SELECT 1 FROM QOE_V2_INPUT_BINDING target "
        "WHERE target.BINDING_SET = source.BINDING_SET);",
    )
    prepared = _prepare_scripts(
        "db/migrations/R__QOE_V2_*.sql",
        tmp_path,
        "s9",
        "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
    )
    fixture_statements = [
        statement
        for path, statements in prepared
        if path.parent.name == "fixtures"
        for statement, _, _, _ in statements
    ]
    assert "'QOE_V2_T_S9_FX_ROWS'" in fixture_statements[-1]
    assert "'QOE_V2_T_S9_RUN_SOURCE'" in fixture_statements[-1]
    assert "AS source(BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH)" in fixture_statements[-1]
    assert "WHERE NOT EXISTS" in fixture_statements[-1]


def test_input_binding_from_values_rejects_nonallowlisted_physical_table(tmp_path):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING "
        "(BINDING_SET VARCHAR, LOGICAL_INPUT VARCHAR, PHYSICAL_TABLE VARCHAR, ROW_HASH VARCHAR);",
    )
    _write_fixture(
        tmp_path,
        "INSERT INTO QOE_V2_INPUT_BINDING (BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH) "
        "SELECT source.BINDING_SET, source.LOGICAL_INPUT, source.PHYSICAL_TABLE, source.ROW_HASH "
        "FROM VALUES ('fixture', 'FEAT_PATH', 'OTHER_DB.SECRET_TABLE', 'h1') "
        "AS source(BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH);",
    )
    with pytest.raises(ValueError, match="PHYSICAL_TABLE"):
        _prepare_scripts(
            "db/migrations/R__QOE_V2_*.sql",
            tmp_path,
            "s9",
            "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
        )



def test_merge_using_subquery_is_not_treated_as_a_scalar_function():
    statement = (
        "MERGE INTO QOE_V2_T_s9_OUTPUT AS target "
        "USING (SELECT N FROM QOE_V2_T_s9_INPUT) AS source "
        "ON target.N = source.N WHEN MATCHED THEN UPDATE SET target.N = source.N"
    )
    assert parse_and_guard_statement(statement, "s9") is None



def test_multiple_insert_column_lists_in_one_procedure_are_not_scalar_functions():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_INSERTS() RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN "
        "INSERT INTO QOE_V2_OUTPUT (N) SELECT 1; "
        "INSERT INTO QOE_V2_OTHER_OUTPUT (N) SELECT 2; "
        "RETURN 1; END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_INSERTS", ""
    )



@pytest.mark.parametrize(
    "statement",
    [
        "CREATE OR REPLACE TABLE IF NOT EXISTS QOE_V2_T_s9_RESULT (N NUMBER)",
        "CREATE PROCEDURE QOE_V2_T_s9_RUN() RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN RETURN 1; END; $$",
        "CREATE OR REPLACE PROCEDURE IF NOT EXISTS QOE_V2_T_s9_RUN() RETURNS NUMBER "
        "LANGUAGE SQL AS $$ BEGIN RETURN 1; END; $$",
    ],
)
def test_invalid_create_modifier_combinations_are_rejected(statement):
    with pytest.raises(ValueError):
        parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9")


def test_scratch_normalization_does_not_accept_mixed_table_modifiers(tmp_path):
    statement = "CREATE OR REPLACE TABLE IF NOT EXISTS QOE_V2_RESULT (N NUMBER)"
    _write_fake_migration(tmp_path, statement)
    with pytest.raises(ValueError):
        _prepare_scripts("db/migrations/R__QOE_V2_*.sql", tmp_path, "s9")



def test_exception_other_handler_can_return_safe_error_metadata():
    statement = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_SAFE_ERROR() RETURNS VARIANT LANGUAGE SQL "
        "AS $$ BEGIN RETURN OBJECT_CONSTRUCT('status', 'OK'); "
        "EXCEPTION WHEN OTHER THEN RETURN OBJECT_CONSTRUCT('status', 'FAILED', "
        "'sqlstate', SQLSTATE, 'sqlcode', SQLCODE, 'reason', LEFT(SQLERRM, 500)); END; $$"
    )
    assert parse_and_guard_statement(rewrite_qoe_v2_names(statement, "s9"), "s9") == SqlObject(
        "procedure", "QOE_V2_T_s9_SAFE_ERROR", ""
    )


def test_exception_handler_rejects_non_other_conditions_and_forbidden_commands():
    invalid_condition = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_BAD_HANDLER() RETURNS VARIANT LANGUAGE SQL "
        "AS $$ BEGIN RETURN 1; EXCEPTION WHEN UNKNOWN_CONDITION THEN RETURN 0; END; $$"
    )
    with pytest.raises(ValueError):
        parse_and_guard_statement(rewrite_qoe_v2_names(invalid_condition, "s9"), "s9")
    forbidden_command = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_BAD_COMMAND() RETURNS VARIANT LANGUAGE SQL "
        "AS $$ BEGIN RETURN 1; EXCEPTION WHEN OTHER THEN DROP TABLE QOE_V2_SECRET; END; $$"
    )
    with pytest.raises(ValueError):
        parse_and_guard_statement(rewrite_qoe_v2_names(forbidden_command, "s9"), "s9")



@pytest.mark.parametrize(
    "assignment",
    [
        "LET V_TABLE VARCHAR := 'OTHER_DB.SECRET_TABLE';",
        "LET V_TABLE VARCHAR := (SELECT PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING "
        "WHERE LOGICAL_INPUT = 'FEAT_SDWAN_PATH_5M');",
        "LET V_TABLE VARCHAR := (SELECT PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING "
        "WHERE BINDING_SET = :P_BINDING_SET AND LOGICAL_INPUT = 'FEAT_SDWAN_PATH_5M' "
        "UNION ALL SELECT 'OTHER_DB.SECRET_TABLE');",
    ],
)
def test_identifier_read_rejects_unproven_physical_table_variable(assignment):
    procedure = (
        "CREATE OR REPLACE PROCEDURE QOE_V2_UNTRUSTED(P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL "
        "AS $$ BEGIN "
        + assignment
        + " RETURN (SELECT COUNT(*) FROM IDENTIFIER(:V_TABLE)); END; $$"
    )
    with pytest.raises(ValueError, match="QOE_V2_INPUT_BINDING"):
        parse_and_guard_statement(rewrite_qoe_v2_names(procedure, "s9"), "s9")



def test_input_binding_from_values_rejects_outer_union_branch(tmp_path):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING "
        "(BINDING_SET VARCHAR, LOGICAL_INPUT VARCHAR, PHYSICAL_TABLE VARCHAR, ROW_HASH VARCHAR);",
    )
    _write_fixture(
        tmp_path,
        "INSERT INTO QOE_V2_INPUT_BINDING (BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH) "
        "SELECT source.BINDING_SET, source.LOGICAL_INPUT, source.PHYSICAL_TABLE, source.ROW_HASH "
        "FROM VALUES ('fixture', 'FEAT_PATH', 'QOE_FEAT_SDWAN_PATH_5M', 'h1') "
        "AS source(BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH) "
        "WHERE 1=0 UNION ALL SELECT 'fixture', 'FEAT_PATH', 'OTHER_DB.SECRET_TABLE', 'h2';",
    )
    with pytest.raises(ValueError, match="VALUES source"):
        _prepare_scripts(
            "db/migrations/R__QOE_V2_*.sql",
            tmp_path,
            "s9",
            "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
        )


def test_input_binding_ctas_cannot_bypass_literal_table_validation(tmp_path):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING AS "
        "SELECT 'fixture' AS BINDING_SET, 'FEAT_PATH' AS LOGICAL_INPUT, "
        "'OTHER_DB.SECRET_TABLE' AS PHYSICAL_TABLE, 'h1' AS ROW_HASH;",
    )
    with pytest.raises(ValueError, match="QOE_V2_INPUT_BINDING"):
        _prepare_scripts("db/migrations/R__QOE_V2_*.sql", tmp_path, "s9")



def test_input_binding_values_source_may_omit_target_columns(tmp_path):
    statement = (
        "INSERT INTO QOE_V2_INPUT_BINDING (BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH, "
        "SOURCE_REFERENCE, EFFECTIVE_FROM_UTC, EFFECTIVE_TO_UTC, CREATED_AT_UTC) "
        "SELECT 'fixture', S.LOGICAL_INPUT, S.PHYSICAL_TABLE, SHA2(S.PHYSICAL_TABLE, 256), "
        "'fixture', CURRENT_TIMESTAMP(), NULL, CURRENT_TIMESTAMP() "
        "FROM VALUES ('FEAT_PATH', 'QOE_V2_FX_ROWS') AS S(LOGICAL_INPUT, PHYSICAL_TABLE)"
    )
    target_sql = rewrite_qoe_v2_names(statement, "s9")
    rewritten = _rewrite_input_binding_physical_tables(
        target_sql, "s9", {"QOE_V2_T_S9_FX_ROWS": "table"}
    )
    assert "'QOE_V2_T_S9_FX_ROWS'" in rewritten


def test_input_binding_values_allows_set_operations_only_inside_filter_subqueries(tmp_path):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING "
        "(BINDING_SET VARCHAR, LOGICAL_INPUT VARCHAR, PHYSICAL_TABLE VARCHAR, ROW_HASH VARCHAR); "
        "CREATE TABLE IF NOT EXISTS QOE_V2_FX_ROWS (N NUMBER);",
    )
    _write_fixture(
        tmp_path,
        "INSERT INTO QOE_V2_INPUT_BINDING (BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH) "
        "SELECT source.BINDING_SET, source.LOGICAL_INPUT, source.PHYSICAL_TABLE, source.ROW_HASH "
        "FROM VALUES ('fixture', 'FEAT_PATH', 'QOE_V2_FX_ROWS', 'h1') "
        "AS source(BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH) "
        "WHERE EXISTS (SELECT 1 UNION ALL SELECT 2);",
    )
    prepared = _prepare_scripts(
        "db/migrations/R__QOE_V2_*.sql",
        tmp_path,
        "s9",
        "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
    )
    statements = [
        statement
        for path, items in prepared
        if path.parent.name == "fixtures"
        for statement, _, _, _ in items
    ]
    assert "'QOE_V2_T_S9_FX_ROWS'" in statements[-1]
    assert "WHERE EXISTS (SELECT 1 UNION ALL SELECT 2)" in statements[-1]


def test_identifier_read_rejects_binding_lookup_from_joined_source(tmp_path):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING "
        "(BINDING_SET VARCHAR, LOGICAL_INPUT VARCHAR, PHYSICAL_TABLE VARCHAR); "
        "CREATE TABLE IF NOT EXISTS QOE_V2_SOURCE (PHYSICAL_TABLE VARCHAR);",
    )
    _write_fixture(
        tmp_path,
        "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_READ(P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN "
        "LET V_TABLE VARCHAR := (SELECT S.PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING B "
        "JOIN QOE_V2_SOURCE S ON B.LOGICAL_INPUT = S.PHYSICAL_TABLE "
        "WHERE B.BINDING_SET = :P_BINDING_SET AND B.LOGICAL_INPUT = 'FEATURE'); "
        "RETURN (SELECT COUNT(*) FROM IDENTIFIER(:V_TABLE)); END; $$",
    )
    with pytest.raises(ValueError, match="QOE_V2_INPUT_BINDING"):
        _prepare_scripts(
            "db/migrations/R__QOE_V2_*.sql",
            tmp_path,
            "s9",
            "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
        )


def test_identifier_read_rejects_terms_after_binding_lookup(tmp_path):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING "
        "(BINDING_SET VARCHAR, LOGICAL_INPUT VARCHAR, PHYSICAL_TABLE VARCHAR);",
    )
    _write_fixture(
        tmp_path,
        "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_READ(P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN "
        "LET V_TABLE VARCHAR := (SELECT PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING "
        "WHERE BINDING_SET = :P_BINDING_SET AND LOGICAL_INPUT = 'FEATURE') || '_PRIVATE'; "
        "RETURN (SELECT COUNT(*) FROM IDENTIFIER(:V_TABLE)); END; $$",
    )
    with pytest.raises(ValueError, match="QOE_V2_INPUT_BINDING"):
        _prepare_scripts(
            "db/migrations/R__QOE_V2_*.sql",
            tmp_path,
            "s9",
            "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
        )


def test_identifier_read_rejects_nested_variable_shadowing(tmp_path):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING "
        "(BINDING_SET VARCHAR, LOGICAL_INPUT VARCHAR, PHYSICAL_TABLE VARCHAR);",
    )
    _write_fixture(
        tmp_path,
        "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_READ(V_TABLE VARCHAR, "
        "P_BINDING_SET VARCHAR) RETURNS NUMBER LANGUAGE SQL AS $$ BEGIN "
        "BEGIN LET V_TABLE VARCHAR := (SELECT PHYSICAL_TABLE FROM QOE_V2_INPUT_BINDING "
        "WHERE BINDING_SET = :P_BINDING_SET AND LOGICAL_INPUT = 'FEATURE'); END; "
        "RETURN (SELECT COUNT(*) FROM IDENTIFIER(:V_TABLE)); END; $$",
    )
    with pytest.raises(ValueError, match="shadow"):
        _prepare_scripts(
            "db/migrations/R__QOE_V2_*.sql",
            tmp_path,
            "s9",
            "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
        )


@pytest.mark.parametrize(
    "insert",
    [
        "INSERT INTO QOE_V2_INPUT_BINDING (BINDING_SET, LOGICAL_INPUT, \"physical_table\", ROW_HASH) "
        "VALUES ('fixture', 'FEATURE', 'QOE_FEAT_SDWAN_PATH_5M', 'h1')",
        "INSERT INTO QOE_V2_INPUT_BINDING (BINDING_SET, LOGICAL_INPUT, \"physical_table\", ROW_HASH) "
        "SELECT source.BINDING_SET, source.LOGICAL_INPUT, source.PHYSICAL_TABLE, source.ROW_HASH FROM VALUES "
        "('fixture', 'FEATURE', 'QOE_FEAT_SDWAN_PATH_5M', 'h1') "
        "AS source(BINDING_SET, LOGICAL_INPUT, PHYSICAL_TABLE, ROW_HASH)",
    ],
)
def test_input_binding_rejects_quoted_lowercase_physical_table_column(tmp_path, insert):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING "
        "(BINDING_SET VARCHAR, LOGICAL_INPUT VARCHAR, PHYSICAL_TABLE VARCHAR, ROW_HASH VARCHAR);",
    )
    _write_fixture(tmp_path, insert)
    with pytest.raises(ValueError, match="quoted"):
        _prepare_scripts(
            "db/migrations/R__QOE_V2_*.sql",
            tmp_path,
            "s9",
            "db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql",
        )


def test_input_binding_rejects_parenthesized_ctas_query(tmp_path):
    _write_fake_migration(
        tmp_path,
        "CREATE TABLE IF NOT EXISTS QOE_V2_INPUT_BINDING AS "
        "(SELECT 'OTHER_DB.SECRET_TABLE' AS PHYSICAL_TABLE);",
    )
    with pytest.raises(ValueError, match="QOE_V2_INPUT_BINDING"):
        _prepare_scripts("db/migrations/R__QOE_V2_*.sql", tmp_path, "s9")
