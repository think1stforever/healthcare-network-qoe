import json
import re
from pathlib import Path

from scripts.qoe_v2_sql_check import _parse_values_relation, _split_top_level, split_sql_statements

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "db/migrations/R__QOE_V2_10_reference_governance.sql"
FIXTURE = ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_10.sql"
TABLES = """QOE_V2_PARAM_STATE QOE_V2_PARAM_KNOT QOE_V2_PARAM_WEIGHT QOE_V2_PARAM_GATE
QOE_V2_PARAM_VETO QOE_V2_PARAM_BAND QOE_V2_PARAM_CHANGE QOE_V2_PATH_DIM QOE_V2_EDGE_DIM
QOE_V2_EVENT QOE_V2_INPUT_BINDING QOE_V2_RUN QOE_V2_RUN_SOURCE QOE_V2_RUN_FEATURE_SOURCE""".split()


def table(sql, name):
    return re.search(rf"CREATE TABLE IF NOT EXISTS {name} \((.*?)\);", sql, re.S).group(1)


def has_all(text, names):
    assert all(name in text for name in names.split())


def test_validate_context_canonical_contract_and_selector_safety():
    proc = SCRIPT.read_text().split("CREATE OR REPLACE PROCEDURE QOE_V2_VALIDATE_CONTEXT", 1)[1]
    has_all(
        proc,
        """INCIDENT_ID VARCHAR WINDOW_START_UTC TIMESTAMP_NTZ WINDOW_END_UTC TIMESTAMP_NTZ
        REPLAY_MODE VARCHAR DEFINITION_VERSION VARCHAR PARAMETER_VERSION VARCHAR BINDING_SET VARCHAR
        PINNED_MATERIALIZATIONS VARIANT DEFAULT NULL RUN_LABEL VARCHAR DEFAULT 'primary' RETURNS VARIANT
        MATERIALIZATION_SET_HASH SOURCE_LINEAGE_HASH SOURCE_ATTEMPT_SET_HASH FEATURE_SET_HASH""",
    )
    has_all(
        proc,
        """IDENTIFIER(:V_MATERIALIZATION_TABLE) IDENTIFIER(:V_LINEAGE_TABLE)
        IDENTIFIER(:V_INGEST_RUN_TABLE)""",
    )
    assert "P_RUN_KEY" not in proc and not re.search(r"\bSELECT\b[^;]*\bINTO\b", proc, re.I | re.S)
    assert "UPDATE " not in proc and "INSERT INTO QOE_V2_RUN (" in proc
    assert "RETURN OBJECT_CONSTRUCT(" not in proc
    assert "RETURN OBJECT_CONSTRUCT_KEEP_NULL(" in proc


def test_selector_governance_and_identifier_schemas():
    sql = SCRIPT.read_text()
    created = re.findall(r"CREATE TABLE IF NOT EXISTS (QOE_V2_[A-Z0-9_]+)", sql)
    assert set(created) == set(TABLES) and len(created) == len(TABLES)
    assert "CREATE OR REPLACE TABLE" not in sql
    has_all(
        table(sql, "QOE_V2_RUN"),
        """RUN_KEY RUN_LABEL INCIDENT_ID REPLAY_MODE WINDOW_START_UTC WINDOW_END_UTC SCOPE_HASH
        MANIFEST_VERSION DEFINITION_VERSION PARAMETER_VERSION PARAMETER_STATUS BINDING_SET RUN_STATUS
        SOURCE_SET_HASH INPUT_CONTEXT_HASH""",
    )
    has_all(
        table(sql, "QOE_V2_INPUT_BINDING"),
        "BINDING_SET LOGICAL_INPUT PHYSICAL_TABLE ROW_HASH SOURCE_REFERENCE EFFECTIVE_FROM_UTC EFFECTIVE_TO_UTC",
    )
    has_all(
        table(sql, "QOE_V2_PARAM_STATE"),
        """PROFILE_KEY SITE_CODE CLASS_KEY PARAM_VALUE APPROVAL_STATUS OWNER CHANGE_NOTE
        EFFECTIVE_FROM_UTC ROW_HASH TICK_END_UTC INPUT_CONTEXT_HASH""",
    )
    for name in TABLES[0:6]:
        has_all(
            table(sql, name),
            """PARAMETER_VERSION EFFECTIVE_FROM_UTC EFFECTIVE_TO_UTC OWNER CHANGE_NOTE
            APPROVAL_STATUS VARCHAR(64) ROW_HASH""",
        )
    has_all(table(sql, "QOE_V2_PARAM_GATE"), "GATE_TRIGGER_STATE GATE_RESULT_STATE SCORE_BEHAVIOR")
    assert "BAND_STATUS VARCHAR(40)" in table(sql, "QOE_V2_PARAM_BAND")
    design = (ROOT / "docs/QOE_V2_SNOWFLAKE_DESIGN.md").read_text()
    assert "Existing static path thresholds (41000008) and link thresholds (41000007) remain verbatim" in design
    assert "No units are inferred and no source values are overwritten" in design
    assert not any(
        re.search(rf"\b(?:INSERT INTO|UPDATE|DELETE FROM) {name}\b", sql)
        for name in ("QOE_REFERENCE_SNAPSHOT", "QOE_COMPONENT_SCORE", "OBSERVE_RAW_LANDING")
    )
    has_all(sql, "EDGE_ID VARCHAR(256) PATH_ID VARCHAR(256)")
    assert not any(
        x in sql
        for x in (
            "EDGE_KEY_HASH",
            "LINK_KEY_HASH",
            "PATH_KEY_HASH",
            "SCOUT_KEY_HASH",
            "EDGE_KEY_VERSION",
            "PATH_KEY_VERSION",
        )
    )


def test_governed_values_event_provenance_and_fixture_redaction():
    sql = SCRIPT.read_text()
    has_all(
        sql,
        """CLASS_AGG_METHOD EDGE_AGG_METHOD SITE_NET_AGG_METHOD PATH_AGG_METHOD PATH_TTL_S PATH_TTL_CAP_S
        EWMA_ALPHA LATENCY_LEAD_FACTOR SITE_EDGE_FRACTION WIRELESS_DEGRADED_RATIO EDGE_Q_E EDGE_K_E K_E_RULE
        RECON_COUNT_ABS_TOL RECON_FLAG_EXACT RECON_CONFIDENCE_EXACT TOPOLOGY_REF_VERSION WIRELESS_SHARE
        WIRELESS_SUBCOMPONENT CLASS_IN_PATH qoe-v2-provisional-v1 qoe-recon-tol-v1 qoe-topology-ref-v1
        HISTORICAL_PENDING_RECONCILIATION VETO_NULL_SCORE SCORE_CAP PROVISIONAL_LABEL_CONFLICT""",
    )
    has_all(
        table(sql, "QOE_V2_EVENT"),
        """SOURCE_TIMEZONE_STATUS SOURCE_SYSTEM EVENT_START_UTC EVENT_END_UTC PHASE_NAME
        PHASE_START_UTC PHASE_END_UTC MAPPING_STATUS RUN_JOIN_KEY SITE_CODES EDGE_IDS PLANNED_DOWN_STATE""",
    )
    has_all(
        sql,
        """UNCONFIRMED TELEMETRY-CORROBORATED SOURCE_UNAVAILABLE INC0010001|baseline
        INC0010001|impact INC0010001|recovery""",
    )
    fixture = FIXTURE.read_text()
    assert fixture.count("CREATE TABLE IF NOT EXISTS QOE_V2_FX_") == 12
    has_all(
        fixture,
        "QOE_V2_TEST_W10 QOE_V2_VALIDATE_CONTEXT EDGE-FX-001 "
        "QOE_FEAT_SDWAN_EDGE_QUALITY_5M FX-BASE-WIRELESS FX-BASE-LATENCY-LATEST "
        "run_key_hash",
    )
    assert "SELECTED_SET_HASH" not in fixture


def test_sql_values_project_json_and_fixture_expressions_outside_values():
    sql = SCRIPT.read_text()
    value_sources = re.findall(r"FROM VALUES(.*?\nAS S\([^)]*\))", sql, re.S)
    assert value_sources
    assert all("PARSE_JSON(" not in source and "ARRAY_CONSTRUCT(" not in source for source in value_sources)
    assert "EXPR:" not in sql
    fixture = FIXTURE.read_text()
    assert all(
        "ARRAY_CONSTRUCT(" not in statement
        for statement in split_sql_statements(fixture)
        if re.match(r"(?is)INSERT INTO [A-Z0-9_]+ \([^)]*\)\s+VALUES\b", statement)
    )
    assert "V_EXPECTED_RUN_KEY" in fixture
    assert "RUN_KEY=:V_EXPECTED_RUN_KEY" in fixture
    assert "DELETE FROM QOE_V2_RUN WHERE RUN_KEY=:V_EXPECTED_RUN_KEY" in fixture


def test_validator_freezes_exact_materialization_and_lineage_identity():
    proc = SCRIPT.read_text().split("CREATE OR REPLACE PROCEDURE QOE_V2_VALIDATE_CONTEXT", 1)[1]
    assert "PARTITION BY M.FEATURE_TABLE" in proc
    assert "V_SELECTED_IDS" in proc
    for field in ("SCOPE_KIND", "SCOPE_VERSION", "SCOPE_HASH", "CONTEXT_HASH"):
        assert f"I.{field}" in proc
    assert "M.INGEST_RUN_ID=L.INGEST_RUN_ID" in proc
    assert "I.SOURCE_DATASET_ID=L.SOURCE_DATASET_ID AND I.ROUTE_ID=L.ROUTE" in proc
    assert "PRIMARY_MATCH_COUNT<>1" in proc
    assert "IDENTIFIER(:V_RAW_LANDING_TABLE)" in proc
    assert "V_SOURCE_SELECTOR_SNAPSHOT := V_HASHES:source_selectors" in proc
    assert "V_FEATURE_SELECTOR_SNAPSHOT := V_HASHES:feature_selectors" in proc
    assert "FLATTEN(INPUT=>:V_SOURCE_SELECTOR_SNAPSHOT)" in proc
    assert "FLATTEN(INPUT=>:V_FEATURE_SELECTOR_SNAPSHOT)" in proc
    assert "GET(:PINNED_MATERIALIZATIONS,M.FEATURE_TABLE)" in proc
    assert "I.STATUS='success' AND I.ENDED_AT IS NOT NULL" in proc
    assert "TO_VARCHAR(WINDOW_START_UTC,'YYYY-MM-DD\"T\"HH24:MI:SS.FF6\"Z\"')" in proc
    assert "TO_VARCHAR(WINDOW_END_UTC,'YYYY-MM-DD\"T\"HH24:MI:SS.FF6\"Z\"')" in proc
    assert "SELECT APPROVAL_STATUS FROM QOE_V2_PARAM_STATE" in proc
    for table_name in ("WEIGHT", "KNOT", "VETO", "GATE", "BAND"):
        assert f"UNION ALL SELECT APPROVAL_STATUS FROM QOE_V2_PARAM_{table_name}" in proc
    assert not re.search(r"(?m)^\s*GROUP BY[^\n]*AS SCOPE_HASH", proc)
    assert "V_EXISTING_RUN_COUNT" in proc
    assert "V_RUN_KEY VARCHAR" in proc.split("BEGIN", 1)[0]
    assert "V_RUN_KEY :=" in proc
    assert "C.MISMATCH_COUNT" not in proc
    assert "ACTUAL_ROW_COUNT" not in proc and "ACTUAL_ROW_HASH" not in proc


def test_validator_uses_track1_canonical_hash_serialization_and_immutability():
    proc = SCRIPT.read_text().split("CREATE OR REPLACE PROCEDURE QOE_V2_VALIDATE_CONTEXT", 1)[1]
    assert "CONTEXT_HASH_RECOMPUTED" in proc
    assert "FEATURE_CONTEXT_HASH" in proc
    assert "TO_VARCHAR(OBJECT_CONSTRUCT_KEEP_NULL(" in proc
    assert "ARRAY_AGG(F.CANONICAL_ROW_JSON)" in proc
    assert "DELETE FROM QOE_V2_RUN WHERE RUN_KEY" not in proc
    assert "ALREADY_VALIDATED" in proc


def test_validator_matches_one_export_run_to_primary_and_secondary_lineage_without_raw_landing():
    proc = SCRIPT.read_text().split("CREATE OR REPLACE PROCEDURE QOE_V2_VALIDATE_CONTEXT", 1)[1]
    assert "IDENTIFIER(:V_RAW_LANDING_TABLE)" in proc
    assert "M.INGEST_RUN_ID=L.INGEST_RUN_ID" in proc
    assert "I.SOURCE_DATASET_ID=L.SOURCE_DATASET_ID AND I.ROUTE_ID=L.ROUTE" in proc
    assert "PRIMARY_MATCH_COUNT<>1" in proc
    fixture = FIXTURE.read_text()
    assert "'90000005', 'fx-route-005'" in fixture
    assert "'90000006', 'fx-route-006'" in fixture
    assert fixture.count("'FX-INGEST-005'") >= 3
    assert "SOURCE_SELECTOR_COUNT_MISMATCH" in fixture
    assert "FEATURE_SELECTOR_COUNT_MISMATCH" in fixture
    assert "{pinned_json}" not in fixture
    good_calls = [
        line for line in fixture.splitlines()
        if line.startswith("    CALL QOE_V2_VALIDATE_CONTEXT") and "INTO :V_FIRST_RESULT;" in line
        or line.startswith("    CALL QOE_V2_VALIDATE_CONTEXT") and "INTO :V_REVALIDATE_RESULT;" in line
    ]
    assert len(good_calls) == 2
    first_pins, revalidate_pins = (
        json.loads(line.split("PARSE_JSON('", 1)[1].split("')", 1)[0]) for line in good_calls
    )
    # Decision 140: the first call picks edge quality up without a pin; the pinned revalidation reaches the same run.
    assert "QOE_FEAT_SDWAN_EDGE_QUALITY_5M" not in first_pins
    assert revalidate_pins == {**first_pins, "QOE_FEAT_SDWAN_EDGE_QUALITY_5M": "a" * 64}


def test_fixture_result_guards_are_null_safe_for_missing_or_null_fields():
    fixture = FIXTURE.read_text()
    required = {
        "V_FIRST_RESULT": {"status": "OK", "run_key": "V_EXPECTED_RUN_KEY"},
        "V_REVALIDATE_RESULT": {
            "status": "OK", "reason": "ALREADY_VALIDATED", "run_key": "V_EXPECTED_RUN_KEY"
        },
        "V_BAD_RESULT": {
            "status": "BLOCKED", "reason": "SOURCE_OR_FEATURE_HASH_MISMATCH", "run_key": "V_EXPECTED_RUN_KEY"
        },
    }
    for result_name, fields in required.items():
        for field in fields:
            assert f"NOT EQUAL_NULL({result_name}:{field}::VARCHAR," in fixture

    def matches_result(result, expected):
        return result is not None and all(
            result.get(field) is not None and result.get(field) == value
            for field, value in expected.items()
        )

    for expected in required.values():
        sample = {key: ("expected" if value == "V_EXPECTED_RUN_KEY" else value) for key, value in expected.items()}
        assert matches_result(sample, sample)
        for field in expected:
            assert not matches_result({**sample, field: None}, sample)
            assert not matches_result({key: value for key, value in sample.items() if key != field}, sample)


def test_fixture_validator_asserts_all_selector_tables_are_populated():
    fixture = FIXTURE.read_text()
    evidence = fixture.split("CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W10", 1)[1]
    assert "RUN_COUNT_AFTER_NOT_1" in evidence
    assert "SOURCE_SELECTOR_COUNT_AFTER_MISMATCH" in evidence
    assert "FEATURE_SELECTOR_COUNT_AFTER_MISMATCH" in evidence
    assert "NOT EQUAL_NULL(V_REVALIDATE_RESULT:reason::VARCHAR,'ALREADY_VALIDATED')" in evidence
    assert "NOT EQUAL_NULL(V_BAD_RESULT:reason::VARCHAR,'SOURCE_OR_FEATURE_HASH_MISMATCH')" in evidence
    assert "NOT EQUAL_NULL(V_FIRST_RESULT:status::VARCHAR,'OK')" in evidence
    assert "BAD_RUN_PRESENT" in evidence
    assert "'status',IFF(ARRAY_SIZE(V_FAILED_CHECKS)=0,'PASS','FAIL')" in evidence
    assert "'RUN_COUNT_NOT_1'" in evidence
    assert "'BAD_RUN_KEY_MISMATCH'" in evidence
    assert "'PATH_ROWSET_HASH_MISMATCH'" in evidence


def test_fixture_bad_identity_uses_existing_attempt_with_scope_mismatch():
    fixture = FIXTURE.read_text()
    bad_lineage = next(
        line
        for line in fixture.splitlines()
        if line.strip().startswith("INSERT INTO QOE_V2_FX_SOURCE_LINEAGE")
        and "different_scope_kind" in line
    )
    assert "'FX-INGEST-003'" in bad_lineage
    assert "'90000003'" in bad_lineage
    assert "'different_scope_version'" in bad_lineage
    assert "'48bea02e038d31d3139a66fe5d95c2e52c57e236c438bd2bc55a058c713d14d5'" in bad_lineage
    assert "'fx-route-003'" in bad_lineage
    assert "'fixture_bad'" in fixture
    assert "BAD_RUN_PRESENT" in fixture
    assert "V_BAD_RESULT:run_key::VARCHAR,V_EXPECTED_BAD_RUN_KEY" in fixture
    assert "'fixture_bad') INTO :V_BAD_RESULT" in fixture




def test_governed_parameter_seed_inserts_supply_every_non_null_or_key_column():
    sql = SCRIPT.read_text()
    knot_seed = sql.split("INSERT INTO QOE_V2_PARAM_KNOT", 1)[1].split("INSERT INTO QOE_V2_PARAM_VETO", 1)[0]
    assert "'ABSOLUTE', '*'," in knot_seed
    assert "'RELATIVE', '*'," in knot_seed
    assert "'ABSOLUTE', NULL" not in knot_seed and "'RELATIVE', NULL" not in knot_seed
    required_by_table = {}
    for match in re.finditer(r"CREATE TABLE IF NOT EXISTS (QOE_V2_PARAM_[A-Z]+) \((.*?)\);", sql, re.S):
        table_name, body = match.group(1), match.group(2)
        required = {
            column.upper()
            for column, declaration in re.findall(r"(?im)^\s*([A-Z][A-Z0-9_]*)\s+([^,\n]+)", body)
            if "NOT NULL" in declaration.upper()
        }
        primary_key = re.search(r"PRIMARY KEY \(([^)]*)\)", body, re.I)
        required.update(column.strip().upper() for column in primary_key.group(1).split(","))
        required_by_table[table_name] = required

    inserts = [
        statement for statement in split_sql_statements(sql)
        if re.match(r"(?is)INSERT INTO QOE_V2_PARAM_[A-Z]+ \(", statement)
    ]
    for statement in inserts:
        match = re.match(
            r"(?is)INSERT INTO (QOE_V2_PARAM_[A-Z]+) \(([^)]*)\)\s+SELECT\s+(.*?)\s+FROM VALUES\s+(.*)",
            statement,
        )
        assert match, statement[:100]
        table_name, column_text, projection_text, source_text = match.groups()
        target_columns = [column.strip().upper() for column in _split_top_level(column_text)]
        projected = _split_top_level(projection_text)
        rows, alias, source_columns, _ = _parse_values_relation(source_text)
        source_indexes = {}
        for target, expr in zip(target_columns, projected):
            refs = re.findall(rf"\b{re.escape(alias)}\.([A-Za-z_][A-Za-z0-9_$]*)\b", expr, re.I)
            if refs:
                source_indexes[target] = source_columns.index(refs[0].upper())
        required = required_by_table[table_name]
        assert required <= set(target_columns)
        assert required <= set(source_indexes), f"{table_name} missing source columns {required - set(source_indexes)}"
        for row in rows:
            values = _split_top_level(row[1:-1])
            for column in required:
                value = values[source_indexes[column]].strip().upper()
                assert value != "NULL", f"{table_name}.{column} is NULL"


def test_fixture_registry_hashes_use_validator_sql_row_serialization():
    fixture = FIXTURE.read_text()
    migration = SCRIPT.read_text()
    validator = migration.split("CREATE OR REPLACE PROCEDURE QOE_V2_VALIDATE_CONTEXT", 1)[1]
    feature_rows = validator.split("FEATURE_ROWS AS (", 1)[1].split("FSTATS AS (", 1)[0]
    table_keys = {
        "QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M": "EDGE",
        "QOE_FEAT_SDWAN_LINK_5M": "LINK",
        "QOE_FEAT_SDWAN_PATH_5M": "PATH",
        "QOE_FEAT_WIRELESS_SITE_5M": "WIRELESS",
        "QOE_FEAT_CONTROLUP_TEST_5M": "CONTROLUP",
        "QOE_FEAT_COLLECTOR_GUARD_5M": "GUARD",
        "QOE_FEAT_SDWAN_EDGE_QUALITY_5M": "EDGE_QUALITY",
    }

    def find_outer_from(statement, start):
        depth = 0
        quote = None
        index = start
        while index < len(statement):
            character = statement[index]
            if quote:
                if character == quote:
                    if index + 1 < len(statement) and statement[index + 1] == quote:
                        index += 2
                        continue
                    quote = None
                elif character == "\\" and quote == "'":
                    index += 2
                    continue
            elif character in "'\"":
                quote = character
            elif character == "(":
                depth += 1
            elif character == ")":
                depth -= 1
            elif depth == 0 and statement[index:index + 4].upper() == "FROM" and (
                index == 0 or statement[index - 1].isspace()
            ) and (index + 4 == len(statement) or statement[index + 4].isspace()):
                return index
            index += 1
        return len(statement)

    statements = [
        item for item in split_sql_statements(fixture)
        if item.startswith("INSERT INTO QOE_V2_FX_MATERIALIZATION ")
    ]
    assert len(statements) == 7
    for statement in statements:
        match = re.match(
            r"(?is)INSERT INTO QOE_V2_FX_MATERIALIZATION \((.*?)\)\s+SELECT\s+",
            statement,
        )
        assert match
        columns = [column.strip().upper() for column in _split_top_level(match.group(1))]
        start = match.end()
        stop = find_outer_from(statement, start)
        expressions = _split_top_level(statement[start:stop])
        feature_table = expressions[columns.index("FEATURE_TABLE")].strip("'")
        materialization_id = expressions[columns.index("FEATURE_MATERIALIZATION_ID")].strip("'")
        context_expression = expressions[columns.index("FEATURE_CONTEXT_HASH")]
        assert "LISTAGG(CONCAT('{\"context_hash\":\"'" in context_expression
        rowset_expression = expressions[columns.index("ROW_SET_HASH")]
        assert "ARRAY_AGG(CANONICAL_ROW_JSON)" in rowset_expression
        assert "SHA2('[]',256)" in rowset_expression
        key = table_keys[feature_table]
        marker = f"IDENTIFIER(:V_{key}_TABLE)"
        marker_index = feature_rows.index(marker)
        branch_start = feature_rows.rfind("SELECT ", 0, marker_index)
        branch_end = feature_rows.find("UNION ALL", marker_index)
        if branch_end < 0:
            branch_end = len(feature_rows)
        projection = feature_rows[branch_start + len("SELECT "):branch_end]
        projection = projection[:projection.index("FROM IDENTIFIER")]
        canonical = _split_top_level(projection)[4].removesuffix(" AS CANONICAL_ROW_JSON")
        canonical = canonical.replace("M.FEATURE_MATERIALIZATION_ID", f"'{materialization_id}'")
        canonical = canonical.replace("M.FEATURE_TABLE", f"'{feature_table}'")
        assert canonical in rowset_expression



def test_fixture_path_sql_digest_matches_loader_hash():
    from observe_ingest.hashing import build_feature_row_set_hash

    path_row = {'arrival_cutoff_utc': '2026-09-15T21:20:00.000000Z',
 'bucket_end_utc': '2026-09-15T21:20:00.000000Z',
 'bucket_start_utc': '2026-09-15T21:15:00.000000Z',
 'context_hash': 'f0d04b07b6201572bf49b5e0251a6692309108e16b8fbcb394ec38cfe8c7c033',
 'edge_id': 'EDGE-FX-001',
 'feature_materialization_id': '940869db893f54808a20c797096addb74f495761956f13333169c7bbb9626a54',
 'feature_version': 'qoe-feat-v1',
 'incident_id': 'INC0010001',
 'n_rx_jitter_samples': None,
 'n_rx_latency_samples': 1,
 'n_rx_loss_samples': None,
 'n_tx_jitter_samples': None,
 'n_tx_latency_samples': 1,
 'n_tx_loss_samples': None,
 'opal_sha256': 'ee83f5eb64e87b9b8503e21f750a187931752ce900ea7d1fb92f2f510821ac8c',
 'path_id': 'PATH-FX-001',
 'reference_as_of_utc': None,
 'reference_policy': None,
 'replay_mode': 'as_known',
 'rx_jitter_age_s': None,
 'rx_jitter_latest_value_ts_utc': None,
 'rx_jitter_max_ms': None,
 'rx_jitter_p50_ms': 2.0,
 'rx_jitter_p95_ms': None,
 'rx_jitter_value_present': None,
 'rx_latency_age_s': None,
 'rx_latency_latest_value_ts_utc': None,
 'rx_latency_max_ms': 48.0,
 'rx_latency_p50_ms': 45.0,
 'rx_latency_p95_ms': 46.0,
 'rx_latency_value_present': None,
 'rx_loss_age_s': None,
 'rx_loss_latest_value_ts_utc': None,
 'rx_loss_max_pct': None,
 'rx_loss_p50_pct': None,
 'rx_loss_p95_pct': None,
 'rx_loss_pkts_max': None,
 'rx_loss_pkts_p50': None,
 'rx_loss_pkts_p95': None,
 'rx_loss_value_present': None,
 'scope_hash': 'e8d2276344105627ca7e104df8ee8cf2265b7c787448268ece035891cd7d934a',
 'site_code': 'FXSITE1',
 'source_dataset_ids': ['90000003'],
 'tick_end_utc': '2026-09-15T21:20:00.000000Z',
 'tx_jitter_age_s': None,
 'tx_jitter_latest_value_ts_utc': None,
 'tx_jitter_max_ms': None,
 'tx_jitter_p50_ms': 2.1,
 'tx_jitter_p95_ms': None,
 'tx_jitter_value_present': None,
 'tx_latency_age_s': None,
 'tx_latency_latest_value_ts_utc': None,
 'tx_latency_max_ms': 47.0,
 'tx_latency_p50_ms': 44.0,
 'tx_latency_p95_ms': 45.0,
 'tx_latency_value_present': None,
 'tx_loss_age_s': None,
 'tx_loss_latest_value_ts_utc': None,
 'tx_loss_max_pct': None,
 'tx_loss_p50_pct': None,
 'tx_loss_p95_pct': None,
 'tx_loss_pkts_max': None,
 'tx_loss_pkts_p50': None,
 'tx_loss_pkts_p95': None,
 'tx_loss_value_present': None}
    expected_digest = build_feature_row_set_hash([path_row])
    assert path_row["rx_latency_p50_ms"] == 45.0
    assert expected_digest == "acabd9607e182bb6bf665ae33ee25ce648231faec0ef30c71d1b1af46023ce42"

    validator = SCRIPT.read_text().split("CREATE OR REPLACE PROCEDURE QOE_V2_VALIDATE_CONTEXT", 1)[1]
    feature_rows = validator.split("FEATURE_ROWS AS (", 1)[1].split("FSTATS AS (", 1)[0]
    path_marker = "IDENTIFIER(:V_PATH_TABLE)"
    marker_index = feature_rows.index(path_marker)
    branch_start = feature_rows.rfind("SELECT ", 0, marker_index)
    branch_end = feature_rows.find("UNION ALL", marker_index)
    projection = feature_rows[branch_start:branch_end]
    projection = projection[:projection.index("FROM IDENTIFIER")]
    object_start = projection.index("OBJECT_CONSTRUCT_KEEP_NULL(") + len("OBJECT_CONSTRUCT_KEEP_NULL(")
    object_end = projection.index(")) AS CANONICAL_ROW_JSON", object_start)
    canonical_fields = _split_top_level(projection[object_start:object_end])
    sql_keys = {field[1:-1] for field in canonical_fields[::2]}
    assert sql_keys == set(path_row)

def test_validator_feature_sets_make_edge_quality_optional_and_keep_bau_subset():
    proc = SCRIPT.read_text().split("CREATE OR REPLACE PROCEDURE QOE_V2_VALIDATE_CONTEXT", 1)[1]
    assert "V_EDGE_QUALITY_TABLE" in proc
    assert "FEAT_SDWAN_EDGE_QUALITY_5M" in proc
    assert "WINDOW_START_UTC=TO_TIMESTAMP_NTZ('2026-09-08 21:10:00')" in proc
    assert "WINDOW_END_UTC=TO_TIMESTAMP_NTZ('2026-09-15 21:10:00')" in proc
    assert "UNSUPPORTED_REQUIRED_FEATURE_CONTEXT" in proc
    required_sets = proc.split("V_REQUIRED_FEATURES := CASE", 1)[1].split("END;", 1)[0]
    assert "'QOE_FEAT_SDWAN_EDGE_QUALITY_5M'" not in required_sets
    assert required_sets.count(",V_OPTIONAL_EDGE_QUALITY)") == 4
    assert "EDGE_QUALITY_NOT_PINNED" in proc
    assert "FEATURE_TABLE IN ('QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M'" not in proc
    assert "QOE_FEAT_CONTROLUP_TEST_5M') THEN" not in proc


def test_validator_source_ordinal_is_primary_and_hashes_lineage_only():
    proc = SCRIPT.read_text().split("CREATE OR REPLACE PROCEDURE QOE_V2_VALIDATE_CONTEXT", 1)[1]
    assert "L.SOURCE_ORDINAL" in proc
    assert "L.SOURCE_ORDINAL=0 AND I.SOURCE_DATASET_ID=L.SOURCE_DATASET_ID" in proc
    assert "TO_VARCHAR(SOURCE_ORDINAL)" in proc
    context_identity = proc.split("AS CONTEXT_IDENTITY_JSON", 1)[0].rsplit("CONCAT(", 1)[1]
    assert "SOURCE_ORDINAL" not in context_identity
    fixture = FIXTURE.read_text()
    assert "SOURCE_ORDINAL NUMBER(4,0) NOT NULL" in fixture
    assert "'fx-route-006', 1, 'FIXTURE'" in fixture


def test_validator_pins_latest_exact_baselines_without_fallback_or_fake_rows():
    proc = SCRIPT.read_text().split("CREATE OR REPLACE PROCEDURE QOE_V2_VALIDATE_CONTEXT", 1)[1]
    assert "BASELINE_RUNS AS" in proc
    assert "ROW_NUMBER() OVER (PARTITION BY B.ROUTE_ID ORDER BY R.ENDED_AT DESC,R.RUN_ID DESC)" in proc
    assert "BASELINE_SRC AS" in proc and "BASELINE_STATE AS" in proc
    assert "V_RAW_LANDING_TABLE" in proc and "V_REFERENCE_TABLE" in proc
    fixture = FIXTURE.read_text()
    assert "FX-BASE-WIRELESS" in fixture
    assert "BASELINE_FALLBACK_PINNED" in fixture
    procedure = fixture.split("CREATE OR REPLACE PROCEDURE QOE_V2_TEST_W10", 1)[1]
    success_case, no_fallback_case = procedure.split("LET V_NO_FALLBACK_RESULT", 1)
    assert "LATENCY_BASELINE_PIN_MISSING" in procedure and "LATENCY_BASELINE_NOT_READY" in procedure
    assert "'fixture_no_fallback'" in no_fallback_case
    assert "FX-BASE-LATENCY-LATEST" in success_case.split("LET V_LATENCY_READY_KEY_COUNT", 1)[1]
    ready_check = success_case.split("LET V_LATENCY_READY_KEY_COUNT", 1)[1].split(";", 1)[0]
    scorer = SCRIPT.with_name("R__QOE_V2_30_metric_scoring.sql").read_text()
    scorer_reference_join = scorer.split("JOIN IDENTIFIER(:V_REFERENCE_TABLE) B", 1)[1].split("WHERE R.RUN_KEY", 1)[0]
    for predicate in ("B.REFERENCE_KEY_HASH = ", "B.EFFECTIVE_FROM_UTC = ", "B.EFFECTIVE_TO_UTC = "):
        scorer_line = next(line.strip() for line in scorer_reference_join.splitlines() if predicate in line)
        assert scorer_line in ready_check


def test_validator_baseline_pin_hash_and_eligibility_match_scorer_reads():
    proc = SCRIPT.read_text().split("CREATE OR REPLACE PROCEDURE QOE_V2_VALIDATE_CONTEXT", 1)[1]
    snapshot = proc.split("BASELINE_SNAPSHOT AS (", 1)[1].split("BASELINE_SRC AS (", 1)[0]
    for field in (
        "'reference_version'",
        "'effective_from_utc'",
        "'effective_to_utc'",
        "'reference_value'",
        "'ingest_ts'",
    ):
        assert field in snapshot
    for predicate in (
        "NOT EQUAL_NULL(S.REFERENCE_VERSION,B.MANIFEST_VERSION)",
        "NOT EQUAL_NULL(S.EFFECTIVE_FROM_UTC,B.REQUEST_WINDOW_START)",
        "NOT EQUAL_NULL(S.EFFECTIVE_TO_UTC,B.REQUEST_WINDOW_END)",
        "S._INGEST_TS>B.ENDED_AT",
        "NOT EQUAL_NULL(S.REFERENCE_KEY_HASH,IFF(B.ROUTE_ID='latency_baseline_7d'",
    ):
        assert predicate in snapshot
    landing = proc.split("BASELINE_LANDING AS (", 1)[1].split("BASELINE_SNAPSHOT AS (", 1)[0]
    assert "L._INGEST_TS>B.ENDED_AT" in landing
    assert "COUNT_IF(COALESCE(L.LANDING_KEY IS NULL" in landing and ",TRUE)) AS INVALID_LANDING_COUNT" in landing
    assert "COUNT_IF(COALESCE(S.RECORD_KEY IS NULL" in snapshot and ",TRUE)) AS INVALID_SNAPSHOT_COUNT" in snapshot
    admission = proc.split("BASELINE_SRC AS (", 1)[1].split("BASELINE_STATE AS (", 1)[0]
    assert "S.DISTINCT_REFERENCE_KEY_COUNT=B.EXPECTED_ROW_COUNT" in admission
    assert admission.count("TO_VARCHAR(B.ENDED_AT,") == 2
    fixture = FIXTURE.read_text()
    for code in ("NULL_PROVENANCE_PIN_ADMITTED", "DUPLICATE_KEY_PIN_ADMITTED", "CUTOFF_CHANGE_NOT_DETECTED"):
        assert f"'{code}'" in fixture


def test_validator_feature_rows_apply_envelope_filter_to_every_input():
    proc = SCRIPT.read_text().split("CREATE OR REPLACE PROCEDURE QOE_V2_VALIDATE_CONTEXT", 1)[1]
    feature_rows = proc.split("FEATURE_ROWS AS (", 1)[1].split("FSTATS AS (", 1)[0]
    envelope = (
        "WHERE F.INCIDENT_ID=:INCIDENT_ID AND F.REPLAY_MODE=:REPLAY_MODE "
        "AND F.FEATURE_VERSION=M.FEATURE_VERSION AND F.OPAL_SHA256=M.OPAL_SHA256 "
        "AND F.CONTEXT_HASH=M.FEATURE_CONTEXT_HASH"
    )
    branches = feature_rows.split("UNION ALL")
    assert len(branches) == 7
    for branch in branches:
        assert envelope in branch


def test_fixture_diagnostic_allowlist_covers_validator_status_and_reason_codes():
    fixture = FIXTURE.read_text()
    top_level_allowlist = next(
        line for line in fixture.splitlines()
        if line.startswith("SELECT '") and "WHERE FALSE;" in line
    )
    codes = """INVALID_CONTEXT UNSUPPORTED_REQUIRED_FEATURE_CONTEXT
    INVALID_WINDOW_OR_MODE INVALID_PINNED_MATERIALIZATION_MAP
    INPUT_BINDING_SET_INCOMPLETE MISSING_OR_AMBIGUOUS_FEATURE_MATERIALIZATION
    SOURCE_OR_FEATURE_HASH_MISMATCH ALREADY_VALIDATED RUN_KEY_IMMUTABLE_CONFLICT
    SELECTOR_INSERT_COUNT_MISMATCH VALIDATION_OR_SELECTOR_WRITE_FAILED OK BLOCKED FAILED""".split()
    for code in codes:
        assert f"'{code}'" in top_level_allowlist
    first_guard = next(
        line for line in fixture.splitlines()
        if "V_FIRST_RESULT:status::VARCHAR" in line and "RETURN" in line
    )
    assert "V_FIRST_RESULT:status::VARCHAR,NULL" in first_guard
    assert "V_FIRST_RESULT:reason::VARCHAR,NULL" in first_guard
