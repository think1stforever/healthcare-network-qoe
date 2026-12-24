import json
import re
from pathlib import Path

import pytest

from observe_ingest.live_feature_writer import LINEAGE_COLUMN_TYPES, MATERIALIZATION_COLUMN_TYPES

ROOT = Path(__file__).resolve().parents[1]
NAMESPACE = "NETOPS_DB.TELEMETRY_STG"
TABLE_SUFFIXES = {
    "COLLECTOR_GUARD_5M", "SDWAN_EDGE_HEARTBEAT_5M", "SDWAN_EDGE_QUALITY_5M",
    "SDWAN_LINK_5M", "WIRELESS_SITE_5M", "MATERIALIZATION", "SOURCE_LINEAGE",
}


@pytest.fixture(scope="module")
def tables():
    sql = (ROOT / "db/ddl/qoe_live_features.sql").read_text(encoding="utf-8")
    sql = re.sub(r"--[^\n]*", "", sql)
    statements = sql.split(";")
    assert not statements.pop().strip(), "every statement must end with a semicolon"
    parsed = {}
    for statement in statements:
        alter = re.fullmatch(
            r"ALTER TABLE (NETOPS_DB\.TELEMETRY_STG\.QOE_LIVE_FEAT_SDWAN_EDGE_QUALITY_5M) "
            r"ADD COLUMN IF NOT EXISTS (LOSS_PCT|TOTAL_PKTS_SUM) FLOAT",
            statement.strip(),
        )
        if alter:
            table, col = alter.groups()
            assert table in parsed, f"ALTER before CREATE for {table}"
            assert parsed[table][0].get(col.lower()) == ("FLOAT", False), (
                f"ALTER column {col} mismatch with CREATE TABLE {table}"
            )
            continue
        match = re.fullmatch(
            r"CREATE TABLE IF NOT EXISTS (NETOPS_DB\.TELEMETRY_STG\.[A-Z0-9_]+) \((.*)\)",
            statement.strip(), re.DOTALL,
        )
        assert match, f"unexpected SQL statement: {statement}"
        table, body = match.groups()
        assert table not in parsed, f"duplicate table: {table}"
        columns, primary_key = {}, ()
        for declaration in re.split(r",(?![^()]*\))", body):
            declaration = declaration.strip()
            key = re.fullmatch(r"PRIMARY KEY \(([a-z0-9_, ]+)\)", declaration)
            if key:
                assert not primary_key, "duplicate primary key"
                primary_key = tuple(name.strip() for name in key[1].split(","))
                continue
            column = re.fullmatch(
                r"([a-z][a-z0-9_]*) "
                r"(VARCHAR(?:\([0-9]+\))?|NUMBER\([0-9]+,[0-9]+\)|"
                r"INTEGER|FLOAT|BOOLEAN|TIMESTAMP_NTZ|ARRAY|VARIANT)( NOT NULL)?",
                declaration,
            )
            assert column, f"unexpected column or constraint: {declaration}"
            name, kind, required = column.groups()
            assert name not in columns, f"duplicate column: {name}"
            columns[name] = (kind, bool(required))
        assert columns and set(primary_key) <= columns.keys()
        parsed[table] = (columns, primary_key)
    return parsed


def test_only_seven_allowlisted_plain_tables(tables):
    assert set(tables) == {f"{NAMESPACE}.QOE_LIVE_FEAT_{suffix}" for suffix in TABLE_SUFFIXES}


VNEXT_EXTENSION_COLUMNS = {
    "QOE_LIVE_FEAT_SDWAN_LINK_5M": {"link_state": ("VARCHAR(24)", False)},
    "QOE_LIVE_FEAT_SDWAN_EDGE_QUALITY_5M": {
        "loss_pct": ("FLOAT", False),
        "total_pkts_sum": ("FLOAT", False),
    },
}


def test_fact_types_and_nullability_match_manifest(tables):
    manifest_path = ROOT / "observe_ingest/routes/live_features/manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert len(manifest["routes"]) == 5
    for route in manifest["routes"].values():
        columns, primary_key = tables[f"{NAMESPACE}.{route['target_table']}"]
        required = set(route["required_fields"])
        assert required <= route["column_types"].keys()
        expected = {name: (kind, name in required)
                    for name, kind in route["column_types"].items()}
        extensions = VNEXT_EXTENSION_COLUMNS.get(route["target_table"], {})
        assert columns == {**expected, **extensions}
        assert not primary_key


METADATA_SCHEMA = {'QOE_LIVE_FEAT_MATERIALIZATION': ({'feature_materialization_id': 'VARCHAR(64)',
                                    'feature_name': 'VARCHAR(64)',
                                    'feature_table': 'VARCHAR(128)',
                                    'feature_version': 'VARCHAR(64)',
                                    'query_version': 'VARCHAR(64)',
                                    'opal_sha256': 'VARCHAR(64)',
                                    'feature_context_hash': 'VARCHAR(64)',
                                    'feature_scope_hash': 'VARCHAR(64)',
                                    'source_dataset_ids': 'ARRAY',
                                    'route_id': 'VARCHAR(64)',
                                    'scope_hash': 'VARCHAR(64)',
                                    'manifest_version': 'VARCHAR(64)',
                                    'mode': 'VARCHAR(16)',
                                    'cycle_id': 'VARCHAR(64)',
                                    'attempt_id': 'VARCHAR(64)',
                                    'ingest_run_id': 'VARCHAR(64)',
                                    'replay_mode': 'VARCHAR(16)',
                                    'window_start_utc': 'TIMESTAMP_NTZ',
                                    'window_end_utc': 'TIMESTAMP_NTZ',
                                    'source_start_utc': 'TIMESTAMP_NTZ',
                                    'source_end_utc': 'TIMESTAMP_NTZ',
                                    'source_kind': 'VARCHAR(128)',
                                    'proof_version': 'VARCHAR(128)',
                                    'status': 'VARCHAR(24)',
                                    'row_count': 'NUMBER(38,0)',
                                    'row_set_hash': 'VARCHAR(64)',
                                    'python_input_rows_hash': 'VARCHAR(64)',
                                    'coverage_status': 'VARCHAR(32)',
                                    'proof': 'VARIANT',
                                    'started_at_utc': 'TIMESTAMP_NTZ',
                                    'completed_at_utc': 'TIMESTAMP_NTZ'},
                                   ('feature_materialization_id',)),
 'QOE_LIVE_FEAT_SOURCE_LINEAGE': ({'feature_materialization_id': 'VARCHAR(64)',
                                   'feature_table': 'VARCHAR(128)',
                                   'feature_version': 'VARCHAR(64)',
                                   'opal_sha256': 'VARCHAR(64)',
                                   'feature_context_hash': 'VARCHAR(64)',
                                   'source_dataset_id': 'VARCHAR(32)',
                                   'route': 'VARCHAR(64)',
                                   'source_ordinal': 'NUMBER(10,0)',
                                   'scope_kind': 'VARCHAR(64)',
                                   'scope_version': 'VARCHAR(64)',
                                   'scope_hash': 'VARCHAR(64)',
                                   'context_hash': 'VARCHAR(64)',
                                   'ingest_run_id': 'VARCHAR(64)',
                                   'source_detail': 'VARIANT',
                                   'created_at_utc': 'TIMESTAMP_NTZ'},
                                  ('feature_materialization_id', 'source_ordinal'))}


def test_metadata_schema_and_informational_keys(tables):
    writer_columns = {
        "QOE_LIVE_FEAT_MATERIALIZATION": MATERIALIZATION_COLUMN_TYPES,
        "QOE_LIVE_FEAT_SOURCE_LINEAGE": LINEAGE_COLUMN_TYPES,
    }
    for table, (expected_columns, expected_key) in METADATA_SCHEMA.items():
        columns, primary_key = tables[f"{NAMESPACE}.{table}"]
        assert list(writer_columns[table].items()) == list(expected_columns.items())
        assert list(columns) == list(writer_columns[table])
        assert columns == {name: (kind, True) for name, kind in writer_columns[table].items()}
        assert primary_key == expected_key
