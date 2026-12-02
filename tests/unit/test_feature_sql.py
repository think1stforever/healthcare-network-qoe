from observe_ingest.snowflake_sql import (
    FEATURE_LINEAGE_COLUMNS,
    build_feature_batch_merge,
    build_feature_lineage_merge,
    build_feature_stage_create,
    build_feature_stage_drop,
    build_feature_stage_insert,
)


def test_feature_stage_insert_binds_json_and_sequence_with_typed_fields():
    sql = build_feature_stage_insert(
        ("incident_id", "tick_end_utc", "source_dataset_ids", "source_family", "reporters_24h", "prefix_counts"),
        "QOE_FEATURE_STAGE_FIXTURE",
    )

    assert sql.startswith("INSERT INTO STG_OBSERVE.QOE_FEATURE_STAGE_FIXTURE")
    assert "::TIMESTAMP_NTZ" in sql
    assert "::ARRAY" in sql
    assert "::NUMBER" in sql
    assert 'f.value:"prefix_counts"' in sql
    assert "PARSE_JSON(%(batch_json)s)" in sql
    assert "%(batch_sequence)s" in sql


def test_feature_merge_keys_on_full_contract_pk_and_only_selected_stage_batch():
    columns = (
        "incident_id", "edge_id", "bucket_end_utc", "replay_mode", "feature_version",
        "scope_hash", "context_hash", "feature_materialization_id", "created_at_utc", "age_s",
    )
    keys = columns[:8]
    sql = build_feature_batch_merge("QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M", columns, keys, "QOE_FEATURE_STAGE_FIXTURE")

    assert "FROM STG_OBSERVE.QOE_FEATURE_STAGE_FIXTURE WHERE batch_sequence = %(batch_sequence)s" in sql
    assert "QUALIFY ROW_NUMBER() OVER (PARTITION BY incident_id, edge_id" in sql
    assert all(f"tgt.{key} IS NOT DISTINCT FROM src.{key}" in sql for key in keys)
    assert "WHEN MATCHED THEN UPDATE SET created_at_utc = src.created_at_utc, age_s = src.age_s" in sql
    assert "WHEN NOT MATCHED THEN INSERT" in sql


def test_feature_lineage_merge_includes_ordinal_and_variant_sidecar_metadata():
    sql = build_feature_lineage_merge()

    assert "source_ordinal" in FEATURE_LINEAGE_COLUMNS
    assert "source_detail" in FEATURE_LINEAGE_COLUMNS
    assert "PARSE_JSON(%(source_detail)s) AS source_detail" in sql
    assert "source_ordinal" in sql
    assert "source_detail = source.source_detail" in sql


def test_feature_stage_lifecycle_validates_identifiers():
    create = build_feature_stage_create("QOE_FEAT_SDWAN_PATH_5M", "QOE_FEATURE_STAGE_FIXTURE")
    drop = build_feature_stage_drop("QOE_FEATURE_STAGE_FIXTURE")

    assert create.startswith("CREATE TEMPORARY TABLE STG_OBSERVE.QOE_FEATURE_STAGE_FIXTURE")
    assert "FROM STG_OBSERVE.QOE_FEAT_SDWAN_PATH_5M" in create
    assert drop == "DROP TABLE IF EXISTS STG_OBSERVE.QOE_FEATURE_STAGE_FIXTURE"


def test_feature_row_set_verification_uses_canonical_select_and_order_independent_hash():
    from observe_ingest.snowflake_sql import (
        FEATURE_CANONICAL_ROW_EXPRESSIONS,
        FEATURE_ROW_SET_HASH_AGGREGATE,
        build_feature_row_set_verification_query,
    )

    queries = {
        table: build_feature_row_set_verification_query(table)
        for table in FEATURE_CANONICAL_ROW_EXPRESSIONS
    }
    assert "OBJECT_CONSTRUCT_KEEP_NULL('age_s', F.AGE_S" in queries[
        "QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M"
    ]
    assert all(
        expression in queries[table]
        for table, expression in FEATURE_CANONICAL_ROW_EXPRESSIONS.items()
    )
    assert all("F.FEATURE_MATERIALIZATION_ID = %(feature_materialization_id)s" in query
               for query in queries.values())
    assert all(
        "ARRAY_AGG(F.CANONICAL_ROW_JSON) WITHIN GROUP (ORDER BY F.CANONICAL_ROW_JSON)" in query
        for query in queries.values()
    )
    assert "SHA2('[]',256)" in FEATURE_ROW_SET_HASH_AGGREGATE
    assert all(FEATURE_ROW_SET_HASH_AGGREGATE in query for query in queries.values())


def test_materialization_merge_transitions_only_started_rows_and_directly_casts_variant():
    from observe_ingest.snowflake_sql import build_feature_materialization_merge

    sql = build_feature_materialization_merge()
    assert "WHEN MATCHED AND target.status = 'STARTED'" in sql
    assert "WHEN MATCHED THEN UPDATE" not in sql


def test_feature_json_projection_uses_failing_direct_type_casts():
    from observe_ingest.snowflake_sql import _feature_json_expr

    assert _feature_json_expr("tick_end_utc").endswith("::TIMESTAMP_NTZ")
    assert _feature_json_expr("n_success_polls").endswith("::NUMBER")
    assert _feature_json_expr("link_up").endswith("::BOOLEAN")


def test_loader_canonical_row_expressions_match_active_v2_validator():
    import re
    from pathlib import Path

    from observe_ingest.snowflake_sql import (
        FEATURE_CANONICAL_ROW_EXPRESSIONS,
        FEATURE_ROW_SET_HASH_AGGREGATE,
    )

    migration = Path(__file__).parents[2] / "db" / "migrations" / "R__QOE_V2_10_reference_governance.sql"
    source = migration.read_text()
    rows = source.splitlines()
    validator = {}
    for index, line in enumerate(rows):
        if "AS CANONICAL_ROW_JSON" not in line:
            continue
        table = re.search(r"FEATURE_TABLE='([^']+)'", rows[index + 1]).group(1)
        marker = "OBJECT_CONSTRUCT_KEEP_NULL("
        start = line.index(marker) + len(marker)
        depth = 1
        quote = None
        cursor = start
        while depth:
            character = line[cursor]
            if quote:
                if character == quote:
                    if cursor + 1 < len(line) and line[cursor + 1] == quote:
                        cursor += 1
                    else:
                        quote = None
            elif character in "'\"":
                quote = character
            elif character == "(":
                depth += 1
            elif character == ")":
                depth -= 1
            cursor += 1
        validator[table] = line[start:cursor - 1]
    assert FEATURE_CANONICAL_ROW_EXPRESSIONS == validator
    assert (
        FEATURE_ROW_SET_HASH_AGGREGATE
        == "COALESCE(SHA2(TO_VARCHAR(ARRAY_AGG(F.CANONICAL_ROW_JSON) "
        "WITHIN GROUP (ORDER BY F.CANONICAL_ROW_JSON)),256),SHA2('[]',256))"
    )


def test_variant_projection_turns_json_null_into_sql_null():
    from observe_ingest.snowflake_sql import _feature_json_expr

    assert _feature_json_expr("prefix_counts") == (
        'IFF(IS_NULL_VALUE(f.value:"prefix_counts"), NULL, f.value:"prefix_counts")'
    )


def test_canonical_row_expressions_cover_every_feature_contract_column():
    """Decision 122: a feature row hash covers every column a v2 stage may read."""
    import re
    from pathlib import Path

    from observe_ingest.snowflake_sql import FEATURE_CANONICAL_ROW_EXPRESSIONS

    migrations = Path(__file__).parents[2] / "db" / "migrations"
    ddl = "\n".join(path.read_text() for path in sorted(migrations.glob("V1.5*.sql")))
    columns: dict[str, set[str]] = {}
    for table, body in re.findall(r"CREATE TABLE IF NOT EXISTS (QOE_FEAT_\w+) \((.*?)\n\);", ddl, re.S):
        columns[table] = {
            line.split()[0].lower()
            for line in body.splitlines()
            if line.strip()
            and re.fullmatch(r"[A-Z0-9_]+", line.split()[0])
            and line.split()[0] not in {"CONSTRAINT", "PRIMARY"}
        }
    for table, column in re.findall(r"ALTER TABLE (QOE_FEAT_\w+)\s+ADD COLUMN IF NOT EXISTS (\w+)", ddl):
        columns[table].add(column.lower())

    for table, expression in FEATURE_CANONICAL_ROW_EXPRESSIONS.items():
        keys = re.findall(r"'([a-z0-9_]+)',\s*(?:F\.|IFF\()", expression)
        assert keys == sorted(keys), table
        assert set(keys) == columns[table] - {"created_at_utc"}, table
