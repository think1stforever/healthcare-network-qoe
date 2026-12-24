import pytest

from observe_ingest.event_compact_sql import (
    EVENT_COMPACT_CONTEXT_FIELDS,
    EVENT_COMPACT_ROW_FIELDS,
    EVENT_COMPACT_STAGE_COLUMNS,
    build_event_compact_member_insert,
    build_event_compact_stage_create,
    build_event_compact_stage_insert,
)


def test_stage_create_clones_landing_shape_and_adds_compact_metadata():
    sql = build_event_compact_stage_create("TELEMETRY_STG", "RAW_LANDING", "EVENT_STAGE")

    assert sql.startswith("CREATE TEMPORARY TABLE TELEMETRY_STG.EVENT_STAGE AS SELECT landing.*")
    assert "FROM TELEMETRY_STG.RAW_LANDING AS landing WHERE 1 = 0" in sql
    assert "landing.*" in sql
    for column in ("batch_sequence", "source_payload_json", "source_event_key", "source_ordinal"):
        assert f"AS {column}" in sql


def test_stage_insert_explicitly_routes_context_rows_and_original_payload():
    sql = build_event_compact_stage_insert("TELEMETRY_STG", "EVENT_STAGE")
    columns = ", ".join(EVENT_COMPACT_STAGE_COLUMNS)

    assert f"INSERT INTO TELEMETRY_STG.EVENT_STAGE ({columns})" in sql
    assert "SELECT *" not in sql
    assert 'FROM (SELECT PARSE_JSON(%(batch_json)s) AS envelope) AS batch' in sql
    assert 'LATERAL FLATTEN(INPUT => batch.envelope:"rows") AS f' in sql
    for column in EVENT_COMPACT_CONTEXT_FIELDS:
        assert f'batch.envelope:"context":"{column}"' in sql
    for column in EVENT_COMPACT_ROW_FIELDS:
        assert f'f.value:"{column}"' in sql
    assert 'PARSE_JSON(f.value:"source_payload_json"::VARCHAR) AS raw_payload' in sql
    assert (
        'CASE WHEN IS_NULL_VALUE(f.value:"source_payload_json") THEN NULL::VARCHAR '
        'ELSE f.value:"source_payload_json"::VARCHAR END AS source_payload_json'
    ) in sql
    assert (
        'CASE WHEN IS_NULL_VALUE(f.value:"source_event_key") THEN NULL::VARCHAR '
        'ELSE f.value:"source_event_key"::VARCHAR END AS source_event_key'
    ) in sql
    assert 'TRY_TO_NUMBER(f.value:"source_ordinal"::VARCHAR) AS source_ordinal' in sql
    assert "%(batch_sequence)s AS batch_sequence" in sql


def test_member_insert_selects_and_deduplicates_from_current_stage():
    sql = build_event_compact_member_insert("TELEMETRY_STG", "RAW_MEMBER", "EVENT_STAGE")

    assert "INSERT INTO TELEMETRY_STG.RAW_MEMBER" in sql
    assert "SELECT run_id, landing_key, payload_hash, source_event_key, source_payload_json" in sql
    assert "FROM TELEMETRY_STG.EVENT_STAGE" in sql
    assert (
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY landing_key ORDER BY "
        "source_ordinal, batch_sequence, page_index, retrieval_time) = 1"
    ) in sql
    assert "WHERE" not in sql
    assert "%(run_id)s" not in sql
    assert "RAW_LANDING" not in sql


@pytest.mark.parametrize(
    "builder,args",
    [
        (build_event_compact_stage_create, ("STG;DROP", "RAW_LANDING", "EVENT_STAGE")),
        (build_event_compact_stage_create, ("STG", "RAW;DROP", "EVENT_STAGE")),
        (build_event_compact_stage_create, ("STG", "RAW_LANDING", "EVENT;DROP")),
        (build_event_compact_stage_insert, ("STG;DROP", "EVENT_STAGE")),
        (build_event_compact_stage_insert, ("STG", "EVENT;DROP")),
        (build_event_compact_member_insert, ("STG;DROP", "RAW_MEMBER", "EVENT_STAGE")),
        (build_event_compact_member_insert, ("STG", "MEMBER;DROP", "EVENT_STAGE")),
        (build_event_compact_member_insert, ("STG", "RAW_MEMBER", "EVENT;DROP")),
    ],
)
def test_all_builders_reject_unsafe_identifiers(builder, args):
    with pytest.raises(ValueError):
        builder(*args)
