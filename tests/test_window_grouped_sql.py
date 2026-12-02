import sqlite3

import pytest

from observe_ingest.live_window_export import MAX_MEMBERS, window_native_member_proof_sql


def _cte(sql, name, next_name):
    upper = sql.upper()
    start = upper.index(f"{name.upper()} AS (") + len(name) + 5
    end = upper.index(f"), {next_name.upper()} AS (", start)
    return upper[start:end]


def test_grouped_sql_binds_typed_cte_columns_and_separates_uncapped_counts_from_digest_cap():
    context_predicate = (
        "L.SCOPE_VERSION IS NOT DISTINCT FROM %(scope_version)s "
        "AND L.CONTEXT_HASH IS NOT DISTINCT FROM %(context_hash)s"
    )
    sql = window_native_member_proof_sql(context_predicate)
    joined_all = _cte(sql, "joined_all", "ranked")
    digest_inputs = _cte(sql, "digest_inputs", "piece_hashes")
    member_counts = _cte(sql, "member_counts", "joined_counts")
    joined_counts = _cte(sql, "joined_counts", "piece_results")
    missing_pieces = _cte(sql, "missing_pieces", "conflicts")
    proof_summary = sql.upper().split("), PROOF_SUMMARY AS (", 1)[1].split("\n)\nSELECT", 1)[0]

    assert "FROM ASSIGNED_MEMBERS M LEFT JOIN HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_RAW_LANDING L" in joined_all
    assert "ON L.LANDING_KEY = M.MEMBER_LANDING_KEY" in joined_all
    assert "QUALIFY" not in joined_all
    assert "COUNT(*) AS ACTUAL_ROW_COUNT" in member_counts
    assert "FROM JOINED_ALL" in joined_counts
    assert "QUALIFY" not in joined_counts
    assert "J.ACTUAL_ORDINAL <= 100000" in digest_inputs
    assert "J.LANDING_MATCH_COUNT = 1" in digest_inputs
    assert "FROM RANKED J" in digest_inputs
    assert "LISTAGG(ROW_DIGEST, '')" in _cte(sql, "piece_hashes", "member_counts")
    assert "FROM DIGEST_INPUTS" in _cte(sql, "piece_hashes", "member_counts")
    assert "M.ACTUAL_ROW_COUNT" in missing_pieces
    assert "M.ACTUAL_MEMBER_COUNT" not in missing_pieces
    assert "COALESCE(COUNT_IF(" in missing_pieces
    assert "COALESCE(COUNT_IF(" in proof_summary
    assert "L.SCOPE_VERSION IS NOT DISTINCT FROM %(SCOPE_VERSION)S" in sql.upper()
    assert "L.CONTEXT_HASH IS NOT DISTINCT FROM %(CONTEXT_HASH)S" in sql.upper()
    member_count_sql = _cte(sql, "member_counts", "joined_counts")
    assert "MIN(MEMBER_LANDING_KEY) AS ACTUAL_FIRST_LANDING_KEY" in member_count_sql
    assert "MAX(MEMBER_LANDING_KEY) AS ACTUAL_LAST_LANDING_KEY" in member_count_sql
    assert "R.ACTUAL_FIRST_LANDING_KEY" in sql.upper()
    assert "R.ACTUAL_LAST_LANDING_KEY" in sql.upper()
    assert f"ACTUAL_ORDINAL <= {MAX_MEMBERS}" in digest_inputs


def _typed_count_fixture(member_keys, landing_keys, *, piece=None):
    connection = sqlite3.connect(":memory:")
    connection.executescript("""
        CREATE TABLE expected_pieces (
            piece_index INTEGER NOT NULL,
            first_landing_key TEXT NOT NULL,
            last_landing_key TEXT NOT NULL,
            expected_member_count INTEGER NOT NULL
        );
        CREATE TABLE members (ingest_run_id TEXT NOT NULL, landing_key TEXT NOT NULL);
        CREATE TABLE landing (landing_key TEXT NOT NULL, run_id TEXT NOT NULL);
    """)
    if piece is not None:
        connection.execute("INSERT INTO expected_pieces VALUES (?, ?, ?, ?)", piece)
    connection.executemany("INSERT INTO members VALUES (?, ?)", (("run", key) for key in member_keys))
    connection.executemany("INSERT INTO landing VALUES (?, ?)", ((key, "landing-run") for key in landing_keys))
    result = connection.execute("""
        WITH assigned_members AS (
            SELECT M.landing_key AS member_landing_key, P.piece_index
            FROM members M LEFT JOIN expected_pieces P
              ON M.landing_key >= P.first_landing_key AND M.landing_key <= P.last_landing_key
            WHERE M.ingest_run_id = 'run'
        ), joined_all AS (
            SELECT M.member_landing_key, M.piece_index, L.run_id AS landing_run_id,
                COUNT(L.landing_key) OVER (PARTITION BY M.member_landing_key) AS landing_match_count
            FROM assigned_members M LEFT JOIN landing L ON L.landing_key = M.member_landing_key
        ), ranked AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY piece_index
                ORDER BY member_landing_key, landing_run_id) AS actual_ordinal
            FROM joined_all WHERE piece_index IS NOT NULL
        ), digest_inputs AS (
            SELECT piece_index, member_landing_key FROM ranked
            WHERE actual_ordinal <= 100000 AND landing_match_count = 1
        ), member_counts AS (
            SELECT piece_index, COUNT(*) AS actual_row_count,
                COUNT(DISTINCT member_landing_key) AS unique_member_count
            FROM assigned_members WHERE piece_index IS NOT NULL GROUP BY piece_index
        ), joined_counts AS (
            SELECT piece_index, COUNT(*) AS actual_joined_row_count
            FROM joined_all WHERE piece_index IS NOT NULL GROUP BY piece_index
        ), missing_pieces AS (
            SELECT COALESCE(SUM(CASE WHEN COALESCE(M.actual_row_count, 0) <> P.expected_member_count
                THEN 1 ELSE 0 END), 0) AS missing_piece_count
            FROM expected_pieces P LEFT JOIN member_counts M USING (piece_index)
        ), proof_summary AS (
            SELECT COALESCE(SUM(CASE WHEN actual_member_count > 100000 OR actual_joined_row_count > 100000
                THEN 1 ELSE 0 END), 0) AS overflow_count
            FROM (
                SELECT P.piece_index, COALESCE(M.actual_row_count, 0) AS actual_member_count,
                    COALESCE(J.actual_joined_row_count, 0) AS actual_joined_row_count
                FROM expected_pieces P LEFT JOIN member_counts M USING (piece_index)
                LEFT JOIN joined_counts J USING (piece_index)
            )
        )
        SELECT
            (SELECT COUNT(*) FROM members) AS actual_row_count,
            (SELECT COUNT(DISTINCT landing_key) FROM members) AS unique_member_count,
            (SELECT COUNT(*) FROM digest_inputs) AS digest_input_count,
            missing_piece_count, overflow_count
        FROM missing_pieces CROSS JOIN proof_summary
    """).fetchone()
    connection.close()
    return result


def test_typed_cte_fixture_keeps_truthful_counts_and_detects_one_row_overflow():
    keys = [f"{index:064x}" for index in range(100_001)]
    fixture = _typed_count_fixture(keys, keys, piece=(0, keys[0], keys[-1], 100_000))
    assert fixture == (100_001, 100_001, 100_000, 1, 1)


def test_typed_cte_fixture_coalesces_empty_aggregate_counts_to_zero():
    assert _typed_count_fixture([], [], piece=None) == (0, 0, 0, 0, 0)


def test_cold_page_request_count_is_checked_against_persisted_policy():
    from types import SimpleNamespace

    from observe_ingest.live_window_export import validate_window_page_source_bound

    policy = SimpleNamespace(row_count=100, page_size=10, max_http_requests=4, deadline_seconds=60)
    pages = [{"http_request_count": 4}]
    validate_window_page_source_bound(policy, pages)
    with pytest.raises(ValueError, match="persisted source policy"):
        validate_window_page_source_bound(policy, [{"http_request_count": 5}])


def test_actual_piece_verifier_rejects_resealed_extrema_with_same_count_and_digest():
    from observe_ingest.live_window_export import _verify_actual_window_piece, build_window_proof_pieces
    from tests.test_window_raw_export import expected_member

    keys = ["0" * 63 + "1", "0" * 63 + "2"]
    members = {key: expected_member(key, key) for key in keys}
    piece = build_window_proof_pieces(members)[0]
    _verify_actual_window_piece(piece, members)
    widened = {**piece, "first_landing_key": "0" * 63}
    with pytest.raises(ValueError, match="exact extrema"):
        _verify_actual_window_piece(widened, members)
