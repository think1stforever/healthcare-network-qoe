import hashlib
import json

import pytest

from observe_ingest.live_notebook import parse_live_config
from observe_ingest.live_window_export import (
    MAX_WINDOW_RAW_MEMBERS,
    WINDOW_RAW_KIND,
    build_window_export,
    build_window_proof_pieces,
    window_native_member_proof_sql,
    window_raw_receipt_hash,
)
from observe_ingest.native_raw_proof import FIELDS
from tests.test_cursor_parent import ORIGIN, START, config_for, payload


def expected_member(key: str, suffix: str) -> dict:
    row = {
        "landing_key": key,
        "payload_hash": hashlib.sha256(suffix.encode()).hexdigest(),
        "source_dataset_id": "41000008",
        "source_dataset_label": None,
        "source_event_time": None,
        "source_event_time_status": "missing",
        "request_window_start": START,
        "request_window_end": START,
        "schema_hash": hashlib.sha256((suffix + "schema").encode()).hexdigest(),
        "manifest_version": "test-version",
        "route_id": "41000008",
        "incident_id": None,
        "scope_hash": hashlib.sha256(b"scope").hexdigest(),
        "scope_version": "test-version",
        "scope_kind": "all_reference",
        "context_hash": hashlib.sha256(b"context").hexdigest(),
        "source_event_key": None,
    }
    assert tuple(sorted(row)) == FIELDS
    return row


def test_window_kind_is_explicit_opt_in_and_default_pagination_unchanged():
    old = config_for()
    assert old.pagination_kind is None
    assert old.pagination.page_size == 2

    raw = {
        "route_id": "41000008",
        "bootstrap_start": "2026-11-18T00:00:00Z",
        "processing_delay_seconds": 300,
        "repair_horizon_seconds": 0,
        "max_catchup_buckets": 1,
        "max_repair_buckets": 0,
        "scheduler_owner": "manual-approved-owner",
        "export_row_limit": 1000,
        "scope_snapshot": {
            "snapshot_id": "reviewed", "captured_at_utc": "2026-11-18T00:00:00Z",
            "observe_tenant_id": "000000000000", "sites": [], "sources": [],
            "explicit_mappings": [], "scope_kind": "all_reference",
        },
        "proof_algorithm": "native_member_digest_v1",
        "pagination": {"row_count": 7, "page_size": 2, "deadline_seconds": 120,
                        "max_http_requests": 20},
        "pagination_kind": WINDOW_RAW_KIND,
    }
    config = parse_live_config(json.dumps(raw))
    assert config.pagination_kind == WINDOW_RAW_KIND
    changed = dict(raw)
    changed["pagination_kind"] = "unknown"
    with pytest.raises(ValueError):
        parse_live_config(json.dumps(changed))
    changed = dict(raw)
    changed.pop("pagination")
    with pytest.raises(ValueError):
        parse_live_config(json.dumps(changed))


def test_piece_partition_is_sorted_input_derived_and_never_exceeds_100k():
    members = {f"{index:064x}": expected_member(f"{index:064x}", str(index))
               for index in range(100_001)}
    pieces = build_window_proof_pieces(members)
    assert len(pieces) == 2
    assert [piece["member_count"] for piece in pieces] == [100_000, 1]
    assert pieces[0]["first_landing_key"] == "0" * 64
    assert pieces[0]["last_landing_key"] == f"{99_999:064x}"
    assert pieces[1]["first_landing_key"] == pieces[1]["last_landing_key"] == f"{100_000:064x}"
    assert pieces[0]["last_landing_key"] < pieces[1]["first_landing_key"]
    assert [piece["piece_index"] for piece in pieces] == [0, 1]
    assert all(len(piece["piece_id"]) == 64 for piece in pieces)
    assert MAX_WINDOW_RAW_MEMBERS == 1_000_000


def test_window_export_keeps_source_occurrences_and_unique_members_distinct():
    members = {f"{index:064x}": expected_member(f"{index:064x}", str(index)) for index in range(3)}
    pages = [{
        "version": "observe-cursor-page-v1", "cursor_sha256": "a" * 64,
        "query_scope_sha256": "b" * 64, "page_index": 0, "offset": 0, "row_count": 4,
        "next_offset": None, "total_rows": 4, "observed_rows": 4, "complete": True,
        "body_sha256": "c" * 64, "cumulative_payload_sha256": "d" * 64,
        "independent_source_count": None, "source_row_cap": 7, "requested_page_size": 4,
        "http_request_count": 2,
    }]
    from observe_ingest.paginated_export import build_paginated_request
    from observe_ingest.types import Window

    _, _, query_hash = build_paginated_request(
        ORIGIN, "41000008", Window(START, START.replace(minute=5)), "filter true", 7,
    )
    pages[0]["query_scope_sha256"] = query_hash
    metadata = build_window_export(pages, members, export_row_count=4)
    assert metadata["export_row_count"] == 4
    assert metadata["unique_member_count"] == 3
    assert metadata["duplicate_count"] == 1
    assert sum(piece["member_count"] for piece in metadata["proof_pieces"]) == 3
    assert window_raw_receipt_hash(metadata) == hashlib.sha256(
        json.dumps(metadata, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                   allow_nan=False).encode("utf-8")
    ).hexdigest()


def test_empty_window_has_no_fake_proof_piece():
    pages = [{
        "version": "observe-cursor-page-v1", "cursor_sha256": "a" * 64,
        "query_scope_sha256": "b" * 64, "page_index": 0, "offset": 0, "row_count": 0,
        "next_offset": None, "total_rows": 0, "observed_rows": 0, "complete": True,
        "body_sha256": "c" * 64, "cumulative_payload_sha256": hashlib.sha256(b"").hexdigest(),
        "independent_source_count": None, "source_row_cap": 7, "requested_page_size": 2,
        "http_request_count": 2,
    }]
    from observe_ingest.paginated_export import build_paginated_request
    from observe_ingest.types import Window

    _, _, query_hash = build_paginated_request(
        ORIGIN, "41000008", Window(START, START.replace(minute=5)), "filter true", 7,
    )
    pages[0]["query_scope_sha256"] = query_hash
    metadata = build_window_export(pages, {}, export_row_count=0)
    assert metadata["proof_piece_count"] == 0
    assert metadata["proof_pieces"] == []
    assert metadata["unique_member_count"] == metadata["duplicate_count"] == 0


def test_grouped_sql_caps_actual_rows_before_digest_and_reports_overflow():
    sql = window_native_member_proof_sql()
    upper = sql.upper()
    assert "ROW_NUMBER()" in upper
    assert "J.ACTUAL_ORDINAL <= 100000" in upper
    assert "ACTUAL_ROW_COUNT" in upper
    assert "OVERFLOW_COUNT" in upper
    assert "UNASSIGNED_MEMBER_COUNT" in upper
    assert "LISTAGG" in upper
    assert "ROW_NUMBER()" in upper[:upper.index("LISTAGG")]
    digest_input_sql = upper[upper.index("DIGEST_INPUTS AS ("):upper.index("), PIECE_HASHES AS (")]
    assert "ACTUAL_ORDINAL <= 100000" in digest_input_sql
    assert "LANDING_MATCH_COUNT = 1" in digest_input_sql
    assert "HAVING" not in digest_input_sql
    assert "COALESCE(M.ACTUAL_ROW_COUNT, 0) <> P.EXPECTED_MEMBER_COUNT" in upper
    assert "M.ACTUAL_MEMBER_COUNT" not in upper
    assert "JOINED_COUNTS AS (" in upper
    joined_counts = upper[upper.index("JOINED_COUNTS AS ("):upper.index("), PIECE_RESULTS AS (")]
    assert "FROM JOINED_ALL" in joined_counts
    assert "COALESCE(COUNT_IF(" in upper
    assert "EXPECTED_PIECES AS (" in upper


def test_window_client_preserves_transport_body_hash_as_attestation_not_rejoined_hash():
    from observe_ingest.live_window_export import WindowCursorClient
    from observe_ingest.paginated_export import CursorPageMetadata

    config = config_for()
    source = payload("a")
    line = json.dumps(source, separators=(",", ":"))
    exact_body = (line + "\r\n").encode("utf-8")
    cumulative = hashlib.sha256(line.encode("utf-8") + b"\n").hexdigest()
    from observe_ingest.paginated_export import build_paginated_request
    from observe_ingest.types import Window

    source_window = Window(START, START.replace(minute=5))
    _, _, query_hash = build_paginated_request(
        ORIGIN, config.route_id, source_window, "filter true", config.pagination.row_count,
    )
    page = CursorPageMetadata(
        version="observe-cursor-page-v1", cursor_sha256=hashlib.sha256(b"fixed-cursor").hexdigest(),
        query_scope_sha256=query_hash, page_index=0, offset=0, row_count=1,
        next_offset=None, total_rows=1, observed_rows=1, complete=True,
        body_sha256=hashlib.sha256(exact_body).hexdigest(), cumulative_payload_sha256=cumulative,
        independent_source_count=None, source_row_cap=7, requested_page_size=2, http_request_count=2,
    )

    class Raw:
        _configured_base_url = ORIGIN
        def query_dataset(self, *args, **kwargs):
            yield 0, page.to_cursor(), [line]

    from observe_ingest.live_runtime import BucketWork, ProgressIdentity

    window_work = BucketWork(ProgressIdentity(config.route_id, config.manifest.scope_hash, config.manifest.version),
                             "cycle", "run", source_window, source_window, "forward")
    wrapped = WindowCursorClient(Raw(), config, window_work)
    result = list(wrapped.query_dataset(config.route_id, source_window, "filter true", manifest=config.manifest))
    assert result[0][2] == [line]
    assert wrapped.pages[0]["body_sha256"] == hashlib.sha256(exact_body).hexdigest()
    assert wrapped.pages[0]["body_sha256"] != hashlib.sha256(line.encode() + b"\n").hexdigest()


def test_window_cursor_records_only_initial_paginated_source_post_start():
    from datetime import datetime, timezone

    from observe_ingest.client import ObserveClient
    from observe_ingest.live_runtime import BucketWork, ProgressIdentity
    from observe_ingest.live_window_export import WindowCursorClient
    from observe_ingest.types import Window
    from tests.test_paginated_client import Response, Session

    config = config_for("41000013")
    source_window = Window(START, START.replace(minute=5))
    cursor = "window-cursor"
    next_page = f"{ORIGIN}/v1/meta/export/query/page?cursorId={cursor}&offset=0&numRows={config.pagination.page_size}"
    responses = [
        Response(500),
        Response(202, headers={"X-Observe-Cursor-Id": cursor, "X-Observe-Next-Page": next_page}),
        Response(202, headers={"X-Observe-Next-Page": next_page}),
        Response(200, b'{"row":1}\n', {
            "X-Observe-Cursor-Id": cursor,
            "X-Observe-Total-Rows": "1",
            "Content-Type": "application/x-ndjson",
        }),
    ]

    class TimedSession(Session):
        def __init__(self, queued):
            super().__init__(queued)
            self.started_at = []

        def send(self, method, url, **kwargs):
            self.started_at.append(datetime.now(timezone.utc))
            return super().send(method, url, **kwargs)

    session = TimedSession(responses)
    client = ObserveClient(session, lambda _: None, ORIGIN, "tenant", "offline-test",
                           row_count=config.export_row_limit, read_timeout=35)
    request_starts = []
    client.set_request_started_callback(request_starts.append)
    work = BucketWork(
        ProgressIdentity(config.route_id, config.manifest.scope_hash, config.manifest.version),
        "cycle", "attempt", source_window, source_window, "priority",
    )
    wrapped = WindowCursorClient(client, config, work)

    pages = list(wrapped.query_dataset(config.route_id, source_window, config.manifest.approved_filter,
                                       manifest=config.manifest))

    assert len(pages) == 1
    assert pages[0][2] == ['{"row":1}']
    assert [call[0] for call in session.calls] == ["POST", "POST", "GET", "GET"]
    assert len(request_starts) == 1
    assert request_starts[0].tzinfo == timezone.utc
    assert request_starts[0] <= session.started_at[0]
    assert all(response.closed for response in responses)


def test_paginated_transport_error_remains_primary_when_start_marker_fails():
    from datetime import timezone

    from observe_ingest.client import ObserveClient
    from observe_ingest.errors import ErrorClass, IngestError
    from observe_ingest.live_runtime import BucketWork, ProgressIdentity
    from observe_ingest.live_window_export import WindowCursorClient
    from observe_ingest.types import Window
    from tests.test_paginated_client import Session

    config = config_for("41000013")
    source_window = Window(START, START.replace(minute=5))
    client = ObserveClient(Session([RuntimeError("offline transport")]), lambda _: None, ORIGIN,
                           "tenant", "offline-test", row_count=config.export_row_limit, read_timeout=35)
    callback_attempts = []

    def fail_marker(started_at):
        callback_attempts.append(started_at)
        raise RuntimeError("local persistence failed")

    client.set_request_started_callback(fail_marker)
    work = BucketWork(
        ProgressIdentity(config.route_id, config.manifest.scope_hash, config.manifest.version),
        "cycle", "attempt", source_window, source_window, "priority",
    )
    wrapped = WindowCursorClient(client, config, work)

    with pytest.raises(IngestError) as error:
        list(wrapped.query_dataset(config.route_id, source_window, config.manifest.approved_filter,
                                   manifest=config.manifest))

    assert error.value.error_class is ErrorClass.other
    assert len(callback_attempts) == 1
    assert callback_attempts[0].tzinfo == timezone.utc


def test_paginated_response_marker_failure_closes_response_before_propagating():
    from observe_ingest.client import ObserveClient
    from observe_ingest.live_runtime import BucketWork, ProgressIdentity
    from observe_ingest.live_window_export import WindowCursorClient
    from observe_ingest.types import Window
    from tests.test_paginated_client import Response, Session

    config = config_for("41000013")
    source_window = Window(START, START.replace(minute=5))
    cursor = "window-cursor"
    next_page = f"{ORIGIN}/v1/meta/export/query/page?cursorId={cursor}&offset=0&numRows={config.pagination.page_size}"
    response = Response(202, headers={"X-Observe-Cursor-Id": cursor, "X-Observe-Next-Page": next_page})
    session = Session([response])
    client = ObserveClient(session, lambda _: None, ORIGIN, "tenant", "offline-test",
                           row_count=config.export_row_limit, read_timeout=35)
    callback_attempts = []

    def fail_marker(started_at):
        callback_attempts.append(started_at)
        raise RuntimeError("local persistence failed")

    client.set_request_started_callback(fail_marker)
    work = BucketWork(
        ProgressIdentity(config.route_id, config.manifest.scope_hash, config.manifest.version),
        "cycle", "attempt", source_window, source_window, "priority",
    )
    wrapped = WindowCursorClient(client, config, work)

    with pytest.raises(RuntimeError, match="local persistence failed"):
        list(wrapped.query_dataset(config.route_id, source_window, config.manifest.approved_filter,
                                   manifest=config.manifest))

    assert len(callback_attempts) == 1
    assert response.closed
    assert [call[0] for call in session.calls] == ["POST"]


def test_paginated_timeout_preserves_transport_error_when_start_marker_fails():
    from observe_ingest.client import ObserveClient
    from observe_ingest.errors import ErrorClass, IngestError
    from observe_ingest.live_runtime import BucketWork, ProgressIdentity
    from observe_ingest.live_window_export import WindowCursorClient
    from observe_ingest.types import Window
    from tests.test_paginated_client import Session

    config = config_for("41000013")
    source_window = Window(START, START.replace(minute=5))
    session = Session([TimeoutError("offline timeout")])
    client = ObserveClient(session, lambda _: None, ORIGIN, "tenant", "offline-test",
                           row_count=config.export_row_limit, read_timeout=35)
    callback_attempts = []

    def fail_marker(started_at):
        callback_attempts.append(started_at)
        raise RuntimeError("local persistence failed")

    client.set_request_started_callback(fail_marker)
    work = BucketWork(
        ProgressIdentity(config.route_id, config.manifest.scope_hash, config.manifest.version),
        "cycle", "attempt", source_window, source_window, "priority",
    )
    wrapped = WindowCursorClient(client, config, work)

    with pytest.raises(IngestError) as error:
        list(wrapped.query_dataset(config.route_id, source_window, config.manifest.approved_filter,
                                   manifest=config.manifest))

    assert error.value.error_class is ErrorClass.timeout
    assert len(callback_attempts) == 1
    assert [call[0] for call in session.calls] == ["POST"]
