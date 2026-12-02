import hashlib
import json
from datetime import datetime, timezone

import pytest

from observe_ingest.client import ObserveClient
from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.types import Window

BASE = "https://acme.observeinc.com"
PAGE = "/v1/meta/export/query/page"
CURSOR = "opaque-cursor"
WINDOW = Window(datetime(2026, 11, 18, 21, tzinfo=timezone.utc),
                datetime(2026, 11, 18, 21, 5, tzinfo=timezone.utc))


def next_link(offset=None, **extra):
    from urllib.parse import urlencode

    params = {"cursorId": CURSOR}
    if offset is not None:
        params["offset"] = offset
    params.update(extra)
    return BASE + PAGE + "?" + urlencode(params)


class Response:
    def __init__(self, status=200, raw=b"", headers=None, chunks=None):
        self.status_code = status
        self.raw = raw
        self.headers = headers or {}
        self.chunks = chunks
        self.closed = False

    @property
    def text(self):
        pytest.fail("paged export must stream, never response.text")

    def iter_content(self, chunk_size):
        assert chunk_size <= 65536
        yield from self.chunks if self.chunks is not None else [self.raw]

    def close(self):
        self.closed = True


def accepted(link=None):
    return Response(202, headers={"X-Observe-Cursor-Id": CURSOR,
                                  "X-Observe-Next-Page": link or next_link()})


def page(rows, total, offset=None, raw=None):
    headers = {"X-Observe-Total-Rows": str(total), "Content-Type": "application/x-ndjson"}
    if offset is not None:
        headers["X-Observe-Next-Page"] = next_link(offset)
    if raw is None:
        raw = b"".join(json.dumps({"a": row}).encode() + b"\n" for row in rows)
    return Response(200, raw, headers)


class Session:
    def __init__(self, responses):
        self.responses = iter(responses)
        self.calls = []

    def send(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        value = next(self.responses)
        if isinstance(value, Exception):
            raise value
        return value

    def post(self, url, **kwargs):
        return self.send("POST", url, **kwargs)

    def get(self, url, **kwargs):
        return self.send("GET", url, **kwargs)


def client(responses, **kwargs):
    session = Session(responses)
    sleeps = []
    kwargs.setdefault("read_timeout", 35)
    instance = ObserveClient(session, sleeps.append, kwargs.pop("base_url", BASE), "tenant", "secret", **kwargs)
    return instance, session, sleeps


def query(instance, **kwargs):
    return instance.query_dataset("41000008", WINDOW, "filter true", paginated=True,
                                  row_count=kwargs.pop("row_count", 100), page_size=kwargs.pop("page_size", 2),
                                  **kwargs)


def test_native_async_sequence_original_lines_and_terminal_receipt():
    raw = b'  {"a": "caf\xc3\xa9", "n":1.00} \n{"a":2}\n'
    responses = [accepted(), page([], 6, 2, raw), page([3, 4], 6, 4), page([5, 6], 6)]
    instance, session, sleeps = client(responses)
    pages = list(query(instance))
    assert len(pages) == 3
    assert pages[0][2] == ['  {"a": "café", "n":1.00} ', '{"a":2}']
    metadata = [json.loads(p[1]) for p in pages]
    assert [m["offset"] for m in metadata] == [0, 2, 4]
    assert [m["complete"] for m in metadata] == [False, False, True]
    assert [m["observed_rows"] for m in metadata] == [2, 4, 6]
    assert all(m["total_rows"] == 6 for m in metadata)
    assert len({m["query_scope_sha256"] for m in metadata}) == 1
    assert len({m["cursor_sha256"] for m in metadata}) == 1
    full = b"".join(line.encode() + b"\n" for _, _, lines in pages for line in lines)
    assert metadata[-1]["cumulative_payload_sha256"] == hashlib.sha256(full).hexdigest()
    assert metadata[0]["body_sha256"] == hashlib.sha256(raw).hexdigest()
    assert CURSOR not in "".join(p[1] for p in pages)
    assert [call[0] for call in session.calls] == ["POST", "GET", "GET", "GET"]
    submit = session.calls[0][2]
    assert submit["params"] == {"startTime": "2026-11-18T21:00:00Z", "endTime": "2026-11-18T21:05:00Z",
                                "paginate": "true"}
    assert submit["json"]["rowCount"] == "100"
    assert submit["json"]["query"]["stages"][0]["pipeline"] == "filter true"
    for index, (_, url, kwargs) in enumerate(session.calls):
        assert url == BASE + ("/v1/meta/export/query" if index == 0 else PAGE)
        assert kwargs["allow_redirects"] is False
        assert kwargs["stream"] is True
        assert kwargs["headers"]["Authorization"] == "Bearer tenant secret"
        if index:
            assert kwargs["params"] == {"cursorId": CURSOR, "offset": (index-1)*2, "numRows": 2}
    assert all(r.closed for r in responses)
    assert sleeps == []


@pytest.mark.parametrize("bad_link", [
    "https://foreign.observeinc.com" + PAGE + "?cursorId=" + CURSOR,
    "http://acme.observeinc.com" + PAGE + "?cursorId=" + CURSOR,
    "https://acme.observeinc.com:444" + PAGE + "?cursorId=" + CURSOR,
    "https://user@acme.observeinc.com" + PAGE + "?cursorId=" + CURSOR,
    BASE + "/v1/meta/export/query?cursorId=" + CURSOR,
    next_link() + "#fragment", next_link() + "&unapproved=1", next_link() + "&cursorId=second",
    next_link(cursorId="changed"), next_link(-1), next_link(2), next_link(numRows=0),
    next_link(numRows=100001), BASE + PAGE + "?offset=0", next_link() + "&offset=0&offset=0",
])
def test_rejects_unsafe_initial_next_link_before_any_get(bad_link):
    instance, session, _ = client([accepted(bad_link)])
    with pytest.raises(IngestError) as error:
        list(query(instance))
    assert error.value.error_class is ErrorClass.pagination
    assert len(session.calls) == 1


@pytest.mark.parametrize("bad_offset", [0, 1, 3])
def test_rejects_page_offset_gaps_duplicates_and_overlaps(bad_offset):
    instance, session, _ = client([accepted(), page([1, 2], 4, bad_offset)])
    with pytest.raises(IngestError) as error:
        list(query(instance))
    assert error.value.error_class is ErrorClass.pagination
    assert len(session.calls) == 2


@pytest.mark.parametrize("responses", [
    [page([1, 2], 4, 2), page([3, 4], 5)],
    [page([1], 4, 1)], [page([1, 2, 3], 4, 3)], [page([1, 2], 4)],
    [page([1, 2], 2, 2)], [page([1, 2], -1)],
    [Response(200, b'{"a":1}\n', {"Content-Type":"application/x-ndjson"})],
    [Response(200, b'{"a":1}\n', {"Content-Type":"text/csv", "X-Observe-Total-Rows":"1"})],
    [page([], 0, raw=b"invalid-json\n")], [page([], 0, raw=b"[]\n")],
    [page([], 0, raw=b'{"a":"\xff"}\n')],
])
def test_partial_or_inconsistent_pages_never_claim_complete(responses):
    instance, _, _ = client([accepted(), *responses])
    with pytest.raises(IngestError):
        list(query(instance))


def test_cap_is_ambiguous_without_matching_independent_count():
    for expected in [None, 1, 3]:
        instance, _, _ = client([accepted(), page([1, 2], 2)])
        with pytest.raises((IngestError, ValueError)):
            list(query(instance, row_count=2, expected_source_count=expected))
    instance, _, _ = client([accepted(), page([1, 2], 2)])
    metadata = json.loads(list(query(instance, row_count=2, expected_source_count=2))[-1][1])
    assert metadata["complete"] is True
    assert metadata["independent_source_count"] == 2


def test_empty_export_has_explicit_complete_receipt():
    instance, _, _ = client([accepted(), page([], 0)])
    pages = list(query(instance))
    assert pages[0][2] == []
    assert json.loads(pages[0][1])["complete"] is True


def test_202_retries_only_same_get_without_sleep_or_repeated_submit():
    pending = Response(202, headers={"X-Observe-Next-Page": next_link(0)})
    instance, session, sleeps = client([accepted(), pending, pending, page([1], 1)])
    assert len(list(query(instance))) == 1
    assert [c[0] for c in session.calls] == ["POST", "GET", "GET", "GET"]
    assert session.calls[1][2]["params"] == session.calls[2][2]["params"]
    assert sleeps == []


def test_hanging_202_request_bound():
    instance, session, sleeps = client([accepted(), *[Response(202)]*5])
    with pytest.raises(IngestError) as error:
        list(query(instance, max_http_requests=4))
    assert error.value.error_class is ErrorClass.pagination
    assert len(session.calls) == 4
    assert sleeps == []


def test_deadline_uses_monotonic_and_clips_request_timeout(monkeypatch):
    from observe_ingest import paginated_export

    tick = [0.0]
    monkeypatch.setattr(paginated_export.time, "monotonic", lambda: tick[0])
    instance, session, _ = client([accepted(), page([1, 2], 4, 2), page([3, 4], 4)])
    iterator = query(instance, deadline_seconds=2)
    first = next(iterator)
    assert json.loads(first[1])["complete"] is False
    assert session.calls[1][2]["timeout"] == (2, 2)
    tick[0] = 3
    with pytest.raises(IngestError) as error:
        next(iterator)
    assert error.value.error_class is ErrorClass.timeout
    assert len(session.calls) == 2


@pytest.mark.parametrize("status,error_class", [(206, ErrorClass.partial), (401, ErrorClass.auth),
                                                (403, ErrorClass.auth), (400, ErrorClass.other),
                                                (302, ErrorClass.other)])
@pytest.mark.parametrize("at_submit", [False, True])
def test_error_classification_and_response_close(status, error_class, at_submit):
    bad = Response(status)
    instance, session, _ = client([bad] if at_submit else [accepted(), bad])
    with pytest.raises(IngestError) as error:
        list(query(instance))
    assert error.value.error_class is error_class
    assert bad.closed
    assert len(session.calls) == (1 if at_submit else 2)


@pytest.mark.parametrize("status,header,delay", [(429, {"Retry-After":"2"}, 2), (500, {}, 1)])
def test_bounded_retries_reuse_get_and_honor_retry_after(status, header, delay):
    bad = Response(status, headers=header)
    instance, session, sleeps = client([accepted(), bad, page([1], 1)])
    list(query(instance))
    assert sleeps == [delay]
    assert [c[0] for c in session.calls] == ["POST", "GET", "GET"]
    assert bad.closed


@pytest.mark.parametrize("status,error_class", [(429, ErrorClass.rate_limit), (500, ErrorClass.other)])
def test_retry_attempts_bounded(status, error_class):
    instance, session, sleeps = client([accepted(), Response(status), Response(status)], max_retries=1)
    with pytest.raises(IngestError) as error:
        list(query(instance))
    assert error.value.error_class is error_class
    assert len(session.calls) == 3
    assert len(sleeps) == 1


def test_retry_after_beyond_remaining_deadline_fails_without_sleep():
    instance, _, sleeps = client([accepted(), Response(429, headers={"Retry-After":"3"})])
    with pytest.raises(IngestError) as error:
        list(query(instance, deadline_seconds=2))
    assert error.value.error_class is ErrorClass.timeout
    assert sleeps == []


def test_transport_does_not_leak_cursor_or_credentials_in_error():
    instance, _, _ = client([accepted(), RuntimeError("secret " + CURSOR)])
    with pytest.raises(IngestError) as error:
        list(query(instance))
    assert "secret" not in str(error.value)
    assert CURSOR not in str(error.value)


def test_stream_chunk_boundaries_and_original_unicode_line_separator():
    raw = '{"a":"café line"}\n'.encode()
    response = page([], 1)
    response.chunks = [raw[:10], raw[10:11], raw[11:]]
    instance, _, _ = client([accepted(), response])
    assert list(query(instance))[0][2] == [raw.decode().rstrip("\n")]


def test_stream_read_failure_closes_response_and_never_completes():
    response = page([1], 1)
    def broken(chunk_size):
        yield b'{"a":1}\n'
        raise TimeoutError("secret " + CURSOR)
    response.iter_content = broken
    instance, _, _ = client([accepted(), response])
    with pytest.raises(IngestError) as error:
        list(query(instance))
    assert error.value.error_class is ErrorClass.timeout
    assert "secret" not in str(error.value)
    assert response.closed


@pytest.mark.parametrize("kwargs", [{"row_count": 1000001}, {"row_count": 0}, {"row_count": True},
    {"page_size": 100001}, {"page_size": 0}, {"page_size": True}, {"max_http_requests": 0},
    {"max_http_requests": 1001}, {"deadline_seconds": 0}, {"deadline_seconds": float("inf")},
    {"deadline_seconds": 601}, {"expected_source_count": -1}])
def test_operator_bounds_fail_before_http(kwargs):
    instance, session, _ = client([])
    with pytest.raises(ValueError):
        list(query(instance, **kwargs))
    assert session.calls == []


def test_unknown_source_route_rejected_before_http():
    instance, session, _ = client([])
    with pytest.raises((ValueError, KeyError)):
        list(instance.query_dataset("123", WINDOW, "filter true", paginated=True, row_count=100, page_size=2))
    assert session.calls == []


def test_pagination_requires_explicit_cap_and_page_size_and_does_not_affect_legacy():
    instance, session, _ = client([])
    for options in [{}, {"row_count":100}, {"page_size":2}]:
        with pytest.raises(ValueError):
            list(instance.query_dataset("41000008", WINDOW, "filter true", paginated=True, **options))
    assert session.calls == []


@pytest.mark.parametrize("base_url", ["https://acme.observeinc.com:444", "https://user@acme.observeinc.com"])
def test_paged_origin_rejects_nonapproved_port_or_userinfo(base_url):
    instance, session, _ = client([], base_url=base_url)
    with pytest.raises(ValueError):
        list(query(instance))
    assert session.calls == []


def test_explicit_443_origin_is_retained_and_required_in_next_link():
    base = BASE + ":443"
    responses = [accepted(next_link().replace(BASE, base)), page([1], 1)]
    instance, session, _ = client(responses, base_url=base)
    assert len(list(query(instance))) == 1
    assert session.calls[1][1] == base + PAGE


@pytest.mark.parametrize("status,raw,headers", [
    (202, b"unexpected", {"X-Observe-Cursor-Id":CURSOR, "X-Observe-Next-Page":next_link()}),
    (200, b"", {}), (202, b"", {}),
    (202, b"", {"X-Observe-Cursor-Id":CURSOR}),
])
def test_initial_protocol_failures_close_response_without_get(status, raw, headers):
    response = Response(status, raw, headers)
    instance, session, _ = client([response])
    with pytest.raises(IngestError):
        list(query(instance))
    assert response.closed
    assert len(session.calls) == 1


@pytest.mark.parametrize("headers,raw", [
    ({"X-Observe-Next-Page":next_link(2)}, b""),
    ({"X-Observe-Next-Page":next_link().replace(BASE, "https://evil.example")}, b""),
    ({"X-Observe-Cursor-Id":"changed"}, b""), ({}, b"not empty"),
])
def test_pending_protocol_failure_never_changes_cursor_or_offset(headers, raw):
    response = Response(202, raw, headers)
    instance, session, _ = client([accepted(), response])
    with pytest.raises(IngestError):
        list(query(instance))
    assert len(session.calls) == 2
    assert response.closed


def test_page_bytes_bound_is_enforced_while_streaming(monkeypatch):
    from observe_ingest import paginated_export

    monkeypatch.setattr(paginated_export, "MAX_PAGE_BYTES", 8)
    response = page([12345], 1)
    instance, _, _ = client([accepted(), response])
    with pytest.raises(IngestError, match="bounded byte"):
        list(query(instance))
    assert response.closed


def test_caller_stopping_after_first_page_never_gets_false_complete_receipt():
    instance, session, _ = client([accepted(), page([1, 2], 4, 2), page([3, 4], 4)])
    iterator = query(instance)
    assert json.loads(next(iterator)[1])["complete"] is False
    iterator.close()
    assert len(session.calls) == 2


def test_error_retry_after_maximum_is_rejected_without_sleep():
    instance, _, sleeps = client([accepted(), Response(429, headers={"Retry-After":"61"})])
    with pytest.raises(IngestError) as error:
        list(query(instance))
    assert error.value.error_class is ErrorClass.rate_limit
    assert sleeps == []


def test_original_carriage_return_whitespace_is_not_normalized():
    raw = b'{"a":1} \r\n'
    instance, _, _ = client([accepted(), page([], 1, raw=raw)])
    assert list(query(instance))[0][2] == ['{"a":1} \r']


@pytest.mark.parametrize("value", ["false", 1, None])
def test_pagination_flag_must_be_boolean(value):
    instance, session, _ = client([])
    with pytest.raises(ValueError):
        list(instance.query_dataset("41000008", WINDOW, "filter true", paginated=value))
    assert session.calls == []


@pytest.mark.parametrize("link", ["https://[bad", BASE + ":notaport" + PAGE + "?cursorId=" + CURSOR])
def test_malformed_next_url_is_classified_as_pagination_without_uri_detail(link):
    instance, _, _ = client([accepted(link)])
    with pytest.raises(IngestError) as error:
        list(query(instance))
    assert error.value.error_class is ErrorClass.pagination
    assert CURSOR not in str(error.value)


def test_cursor_metadata_is_typed_and_fits_existing_varchar_1024():
    from observe_ingest.paginated_export import CursorPageMetadata

    instance, _, _ = client([accepted(), page([1, 2], 4, 2), page([3, 4], 4)])
    for _, cursor_metadata, _ in query(instance):
        typed = CursorPageMetadata(**json.loads(cursor_metadata))
        assert typed.to_cursor() == cursor_metadata
        assert len(cursor_metadata) <= 1024
        assert typed.cursor_sha256 == hashlib.sha256(CURSOR.encode()).hexdigest()
    oversized = CursorPageMetadata(**{**json.loads(cursor_metadata), "version":"x"*1024})
    with pytest.raises(IngestError, match="metadata exceeds"):
        oversized.to_cursor()


def test_pagination_requires_longpoll_read_timeout_without_silent_override():
    instance, session, _ = client([], read_timeout=30)
    with pytest.raises(ValueError, match="read_timeout"):
        list(query(instance))
    assert session.calls == []


def test_cooperative_deadline_detects_overrun_inside_chunk_before_yield(monkeypatch):
    from observe_ingest import paginated_export

    tick = [0.0]
    monkeypatch.setattr(paginated_export.time, "monotonic", lambda: tick[0])
    response = page([1], 1)
    def slow_chunk(chunk_size):
        tick[0] = 4.0
        yield b'{"a":1}\n'
    response.iter_content = slow_chunk
    instance, session, _ = client([accepted(), response])
    with pytest.raises(IngestError) as error:
        next(query(instance, deadline_seconds=1))
    assert error.value.error_class is ErrorClass.timeout
    assert tick[0] > 1
    assert len(session.calls) == 2
    assert response.closed
