from __future__ import annotations

import hashlib
import json
import math
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Iterator
from urllib.parse import parse_qsl, urljoin, urlsplit

from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.live_routes import get_live_route
from observe_ingest.types import Window

if TYPE_CHECKING:
    from observe_ingest.client import ObserveClient

PAGE_PATH = "/v1/meta/export/query/page"
MAX_PAGINATED_ROW_COUNT = 1_000_000
MAX_PAGE_SIZE = 100_000
MAX_PAGE_BYTES = 16 * 1024 * 1024
MAX_HTTP_REQUESTS = 1000
MAX_DEADLINE_SECONDS = 600.0


@dataclass(frozen=True)
class CursorPageMetadata:
    version: str
    cursor_sha256: str
    query_scope_sha256: str
    page_index: int
    offset: int
    row_count: int
    next_offset: int | None
    total_rows: int
    observed_rows: int
    complete: bool
    body_sha256: str
    cumulative_payload_sha256: str
    independent_source_count: int | None
    source_row_cap: int
    requested_page_size: int
    http_request_count: int

    def to_cursor(self) -> str:
        value = json.dumps(asdict(self), sort_keys=True, separators=(",", ":"))
        _require(len(value) <= 1024, "cursor metadata exceeds PAGE_CURSOR bound")
        return value



def _require(condition: bool, message: str) -> None:
    if not condition:
        raise IngestError(ErrorClass.pagination, message)


def _integer(value: Any, label: str) -> int:
    _require(isinstance(value, str) and value.isascii() and value.isdecimal(), "invalid " + label)
    return int(value)


def _origin(base_url: str) -> str:
    parsed = urlsplit(base_url)
    if (parsed.scheme != "https" or parsed.username is not None or parsed.password is not None
            or parsed.port not in (None, 443) or not parsed.hostname
            or not parsed.hostname.endswith(".observeinc.com")
            or parsed.path.strip("/") or parsed.query or parsed.fragment):
        raise ValueError("paginated export requires the approved HTTPS tenant origin on port 443")
    return "https://" + parsed.netloc


def _next_offset(value: str, origin: str, cursor: str, row_count: int) -> int:
    try:
        parsed = urlsplit(urljoin(origin, value))
        base = urlsplit(origin)
        safe_url = (parsed.scheme == base.scheme and parsed.hostname == base.hostname
                    and parsed.port == base.port and parsed.username is None and parsed.password is None
                    and parsed.path == PAGE_PATH and not parsed.fragment)
        pairs = parse_qsl(parsed.query, keep_blank_values=True, strict_parsing=True)
    except (ValueError, TypeError):
        raise IngestError(ErrorClass.pagination, "invalid next page URL") from None
    _require(safe_url, "unsafe next page URL")
    params = dict(pairs)
    _require(len(params) == len(pairs) and set(params) <= {"cursorId", "offset", "numRows"},
             "unexpected next page parameters")
    _require(params.get("cursorId") == cursor, "next page cursor changed or missing")
    offset = _integer(params.get("offset", "0"), "next page offset")
    _require(offset <= row_count, "next page offset exceeds source cap")
    if "numRows" in params:
        size = _integer(params["numRows"], "next page size")
        _require(0 < size <= MAX_PAGE_SIZE, "next page size exceeds page bound")
    return offset


def build_paginated_request(
    origin: str, dataset_id: str, window: Window, opal: str, row_count: int,
) -> tuple[dict[str, Any], dict[str, Any], str]:
    params = {"startTime": window.start.isoformat().replace("+00:00", "Z"),
              "endTime": window.end.isoformat().replace("+00:00", "Z"), "paginate": "true"}
    body = {"query": {"outputStage": "main", "stages": [{"stageID": "main",
            "input": [{"inputName": "src", "datasetId": dataset_id}], "pipeline": opal}]},
            "rowCount": str(row_count)}
    scope_hash = hashlib.sha256(json.dumps({"origin": origin, "params": params, "body": body},
                                         sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return params, body, scope_hash


class _PagedExport:
    def __init__(self, client: ObserveClient, origin: str, deadline_seconds: float, max_http_requests: int):
        self.client = client
        self.origin = origin
        self.deadline = time.monotonic() + deadline_seconds
        self.max_http_requests = max_http_requests
        self.http_requests = 0
        self.source_request_started = False

    def remaining(self) -> float:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise IngestError(ErrorClass.timeout, "paginated export deadline exceeded")
        return remaining

    def request(self, method: str, params: dict[str, Any], body: dict[str, Any] | None = None):
        attempts = 0
        while True:
            remaining = self.remaining()
            _require(self.http_requests < self.max_http_requests, "paginated export HTTP request bound reached")
            self.http_requests += 1
            kwargs = {
                "params": params,
                "headers": self.client._headers(),
                "timeout": (min(self.client._connect_timeout, remaining),
                            min(self.client._read_timeout, remaining)),
                "allow_redirects": False,
                "stream": True,
            }
            path = PAGE_PATH if method == "GET" else self.client._path
            if method == "POST":
                kwargs["json"] = body
            callback = getattr(self.client, "_request_started", None)
            request_started_at = (
                datetime.now(timezone.utc)
                if method == "POST" and not self.source_request_started and callable(callback)
                else None
            )
            try:
                response = getattr(self.client._session, method.lower())(self.origin + path, **kwargs)
            except TimeoutError:
                if request_started_at is not None:
                    try:
                        callback(request_started_at)
                        self.source_request_started = True
                    except Exception:
                        pass
                raise IngestError(ErrorClass.timeout, "paginated export request timed out") from None
            except Exception:
                if request_started_at is not None:
                    try:
                        callback(request_started_at)
                        self.source_request_started = True
                    except Exception:
                        pass
                raise IngestError(ErrorClass.other, "paginated export transport failed") from None
            if request_started_at is not None:
                try:
                    callback(request_started_at)
                    self.source_request_started = True
                except BaseException:
                    try:
                        response.close()
                    except Exception:
                        pass
                    raise
            if response.status_code in {200, 202}:
                return response
            status = response.status_code
            retry_after = response.headers.get("Retry-After")
            response.close()
            delay = self.client._retry_delay(status, retry_after, attempts)
            if delay >= self.remaining():
                raise IngestError(ErrorClass.timeout, "paginated retry exceeds remaining deadline")
            self.client._sleep(delay)
            attempts += 1

    def read_page(self, response: Any, page_size: int, *, pending: bool = False) -> tuple[list[str], str]:
        lines: list[str] = []
        buffer = bytearray()
        body_hash = hashlib.sha256()
        byte_count = 0

        def append_line(raw: bytes) -> None:
            if not raw.strip():
                return
            _require(len(lines) < page_size, "page exceeds requested row bound")
            line = raw.decode("utf-8", errors="strict")
            _require(isinstance(json.loads(line), dict), "page contains a non-object JSON row")
            lines.append(line)

        try:
            for chunk in response.iter_content(chunk_size=65536):
                self.remaining()
                if not chunk:
                    continue
                byte_count += len(chunk)
                _require(not pending, "pending response body must be empty")
                _require(byte_count <= MAX_PAGE_BYTES, "page exceeds bounded byte size")
                body_hash.update(chunk)
                buffer.extend(chunk)
                start = 0
                while True:
                    end = buffer.find(b"\n", start)
                    if end < 0:
                        break
                    append_line(bytes(buffer[start:end]))
                    start = end + 1
                if start:
                    del buffer[:start]
            if buffer:
                append_line(bytes(buffer))
            self.remaining()
        except IngestError:
            raise
        except TimeoutError:
            raise IngestError(ErrorClass.timeout, "paginated page read timed out") from None
        except (ValueError, UnicodeError):
            raise IngestError(ErrorClass.partial, "paginated page contains invalid UTF-8 or JSON") from None
        except Exception:
            raise IngestError(ErrorClass.other, "paginated page read failed") from None
        finally:
            response.close()
        return lines, body_hash.hexdigest()


def query_paginated(
    client: ObserveClient, dataset_id: str, window: Window, opal: str, *,
    row_count: int | None, page_size: int | None, expected_source_count: int | None,
    deadline_seconds: float, max_http_requests: int,
) -> Iterator[tuple[int, str, list[str]]]:
    get_live_route(dataset_id)
    for value, maximum, label in ((row_count, MAX_PAGINATED_ROW_COUNT, "row_count"),
                                  (page_size, MAX_PAGE_SIZE, "page_size"),
                                  (max_http_requests, MAX_HTTP_REQUESTS, "max_http_requests")):
        if type(value) is not int or not 1 <= value <= maximum:
            raise ValueError(f"{label} must be an explicit integer from 1 to {maximum}")
    if (type(deadline_seconds) not in (int, float) or not math.isfinite(deadline_seconds)
            or not 0 < deadline_seconds <= MAX_DEADLINE_SECONDS):
        raise ValueError("deadline_seconds must be finite and at most 600")
    if expected_source_count is not None and (type(expected_source_count) is not int
                                             or not 0 <= expected_source_count <= row_count):
        raise ValueError("independent source count must be an integer within row_count")
    if client._read_timeout < 35.0:
        raise ValueError("paginated export requires read_timeout >= 35 seconds for server long polling")
    origin = _origin(client._configured_base_url)
    export = _PagedExport(client, origin, deadline_seconds, max_http_requests)
    params, body, scope_hash = build_paginated_request(origin, dataset_id, window, opal, row_count)
    initial = export.request("POST", params, body)
    initial_status = initial.status_code
    initial_headers = initial.headers
    export.read_page(initial, page_size, pending=True)
    _require(initial_status == 202, "paginated submission must return HTTP 202")
    cursor = initial_headers.get("X-Observe-Cursor-Id")
    _require(isinstance(cursor, str) and bool(cursor) and len(cursor) <= 4096
             and not any(ord(ch) < 33 or ord(ch) > 126 for ch in cursor), "invalid initial cursor")
    initial_next = initial_headers.get("X-Observe-Next-Page")
    _require(isinstance(initial_next, str) and bool(initial_next), "missing initial next page")
    _require(_next_offset(initial_next, origin, cursor, row_count) == 0, "initial page offset must be zero")
    cursor_hash = hashlib.sha256(cursor.encode()).hexdigest()
    offset = 0
    page_index = 0
    total = None
    cumulative = hashlib.sha256()
    while True:
        response = export.request("GET", {"cursorId": cursor, "offset": offset, "numRows": page_size})
        status = response.status_code
        headers = response.headers
        lines, body_hash = export.read_page(response, page_size, pending=status == 202)
        reported_cursor = headers.get("X-Observe-Cursor-Id")
        _require(reported_cursor is None or reported_cursor == cursor, "page response cursor changed")
        next_value = headers.get("X-Observe-Next-Page")
        next_offset = None if next_value is None else _next_offset(next_value, origin, cursor, row_count)
        if status == 202:
            _require(next_offset is None or next_offset == offset, "pending page offset changed")
            continue
        content_type = headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
        _require(content_type == "application/x-ndjson", "page response must be NDJSON")
        reported_total = _integer(headers.get("X-Observe-Total-Rows"), "total rows header")
        _require(reported_total <= row_count, "cursor total exceeds requested source cap")
        _require(total is None or total == reported_total, "cursor total rows changed")
        total = reported_total
        if expected_source_count is not None:
            _require(total == expected_source_count, "cursor total differs from independent source count")
        _require(total < row_count or expected_source_count == total,
                 "source row cap reached without independent completeness count")
        _require(offset <= total and len(lines) == min(page_size, total - offset),
                 "page row count does not match offset and total")
        observed = offset + len(lines)
        if next_value is not None:
            _require(next_offset == observed and observed < total, "next page offset gap or duplicate")
        else:
            _require(observed == total, "final page is missing rows")
        for line in lines:
            cumulative.update(line.encode("utf-8") + b"\n")
        metadata = CursorPageMetadata(
            version="observe-cursor-page-v1", cursor_sha256=cursor_hash, query_scope_sha256=scope_hash,
            page_index=page_index, offset=offset, row_count=len(lines), next_offset=next_offset,
            total_rows=total, observed_rows=observed, complete=next_value is None, body_sha256=body_hash,
            cumulative_payload_sha256=cumulative.hexdigest(), independent_source_count=expected_source_count,
            source_row_cap=row_count, requested_page_size=page_size, http_request_count=export.http_requests,
        )
        yield page_index, metadata.to_cursor(), lines
        if next_value is None:
            return
        offset = observed
        page_index += 1
