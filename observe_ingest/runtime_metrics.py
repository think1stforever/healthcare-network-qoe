from __future__ import annotations

import json
import re
import sys
import time
from contextlib import contextmanager
from typing import Any

MAX_METRICS_BYTES = 12_000
MAX_QUERY_IDS = 64
_SQL_KINDS = frozenset({
    "SELECT", "INSERT", "MERGE", "UPDATE", "DELETE", "CREATE", "DROP", "BEGIN", "COMMIT", "ROLLBACK", "OTHER",
})
_SQL_EXECUTE_NAMES = frozenset(f"sql.execute.{kind}" for kind in _SQL_KINDS)
_SQL_ITER_ROWS_NAMES = frozenset(f"sql.iter_rows_context.{kind}" for kind in _SQL_KINDS)
_FIXED_METRIC_NAMES = frozenset({
    "sql.fetchall", "sql.fetchmany", "sql.fetchone",
    "http.post", "http.get", "http.response.text", "http.response.content", "http.response.iter_content",
})
_QUERY_ID_PATTERN = re.compile(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}")


class RuntimeMetrics:
    def __init__(self, metrics_id: str) -> None:
        if not isinstance(metrics_id, str) or re.fullmatch(r"[0-9a-f]{32}", metrics_id) is None:
            raise ValueError("runtime metrics identifier must be 32 lowercase hexadecimal characters")
        self.metrics_id = metrics_id
        self.started_wall = time.monotonic()
        self.started_cpu = time.process_time()
        self._aggregates: dict[str, dict[str, float | int]] = {}
        self._query_ids: list[dict[str, str]] = []
        self._query_ids_truncated = False

    def record(
        self,
        name: str,
        started_wall: float,
        started_cpu: float,
        *,
        rows: int = 0,
        bytes_count: int = 0,
        failed: bool = False,
    ) -> None:
        if name not in _SQL_EXECUTE_NAMES | _SQL_ITER_ROWS_NAMES | _FIXED_METRIC_NAMES:
            raise ValueError("unsupported runtime metric name")
        aggregate = self._aggregates.setdefault(
            name,
            {"count": 0, "errors": 0, "wall_ms": 0.0, "process_cpu_ms": 0.0, "rows": 0, "bytes": 0},
        )
        aggregate["count"] += 1
        aggregate["errors"] += int(failed)
        aggregate["wall_ms"] += max(0.0, (time.monotonic() - started_wall) * 1000)
        aggregate["process_cpu_ms"] += max(0.0, (time.process_time() - started_cpu) * 1000)
        aggregate["rows"] += rows
        aggregate["bytes"] += bytes_count

    def record_query_id(self, kind: str, query_id: Any) -> None:
        if kind not in _SQL_KINDS or not isinstance(query_id, str) or _QUERY_ID_PATTERN.fullmatch(query_id) is None:
            return
        if len(self._query_ids) >= MAX_QUERY_IDS:
            self._query_ids_truncated = True
            return
        self._query_ids.append({"kind": kind, "query_id": query_id})

    def snapshot(self) -> dict[str, Any]:
        process_max_rss = None
        try:
            import resource

            value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            process_max_rss = int(value if sys.platform == "darwin" else value * 1024)
        except (ImportError, OSError, ValueError):
            pass
        result = {
            "schema": "qoe_runtime_metrics_v1",
            "metrics_id": self.metrics_id,
            "timing_semantics": {
                "wall": "monotonic elapsed milliseconds",
                "process_cpu": "process_time elapsed milliseconds; includes CPU from all process threads",
                "nesting": "aggregate timers can overlap; do not sum nested categories",
                "http_post_get": "request call elapsed through return; includes body unless response is streamed",
                "http_response_content": "response content property elapsed; body is retained only by the caller",
                "http_response_text": "response text property elapsed; body is retained only by the caller",
                "http_response_iter_content": (
                    "whole iterator elapsed, including consumer pauses; not network-only"
                ),
                "iter_rows_context": (
                    "whole cursor context elapsed, including consumer work; overlaps SQL fetch timings"
                ),
                "query_ids": "up to 64 exact IDs returned by the existing Snowflake cursor, with truncation marked",
                "max_rss_bytes": "process lifetime high-water RSS; platform-reported units normalized to bytes",
            },
            "invocation": {
                "wall_ms": max(0.0, (time.monotonic() - self.started_wall) * 1000),
                "process_cpu_ms": max(0.0, (time.process_time() - self.started_cpu) * 1000),
                "max_rss_bytes": process_max_rss,
            },
            "aggregates": {
                name: {key: round(value, 3) if isinstance(value, float) else value for key, value in aggregate.items()}
                for name, aggregate in sorted(self._aggregates.items())
            },
            "sql_query_ids": list(self._query_ids),
            "sql_query_ids_truncated": self._query_ids_truncated,
        }
        encoded = json.dumps(result, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
        if len(encoded) > MAX_METRICS_BYTES:
            raise ValueError("runtime metrics exceed the bounded result size")
        return result

class TimedResponse:
    def __init__(self, response: Any, metrics: RuntimeMetrics) -> None:
        self._response = response
        self._metrics = metrics

    @property
    def status_code(self) -> Any:
        return self._response.status_code

    @property
    def headers(self) -> Any:
        return self._response.headers

    @property
    def text(self) -> Any:
        wall, cpu = time.monotonic(), time.process_time()
        try:
            value = self._response.text
        except BaseException:
            self._metrics.record("http.response.text", wall, cpu, failed=True)
            raise
        else:
            self._metrics.record("http.response.text", wall, cpu)
            return value

    @property
    def content(self) -> Any:
        wall, cpu = time.monotonic(), time.process_time()
        try:
            value = self._response.content
        except BaseException:
            self._metrics.record("http.response.content", wall, cpu, failed=True)
            raise
        else:
            self._metrics.record("http.response.content", wall, cpu, bytes_count=len(value))
            return value

    def iter_content(self, chunk_size: int = 1):
        wall, cpu = time.monotonic(), time.process_time()
        byte_count = 0
        iterator = None
        failed = False
        try:
            iterator = iter(self._response.iter_content(chunk_size=chunk_size))
            while True:
                try:
                    chunk = next(iterator)
                except StopIteration:
                    break
                byte_count += len(chunk)
                yield chunk
        except GeneratorExit:
            close = getattr(iterator, "close", None)
            if close is not None:
                try:
                    close()
                except BaseException:
                    failed = True
                    raise
            raise
        except BaseException:
            failed = True
            close = getattr(iterator, "close", None)
            if close is not None:
                try:
                    close()
                except BaseException:
                    pass
            raise
        finally:
            self._metrics.record(
                "http.response.iter_content", wall, cpu, bytes_count=byte_count, failed=failed
            )

    def close(self) -> None:
        self._response.close()


class TimedCursor:
    def __init__(self, cursor: Any, metrics: RuntimeMetrics) -> None:
        self._cursor = cursor
        self._metrics = metrics

    def __getattr__(self, name: str) -> Any:
        return getattr(self._cursor, name)

    def execute(self, statement: str, params: Any = None, *args: Any, **kwargs: Any) -> Any:
        kind = _sql_kind(statement)
        wall, cpu = time.monotonic(), time.process_time()
        try:
            result = self._cursor.execute(statement, params, *args, **kwargs)
        except BaseException:
            self._metrics.record(f"sql.execute.{kind}", wall, cpu, failed=True)
            raise
        else:
            self._metrics.record_query_id(kind, getattr(self._cursor, "sfqid", None))
            self._metrics.record(f"sql.execute.{kind}", wall, cpu)
            return result

    def fetchall(self, *args: Any, **kwargs: Any) -> Any:
        return self._fetch("fetchall", *args, **kwargs)

    def fetchmany(self, *args: Any, **kwargs: Any) -> Any:
        return self._fetch("fetchmany", *args, **kwargs)

    def fetchone(self, *args: Any, **kwargs: Any) -> Any:
        return self._fetch("fetchone", *args, **kwargs)

    def _fetch(self, method: str, *args: Any, **kwargs: Any) -> Any:
        wall, cpu = time.monotonic(), time.process_time()
        rows = None
        try:
            rows = getattr(self._cursor, method)(*args, **kwargs)
        except BaseException:
            self._metrics.record(f"sql.{method}", wall, cpu, failed=True)
            raise
        else:
            row_count = int(rows is not None) if method == "fetchone" else (
                len(rows) if isinstance(rows, (list, tuple)) else int(rows is not None)
            )
            self._metrics.record(f"sql.{method}", wall, cpu, rows=row_count)
            return rows


def _sql_kind(statement: str) -> str:
    match = re.match(r"\s*([A-Za-z]+)", statement)
    if match is None:
        return "OTHER"
    kind = match.group(1).upper()
    return kind if kind in {
        "SELECT", "INSERT", "MERGE", "UPDATE", "DELETE", "CREATE", "DROP", "BEGIN", "COMMIT", "ROLLBACK",
    } else "OTHER"


class TimedSqlExecutor:
    def __init__(self, executor: Any, metrics: RuntimeMetrics) -> None:
        self._executor = executor
        self._metrics = metrics

    def __getattr__(self, name: str) -> Any:
        return getattr(self._executor, name)

    @contextmanager
    def iter_rows(self, statement: str, params: dict[str, Any]):
        wall, cpu = time.monotonic(), time.process_time()
        try:
            context = self._executor.iter_rows(statement, params)
            with context as rows:
                yield rows
        except BaseException:
            self._metrics.record(f"sql.iter_rows_context.{_sql_kind(statement)}", wall, cpu, failed=True)
            raise
        else:
            self._metrics.record(f"sql.iter_rows_context.{_sql_kind(statement)}", wall, cpu)
