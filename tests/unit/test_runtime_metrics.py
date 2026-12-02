import importlib.util
import json
from contextlib import contextmanager
from pathlib import Path

import pytest

from observe_ingest.runtime_metrics import RuntimeMetrics, TimedResponse

_NB = Path(__file__).parents[2] / "notebooks" / "observe_ingest.py"


def _load_notebook():
    spec = importlib.util.spec_from_file_location("observe_ingest_notebook_metrics", _NB)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Cursor:
    def __init__(self):
        self.sfqid = "01234567-89ab-cdef-0123-456789abcdef"
        self.rowcount = 1
        self.description = (("value",),)
        self.execute_error = None

    def execute(self, statement, params):
        if self.execute_error is not None:
            raise self.execute_error
        self.statement = statement
        self.params = params
        return self

    def fetchall(self):
        return [(1,), (2,)]

    def fetchmany(self, size):
        return [(1,), (2,)][:size]

    def fetchone(self):
        return (1,)

    def close(self):
        self.closed = True


class _Connection:
    def __init__(self, cursor):
        self.cursor_value = cursor

    def cursor(self):
        return self.cursor_value


class _Session:
    def __init__(self, cursor):
        self.connection = _Connection(cursor)

    def post(self, url, **kwargs):
        return _Response()

    def get(self, url, **kwargs):
        return _Response()


class _Response:
    status_code = 200
    headers = {}

    def __init__(self):
        self.closed = False

    @property
    def text(self):
        return "secret source payload"

    @property
    def content(self):
        return b"secret body"

    def iter_content(self, chunk_size=1):
        try:
            yield b"secret "
            yield b"body"
        finally:
            self.iterator_closed = True

    def close(self):
        self.closed = True


class _SqlExecutor:
    def __init__(self, metrics):
        self.metrics = metrics
        self.cursor = _Cursor()

    def iter_rows(self, statement, params):
        @contextmanager
        def rows():
            self.cursor.execute("SELECT 1", [])
            self.cursor.fetchall()
            yield iter(({"value": 1}, {"value": 2}))
        return rows()


def test_runtime_metrics_aggregate_calls_without_retaining_sql_or_body_values():
    metrics = RuntimeMetrics("a" * 32)
    notebook = _load_notebook()
    cursor = notebook.TimedCursor(_Cursor(), metrics)
    cursor.execute("SELECT 'sensitive SQL value'", ["secret bind"])
    cursor.fetchall()
    cursor.fetchmany(2)
    cursor.fetchone()

    session = notebook._TimeoutNormalizingSession(_Session(_Cursor()), metrics)
    response = session.post("https://unit.invalid")
    assert response.text == "secret source payload"
    assert response.content == b"secret body"
    assert b"".join(response.iter_content(chunk_size=4)) == b"secret body"

    snapshot = metrics.snapshot()
    encoded = json.dumps(snapshot)

    assert snapshot["metrics_id"] == "a" * 32
    assert snapshot["aggregates"]["sql.execute.SELECT"]["count"] == 1
    assert snapshot["aggregates"]["sql.fetchall"]["rows"] == 2
    assert snapshot["aggregates"]["sql.fetchmany"]["rows"] == 2
    assert snapshot["aggregates"]["sql.fetchone"]["rows"] == 1
    assert set(snapshot["aggregates"]) == {
        "http.post", "http.response.content", "http.response.iter_content", "http.response.text",
        "sql.execute.SELECT", "sql.fetchall", "sql.fetchmany", "sql.fetchone",
    }
    assert snapshot["aggregates"]["http.post"]["count"] == 1
    assert snapshot["aggregates"]["http.response.text"]["count"] == 1
    assert snapshot["aggregates"]["http.response.content"]["bytes"] == 11
    assert snapshot["aggregates"]["http.response.iter_content"]["bytes"] == 11
    assert snapshot["sql_query_ids"] == [
        {"kind": "SELECT", "query_id": "01234567-89ab-cdef-0123-456789abcdef"}
    ]
    assert "sensitive SQL value" not in encoded
    assert "secret bind" not in encoded
    assert "secret source payload" not in encoded
    assert "secret body" not in encoded
    response.close()
    assert response._response._resp.closed is True
    early_metrics = RuntimeMetrics("1" * 32)
    early_response = TimedResponse(_Response(), early_metrics)
    chunks = early_response.iter_content(chunk_size=4)
    assert next(chunks) == b"secret "
    chunks.close()
    early_aggregate = early_metrics.snapshot()["aggregates"]["http.response.iter_content"]
    assert early_aggregate["bytes"] == 7
    assert early_aggregate["count"] == 1
    assert early_aggregate["errors"] == 0
    iterator_response = _Response()
    tracked_response = TimedResponse(iterator_response, RuntimeMetrics("2" * 32))
    chunks = tracked_response.iter_content(chunk_size=4)
    next(chunks)
    chunks.close()
    assert iterator_response.iterator_closed is True
    class BrokenResponse(_Response):
        def iter_content(self, chunk_size=1):
            try:
                yield b"one"
                raise RuntimeError("private exception content")
            finally:
                self.iterator_closed = True

    failed_metrics = RuntimeMetrics("3" * 32)
    broken_response = BrokenResponse()
    with pytest.raises(RuntimeError, match="private exception content"):
        list(TimedResponse(broken_response, failed_metrics).iter_content())
    failed_aggregate = failed_metrics.snapshot()["aggregates"]["http.response.iter_content"]
    assert failed_aggregate["errors"] == 1
    assert failed_aggregate["bytes"] == 3
    assert broken_response.iterator_closed is True
    assert "private exception content" not in json.dumps(failed_metrics.snapshot())
    for unsafe in (
        "secret source payload",
        "https://unit.invalid",
        "secret bind",
        "sensitive SQL value",
        "private exception",
        "sql.execute." + "secret category",
    ):
        metrics.record_query_id("SELECT", unsafe)
        assert unsafe not in json.dumps(metrics.snapshot())
    metrics.record_query_id("https://url.invalid", "01234567-89ab-cdef-0123-456789abcdef")
    assert len(metrics.snapshot()["sql_query_ids"]) == 1
    assert metrics.snapshot()["sql_query_ids"][0]["kind"] == "SELECT"
    with pytest.raises(ValueError):
        metrics.record("http." + "caller-controlled-label", 0.0, 0.0)
    with pytest.raises(ValueError):
        metrics.record("sql.execute." + "SELECT sensitive text", 0.0, 0.0)
    metrics.record_query_id("SELECT", "sensitive query")
    metrics.record_query_id("SELECT", "0" * 32)
    metrics.record_query_id("SELECT", "01abc-123")
    assert len(metrics.snapshot()["sql_query_ids"]) == 1
    assert metrics.snapshot()["sql_query_ids_truncated"] is False
    bounded_ids = RuntimeMetrics("f" * 32)
    valid_qid = "01234567-89ab-cdef-0123-456789abcdef"
    for _ in range(65):
        bounded_ids.record_query_id("SELECT", valid_qid)
    assert len(bounded_ids.snapshot()["sql_query_ids"]) == 64
    assert bounded_ids.snapshot()["sql_query_ids_truncated"] is True
    assert len(json.dumps(bounded_ids.snapshot(), separators=(",", ":")).encode()) <= 12_000


def test_timed_iter_rows_context_includes_consumer_and_preserves_errors():
    notebook = _load_notebook()
    metrics = RuntimeMetrics("b" * 32)
    executor = notebook.TimedSqlExecutor(_SqlExecutor(metrics), metrics)
    with executor.iter_rows("SELECT 1", {}) as rows:
        assert [row["value"] for row in rows] == [1, 2]

    notebook = _load_notebook()

    class _Broken:
        def __init__(self):
            self.executor = _SqlExecutor(metrics)

        @contextmanager
        def iter_rows(self, statement, params):
            with notebook.TimedSqlExecutor(self.executor, metrics).iter_rows(statement, params) as rows:
                yield rows

    def fail_in_consumer():
        with _Broken().iter_rows("SELECT 2", {}) as rows:
            next(rows)
            raise ValueError("original consumer failure")

    try:
        fail_in_consumer()
    except ValueError as error:
        assert str(error) == "original consumer failure"
    else:
        raise AssertionError("consumer exception was swallowed")

    aggregate = metrics.snapshot()["aggregates"]["sql.iter_rows_context.SELECT"]
    assert aggregate["count"] == 2
    assert aggregate["wall_ms"] >= 0
    assert aggregate["process_cpu_ms"] >= 0


def test_runtime_metrics_reject_invalid_ids_and_bound_json():
    with pytest.raises(ValueError):
        RuntimeMetrics("not-a-hex-id")
    metrics = RuntimeMetrics("c" * 32)
    metrics.snapshot()
    assert len(json.dumps(metrics.snapshot(), separators=(",", ":")).encode()) <= 12_000


def test_runtime_metrics_flags_use_only_explicit_arguments_and_defaults_off(monkeypatch):
    nb = _load_notebook()

    parsed = nb._execute_notebook_params(["runtime_metrics=true", "runtime_metrics_id=" + "d" * 32])
    assert parsed == {"RUNTIME_METRICS": "true", "RUNTIME_METRICS_ID": "d" * 32}
    monkeypatch.setattr(nb.sys, "argv", ["OBSERVE_INGEST_QOE.ipynb"])
    monkeypatch.delenv("RUNTIME_METRICS", raising=False)
    monkeypatch.delenv("RUNTIME_METRICS_ID", raising=False)
    params = nb._get_params()["params"]
    assert params["RUNTIME_METRICS"] == "false"
    assert params["RUNTIME_METRICS_ID"] is None


def test_runtime_metrics_emit_uses_guarded_single_result_select_and_is_nonfatal(capsys):
    nb = _load_notebook()
    metrics = RuntimeMetrics("e" * 32)

    class Cursor:
        def __init__(self, fail=False):
            self.fail = fail
            self.calls = []
            self.closed = False

        def execute(self, statement, values):
            self.calls.append((statement, values))
            if self.fail:
                raise RuntimeError("private token")

        def close(self):
            self.closed = True

    class Session:
        def __init__(self, fail=False):
            self.cursor = Cursor(fail)
            self.connection = type("Connection", (), {"cursor": lambda _: self.cursor})()

    session = Session()
    nb._emit_runtime_metrics(session, metrics)
    statement, values = session.cursor.calls[0]
    assert statement.startswith(
        "SELECT 'qoe_runtime_metrics_v1:" + "e" * 32 + "' AS METRICS_MARKER, PARSE_JSON(?) AS METRICS_JSON "
    )
    assert statement.endswith("WHERE CURRENT_TRANSACTION() IS NULL")
    assert json.loads(values[0])["metrics_id"] == "e" * 32
    assert session.cursor.closed

    broken = Session(fail=True)
    nb._emit_runtime_metrics(broken, metrics)
    assert broken.cursor.closed
    error_output = capsys.readouterr().err
    assert "runtime_metrics_emit_failed error_class=RuntimeError" in error_output
    assert "private token" not in error_output



def test_main_live_metrics_on_off_uses_same_saved_config_sql_executor_and_preserves_result(monkeypatch, capsys):
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from observe_ingest.live_notebook import LiveSqlExecutor
    from observe_ingest.live_runtime import CycleResult

    notebook = _load_notebook()
    run_time = datetime(2026, 11, 20, tzinfo=timezone.utc)
    config = SimpleNamespace(route_id="41000013", export_row_limit=7, pagination=None)
    saved_config_id = "network32"
    outcomes = {}

    class SnowflakeCursor:
        description = (("CONFIG_JSON",),)
        rowcount = 1
        sfqid = "01234567-89ab-cdef-0123-456789abcdef"

        def __init__(self, owner):
            self.owner = owner
            self.statement = ""
            self.closed = False
            self._read = False

        def execute(self, statement, params):
            self.statement = statement
            if statement == "SELECT 1":
                self.description = (("value",),)
            self.owner.cursor_statements.append((statement, params))
            if "qoe_runtime_metrics_v1:" in statement:
                assert self.owner.claims_released
            return self

        def fetchall(self):
            if self.statement.startswith("SELECT TO_JSON(CONFIG_JSON)"):
                return [("{}",)]
            return []

        def fetchmany(self, size):
            if self.statement == "SELECT 1" and not self._read:
                self._read = True
                return [(1,)]
            return []

        def close(self):
            self.closed = True

    class SnowflakeSession:
        def __init__(self):
            self.cursor_statements = []
            self.context_statements = []
            self.claims_released = False
            self.connection = SimpleNamespace(cursor=lambda: SnowflakeCursor(self))

        def sql(self, statement):
            self.context_statements.append(statement)
            row = (
                ("HEALTH_OPS_DB", "STG_OBSERVE", "HEALTH_OPS_WH_S", "test-session")
                if "CURRENT_SESSION()" in statement
                else ("HEALTH_OPS_DB", "STG_OBSERVE", "HEALTH_OPS_WH_S")
            )
            return SimpleNamespace(collect=lambda: [row])

    class HttpSession:
        def __init__(self):
            self.post_calls = []

        def post(self, url, **kwargs):
            self.post_calls.append((url, kwargs))
            return _Response()

    session = SnowflakeSession()
    http_session = HttpSession()
    config_executors = []
    original_load = notebook.load_live_config_json

    def load_saved_config(executor, config_id):
        config_executors.append(executor)
        return original_load(executor, config_id)

    def fake_run_live_mode(*, client, sql_executor, config, **_kwargs):
        enabled = isinstance(sql_executor, notebook.TimedSqlExecutor)
        outcomes[enabled] = {"sql_executor": sql_executor, "http_session": client._session}
        try:
            response = client._session.post("https://unit.invalid", json={"body": "not retained"})
            assert response.text == "secret source payload"
            response.close()
            with LiveSqlExecutor(sql_executor).iter_rows("SELECT 1", {}) as rows:
                assert list(rows) == [{"value": 1}]
        finally:
            session.claims_released = True
        return CycleResult("cycle", run_time, run_time, run_time, ())

    monkeypatch.setattr(notebook, "validate_snowflake_context", lambda **kwargs: None)
    monkeypatch.setattr(notebook, "parse_live_config", lambda value: config)
    monkeypatch.setattr(notebook, "load_live_config_json", load_saved_config)
    monkeypatch.setattr(notebook, "read_cred", lambda alias: ("offline-test-token", None))
    monkeypatch.setattr(notebook, "run_live_mode", fake_run_live_mode)
    monkeypatch.setattr(notebook.requests, "Session", lambda: http_session)

    for enabled in (False, True):
        session.cursor_statements.clear()
        session.context_statements.clear()
        session.claims_released = False
        config_executors.clear()
        params = {
            "INGEST_MODE": "live",
            "HEALTH_CHECK_ONLY": "false",
            "RUNTIME_METRICS": "true" if enabled else "false",
            "RUNTIME_METRICS_ID": "a" * 32 if enabled else None,
            "LIVE_CONFIG_ID": saved_config_id,
            "LIVE_CONFIG": None,
            "OBSERVE_BASE_URL": notebook.APPROVED_OBSERVE_BASE_URL,
            "OBSERVE_CUSTOMER_ID": notebook.APPROVED_OBSERVE_CUSTOMER_ID,
        }
        monkeypatch.setattr(notebook, "_get_params", lambda: {"session": session, "params": params})
        assert notebook.main() == 0
        capsys.readouterr()

        invoked_executor = outcomes[enabled]["sql_executor"]
        assert isinstance(invoked_executor, notebook.TimedSqlExecutor) is enabled
        assert isinstance(outcomes[enabled]["http_session"]._session, HttpSession)
        assert outcomes[enabled]["http_session"]._metrics is (
            invoked_executor._metrics if enabled else None
        )
        assert len(session.cursor_statements) == 2 + int(enabled)
        assert len(config_executors) == 1
        if enabled:
            assert config_executors[0] is invoked_executor
            marker_sql, marker_params = session.cursor_statements[-1]
            assert marker_sql == (
                "SELECT 'qoe_runtime_metrics_v1:" + "a" * 32
                + "' AS METRICS_MARKER, PARSE_JSON(?) AS METRICS_JSON "
                "WHERE CURRENT_TRANSACTION() IS NULL"
            )
            snapshot = json.loads(marker_params[0])
            assert snapshot["aggregates"]["sql.execute.SELECT"]["count"] == 2
            assert snapshot["aggregates"]["http.post"]["count"] == 1
            assert snapshot["aggregates"]["http.response.text"]["count"] == 1
            assert snapshot["sql_query_ids"] == [
                {"kind": "SELECT", "query_id": "01234567-89ab-cdef-0123-456789abcdef"},
                {"kind": "SELECT", "query_id": "01234567-89ab-cdef-0123-456789abcdef"},
            ]
            assert len(marker_params[0].encode()) <= 12_000
        else:
            assert isinstance(config_executors[0], notebook._SnowparkSqlExecutor)
            assert "qoe_runtime_metrics_v1:" not in " ".join(sql for sql, _ in session.cursor_statements)
