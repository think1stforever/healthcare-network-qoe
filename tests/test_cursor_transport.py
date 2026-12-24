import importlib.util
import io
import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests  # noqa: TID251
import urllib3

from observe_ingest.paginated_export import build_paginated_request
from observe_ingest.types import Window

ROOT = Path(__file__).parents[1]
WINDOW = Window(datetime(2026, 11, 18, 21, tzinfo=timezone.utc),
                datetime(2026, 11, 18, 21, 5, tzinfo=timezone.utc))


def notebook():
    spec = importlib.util.spec_from_file_location("cursor_transport_notebook", ROOT / "notebooks/observe_ingest.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_shared_builder_preserves_actual_frozen_static_request_hash():
    params, body, scope_hash = build_paginated_request(
        "https://000000000000.observeinc.com", "41000008", WINDOW, "filter true", 100)
    assert scope_hash == "277e6d4debec1707758c9f5c379221b5c776463d2f245f03168978599ec71579"
    assert params == {"startTime": "2026-11-18T21:00:00Z", "endTime": "2026-11-18T21:05:00Z", "paginate": "true"}
    assert body == {"query": {"outputStage": "main", "stages": [{"stageID": "main",
                    "input": [{"inputName": "src", "datasetId": "41000008"}], "pipeline": "filter true"}]},
                    "rowCount": "100"}


def test_shared_builder_retains_exact_frozen_hash_bytes_for_non_ascii_opal():
    import hashlib
    origin = "https://000000000000.observeinc.com"
    params, body, scope_hash = build_paginated_request(origin, "41000008", WINDOW, 'filter Name = "café"', 101)
    frozen_bytes = json.dumps({"origin": origin, "params": params, "body": body},
                             sort_keys=True, separators=(",", ":")).encode()
    assert b"caf\\u00e9" in frozen_bytes
    assert scope_hash == hashlib.sha256(frozen_bytes).hexdigest()


def test_get_forwards_options_and_response_bytes_and_close():
    nb = notebook()
    calls = []
    original = requests.Response()
    original.status_code = 200
    original.headers["Content-Type"] = "application/x-ndjson"
    original.raw = urllib3.response.HTTPResponse(body=io.BytesIO(b'{"a":1.00}\n'), preload_content=False)
    session = SimpleNamespace(get=lambda url, **kwargs: calls.append((url, kwargs)) or original)
    response = nb._TimeoutNormalizingSession(session).get("https://unit.invalid", timeout=(5, 35), stream=True)
    assert response.status_code == 200
    assert response.headers is original.headers
    assert b"".join(response.iter_content(chunk_size=3)) == b'{"a":1.00}\n'
    response.close()
    assert original.raw.closed
    assert calls == [("https://unit.invalid", {"timeout": (5, 35), "stream": True})]


@pytest.mark.parametrize("method", ["get", "post"])
def test_request_timeout_is_normalized_without_sensitive_message(method):
    nb = notebook()
    def fail(*args, **kwargs):
        raise requests.exceptions.Timeout("secret-url?token=hidden")
    session = nb._TimeoutNormalizingSession(SimpleNamespace(**{method: fail}))
    with pytest.raises(TimeoutError) as error:
        getattr(session, method)("https://unit.invalid")
    assert "secret" not in str(error.value) and "hidden" not in str(error.value)


class FailingBody(io.BytesIO):
    def __init__(self, error):
        super().__init__(b"unused")
        self.error = error

    def read(self, *args, **kwargs):
        raise self.error


def real_stream(error):
    response = requests.Response()
    response.status_code = 200
    response.raw = urllib3.response.HTTPResponse(body=FailingBody(error), preload_content=False)
    return response


def test_actual_requests_streamed_readtimeout_wrapper_is_normalized_and_closed():
    nb = notebook()
    original = real_stream(TimeoutError("socket read timed out"))
    response = nb._NormalizedResponse(original)
    try:
        with pytest.raises(TimeoutError) as error:
            list(response.iter_content(chunk_size=65536))
        wrapped = error.value.__cause__
        assert isinstance(wrapped, requests.exceptions.ConnectionError)
        assert isinstance(wrapped.args[0], urllib3.exceptions.ReadTimeoutError)
    finally:
        response.close()
    assert original.raw.closed


def test_actual_requests_streamed_non_timeout_connection_error_stays_transport_error():
    nb = notebook()
    original = real_stream(urllib3.exceptions.SSLError("certificate validation failed"))
    response = nb._NormalizedResponse(original)
    try:
        with pytest.raises(requests.exceptions.ConnectionError) as error:
            list(response.iter_content(chunk_size=65536))
        assert not isinstance(error.value, TimeoutError)
        assert isinstance(error.value.args[0], urllib3.exceptions.SSLError)
    finally:
        response.close()
    assert original.raw.closed


@pytest.mark.parametrize("chain", ["cause", "context", "args"])
def test_only_typed_readtimeout_in_connection_error_chain_is_normalized(chain):
    nb = notebook()
    wrapped = requests.exceptions.ConnectionError("nonmatching text")
    typed = urllib3.exceptions.ReadTimeoutError(None, "/private", "private-token")
    if chain == "args":
        wrapped.args = (typed,)
    elif chain == "cause":
        wrapped.__cause__ = typed
    else:
        wrapped.__context__ = typed
    wrapped.__context__ = wrapped if chain != "context" else typed
    class Response:
        def iter_content(self, **kwargs):
            raise wrapped
            yield b""
    with pytest.raises(TimeoutError) as error:
        list(nb._NormalizedResponse(Response()).iter_content(chunk_size=1))
    assert "private" not in str(error.value)


def test_timeout_named_connection_error_without_typed_cause_is_not_normalized():
    nb = notebook()
    wrapped = requests.exceptions.ConnectionError("ReadTimeoutError timed out")
    wrapped.__cause__ = wrapped
    class Response:
        def iter_content(self, **kwargs):
            raise wrapped
            yield b""
    with pytest.raises(requests.exceptions.ConnectionError):
        list(nb._NormalizedResponse(Response()).iter_content(chunk_size=1))


def test_direct_stream_timeout_is_normalized_and_legacy_post_still_forwards():
    nb = notebook()
    class Response:
        closed = False
        def iter_content(self, **kwargs):
            yield b"original"
            raise requests.exceptions.ReadTimeout("sensitive-url")
        def close(self):
            self.closed = True
    original = Response()
    calls = []
    session = nb._TimeoutNormalizingSession(SimpleNamespace(
        post=lambda url, **kwargs: calls.append((url, kwargs)) or original))
    response = session.post("https://unit.invalid", stream=True, timeout=(5, 35))
    stream = response.iter_content(chunk_size=7)
    assert next(stream) == b"original"
    with pytest.raises(TimeoutError) as error:
        next(stream)
    assert "sensitive" not in str(error.value)
    response.close()
    assert original.closed
    assert calls == [("https://unit.invalid", {"stream": True, "timeout": (5, 35)})]


def test_notebook_constructor_selects_explicit_paginated_timeout_only(monkeypatch):
    nb = notebook()
    from observe_ingest.live_target import OBSERVE_TENANT_ID
    from tests.unit.test_live_notebook import ContextSession, params
    captured = []
    policy = SimpleNamespace(row_count=100, page_size=2, deadline_seconds=120, max_http_requests=100)
    config = SimpleNamespace(export_row_limit=100, route_id="41000008", pagination=None)
    p = params()
    session = ContextSession()
    monkeypatch.setattr(nb, "read_cred", lambda _: ("mock", None))
    monkeypatch.setattr(nb, "parse_live_config", lambda _: config)
    monkeypatch.setattr(nb, "ObserveClient", lambda **kwargs: captured.append(kwargs) or object())
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda _: object())
    def run(**kwargs):
        raise RuntimeError("stop after constructor")
    monkeypatch.setattr(nb, "run_live_mode", run)
    assert nb._main_live(session, p, False) == 1
    config.pagination = policy
    assert nb._main_live(session, p, False) == 1
    assert [value["read_timeout"] for value in captured] == [30.0, 35.0]
    assert all(value["base_url"] == f"https://{OBSERVE_TENANT_ID}.observeinc.com" for value in captured)


def test_normalized_stream_timeout_fails_paginated_page_and_closes_response():
    nb = notebook()
    from observe_ingest.client import ObserveClient
    from observe_ingest.errors import ErrorClass, IngestError
    initial = requests.Response()
    initial.status_code = 202
    initial.headers.update({"X-Observe-Cursor-Id": "opaque",
                            "X-Observe-Next-Page": "/v1/meta/export/query/page?cursorId=opaque&offset=0"})
    initial.raw = urllib3.response.HTTPResponse(body=io.BytesIO(b""), preload_content=False)
    stream = real_stream(TimeoutError("socket read timed out"))
    stream.headers.update({"Content-Type": "application/x-ndjson", "X-Observe-Total-Rows": "1"})
    wrapped = nb._TimeoutNormalizingSession(SimpleNamespace(post=lambda *a, **k: initial, get=lambda *a, **k: stream))
    client = ObserveClient(wrapped, lambda _: None, "https://000000000000.observeinc.com", "tenant", "token",
                           read_timeout=35)
    with pytest.raises(IngestError) as error:
        list(client.query_dataset("41000008", WINDOW, "filter true", paginated=True, row_count=100, page_size=2))
    assert error.value.error_class is ErrorClass.timeout
    assert initial.raw.closed and stream.raw.closed


def test_existing_packager_inventories_both_new_staged_modules_without_manifest_edits():
    deploy_path = ROOT / "notebooks/deploy_notebook.py"
    spec = importlib.util.spec_from_file_location("cursor_transport_packager", deploy_path)
    deployer = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(deployer)
    relative = {path.relative_to(ROOT).as_posix() for path in deployer.package_files(ROOT)}
    assert "observe_ingest/paginated_export.py" in relative
    assert "observe_ingest/live_cursor_pages.py" in relative
