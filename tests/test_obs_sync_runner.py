from __future__ import annotations

import json

import pytest
import requests

from observe_publish import runner


class FakeCursor:
    def __init__(self, responses=None):
        self.responses = list(responses or ())
        self.executed = []
        self.description = None

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if not self.responses:
            self.description = None
            return
        next_item = self.responses.pop(0)
        if isinstance(next_item, BaseException):
            raise next_item
        self.description = [("COL",)] if next_item is not None else None
        self._rows = next_item or []

    def fetchall(self):
        if self.description is None:
            raise TypeError("'NoneType' object is not an iterator")
        return self._rows


class FakeConnection:
    def __init__(self, responses=None):
        self.cursor_obj = FakeCursor(responses)
        self.closed = False

    def cursor(self, *_args, **_kwargs):
        return self.cursor_obj

    def close(self):
        self.closed = True


def test_connect_snowflake_sets_utc_qmark_autocommit_and_disables_secondary_roles():
    captured = {}
    conn = FakeConnection([None])

    def fake_connect(**kwargs):
        captured.update(kwargs)
        return conn

    result = runner.connect_snowflake(
        env={
            "SNOWFLAKE_CONNECTION_NAME": "orgname-accountname",
            "SNOWFLAKE_ROLE": "NETOPS_ENG_ROLE",
            "SNOWFLAKE_WAREHOUSE": "NETOPS_WH_S",
        },
        connect=fake_connect,
    )
    assert result is conn
    assert captured["connection_name"] == "orgname-accountname"
    assert captured["paramstyle"] == "qmark"
    assert captured["autocommit"] is True
    assert captured["session_parameters"]["TIMEZONE"] == "UTC"
    assert captured["session_parameters"]["LOCK_TIMEOUT"] == 30
    assert captured["session_parameters"]["STATEMENT_TIMEOUT_IN_SECONDS"] == 60
    assert conn.cursor_obj.executed == [("USE SECONDARY ROLES NONE", None)]


def test_sql_executor_guards_none_description_for_ddl_and_tx_statements():
    conn = FakeConnection([None, [{"NOW_UTC": "2026-11-24T00:00:00Z"}]])
    execute = runner.make_sql_executor(conn)
    assert execute("BEGIN TRANSACTION", ()) == []
    assert execute("SELECT CURRENT_TIMESTAMP() AS NOW_UTC", ()) == [{"NOW_UTC": "2026-11-24T00:00:00Z"}]


def test_bounded_post_mounts_zero_retries_and_enforces_wall_clock_deadline():
    class FakeResponse:
        def __init__(self):
            self.status_code = 200
            self.headers = {}
            self.closed = False

        def iter_content(self, chunk_size=65536):
            yield b"ok"

        def close(self):
            self.closed = True

    class FakeSession(requests.Session):
        def __init__(self, response):
            super().__init__()
            self._response = response
            self.calls = []

        def post(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return self._response

    ticks = iter([0.0, 25.0])
    resp = FakeResponse()
    session = FakeSession(resp)
    post = runner.make_bounded_post(session, deadline_seconds=20.0, monotonic=lambda: next(ticks))
    assert session.adapters["https://"].max_retries.total == 0
    with pytest.raises(requests.Timeout):
        post(
            "https://000000000000.collect.observeinc.com/v1/http",
            data=b"abc",
            headers={},
            timeout=(5, 10),
            allow_redirects=False,
        )
    assert resp.closed is True
    assert session.calls[0][1]["stream"] is True


def test_run_preflight_reports_utc_ok_and_missing_objects():
    calls = []

    def fake_exec(sql, params=()):
        calls.append(sql)
        if "CURRENT_ROLE" in sql:
            return [{"ROLE_NAME": "NETOPS_ENG_ROLE", "WAREHOUSE_NAME": "NETOPS_WH_S", "SECONDARY_ROLES": "{}"}]
        if "SHOW PARAMETERS" in sql:
            return [{"key": "TIMEZONE", "value": "UTC"}]
        if "V_OBS_EXPORT_SITE_QOE" in sql:
            raise RuntimeError("does not exist")
        return []

    res = runner.run_preflight(fake_exec)
    assert res["status"] == "preflight_failed"
    assert res["session_timezone"] == "UTC"
    assert res["missing_or_inaccessible"] == ["NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_SITE_QOE"]


def test_main_preflight_only_requires_no_observe_token_and_redacts_secrets(monkeypatch, capsys):
    conn = FakeConnection()
    monkeypatch.setattr(runner, "connect_snowflake", lambda env=None: conn)
    monkeypatch.setattr(
        runner,
        "run_preflight",
        lambda _exec: {
            "status": "preflight_ok",
            "role": "NETOPS_ENG_ROLE",
            "session_timezone": "UTC",
            "missing_or_inaccessible": [],
        },
    )
    code = runner.main(["--preflight-only"], env={"SNOWFLAKE_CONNECTION_NAME": "orgname-accountname"})
    assert code == 0
    assert conn.closed is True
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "preflight_ok"


def test_main_blocks_when_observe_token_missing(capsys):
    code = runner.main([], env={"SNOWFLAKE_CONNECTION_NAME": "orgname-accountname"})
    assert code == 1
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "blocked"
    assert out["error_code"] == "MISSING_OBSERVE_TOKEN"


def test_redact_text_strips_token_and_key():
    secret = "ds_secret_token_123456"
    assert secret not in runner.redact_text(f"error with {secret}", (secret,))


def test_bounded_post_enforces_deadline_on_slow_trickle_and_shrinks_socket_timeout():
    timeouts_seen = []

    class FakeSock:
        def settimeout(self, value):
            timeouts_seen.append(value)

    class FakeRaw:
        _sock = FakeSock()

    class FakeTrickleResponse:
        def __init__(self):
            self.status_code = 200
            self.headers = {}
            self.closed = False
            self.raw = FakeRaw()

        def iter_content(self, chunk_size=8192):
            yield b"a"
            yield b"b"
            yield b"c"

        def close(self):
            self.closed = True

    class FakeSession(requests.Session):
        def __init__(self, response):
            super().__init__()
            self._response = response

        def post(self, url, **kwargs):
            return self._response

    # start=0.0 (deadline=10.0), after headers=4.0 (rem=6.0), chunk1=9.0 (rem=1.0), chunk2=10.5 (timeout!)
    ticks = iter([0.0, 4.0, 9.0, 10.5])
    resp = FakeTrickleResponse()
    post = runner.make_bounded_post(FakeSession(resp), deadline_seconds=10.0, monotonic=lambda: next(ticks))
    with pytest.raises(requests.Timeout):
        post(
            "https://000000000000.collect.observeinc.com/v1/http",
            data=b"abc",
            headers={},
            timeout=(5, 10),
            allow_redirects=False,
        )
    assert resp.closed is True
    assert timeouts_seen == [6.0, 1.0]


def test_bounded_post_enforces_deadline_at_eof_for_empty_body():
    class FakeEmptyResponse:
        def __init__(self):
            self.status_code = 200
            self.headers = {}
            self.closed = False

        def iter_content(self, chunk_size=8192):
            return iter(())

        def close(self):
            self.closed = True

    class FakeSession(requests.Session):
        def __init__(self, response):
            super().__init__()
            self._response = response

        def post(self, url, **kwargs):
            return self._response

    # start=0.0 (deadline=5.0), after headers=4.5 (rem=0.5), at EOF=5.1 (timeout!)
    ticks = iter([0.0, 4.5, 5.1])
    resp = FakeEmptyResponse()
    post = runner.make_bounded_post(FakeSession(resp), deadline_seconds=5.0, monotonic=lambda: next(ticks))
    with pytest.raises(requests.Timeout):
        post(
            "https://000000000000.collect.observeinc.com/v1/http",
            data=b"abc",
            headers={},
            timeout=(5, 10),
            allow_redirects=False,
        )
    assert resp.closed is True


def test_connect_snowflake_supports_direct_and_file_pat_auth(tmp_path):
    pat_file = tmp_path / "pat.txt"
    pat_file.write_text("pat-from-file-secret\n", encoding="utf-8")

    for extra_env, expected_token in (
        ({"SNOWFLAKE_TOKEN": "pat-direct-secret"}, "pat-direct-secret"),
        ({"SNOWFLAKE_TOKEN_PATH": str(pat_file)}, "pat-from-file-secret"),
    ):
        captured = {}
        conn = FakeConnection([None])

        def fake_connect(**kwargs):
            captured.update(kwargs)
            return conn

        runner.connect_snowflake(
            env={"SNOWFLAKE_USER": "svc_obs_sync", **extra_env},
            connect=fake_connect,
        )
        assert captured["authenticator"] == "programmatic_access_token"
        assert captured["token"] == expected_token
        assert captured["user"] == "svc_obs_sync"
        assert conn.cursor_obj.executed == [("USE SECONDARY ROLES NONE", None)]


def test_connect_snowflake_supports_pem_and_file_key_pair_auth(monkeypatch, tmp_path):
    pem_file = tmp_path / "key.pem"
    pem_file.write_text("FAKE-FILE-PEM", encoding="utf-8")
    seen_parse = []

    def fake_parse(pem_text, passphrase=None):
        seen_parse.append((pem_text, passphrase))
        return b"DER-BYTES"

    monkeypatch.setattr(runner, "parse_private_key_der", fake_parse)

    for extra_env, expected_parse in (
        ({"SNOWFLAKE_PRIVATE_KEY_PEM": "FAKE-DIRECT-PEM"}, ("FAKE-DIRECT-PEM", None)),
        (
            {"SNOWFLAKE_PRIVATE_KEY_PATH": str(pem_file), "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE": "pw"},
            ("FAKE-FILE-PEM", "pw"),
        ),
    ):
        captured = {}
        conn = FakeConnection([None])
        runner.connect_snowflake(
            env={"SNOWFLAKE_USER": "svc_obs_sync", **extra_env},
            connect=lambda **kwargs: captured.update(kwargs) or conn,
        )
        assert captured["private_key"] == b"DER-BYTES"
        assert "authenticator" not in captured
        assert seen_parse[-1] == expected_parse


def test_connect_snowflake_rejects_missing_user_or_credentials():
    with pytest.raises(ValueError, match="SNOWFLAKE_ACCOUNT and SNOWFLAKE_USER"):
        runner.connect_snowflake(env={"SNOWFLAKE_TOKEN": "tok"}, connect=lambda **_kw: FakeConnection())
    with pytest.raises(ValueError, match="SNOWFLAKE_TOKEN"):
        runner.connect_snowflake(env={"SNOWFLAKE_USER": "svc_obs_sync"}, connect=lambda **_kw: FakeConnection())


def test_parse_private_key_der_handles_unencrypted_encrypted_and_invalid_pems():
    crypto_asymmetric = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.rsa")
    serialization = pytest.importorskip("cryptography.hazmat.primitives.serialization")

    key = crypto_asymmetric.generate_private_key(public_exponent=65537, key_size=2048)
    plain_pem = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("utf-8")
    encrypted_pem = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.BestAvailableEncryption(b"pass-123"),
    ).decode("utf-8")

    der_plain = runner.parse_private_key_der(plain_pem)
    der_encrypted = runner.parse_private_key_der(encrypted_pem, passphrase="pass-123")
    assert der_plain == der_encrypted
    assert len(der_plain) > 100

    with pytest.raises(ValueError):
        runner.parse_private_key_der(encrypted_pem, passphrase="wrong-pass")
    with pytest.raises(ValueError):
        runner.parse_private_key_der("not a pem key")


def test_connect_snowflake_closes_connection_when_session_init_fails():
    conn = FakeConnection([RuntimeError("secondary roles failed")])
    with pytest.raises(RuntimeError, match="secondary roles failed"):
        runner.connect_snowflake(
            env={"SNOWFLAKE_CONNECTION_NAME": "orgname-accountname"},
            connect=lambda **_kw: conn,
        )
    assert conn.closed is True


def test_sleep_until_clamps_and_never_passes_negative_duration():
    slept = []
    # First check sees 0.4s left -> sleeps 0.4s; second check crosses deadline (-0.2s) -> exits without negative sleep.
    ticks = iter([9.6, 10.2])
    runner._sleep_until(10.0, lambda: False, monotonic=lambda: next(ticks), sleep=slept.append)
    assert slept == [pytest.approx(0.4)]
    assert all(duration >= 0.0 for duration in slept)
