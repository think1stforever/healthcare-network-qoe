from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import time
from collections.abc import Callable, Mapping
from typing import Any

import requests
from requests.adapters import HTTPAdapter

from .http_transport import HttpTransport
from .send_engine import run_send
from .sf_ledger import (
    CHUNK_LEDGER_TABLE,
    PUBLISH_ALERT_TABLE,
    ROUTE_CONFIG_TABLE,
    ROUTE_USAGE_TABLE,
    RUN_ALLOWLIST_TABLE,
    _view_name,
)

LOGGER = logging.getLogger("observe_publish.runner")

DEFAULT_ACCOUNT = os.environ.get("SNOWFLAKE_ACCOUNT", "orgname-accountname")
DEFAULT_DATABASE = os.environ.get("SNOWFLAKE_DATABASE", "HEALTH_OPS_DB")
DEFAULT_SCHEMA = os.environ.get("SNOWFLAKE_SCHEMA", "SF2O_SEND")
DEFAULT_WAREHOUSE = os.environ.get("SNOWFLAKE_WAREHOUSE", "HEALTH_OPS_WH_S")
DEFAULT_HTTP_DEADLINE_SECONDS = 20.0
OK_STATUSES = frozenset(
    {
        "sent",
        "idle",
        "yielded",
        "budget_exhausted",
        "retry_wait",
        "retry_scheduled",
        "split_pending",
        "claim_unavailable",
        "preflight_ok",
    }
)
PREFLIGHT_OBJECTS = (
    _view_name("site_qoe"),
    _view_name("component_score"),
    _view_name("edge_score"),
    _view_name("path_score"),
    ROUTE_CONFIG_TABLE,
    RUN_ALLOWLIST_TABLE,
    ROUTE_USAGE_TABLE,
    CHUNK_LEDGER_TABLE,
    PUBLISH_ALERT_TABLE,
)


def parse_private_key_der(pem_text: str, passphrase: str | None = None) -> bytes:
    from cryptography.hazmat.backends import default_backend
    from cryptography.hazmat.primitives import serialization

    encoded_passphrase = passphrase.encode("utf-8") if passphrase else None
    private_key = serialization.load_pem_private_key(
        pem_text.encode("utf-8"),
        password=encoded_passphrase,
        backend=default_backend(),
    )
    return private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def redact_text(text: str, secrets: tuple[str, ...]) -> str:
    redacted = text
    for secret in secrets:
        if secret:
            redacted = redacted.replace(secret, "[REDACTED]")
    return redacted


def connect_snowflake(
    *,
    env: Mapping[str, str] | None = None,
    connect: Callable[..., Any] | None = None,
) -> Any:
    if connect is None:
        import snowflake.connector

        connect = snowflake.connector.connect
    cfg = os.environ if env is None else env
    session_parameters = {
        "TIMEZONE": "UTC",
        "LOCK_TIMEOUT": 30,
        "STATEMENT_TIMEOUT_IN_SECONDS": 60,
    }
    kwargs: dict[str, Any] = {
        "paramstyle": "qmark",
        "autocommit": True,
        "login_timeout": 15,
        "network_timeout": 30,
        "session_parameters": session_parameters,
    }
    connection_name = cfg.get("SNOWFLAKE_CONNECTION_NAME", "").strip()
    if connection_name:
        kwargs["connection_name"] = connection_name
    else:
        account = cfg.get("SNOWFLAKE_ACCOUNT", DEFAULT_ACCOUNT).strip()
        user = cfg.get("SNOWFLAKE_USER", "").strip()
        if not account or not user:
            raise ValueError("SNOWFLAKE_ACCOUNT and SNOWFLAKE_USER are required")
        kwargs["account"] = account
        kwargs["user"] = user
        pat_token = cfg.get("SNOWFLAKE_TOKEN", "").strip()
        pat_path = cfg.get("SNOWFLAKE_TOKEN_PATH", "").strip()
        pem_text = cfg.get("SNOWFLAKE_PRIVATE_KEY_PEM", "").strip()
        pem_path = cfg.get("SNOWFLAKE_PRIVATE_KEY_PATH", "").strip()
        passphrase = cfg.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE") or None
        if pat_token or pat_path:
            if not pat_token:
                with open(pat_path, encoding="utf-8") as handle:
                    pat_token = handle.read().strip()
            kwargs["authenticator"] = "programmatic_access_token"
            kwargs["token"] = pat_token
        elif pem_text:
            kwargs["private_key"] = parse_private_key_der(pem_text, passphrase)
        elif pem_path:
            with open(pem_path, encoding="utf-8") as handle:
                kwargs["private_key"] = parse_private_key_der(handle.read(), passphrase)
        else:
            raise ValueError(
                "SNOWFLAKE_TOKEN, SNOWFLAKE_TOKEN_PATH, SNOWFLAKE_PRIVATE_KEY_PEM, "
                "or SNOWFLAKE_PRIVATE_KEY_PATH is required"
            )

    for env_key, param_name, default in (
        ("SNOWFLAKE_ROLE", "role", ""),
        ("SNOWFLAKE_WAREHOUSE", "warehouse", DEFAULT_WAREHOUSE),
        ("SNOWFLAKE_DATABASE", "database", DEFAULT_DATABASE),
        ("SNOWFLAKE_SCHEMA", "schema", DEFAULT_SCHEMA),
    ):
        value = cfg.get(env_key, default).strip()
        if value:
            kwargs[param_name] = value

    connection = connect(**kwargs)
    try:
        with connection.cursor() as cursor:
            cursor.execute("USE SECONDARY ROLES NONE")
    except Exception:
        connection.close()
        raise
    return connection


def make_sql_executor(connection: Any) -> Callable[[str, tuple[object, ...]], list[dict[str, object]]]:
    try:
        from snowflake.connector import DictCursor
    except ImportError:  # pragma: no cover - unit tests using fake connections without deploy extra
        DictCursor = None

    def execute(sql: str, params: tuple[object, ...] = ()) -> list[dict[str, object]]:
        verb = sql.lstrip().split(None, 1)[0].upper() if sql.strip() else "EMPTY"
        started = time.monotonic()
        cursor_ctx = connection.cursor(DictCursor) if DictCursor is not None else connection.cursor()
        with cursor_ctx as cursor:
            try:
                cursor.execute(sql, params if params else None)
                rows = cursor.fetchall() if cursor.description is not None else []
            except Exception as error:
                LOGGER.error(
                    "snowflake_sql_error verb=%s err=%s errno=%s sqlstate=%s sfqid=%s elapsed_ms=%d",
                    verb,
                    type(error).__name__,
                    getattr(error, "errno", None),
                    getattr(error, "sqlstate", None),
                    getattr(error, "sfqid", None),
                    int((time.monotonic() - started) * 1000),
                )
                raise
            return rows

    return execute


def _set_response_socket_timeout(response: Any, timeout_seconds: float) -> None:
    raw = getattr(response, "raw", None)
    fp = getattr(raw, "_fp", None)
    inner_fp = getattr(fp, "fp", None)
    inner_raw = getattr(inner_fp, "raw", None)
    sock = getattr(inner_raw, "_sock", inner_raw)
    if sock is None:
        sock = getattr(raw, "_sock", None)
    settimeout = getattr(sock, "settimeout", None)
    if callable(settimeout):
        settimeout(max(timeout_seconds, 0.001))


def make_bounded_post(
    session: requests.Session,
    *,
    deadline_seconds: float = DEFAULT_HTTP_DEADLINE_SECONDS,
    monotonic: Callable[[], float] = time.monotonic,
) -> Callable[..., Any]:
    adapter = HTTPAdapter(max_retries=0)
    session.mount("https://", adapter)
    session.mount("http://", adapter)

    def bounded_post(
        url: str,
        *,
        data: bytes,
        headers: Mapping[str, str],
        timeout: tuple[float, float],
        allow_redirects: bool,
    ) -> Any:
        deadline = monotonic() + deadline_seconds
        connect_timeout, read_timeout = timeout
        effective_connect = min(float(connect_timeout), deadline_seconds)
        effective_read = min(float(read_timeout), deadline_seconds)
        response = session.post(
            url,
            data=data,
            headers=headers,
            timeout=(effective_connect, effective_read),
            allow_redirects=allow_redirects,
            stream=True,
        )
        try:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise requests.Timeout("total HTTP request deadline exceeded")
            _set_response_socket_timeout(response, remaining)
            try:
                for _chunk in response.iter_content(chunk_size=8192):
                    remaining = deadline - monotonic()
                    if remaining <= 0:
                        raise requests.Timeout("total HTTP response deadline exceeded")
                    _set_response_socket_timeout(response, remaining)
            except TimeoutError as error:
                raise requests.Timeout("total HTTP response deadline exceeded") from error
            if deadline - monotonic() <= 0:
                raise requests.Timeout("total HTTP response deadline exceeded")
        except Exception:
            response.close()
            raise
        finally:
            response.close()
        return response

    return bounded_post


def run_preflight(sql_executor: Callable[[str, tuple[object, ...]], list[dict[str, object]]]) -> dict[str, object]:
    ctx_rows = sql_executor(
        "SELECT CURRENT_ROLE() AS ROLE_NAME, CURRENT_WAREHOUSE() AS WAREHOUSE_NAME, "
        "CURRENT_SECONDARY_ROLES() AS SECONDARY_ROLES",
        (),
    )
    tz_rows = sql_executor("SHOW PARAMETERS LIKE 'TIMEZONE' IN SESSION", ())
    timezone_value = next(
        (str(row.get("value", row.get("VALUE", ""))) for row in tz_rows),
        "",
    )
    missing: list[str] = []
    for object_name in PREFLIGHT_OBJECTS:
        try:
            sql_executor(f"SELECT 1 FROM {object_name} LIMIT 0", ())
        except Exception:
            missing.append(object_name)
    context = ctx_rows[0] if ctx_rows else {}
    ok = timezone_value.upper() == "UTC" and not missing
    return {
        "status": "preflight_ok" if ok else "preflight_failed",
        "role": context.get("ROLE_NAME"),
        "warehouse": context.get("WAREHOUSE_NAME"),
        "secondary_roles": context.get("SECONDARY_ROLES"),
        "session_timezone": timezone_value,
        "missing_or_inaccessible": missing,
    }


def run_once(
    sql_executor: Callable[[str, tuple[object, ...]], list[dict[str, object]]],
    bearer_token: str,
    *,
    http_deadline_seconds: float = DEFAULT_HTTP_DEADLINE_SECONDS,
    monotonic: Callable[[], float] = time.monotonic,
    session_factory: Callable[[], requests.Session] = requests.Session,
) -> dict[str, object]:
    http_session = session_factory()
    try:
        transport = HttpTransport(
            make_bounded_post(http_session, deadline_seconds=http_deadline_seconds, monotonic=monotonic),
            bearer_token,
        )
        return run_send(sql_executor, transport, monotonic)
    finally:
        http_session.close()


def _sleep_until(
    deadline_sleep: float,
    is_stopped: Callable[[], bool],
    *,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    while not is_stopped():
        remaining = deadline_sleep - monotonic()
        if remaining <= 0:
            break
        sleep(min(1.0, max(0.0, remaining)))


def _serialize_result(result: Mapping[str, object], secrets: tuple[str, ...]) -> str:
    payload = {key: (value.isoformat() if hasattr(value, "isoformat") else value) for key, value in result.items()}
    return redact_text(json.dumps(payload, sort_keys=True, separators=(",", ":")), secrets)


def main(argv: list[str] | None = None, *, env: Mapping[str, str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="External Snowflake -> Observe QoE v2 publisher runner")
    parser.add_argument("--preflight-only", action="store_true", help="Verify read-only Snowflake access and exit")
    parser.add_argument(
        "--loop-seconds",
        type=int,
        default=0,
        help="Run continuously every N seconds (for long-lived AKS Deployment; 0 = single run)",
    )
    args = parser.parse_args(argv)
    cfg = os.environ if env is None else env
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    token = cfg.get("OBSERVE_INGEST_TOKEN", "").strip()
    secrets = (
        token,
        cfg.get("SNOWFLAKE_TOKEN", "").strip(),
        cfg.get("SNOWFLAKE_PRIVATE_KEY_PEM", "").strip(),
    )
    if not args.preflight_only and not token:
        print(_serialize_result({"status": "blocked", "error_code": "MISSING_OBSERVE_TOKEN"}, secrets))
        return 1

    deadline = float(cfg.get("SF2O_HTTP_DEADLINE_SECONDS", str(DEFAULT_HTTP_DEADLINE_SECONDS)))
    stop_requested = False

    def _handle_stop(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    if args.loop_seconds > 0:
        signal.signal(signal.SIGTERM, _handle_stop)
        signal.signal(signal.SIGINT, _handle_stop)

    while True:
        started = time.monotonic()
        connection = None
        try:
            connection = connect_snowflake(env=cfg)
            sql_executor = make_sql_executor(connection)
            if args.preflight_only:
                result = run_preflight(sql_executor)
            else:
                result = run_once(sql_executor, token, http_deadline_seconds=deadline)
        except Exception as error:
            result = {"status": "blocked", "error_code": type(error).__name__}
        finally:
            if connection is not None:
                connection.close()

        result["elapsed_ms"] = int((time.monotonic() - started) * 1000)
        print(_serialize_result(result, secrets), flush=True)
        exit_code = 0 if result.get("status") in OK_STATUSES else 1
        if args.loop_seconds <= 0 or stop_requested:
            return exit_code
        remaining = max(0.0, args.loop_seconds - (time.monotonic() - started))
        _sleep_until(time.monotonic() + remaining, lambda: stop_requested)
        if stop_requested:
            return 0


if __name__ == "__main__":
    sys.exit(main())
