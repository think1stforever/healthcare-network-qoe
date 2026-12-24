USE ROLE NETOPS_ENG_ROLE;
USE WAREHOUSE NETOPS_WH_S;
USE DATABASE NETOPS_DB;
USE SCHEMA OBSERVE_SYNC;

CREATE OR REPLACE PROCEDURE NETOPS_DB.OBSERVE_SYNC.SP_OBS_SYNC_PUBLISH_LIVE(
    DRY_RUN BOOLEAN DEFAULT FALSE,
    MAX_TICKS_PER_ROUTE NUMBER DEFAULT 2,
    ROUTE_FILTER VARCHAR DEFAULT NULL
)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python==1.58.0', 'requests==2.34.2')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (QOE_OBSERVE_OBS_SYNC_EAI)
SECRETS = ('observe_token' = NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_OBSERVE_INGEST_TOKEN)
EXECUTE AS OWNER
AS
$$
from __future__ import annotations

import datetime as dt
import decimal
import gzip
import hashlib
import json
import math
import re
import time
import uuid

import _snowflake
import requests
from requests.adapters import HTTPAdapter

ALLOWED_COLLECTOR_URL = "https://000000000000.collect.observeinc.com/v1/http"
EMAIL_NOTIFICATION_INTEGRATION = "OPS_EMAIL_INT"
DEFAULT_ALERT_EMAIL = "ops-alerts@example.org"
ENVIRONMENT = "dev"
ORIGIN = "snowflake:NETOPS_DB"
SCHEMA_VERSION = 1
MAX_RAW_CHUNK_BYTES = 2 * 1024 * 1024
MAX_GZIP_CHUNK_BYTES = 512 * 1024
HTTP_CONNECT_TIMEOUT_S = 5.0
HTTP_READ_TIMEOUT_S = 20.0
MAX_HTTP_RETRIES = 3
CLAIM_LEASE_SECONDS = 240
TS_FMT = 'YYYY-MM-DD"T"HH24:MI:SS.FF9'

VALID_VIEW_RE = re.compile(r"^NETOPS_DB\.TELEMETRY_STG\.V_OBS_EXPORT_[A-Z0-9_]+$")
VALID_COL_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
VALID_EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+-]+@example\.org$")

def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)

def _iso_utc(val) -> str | None:
    if val is None:
        return None
    if isinstance(val, dt.datetime):
        if val.tzinfo is None:
            val = val.replace(tzinfo=dt.timezone.utc)
        else:
            val = val.astimezone(dt.timezone.utc)
        return val.isoformat(timespec="microseconds").replace("+00:00", "Z")
    return str(val)

def _clean_value(val, parse_json: bool = False):
    if val is None:
        return None
    if isinstance(val, dt.datetime):
        return _iso_utc(val)
    if isinstance(val, dt.date):
        return val.isoformat()
    if isinstance(val, decimal.Decimal):
        if val.is_nan() or val.is_infinite():
            return None
        return int(val) if val == val.to_integral_value() else float(val)
    if isinstance(val, float):
        return None if (math.isnan(val) or math.isinf(val)) else val
    if parse_json and isinstance(val, str):
        try:
            return json.loads(val)
        except ValueError:
            return val
    return val

def _canonical_json(obj) -> bytes:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")

def _parse_string_list(raw_val) -> tuple[str, ...]:
    if raw_val is None:
        return ()
    if isinstance(raw_val, str):
        parsed = json.loads(raw_val)
    else:
        parsed = raw_val
    if not isinstance(parsed, list):
        raise ValueError("Route config list column must be a JSON array")
    return tuple(str(item).strip().lower() for item in parsed if str(item).strip())

def _validate_route_config(row: dict) -> dict:
    route = str(row["ROUTE"]).strip()
    view = str(row["SOURCE_VIEW"]).strip().upper()
    source_table = str(row["SOURCE_TABLE"]).strip().upper()
    ts_col = str(row["TS_COLUMN"]).strip().lower()
    raw_cursor_col = row.get("CURSOR_COLUMN")
    cursor_col = str(raw_cursor_col).strip().lower() if raw_cursor_col and str(raw_cursor_col).strip() else ts_col
    raw_cursor_id_col = row.get("CURSOR_ID_COLUMN")
    cursor_id_col = (
        str(raw_cursor_id_col).strip().lower()
        if raw_cursor_id_col is not None and str(raw_cursor_id_col).strip()
        else None
    )
    collector_url = str(row.get("COLLECTOR_URL") or ALLOWED_COLLECTOR_URL).strip()
    alert_email = str(row.get("ALERT_EMAIL") or DEFAULT_ALERT_EMAIL).strip()

    if not VALID_VIEW_RE.fullmatch(view):
        raise ValueError(f"Route '{route}' SOURCE_VIEW '{view}' violates V_OBS_EXPORT_* allowlist")
    if not VALID_COL_RE.fullmatch(ts_col):
        raise ValueError(f"Route '{route}' TS_COLUMN '{ts_col}' is not a valid lowercase identifier")
    if not VALID_COL_RE.fullmatch(cursor_col):
        raise ValueError(f"Route '{route}' CURSOR_COLUMN '{cursor_col}' is not a valid lowercase identifier")
    if cursor_id_col is not None and not VALID_COL_RE.fullmatch(cursor_id_col):
        raise ValueError(f"Route '{route}' CURSOR_ID_COLUMN '{cursor_id_col}' is not a valid lowercase identifier")
    if collector_url != ALLOWED_COLLECTOR_URL:
        raise ValueError(f"Route '{route}' COLLECTOR_URL must equal the allowlisted Observe collector endpoint")
    if not VALID_EMAIL_RE.fullmatch(alert_email):
        alert_email = DEFAULT_ALERT_EMAIL

    key_cols = _parse_string_list(row.get("KEY_COLUMNS"))
    if not key_cols:
        raise ValueError(f"Route '{route}' KEY_COLUMNS must be non-empty")
    json_cols = _parse_string_list(row.get("JSON_COLUMNS"))

    return {
        "route": route,
        "view": view,
        "source_table": source_table,
        "ts_col": ts_col,
        "cursor_col": cursor_col,
        "cursor_id_col": cursor_id_col,
        "key_cols": key_cols,
        "json_cols": json_cols,
        "collector_url": collector_url,
        "alert_email": alert_email,
    }

def _load_raw_routes(session, route_filter: str | None = None) -> list[dict]:
    if route_filter and str(route_filter).strip():
        rows = session.sql(
            """
            SELECT ROUTE, SOURCE_VIEW, SOURCE_TABLE, TS_COLUMN, CURSOR_COLUMN, CURSOR_ID_COLUMN,
                   KEY_COLUMNS, JSON_COLUMNS, COLLECTOR_URL, ALERT_EMAIL
            FROM NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG
            WHERE ENABLED = TRUE AND ROUTE = ?
            ORDER BY ROUTE
            """,
            params=[str(route_filter).strip()],
        ).collect()
    else:
        rows = session.sql(
            """
            SELECT ROUTE, SOURCE_VIEW, SOURCE_TABLE, TS_COLUMN, CURSOR_COLUMN, CURSOR_ID_COLUMN,
                   KEY_COLUMNS, JSON_COLUMNS, COLLECTOR_URL, ALERT_EMAIL
            FROM NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG
            WHERE ENABLED = TRUE
            ORDER BY ROUTE
            """
        ).collect()
    return [r.as_dict() for r in rows]

def _claim_route(session, route: str, run_id: str) -> bool:
    rows = session.sql(
        """
        UPDATE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG
        SET CLAIM_RUN_ID = ?,
            CLAIM_EXPIRES_AT_UTC = DATEADD('SECOND', ?, CURRENT_TIMESTAMP())
        WHERE ROUTE = ?
          AND ENABLED = TRUE
          AND (CLAIM_EXPIRES_AT_UTC IS NULL OR CLAIM_EXPIRES_AT_UTC < CURRENT_TIMESTAMP())
        """,
        params=[run_id, CLAIM_LEASE_SECONDS, route],
    ).collect()
    return bool(rows and int(rows[0][0]) > 0)

def _release_route_claim(session, route: str, run_id: str) -> None:
    try:
        session.sql(
            """
            UPDATE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG
            SET CLAIM_RUN_ID = NULL,
                CLAIM_EXPIRES_AT_UTC = NULL
            WHERE ROUTE = ? AND CLAIM_RUN_ID = ?
            """,
            params=[route, run_id],
        ).collect()
    except Exception:
        pass

def _build_event_line(route_cfg: dict, row_dict: dict) -> bytes:
    json_cols = set(route_cfg["json_cols"])
    payload = {str(k).lower(): _clean_value(v, parse_json=(str(k).lower() in json_cols)) for k, v in row_dict.items()}
    missing_keys = [k for k in route_cfg["key_cols"] if k not in payload]
    if missing_keys:
        raise ValueError(f"Route '{route_cfg['route']}' KEY_COLUMNS missing from source view: {missing_keys}")
    event_ts_utc = payload.get(route_cfg["ts_col"])
    logical_key = {k: payload[k] for k in route_cfg["key_cols"]}
    key_bytes = _canonical_json({"route": route_cfg["route"], "key": logical_key})
    event_id = hashlib.sha256(key_bytes).hexdigest()
    payload_hash = hashlib.sha256(_canonical_json(payload)).hexdigest()
    envelope = {
        "schema_version": SCHEMA_VERSION,
        "origin": ORIGIN,
        "environment": ENVIRONMENT,
        "route": route_cfg["route"],
        "source_table": route_cfg["source_table"],
        "event_ts_utc": event_ts_utc,
        "event_id": event_id,
        "payload_hash": payload_hash,
        "logical_key": logical_key,
        "values": payload,
    }
    return _canonical_json(envelope) + b"\n"

def _pack_chunks(lines: list[bytes]) -> list[tuple[bytes, int, int]]:
    chunks: list[tuple[bytes, int, int]] = []
    buf: list[bytes] = []
    raw_len = 0

    def flush(items: list[bytes]) -> None:
        if not items:
            return
        raw = b"".join(items)
        gz = gzip.compress(raw, compresslevel=6, mtime=0)
        if len(gz) <= MAX_GZIP_CHUNK_BYTES or len(items) == 1:
            chunks.append((gz, len(raw), len(items)))
        else:
            mid = len(items) // 2
            flush(items[:mid])
            flush(items[mid:])

    for line in lines:
        if buf and raw_len + len(line) > MAX_RAW_CHUNK_BYTES:
            flush(buf)
            buf = []
            raw_len = 0
        buf.append(line)
        raw_len += len(line)
    flush(buf)
    return chunks

class ObserveHttpError(RuntimeError):
    def __init__(self, status_code: int, message: str):
        super().__init__(message)
        self.status_code = status_code

def _post_chunk(http_session: requests.Session, collector_url: str, token: str, gz_bytes: bytes) -> int:
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/x-ndjson",
        "Content-Encoding": "gzip",
    }
    last_status = 0
    for attempt in range(MAX_HTTP_RETRIES):
        resp = http_session.post(
            collector_url,
            data=gz_bytes,
            headers=headers,
            timeout=(HTTP_CONNECT_TIMEOUT_S, HTTP_READ_TIMEOUT_S),
            allow_redirects=False,
        )
        last_status = resp.status_code
        resp.close()
        if 200 <= last_status < 300:
            return last_status
        if last_status in (429, 500, 502, 503, 504) and attempt + 1 < MAX_HTTP_RETRIES:
            time.sleep(min(4.0, 0.5 * (2 ** attempt)))
            continue
        raise ObserveHttpError(last_status, f"Observe collector returned HTTP {last_status}")
    raise ObserveHttpError(last_status, f"Observe collector retries exhausted (last HTTP {last_status})")

def _redact(text: str, token: str) -> str:
    return text.replace(token, "[REDACTED]") if token else text

def _record_alert_and_notify(
    session,
    *,
    run_id: str,
    route: str,
    alert_code: str,
    error_summary: str,
    alert_email: str,
    http_status: int | None = None,
    event_count: int = 0,
    raw_bytes: int = 0,
    gzip_bytes: int = 0,
) -> bool:
    alert_id = uuid.uuid4().hex
    try:
        session.sql(
            """
            INSERT INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_PUBLISH_ALERT
                (ALERT_ID, ROUTE, RUN_KEY, TICK_END_UTC, CHUNK_NO, ALERT_CODE, HTTP_STATUS, EVENT_COUNT, RAW_BYTES, GZIP_BYTES)
            VALUES (?, ?, ?, CURRENT_TIMESTAMP(), 0, ?, NULLIF(?, -1), ?, ?, ?)
            """,
            params=[
                alert_id,
                route,
                run_id,
                alert_code[:64],
                http_status if http_status is not None else -1,
                event_count,
                raw_bytes,
                gzip_bytes,
            ],
        ).collect()
    except Exception:
        pass

    subject = f"[OBS_SYNC ALERT] DEV Snowflake->Observe failure on route {route} ({alert_code})"
    body = (
        "Automated Snowflake-to-Observe connector failure alert.\n\n"
        f"Environment: (NETOPS_DB.OBSERVE_SYNC)\n"
        f"Run ID: {run_id}\n"
        f"Route: {route}\n"
        f"Alert Code: {alert_code}\n"
        f"HTTP Status: {http_status if http_status is not None else 'N/A'}\n"
        f"Watermark: NOT advanced (preserved for safe retry)\n"
        f"Error: {error_summary}\n"
    )
    try:
        session.sql(
            "CALL SYSTEM$SEND_EMAIL(?, ?, ?, ?)",
            params=[EMAIL_NOTIFICATION_INTEGRATION, alert_email, subject, body],
        ).collect()
        return True
    except Exception:
        return False

def run(session, dry_run: bool = False, max_ticks_per_route: int = 2, route_filter: str | None = None):
    run_id = uuid.uuid4().hex
    run_started_utc = _utc_now()
    started_all = time.monotonic()
    token = _snowflake.get_generic_secret_string("observe_token").strip()
    if not dry_run and (not token or token == "PENDING_OBSERVE_INGEST_TOKEN" or ":" not in token):
        ended_utc = _utc_now()
        err = "Observe ingest token secret is missing or malformed"
        session.sql(
            """
            INSERT INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_LOG
                (RUN_ID, ROUTE, STATUS, ERROR_SUMMARY, ELAPSED_MS, STARTED_AT_UTC, ENDED_AT_UTC)
            VALUES (?, '__ALL__', 'blocked', ?, ?, TO_TIMESTAMP_TZ(?), TO_TIMESTAMP_TZ(?))
            """,
            params=[run_id, err, int((time.monotonic() - started_all) * 1000), _iso_utc(run_started_utc), _iso_utc(ended_utc)],
        ).collect()
        alert_sent = _record_alert_and_notify(
            session,
            run_id=run_id,
            route="__ALL__",
            alert_code="INVALID_TOKEN",
            error_summary=err,
            alert_email=DEFAULT_ALERT_EMAIL,
        )
        return {
            "run_id": run_id,
            "started_at_utc": _iso_utc(run_started_utc),
            "ended_at_utc": _iso_utc(ended_utc),
            "status": "blocked",
            "alert_sent": alert_sent,
            "error": err,
        }

    try:
        raw_routes = _load_raw_routes(session, route_filter=route_filter)
    except Exception as exc:
        ended_utc = _utc_now()
        err = _redact(f"{type(exc).__name__}: {exc}", token)[:1000]
        try:
            session.sql(
                """
                INSERT INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_LOG
                    (RUN_ID, ROUTE, STATUS, ERROR_SUMMARY, ELAPSED_MS, STARTED_AT_UTC, ENDED_AT_UTC)
                VALUES (?, '__CONFIG__', 'error', ?, ?, TO_TIMESTAMP_TZ(?), TO_TIMESTAMP_TZ(?))
                """,
                params=[run_id, err, int((time.monotonic() - started_all) * 1000), _iso_utc(run_started_utc), _iso_utc(ended_utc)],
            ).collect()
        except Exception:
            pass
        alert_sent = _record_alert_and_notify(
            session,
            run_id=run_id,
            route="__CONFIG__",
            alert_code="CONFIG_LOAD_ERROR",
            error_summary=err,
            alert_email=DEFAULT_ALERT_EMAIL,
        )
        return {
            "run_id": run_id,
            "started_at_utc": _iso_utc(run_started_utc),
            "ended_at_utc": _iso_utc(ended_utc),
            "status": "error",
            "alert_sent": alert_sent,
            "error": err,
        }

    http_session = requests.Session()
    http_session.mount("https://", HTTPAdapter(max_retries=0))

    max_ticks = max(1, int(max_ticks_per_route or 1))
    summary = {
        "run_id": run_id,
        "started_at_utc": _iso_utc(run_started_utc),
        "dry_run": bool(dry_run),
        "route_count": len(raw_routes),
        "routes": {},
    }
    any_error = False

    try:
        for raw_row in raw_routes:
            route = str(raw_row.get("ROUTE") or "__UNKNOWN__").strip() or "__UNKNOWN__"
            raw_alert_email = str(raw_row.get("ALERT_EMAIL") or DEFAULT_ALERT_EMAIL).strip()
            alert_email = raw_alert_email if VALID_EMAIL_RE.fullmatch(raw_alert_email) else DEFAULT_ALERT_EMAIL
            route_started_utc = _utc_now()
            t0 = time.monotonic()
            route_res = {
                "ticks_sent": 0,
                "rows_sent": 0,
                "chunks_sent": 0,
                "raw_bytes": 0,
                "gzip_bytes": 0,
                "status": "idle",
                "started_at_utc": _iso_utc(route_started_utc),
            }
            cur_tick_ts_str = None
            cur_rows = 0
            cur_chunks = 0
            cur_raw = 0
            cur_gz = 0
            claimed = False

            try:
                cfg = _validate_route_config(raw_row)
                alert_email = cfg["alert_email"]
                view = cfg["view"]
                cursor_col = cfg["cursor_col"]
                cursor_id_col = cfg["cursor_id_col"]

                if not dry_run:
                    claimed = _claim_route(session, route, run_id)
                    if not claimed:
                        route_res["status"] = "skipped_locked"
                        route_res["ended_at_utc"] = _iso_utc(_utc_now())
                        summary["routes"][route] = route_res
                        continue

                wm_rows = session.sql(
                    f"SELECT TO_VARCHAR(LAST_SENT_TS_UTC, '{TS_FMT}') AS TS_STR, "
                    "LAST_SENT_CURSOR_ID AS CURSOR_ID "
                    "FROM NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_WATERMARK WHERE ROUTE = ?",
                    params=[route],
                ).collect()
                last_ts_str = wm_rows[0]["TS_STR"] if wm_rows else None
                last_cursor_id = wm_rows[0]["CURSOR_ID"] if wm_rows else None

                if last_ts_str is None:
                    if cursor_id_col:
                        tick_rows = session.sql(
                            f'SELECT TO_VARCHAR("{cursor_col}", \'{TS_FMT}\') AS TS_STR, '
                            f'CAST("{cursor_id_col}" AS VARCHAR) AS CURSOR_ID '
                            f'FROM {view} WHERE "{cursor_col}" IS NOT NULL AND "{cursor_id_col}" IS NOT NULL '
                            f'ORDER BY "{cursor_col}" DESC, CAST("{cursor_id_col}" AS VARCHAR) DESC LIMIT 1'
                        ).collect()
                    else:
                        tick_rows = session.sql(
                            f'SELECT TO_VARCHAR(MAX("{cursor_col}"), \'{TS_FMT}\') AS TS_STR, '
                            f'NULL AS CURSOR_ID '
                            f'FROM {view} WHERE "{cursor_col}" IS NOT NULL'
                        ).collect()
                    pending_ticks = [(r["TS_STR"], r["CURSOR_ID"]) for r in tick_rows if r["TS_STR"] is not None]
                elif cursor_id_col:
                    tick_rows = session.sql(
                        f'SELECT DISTINCT TO_VARCHAR("{cursor_col}", \'{TS_FMT}\') AS TS_STR, '
                        f'CAST("{cursor_id_col}" AS VARCHAR) AS CURSOR_ID '
                        f'FROM {view} '
                        f'WHERE "{cursor_id_col}" IS NOT NULL '
                        f'  AND ("{cursor_col}" > TO_TIMESTAMP_NTZ(?, \'{TS_FMT}\') '
                        f'       OR ("{cursor_col}" = TO_TIMESTAMP_NTZ(?, \'{TS_FMT}\') '
                        f'           AND CAST("{cursor_id_col}" AS VARCHAR) > ?)) '
                        f'ORDER BY TS_STR ASC, CURSOR_ID ASC LIMIT {max_ticks}',
                        params=[last_ts_str, last_ts_str, str(last_cursor_id or "")],
                    ).collect()
                    pending_ticks = [(r["TS_STR"], r["CURSOR_ID"]) for r in tick_rows if r["TS_STR"] is not None]
                else:
                    tick_rows = session.sql(
                        f'SELECT DISTINCT TO_VARCHAR("{cursor_col}", \'{TS_FMT}\') AS TS_STR, '
                        f'NULL AS CURSOR_ID '
                        f'FROM {view} WHERE "{cursor_col}" > TO_TIMESTAMP_NTZ(?, \'{TS_FMT}\') '
                        f'ORDER BY TS_STR ASC LIMIT {max_ticks}',
                        params=[last_ts_str],
                    ).collect()
                    pending_ticks = [(r["TS_STR"], r["CURSOR_ID"]) for r in tick_rows if r["TS_STR"] is not None]

                if not pending_ticks:
                    route_res["ended_at_utc"] = _iso_utc(_utc_now())
                    summary["routes"][route] = route_res
                    continue

                for tick_ts_str, tick_cursor_id in pending_ticks:
                    tick_started_utc = _utc_now()
                    tick_t0 = time.monotonic()
                    cur_tick_ts_str = tick_ts_str
                    cur_rows, cur_chunks, cur_raw, cur_gz = 0, 0, 0, 0
                    if cursor_id_col and tick_cursor_id is not None:
                        data_rows = session.sql(
                            f'SELECT * FROM {view} '
                            f'WHERE "{cursor_col}" = TO_TIMESTAMP_NTZ(?, \'{TS_FMT}\') '
                            f'  AND CAST("{cursor_id_col}" AS VARCHAR) = ?',
                            params=[tick_ts_str, str(tick_cursor_id)],
                        ).collect()
                    else:
                        data_rows = session.sql(
                            f'SELECT * FROM {view} '
                            f'WHERE "{cursor_col}" = TO_TIMESTAMP_NTZ(?, \'{TS_FMT}\')',
                            params=[tick_ts_str],
                        ).collect()
                    if not data_rows:
                        continue
                    lines = [_build_event_line(cfg, r.as_dict()) for r in data_rows]
                    chunks = _pack_chunks(lines)
                    tick_raw = sum(c[1] for c in chunks)
                    tick_gz = sum(len(c[0]) for c in chunks)
                    cur_rows, cur_chunks, cur_raw, cur_gz = len(lines), len(chunks), tick_raw, tick_gz
                    http_status = None

                    if not dry_run:
                        for gz_bytes, _rlen, _rcnt in chunks:
                            http_status = _post_chunk(http_session, cfg["collector_url"], token, gz_bytes)

                    tick_ended_utc = _utc_now()
                    elapsed_ms = int((time.monotonic() - tick_t0) * 1000)
                    status_str = "dry_run_ok" if dry_run else "sent"

                    if not dry_run:
                        tx_open = False
                        try:
                            session.sql("BEGIN TRANSACTION").collect()
                            tx_open = True
                            claim_check = session.sql(
                                """
                                UPDATE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG
                                SET CLAIM_EXPIRES_AT_UTC = DATEADD('SECOND', ?, CURRENT_TIMESTAMP())
                                WHERE ROUTE = ?
                                  AND CLAIM_RUN_ID = ?
                                  AND CLAIM_EXPIRES_AT_UTC >= CURRENT_TIMESTAMP()
                                """,
                                params=[CLAIM_LEASE_SECONDS, route, run_id],
                            ).collect()
                            if not claim_check or int(claim_check[0][0]) == 0:
                                raise RuntimeError(f"Route '{route}' lost or expired lease claim before watermark commit")

                            session.sql(
                                f"""
                                MERGE INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_WATERMARK AS T
                                USING (
                                    SELECT
                                        ? AS ROUTE,
                                        TO_TIMESTAMP_NTZ(?, '{TS_FMT}') AS TS,
                                        NULLIF(?, '') AS CURSOR_ID,
                                        ? AS ROW_CNT,
                                        ? AS CHUNK_CNT,
                                        ? AS RAW_B,
                                        ? AS GZ_B
                                ) AS S
                                ON T.ROUTE = S.ROUTE
                                WHEN MATCHED AND (
                                    T.LAST_SENT_TS_UTC IS NULL
                                    OR T.LAST_SENT_TS_UTC < S.TS
                                    OR (
                                        T.LAST_SENT_TS_UTC = S.TS
                                        AND COALESCE(T.LAST_SENT_CURSOR_ID, '') < COALESCE(S.CURSOR_ID, '')
                                    )
                                ) THEN UPDATE SET
                                    LAST_SENT_TS_UTC = S.TS,
                                    LAST_SENT_CURSOR_ID = S.CURSOR_ID,
                                    LAST_ROW_COUNT = S.ROW_CNT,
                                    LAST_CHUNK_COUNT = S.CHUNK_CNT,
                                    LAST_RAW_BYTES = S.RAW_B,
                                    LAST_GZIP_BYTES = S.GZ_B,
                                    LAST_STATUS = 'SENT',
                                    UPDATED_AT_UTC = CURRENT_TIMESTAMP()
                                WHEN NOT MATCHED THEN INSERT (
                                    ROUTE, LAST_SENT_TS_UTC, LAST_SENT_CURSOR_ID, LAST_ROW_COUNT, LAST_CHUNK_COUNT,
                                    LAST_RAW_BYTES, LAST_GZIP_BYTES, LAST_STATUS, UPDATED_AT_UTC
                                ) VALUES (
                                    S.ROUTE, S.TS, S.CURSOR_ID, S.ROW_CNT, S.CHUNK_CNT,
                                    S.RAW_B, S.GZ_B, 'SENT', CURRENT_TIMESTAMP()
                                )
                                """,
                                params=[
                                    route,
                                    tick_ts_str,
                                    str(tick_cursor_id or ""),
                                    len(lines),
                                    len(chunks),
                                    tick_raw,
                                    tick_gz,
                                ],
                            ).collect()

                            session.sql(
                                f"""
                                INSERT INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_LOG
                                    (RUN_ID, ROUTE, WATERMARK_TS_UTC, ROW_COUNT, CHUNK_COUNT, RAW_BYTES, GZIP_BYTES,
                                     HTTP_STATUS, STATUS, ELAPSED_MS, STARTED_AT_UTC, ENDED_AT_UTC)
                                VALUES (?, ?, TO_TIMESTAMP_NTZ(?, '{TS_FMT}'), ?, ?, ?, ?, NULLIF(?, -1), ?, ?, TO_TIMESTAMP_TZ(?), TO_TIMESTAMP_TZ(?))
                                """,
                                params=[
                                    run_id,
                                    route,
                                    tick_ts_str,
                                    len(lines),
                                    len(chunks),
                                    tick_raw,
                                    tick_gz,
                                    http_status if http_status is not None else -1,
                                    status_str,
                                    elapsed_ms,
                                    _iso_utc(tick_started_utc),
                                    _iso_utc(tick_ended_utc),
                                ],
                            ).collect()
                            session.sql("COMMIT").collect()
                            tx_open = False
                        except Exception:
                            if tx_open:
                                try:
                                    session.sql("ROLLBACK").collect()
                                except Exception:
                                    pass
                            raise
                    else:
                        session.sql(
                            f"""
                            INSERT INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_LOG
                                (RUN_ID, ROUTE, WATERMARK_TS_UTC, ROW_COUNT, CHUNK_COUNT, RAW_BYTES, GZIP_BYTES,
                                 HTTP_STATUS, STATUS, ELAPSED_MS, STARTED_AT_UTC, ENDED_AT_UTC)
                            VALUES (?, ?, TO_TIMESTAMP_NTZ(?, '{TS_FMT}'), ?, ?, ?, ?, NULLIF(?, -1), ?, ?, TO_TIMESTAMP_TZ(?), TO_TIMESTAMP_TZ(?))
                            """,
                            params=[
                                run_id,
                                route,
                                tick_ts_str,
                                len(lines),
                                len(chunks),
                                tick_raw,
                                tick_gz,
                                http_status if http_status is not None else -1,
                                status_str,
                                elapsed_ms,
                                _iso_utc(tick_started_utc),
                                _iso_utc(tick_ended_utc),
                            ],
                        ).collect()

                    route_res["ticks_sent"] += 1
                    route_res["rows_sent"] += len(lines)
                    route_res["chunks_sent"] += len(chunks)
                    route_res["raw_bytes"] += tick_raw
                    route_res["gzip_bytes"] += tick_gz
                    route_res["last_ts"] = f"{tick_ts_str}Z"
                    if tick_cursor_id is not None:
                        route_res["last_cursor_id"] = str(tick_cursor_id)
                    route_res["status"] = status_str
                    route_res["ended_at_utc"] = _iso_utc(tick_ended_utc)

            except Exception as exc:
                any_error = True
                err_ended_utc = _utc_now()
                http_status = getattr(exc, "status_code", None)
                alert_code = f"HTTP_{http_status}" if http_status else type(exc).__name__.upper()
                err_msg = _redact(f"{type(exc).__name__}: {exc}", token)[:1000]
                route_res["status"] = "error"
                route_res["error"] = err_msg
                route_res["ended_at_utc"] = _iso_utc(err_ended_utc)
                try:
                    session.sql(
                        f"""
                        INSERT INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_LOG
                            (RUN_ID, ROUTE, WATERMARK_TS_UTC, ROW_COUNT, CHUNK_COUNT, RAW_BYTES, GZIP_BYTES,
                             HTTP_STATUS, STATUS, ERROR_SUMMARY, ELAPSED_MS, STARTED_AT_UTC, ENDED_AT_UTC)
                        VALUES (?, ?, TO_TIMESTAMP_NTZ(NULLIF(?, ''), '{TS_FMT}'), ?, ?, ?, ?, NULLIF(?, -1), 'error', ?, ?, TO_TIMESTAMP_TZ(?), TO_TIMESTAMP_TZ(?))
                        """,
                        params=[
                            run_id,
                            route,
                            cur_tick_ts_str or "",
                            cur_rows,
                            cur_chunks,
                            cur_raw,
                            cur_gz,
                            http_status if http_status is not None else -1,
                            err_msg,
                            int((time.monotonic() - t0) * 1000),
                            _iso_utc(route_started_utc),
                            _iso_utc(err_ended_utc),
                        ],
                    ).collect()
                except Exception:
                    pass
                route_res["alert_sent"] = _record_alert_and_notify(
                    session,
                    run_id=run_id,
                    route=route,
                    alert_code=alert_code,
                    error_summary=err_msg,
                    alert_email=alert_email,
                    http_status=http_status,
                    event_count=cur_rows,
                    raw_bytes=cur_raw,
                    gzip_bytes=cur_gz,
                )
            finally:
                if claimed:
                    _release_route_claim(session, route, run_id)

            summary["routes"][route] = route_res
    finally:
        http_session.close()

    run_ended_utc = _utc_now()
    summary["ended_at_utc"] = _iso_utc(run_ended_utc)
    summary["status"] = "partial_error" if any_error else ("dry_run_ok" if dry_run else "ok")
    summary["elapsed_ms"] = int((time.monotonic() - started_all) * 1000)
    return summary
$$;
