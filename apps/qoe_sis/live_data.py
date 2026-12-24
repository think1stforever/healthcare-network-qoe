import importlib
import json
import os
import queue
import re
import sys
import threading
import time
import weakref
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

SRC = os.environ.get("QOE_SNOWFLAKE_SCHEMA_FQN", "NETOPS_DB.TELEMETRY_STG")
_CELLULAR_RE = re.compile(
    r"(?:^|[^a-z0-9])(cell|cellular|lte|5g|wwan|firstnet|cradlepoint|starlink|satellite|t-?mobile|wireless|mobile)(?:$|[^a-z0-9])",
    re.IGNORECASE,
)
_WIRED_OVERRIDE_RE = re.compile(
    r"(?:^|[^a-z0-9])(mpls|adi|dia|ase|ethernet|fiber|fios|broadband|coax|cable|evpl|epl|p2p|pip)(?:$|[^a-z0-9])",
    re.IGNORECASE,
)
_STRICT_CELLULAR_RE = re.compile(
    r"(?:^|[^a-z0-9])(cell|cellular|lte|5g|wwan|firstnet|cradlepoint|starlink|satellite)(?:$|[^a-z0-9])",
    re.IGNORECASE,
)


_BARE_IPV4_RE = re.compile(r"^(?:\d{1,3}\.){3}\d{1,3}$")


def _is_bare_ipv4_link_id(link_id):
    return bool(_BARE_IPV4_RE.match(str(link_id or "").strip()))


def _is_cellular_link_id(link_id):
    text = str(link_id or "").strip()
    if not text or not _CELLULAR_RE.search(text):
        return False
    if _WIRED_OVERRIDE_RE.search(text) and not _STRICT_CELLULAR_RE.search(text):
        return False
    return True
WORKER_POOL_MAX_SIZE = 2
CONTROL_PREFETCH_TTL_SECONDS = 30.0
_CONN_LOCKS_GUARD = threading.Lock()
_CONN_LOCKS_WEAK = weakref.WeakKeyDictionary()
_CONN_LOCKS_BY_ID = {}
_SESSION_CACHE_LOCK = threading.Lock()
_SESSION_BY_CONN_WEAK = weakref.WeakKeyDictionary()
_SESSION_BY_CONN_ID = {}
_EFFECTIVE_CONN_LOCK = threading.Lock()
_EFFECTIVE_CONN_BY_SESSION_WEAK = weakref.WeakKeyDictionary()
_EFFECTIVE_CONN_BY_SESSION_ID = {}
_OWNER_ST_CONN_LOCK = threading.Lock()
_OWNER_ST_CONN_BY_SESSION_WEAK = weakref.WeakKeyDictionary()
_OWNER_ST_CONN_BY_SESSION_ID = {}
_CONTROL_PREFETCH_LOCK = threading.Lock()
_CONTROL_PREFETCH_CACHE = {}
_WORKER_POOL_GUARD = threading.Lock()
_WORKER_POOL_CONNS = []
_WORKER_POOL_RESERVING = 0
_WORKER_POOL_QUEUE = queue.LifoQueue()


def _is_spcs_container_env():
    return bool(os.environ.get("SNOWFLAKE_HOST")) or Path("/snowflake/session/token").exists()


def _is_readonly_select_sql(sql):
    return str(sql or "").lstrip().upper().startswith(
        ("SELECT ", "SELECT\n", "SELECT\t", "WITH ", "WITH\n", "WITH\t")
    )


def _is_connection_lost_error(exc):
    sqlstate = str(getattr(exc, "sqlstate", "") or "").strip()
    if sqlstate in ("08001", "08003", "08006"):
        return True
    errno = getattr(exc, "errno", None)
    if errno in (250002, 390111, 390114):
        return True
    msg = str(exc).lower()
    return any(
        needle in msg
        for needle in (
            "connection is closed",
            "session no longer exists",
            "authentication token has expired",
        )
    )


def _mark_connection_force_closed(conn):
    if conn is None:
        return
    try:
        setattr(conn, "_pa_force_closed", True)
    except Exception:
        pass
    close_fn = getattr(conn, "close", None)
    if callable(close_fn):
        try:
            close_fn()
        except Exception:
            pass


def _set_effective_raw_connection(session, raw_conn):
    if session is None or raw_conn is None:
        return
    try:
        setattr(session, "_pa_effective_raw_conn", raw_conn)
    except Exception:
        pass
    with _EFFECTIVE_CONN_LOCK:
        try:
            _EFFECTIVE_CONN_BY_SESSION_WEAK[session] = raw_conn
        except TypeError:
            _EFFECTIVE_CONN_BY_SESSION_ID[id(session)] = raw_conn


def _get_effective_raw_connection(session):
    if session is None:
        return None
    override = getattr(session, "_pa_effective_raw_conn", None)
    if override is None:
        with _EFFECTIVE_CONN_LOCK:
            try:
                override = _EFFECTIVE_CONN_BY_SESSION_WEAK.get(session)
            except TypeError:
                override = _EFFECTIVE_CONN_BY_SESSION_ID.get(id(session))
    if override is not None:
        return override
    return getattr(session, "connection", None)


def _is_session_closed(session):
    raw_conn = _get_effective_raw_connection(session)
    if raw_conn is None:
        return False
    if bool(getattr(raw_conn, "_pa_force_closed", False)):
        return True
    is_closed = getattr(raw_conn, "is_closed", None)
    if callable(is_closed):
        try:
            return bool(is_closed())
        except Exception:
            return False
    return False


def _reset_st_connection(conn):
    reset_fn = getattr(conn, "reset", None)
    if callable(reset_fn):
        reset_fn()


def _attach_owner_st_conn(session, conn):
    if session is None or conn is None:
        return
    try:
        setattr(session, "_pa_owner_st_conn", conn)
    except Exception:
        pass
    with _OWNER_ST_CONN_LOCK:
        try:
            _OWNER_ST_CONN_BY_SESSION_WEAK[session] = conn
        except TypeError:
            _OWNER_ST_CONN_BY_SESSION_ID[id(session)] = conn


def _get_attached_owner_st_conn(session):
    if session is None:
        return None
    owner = getattr(session, "_pa_owner_st_conn", None) or getattr(session, "_st_connection", None)
    if owner is not None:
        return owner
    with _OWNER_ST_CONN_LOCK:
        try:
            return _OWNER_ST_CONN_BY_SESSION_WEAK.get(session)
        except TypeError:
            return _OWNER_ST_CONN_BY_SESSION_ID.get(id(session))


def _ensure_owner_st_conn(session):
    owner = _get_attached_owner_st_conn(session)
    if owner is not None:
        return owner
    st_mod = sys.modules.get("streamlit")
    conn_fn = getattr(st_mod, "connection", None) if st_mod is not None else None
    if callable(conn_fn):
        try:
            owner = conn_fn("snowflake")
        except Exception:
            owner = None
        if owner is not None:
            _attach_owner_st_conn(session, owner)
            return owner
    return None


def cached_session_for_connection(conn):
    with _SESSION_CACHE_LOCK:
        cached = None
        try:
            cached = _SESSION_BY_CONN_WEAK.get(conn)
            if cached is not None and not _is_session_closed(cached):
                _attach_owner_st_conn(cached, conn)
                return cached
        except TypeError:
            cached = _SESSION_BY_CONN_ID.get(id(conn))
            if cached is not None and not _is_session_closed(cached):
                _attach_owner_st_conn(cached, conn)
                return cached
        did_reset = False
        if cached is not None and _is_session_closed(cached):
            _reset_st_connection(conn)
            did_reset = True
        session_fn = getattr(conn, "session", None)
        if not callable(session_fn):
            return None
        try:
            session = session_fn()
        except Exception as exc:
            if not did_reset and _is_connection_lost_error(exc) and callable(getattr(conn, "reset", None)):
                _reset_st_connection(conn)
                did_reset = True
                session = session_fn()
            else:
                raise
        if session is not None and _is_session_closed(session):
            if not did_reset and callable(getattr(conn, "reset", None)):
                _reset_st_connection(conn)
                did_reset = True
                session = session_fn()
        if session is None or _is_session_closed(session):
            try:
                _SESSION_BY_CONN_WEAK.pop(conn, None)
            except TypeError:
                _SESSION_BY_CONN_ID.pop(id(conn), None)
            return None
        _attach_owner_st_conn(session, conn)
        try:
            _SESSION_BY_CONN_WEAK[conn] = session
        except TypeError:
            _SESSION_BY_CONN_ID[id(conn)] = session
        return session


def resolve_snowpark_session(st_module):
    in_spcs = _is_spcs_container_env()
    connection_fn = getattr(st_module, "connection", None)
    if callable(connection_fn):
        try:
            conn = connection_fn("snowflake")
        except (AttributeError, ImportError, KeyError, LookupError, RuntimeError, TypeError, ValueError):
            if in_spcs:
                raise
            conn = None
        if conn is not None:
            session = cached_session_for_connection(conn)
            if session is not None:
                return session
    if in_spcs:
        raise RuntimeError("st.connection('snowflake') did not return a Snowpark session in SPCS container runtime")
    return importlib.import_module("snowflake.snowpark.context").get_active_session()


def _store_prefetched_controls(conn, circuits=None, exclusions=None, ai_entities=None, ai_verdicts=None):
    now = time.monotonic()
    key = id(conn)
    entry = {"expires_at": now + CONTROL_PREFETCH_TTL_SECONDS}
    if circuits is not None and exclusions is not None:
        entry["circuits"] = (circuits, exclusions)
    if ai_entities is not None:
        entry["ai"] = (ai_entities, ai_verdicts if ai_verdicts is not None else {})
    with _CONTROL_PREFETCH_LOCK:
        if "circuits" in entry or "ai" in entry:
            _CONTROL_PREFETCH_CACHE[key] = entry
        else:
            _CONTROL_PREFETCH_CACHE.pop(key, None)


def pop_prefetched_controls(session, kind):
    conn = _raw_snowflake_connection(session)
    if conn is None:
        return None
    key = id(conn)
    now = time.monotonic()
    with _CONTROL_PREFETCH_LOCK:
        entry = _CONTROL_PREFETCH_CACHE.get(key)
        if not entry or entry.get("expires_at", 0) < now:
            _CONTROL_PREFETCH_CACHE.pop(key, None)
            return None
        val = entry.pop(kind, None)
        if "circuits" not in entry and "ai" not in entry:
            _CONTROL_PREFETCH_CACHE.pop(key, None)
        return val


def clear_prefetched_controls(session=None):
    with _CONTROL_PREFETCH_LOCK:
        if session is None:
            _CONTROL_PREFETCH_CACHE.clear()
            return
        conn = _raw_snowflake_connection(session)
        if conn is not None:
            _CONTROL_PREFETCH_CACHE.pop(id(conn), None)

QUERIES = {
    "latest_frame": f"""SELECT FRAME_ID, MAPPING_SNAPSHOT_ID, STATUS, CURRENT_SCORE_PERIOD, BASELINE_PERIOD,
        SOURCE_WINDOW_START_UTC, SOURCE_WINDOW_END_UTC, SOURCE_AS_OF_UTC, WAREHOUSE_INGESTED_AT_UTC,
        MAPPING_AS_OF_UTC, PUBLISHED_AT_UTC, PUBLICATION_STATUS, OUTPUT_ROW_COUNT, OUTPUT_ROW_HASH,
        SCORING_STATUS, SCORE_MODEL_VERSION,
        SCORE_PARAMETER_VERSION, SCORE_SCALE, STALE, MISSING_REASON, STALE_REASON, COVERAGE_STATUS,
        COVERAGE_SUMMARY, CALIBRATION, METHOD_CALIBRATION, SIGNALS, SOURCE_METADATA,
        BASELINE_SCORE_MODEL_VERSION, BASELINE_SCORE_PARAMETER_VERSION, BASELINE_SCORE_SCALE,
        BASELINE_SOURCE_WINDOW_START_UTC, BASELINE_SOURCE_WINDOW_END_UTC
        FROM {SRC}.QOE_DASHBOARD_LIVE_FRAME WHERE STATUS='PUBLISHED'
        ORDER BY SOURCE_AS_OF_UTC DESC, PUBLISHED_AT_UTC DESC, FRAME_ID DESC LIMIT 1""",
    "latest_mapping_snapshot": f"""SELECT MAPPING_SNAPSHOT_ID, MAPPING_AS_OF_UTC
        FROM {SRC}.QOE_DASHBOARD_LIVE_ENTITY
        QUALIFY ROW_NUMBER() OVER (ORDER BY MAPPING_AS_OF_UTC DESC, CREATED_AT_UTC DESC)=1""",
    "entities": f"""SELECT ENTITY_KIND, ENTITY_ID, CAMPUS_CODE, DISPLAY_NAME, PHYSICAL_MEMBERS,
        MEMBERSHIP_COMPLETE, METADATA_MEMBERSHIP_COMPLETE, HOME_MISSING, EXPECTED_MAPPED_MEMBERS,
        METADATA_UNSCORED_MEMBER_COUNT, MAPPING_STATUS, BASELINE_COMPATIBLE, SCORE_STATUS, MISSING_REASONS
        FROM {SRC}.QOE_DASHBOARD_LIVE_ENTITY WHERE MAPPING_SNAPSHOT_ID=?
        ORDER BY ENTITY_KIND, ENTITY_ID""",
    "mappings": f"""SELECT RECORD_KIND, SOURCE_CODE, PHYSICAL_SITE_CODE, ENTITY_KIND, ENTITY_ID,
        CAMPUS_CODE, DISPLAY_NAME, SITE_TYPE, PREVIOUS_SITE_CODES, CONTEXT_ONLY, SITE_STATUS, OPERATIONAL_STATUS,
        MAPPING_STATUS, MAPPING_AS_OF_UTC, SOURCE_UUID, SOURCE_DOMAIN,
        SOURCE_CATALOG_PRESENT, SOURCE_REPORTING_PRESENT
        FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING WHERE MAPPING_SNAPSHOT_ID=?
        ORDER BY RECORD_KIND, ENTITY_KIND, ENTITY_ID, PHYSICAL_SITE_CODE, SOURCE_CODE""",
    "scores": f"""WITH latest_frame AS (
            SELECT SOURCE_AS_OF_UTC AS MAX_TICK_END_UTC, PUBLISHED_AT_UTC AS MAX_PUBLISHED_AT_UTC,
                   SCORE_MODEL_VERSION, SCORE_PARAMETER_VERSION
            FROM {SRC}.QOE_DASHBOARD_LIVE_FRAME
            WHERE STATUS='PUBLISHED' AND (? IS NULL OR FRAME_ID = ?)
            ORDER BY SOURCE_AS_OF_UTC DESC, PUBLISHED_AT_UTC DESC, FRAME_ID DESC
            LIMIT 1
        ), recent_ticks AS (
            SELECT DISTINCT s.TICK_END_UTC
            FROM {SRC}.QOE_DASHBOARD_LIVE_SCORE s
            JOIN {SRC}.QOE_DASHBOARD_LIVE_FRAME f ON f.FRAME_ID=s.FRAME_ID
            CROSS JOIN latest_frame lf
            WHERE s.PERIOD='LIVE' AND f.STATUS='PUBLISHED'
              AND COALESCE(f.SCORE_SCALE, '0-10') = '0-10'
              AND s.TICK_END_UTC <= lf.MAX_TICK_END_UTC
              AND (lf.MAX_PUBLISHED_AT_UTC IS NULL OR f.PUBLISHED_AT_UTC <= lf.MAX_PUBLISHED_AT_UTC)
            ORDER BY s.TICK_END_UTC DESC
            LIMIT 288
        )
        SELECT s.ENTITY_KIND, s.ENTITY_ID, s.PERIOD, s.TICK_END_UTC,
            ROUND(s.CONNECTIVITY_SCORE, 2) AS CONNECTIVITY_SCORE,
            ROUND(s.NETWORK_QUALITY_SCORE, 2) AS NETWORK_QUALITY_SCORE,
            ROUND(s.WIRELESS_SCORE, 2) AS WIRELESS_SCORE,
            ROUND(s.QOE_SCORE, 2) AS QOE_SCORE,
            s.QOE_BAND,
            s.GOOD_MIN, s.POOR_BELOW, s.N_COMPONENTS, s.MEMBERSHIP_COMPLETE, s.HOME_MISSING,
            s.EXPECTED_MAPPED_MEMBERS, s.METADATA_UNSCORED_MEMBER_COUNT,
            IFF(s.TICK_END_UTC = lf.MAX_TICK_END_UTC, s.METRIC_COVERAGE, NULL) AS METRIC_COVERAGE,
            IFF(s.TICK_END_UTC = lf.MAX_TICK_END_UTC, s.COMPONENT_COVERAGE, NULL) AS COMPONENT_COVERAGE,
            s.SCORE_PARTIAL, s.SCORE_STATUS, s.CALIBRATION_STATUS,
            IFF(s.TICK_END_UTC = lf.MAX_TICK_END_UTC, s.MISSING_REASONS, NULL) AS MISSING_REASONS,
            s.CREATED_AT_UTC
        FROM {SRC}.QOE_DASHBOARD_LIVE_SCORE s
        JOIN {SRC}.QOE_DASHBOARD_LIVE_FRAME f ON f.FRAME_ID=s.FRAME_ID
        JOIN recent_ticks rt ON rt.TICK_END_UTC=s.TICK_END_UTC
        JOIN {SRC}.QOE_DASHBOARD_LIVE_ENTITY cur_e
          ON cur_e.MAPPING_SNAPSHOT_ID=? AND cur_e.ENTITY_ID=s.ENTITY_ID
        CROSS JOIN latest_frame lf
        WHERE s.PERIOD='LIVE' AND f.STATUS='PUBLISHED'
          AND COALESCE(f.SCORE_SCALE, '0-10') = '0-10'
          AND (lf.MAX_PUBLISHED_AT_UTC IS NULL OR f.PUBLISHED_AT_UTC <= lf.MAX_PUBLISHED_AT_UTC)
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY s.ENTITY_ID, s.TICK_END_UTC
            ORDER BY IFF(f.SCORE_MODEL_VERSION = lf.SCORE_MODEL_VERSION
                         AND f.SCORE_PARAMETER_VERSION IS NOT DISTINCT FROM lf.SCORE_PARAMETER_VERSION, 0, 1),
                     f.PUBLISHED_AT_UTC DESC, s.CREATED_AT_UTC DESC
        ) = 1
        ORDER BY s.TICK_END_UTC, s.ENTITY_ID""",
    "baseline_scores": f"""SELECT s.ENTITY_KIND, s.ENTITY_ID, s.PERIOD, s.TICK_END_UTC,
        s.CONNECTIVITY_SCORE, s.NETWORK_QUALITY_SCORE, s.WIRELESS_SCORE, s.QOE_SCORE, s.QOE_BAND,
        s.GOOD_MIN, s.POOR_BELOW, s.N_COMPONENTS, s.MEMBERSHIP_COMPLETE, s.HOME_MISSING,
        s.EXPECTED_MAPPED_MEMBERS, s.METADATA_UNSCORED_MEMBER_COUNT, s.METRIC_COVERAGE,
        s.COMPONENT_COVERAGE, s.SCORE_PARTIAL, s.CREATED_AT_UTC
        FROM {SRC}.QCALIB_V2_SCORES s JOIN {SRC}.QOE_DASHBOARD_LIVE_ENTITY e
          ON e.ENTITY_ID=s.ENTITY_ID AND e.MAPPING_SNAPSHOT_ID=? AND e.BASELINE_COMPATIBLE=TRUE
        WHERE s.PERIOD='BAU' ORDER BY s.TICK_END_UTC, s.ENTITY_ID""",
    "entity_signals": f"""SELECT ENTITY_ID, MODEL_FAMILY, SIGNAL_NAME, STATE_LABEL, ALERT_ACTIVE,
        ROUND(Z_SCORE, 2) AS Z_SCORE, ROUND(CUSUM_STAT, 2) AS CUSUM_STAT, TICK_END_UTC
        FROM {SRC}.QOE_LIVE_MODEL_SIGNAL_5M
        WHERE TICK_END_UTC = (SELECT MAX(TICK_END_UTC) FROM {SRC}.QOE_LIVE_MODEL_SIGNAL_5M)
          AND ALERT_ACTIVE = TRUE
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY ENTITY_ID, MODEL_FAMILY
            ORDER BY COALESCE(Z_SCORE, 0) DESC, COALESCE(CUSUM_STAT, 0) DESC
        ) = 1""",
    "ai_verdicts": f"""WITH mt AS (
            SELECT MAX(CREATED_AT_UTC) AS MT
            FROM {SRC}.QOE_AI_INVESTIGATION_VERDICT
            WHERE IS_SYNTHETIC = FALSE
        )
        SELECT v.ENTITY_ID, v.VERDICT_ID, v.TRIGGER_RULE, v.TICK_END_UTC, v.CREATED_AT_UTC,
               v.VERDICT_CLASS, v.IS_ACTIONABLE_INCIDENT, v.CONFIDENCE, v.PRIMARY_COMPONENT,
               v.ROOT_CAUSE_SUMMARY, v.RECOMMENDED_ACTION,
               v.CORROBORATING_EVIDENCE, v.CONTRADICTING_EVIDENCE,
               v.LINKED_TICKETS, v.OBSERVE_OPAL_CHECKED, v.MC_SECTIONS
        FROM {SRC}.QOE_AI_INVESTIGATION_VERDICT v
        CROSS JOIN mt
        WHERE v.IS_SYNTHETIC = FALSE
          AND v.CREATED_AT_UTC >= DATEADD('hour', -24, mt.MT)
        QUALIFY ROW_NUMBER() OVER (
                PARTITION BY v.ENTITY_ID
                ORDER BY COALESCE(v.TICK_END_UTC, v.CREATED_AT_UTC) DESC, v.CREATED_AT_UTC DESC, v.VERDICT_ID DESC
            ) <= 5
           OR (
               COALESCE(v.MC_SECTIONS:focus_circuit_id::VARCHAR, '') = ''
               AND ROW_NUMBER() OVER (
                   PARTITION BY v.ENTITY_ID, IFF(COALESCE(v.MC_SECTIONS:focus_circuit_id::VARCHAR, '') = '', 0, 1)
                   ORDER BY COALESCE(v.TICK_END_UTC, v.CREATED_AT_UTC) DESC, v.CREATED_AT_UTC DESC, v.VERDICT_ID DESC
               ) = 1
           )
        ORDER BY v.ENTITY_ID, v.CREATED_AT_UTC DESC""",
    "observe_sre_events": f"""SELECT e.EVENT_KEY, e.CHAT_ID, e.EVENT_TIME_UTC, e.ENTITY_ID, e.SITE_CODE,
               e.EDGE_NAME, e.ALARM_ID, e.MONITOR_ID, e.MONITOR_NAME, e.SEVERITY,
               e.ACTOR_KIND, e.OPERATION, e.MODEL_ID, e.TOTAL_TOKENS, e.TOTAL_CREDITS,
               e.OBSERVE_ALERT_URL, e.OBSERVE_CHAT_URL, e.LOADED_AT_UTC
        FROM {SRC}.QOE_OBSERVE_AI_SRE_EVENT e
        WHERE e.EVENT_TIME_UTC >= DATEADD('hour', -24, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
          AND (
              e.ENTITY_ID IS NOT NULL
              OR (e.ACTOR_KIND = 'OBSERVE_AI_MONITOR_ALARM' AND e.SITE_CODE = 'FLEET')
          )
          AND e.ACTOR_KIND = 'OBSERVE_AI_MONITOR_ALARM'
        ORDER BY IFF(e.ACTOR_KIND = 'OBSERVE_AI_MONITOR_ALARM' AND e.SITE_CODE = 'FLEET', 0, 1) ASC,
                 e.EVENT_TIME_UTC DESC, e.LOADED_AT_UTC DESC
        LIMIT 50""",
    "site_edges": f"""WITH cap_ts AS (
            SELECT COALESCE(
                TRY_TO_TIMESTAMP_NTZ(?),
                (SELECT MAX(SOURCE_AS_OF_UTC) FROM {SRC}.QOE_DASHBOARD_LIVE_FRAME),
                (SELECT MAX(TICK_END_UTC) FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M
                 WHERE REPLAY_MODE='as_of_event')
            ) AS MT
        ), latest_hb AS (
            SELECT h.EDGE_ID, h.TICK_END_UTC, h.N_SUCCESS_POLLS, h.AGE_S, h.LATEST_POLL_OUTCOME
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M h
            CROSS JOIN cap_ts
            WHERE h.REPLAY_MODE = 'as_of_event'
              AND h.TICK_END_UTC <= cap_ts.MT
              AND h.TICK_END_UTC >= DATEADD('hour', -2, cap_ts.MT)
            QUALIFY ROW_NUMBER() OVER (PARTITION BY h.EDGE_ID ORDER BY h.TICK_END_UTC DESC) = 1
        )
        SELECT m.ENTITY_ID, m.PHYSICAL_SITE_CODE, m.SOURCE_UUID AS EDGE_ID,
               d.EDGE_NAME, d.EDGE_STATE,
               h.TICK_END_UTC, h.N_SUCCESS_POLLS, h.AGE_S, h.LATEST_POLL_OUTCOME
        FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING m
        LEFT JOIN {SRC}.QOE_DIM_SDWAN_EDGE_CURRENT d ON d.LOGICAL_ID = m.SOURCE_UUID
        LEFT JOIN latest_hb h ON h.EDGE_ID = m.SOURCE_UUID
        WHERE m.MAPPING_SNAPSHOT_ID = ? AND m.RECORD_KIND = 'SOURCE'
          AND m.SOURCE_DOMAIN = 'sdwan' AND m.MAPPING_STATUS = 'MAPPED'
        ORDER BY m.ENTITY_ID, d.EDGE_NAME, m.SOURCE_UUID""",
    "site_links": f"""WITH max_t AS (
            SELECT COALESCE(
                TRY_TO_TIMESTAMP_NTZ(?),
                (SELECT MAX(SOURCE_AS_OF_UTC) FROM {SRC}.QOE_DASHBOARD_LIVE_FRAME WHERE STATUS='PUBLISHED'),
                (SELECT MAX(TICK_END_UTC) FROM {SRC}.QOE_LIVE_FEAT_SDWAN_LINK_5M WHERE REPLAY_MODE='as_of_event')
            ) AS MT
        ), recent_24h AS (
            SELECT l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' ') AS LINK_ID,
                   COUNT(DISTINCT l.TICK_END_UTC) AS TICKS_24H,
                   COUNT(DISTINCT IFF(COALESCE(l.LINK_UP, l.N_LINK_SUCCESS_POLLS > 0), l.TICK_END_UTC, NULL)) AS UP_24H,
                   COUNT(DISTINCT IFF(
                       COALESCE(l.N_LINK_SUCCESS_POLLS, 0) > 0
                       AND LOWER(TRIM(COALESCE(l.LINK_STATE, ''))) NOT IN ('', 'initial', 'standby'),
                       l.TICK_END_UTC, NULL
                   )) AS NON_INIT_24H,
                   ROUND(AVG(IFF(l.LATENCY_P95_MS > 0, l.LATENCY_P95_MS, NULL)), 2) AS AVG_LAT_24H,
                   MAX(l.TICK_END_UTC) AS LAST_SEEN_UTC,
                   DATEDIFF('minute', MAX(l.TICK_END_UTC), max_t.MT) AS MINS_STALE,
                   MAX_BY(l.LINK_STATE, l.TICK_END_UTC) AS LAST_STATE_24H
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_LINK_5M l CROSS JOIN max_t
            WHERE l.REPLAY_MODE = 'as_of_event'
              AND l.TICK_END_UTC > DATEADD('hour', -24, max_t.MT)
              AND l.TICK_END_UTC <= max_t.MT
            GROUP BY 1, 2, max_t.MT
        ), latest_eq AS (
            SELECT q.EDGE_ID, q.TICK_END_UTC,
                   ROUND(AVG(IFF(q.AVG_JITTER_MS >= 0, q.AVG_JITTER_MS, NULL)), 2) AS EDGE_JIT_MS
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_QUALITY_5M q CROSS JOIN max_t
            WHERE q.REPLAY_MODE = 'as_of_event'
              AND q.TICK_END_UTC >= DATEADD('hour', -2, max_t.MT)
              AND q.TICK_END_UTC <= max_t.MT
            GROUP BY q.EDGE_ID, q.TICK_END_UTC
        ), latest_lk AS (
            SELECT l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' ') AS LINK_ID, l.TICK_END_UTC,
                   l.LINK_UP,
                   l.LINK_STATE,
                   ROUND(l.LATENCY_P95_MS, 2) AS LAT_P95,
                   ROUND(
                       IFF(
                           COALESCE(l.JITTER_P95_MS, 0) > 0,
                           l.JITTER_P95_MS,
                           IFF(l.LINK_STATE = 'stable' AND eq.EDGE_JIT_MS IS NOT NULL, eq.EDGE_JIT_MS, l.JITTER_P95_MS)
                       ),
                       2
                   ) AS JIT_P95,
                   ROUND(l.LOSS_PKTS_P95, 2) AS LOSS_P95,
                   ROUND(l.LOSS_P95_PCT, 4) AS LOSS_PCT,
                   ROUND(l.MAX_UTIL_PCT, 1) AS MAX_UTIL_PCT
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_LINK_5M l CROSS JOIN max_t
            LEFT JOIN latest_eq eq ON eq.EDGE_ID = l.EDGE_ID AND eq.TICK_END_UTC = l.TICK_END_UTC
            WHERE l.REPLAY_MODE = 'as_of_event'
              AND l.TICK_END_UTC >= DATEADD('hour', -2, max_t.MT)
              AND l.TICK_END_UTC <= max_t.MT
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' ')
                ORDER BY l.TICK_END_UTC DESC, IFF(l.LINK_STATE = 'stable', 0, 1)
            ) = 1
        ), latest_velo AS (
            SELECT EDGE_ID, REGEXP_REPLACE(TRIM(LINK_ID), '\\\\s+', ' ') AS LINK_ID,
                   ROUND(VELO_SCORE, 2) AS VELO_SCORE,
                   ROUND(VOICE_SCORE, 2) AS VOICE_SCORE,
                   ROUND(VIDEO_SCORE, 2) AS VIDEO_SCORE,
                   ROUND(TX_SCORE, 2) AS TX_SCORE
            FROM {SRC}.QOE_LIVE_VELO_LINK_SCORE_5M CROSS JOIN max_t
            WHERE BUCKET_END_UTC <= max_t.MT
              AND BUCKET_END_UTC >= DATEADD('hour', -2, max_t.MT)
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY EDGE_ID, REGEXP_REPLACE(TRIM(LINK_ID), '\\\\s+', ' ')
                ORDER BY BUCKET_END_UTC DESC
            ) = 1
        ), circuit_inv_prod AS (
            SELECT DISTINCT UPPER(TRIM(SITE_CODE)) AS SITE_CODE_NORM, UPPER(TRIM(CIRCUIT_KEY)) AS CIRCUIT_KEY_NORM
            FROM (
                SELECT SITE_CODE, CARRIER_CIRCUIT_ID AS CIRCUIT_KEY, STATUS FROM {SRC}.NETOPS_CIRCUIT_INVENTORY
                UNION ALL
                SELECT SITE_CODE, VENDOR_CIRCUIT_ID AS CIRCUIT_KEY, STATUS FROM {SRC}.NETOPS_CIRCUIT_INVENTORY
                UNION ALL
                SELECT SITE_CODE, LEC_CIRCUIT_ID AS CIRCUIT_KEY, STATUS FROM {SRC}.NETOPS_CIRCUIT_INVENTORY
                UNION ALL
                SELECT SITE_CODE, NID_CIRCUIT_ID AS CIRCUIT_KEY, STATUS FROM {SRC}.NETOPS_CIRCUIT_INVENTORY
            )
            WHERE TRIM(COALESCE(SITE_CODE, '')) <> ''
              AND TRIM(COALESCE(CIRCUIT_KEY, '')) <> ''
              AND UPPER(TRIM(COALESCE(STATUS, ''))) = 'IN PRODUCTION'
        )
        SELECT m.ENTITY_ID, m.PHYSICAL_SITE_CODE, r.EDGE_ID, r.LINK_ID,
               lk.LINK_UP,
               lk.LINK_STATE,
               lk.LAT_P95, lk.JIT_P95, lk.LOSS_P95, lk.LOSS_PCT, lk.MAX_UTIL_PCT,
               r.UP_24H, r.TICKS_24H, r.NON_INIT_24H, r.AVG_LAT_24H, r.MINS_STALE, r.LAST_STATE_24H, lk.TICK_END_UTC,
               vl.VELO_SCORE, vl.VOICE_SCORE, vl.VIDEO_SCORE, vl.TX_SCORE,
               CASE WHEN d.VCO_LINK_NAMES IS NULL OR ARRAY_SIZE(d.VCO_LINK_NAMES) = 0 THEN TRUE
                    ELSE ARRAY_CONTAINS(r.LINK_ID::VARIANT, d.VCO_LINK_NAMES) END AS IN_VCO,
               (nmt.CIRCUIT_KEY_NORM IS NOT NULL) AS IN_PROD_ECMS,
               COALESCE(ex.ACTIVE, FALSE) AS IS_EXCLUDED,
               ex.REASON AS EXCLUDE_REASON
        FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING m
        JOIN recent_24h r ON r.EDGE_ID = m.SOURCE_UUID
        LEFT JOIN {SRC}.QOE_DIM_SDWAN_EDGE_CURRENT d ON d.LOGICAL_ID = r.EDGE_ID
        LEFT JOIN latest_lk lk ON lk.EDGE_ID = r.EDGE_ID AND lk.LINK_ID = r.LINK_ID
        LEFT JOIN latest_velo vl ON vl.EDGE_ID = r.EDGE_ID AND vl.LINK_ID = r.LINK_ID
        LEFT JOIN circuit_inv_prod nmt
          ON nmt.SITE_CODE_NORM = UPPER(TRIM(m.PHYSICAL_SITE_CODE))
         AND TRIM(COALESCE(SPLIT_PART(r.LINK_ID, '|', 4), '')) <> ''
         AND nmt.CIRCUIT_KEY_NORM = UPPER(TRIM(SPLIT_PART(r.LINK_ID, '|', 4)))
        LEFT JOIN {SRC}.QOE_CIRCUIT_EXCLUSION ex
          ON ex.EDGE_ID = r.EDGE_ID AND ex.LINK_ID_NORM = r.LINK_ID AND ex.ACTIVE = TRUE
        WHERE m.MAPPING_SNAPSHOT_ID = ? AND m.RECORD_KIND = 'SOURCE'
          AND m.SOURCE_DOMAIN = 'sdwan' AND m.MAPPING_STATUS = 'MAPPED'
        ORDER BY m.ENTITY_ID, r.EDGE_ID, r.LINK_ID""",
    "site_hubs": f"""WITH max_h AS (
            SELECT MAX(BUCKET_END_UTC) AS MT FROM {SRC}.QOE_LIVE_VELO_HUB_SCORE_5M
        ), latest_h AS (
            SELECT h.EDGE_ID, h.PEER_NAME, h.IS_HUB_CLUSTER,
                   ROUND(h.VELO_SCORE, 2) AS VELO_SCORE,
                   ROUND(h.VOICE_SCORE, 2) AS VOICE_SCORE,
                   ROUND(h.VIDEO_SCORE, 2) AS VIDEO_SCORE,
                   ROUND(h.TX_SCORE, 2) AS TX_SCORE,
                   h.BUCKET_END_UTC
            FROM {SRC}.QOE_LIVE_VELO_HUB_SCORE_5M h CROSS JOIN max_h
            WHERE h.BUCKET_END_UTC >= DATEADD('minute', -20, max_h.MT)
            QUALIFY ROW_NUMBER() OVER (PARTITION BY h.EDGE_ID, h.PEER_NAME ORDER BY h.BUCKET_END_UTC DESC) = 1
        )
        SELECT m.ENTITY_ID, h.EDGE_ID, h.PEER_NAME, h.IS_HUB_CLUSTER,
               h.VELO_SCORE, h.VOICE_SCORE, h.VIDEO_SCORE, h.TX_SCORE, h.BUCKET_END_UTC
        FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING m
        JOIN latest_h h ON h.EDGE_ID = m.SOURCE_UUID
        WHERE m.MAPPING_SNAPSHOT_ID = ? AND m.RECORD_KIND = 'SOURCE'
          AND m.SOURCE_DOMAIN = 'sdwan' AND m.MAPPING_STATUS = 'MAPPED'
          AND h.IS_HUB_CLUSTER = TRUE
        ORDER BY m.ENTITY_ID, h.EDGE_ID, h.VELO_SCORE ASC NULLS LAST, h.PEER_NAME""",
    "hub_clusters": f"""WITH max_h AS (
            SELECT MAX(BUCKET_END_UTC) AS MT FROM {SRC}.QOE_LIVE_VELO_HUB_SCORE_5M
        ), latest_h AS (
            SELECT EDGE_ID, PEER_NAME, VELO_SCORE, VOICE_SCORE, VIDEO_SCORE, TX_SCORE, BUCKET_END_UTC
            FROM {SRC}.QOE_LIVE_VELO_HUB_SCORE_5M, max_h
            WHERE IS_HUB_CLUSTER = TRUE AND BUCKET_END_UTC >= DATEADD('minute', -15, max_h.MT)
            QUALIFY ROW_NUMBER() OVER (PARTITION BY EDGE_ID, PEER_NAME ORDER BY BUCKET_END_UTC DESC) = 1
        ), mapped AS (
            SELECT SOURCE_UUID AS EDGE_ID, ENTITY_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'sdwan' AND MAPPING_STATUS = 'MAPPED'
        )
        SELECT h.PEER_NAME,
               COUNT(DISTINCT h.EDGE_ID) AS CONNECTED_EDGES,
               ROUND(AVG(h.VELO_SCORE), 2) AS VELO_SCORE,
               ROUND(AVG(h.VOICE_SCORE), 2) AS VOICE_SCORE,
               ROUND(AVG(h.VIDEO_SCORE), 2) AS VIDEO_SCORE,
               ROUND(AVG(h.TX_SCORE), 2) AS TX_SCORE,
               ROUND(AVG(sc.QOE_SCORE), 2) AS AVG_QCALIB_V2_QOE,
               ROUND(AVG(sc.NETWORK_QUALITY_SCORE), 2) AS AVG_QCALIB_V2_NQ,
               ROUND(AVG(h.VELO_SCORE) - AVG(sc.QOE_SCORE), 2) AS DELTA_VELO_VS_QOE,
               MAX(h.BUCKET_END_UTC) AS AS_OF_UTC
        FROM latest_h h
        LEFT JOIN mapped m ON m.EDGE_ID = h.EDGE_ID
        LEFT JOIN {SRC}.QOE_DASHBOARD_LIVE_SCORE sc ON sc.FRAME_ID = ? AND sc.ENTITY_ID = m.ENTITY_ID
        GROUP BY h.PEER_NAME
        HAVING COUNT(DISTINCT h.EDGE_ID) >= 10
        ORDER BY CONNECTED_EDGES DESC, VELO_SCORE ASC""",
    "site_paths": f"""WITH max_t AS (
            SELECT COALESCE(
                TRY_TO_TIMESTAMP_NTZ(?),
                (SELECT MAX(SOURCE_AS_OF_UTC) FROM {SRC}.QOE_DASHBOARD_LIVE_FRAME),
                (SELECT MAX(TICK_END_UTC) FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_QUALITY_5M
                 WHERE REPLAY_MODE='as_of_event')
            ) AS MT
        ), latest_p AS (
            SELECT q.EDGE_ID, q.DIRECTION, q.TICK_END_UTC,
                   ROUND(q.AVG_LATENCY_MS, 2) AS LAT,
                   ROUND(q.AVG_JITTER_MS, 2) AS JIT,
                   ROUND(q.LOST_PKTS_SUM, 1) AS LOSS,
                   q.LOST_PKTS_SUM AS LOST_PKTS_SUM,
                   q.TOTAL_PKTS_SUM AS TOTAL_PKTS_SUM,
                   ROUND(q.LOSS_PCT, 6) AS LOSS_PCT,
                   q.N_LATENCY_SAMPLES AS SAMPLES
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_QUALITY_5M q CROSS JOIN max_t
            WHERE q.REPLAY_MODE = 'as_of_event' AND q.TICK_END_UTC = max_t.MT
        )
        SELECT m.ENTITY_ID, p.EDGE_ID, p.DIRECTION, p.LAT, p.JIT, p.LOSS,
               p.LOST_PKTS_SUM, p.TOTAL_PKTS_SUM, p.LOSS_PCT, p.SAMPLES, p.TICK_END_UTC
        FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING m
        JOIN latest_p p ON p.EDGE_ID = m.SOURCE_UUID
        WHERE m.MAPPING_SNAPSHOT_ID = ? AND m.RECORD_KIND = 'SOURCE'
          AND m.SOURCE_DOMAIN = 'sdwan' AND m.MAPPING_STATUS = 'MAPPED'
        ORDER BY m.ENTITY_ID, p.EDGE_ID, p.DIRECTION""",
    "site_wireless": f"""SELECT ENTITY_ID, PHYSICAL_SITE_CODE, SOURCE_UUID AS SITE_ID, SOURCE_CODE,
        AP_DEVICE_COUNT, AP_DEVICE_GOOD_HEALTH_COUNT,
        WIRELESS_CLIENT_COUNT, ROUND(WIRELESS_CLIENT_HEALTH_PCT, 1) AS WIRELESS_CLIENT_HEALTH_PCT
        FROM {SRC}.QOE_DASHBOARD_LIVE_WIRELESS_CURRENT
        WHERE FRAME_ID = ?
        ORDER BY ENTITY_ID, SOURCE_CODE""",
    "mc_latest_gen": f"""SELECT GENERATION_ID, SOURCE_AS_OF_UTC, PUBLISHED_AT_UTC,
               (PUBLISHED_AT_UTC >= DATEADD('minute', -12, CURRENT_TIMESTAMP())) AS IS_FRESH
        FROM {SRC}.NETOPS_SNAP_GENERATIONS
        WHERE STATUS = 'PUBLISHED'
        ORDER BY PUBLISHED_AT_UTC DESC NULLS LAST
        LIMIT 1""",
    "mc_snap_ticks": f"""SELECT t.ENTITY_ID,
               t.TICK_END_UTC,
               t.WAN_CONNECTIVITY_SCORE,
               t.WAN_LINK_QUALITY_SCORE
        FROM {SRC}.NETOPS_SNAP_SITE_TICK_5M t
        WHERE t.SNAP_GEN_ID = ?""",
    "mc_ops_context": f"""WITH rollup AS (
            SELECT ENTITY_ID, UPPER(TRIM(SITE_CODE)) AS SITE_CODE, TIER, OVERALL_STATUS, LINK_PROFILE,
                   WAN_CONNECTIVITY_SCORE, WAN_LINK_QUALITY_SCORE
            FROM {SRC}.NETOPS_SNAP_SITE_ROLLUP_CURRENT
            WHERE SNAP_GEN_ID = ?
        ),
        members AS (
            SELECT ENTITY_ID, UPPER(TRIM(PHYSICAL_SITE_CODE)) AS SITE_CODE
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ?
              AND RECORD_KIND = 'PHYSICAL'
              AND PHYSICAL_SITE_CODE IS NOT NULL
              AND COALESCE(CONTEXT_ONLY, FALSE) = FALSE
            GROUP BY 1, 2
        ),
        entity_sites AS (
            SELECT r.ENTITY_ID, COALESCE(m.SITE_CODE, r.SITE_CODE) AS SITE_CODE,
                   r.TIER, r.OVERALL_STATUS, r.LINK_PROFILE,
                   r.WAN_CONNECTIVITY_SCORE, r.WAN_LINK_QUALITY_SCORE
            FROM rollup r
            LEFT JOIN members m ON m.ENTITY_ID = r.ENTITY_ID
        ),
        ado AS (
            SELECT UPPER(TRIM(PARSED_SITE_CODE)) AS SITE_CODE,
                   BOOLOR_AGG(CATEGORY = 'DECOMMISSION') AS IS_DECOM,
                   BOOLOR_AGG(CATEGORY IN ('TEST_AND_TURN_UP', 'PROVISIONING')) AS IS_TURNUP,
                   BOOLOR_AGG(CATEGORY = 'OUTAGE_TICKET') AS HAS_ADO_OUTAGE
            FROM {SRC}.V_NETOPS_ADO_WORKITEMS_LIVE
            WHERE IS_OPEN = TRUE AND PARSED_SITE_CODE IS NOT NULL
            GROUP BY 1
        ),
        chg AS (
            SELECT UPPER(TRIM(SITE_CODE)) AS SITE_CODE, TRUE AS IN_MAINT
            FROM {SRC}.V_NETOPS_SERVICENOW_CHANGES_WINDOW
            WHERE WINDOW_STATE = 'ACTIVE_NOW' AND SITE_CODE IS NOT NULL
            GROUP BY 1
        ),
        inc AS (
            SELECT UPPER(TRIM(SPLIT_PART(CMDB_CI_NAME, '-', 1))) AS SITE_CODE, TRUE AS HAS_INC
            FROM {SRC}.V_NETOPS_SERVICENOW_INCIDENTS_14D
            WHERE IS_ACTIVE = TRUE AND CMDB_CI_NAME IS NOT NULL
            GROUP BY 1
        ),
        cts AS (
            SELECT UPPER(TRIM(SITE_CODE)) AS SITE_CODE,
                   MAX(CASE WHEN COALESCE(TRIM(CIRCUIT_REF), '') = '' THEN REASON END) AS SITE_DISMISSED_REASON,
                   BOOLOR_AGG(COALESCE(TRIM(CIRCUIT_REF), '') = '') AS SITE_DISMISSED,
                   COUNT_IF(COALESCE(TRIM(CIRCUIT_REF), '') <> '') AS CIRCUIT_DISMISSED_COUNT
            FROM {SRC}.V_NETOPS_CTS_DISMISSALS
            WHERE IS_ACTIVE = TRUE AND SITE_CODE IS NOT NULL
            GROUP BY 1
        )
        SELECT es.ENTITY_ID,
               MIN(es.SITE_CODE) AS SITE_CODE,
               MAX(es.TIER) AS TIER,
               MAX(es.OVERALL_STATUS) AS MC_OVERALL_STATUS,
               MAX(es.LINK_PROFILE) AS MC_LINK_PROFILE,
               MAX(es.WAN_CONNECTIVITY_SCORE) AS MC_ROLLUP_CONN,
               MAX(es.WAN_LINK_QUALITY_SCORE) AS MC_ROLLUP_NQ,
               BOOLOR_AGG(COALESCE(a.IS_DECOM, FALSE)) AS IS_DECOM,
               BOOLOR_AGG(COALESCE(a.IS_TURNUP, FALSE)) AS IS_TURNUP,
               BOOLOR_AGG(COALESCE(c.IN_MAINT, FALSE)) AS IN_MAINT,
               BOOLOR_AGG(COALESCE(i.HAS_INC, FALSE) OR COALESCE(a.HAS_ADO_OUTAGE, FALSE)) AS HAS_TICKET,
               MAX(v.SITE_DISMISSED_REASON) AS SITE_DISMISSED_REASON,
               IFF(
                   COUNT(DISTINCT es.SITE_CODE) > 0
                   AND COUNT(DISTINCT IFF(COALESCE(v.SITE_DISMISSED, FALSE), es.SITE_CODE, NULL))
                       = COUNT(DISTINCT es.SITE_CODE),
                   TRUE,
                   FALSE
               ) AS SITE_DISMISSED,
               SUM(COALESCE(v.CIRCUIT_DISMISSED_COUNT, 0))
                   + IFF(
                       COUNT(DISTINCT IFF(COALESCE(v.SITE_DISMISSED, FALSE), es.SITE_CODE, NULL))
                           < COUNT(DISTINCT es.SITE_CODE),
                       COUNT(DISTINCT IFF(COALESCE(v.SITE_DISMISSED, FALSE), es.SITE_CODE, NULL)),
                       0
                   ) AS CIRCUIT_DISMISSED_COUNT
        FROM entity_sites es
        LEFT JOIN ado a ON a.SITE_CODE = es.SITE_CODE
        LEFT JOIN chg c ON c.SITE_CODE = es.SITE_CODE
        LEFT JOIN inc i ON i.SITE_CODE = es.SITE_CODE
        LEFT JOIN cts v ON v.SITE_CODE = es.SITE_CODE
        GROUP BY es.ENTITY_ID""",
    "scrape_health": f"""WITH max_t AS (
            SELECT MAX(TICK_END_UTC) AS MT
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M WHERE REPLAY_MODE='as_of_event'
        ), per_edge AS (
            SELECT m.ENTITY_ID, h.EDGE_ID,
                   MAX(UPPER(COALESCE(d.EDGE_STATE, ''))) AS EDGE_STATE,
                   COUNT(*) AS TICKS_60M,
                   COUNT_IF(h.N_SUCCESS_POLLS = 0) AS NULL_60M,
                   COUNT_IF(h.TICK_END_UTC > DATEADD('minute', -30, max_t.MT)) AS TICKS_30M,
                   COUNT_IF(h.TICK_END_UTC > DATEADD('minute', -30, max_t.MT) AND h.N_SUCCESS_POLLS = 0) AS NULL_30M
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M h
            CROSS JOIN max_t
            JOIN {SRC}.QOE_DASHBOARD_LIVE_MAPPING m
              ON m.MAPPING_SNAPSHOT_ID = ? AND m.RECORD_KIND = 'SOURCE'
             AND m.SOURCE_DOMAIN = 'sdwan' AND m.MAPPING_STATUS = 'MAPPED'
             AND m.SOURCE_UUID = h.EDGE_ID
            LEFT JOIN {SRC}.QOE_DIM_SDWAN_EDGE_CURRENT d ON d.LOGICAL_ID = h.EDGE_ID
            WHERE h.REPLAY_MODE = 'as_of_event' AND h.TICK_END_UTC > DATEADD('minute', -60, max_t.MT)
            GROUP BY m.ENTITY_ID, h.EDGE_ID
        )
        SELECT ENTITY_ID,
               SUM(NULL_60M) AS NULL_60M,
               SUM(TICKS_60M) AS TICKS_60M,
               SUM(NULL_30M) AS NULL_30M,
               SUM(TICKS_30M) AS TICKS_30M,
               ROUND(100.0 * DIV0(SUM(NULL_60M), NULLIF(SUM(TICKS_60M), 0)), 1) AS NULL_PCT_60M,
               BOOLOR_AGG(
                   EDGE_STATE <> 'OFFLINE'
                   AND ((NULL_60M >= 6 AND DIV0(NULL_60M, NULLIF(TICKS_60M, 0)) >= 0.50)
                     OR (NULL_30M >= 4 AND DIV0(NULL_30M, NULLIF(TICKS_30M, 0)) > 0.50))
               ) AS PERSISTENT_NULL
        FROM per_edge
        GROUP BY ENTITY_ID
        HAVING SUM(NULL_60M) > 0""",
    "hist_hb": f"""WITH mapped AS (
            SELECT DISTINCT SOURCE_UUID AS EDGE_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'sdwan' AND MAPPING_STATUS = 'MAPPED'
        ), rows_5m AS (
            SELECT h.EDGE_ID,
                   DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), h.TICK_END_UTC) AS M_OFF,
                   CASE UPPER(COALESCE(h.LATEST_POLL_OUTCOME, ''))
                        WHEN 'SUCCESS' THEN 'S'
                        WHEN 'MIXED' THEN 'M'
                        WHEN 'FAILED_WITH_PLACEHOLDER' THEN 'F'
                        ELSE 'N'
                   END AS HB_CH,
                   CASE WHEN h.N_SUCCESS_POLLS IS NULL THEN '.'
                        WHEN h.N_SUCCESS_POLLS >= 10 THEN '+'
                        ELSE TO_VARCHAR(GREATEST(0, h.N_SUCCESS_POLLS))
                   END AS P_CH,
                   ROUND(h.AGE_S) AS AGE_S
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M h
            JOIN mapped m ON m.EDGE_ID = h.EDGE_ID
            WHERE h.REPLAY_MODE = 'as_of_event'
              AND h.TICK_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND h.TICK_END_UTC <= TO_TIMESTAMP_NTZ(?)
            QUALIFY ROW_NUMBER() OVER (PARTITION BY h.EDGE_ID, h.TICK_END_UTC ORDER BY h.TICK_END_UTC DESC) = 1
        )
        SELECT EDGE_ID,
               LISTAGG(M_OFF || ':' || HB_CH || P_CH || ':' || COALESCE(TO_VARCHAR(AGE_S), ''), ',')
                   WITHIN GROUP (ORDER BY M_OFF) AS PACKED
        FROM rows_5m
        GROUP BY EDGE_ID""",
    "hist_links_st": f"""WITH mapped AS (
            SELECT DISTINCT SOURCE_UUID AS EDGE_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'sdwan' AND MAPPING_STATUS = 'MAPPED'
        ), rows_5m AS (
            SELECT l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' ') AS LINK_ID,
                   DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), l.TICK_END_UTC) AS M_OFF,
                   CASE
                       WHEN LOWER(COALESCE(l.LINK_STATE, '')) = 'standby' THEN 'b'
                       WHEN LOWER(COALESCE(l.LINK_STATE, '')) = 'initial' THEN 'i'
                       WHEN l.LINK_UP = FALSE THEN 'd'
                       WHEN l.LINK_UP IS NULL THEN 'n'
                       WHEN LOWER(COALESCE(l.LINK_STATE, '')) IN ('unstable', 'quiet') THEN 'q'
                       ELSE 's'
                   END AS ST_CH
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_LINK_5M l
            JOIN mapped m ON m.EDGE_ID = l.EDGE_ID
            WHERE l.REPLAY_MODE = 'as_of_event'
              AND l.TICK_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND l.TICK_END_UTC <= TO_TIMESTAMP_NTZ(?)
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' '), l.TICK_END_UTC
                ORDER BY IFF(l.LINK_STATE = 'stable', 0, 1)
            ) = 1
        )
        SELECT EDGE_ID, LINK_ID,
               LISTAGG(M_OFF || ':' || ST_CH, ',') WITHIN GROUP (ORDER BY M_OFF) AS PACKED
        FROM rows_5m
        GROUP BY EDGE_ID, LINK_ID""",
    "hist_links_15m": f"""WITH mapped AS (
            SELECT DISTINCT SOURCE_UUID AS EDGE_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'sdwan' AND MAPPING_STATUS = 'MAPPED'
        ), lk_15 AS (
            SELECT l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' ') AS LINK_ID,
                   FLOOR(DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), l.TICK_END_UTC) / 15) AS B_IDX,
                   ROUND(MAX(IFF(l.LATENCY_P95_MS > 0, l.LATENCY_P95_MS, NULL)), 1) AS LAT,
                   ROUND(MAX(IFF(l.JITTER_P95_MS > 0, l.JITTER_P95_MS, NULL)), 1) AS JIT,
                   ROUND(MAX(l.LOSS_PKTS_P95), 1) AS LOSS
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_LINK_5M l
            JOIN mapped m ON m.EDGE_ID = l.EDGE_ID
            WHERE l.REPLAY_MODE = 'as_of_event'
              AND l.TICK_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND l.TICK_END_UTC <= TO_TIMESTAMP_NTZ(?)
            GROUP BY 1, 2, 3
        ), vl_15 AS (
            SELECT v.EDGE_ID, REGEXP_REPLACE(TRIM(v.LINK_ID), '\\\\s+', ' ') AS LINK_ID,
                   FLOOR(DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), v.BUCKET_END_UTC) / 15) AS B_IDX,
                   ROUND(MIN(v.VELO_SCORE), 1) AS VELO
            FROM {SRC}.QOE_LIVE_VELO_LINK_SCORE_5M v
            JOIN mapped m ON m.EDGE_ID = v.EDGE_ID
            WHERE v.BUCKET_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND v.BUCKET_END_UTC <= TO_TIMESTAMP_NTZ(?)
            GROUP BY 1, 2, 3
        ), joined AS (
            SELECT COALESCE(k.EDGE_ID, v.EDGE_ID) AS EDGE_ID,
                   COALESCE(k.LINK_ID, v.LINK_ID) AS LINK_ID,
                   COALESCE(k.B_IDX, v.B_IDX) AS B_IDX,
                   k.LAT, k.JIT, k.LOSS, v.VELO
            FROM lk_15 k
            FULL OUTER JOIN vl_15 v
              ON v.EDGE_ID = k.EDGE_ID AND v.LINK_ID = k.LINK_ID AND v.B_IDX = k.B_IDX
            WHERE COALESCE(k.B_IDX, v.B_IDX) >= 0
        )
        SELECT EDGE_ID, LINK_ID,
               LISTAGG(
                   B_IDX || ':' || COALESCE(TO_VARCHAR(LAT), '') || '/' || COALESCE(TO_VARCHAR(JIT), '')
                   || '/' || COALESCE(TO_VARCHAR(LOSS), '') || '/' || COALESCE(TO_VARCHAR(VELO), ''), ';'
               )
                   WITHIN GROUP (ORDER BY B_IDX) AS PACKED
        FROM joined
        GROUP BY EDGE_ID, LINK_ID""",
    "hist_paths_15m": f"""WITH mapped AS (
            SELECT DISTINCT SOURCE_UUID AS EDGE_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'sdwan' AND MAPPING_STATUS = 'MAPPED'
        ), agg AS (
            SELECT q.EDGE_ID,
                   DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), q.TICK_END_UTC) AS M_OFF,
                   ROUND(AVG(IFF(UPPER(q.DIRECTION) = 'RX', q.AVG_LATENCY_MS, NULL)), 2) AS RX_LAT,
                   ROUND(AVG(IFF(UPPER(q.DIRECTION) = 'TX', q.AVG_LATENCY_MS, NULL)), 2) AS TX_LAT,
                   ROUND(AVG(IFF(UPPER(q.DIRECTION) = 'RX' AND q.AVG_JITTER_MS >= 0,
                                 q.AVG_JITTER_MS, NULL)), 2) AS RX_JIT,
                   ROUND(AVG(IFF(UPPER(q.DIRECTION) = 'TX' AND q.AVG_JITTER_MS >= 0,
                                 q.AVG_JITTER_MS, NULL)), 2) AS TX_JIT,
                   ROUND(SUM(q.LOST_PKTS_SUM), 1) AS LOSS,
                   IFF(
                       SUM(q.TOTAL_PKTS_SUM) >= 100,
                       IFF(
                           SUM(q.LOST_PKTS_SUM) > 0,
                           GREATEST(
                               0.000001,
                               ROUND(
                                   LEAST(
                                       100.0,
                                       100.0 * SUM(q.LOST_PKTS_SUM) / NULLIF(SUM(q.TOTAL_PKTS_SUM), 0)
                                   ),
                                   6
                               )
                           ),
                           0.0
                       ),
                       NULL
                   ) AS LOSS_PCT,
                   IFF(
                       SUM(IFF(q.AVG_JITTER_MS >= 0 AND COALESCE(q.TOTAL_PKTS_SUM, 0) > 0,
                               q.TOTAL_PKTS_SUM, 0)) > 0,
                       ROUND(
                           SUM(IFF(q.AVG_JITTER_MS >= 0 AND COALESCE(q.TOTAL_PKTS_SUM, 0) > 0,
                                   q.AVG_JITTER_MS * q.TOTAL_PKTS_SUM, 0))
                           / SUM(IFF(q.AVG_JITTER_MS >= 0 AND COALESCE(q.TOTAL_PKTS_SUM, 0) > 0,
                                     q.TOTAL_PKTS_SUM, 0)),
                           2
                       ),
                       ROUND(AVG(IFF(q.AVG_JITTER_MS >= 0, q.AVG_JITTER_MS, NULL)), 2)
                   ) AS P_JIT,
                   ROUND(SUM(IFF(UPPER(q.DIRECTION) = 'RX', q.LOST_PKTS_SUM, NULL)), 1) AS RX_LOST,
                   ROUND(SUM(IFF(UPPER(q.DIRECTION) = 'RX', q.TOTAL_PKTS_SUM, NULL)), 0) AS RX_TOT,
                   ROUND(SUM(IFF(UPPER(q.DIRECTION) = 'TX', q.LOST_PKTS_SUM, NULL)), 1) AS TX_LOST,
                   ROUND(SUM(IFF(UPPER(q.DIRECTION) = 'TX', q.TOTAL_PKTS_SUM, NULL)), 0) AS TX_TOT,
                   ROUND(AVG(IFF(UPPER(q.DIRECTION) = 'RX', q.LOSS_PCT, NULL)), 6) AS RX_LP,
                   ROUND(AVG(IFF(UPPER(q.DIRECTION) = 'TX', q.LOSS_PCT, NULL)), 6) AS TX_LP
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_QUALITY_5M q
            JOIN mapped m ON m.EDGE_ID = q.EDGE_ID
            WHERE q.REPLAY_MODE = 'as_of_event'
              AND q.TICK_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND q.TICK_END_UTC <= TO_TIMESTAMP_NTZ(?)
            GROUP BY 1, 2
            HAVING M_OFF >= 0
        )
        SELECT EDGE_ID,
               LISTAGG(
                   M_OFF || ':' || COALESCE(TO_VARCHAR(RX_LAT), '') || '/' || COALESCE(TO_VARCHAR(TX_LAT), '')
                   || '/' || COALESCE(TO_VARCHAR(RX_JIT), '') || '/' || COALESCE(TO_VARCHAR(TX_JIT), '')
                   || '/' || COALESCE(TO_VARCHAR(LOSS), '') || '/' || COALESCE(TO_VARCHAR(LOSS_PCT), '')
                   || '/' || COALESCE(TO_VARCHAR(P_JIT), '') || '/' || COALESCE(TO_VARCHAR(RX_LOST), '')
                   || '/' || COALESCE(TO_VARCHAR(RX_TOT), '') || '/' || COALESCE(TO_VARCHAR(TX_LOST), '')
                   || '/' || COALESCE(TO_VARCHAR(TX_TOT), '') || '/' || COALESCE(TO_VARCHAR(RX_LP), '')
                   || '/' || COALESCE(TO_VARCHAR(TX_LP), ''), ';'
               )
                   WITHIN GROUP (ORDER BY M_OFF) AS PACKED
        FROM agg
        GROUP BY EDGE_ID""",
    "hist_hubs_15m": f"""WITH mapped AS (
            SELECT DISTINCT SOURCE_UUID AS EDGE_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'sdwan' AND MAPPING_STATUS = 'MAPPED'
        ), agg AS (
            SELECT h.EDGE_ID,
                   FLOOR(DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), h.BUCKET_END_UTC) / 15) AS B_IDX,
                   ROUND(AVG(h.VELO_SCORE), 1) AS HUB_VELO,
                   ROUND(MIN(h.VELO_SCORE), 1) AS HUB_MIN
            FROM {SRC}.QOE_LIVE_VELO_HUB_SCORE_5M h
            JOIN mapped m ON m.EDGE_ID = h.EDGE_ID
            WHERE h.IS_HUB_CLUSTER = TRUE
              AND h.BUCKET_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND h.BUCKET_END_UTC <= TO_TIMESTAMP_NTZ(?)
            GROUP BY 1, 2
            HAVING B_IDX >= 0
        )
        SELECT EDGE_ID,
               LISTAGG(
                   B_IDX || ':' || COALESCE(TO_VARCHAR(HUB_VELO), '') || '/' || COALESCE(TO_VARCHAR(HUB_MIN), ''),
                   ';'
               )
                   WITHIN GROUP (ORDER BY B_IDX) AS PACKED
        FROM agg
        GROUP BY EDGE_ID""",
    "hist_wireless_15m": f"""WITH mapped AS (
            SELECT DISTINCT SOURCE_UUID AS SITE_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'wireless' AND MAPPING_STATUS = 'MAPPED'
        ), agg AS (
            SELECT w.SITE_ID,
                   FLOOR(DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), w.BUCKET_END_UTC) / 15) AS B_IDX,
                   ROUND(AVG(w.AP_DEVICE_GOOD_HEALTH_COUNT)) AS AP_G,
                   ROUND(AVG(w.AP_DEVICE_COUNT)) AS AP_T,
                   ROUND(AVG(w.WIRELESS_CLIENT_COUNT)) AS CL,
                   ROUND(AVG(w.WIRELESS_CLIENT_HEALTH_PCT), 1) AS CL_PCT
            FROM {SRC}.QOE_LIVE_RAW_WIRELESS_5M w
            JOIN mapped m ON m.SITE_ID = w.SITE_ID
            WHERE w.BUCKET_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND w.BUCKET_END_UTC <= TO_TIMESTAMP_NTZ(?)
            GROUP BY 1, 2
            HAVING B_IDX >= 0
        )
        SELECT SITE_ID,
               LISTAGG(
                   B_IDX || ':' || COALESCE(TO_VARCHAR(AP_G), '') || '/' || COALESCE(TO_VARCHAR(AP_T), '')
                   || '/' || COALESCE(TO_VARCHAR(CL), '') || '/' || COALESCE(TO_VARCHAR(CL_PCT), ''), ';'
               )
                   WITHIN GROUP (ORDER BY B_IDX) AS PACKED
        FROM agg
        GROUP BY SITE_ID""",
    "ctl_active_circuits": f"""WITH lf AS (
            SELECT MAPPING_SNAPSHOT_ID FROM {SRC}.QOE_DASHBOARD_LIVE_FRAME
            WHERE STATUS = 'PUBLISHED'
            ORDER BY SOURCE_AS_OF_UTC DESC, PUBLISHED_AT_UTC DESC, FRAME_ID DESC LIMIT 1
        ), mt AS (
            SELECT MAX(TICK_END_UTC) AS MT FROM {SRC}.QOE_LIVE_FEAT_SDWAN_LINK_5M WHERE REPLAY_MODE = 'as_of_event'
        ), r24 AS (
            SELECT l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' ') AS LINK_ID_NORM,
                   COUNT(DISTINCT IFF(COALESCE(l.LINK_UP, l.N_LINK_SUCCESS_POLLS > 0), l.TICK_END_UTC, NULL)) AS UP_24H,
                   COUNT(DISTINCT l.TICK_END_UTC) AS TICKS_24H,
                   DATEDIFF('minute', MAX(l.TICK_END_UTC), mt.MT) AS MINS_STALE,
                   MAX_BY(l.LINK_STATE, l.TICK_END_UTC) AS LAST_STATE
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_LINK_5M l CROSS JOIN mt
            WHERE l.REPLAY_MODE = 'as_of_event' AND l.TICK_END_UTC > DATEADD('hour', -24, mt.MT)
            GROUP BY 1, 2, mt.MT
        )
        SELECT m.ENTITY_ID, e.DISPLAY_NAME, r.EDGE_ID, d.EDGE_NAME, r.LINK_ID_NORM,
               r.LAST_STATE, r.UP_24H, r.TICKS_24H, r.MINS_STALE,
               COALESCE(ex.ACTIVE, FALSE) AS IS_EXCLUDED
        FROM r24 r
        JOIN {SRC}.QOE_DASHBOARD_LIVE_MAPPING m
          ON m.SOURCE_UUID = r.EDGE_ID AND m.RECORD_KIND = 'SOURCE'
         AND m.SOURCE_DOMAIN = 'sdwan' AND m.MAPPING_STATUS = 'MAPPED'
        JOIN lf ON lf.MAPPING_SNAPSHOT_ID = m.MAPPING_SNAPSHOT_ID
        LEFT JOIN {SRC}.QOE_DASHBOARD_LIVE_ENTITY e
          ON e.MAPPING_SNAPSHOT_ID = m.MAPPING_SNAPSHOT_ID AND e.ENTITY_ID = m.ENTITY_ID
        LEFT JOIN {SRC}.QOE_DIM_SDWAN_EDGE_CURRENT d ON d.LOGICAL_ID = r.EDGE_ID
        LEFT JOIN {SRC}.QOE_CIRCUIT_EXCLUSION ex
          ON ex.EDGE_ID = r.EDGE_ID AND ex.LINK_ID_NORM = r.LINK_ID_NORM AND ex.ACTIVE = TRUE
        ORDER BY IFF(
            r.MINS_STALE >= 15 OR COALESCE(r.LAST_STATE, '') IN ('initial','dead','disconnected','unusable'),
            0,
            1
        ), m.ENTITY_ID, r.LINK_ID_NORM""",
    "ctl_list_exclusions": f"""SELECT EDGE_ID, LINK_ID_NORM, EDGE_NAME, ENTITY_ID, REASON, EXCLUDED_BY, EXCLUDED_AT_UTC
        FROM {SRC}.QOE_CIRCUIT_EXCLUSION
        WHERE ACTIVE = TRUE
        ORDER BY EXCLUDED_AT_UTC DESC, ENTITY_ID, LINK_ID_NORM""",
    "ctl_ai_entities": f"""WITH lf AS (
            SELECT FRAME_ID, MAPPING_SNAPSHOT_ID, SOURCE_AS_OF_UTC
            FROM {SRC}.QOE_DASHBOARD_LIVE_FRAME
            WHERE STATUS = 'PUBLISHED'
            ORDER BY SOURCE_AS_OF_UTC DESC, PUBLISHED_AT_UTC DESC, FRAME_ID DESC
            LIMIT 1
        )
        SELECT e.ENTITY_ID, e.DISPLAY_NAME, s.QOE_SCORE, s.QOE_BAND
        FROM lf
        JOIN {SRC}.QOE_DASHBOARD_LIVE_ENTITY e
          ON e.MAPPING_SNAPSHOT_ID = lf.MAPPING_SNAPSHOT_ID
        LEFT JOIN {SRC}.QOE_DASHBOARD_LIVE_SCORE s
          ON s.FRAME_ID = lf.FRAME_ID
         AND s.ENTITY_ID = e.ENTITY_ID
         AND s.PERIOD = 'LIVE'
         AND s.TICK_END_UTC = lf.SOURCE_AS_OF_UTC
        ORDER BY CASE COALESCE(s.QOE_BAND, 'UNKNOWN')
                   WHEN 'POOR' THEN 0
                   WHEN 'FAIR' THEN 1
                   ELSE 2
                 END,
                 COALESCE(s.QOE_SCORE, 999),
                 e.ENTITY_ID""",
    "ctl_ai_verdicts": f"""SELECT ENTITY_ID, VERDICT_CLASS, CONFIDENCE, CREATED_AT_UTC
        FROM {SRC}.QOE_AI_INVESTIGATION_VERDICT
        WHERE IS_SYNTHETIC = FALSE
          AND COALESCE(MC_SECTIONS:focus_circuit_id::VARCHAR, '') = ''
        QUALIFY ROW_NUMBER() OVER (PARTITION BY ENTITY_ID ORDER BY CREATED_AT_UTC DESC) = 1""",
    "power_eco_context": f"""SELECT
            UPPER(TRIM(SITE_CODE)) AS SITE_CODE,
            STATE_ABBR,
            COUNTY_NAME_NORM,
            BUCKET_END_UTC,
            HAS_FRESH_TELEMETRY,
            CUSTOMERS_OUT,
            CUSTOMERS_TRACKED,
            OUTAGE_PCT,
            POWER_OUTAGE_SEVERITY,
            ECO_DEVICE_COUNT,
            ECO_UPS_COUNT,
            ECO_ATS_PDU_COUNT,
            ECO_OPEN_CRITICAL_ALARMS,
            ECO_OPEN_WARNING_ALARMS,
            ECO_BATTERY_OR_POWER_ALARMS,
            ECO_COMM_LOST_DEVICES,
            ECO_TOP_ALARMS,
            ECO_ALARMS_SYNC_UTC,
            ECO_INVENTORY_SYNC_UTC,
            POWER_CORRELATION_STATE
        FROM {SRC}.V_QOE_SITE_ECOSTRUXURE_POWER_CURRENT
        WHERE POWER_CORRELATION_STATE <> 'NORMAL'
           OR COALESCE(ECO_DEVICE_COUNT, 0) > 0""",
}

ACTIVE_CIRCUITS_SQL = QUERIES["ctl_active_circuits"]
LIST_EXCLUSIONS_SQL = QUERIES["ctl_list_exclusions"]
AI_CHECK_ENTITIES_SQL = QUERIES["ctl_ai_entities"]
LATEST_AI_VERDICTS_SQL = QUERIES["ctl_ai_verdicts"]

_TS_FIELDS = (
    "CONNECTIVITY_SCORE", "NETWORK_QUALITY_SCORE", "WIRELESS_SCORE", "QOE_SCORE", "QOE_BAND",
    "MC_WAN_CONN", "MC_WAN_NQ", "MC_WAN_PRESENT",
)
_LATEST_META_FIELDS = (
    "GOOD_MIN", "POOR_BELOW", "N_COMPONENTS", "MEMBERSHIP_COMPLETE", "HOME_MISSING",
    "EXPECTED_MAPPED_MEMBERS", "METADATA_UNSCORED_MEMBER_COUNT", "SCORE_PARTIAL", "SCORE_STATUS",
    "CALIBRATION_STATUS", "MISSING_REASONS", "METRIC_COVERAGE_REF", "COMPONENT_COVERAGE_REF",
)
_VARIANT_FIELDS = {
    "PHYSICAL_MEMBERS", "MISSING_REASONS", "COVERAGE_SUMMARY", "CALIBRATION", "METHOD_CALIBRATION",
    "SIGNALS", "SOURCE_METADATA", "METRIC_COVERAGE", "COMPONENT_COVERAGE",
    "CORROBORATING_EVIDENCE", "CONTRADICTING_EVIDENCE", "LINKED_TICKETS",
}
_ENTITY_FIELDS = (
    "ENTITY_ID", "ENTITY_KIND", "DISPLAY_NAME", "CAMPUS_CODE", "PHYSICAL_MEMBERS",
    "MEMBERSHIP_COMPLETE", "METADATA_MEMBERSHIP_COMPLETE", "HOME_MISSING",
    "EXPECTED_MAPPED_MEMBERS", "METADATA_UNSCORED_MEMBER_COUNT", "MAPPING_STATUS",
    "BASELINE_COMPATIBLE",
)

def _timestamp(value):
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    precision = "microseconds" if value.microsecond else "seconds"
    return value.isoformat(timespec=precision).replace("+00:00", "Z")


def _opt_iso(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return _timestamp(value)
    text = str(value).strip()
    return text or None

def _normalize(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return _timestamp(value)
    if isinstance(value, dict):
        return {key: _normalize(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_normalize(item) for item in value]
    return value

def _parse_variant(value):
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return value
    return value

def _row_dict(row):
    source = row.as_dict() if hasattr(row, "as_dict") else dict(row)
    result = {}
    for key, value in source.items():
        name = str(key).upper()
        if name in _VARIANT_FIELDS:
            value = _parse_variant(value)
        result[name] = _normalize(value)
    return result

def _session_connection_lock(session):
    conn = _get_effective_raw_connection(session)
    return _connection_lock(conn) if conn is not None else nullcontext()


def _raw_snowflake_connection(session):
    if session is None:
        return None
    conn = _get_effective_raw_connection(session)
    if (
        conn is not None
        and callable(getattr(conn, "cursor", None))
        and isinstance(getattr(conn, "_paramstyle", None), str)
    ):
        return conn
    return None


def _open_dict_cursor(conn):
    try:
        dict_cursor = importlib.import_module("snowflake.connector").DictCursor
        return conn.cursor(dict_cursor)
    except Exception:
        return conn.cursor()


def _cursor_rows_as_dicts(cursor):
    rows = cursor.fetchall() or []
    if not rows:
        return []
    first = rows[0]
    if isinstance(first, dict):
        return rows
    if hasattr(first, "as_dict"):
        return [row.as_dict() for row in rows]
    columns = [col[0] for col in (cursor.description or ())]
    return [dict(zip(columns, row)) for row in rows]


def _connection_lock(conn):
    with _CONN_LOCKS_GUARD:
        try:
            lock = _CONN_LOCKS_WEAK.get(conn)
            if lock is None:
                lock = threading.RLock()
                _CONN_LOCKS_WEAK[conn] = lock
            return lock
        except TypeError:
            key = id(conn)
            lock = _CONN_LOCKS_BY_ID.get(key)
            if lock is None:
                lock = threading.RLock()
                _CONN_LOCKS_BY_ID[key] = lock
            return lock


def _format_connector_sql(conn, sql):
    paramstyle = str(getattr(conn, "_paramstyle", "") or "").lower()
    if paramstyle == "qmark":
        return sql
    if paramstyle == "numeric":
        parts = sql.split("?")
        if len(parts) == 1:
            return sql
        out = [parts[0]]
        for idx, tail in enumerate(parts[1:], start=1):
            out.append(f":{idx}")
            out.append(tail)
        return "".join(out)
    return sql.replace("?", "%s")


def _execute_conn_dicts(conn, sql, params=None):
    with _connection_lock(conn):
        formatted_sql = _format_connector_sql(conn, sql)
        cur = _open_dict_cursor(conn)
        try:
            if params is None:
                cur.execute(formatted_sql)
            else:
                cur.execute(formatted_sql, tuple(params))
            return _cursor_rows_as_dicts(cur)
        except Exception as exc:
            if _is_connection_lost_error(exc):
                _mark_connection_force_closed(conn)
            raise
        finally:
            try:
                cur.close()
            except Exception:
                pass


def _reconnect_session_raw_connection(session, allow_st_lookup=True):
    reconnect_fn = getattr(session, "_reconnect_connection", None)
    if callable(reconnect_fn):
        try:
            candidate = reconnect_fn()
            if candidate is not None and not _is_connection_closed(candidate):
                _set_effective_raw_connection(session, candidate)
                return candidate
        except Exception:
            pass
    owner_st_conn = _ensure_owner_st_conn(session) if allow_st_lookup else _get_attached_owner_st_conn(session)
    if owner_st_conn is None:
        return None
    try:
        new_sess = cached_session_for_connection(owner_st_conn)
    except Exception:
        return None
    if new_sess is None:
        return None
    new_raw = _raw_snowflake_connection(new_sess)
    if new_raw is None or _is_connection_closed(new_raw):
        return None
    _set_effective_raw_connection(session, new_raw)
    return new_raw


def _execute_session_conn_dicts(session, conn, sql, params=None):
    try:
        return _execute_conn_dicts(conn, sql, params=params)
    except Exception as exc:
        if _is_connection_lost_error(exc) and _is_readonly_select_sql(sql):
            reconnected = _reconnect_session_raw_connection(session)
            if reconnected is not None and reconnected is not conn:
                return _execute_conn_dicts(reconnected, sql, params=params)
        raise


def locked_session_sql(session, sql, params=None):
    conn = _raw_snowflake_connection(session)
    if conn is not None:
        return _execute_session_conn_dicts(session, conn, sql, params=params)
    with _session_connection_lock(session):
        if params is None:
            return session.sql(sql).collect()
        return session.sql(sql, params=list(params)).collect()


def locked_session_dicts(session, sql, params=None):
    rows = locked_session_sql(session, sql, params=params)
    return [row.as_dict() if hasattr(row, "as_dict") else dict(row) for row in rows]


def _fetch(session, name, params=None):
    rows = locked_session_sql(session, QUERIES[name], params=params)
    return [_row_dict(row) for row in rows]


_DEFAULT_FETCH = _fetch


def _is_connection_closed(conn):
    if bool(getattr(conn, "_pa_force_closed", False)):
        return True
    is_closed = getattr(conn, "is_closed", None)
    if callable(is_closed):
        try:
            return bool(is_closed())
        except Exception:
            return False
    return False


def _default_worker_conn_factory(primary_conn):
    mod_name = str(getattr(type(primary_conn), "__module__", "") or "")
    if not mod_name.startswith("snowflake.connector"):
        return None
    try:
        st_mod = importlib.import_module("streamlit")
        conn_fn = getattr(st_mod, "connection", None)
        if not callable(conn_fn):
            return None
        st_conn = conn_fn("snowflake")
        connect_fn = getattr(st_conn, "_connect", None)
        if callable(connect_fn):
            return connect_fn
    except Exception:
        return None
    return None


def _get_worker_conn_factory(session, primary_conn):
    for obj in (session, primary_conn):
        factory = getattr(obj, "_create_worker_connection", None)
        if callable(factory):
            return factory, bool(getattr(obj, "_pool_worker_connections", False))
    factory = _default_worker_conn_factory(primary_conn)
    if callable(factory):
        return factory, True
    return None, False


def _open_worker_connections_parallel(factory, count):
    if count <= 0:
        return []
    if count == 1:
        try:
            cand = factory()
            return [cand] if cand is not None else []
        except Exception:
            return []

    def _make_one(_idx):
        try:
            return factory()
        except Exception:
            return None

    with ThreadPoolExecutor(max_workers=count) as warmup_pool:
        return [cand for cand in warmup_pool.map(_make_one, range(count)) if cand is not None]


def _borrow_pooled_worker_connections(primary_conn, factory, use_global_pool, count):
    borrowed = []
    if not use_global_pool:
        for candidate in _open_worker_connections_parallel(factory, count):
            if candidate is primary_conn or _is_connection_closed(candidate):
                continue
            if any(candidate is existing for existing in borrowed):
                continue
            borrowed.append(candidate)
        return borrowed

    global _WORKER_POOL_RESERVING
    to_create = 0
    with _WORKER_POOL_GUARD:
        while len(borrowed) < count:
            try:
                candidate = _WORKER_POOL_QUEUE.get_nowait()
            except queue.Empty:
                break
            if candidate is primary_conn or _is_connection_closed(candidate):
                if candidate in _WORKER_POOL_CONNS:
                    _WORKER_POOL_CONNS.remove(candidate)
                continue
            borrowed.append(candidate)
        avail_slots = max(0, WORKER_POOL_MAX_SIZE - len(_WORKER_POOL_CONNS) - _WORKER_POOL_RESERVING)
        to_create = min(count - len(borrowed), avail_slots)
        _WORKER_POOL_RESERVING += to_create

    if to_create > 0:
        try:
            created = _open_worker_connections_parallel(factory, to_create)
        except Exception:
            with _WORKER_POOL_GUARD:
                _WORKER_POOL_RESERVING = max(0, _WORKER_POOL_RESERVING - to_create)
            raise
        overflow = []
        with _WORKER_POOL_GUARD:
            _WORKER_POOL_RESERVING = max(0, _WORKER_POOL_RESERVING - to_create)
            for candidate in created:
                if (
                    candidate is primary_conn
                    or _is_connection_closed(candidate)
                    or any(candidate is existing for existing in _WORKER_POOL_CONNS)
                ):
                    continue
                if len(borrowed) < count and len(_WORKER_POOL_CONNS) < WORKER_POOL_MAX_SIZE:
                    _WORKER_POOL_CONNS.append(candidate)
                    borrowed.append(candidate)
                else:
                    overflow.append(candidate)
        for extra in overflow:
            close_fn = getattr(extra, "close", None)
            if callable(close_fn):
                try:
                    close_fn()
                except Exception:
                    pass
    return borrowed


def _return_pooled_worker_connections(borrowed, use_global_pool):
    if not use_global_pool:
        for conn in borrowed:
            close_fn = getattr(conn, "close", None)
            if callable(close_fn):
                try:
                    close_fn()
                except Exception:
                    pass
        return
    with _WORKER_POOL_GUARD:
        for conn in borrowed:
            if _is_connection_closed(conn):
                if conn in _WORKER_POOL_CONNS:
                    _WORKER_POOL_CONNS.remove(conn)
                continue
            _WORKER_POOL_QUEUE.put(conn)


def _fetch_many(session, specs, max_workers=WORKER_POOL_MAX_SIZE, succeeded=None):
    results = {}
    if not specs:
        return results
    conn = _raw_snowflake_connection(session) if _fetch is _DEFAULT_FETCH else None
    if conn is None:
        for spec in specs:
            name = spec["name"]
            params = spec.get("params")
            optional = bool(spec.get("optional", False))
            if optional:
                try:
                    results[name] = _fetch(session, name, params)
                    if succeeded is not None:
                        succeeded.add(name)
                except Exception:
                    results[name] = []
            else:
                results[name] = _fetch(session, name, params)
                if succeeded is not None:
                    succeeded.add(name)
        return results

    def _run_serial_one(current_conn, spec):
        name = spec["name"]
        params = spec.get("params")
        optional = bool(spec.get("optional", False))
        raw_dicts = bool(spec.get("raw_dicts", False))
        query = QUERIES[name]
        try:
            rows = _execute_conn_dicts(current_conn, query, params=params)
            return name, (rows if raw_dicts else [_row_dict(r) for r in rows]), True, current_conn
        except Exception as exc:
            if _is_connection_lost_error(exc) and _is_readonly_select_sql(query):
                reconnected = _reconnect_session_raw_connection(session)
                if reconnected is not None and reconnected is not current_conn:
                    try:
                        rows = _execute_conn_dicts(reconnected, query, params=params)
                        return name, (rows if raw_dicts else [_row_dict(r) for r in rows]), True, reconnected
                    except Exception as retry_exc:
                        exc = retry_exc
                        current_conn = reconnected
            if _is_connection_closed(current_conn):
                raise exc
            if optional:
                return name, [], False, current_conn
            raise exc

    _ensure_owner_st_conn(session)
    worker_limit = max(1, min(int(max_workers or WORKER_POOL_MAX_SIZE), len(specs)))
    factory, use_global_pool = _get_worker_conn_factory(session, conn)
    extra_conns = []
    if worker_limit > 1 and callable(factory):
        extra_conns = _borrow_pooled_worker_connections(
            conn, factory, use_global_pool, worker_limit - 1
        )
    all_conns = [conn, *extra_conns]
    if len(all_conns) == 1:
        active_conn = conn
        for spec in specs:
            name, rows, ok, active_conn = _run_serial_one(active_conn, spec)
            results[name] = rows
            if ok and succeeded is not None:
                succeeded.add(name)
        return results

    conn_pool = queue.LifoQueue()
    for target_conn in all_conns:
        conn_pool.put(target_conn)
    batch_lock = threading.Lock()
    live_worker_count = len(all_conns)

    def _retire_batch_conn(dead_conn):
        nonlocal live_worker_count
        if dead_conn is conn:
            reconnected = _reconnect_session_raw_connection(session, allow_st_lookup=False)
            if reconnected is not None and reconnected is not conn:
                conn_pool.put(reconnected)
                return
        if use_global_pool and dead_conn is not conn:
            with _WORKER_POOL_GUARD:
                if dead_conn in _WORKER_POOL_CONNS:
                    _WORKER_POOL_CONNS.remove(dead_conn)
        replacement = None
        if callable(factory):
            replacements = _borrow_pooled_worker_connections(
                conn, factory, use_global_pool, 1
            )
            if replacements:
                replacement = replacements[0]
                with batch_lock:
                    extra_conns.append(replacement)
        if replacement is not None:
            conn_pool.put(replacement)
            return
        with batch_lock:
            live_worker_count -= 1
            if live_worker_count <= 0:
                conn_pool.put(None)

    def _acquire_batch_conn():
        while True:
            with batch_lock:
                if live_worker_count <= 0:
                    raise RuntimeError("No live Snowflake connections remain in worker batch")
            try:
                target_conn = conn_pool.get(timeout=0.05)
            except queue.Empty:
                continue
            if target_conn is None:
                conn_pool.put(None)
                raise RuntimeError("No live Snowflake connections remain in worker batch")
            if _is_connection_closed(target_conn):
                _retire_batch_conn(target_conn)
                continue
            return target_conn

    def _task(spec):
        name = spec["name"]
        params = spec.get("params")
        optional = bool(spec.get("optional", False))
        raw_dicts = bool(spec.get("raw_dicts", False))
        query = QUERIES[name]
        last_exc = None
        for attempt in range(2):
            target_conn = _acquire_batch_conn()
            try:
                rows = _execute_conn_dicts(target_conn, query, params=params)
                return name, (rows if raw_dicts else [_row_dict(r) for r in rows]), True
            except Exception as exc:
                last_exc = exc
                should_retry = (
                    attempt == 0
                    and _is_connection_lost_error(exc)
                    and _is_readonly_select_sql(query)
                )
                if not should_retry:
                    if optional:
                        return name, [], False
                    raise
            finally:
                if not _is_connection_closed(target_conn):
                    conn_pool.put(target_conn)
                else:
                    _retire_batch_conn(target_conn)
        if optional:
            return name, [], False
        raise last_exc

    try:
        with ThreadPoolExecutor(max_workers=len(all_conns)) as pool:
            for name, rows, ok in pool.map(_task, specs):
                results[name] = rows
                if ok and succeeded is not None:
                    succeeded.add(name)
    finally:
        _return_pooled_worker_connections(extra_conns, use_global_pool)
    if _is_connection_closed(conn) and _raw_snowflake_connection(session) is conn:
        _reconnect_session_raw_connection(session)
    return results

def _intern(value, pool, positions):
    if value is None:
        return None
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    if encoded not in positions:
        positions[encoded] = len(pool)
        pool.append(value)
    return positions[encoded]

def _pack_period(rows, entity_ids, source_period, metric_pool, metric_positions,
                 component_pool, component_positions):
    period_rows = [row for row in rows if row.get("PERIOD") == source_period]
    ticks = sorted({row["TICK_END_UTC"] for row in period_rows if row.get("TICK_END_UTC") is not None})
    tick_index = {tick: index for index, tick in enumerate(ticks)}
    last_pos = len(ticks) - 1
    period_entities = {
        entity_id: {field: [None] * len(ticks) for field in _TS_FIELDS}
        for entity_id in entity_ids
    }
    seen = set()
    by_entity_tick = {}
    for row in period_rows:
        entity_id = row.get("ENTITY_ID")
        tick = row.get("TICK_END_UTC")
        if entity_id is None or tick not in tick_index:
            continue
        if entity_id not in period_entities:
            raise ValueError("score row entity is absent from the published catalog")
        key = (entity_id, tick)
        if key in seen:
            raise ValueError("duplicate entity/tick score row")
        seen.add(key)
        by_entity_tick[key] = row
        position = tick_index[tick]
        target = period_entities[entity_id]
        for field in _TS_FIELDS:
            target[field][position] = row.get(field)
        if position == last_pos:
            meta = {}
            for field in _LATEST_META_FIELDS:
                if field == "METRIC_COVERAGE_REF":
                    v = _intern(row.get("METRIC_COVERAGE"), metric_pool, metric_positions)
                elif field == "COMPONENT_COVERAGE_REF":
                    v = _intern(row.get("COMPONENT_COVERAGE"), component_pool, component_positions)
                else:
                    v = row.get(field)
                if v is not None:
                    meta[field] = v
            target["_L"] = meta
    for eid, target in period_entities.items():
        for field in _TS_FIELDS:
            if not any(v is not None for v in target[field]):
                del target[field]
    return {"ticks": ticks, "entities": period_entities}, by_entity_tick

def _fnum(text):
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None

def _inum(text):
    if not text:
        return None
    try:
        return int(round(float(text)))
    except ValueError:
        return None

def _compact_hist(d, drop_zero_keys=()):
    out = {}
    for k, v in d.items():
        if isinstance(v, str):
            if any(ch != "." for ch in v):
                out[k] = v
        elif isinstance(v, list):
            if k in drop_zero_keys:
                if any(x is not None and x != 0 and x != 0.0 for x in v):
                    out[k] = v
            elif any(x is not None for x in v):
                out[k] = v
        elif isinstance(v, (int, float, bool)) and v:
            out[k] = v
    return out or None

def _unscored_entities(entities, live_rows, live_ticks, current_period):
    latest_tick = live_ticks[-1] if current_period == "LIVE" and live_ticks else None
    result = []
    for entity in entities:
        entity_id = entity.get("ENTITY_ID")
        score = live_rows.get((entity_id, latest_tick)) if latest_tick is not None else None
        if score is None or score.get("QOE_SCORE") is None:
            item = {key: entity.get(key) for key in _ENTITY_FIELDS}
            item["SCORE_STATUS"] = score.get("SCORE_STATUS") if score else entity.get("SCORE_STATUS")
            item["CALIBRATION_STATUS"] = score.get("CALIBRATION_STATUS") if score else entity.get("CALIBRATION_STATUS")
            item["MISSING_REASONS"] = score.get("MISSING_REASONS") if score else entity.get("MISSING_REASONS")
            item["TICK_END_UTC"] = latest_tick
            result.append(item)
    return result

STRUCTURED_TICKET_ID_RE = re.compile(
    r"^(?:INC\d{6,10}|CHG\d{6,10}|PRB\d{6,10}|RITM\d{6,10}|REQ\d{6,10}|AB#\d{4,10}|[A-Z]{2,6}[-_#]?\d{5,12}|\d{9,10})$",
    re.IGNORECASE,
)


def _extract_verified_ticket_tokens(raw_tickets):
    tokens = set()
    parsed = _parse_variant(raw_tickets)
    if not isinstance(parsed, list):
        return tokens
    for item in parsed:
        if isinstance(item, str):
            s = item.strip()
            if STRUCTURED_TICKET_ID_RE.fullmatch(s):
                tokens.add(s)
        elif isinstance(item, dict):
            for k in ("id", "ticket_id", "number", "ticket", "vendor_ticket"):
                v = str(item.get(k) or "").strip()
                if v and STRUCTURED_TICKET_ID_RE.fullmatch(v):
                    tokens.add(v)
    return tokens


def _scrub_sre_text(value, allow_tokens=None):
    if value is None:
        return None
    cleaned = str(value).replace("<untrusted_external_note>", "").replace("</untrusted_external_note>", "").strip()
    if not cleaned:
        return None
    cleaned = re.sub(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b", "[REDACTED_EMAIL]", cleaned)
    cleaned = re.sub(r"\b\d{3}-\d{2}-\d{4}\b", "[REDACTED_SSN]", cleaned)
    cleaned = re.sub(
        r"(?i)\b(?:mrn|medical\s*record(?:\s*(?:no|num|number|#))?|patient\s*id)\s*[:#=-]?\s*[A-Z0-9-]{5,}\b",
        "[REDACTED_MRN]",
        cleaned,
    )
    cleaned = re.sub(
        r"(?i)\b(?:dob|date\s*of\s*birth|birth\s*date)\s*[:=#-]?\s*\d{1,4}[/-]\d{1,2}[/-]\d{1,4}\b",
        "[REDACTED_DOB]",
        cleaned,
    )
    cleaned = re.sub(
        r"(?i)\b(?:phone|tel|mobile|cell|lcon|contact|call)(?:\s+(?:phone|number|num|no))?\s*[:=#-]?\s*(?:\+?1[-.\s]?)?(?:\(\d{3}\)[-.\s]?\d{3}[-.\s]?\d{4}|\d{3}[-.\s]?\d{3}[-.\s]?\d{4})\b",
        "[REDACTED_PHONE]",
        cleaned,
    )
    cleaned = re.sub(r"(?<!\w)\+[1-9](?:[-.\s]?\d){6,14}(?!\d)", "[REDACTED_PHONE]", cleaned)
    cleaned = re.sub(r"(?i)\bbearer\s+(?:\d+\s+)?\S+", "Bearer [REDACTED_TOKEN]", cleaned)
    cleaned = re.sub(
        r"(?i)\b(?:api[\s_-]?key|access[\s_-]?token|token|secret|password|passwd|pwd|passcode|passphrase|bearer)\s*[:=]\s*\S+",
        "[REDACTED_TOKEN]",
        cleaned,
    )
    cleaned = re.sub(r"\b(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)\b", "[REDACTED_IP]", cleaned)
    placeholders = {}
    if allow_tokens:
        for idx, tok in enumerate(sorted((t for t in allow_tokens if t), key=len, reverse=True)):
            if tok in cleaned:
                ph = f"__QOE_VERIFIED_TIX_{idx}__"
                pat = (
                    rf"(?i)(\b(?:carrier\s+ticket|vendor\s+ticket|ticket|tkt|case|inc|incident|sr|ref)\s*[#:=]?\s*)"
                    rf"({re.escape(tok)})(?![A-Za-z0-9])"
                )
                cleaned_next = re.sub(pat, rf"\1{ph}", cleaned)
                if cleaned_next != cleaned:
                    cleaned = cleaned_next
                    placeholders[ph] = tok
    cleaned = re.sub(r"(?:\+?1[-.\s]?)?(?:\(\d{3}\)|\b\d{3})[-.\s]?\d{3}[-.\s]?\d{4}\b", "[REDACTED_PHONE]", cleaned)
    cleaned = re.sub(r"\b\d{9,10}\b", "[REDACTED_ID]", cleaned)
    cleaned = re.sub(
        r"(?i)(?<!Device[ \t])(?<!Edge[ \t])(?<!Monitor[ \t])(?<!Interface[ \t])"
        r"(?<!Link[ \t])(?<!Site[ \t])(?<!Host[ \t])"
        r"\b(Name|Contact|LCON|Caller|Tech|Technician|Reported[ \t]+by|Engineer)[ \t]*[:=-][ \t]*"
        r"(?:(?!Reported[ \t]+by[ \t]*[:=-])[^\W\d_]+(?:[.'\u2018\u2019-][^\W\d_]+)*"
        r"(?![^\W\d_.'\u2018\u2019-]|[ \t]*[:=-]))"
        r"(?:[ \t]+(?!Reported[ \t]+by[ \t]*[:=-])[^\W\d_]+(?:[.'\u2018\u2019-][^\W\d_]+)*"
        r"(?![^\W\d_.'\u2018\u2019-]|[ \t]*[:=-])){0,3}",
        r"\1: [REDACTED]",
        cleaned,
    )
    for ph, tok in placeholders.items():
        cleaned = cleaned.replace(ph, tok)
    return cleaned


def _truncate_text(value, max_chars=240, allow_tokens=None):
    if value is None:
        return None
    text = _scrub_sre_text(value, allow_tokens=allow_tokens)
    if text is None:
        return ""
    return text[:max_chars] if len(text) > max_chars else text


def _parse_json_list(value, max_items=6):
    parsed = _parse_variant(value)
    if not isinstance(parsed, list):
        return []
    return parsed[:max_items]


def _parse_str_list(value, max_items=6, max_chars=240, allow_tokens=None):
    return [
        _truncate_text(item, max_chars, allow_tokens=allow_tokens)
        for item in _parse_json_list(value, max_items)
        if item is not None
    ]


def _clean_structured_ticket_item(item, allow_tokens=None, max_chars=80):
    def _cap(val):
        if max_chars is None:
            return val
        return val[:max_chars]

    def _scrub_or_trunc(val):
        if max_chars is None:
            return _scrub_sre_text(val, allow_tokens=allow_tokens) or ""
        return _truncate_text(val, max_chars, allow_tokens=allow_tokens)

    if isinstance(item, str):
        s = item.strip()
        if STRUCTURED_TICKET_ID_RE.fullmatch(s):
            return _cap(s)
        return _scrub_or_trunc(s)
    if isinstance(item, dict):
        cleaned = {}
        for k, v in item.items():
            if isinstance(v, str):
                vs = v.strip()
                if (
                    k in ("id", "ticket_id", "number", "ticket", "vendor_ticket")
                    and STRUCTURED_TICKET_ID_RE.fullmatch(vs)
                ):
                    cleaned[k] = _cap(vs)
                else:
                    cleaned[k] = _scrub_or_trunc(vs)
            else:
                cleaned[k] = v
        return cleaned
    if item is not None:
        s = str(item).strip()
        if STRUCTURED_TICKET_ID_RE.fullmatch(s):
            return _cap(s)
        return _scrub_or_trunc(s)
    return None


def _parse_ticket_list(value, max_items=6, allow_tokens=None):
    toks = _extract_verified_ticket_tokens(value) if allow_tokens is None else allow_tokens
    items = []
    for item in _parse_json_list(value, max_items):
        cleaned = _clean_structured_ticket_item(item, allow_tokens=toks, max_chars=80)
        if cleaned:
            items.append(cleaned)
    return items
    return items

def _extract_count_and_wm(rows):
    if not rows:
        return 0, None
    first = rows[0]
    if isinstance(first, dict):
        cnt = int(first.get("CNT") or 0)
        val = first.get("WM")
    else:
        cnt = int(first[0] or 0)
        val = first[1]
    if cnt > 0 and val is not None:
        ts = _timestamp(val) if isinstance(val, datetime) else str(val)
        return cnt, ts
    return cnt, None


def fetch_qoe_verdict_full_detail(session, verdict_id, allowed_verdict_ids=None, schema=SRC):
    vid = str(verdict_id or "").strip()
    if not vid or not re.match(r"^[A-Za-z0-9_.:-]{2,80}$", vid):
        return None
    if not allowed_verdict_ids or vid not in allowed_verdict_ids:
        return None
    rows = locked_session_dicts(
        session,
        f"""
        SELECT VERDICT_ID, ENTITY_ID, TRIGGER_RULE, TICK_END_UTC, CREATED_AT_UTC,
               VERDICT_CLASS, IS_ACTIONABLE_INCIDENT, CONFIDENCE, PRIMARY_COMPONENT,
               ROOT_CAUSE_SUMMARY, RECOMMENDED_ACTION, CORROBORATING_EVIDENCE,
               CONTRADICTING_EVIDENCE, LINKED_TICKETS, OBSERVE_OPAL_CHECKED, MC_SECTIONS
        FROM {schema}.QOE_AI_INVESTIGATION_VERDICT
        WHERE VERDICT_ID = ?
          AND COALESCE(IS_SYNTHETIC, FALSE) = FALSE
        LIMIT 1
        """,
        params=[vid],
    )
    if not rows:
        return None
    vrow = rows[0]
    tix_tokens = _extract_verified_ticket_tokens(vrow.get("LINKED_TICKETS"))
    raw_corr = _parse_variant(vrow.get("CORROBORATING_EVIDENCE"))
    corr_full = [
        _scrub_sre_text(x, allow_tokens=tix_tokens)
        for x in (raw_corr if isinstance(raw_corr, list) else [])
        if x is not None
    ]
    corr_full = [s for s in corr_full if s]
    raw_contr = _parse_variant(vrow.get("CONTRADICTING_EVIDENCE"))
    contr_full = [
        _scrub_sre_text(x, allow_tokens=tix_tokens)
        for x in (raw_contr if isinstance(raw_contr, list) else [])
        if x is not None
    ]
    contr_full = [s for s in contr_full if s]
    raw_tix = _parse_variant(vrow.get("LINKED_TICKETS"))
    tix_full = []
    if isinstance(raw_tix, list):
        for item in raw_tix:
            cleaned_t = _clean_structured_ticket_item(item, allow_tokens=tix_tokens, max_chars=None)
            if cleaned_t:
                tix_full.append(cleaned_t)
    raw_mc = _parse_variant(vrow.get("MC_SECTIONS"))
    mc_full = (
        {
            k: (_scrub_sre_text(val, allow_tokens=tix_tokens) if isinstance(val, str) else val)
            for k, val in raw_mc.items()
        }
        if isinstance(raw_mc, dict)
        else {}
    )
    conf = vrow.get("CONFIDENCE")
    return {
        "VERDICT_ID": vrow.get("VERDICT_ID"),
        "ENTITY_ID": vrow.get("ENTITY_ID"),
        "TRIGGER_RULE": vrow.get("TRIGGER_RULE"),
        "TICK_END_UTC": (
            _timestamp(vrow.get("TICK_END_UTC"))
            if isinstance(vrow.get("TICK_END_UTC"), datetime)
            else vrow.get("TICK_END_UTC")
        ),
        "CREATED_AT_UTC": (
            _timestamp(vrow.get("CREATED_AT_UTC"))
            if isinstance(vrow.get("CREATED_AT_UTC"), datetime)
            else vrow.get("CREATED_AT_UTC")
        ),
        "VERDICT_CLASS": vrow.get("VERDICT_CLASS"),
        "IS_ACTIONABLE_INCIDENT": bool(vrow.get("IS_ACTIONABLE_INCIDENT")),
        "CONFIDENCE": float(conf) if conf is not None else None,
        "PRIMARY_COMPONENT": vrow.get("PRIMARY_COMPONENT"),
        "ROOT_CAUSE_SUMMARY": _scrub_sre_text(vrow.get("ROOT_CAUSE_SUMMARY"), allow_tokens=tix_tokens) or "",
        "RECOMMENDED_ACTION": _scrub_sre_text(vrow.get("RECOMMENDED_ACTION"), allow_tokens=tix_tokens) or "",
        "CORROBORATING_EVIDENCE": corr_full,
        "CONTRADICTING_EVIDENCE": contr_full,
        "LINKED_TICKETS": tix_full,
        "OBSERVE_OPAL_CHECKED": bool(vrow.get("OBSERVE_OPAL_CHECKED")),
        "MC_SECTIONS": mc_full,
    }


def fetch_latest_ai_verdict_watermark(session, schema=SRC):
    base_wm = "0:NONE"
    try:
        rows = locked_session_sql(
            session,
            f"SELECT COUNT(*) AS CNT, MAX(CREATED_AT_UTC) AS WM "
            f"FROM {schema}.QOE_AI_INVESTIGATION_VERDICT WHERE IS_SYNTHETIC = FALSE",
        )
        cnt, ts = _extract_count_and_wm(rows)
        base_wm = f"{cnt}:{ts}" if ts is not None else f"{cnt}:NONE"
    except Exception:
        return None
    try:
        sre_rows = locked_session_sql(
            session,
            f"SELECT COUNT(*) AS CNT, MAX(EVENT_TIME_UTC) AS WM "
            f"FROM {schema}.QOE_OBSERVE_AI_SRE_EVENT",
        )
        sre_cnt, sre_ts = _extract_count_and_wm(sre_rows)
        if sre_cnt > 0 and sre_ts is not None:
            base_wm = f"{base_wm}|sre:{sre_cnt}:{sre_ts}"
    except Exception:
        pass
    try:
        mc_rows = locked_session_sql(
            session,
            f"SELECT COUNT(*) AS CNT, MAX(PUBLISHED_AT_UTC) AS WM, "
            f"(MAX(PUBLISHED_AT_UTC) >= DATEADD('minute', -12, CURRENT_TIMESTAMP())) AS MC_IS_FRESH "
            f"FROM {schema}.NETOPS_SNAP_GENERATIONS WHERE STATUS = 'PUBLISHED'",
        )
        mc_cnt, mc_ts = _extract_count_and_wm(mc_rows)
        if mc_cnt > 0 and mc_ts is not None:
            first_mc = mc_rows[0]
            mc_fresh = None
            if isinstance(first_mc, dict):
                if "MC_IS_FRESH" in first_mc:
                    mc_fresh = bool(first_mc.get("MC_IS_FRESH"))
            elif len(first_mc) >= 3:
                mc_fresh = bool(first_mc[2])
            fresh_suffix = f":{int(mc_fresh)}" if mc_fresh is not None else ""
            base_wm = f"{base_wm}|mc:{mc_cnt}:{mc_ts}{fresh_suffix}"
    except Exception:
        pass
    return base_wm


def build_dashboard_data(session):
    frame_rows = _fetch(session, "latest_frame")
    frame = frame_rows[0] if frame_rows else None
    if frame is not None and frame.get("MAPPING_SNAPSHOT_ID"):
        mapping_snapshot_id = frame["MAPPING_SNAPSHOT_ID"]
        mapping_as_of = frame.get("MAPPING_AS_OF_UTC")
    else:
        mapping_rows = _fetch(session, "latest_mapping_snapshot")
        mapping = mapping_rows[0] if mapping_rows else None
        mapping_snapshot_id = mapping.get("MAPPING_SNAPSHOT_ID") if mapping else None
        mapping_as_of = mapping.get("MAPPING_AS_OF_UTC") if mapping else None

    current_period = frame.get("CURRENT_SCORE_PERIOD") if frame else None
    frame_id = frame.get("FRAME_ID") if frame else None
    raw_as_of = frame.get("SOURCE_AS_OF_UTC") if isinstance(frame, dict) else None
    frame_as_of_sql = str(raw_as_of).replace("T", " ").rstrip("Z") if raw_as_of else None
    mc_gen_id = None
    mc_gen_as_of_utc = None
    batch1_specs = [
        {"name": "entity_signals", "optional": True},
        {"name": "ai_verdicts", "optional": True},
        {"name": "observe_sre_events", "optional": True},
        {"name": "power_eco_context", "optional": True},
    ]
    if mapping_snapshot_id:
        batch1_specs.extend([
            {"name": "entities", "params": [mapping_snapshot_id]},
            {"name": "mappings", "params": [mapping_snapshot_id]},
            {"name": "site_links", "params": [frame_as_of_sql, mapping_snapshot_id], "optional": True},
            {"name": "site_hubs", "params": [mapping_snapshot_id], "optional": True},
            {"name": "site_paths", "params": [frame_as_of_sql, mapping_snapshot_id], "optional": True},
            {"name": "site_edges", "params": [frame_as_of_sql, mapping_snapshot_id], "optional": True},
            {"name": "scrape_health", "params": [mapping_snapshot_id], "optional": True},
        ])
        if frame and current_period == "LIVE":
            try:
                mc_gen_rows = _fetch(session, "mc_latest_gen")
                if mc_gen_rows:
                    g_row = mc_gen_rows[0]
                    raw_mc_as_of = g_row.get("SOURCE_AS_OF_UTC")
                    cand_as_of = (
                        _timestamp(raw_mc_as_of)
                        if isinstance(raw_mc_as_of, datetime)
                        else (str(raw_mc_as_of) if raw_mc_as_of is not None else None)
                    )
                    mc_is_fresh = g_row.get("IS_FRESH") is True
                    if mc_is_fresh:
                        if not cand_as_of or not raw_as_of:
                            mc_is_fresh = False
                        else:
                            try:
                                mc_dt = datetime.fromisoformat(str(cand_as_of).replace("Z", "+00:00"))
                                if mc_dt.tzinfo is None:
                                    mc_dt = mc_dt.replace(tzinfo=timezone.utc)
                                qoe_dt = (
                                    raw_as_of
                                    if isinstance(raw_as_of, datetime)
                                    else datetime.fromisoformat(str(raw_as_of).replace("Z", "+00:00"))
                                )
                                if qoe_dt.tzinfo is None:
                                    qoe_dt = qoe_dt.replace(tzinfo=timezone.utc)
                                if (qoe_dt - mc_dt).total_seconds() > 12 * 60:
                                    mc_is_fresh = False
                            except Exception:
                                mc_is_fresh = False
                    if mc_is_fresh:
                        mc_gen_id = g_row.get("GENERATION_ID")
                        mc_gen_as_of_utc = cand_as_of
            except Exception:
                mc_gen_id = None
                mc_gen_as_of_utc = None
            batch1_specs.append({"name": "scores", "params": [frame_id, frame_id, mapping_snapshot_id]})
            if mc_gen_id is not None:
                batch1_specs.append({"name": "mc_snap_ticks", "params": [mc_gen_id], "optional": True})
                batch1_specs.append(
                    {"name": "mc_ops_context", "params": [mc_gen_id, mapping_snapshot_id], "optional": True}
                )
        if frame and frame.get("BASELINE_PERIOD") == "BAU_REFERENCE":
            batch1_specs.append({"name": "baseline_scores", "params": [mapping_snapshot_id]})
        if frame_id:
            batch1_specs.append({"name": "site_wireless", "params": [frame_id], "optional": True})
            batch1_specs.append({"name": "hub_clusters", "params": [mapping_snapshot_id, frame_id], "optional": True})

    speculative_window = None
    if (
        mapping_snapshot_id
        and frame
        and current_period == "LIVE"
        and _raw_snowflake_connection(session) is not None
        and frame.get("SOURCE_AS_OF_UTC")
    ):
        try:
            spec_t1_iso = str(frame["SOURCE_AS_OF_UTC"])
            spec_t1_dt = datetime.fromisoformat(spec_t1_iso.replace("Z", "+00:00"))
            spec_t0_dt = spec_t1_dt - timedelta(minutes=287 * 5)
            spec_t0_iso = _timestamp(spec_t0_dt)
            spec_t0_sql = spec_t0_iso.replace("T", " ").rstrip("Z")
            spec_t1_sql = spec_t1_iso.replace("T", " ").rstrip("Z")
            spec_hist_params = [mapping_snapshot_id, spec_t0_sql, spec_t0_sql, spec_t1_sql]
            spec_link_hist_params = [
                mapping_snapshot_id,
                spec_t0_sql,
                spec_t0_sql,
                spec_t1_sql,
                spec_t0_sql,
                spec_t0_sql,
                spec_t1_sql,
            ]
            batch1_specs.extend([
                {"name": "hist_hb", "params": spec_hist_params, "optional": True},
                {"name": "hist_links_st", "params": spec_hist_params, "optional": True},
                {"name": "hist_links_15m", "params": spec_link_hist_params, "optional": True},
                {"name": "hist_paths_15m", "params": spec_hist_params, "optional": True},
                {"name": "hist_hubs_15m", "params": spec_hist_params, "optional": True},
                {"name": "hist_wireless_15m", "params": spec_hist_params, "optional": True},
            ])
            speculative_window = (spec_t0_sql, spec_t1_sql)
        except Exception:
            speculative_window = None

    raw_conn = _raw_snowflake_connection(session) if _fetch is _DEFAULT_FETCH else None
    if raw_conn is not None:
        batch1_specs.extend([
            {"name": "ctl_active_circuits", "optional": True, "raw_dicts": True},
            {"name": "ctl_list_exclusions", "optional": True, "raw_dicts": True},
            {"name": "ctl_ai_entities", "optional": True, "raw_dicts": True},
            {"name": "ctl_ai_verdicts", "optional": True, "raw_dicts": True},
        ])

    batch1_ok = set()
    batch1 = _fetch_many(session, batch1_specs, succeeded=batch1_ok)
    if raw_conn is not None:
        store_conn = _raw_snowflake_connection(session) or raw_conn
        circuits_ok = "ctl_active_circuits" in batch1_ok and "ctl_list_exclusions" in batch1_ok
        ai_ok = "ctl_ai_entities" in batch1_ok and "ctl_ai_verdicts" in batch1_ok
        ai_verdict_map = {}
        if ai_ok:
            for vrow in batch1.get("ctl_ai_verdicts", []):
                eid = vrow.get("ENTITY_ID")
                if eid:
                    ai_verdict_map[eid] = vrow
        _store_prefetched_controls(
            store_conn,
            circuits=batch1.get("ctl_active_circuits", []) if circuits_ok else None,
            exclusions=batch1.get("ctl_list_exclusions", []) if circuits_ok else None,
            ai_entities=batch1.get("ctl_ai_entities", []) if ai_ok else None,
            ai_verdicts=ai_verdict_map if ai_ok else None,
        )

    entities = batch1.get("entities", [])
    mappings = batch1.get("mappings", [])
    live_rows = batch1.get("scores", [])
    baseline_rows = batch1.get("baseline_scores", [])
    compatible_ids = {entity["ENTITY_ID"] for entity in entities if entity.get("BASELINE_COMPATIBLE") is True}
    baseline_rows = [row for row in baseline_rows if row.get("ENTITY_ID") in compatible_ids]
    entity_ids = [entity["ENTITY_ID"] for entity in entities if entity.get("ENTITY_ID") is not None]
    metric_pool, component_pool = [], []
    metric_positions, component_positions = {}, {}
    mc_tick_overlay = {}
    mc_tick_bounds = []
    try:
        for mrow in batch1.get("mc_snap_ticks", []):
            meid = mrow.get("ENTITY_ID")
            mts = mrow.get("TICK_END_UTC")
            if meid and mts is not None:
                mc_tick_overlay[(meid, mts)] = (
                    mrow.get("WAN_CONNECTIVITY_SCORE"),
                    mrow.get("WAN_LINK_QUALITY_SCORE"),
                )
                mc_tick_bounds.append(str(mts))
    except Exception:
        mc_tick_overlay = {}
        mc_tick_bounds = []
    mc_both_ok = ("mc_snap_ticks" in batch1_ok) and ("mc_ops_context" in batch1_ok)
    mc_window = None
    if mc_both_ok and mc_gen_as_of_utc:
        try:
            mc_as_of_dt = datetime.fromisoformat(str(mc_gen_as_of_utc).replace("Z", "+00:00"))
            mc_min_utc = _timestamp(mc_as_of_dt - timedelta(minutes=143 * 5))
            mc_window = {
                "min_utc": mc_min_utc,
                "max_utc": mc_gen_as_of_utc,
                "rollup_as_of_utc": mc_gen_as_of_utc,
            }
        except Exception:
            mc_window = None
    if mc_both_ok and mc_window is None and mc_tick_bounds:
        mc_max_b = max(mc_tick_bounds)
        mc_window = {"min_utc": min(mc_tick_bounds), "max_utc": mc_max_b, "rollup_as_of_utc": mc_max_b}
    if mc_tick_overlay and live_rows:
        for lrow in live_rows:
            if lrow.get("PERIOD") != "LIVE":
                continue
            ov = mc_tick_overlay.get((lrow.get("ENTITY_ID"), lrow.get("TICK_END_UTC")))
            if ov is not None:
                ov_conn, ov_nq = ov
                lrow["MC_WAN_PRESENT"] = 1
                lrow["MC_WAN_CONN"] = ov_conn
                lrow["MC_WAN_NQ"] = ov_nq
    live_scores, live_rows_by_key = _pack_period(
        live_rows, entity_ids, "LIVE", metric_pool, metric_positions, component_pool, component_positions,
    )
    baseline_scores, _ = _pack_period(
        baseline_rows, entity_ids, "BAU", metric_pool, metric_positions, component_pool, component_positions,
    )
    current_score_period = current_period if current_period == "LIVE" and live_scores["ticks"] else None
    baseline_period = None
    if frame and frame.get("BASELINE_PERIOD") == "BAU_REFERENCE" and baseline_scores["ticks"]:
        baseline_period = "BAU_REFERENCE"
    live = {
        "status": frame.get("STATUS") if frame else None,
        "source_as_of_utc": frame.get("SOURCE_AS_OF_UTC") if frame and current_score_period else None,
        "warehouse_ingested_at_utc": frame.get("WAREHOUSE_INGESTED_AT_UTC") if frame and current_score_period else None,
        "stale": frame.get("STALE") if frame else None,
        "coverage_summary": frame.get("COVERAGE_SUMMARY") if frame else None,
        "mapping_as_of_utc": mapping_as_of,
        "source_window_start_utc": frame.get("SOURCE_WINDOW_START_UTC") if frame and current_score_period else None,
        "source_window_end_utc": frame.get("SOURCE_WINDOW_END_UTC") if frame and current_score_period else None,
        "publication_status": frame.get("PUBLICATION_STATUS") if frame else None,
        "score_output_row_count": frame.get("OUTPUT_ROW_COUNT") if frame and current_score_period else None,
        "score_output_row_hash": frame.get("OUTPUT_ROW_HASH") if frame and current_score_period else None,
        "scoring_status": frame.get("SCORING_STATUS") if frame else None,
        "score_model_version": frame.get("SCORE_MODEL_VERSION") if frame and current_score_period else None,
        "score_parameter_version": frame.get("SCORE_PARAMETER_VERSION") if frame and current_score_period else None,
        "score_scale": frame.get("SCORE_SCALE") if frame and current_score_period else None,
        "missing_reason": frame.get("MISSING_REASON") if frame else None,
        "stale_reason": frame.get("STALE_REASON") if frame else None,
        "coverage_status": frame.get("COVERAGE_STATUS") if frame else None,
        "current_score_period": current_score_period,
        "baseline_period": baseline_period,
        "baseline_score_model_version": (
            frame.get("BASELINE_SCORE_MODEL_VERSION") if frame and baseline_period else None
        ),
        "baseline_score_parameter_version": (
            frame.get("BASELINE_SCORE_PARAMETER_VERSION") if frame and baseline_period else None
        ),
        "baseline_score_scale": frame.get("BASELINE_SCORE_SCALE") if frame and baseline_period else None,
    }
    source_mapping = []
    physical_mapping = []
    domains_by_entity = {}
    for row in mappings:
        item = {key: value for key, value in row.items() if key != "RECORD_KIND"}
        if row.get("RECORD_KIND") == "SOURCE":
            source_mapping.append(item)
            eid = row.get("ENTITY_ID")
            dom = str(row.get("SOURCE_DOMAIN") or "").lower()
            if eid and row.get("MAPPING_STATUS") == "MAPPED" and dom in ("sdwan", "wireless"):
                domains_by_entity.setdefault(eid, set()).add(dom)
        elif row.get("RECORD_KIND") == "PHYSICAL":
            physical_mapping.append(item)
    for ent in entities:
        doms = domains_by_entity.get(ent.get("ENTITY_ID"), set())
        has_sd = "sdwan" in doms
        has_wl = "wireless" in doms
        ent["HAS_SDWAN"] = has_sd
        ent["HAS_WIRELESS"] = has_wl
        ent["DOMAIN_CLASS"] = (
            "BOTH" if (has_sd and has_wl) else
            "SDWAN_ONLY" if has_sd else
            "WIRELESS_ONLY" if has_wl else
            "NONE"
        )
    historical_reference = None
    if baseline_period:
        historical_reference = {
            "status": "HISTORICAL_REFERENCE_ONLY",
            "source_window_start_utc": frame.get("BASELINE_SOURCE_WINDOW_START_UTC"),
            "source_window_end_utc": frame.get("BASELINE_SOURCE_WINDOW_END_UTC"),
            "score_model_version": live["baseline_score_model_version"],
            "score_parameter_version": live["baseline_score_parameter_version"],
            "score_scale": live["baseline_score_scale"],
        }
    entity_signals = {}
    try:
        for srow in batch1.get("entity_signals", []):
            eid = srow.get("ENTITY_ID")
            if eid:
                entity_signals.setdefault(eid, []).append({
                    "MODEL_FAMILY": srow.get("MODEL_FAMILY"),
                    "SIGNAL_NAME": srow.get("SIGNAL_NAME"),
                    "STATE_LABEL": srow.get("STATE_LABEL"),
                    "Z_SCORE": srow.get("Z_SCORE"),
                    "CUSUM_STAT": srow.get("CUSUM_STAT"),
                    "TICK_END_UTC": srow.get("TICK_END_UTC"),
                })
    except Exception:
        entity_signals = {}
    ai_verdicts = {}
    try:
        for vrow in batch1.get("ai_verdicts", []):
            eid = vrow.get("ENTITY_ID")
            if not eid:
                continue
            bucket = ai_verdicts.setdefault(eid, [])
            if len(bucket) >= 6:
                continue
            conf = vrow.get("CONFIDENCE")
            bucket.append({
                "VERDICT_ID": vrow.get("VERDICT_ID"),
                "TRIGGER_RULE": vrow.get("TRIGGER_RULE"),
                "TICK_END_UTC": vrow.get("TICK_END_UTC"),
                "CREATED_AT_UTC": vrow.get("CREATED_AT_UTC"),
                "VERDICT_CLASS": vrow.get("VERDICT_CLASS"),
                "IS_ACTIONABLE_INCIDENT": bool(vrow.get("IS_ACTIONABLE_INCIDENT")),
                "CONFIDENCE": float(conf) if conf is not None else None,
                "PRIMARY_COMPONENT": vrow.get("PRIMARY_COMPONENT"),
                **(lambda _tix_toks: {
                    "ROOT_CAUSE_SUMMARY": _truncate_text(vrow.get("ROOT_CAUSE_SUMMARY"), 320, allow_tokens=_tix_toks),
                    "RECOMMENDED_ACTION": _truncate_text(vrow.get("RECOMMENDED_ACTION"), 320, allow_tokens=_tix_toks),
                    "CORROBORATING_EVIDENCE": _parse_str_list(
                        vrow.get("CORROBORATING_EVIDENCE"), 4, 240, allow_tokens=_tix_toks
                    ),
                    "CONTRADICTING_EVIDENCE": _parse_str_list(
                        vrow.get("CONTRADICTING_EVIDENCE"), 4, 240, allow_tokens=_tix_toks
                    ),
                    "LINKED_TICKETS": _parse_ticket_list(vrow.get("LINKED_TICKETS"), 6, allow_tokens=_tix_toks),
                    "OBSERVE_OPAL_CHECKED": bool(vrow.get("OBSERVE_OPAL_CHECKED")),
                    **(
                        {
                            "MC_SECTIONS": {
                                k: (
                                    (
                                        _truncate_text(val, 1040, allow_tokens=_tix_toks)
                                        if k == "focus_circuit_id"
                                        else _truncate_text(val, 280, allow_tokens=_tix_toks)
                                    )
                                    if isinstance(val, str)
                                    else val
                                )
                                for k, val in _parse_variant(vrow.get("MC_SECTIONS")).items()
                            }
                        }
                        if isinstance(_parse_variant(vrow.get("MC_SECTIONS")), dict)
                        else {}
                    ),
                })(_extract_verified_ticket_tokens(vrow.get("LINKED_TICKETS"))),
            })
    except Exception:
        ai_verdicts = {}
    observe_sre_events = []
    try:
        for srow in batch1.get("observe_sre_events", []):
            ev_key = srow.get("EVENT_KEY")
            if not ev_key:
                continue
            observe_sre_events.append({
                "EVENT_KEY": str(ev_key),
                "CHAT_ID": srow.get("CHAT_ID"),
                "EVENT_TIME_UTC": srow.get("EVENT_TIME_UTC"),
                "ENTITY_ID": srow.get("ENTITY_ID"),
                "SITE_CODE": srow.get("SITE_CODE"),
                "EDGE_NAME": _truncate_text(srow.get("EDGE_NAME"), 120),
                "ALARM_ID": srow.get("ALARM_ID"),
                "MONITOR_ID": srow.get("MONITOR_ID"),
                "MONITOR_NAME": _truncate_text(srow.get("MONITOR_NAME"), 160),
                "SEVERITY": srow.get("SEVERITY"),
                "ACTOR_KIND": srow.get("ACTOR_KIND"),
                "OPERATION": srow.get("OPERATION"),
                "MODEL_ID": srow.get("MODEL_ID"),
                "TOTAL_TOKENS": _inum(srow.get("TOTAL_TOKENS")),
                "TOTAL_CREDITS": _fnum(srow.get("TOTAL_CREDITS")),
                "OBSERVE_ALERT_URL": srow.get("OBSERVE_ALERT_URL"),
                "OBSERVE_CHAT_URL": srow.get("OBSERVE_CHAT_URL"),
                "LOADED_AT_UTC": srow.get("LOADED_AT_UTC"),
            })
    except Exception:
        observe_sre_events = []
    site_telemetry = {}
    tick_hist = None
    if mapping_snapshot_id:
        try:
            def _parse_ts_utc(raw_ts):
                if raw_ts is None:
                    return None
                if isinstance(raw_ts, datetime):
                    if raw_ts.tzinfo is None:
                        return raw_ts.replace(tzinfo=timezone.utc)
                    return raw_ts.astimezone(timezone.utc)
                s_ts = str(raw_ts).strip()
                if not s_ts:
                    return None
                if s_ts.endswith("Z"):
                    s_ts = s_ts[:-1] + "+00:00"
                try:
                    dt_v = datetime.fromisoformat(s_ts)
                except ValueError:
                    return None
                return dt_v.replace(tzinfo=timezone.utc) if dt_v.tzinfo is None else dt_v.astimezone(timezone.utc)

            ref_as_of_dt = _parse_ts_utc(frame.get("SOURCE_AS_OF_UTC") if isinstance(frame, dict) else None)
            if ref_as_of_dt is None and live_scores.get("ticks"):
                ref_as_of_dt = _parse_ts_utc(live_scores["ticks"][-1])
            edge_recent_hb = {}
            edge_site_code_by_edge_id = {}
            for mrow in batch1.get("mappings", []):
                m_uuid = mrow.get("SOURCE_UUID")
                m_sc = mrow.get("PHYSICAL_SITE_CODE")
                if m_uuid and m_sc:
                    edge_site_code_by_edge_id[m_uuid] = str(m_sc).strip().upper()
            for erow in batch1.get("site_edges", []):
                edge_id_hb = erow.get("EDGE_ID")
                if not edge_id_hb:
                    continue
                e_sc = erow.get("PHYSICAL_SITE_CODE")
                if e_sc:
                    edge_site_code_by_edge_id[edge_id_hb] = str(e_sc).strip().upper()
                succ_v = _inum(erow.get("N_SUCCESS_POLLS"))
                outcome_v = str(erow.get("LATEST_POLL_OUTCOME") or "").upper()
                hb_tick_dt = _parse_ts_utc(erow.get("TICK_END_UTC"))
                tick_matches_frame = True
                if ref_as_of_dt is not None:
                    tick_matches_frame = hb_tick_dt is not None and hb_tick_dt == ref_as_of_dt
                has_recent_hb = (
                    tick_matches_frame
                    and succ_v is not None
                    and succ_v > 0
                    and outcome_v in ("SUCCESS", "MIXED")
                )
                edge_recent_hb[edge_id_hb] = has_recent_hb
            links_by_edge = {}
            link_in_vco = {}
            link_in_prod_ecms = {}
            link_is_unprov_24h = {}
            excluded_links = set()
            idle_backup_links = set()
            site_link_rows = list(batch1.get("site_links", []))
            site_has_wired = set()

            def _site_scope_key(row):
                ent_k = row.get("ENTITY_ID")
                sc_raw = row.get("PHYSICAL_SITE_CODE")
                if sc_raw:
                    sc_k = str(sc_raw).strip().upper()
                else:
                    sc_k = edge_site_code_by_edge_id.get(row.get("EDGE_ID")) or str(ent_k or "").strip().upper()
                return (ent_k, sc_k)

            for lrow in site_link_rows:
                l_id_chk = str(lrow.get("LINK_ID") or "")
                if (
                    bool(lrow.get("IS_EXCLUDED"))
                    or l_id_chk.lower().endswith("_auto")
                    or _is_bare_ipv4_link_id(l_id_chk)
                ):
                    continue
                if _is_cellular_link_id(l_id_chk):
                    continue
                l_st_chk = str(lrow.get("LINK_STATE") or "").strip().lower()
                up_chk = lrow.get("UP_24H") or 0
                if "NON_INIT_24H" in lrow and lrow.get("NON_INIT_24H") is not None:
                    non_init_chk = int(lrow.get("NON_INIT_24H") or 0)
                else:
                    non_init_chk = int(up_chk) if l_st_chk != "initial" else (
                        int(up_chk) if lrow.get("IN_VCO") is not False else 0
                    )
                if non_init_chk > 0 or bool(lrow.get("IN_PROD_ECMS")):
                    site_key = _site_scope_key(lrow)
                    if site_key[0]:
                        site_has_wired.add(site_key)
            for lrow in site_link_rows:
                edge_id_lk = lrow.get("EDGE_ID")
                l_id = str(lrow.get("LINK_ID") or "")
                l_up = lrow.get("LINK_UP")
                l_st = lrow.get("LINK_STATE")
                l_st_norm = str(l_st or "").strip().lower()
                v_sc = lrow.get("VELO_SCORE")
                in_vco = lrow.get("IN_VCO")
                is_excl = bool(lrow.get("IS_EXCLUDED"))
                excl_reason = lrow.get("EXCLUDE_REASON")
                mins_stale = lrow.get("MINS_STALE")
                last_st_24h = str(lrow.get("LAST_STATE_24H") or "").lower()
                up_24h = lrow.get("UP_24H") or 0
                if "NON_INIT_24H" in lrow and lrow.get("NON_INIT_24H") is not None:
                    non_init_24h = int(lrow.get("NON_INIT_24H") or 0)
                else:
                    non_init_24h = int(up_24h) if l_st_norm != "initial" else (
                        int(up_24h) if in_vco is not False else 0
                    )
                has_edge_hb = edge_recent_hb.get(edge_id_lk, False)
                is_ecms_in_prod = bool(lrow.get("IN_PROD_ECMS"))
                is_cellular = _is_cellular_link_id(l_id)
                has_wired_peer = _site_scope_key(lrow) in site_has_wired
                is_idle_cellular_backup = is_cellular and has_wired_peer
                is_unprov_24h = (
                    not is_idle_cellular_backup
                    and non_init_24h == 0
                    and not (is_ecms_in_prod and not is_cellular)
                )
                link_in_vco[(edge_id_lk, l_id)] = in_vco
                link_in_prod_ecms[(edge_id_lk, l_id)] = is_ecms_in_prod
                link_is_unprov_24h[(edge_id_lk, l_id)] = is_unprov_24h
                if is_idle_cellular_backup:
                    idle_backup_links.add((edge_id_lk, l_id))
                if is_excl:
                    excluded_links.add((edge_id_lk, l_id))
                    l_st = "excluded"
                    l_up = None
                    c_sc = None
                elif l_id.lower().endswith("_auto") or _is_bare_ipv4_link_id(l_id):
                    l_st = "auto_stub"
                    l_up = None
                    c_sc = None
                elif is_idle_cellular_backup and l_st_norm == "initial":
                    l_st = "standby"
                    l_up = None
                    c_sc = None
                elif l_st_norm == "initial" and is_unprov_24h:
                    l_st = "unprovisioned"
                    l_up = None
                    c_sc = None
                elif l_st_norm == "standby":
                    c_sc = None
                elif (
                    l_up is None
                    and mins_stale is not None
                    and mins_stale >= 15
                    and (up_24h > 0 or (is_ecms_in_prod and not is_cellular))
                    and last_st_24h != "standby"
                    and not is_idle_cellular_backup
                    and not is_unprov_24h
                    and (in_vco is not False or (is_ecms_in_prod and not is_cellular) or non_init_24h > 0)
                    and has_edge_hb
                ):
                    l_st = "missing"
                    l_up = False
                    c_sc = 0.0
                elif l_up is False:
                    c_sc = 0.0
                elif l_up is None:
                    c_sc = None
                else:
                    c_sc = v_sc if v_sc is not None else None
                links_by_edge.setdefault(lrow.get("EDGE_ID"), []).append({
                    "link_id": lrow.get("LINK_ID"),
                    "link_up": l_up,
                    "link_state": l_st,
                    "circuit_score": c_sc,
                    "exclude_reason": excl_reason if is_excl else None,
                    "mins_stale": mins_stale if (mins_stale is not None and mins_stale >= 15 and not is_excl) else None,
                    "velo_score": v_sc,
                    "voice_score": lrow.get("VOICE_SCORE"),
                    "video_score": lrow.get("VIDEO_SCORE"),
                    "tx_score": lrow.get("TX_SCORE"),
                    "lat_p95": lrow.get("LAT_P95"),
                    "jit_p95": lrow.get("JIT_P95"),
                    "loss_p95": lrow.get("LOSS_P95"),
                    "loss_pct": lrow.get("LOSS_PCT"),
                    "max_util_pct": lrow.get("MAX_UTIL_PCT"),
                    "up_24h": lrow.get("UP_24H"),
                    "ticks_24h": lrow.get("TICKS_24H"),
                    "avg_lat_24h": lrow.get("AVG_LAT_24H"),
                })
            hubs_by_edge = {}
            try:
                for hrow in batch1.get("site_hubs", []):
                    hubs_by_edge.setdefault(hrow.get("EDGE_ID"), []).append({
                        "peer": hrow.get("PEER_NAME"),
                        "velo": hrow.get("VELO_SCORE"),
                        "voice": hrow.get("VOICE_SCORE"),
                        "video": hrow.get("VIDEO_SCORE"),
                        "tx": hrow.get("TX_SCORE"),
                    })
            except Exception:
                hubs_by_edge = {}
            paths_by_edge = {}
            for prow in batch1.get("site_paths", []):
                p_tick_dt = _parse_ts_utc(prow.get("TICK_END_UTC"))
                if ref_as_of_dt is not None and (p_tick_dt is None or p_tick_dt != ref_as_of_dt):
                    continue
                paths_by_edge.setdefault(prow.get("EDGE_ID"), []).append({
                    "dir": prow.get("DIRECTION"),
                    "lat": prow.get("LAT"),
                    "jit": prow.get("JIT"),
                    "loss": prow.get("LOSS"),
                    "lost_pkts": prow.get("LOST_PKTS_SUM"),
                    "total_pkts": prow.get("TOTAL_PKTS_SUM"),
                    "loss_pct": prow.get("LOSS_PCT"),
                    "samples": prow.get("SAMPLES"),
                    "tick_utc": prow.get("TICK_END_UTC"),
                })
            live_ticks = live_scores["ticks"]
            edge_hist = {}
            link_hist = {}
            wl_hist = {}
            if live_ticks:
                n_ticks = len(live_ticks)
                t0_dt = datetime.fromisoformat(live_ticks[0].replace("Z", "+00:00"))
                t0_sql = live_ticks[0].replace("T", " ").rstrip("Z")
                t1_sql = live_ticks[-1].replace("T", " ").rstrip("Z")
                min_to_idx = {}
                b_idx_map = []
                max_b = 0
                for idx, ts in enumerate(live_ticks):
                    ts_dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                    m_off = int(round((ts_dt - t0_dt).total_seconds() / 60.0))
                    min_to_idx[m_off] = idx
                    bi = max(0, m_off // 15)
                    b_idx_map.append(bi)
                    if bi > max_b:
                        max_b = bi
                n_b = max_b + 1
                tick_hist = {"step_min": 15, "n_buckets": n_b, "b_idx": b_idx_map}
                hist_params = [mapping_snapshot_id, t0_sql, t0_sql, t1_sql]
                link_hist_params = [
                    mapping_snapshot_id, t0_sql, t0_sql, t1_sql, t0_sql, t0_sql, t1_sql,
                ]
                if speculative_window == (t0_sql, t1_sql):
                    batch2 = batch1
                else:
                    batch2 = _fetch_many(session, [
                        {"name": "hist_hb", "params": hist_params, "optional": True},
                        {"name": "hist_links_st", "params": hist_params, "optional": True},
                        {"name": "hist_links_15m", "params": link_hist_params, "optional": True},
                        {"name": "hist_paths_15m", "params": hist_params, "optional": True},
                        {"name": "hist_hubs_15m", "params": hist_params, "optional": True},
                        {"name": "hist_wireless_15m", "params": hist_params, "optional": True},
                    ])
                try:
                    for r in batch2.get("hist_hb", []):
                        eid_k = r.get("EDGE_ID")
                        packed = r.get("PACKED") or ""
                        if not eid_k or not packed:
                            continue
                        hb_arr = ["."] * n_ticks
                        hp_arr = ["."] * n_ticks
                        age_arr = [None] * n_b
                        for tok in packed.split(","):
                            parts = tok.split(":")
                            if len(parts) < 2:
                                continue
                            m_off = _inum(parts[0])
                            idx = min_to_idx.get(m_off)
                            if idx is None:
                                continue
                            flags = parts[1]
                            if len(flags) >= 1:
                                hb_arr[idx] = flags[0]
                            if len(flags) >= 2:
                                hp_arr[idx] = flags[1]
                            if len(parts) >= 3 and parts[2]:
                                age_v = _inum(parts[2])
                                if age_v is not None:
                                    age_arr[b_idx_map[idx]] = age_v
                        edge_hist.setdefault(eid_k, {}).update({
                            "hb": "".join(hb_arr),
                            "hp": "".join(hp_arr),
                            "age": age_arr,
                        })
                except Exception:
                    pass
                try:
                    for r in batch2.get("hist_links_st", []):
                        eid_k = r.get("EDGE_ID")
                        lid_k = str(r.get("LINK_ID") or "")
                        packed = r.get("PACKED") or ""
                        if not eid_k or not lid_k or not packed:
                            continue
                        st_arr = ["."] * n_ticks
                        is_auto = lid_k.lower().endswith("_auto") or _is_bare_ipv4_link_id(lid_k)
                        is_excl = (eid_k, lid_k) in excluded_links
                        has_unprov_info = (eid_k, lid_k) in link_is_unprov_24h
                        is_unprov = bool(link_is_unprov_24h.get((eid_k, lid_k)))
                        is_idle_bkp = (eid_k, lid_k) in idle_backup_links
                        in_vco_flag = link_in_vco.get((eid_k, lid_k))
                        in_prod_flag = bool(link_in_prod_ecms.get((eid_k, lid_k)))
                        for tok in packed.split(","):
                            parts = tok.split(":")
                            if len(parts) != 2:
                                continue
                            m_off = _inum(parts[0])
                            idx = min_to_idx.get(m_off)
                            if idx is None:
                                continue
                            ch = parts[1][:1] or "."
                            if is_excl and ch != ".":
                                ch = "x"
                            elif is_auto and ch != ".":
                                ch = "a"
                            elif ch == "i" and is_idle_bkp:
                                ch = "b"
                            elif ch == "i" and (
                                is_unprov if has_unprov_info else (in_vco_flag is False and not in_prod_flag)
                            ):
                                ch = "u"
                            st_arr[idx] = ch
                        link_hist.setdefault((eid_k, lid_k), {})["st"] = "".join(st_arr)
                except Exception:
                    pass
                try:
                    for r in batch2.get("hist_links_15m", []):
                        eid_k = r.get("EDGE_ID")
                        lid_k = str(r.get("LINK_ID") or "")
                        packed = r.get("PACKED") or ""
                        if not eid_k or not lid_k or not packed:
                            continue
                        lat_a = [None] * n_b
                        jit_a = [None] * n_b
                        loss_a = [None] * n_b
                        velo_a = [None] * n_b
                        for tok in packed.split(";"):
                            if ":" not in tok:
                                continue
                            b_s, rest = tok.split(":", 1)
                            bi = _inum(b_s)
                            if bi is None or bi < 0 or bi >= n_b:
                                continue
                            vals = rest.split("/")
                            if len(vals) >= 4:
                                lat_a[bi] = _fnum(vals[0])
                                jit_a[bi] = _fnum(vals[1])
                                loss_a[bi] = _fnum(vals[2])
                                velo_a[bi] = _fnum(vals[3])
                        link_hist.setdefault((eid_k, lid_k), {}).update({
                            "lat": lat_a,
                            "jit": jit_a,
                            "loss": loss_a,
                            "velo": velo_a,
                        })
                except Exception:
                    pass
                try:
                    for r in batch2.get("hist_paths_15m", []):
                        eid_k = r.get("EDGE_ID")
                        packed = r.get("PACKED") or ""
                        if not eid_k or not packed:
                            continue
                        tokens = [tok for tok in packed.split(";") if ":" in tok]
                        is_tick_grain = any(len(tok.split(":", 1)[1].split("/")) >= 11 for tok in tokens)
                        arr_len = n_ticks if is_tick_grain else n_b
                        rxl = [None] * arr_len
                        txl = [None] * arr_len
                        rxj = [None] * arr_len
                        txj = [None] * arr_len
                        pls = [None] * arr_len
                        plp = [None] * arr_len
                        pjt = [None] * arr_len
                        rx_lost = [None] * arr_len if is_tick_grain else None
                        rx_tot = [None] * arr_len if is_tick_grain else None
                        tx_lost = [None] * arr_len if is_tick_grain else None
                        tx_tot = [None] * arr_len if is_tick_grain else None
                        rx_lp = [None] * arr_len if is_tick_grain else None
                        tx_lp = [None] * arr_len if is_tick_grain else None
                        for tok in tokens:
                            k_s, rest = tok.split(":", 1)
                            k_i = _inum(k_s)
                            if k_i is None:
                                continue
                            slot = min_to_idx.get(k_i) if is_tick_grain else k_i
                            if slot is None or slot < 0 or slot >= arr_len:
                                continue
                            vals = rest.split("/")
                            if len(vals) >= 5:
                                rxl[slot] = _fnum(vals[0])
                                txl[slot] = _fnum(vals[1])
                                rxj[slot] = _fnum(vals[2])
                                txj[slot] = _fnum(vals[3])
                                pls[slot] = _fnum(vals[4])
                            if len(vals) >= 6:
                                plp[slot] = _fnum(vals[5])
                            if len(vals) >= 7:
                                pjt[slot] = _fnum(vals[6])
                            if is_tick_grain and len(vals) >= 11:
                                rx_lost[slot] = _fnum(vals[7])
                                rx_tot[slot] = _fnum(vals[8])
                                tx_lost[slot] = _fnum(vals[9])
                                tx_tot[slot] = _fnum(vals[10])
                            if is_tick_grain and len(vals) >= 13:
                                rx_lp[slot] = _fnum(vals[11])
                                tx_lp[slot] = _fnum(vals[12])
                        if is_tick_grain:
                            rx_lp_fb = [
                                rx_lp[idx] if (rx_tot[idx] is None and rx_lp[idx] is not None) else None
                                for idx in range(arr_len)
                            ]
                            tx_lp_fb = [
                                tx_lp[idx] if (tx_tot[idx] is None and tx_lp[idx] is not None) else None
                                for idx in range(arr_len)
                            ]
                            hist_update = {
                                "p_5m": 1,
                                "rx_l": rxl,
                                "tx_l": txl,
                                "rx_j": rxj,
                                "tx_j": txj,
                                "rx_lost": rx_lost,
                                "rx_tot": rx_tot,
                                "tx_lost": tx_lost,
                                "tx_tot": tx_tot,
                            }
                            if any(x is not None for x in rx_lp_fb):
                                hist_update["rx_lp"] = rx_lp_fb
                            if any(x is not None for x in tx_lp_fb):
                                hist_update["tx_lp"] = tx_lp_fb
                        else:
                            hist_update = {
                                "rx_l": rxl,
                                "tx_l": txl,
                                "rx_j": rxj,
                                "tx_j": txj,
                                "p_loss": pls,
                                "p_loss_pct": plp,
                                "p_jit": pjt,
                            }
                        edge_hist.setdefault(eid_k, {}).update(hist_update)
                except Exception:
                    pass
                try:
                    for r in batch2.get("hist_hubs_15m", []):
                        eid_k = r.get("EDGE_ID")
                        packed = r.get("PACKED") or ""
                        if not eid_k or not packed:
                            continue
                        hv = [None] * n_b
                        hm = [None] * n_b
                        for tok in packed.split(";"):
                            if ":" not in tok:
                                continue
                            b_s, rest = tok.split(":", 1)
                            bi = _inum(b_s)
                            if bi is None or bi < 0 or bi >= n_b:
                                continue
                            vals = rest.split("/")
                            if len(vals) >= 2:
                                hv[bi] = _fnum(vals[0])
                                hm[bi] = _fnum(vals[1])
                        edge_hist.setdefault(eid_k, {}).update({"hub_v": hv, "hub_m": hm})
                except Exception:
                    pass
                try:
                    for r in batch2.get("hist_wireless_15m", []):
                        sid_k = r.get("SITE_ID")
                        packed = r.get("PACKED") or ""
                        if not sid_k or not packed:
                            continue
                        apg = [None] * n_b
                        apt = [None] * n_b
                        cl = [None] * n_b
                        clp = [None] * n_b
                        for tok in packed.split(";"):
                            if ":" not in tok:
                                continue
                            b_s, rest = tok.split(":", 1)
                            bi = _inum(b_s)
                            if bi is None or bi < 0 or bi >= n_b:
                                continue
                            vals = rest.split("/")
                            if len(vals) >= 4:
                                apg[bi] = _inum(vals[0])
                                apt[bi] = _inum(vals[1])
                                cl[bi] = _inum(vals[2])
                                clp[bi] = _fnum(vals[3])
                        wl_hist[sid_k] = {"ap_g": apg, "ap_t": apt, "cl": cl, "cl_p": clp}
                except Exception:
                    pass
                for eid_k, lks in links_by_edge.items():
                    for lk in lks:
                        lh = link_hist.get((eid_k, str(lk.get("link_id") or "")))
                        if lh:
                            comp = _compact_hist(lh)
                            if comp:
                                lk["_h"] = comp
            for erow in batch1.get("site_edges", []):
                eid = erow.get("ENTITY_ID")
                edge_id = erow.get("EDGE_ID")
                if not eid:
                    continue
                ed_obj = {
                    "edge_id": edge_id,
                    "edge_name": erow.get("EDGE_NAME"),
                    "edge_state": erow.get("EDGE_STATE"),
                    "site_code": erow.get("PHYSICAL_SITE_CODE"),
                    "poll_outcome": erow.get("LATEST_POLL_OUTCOME"),
                    "success_polls": erow.get("N_SUCCESS_POLLS"),
                    "age_s": erow.get("AGE_S"),
                    "tick_utc": erow.get("TICK_END_UTC"),
                    "links": links_by_edge.get(edge_id, []),
                    "hubs": hubs_by_edge.get(edge_id, []),
                    "paths": paths_by_edge.get(edge_id, []),
                }
                eh = edge_hist.get(edge_id)
                if eh:
                    comp = _compact_hist(eh, drop_zero_keys=("rx_lost", "tx_lost"))
                    if comp:
                        ed_obj["_h"] = comp
                site_telemetry.setdefault(eid, {"edges": [], "wireless": []})["edges"].append(ed_obj)
            if frame_id:
                for wrow in batch1.get("site_wireless", []):
                    eid = wrow.get("ENTITY_ID")
                    if not eid:
                        continue
                    w_obj = {
                        "site_id": wrow.get("SITE_ID"),
                        "site_code": wrow.get("SOURCE_CODE"),
                        "ap_total": wrow.get("AP_DEVICE_COUNT"),
                        "ap_good": wrow.get("AP_DEVICE_GOOD_HEALTH_COUNT"),
                        "clients": wrow.get("WIRELESS_CLIENT_COUNT"),
                        "client_health_pct": wrow.get("WIRELESS_CLIENT_HEALTH_PCT"),
                    }
                    wh = wl_hist.get(wrow.get("SITE_ID"))
                    if wh:
                        comp = _compact_hist(wh)
                        if comp:
                            w_obj["_h"] = comp
                    site_telemetry.setdefault(eid, {"edges": [], "wireless": []})["wireless"].append(w_obj)
        except Exception as telem_exc:
            cur_conn = _raw_snowflake_connection(session) if _fetch is _DEFAULT_FETCH else None
            if (cur_conn is not None and _is_connection_closed(cur_conn)) or _is_connection_lost_error(telem_exc):
                raise
            site_telemetry = {}
    hub_clusters = batch1.get("hub_clusters", []) if (mapping_snapshot_id and frame_id) else []
    scrape_health = {}
    if mapping_snapshot_id:
        try:
            for sh in batch1.get("scrape_health", []):
                eid = sh.get("ENTITY_ID")
                if eid:
                    scrape_health[eid] = {
                        "null_60m": sh.get("NULL_60M"),
                        "ticks_60m": sh.get("TICKS_60M"),
                        "null_30m": sh.get("NULL_30M"),
                        "ticks_30m": sh.get("TICKS_30M"),
                        "null_pct_60m": sh.get("NULL_PCT_60M"),
                        "persistent": bool(sh.get("PERSISTENT_NULL")),
                    }
        except Exception:
            scrape_health = {}
    ops_context = {}
    try:
        mc_ops_rows = batch1.get("mc_ops_context", [])
        for orow in mc_ops_rows:
            oeid = orow.get("ENTITY_ID")
            if not oeid:
                continue
            entry = {}
            tier_val = orow.get("TIER")
            if tier_val:
                entry["tier"] = str(tier_val)
            mc_status = orow.get("MC_OVERALL_STATUS") or orow.get("OVERALL_STATUS")
            if mc_status:
                entry["mc_overall_status"] = str(mc_status).upper()
            mc_lp = orow.get("MC_LINK_PROFILE") or orow.get("LINK_PROFILE")
            if mc_lp:
                entry["mc_link_profile"] = str(mc_lp).upper()
            mc_rc = orow.get("MC_ROLLUP_CONN")
            if mc_rc is not None:
                entry["mc_rollup_conn"] = float(mc_rc)
            mc_rnq = orow.get("MC_ROLLUP_NQ")
            if mc_rnq is not None:
                entry["mc_rollup_nq"] = float(mc_rnq)
            if orow.get("IS_DECOM"):
                entry["decom"] = True
            if orow.get("IS_TURNUP"):
                entry["turnup"] = True
            if orow.get("IN_MAINT"):
                entry["maint"] = True
            if orow.get("HAS_TICKET"):
                entry["has_ticket"] = True
            if orow.get("SITE_DISMISSED"):
                entry["site_dismissed"] = True
                if orow.get("SITE_DISMISSED_REASON"):
                    entry["site_dismissed_reason"] = str(orow.get("SITE_DISMISSED_REASON"))
            ckt_cnt = int(orow.get("CIRCUIT_DISMISSED_COUNT") or 0)
            if ckt_cnt > 0:
                entry["circuit_dismissed_count"] = ckt_cnt
            if entry:
                ops_context[oeid] = entry
    except Exception:
        ops_context = {}
    try:
        pe_by_site = {}
        for prow in batch1.get("power_eco_context", []):
            sc = str(prow.get("SITE_CODE") or "").strip().upper()
            if not sc:
                continue
            raw_alarms = _parse_variant(prow.get("ECO_TOP_ALARMS"))
            top_alarms = raw_alarms[:5] if isinstance(raw_alarms, list) else []
            pe_by_site[sc] = {
                "site_code": sc,
                "state": prow.get("STATE_ABBR"),
                "county": prow.get("COUNTY_NAME_NORM"),
                "bucket_end_utc": _opt_iso(prow.get("BUCKET_END_UTC")),
                "has_fresh_telemetry": bool(prow.get("HAS_FRESH_TELEMETRY")),
                "customers_out": int(prow.get("CUSTOMERS_OUT") or 0) if prow.get("CUSTOMERS_OUT") is not None else None,
                "customers_tracked": (
                    int(prow.get("CUSTOMERS_TRACKED") or 0)
                    if prow.get("CUSTOMERS_TRACKED") is not None
                    else None
                ),
                "outage_pct": float(prow.get("OUTAGE_PCT")) if prow.get("OUTAGE_PCT") is not None else None,
                "power_outage_severity": prow.get("POWER_OUTAGE_SEVERITY") or "NO_DATA",
                "eco_device_count": int(prow.get("ECO_DEVICE_COUNT") or 0),
                "eco_ups_count": int(prow.get("ECO_UPS_COUNT") or 0),
                "eco_ats_pdu_count": int(prow.get("ECO_ATS_PDU_COUNT") or 0),
                "eco_open_critical_alarms": int(prow.get("ECO_OPEN_CRITICAL_ALARMS") or 0),
                "eco_open_warning_alarms": int(prow.get("ECO_OPEN_WARNING_ALARMS") or 0),
                "eco_battery_or_power_alarms": int(prow.get("ECO_BATTERY_OR_POWER_ALARMS") or 0),
                "eco_comm_lost_devices": int(prow.get("ECO_COMM_LOST_DEVICES") or 0),
                "eco_top_alarms": top_alarms,
                "eco_alarms_sync_utc": _opt_iso(prow.get("ECO_ALARMS_SYNC_UTC")),
                "eco_inventory_sync_utc": _opt_iso(prow.get("ECO_INVENTORY_SYNC_UTC")),
                "power_correlation_state": str(prow.get("POWER_CORRELATION_STATE") or "NORMAL"),
            }
        if pe_by_site:
            mapped_sites_by_entity = {}
            for mrow in mappings:
                meid = mrow.get("ENTITY_ID")
                psc = str(mrow.get("PHYSICAL_SITE_CODE") or "").strip().upper()
                if meid and psc:
                    mapped_sites_by_entity.setdefault(meid, []).append(psc)
            _pe_rank = {
                "CONFIRMED_UTILITY_AND_UPS": 5,
                "ECO_COMM_LOSS_DURING_OUTAGE": 4,
                "ONSITE_UPS_CRITICAL": 3,
                "UTILITY_OUTAGE_NEARBY": 2,
                "UTILITY_OUTAGE_LOW": 1,
                "NORMAL": 0,
            }
            for ent in entities:
                eid_val = str(ent.get("ENTITY_ID") or "")
                cand_codes = list(mapped_sites_by_entity.get(eid_val, ()))
                for field in ("HOME_SITE_CODE", "SITE_CODE"):
                    v = ent.get(field)
                    if v:
                        cand_codes.append(str(v).strip().upper())
                members = ent.get("PHYSICAL_MEMBERS")
                if isinstance(members, list):
                    for m in members:
                        if m:
                            cand_codes.append(str(m).strip().upper())
                if ":" in eid_val and not eid_val.upper().startswith("CAMPUS:"):
                    cand_codes.append(eid_val.split(":")[-1].strip().upper())
                matched = []
                seen_sc = set()
                for c in cand_codes:
                    if c in pe_by_site and c not in seen_sc:
                        seen_sc.add(c)
                        matched.append(pe_by_site[c])
                if not matched:
                    continue
                member_map = {
                    m["site_code"]: {
                        "site_code": m["site_code"],
                        "state": m["state"],
                        "county": m["county"],
                        "bucket_end_utc": m["bucket_end_utc"],
                        "customers_out": m["customers_out"],
                        "power_outage_severity": m["power_outage_severity"],
                        "eco_ups_count": m["eco_ups_count"],
                        "eco_open_critical_alarms": m["eco_open_critical_alarms"],
                        "eco_open_warning_alarms": m["eco_open_warning_alarms"],
                        "eco_battery_or_power_alarms": m["eco_battery_or_power_alarms"],
                        "eco_comm_lost_devices": m["eco_comm_lost_devices"],
                        "power_correlation_state": m["power_correlation_state"],
                    }
                    for m in matched
                    if m.get("site_code")
                }
                if len(matched) == 1:
                    ent["POWER_ECO"] = {**matched[0], "member_map": member_map}
                else:
                    best = max(
                        matched,
                        key=lambda x: (
                            _pe_rank.get(x["power_correlation_state"], 0),
                            int(x["customers_out"] or 0),
                            x["eco_battery_or_power_alarms"],
                            x["eco_open_critical_alarms"],
                            x["eco_device_count"],
                        ),
                    )
                    merged_alarms = []
                    for m in sorted(
                        matched,
                        key=lambda x: (
                            _pe_rank.get(x["power_correlation_state"], 0),
                            x["eco_battery_or_power_alarms"],
                            x["eco_open_critical_alarms"],
                        ),
                        reverse=True,
                    ):
                        for al in m.get("eco_top_alarms") or []:
                            if len(merged_alarms) < 5:
                                merged_alarms.append(al)
                    ent["POWER_ECO"] = {
                        "site_code": best["site_code"],
                        "state": best["state"],
                        "county": best["county"],
                        "bucket_end_utc": best["bucket_end_utc"],
                        "has_fresh_telemetry": best["has_fresh_telemetry"],
                        "customers_out": best["customers_out"],
                        "customers_tracked": best["customers_tracked"],
                        "outage_pct": best["outage_pct"],
                        "power_outage_severity": best["power_outage_severity"],
                        "eco_device_count": sum(m["eco_device_count"] for m in matched),
                        "eco_ups_count": sum(m["eco_ups_count"] for m in matched),
                        "eco_ats_pdu_count": sum(m["eco_ats_pdu_count"] for m in matched),
                        "eco_open_critical_alarms": sum(m["eco_open_critical_alarms"] for m in matched),
                        "eco_open_warning_alarms": sum(m["eco_open_warning_alarms"] for m in matched),
                        "eco_battery_or_power_alarms": sum(m["eco_battery_or_power_alarms"] for m in matched),
                        "eco_comm_lost_devices": sum(m["eco_comm_lost_devices"] for m in matched),
                        "eco_top_alarms": merged_alarms,
                        "eco_alarms_sync_utc": best["eco_alarms_sync_utc"],
                        "eco_inventory_sync_utc": best["eco_inventory_sync_utc"],
                        "power_correlation_state": best["power_correlation_state"],
                        "member_map": member_map,
                    }
    except Exception:
        pass
    final_conn = _raw_snowflake_connection(session) if _fetch is _DEFAULT_FETCH else None
    if final_conn is not None and _is_connection_closed(final_conn):
        raise RuntimeError("Primary Snowflake connection closed during dashboard build")
    return {
        "schema": "qcalib_v2-campus-dashboard-v1",
        "status": live["status"],
        "entities": entities,
        "scores": {"LIVE": live_scores, "BAU_REFERENCE": baseline_scores},
        "coverage": {"metrics": metric_pool, "components": component_pool},
        "calibration": (frame.get("CALIBRATION") if frame else None) or [],
        "method_calibration": (frame.get("METHOD_CALIBRATION") if frame else None) or [],
        "signals": (frame.get("SIGNALS") if frame else None) or {},
        "entity_signals": entity_signals,
        "ai_verdicts": ai_verdicts,
        "observe_sre_events": observe_sre_events,
        "site_telemetry": site_telemetry,
        "tick_hist": tick_hist,
        "hub_clusters": hub_clusters,
        "scrape_health": scrape_health,
        "ops_context": ops_context,
        "mc_rollups_loaded": bool(ops_context and mc_both_ok and mc_window is not None),
        "mc_window": mc_window,
        "source_mapping": source_mapping,
        "physical_mapping": physical_mapping,
        "source_metadata": (frame.get("SOURCE_METADATA") if frame else None) or {},
        "raw": None,
        "live": live,
        "historical_reference": historical_reference,
        "unscored_entities": _unscored_entities(entities, live_rows_by_key, live_scores["ticks"], current_score_period),
    }
