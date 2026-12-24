import importlib
import json
import logging
import math
import os
import queue
import re
import sys
import threading
import weakref
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import date, datetime, timezone
from decimal import Decimal
from functools import lru_cache
from pathlib import Path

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
_WORKER_POOL_GUARD = threading.Lock()
_WORKER_POOL_CONNS = []
_WORKER_POOL_RESERVING = 0
_WORKER_POOL_QUEUE = queue.LifoQueue()
WORKER_POOL_MAX_SIZE = 2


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
            logging.getLogger(__name__).debug("st.connection('snowflake') unavailable; falling back")
            conn = None
        if conn is not None:
            session = cached_session_for_connection(conn)
            if session is not None:
                return session
    if in_spcs:
        raise RuntimeError("st.connection('snowflake') did not return a Snowpark session in SPCS container runtime")
    return importlib.import_module("snowflake.snowpark.context").get_active_session()

SOURCE = os.environ.get("QOE_SNOWFLAKE_SCHEMA_FQN", "NETOPS_DB.TELEMETRY_STG")
STREAM_KEYS = ("WAN_CONNECTIVITY", "WAN_LINK_QUALITY", "WAN_VELO_SDN", "WAN_BACKUP_CELLULAR", "WIRELESS")
WAN_STREAMS = ("WAN_CONNECTIVITY", "WAN_LINK_QUALITY")
SEVERITY_ORDER = ("RED", "YELLOW", "GREEN")
THRESHOLDS = {"green_min": 8.5, "yellow_min": 6.0}
BACKUP_STATUS_SCORES = {"FAILOVER_ACTIVE": 5.0, "STANDBY": 10.0, "BACKUP_DOWN": 2.0}
LINK_COUNT_KEYS = (
    "WIRED_LINKS_UP", "WIRED_LINKS_TOTAL", "CELLULAR_LINKS_ACTIVE", "CELLULAR_LINKS_STANDBY", "CELLULAR_LINKS_DOWN",
)
SITE_KEYS = (
    "ENTITY_ID", "ENTITY_KIND", "SITE_CODE", "DISPLAY_NAME", "REGION", "DIVISION", "CITY", "STATE",
    "SITE_TYPE", "TIER", "AS_OF_UTC", "FRAME_ID", "HA_STATE", "LINK_PROFILE", "LINK_TICK_UTC",
)
CIRCUIT_KEYS = ("LINK_ID", "LINK_ROLE", "LINK_STATE", "LATENCY_P95_MS", "JITTER_P95_MS", "LOSS_PKTS_P95")
BUCKET_MINUTES = 5
BUCKET_COUNT = 144
EXTERNAL_LINKS = {
    "carrier_ticket_sync_url": "https://carrier-tickets.example.org/",
    "ado_nea_backlog_url": (
        "https://dev.azure.com/YOUR_ORG/YOUR_PROJECT/_backlogs/backlog/Network%20Edge%20and%20Authorization/Stories"
    ),
    "site_portal_url": "https://cmdb.example.org/sites",
}
LATEST_FRAME_SQL = f"""
SELECT FRAME_ID
FROM {SOURCE}.QOE_DASHBOARD_LIVE_FRAME
WHERE STATUS = 'PUBLISHED'
ORDER BY SOURCE_AS_OF_UTC DESC NULLS LAST, PUBLISHED_AT_UTC DESC NULLS LAST, FRAME_ID DESC
LIMIT 1
"""
ROLLUP_SQL = f"SELECT * FROM {SOURCE}.V_NETOPS_SITE_ROLLUP_CURRENT ORDER BY ENTITY_ID"
STREAM_RUN_SQL = f"""
SELECT ENTITY_ID, STREAM_KEY, STREAM_SCORE, MIN(BUCKET_UTC) AS RUN_START_UTC, COUNT(*) AS RUN_LENGTH
FROM (
    SELECT ENTITY_ID, STREAM_KEY, BUCKET_UTC, ROUND(STREAM_SCORE, 2) AS STREAM_SCORE,
           DATEDIFF('minute', '1970-01-01'::TIMESTAMP_NTZ, BUCKET_UTC) / {BUCKET_MINUTES}
           - ROW_NUMBER() OVER (
               PARTITION BY ENTITY_ID, STREAM_KEY, ROUND(STREAM_SCORE, 2) ORDER BY BUCKET_UTC
           ) AS RUN_ID
    FROM {SOURCE}.V_NETOPS_SITE_STREAM_12H
)
GROUP BY ENTITY_ID, STREAM_KEY, STREAM_SCORE, RUN_ID
ORDER BY ENTITY_ID, STREAM_KEY, RUN_START_UTC
"""
CIRCUIT_SQL = f"""
SELECT L.ENTITY_ID, L.EDGE_ID, L.LINK_ID, L.LINK_KEY, L.LINK_ROLE, L.LINK_STATE, L.LATENCY_P95_MS, L.JITTER_P95_MS,
    L.LOSS_PKTS_P95, L.LOSS_PCT, L.MAX_UTIL_PCT, L.LINK_QUALITY_SCORE, L.TICK_END_UTC, L.IS_DISMISSED,
    L.PHYSICAL_SITE_CODE
FROM {SOURCE}.V_NETOPS_SDWAN_LINK_24H L
CROSS JOIN {SOURCE}.V_NETOPS_LATEST_FRAME F
WHERE L.TICK_END_UTC > DATEADD('minute', -15, F.SOURCE_AS_OF_UTC)
QUALIFY L.TICK_END_UTC = MAX(L.TICK_END_UTC) OVER (PARTITION BY L.ENTITY_ID)
ORDER BY L.ENTITY_ID, IFF(L.LINK_ROLE = 'PRIMARY', 0, 1), L.LINK_ID
"""
EXCLUSION_SQL = f"""
SELECT ENTITY_ID, LINK_ID_NORM, REASON, EXCLUDED_BY, ACTIVE
FROM {SOURCE}.QOE_CIRCUIT_EXCLUSION
WHERE COALESCE(ACTIVE, TRUE)
"""
SITE_PORTAL_SQL = f"""
SELECT SITE_CODE, PREVIOUS_SITE_CODE, CAMPUS_CODE, SITE_NAME, CAMPUS_NAME,
    STREET_ADDRESS, CITY, STATE, TIER, OPERATIONAL_STATUS, AS_OF_UTC
FROM {SOURCE}.V_NETOPS_SITES_ACTIVE
"""
EDGE_INVENTORY_SQL = f"""
SELECT ENTITY_ID, SITE_CODE, EDGE_ID, EDGE_NAME, EDGE_IP, MODEL_NUMBER, EDGE_STATE, HA_STATE
FROM {SOURCE}.V_NETOPS_EDGE_INVENTORY
"""
SERVICENOW_INCIDENTS_SQL = f"""
SELECT NUMBER, STATE, IS_ACTIVE, SOURCE, SHORT_DESCRIPTION, DESCRIPTION_TEXT, WORK_NOTES_TEXT,
    CMDB_CI_NAME, ASSIGNED_TO, VENDOR_TICKET, CIRCUIT_REF, UPDATED_UTC
FROM {SOURCE}.V_NETOPS_SERVICENOW_INCIDENTS_14D
"""
SERVICENOW_CHANGES_SQL = f"""
SELECT NUMBER, STATE, WINDOW_STATE, VENDOR, VENDOR_CHANGE_NUMBER, SHORT_DESCRIPTION,
    DESCRIPTION_TEXT, START_UTC, END_UTC, UPDATED_UTC, SITE_CODE
FROM {SOURCE}.V_NETOPS_SERVICENOW_CHANGES_WINDOW
"""
ADO_WORKITEMS_SQL = f"""
SELECT WORK_ITEM_ID, WORK_ITEM_TYPE, AREA_PATH, TEAM_SHORT, STATE, IS_OPEN, CATEGORY, TITLE,
    ASSIGNED_TO, ACKNOWLEDGED_BY, TAGS, DESCRIPTION_TEXT, PARSED_SITE_CODE, PARSED_CIRCUIT_ID,
    INCIDENT_NUMBER, VENDOR, VENDOR_TICKET, LCON_NAME, LCON_PHONE, EXECUTION_STATUS,
    DISCONNECT_DATE, CIRCUIT_INV_URL, LATEST_COMMENT_AUTHOR, LATEST_COMMENT_TEXT,
    CHANGED_UTC, LOADED_AT_UTC
FROM {SOURCE}.V_NETOPS_ADO_WORKITEMS_LIVE
"""
LINK_TRANSITIONS_SQL = f"""
SELECT ENTITY_ID, LINK_ID, EDGE_NAME, INTERFACE, EVENT_UTC, EVENT_TYPE, LOADED_AT_UTC
FROM {SOURCE}.V_NETOPS_LINK_TRANSITIONS_7D
"""
DATAVERSE_TICKETS_SQL = f"""
SELECT ADO_WORK_ITEM_ID, SNOW_NUMBER, VENDOR_TICKET, SLA_AGE_DAYS, ESCALATED, ACKNOWLEDGED_BY,
    ACKNOWLEDGED_UTC, TICKET_TYPE, IS_ACTIVE, LOADED_AT_UTC
FROM {SOURCE}.V_NETOPS_CRM_CARRIER_TICKETS
"""
CTS_DISMISSALS_SQL = f"""
SELECT SITE_CODE, CIRCUIT_REF, REASON, NOTE, DISMISSED_BY, DISMISSED_UTC, IS_ACTIVE, LOADED_AT_UTC
FROM {SOURCE}.V_NETOPS_CTS_DISMISSALS
"""
VENDOR_TICKET_UPDATES_SQL = f"""
SELECT UPDATE_ID, CREATED_AT_UTC, ADO_WORK_ITEM_ID, SNOW_NUMBER, SITE_CODE, CIRCUIT_ID,
    VENDOR_NAME,
    FIRST_VALUE(NULLIF(TRIM(VENDOR_TICKET), '')) IGNORE NULLS OVER (
        PARTITION BY COALESCE(TO_VARCHAR(ADO_WORK_ITEM_ID), UPPER(TRIM(COALESCE(SNOW_NUMBER, ''))), UPDATE_ID)
        ORDER BY CREATED_AT_UTC DESC NULLS LAST
    ) AS VENDOR_TICKET,
    RECOVERY_STATUS, UPDATE_NOTE_SCRUBBED, SOURCE, CONFIDENCE
FROM {SOURCE}.MC_VENDOR_TICKET_UPDATES
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY COALESCE(TO_VARCHAR(ADO_WORK_ITEM_ID), UPPER(TRIM(COALESCE(SNOW_NUMBER, ''))), UPDATE_ID)
    ORDER BY CREATED_AT_UTC DESC NULLS LAST
) = 1
"""
CTS_AUTO_RECONCILIATION_SQL = f"""
SELECT ADO_WORK_ITEM_ID, SNOW_NUMBER, SITE_CODE, CIRCUIT_ID, VENDOR_NAME, VENDOR_TICKET,
    AUTO_RECOVERY_STATE, EVIDENCE_SUMMARY, COMPUTED_AT_UTC
FROM {SOURCE}.MC_CTS_AUTO_RECONCILIATION
WHERE AUTO_RECOVERY_STATE IN ('VERIFIED_RECOVERED_60M', 'SITE_GREEN_CHECK_CIRCUIT')
  AND TRY_TO_TIMESTAMP_NTZ(COMPUTED_AT_UTC) >= DATEADD('minute', -45, SYSDATE())
"""
ALERT_DISMISSALS_SQL = f"""
SELECT EVENT_KEY, SITE_CODE, REASON, DISMISSED_BY_ROLE, DISMISSED_AT_UTC, IS_ACTIVE
FROM {SOURCE}.MC_ALERT_DISMISSALS
WHERE IS_ACTIVE = TRUE
"""
POWER_ECO_SQL = f"""
SELECT
    UPPER(TRIM(SITE_CODE)) AS SITE_CODE,
    STATE_ABBR,
    COUNTY_NAME_NORM,
    BUCKET_END_UTC,
    CUSTOMERS_OUT,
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
    POWER_CORRELATION_STATE
FROM {SOURCE}.V_QOE_SITE_ECOSTRUXURE_POWER_CURRENT
WHERE POWER_CORRELATION_STATE <> 'NORMAL'
   OR COALESCE(ECO_DEVICE_COUNT, 0) > 0
"""
SOLARWINDS_SITE_SQL = f"""
SELECT SITE_CODE, SW_MANAGED_NODES, SW_KNOWN_MANAGED_NODES, SW_NODES_UNKNOWN_STATUS,
    SW_NODES_DOWN, SW_NODES_CRITICAL, SW_NODES_WARNING, SW_NODES_SNMP_FAIL,
    SW_INTERFACES_TOTAL, SW_INTERFACES_DOWN, SW_UPLINKS_DOWN,
    SW_HIGH_UTIL_INTERFACES, SW_MAX_UTIL_PCT, SW_BGP_OSPF_ISSUES_1H,
    SW_ACTIVE_ALERTS_1H, SYSLOG_CRITICAL_EVENTS_15M, LAN_SOLARWINDS_STATUS, SW_NODE_AS_OF_UTC
FROM {SOURCE}.V_NETOPS_SOLARWINDS_SITE_CURRENT
"""
AI_VERDICTS_SQL = f"""
SELECT VERDICT_ID, ENTITY_ID, DISPLAY_NAME, TICK_END_UTC, TRIGGER_RULE, VERDICT_CLASS,
    IS_ACTIONABLE_INCIDENT, CONFIDENCE, PRIMARY_COMPONENT,
    ROOT_CAUSE_SUMMARY, RECOMMENDED_ACTION, MC_SECTIONS, MODEL_ID, CREATED_AT_UTC
FROM {SOURCE}.QOE_AI_INVESTIGATION_VERDICT
WHERE NOT COALESCE(IS_SYNTHETIC, FALSE)
    AND CREATED_AT_UTC >= DATEADD('hour', -24, SYSDATE())
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ENTITY_ID
    ORDER BY COALESCE(TICK_END_UTC, CREATED_AT_UTC) DESC, CREATED_AT_UTC DESC, VERDICT_ID DESC
) <= 5
   OR (
       COALESCE(MC_SECTIONS:focus_circuit_id::VARCHAR, '') = ''
       AND ROW_NUMBER() OVER (
           PARTITION BY ENTITY_ID, IFF(COALESCE(MC_SECTIONS:focus_circuit_id::VARCHAR, '') = '', 0, 1)
           ORDER BY COALESCE(TICK_END_UTC, CREATED_AT_UTC) DESC, CREATED_AT_UTC DESC, VERDICT_ID DESC
       ) = 1
   )
"""
CITRIX_SUMMARY_SQL = f"""
SELECT HOUR_UTC, USER_CONNECTION_FAILURES, ATTEMPTS_TOTAL, HOUR_AVG_LOGON_SEC,
    TOTAL_SESSIONS_CONNECTED, AVG_LOGON_SEC, TOTAL_USER_FAILURES, TOTAL_FAILURES_4H, AS_OF_UTC
FROM {SOURCE}.V_NETOPS_CITRIX_SUMMARY_4H
ORDER BY HOUR_UTC ASC
"""
SITE_DOMAIN_CHIPS_SQL = f"""
SELECT SITE_CODE, WAN_STATE, LAN_STATE, WIFI_STATE, CITRIX_STATE, TEAMS_STATE, SYNTH_STATE, MAINT_STATE,
    WAN_MAX_UTIL_PCT, CITRIX_SESSIONS, CITRIX_FAILURES_1H, CITRIX_AVG_LOGON_SEC
FROM {SOURCE}.V_NETOPS_SITE_DOMAIN_CHIPS_CURRENT
"""
OBSERVE_AI_SRE_EVENTS_SQL = f"""
SELECT EVENT_KEY, CHAT_ID, EVENT_TIME_UTC, ENTITY_ID, SITE_CODE, EDGE_NAME,
    ALARM_ID, MONITOR_ID, MONITOR_NAME, SEVERITY, ACTOR_KIND, OPERATION,
    MODEL_ID, TOTAL_TOKENS, TOTAL_CREDITS, OBSERVE_ALERT_URL, OBSERVE_CHAT_URL,
    OBSERVE_SRE_SUMMARY, OBSERVE_SRE_OUTCOME,
    LOADED_AT_UTC
FROM {SOURCE}.QOE_OBSERVE_AI_SRE_EVENT
WHERE EVENT_TIME_UTC >= DATEADD('hour', -24, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
  AND (
      ENTITY_ID IS NOT NULL
      OR (ACTOR_KIND = 'OBSERVE_AI_MONITOR_ALARM' AND SITE_CODE = 'FLEET')
  )
  AND ACTOR_KIND = 'OBSERVE_AI_MONITOR_ALARM'
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY COALESCE(NULLIF(ENTITY_ID, ''), NULLIF(SITE_CODE, ''), EVENT_KEY)
    ORDER BY EVENT_TIME_UTC DESC, LOADED_AT_UTC DESC, EVENT_KEY DESC
) <= 5
"""
SNAPSHOT_FRESHNESS_MINUTES = 12
FAST_META_SQL = f"""
SELECT GENERATION_ID, FRAME_ID, SOURCE_AS_OF_UTC, REFRESHED_AT_UTC,
    (REFRESHED_AT_UTC >= DATEADD('minute', -{SNAPSHOT_FRESHNESS_MINUTES}, CURRENT_TIMESTAMP())) AS IS_FRESH,
    COALESCE(SNAP_SCHEMA_VERSION, 1) AS SNAP_SCHEMA_VERSION
FROM {SOURCE}.NETOPS_SNAP_META
LIMIT 1
"""
FAST_META_LEGACY_SQL = f"""
SELECT GENERATION_ID, FRAME_ID, SOURCE_AS_OF_UTC, REFRESHED_AT_UTC,
    (REFRESHED_AT_UTC >= DATEADD('minute', -{SNAPSHOT_FRESHNESS_MINUTES}, CURRENT_TIMESTAMP())) AS IS_FRESH
FROM {SOURCE}.NETOPS_SNAP_META
LIMIT 1
"""
FAST_GEN_STATUS_SQL = f"""
SELECT GENERATION_ID, FRAME_ID, ROLLUP_ROWS, COALESCE(SNAP_SCHEMA_VERSION, 1) AS SNAP_SCHEMA_VERSION
FROM {SOURCE}.NETOPS_SNAP_GENERATIONS
WHERE GENERATION_ID = ?
  AND STATUS = 'PUBLISHED'
LIMIT 1
"""
FAST_GEN_STATUS_LEGACY_SQL = f"""
SELECT GENERATION_ID, FRAME_ID, ROLLUP_ROWS
FROM {SOURCE}.NETOPS_SNAP_GENERATIONS
WHERE GENERATION_ID = ?
  AND STATUS = 'PUBLISHED'
LIMIT 1
"""
FAST_GEN_ACTIVE_COUNT_SQL = f"""
SELECT COUNT(*) AS CNT
FROM {SOURCE}.NETOPS_SNAP_GENERATIONS
WHERE GENERATION_ID = ?
  AND STATUS = 'PUBLISHED'
"""
FAST_ROLLUP_SQL = f"SELECT * FROM {SOURCE}.NETOPS_SNAP_SITE_ROLLUP_CURRENT WHERE SNAP_GEN_ID = ? ORDER BY ENTITY_ID"
FAST_STREAM_RUN_SQL = f"""
SELECT ENTITY_ID, STREAM_KEY, STREAM_SCORE, MIN(BUCKET_UTC) AS RUN_START_UTC, COUNT(*) AS RUN_LENGTH
FROM (
    SELECT ENTITY_ID, STREAM_KEY, BUCKET_UTC, ROUND(STREAM_SCORE, 2) AS STREAM_SCORE,
           DATEDIFF('minute', '1970-01-01'::TIMESTAMP_NTZ, BUCKET_UTC) / {BUCKET_MINUTES}
           - ROW_NUMBER() OVER (
               PARTITION BY ENTITY_ID, STREAM_KEY, ROUND(STREAM_SCORE, 2) ORDER BY BUCKET_UTC
           ) AS RUN_ID
    FROM {SOURCE}.NETOPS_SNAP_SITE_STREAM_12H
    WHERE SNAP_GEN_ID = ?
)
GROUP BY ENTITY_ID, STREAM_KEY, STREAM_SCORE, RUN_ID
ORDER BY ENTITY_ID, STREAM_KEY, RUN_START_UTC
"""
FAST_CIRCUIT_SQL = f"""
SELECT L.ENTITY_ID, L.EDGE_ID, L.LINK_ID, L.LINK_KEY, L.LINK_ROLE, L.LINK_STATE, L.LATENCY_P95_MS, L.JITTER_P95_MS,
    L.LOSS_PKTS_P95, L.LOSS_PCT, L.MAX_UTIL_PCT, L.LINK_QUALITY_SCORE, L.TICK_END_UTC, L.IS_DISMISSED,
    L.PHYSICAL_SITE_CODE
FROM {SOURCE}.NETOPS_SNAP_SDWAN_LINK_24H L
CROSS JOIN (
    SELECT MAX(AS_OF_UTC) AS SOURCE_AS_OF_UTC
    FROM {SOURCE}.NETOPS_SNAP_SITE_ROLLUP_CURRENT
    WHERE SNAP_GEN_ID = ?
) F
WHERE L.SNAP_GEN_ID = ?
  AND L.TICK_END_UTC > DATEADD('minute', -15, F.SOURCE_AS_OF_UTC)
QUALIFY L.TICK_END_UTC = MAX(L.TICK_END_UTC) OVER (PARTITION BY L.ENTITY_ID)
ORDER BY L.ENTITY_ID, IFF(L.LINK_ROLE = 'PRIMARY', 0, 1), L.LINK_ID
"""
FAST_EDGE_INVENTORY_SQL = f"""
SELECT ENTITY_ID, SITE_CODE, EDGE_ID, EDGE_NAME, EDGE_IP, MODEL_NUMBER, EDGE_STATE, HA_STATE
FROM {SOURCE}.NETOPS_SNAP_EDGE_INVENTORY
WHERE SNAP_GEN_ID = ?
"""
FAST_LINK_TRANSITIONS_SQL = f"""
SELECT ENTITY_ID, LINK_ID, EDGE_NAME, INTERFACE, EVENT_UTC, EVENT_TYPE, LOADED_AT_UTC
FROM {SOURCE}.NETOPS_SNAP_LINK_TRANSITIONS_7D
WHERE SNAP_GEN_ID = ?
"""
FAST_SOLARWINDS_SITE_SQL = f"""
SELECT SITE_CODE, SW_MANAGED_NODES, SW_KNOWN_MANAGED_NODES, SW_NODES_UNKNOWN_STATUS,
    SW_NODES_DOWN, SW_NODES_CRITICAL, SW_NODES_WARNING, SW_NODES_SNMP_FAIL,
    SW_INTERFACES_TOTAL, SW_INTERFACES_DOWN, SW_UPLINKS_DOWN,
    SW_HIGH_UTIL_INTERFACES, SW_MAX_UTIL_PCT, SW_BGP_OSPF_ISSUES_1H,
    SW_ACTIVE_ALERTS_1H, SYSLOG_CRITICAL_EVENTS_15M, LAN_SOLARWINDS_STATUS, SW_NODE_AS_OF_UTC
FROM {SOURCE}.NETOPS_SNAP_SOLARWINDS_SITE_CURRENT
WHERE SNAP_GEN_ID = ?
"""
FAST_SERVICENOW_INCIDENTS_SQL = f"""
SELECT NUMBER, STATE, IS_ACTIVE, SOURCE, SHORT_DESCRIPTION, DESCRIPTION_TEXT, WORK_NOTES_TEXT,
    CMDB_CI_NAME, VENDOR_TICKET, CIRCUIT_REF, UPDATED_UTC
FROM {SOURCE}.NETOPS_SNAP_SERVICENOW_INCIDENTS_14D
WHERE SNAP_GEN_ID = ?
"""
FAST_SERVICENOW_CHANGES_SQL = f"""
SELECT NUMBER, STATE, WINDOW_STATE, VENDOR, VENDOR_CHANGE_NUMBER, SHORT_DESCRIPTION,
    DESCRIPTION_TEXT, START_UTC, END_UTC, UPDATED_UTC, SITE_CODE
FROM {SOURCE}.NETOPS_SNAP_SERVICENOW_CHANGES_WINDOW
WHERE SNAP_GEN_ID = ?
"""
FAST_DATAVERSE_TICKETS_SQL = f"""
SELECT ADO_WORK_ITEM_ID, SNOW_NUMBER, VENDOR_TICKET, SLA_AGE_DAYS, ESCALATED, ACKNOWLEDGED_BY,
    ACKNOWLEDGED_UTC, TICKET_TYPE, IS_ACTIVE, LOADED_AT_UTC
FROM {SOURCE}.NETOPS_SNAP_DATAVERSE_VENDOR_TICKETS
WHERE SNAP_GEN_ID = ?
"""
FAST_CTS_DISMISSALS_SQL = f"""
SELECT SITE_CODE, CIRCUIT_REF, REASON, NOTE, DISMISSED_BY, DISMISSED_UTC, IS_ACTIVE, LOADED_AT_UTC
FROM {SOURCE}.NETOPS_SNAP_CTS_DISMISSALS
WHERE SNAP_GEN_ID = ?
"""
ONDEMAND_AI_VERDICTS_SQL = f"""
SELECT VERDICT_ID, ENTITY_ID, DISPLAY_NAME, TICK_END_UTC, TRIGGER_RULE, VERDICT_CLASS,
    IS_ACTIONABLE_INCIDENT, CONFIDENCE, PRIMARY_COMPONENT,
    ROOT_CAUSE_SUMMARY, RECOMMENDED_ACTION, MC_SECTIONS, FOCUS_CIRCUIT_ID, MODEL_ID, CREATED_AT_UTC
FROM {SOURCE}.MC_ONDEMAND_VERDICT_OVERLAY
WHERE CREATED_AT_UTC >= DATEADD('minute', -30, SYSDATE())
"""
VERDICT_DETAIL_DIRECT_SQL = f"""
SELECT v.VERDICT_ID, v.ENTITY_ID, v.DISPLAY_NAME, v.TICK_END_UTC, v.TRIGGER_RULE, v.VERDICT_CLASS,
    v.IS_ACTIONABLE_INCIDENT, v.CONFIDENCE, v.PRIMARY_COMPONENT,
    {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(v.ROOT_CAUSE_SUMMARY) AS ROOT_CAUSE_SUMMARY,
    {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(v.RECOMMENDED_ACTION) AS RECOMMENDED_ACTION,
    IFF(v.CORROBORATING_EVIDENCE IS NULL, NULL,
        {SOURCE}.FN_MC_SCRUB_VARIANT(v.CORROBORATING_EVIDENCE)) AS CORROBORATING_EVIDENCE,
    IFF(v.CONTRADICTING_EVIDENCE IS NULL, NULL,
        {SOURCE}.FN_MC_SCRUB_VARIANT(v.CONTRADICTING_EVIDENCE)) AS CONTRADICTING_EVIDENCE,
    IFF(v.LINKED_TICKETS IS NULL, NULL, {SOURCE}.FN_MC_SCRUB_VARIANT(v.LINKED_TICKETS)) AS LINKED_TICKETS,
    v.OBSERVE_OPAL_CHECKED,
    IFF(v.MC_SECTIONS IS NULL, NULL, {SOURCE}.FN_MC_SCRUB_VARIANT(v.MC_SECTIONS)) AS MC_SECTIONS,
    v.MODEL_ID, v.CREATED_AT_UTC
FROM {SOURCE}.QOE_AI_INVESTIGATION_VERDICT v
WHERE v.VERDICT_ID = ?
  AND NOT COALESCE(v.IS_SYNTHETIC, FALSE)
LIMIT 1
"""
VERDICT_DETAIL_SQL = f"""
WITH fresh_snap AS (
    SELECT GENERATION_ID
    FROM {SOURCE}.NETOPS_SNAP_META
    WHERE REFRESHED_AT_UTC >= DATEADD('minute', -12, CURRENT_TIMESTAMP())
    LIMIT 1
),
canonical_24h AS (
    SELECT c.VERDICT_ID
    FROM {SOURCE}.QOE_AI_INVESTIGATION_VERDICT c
    WHERE NOT COALESCE(c.IS_SYNTHETIC, FALSE)
      AND c.CREATED_AT_UTC >= DATEADD('hour', -24, SYSDATE())
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY c.ENTITY_ID
        ORDER BY COALESCE(c.TICK_END_UTC, c.CREATED_AT_UTC) DESC, c.CREATED_AT_UTC DESC, c.VERDICT_ID DESC
    ) <= 5
       OR (
           COALESCE(c.MC_SECTIONS:focus_circuit_id::VARCHAR, '') = ''
           AND ROW_NUMBER() OVER (
               PARTITION BY c.ENTITY_ID, IFF(COALESCE(c.MC_SECTIONS:focus_circuit_id::VARCHAR, '') = '', 0, 1)
               ORDER BY COALESCE(c.TICK_END_UTC, c.CREATED_AT_UTC) DESC, c.CREATED_AT_UTC DESC, c.VERDICT_ID DESC
           ) = 1
       )
),
eligible_ids AS (
    SELECT s.VERDICT_ID
    FROM {SOURCE}.NETOPS_SNAP_AI_VERDICTS_24H s
    JOIN fresh_snap f ON f.GENERATION_ID = s.SNAP_GEN_ID
    UNION
    SELECT o.VERDICT_ID
    FROM {SOURCE}.MC_ONDEMAND_VERDICT_OVERLAY o
    WHERE o.CREATED_AT_UTC >= DATEADD('hour', -2, SYSDATE())
    UNION
    SELECT c.VERDICT_ID
    FROM canonical_24h c
)
SELECT v.VERDICT_ID, v.ENTITY_ID, v.DISPLAY_NAME, v.TICK_END_UTC, v.TRIGGER_RULE, v.VERDICT_CLASS,
    v.IS_ACTIONABLE_INCIDENT, v.CONFIDENCE, v.PRIMARY_COMPONENT,
    {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(v.ROOT_CAUSE_SUMMARY) AS ROOT_CAUSE_SUMMARY,
    {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(v.RECOMMENDED_ACTION) AS RECOMMENDED_ACTION,
    IFF(v.CORROBORATING_EVIDENCE IS NULL, NULL,
        {SOURCE}.FN_MC_SCRUB_VARIANT(v.CORROBORATING_EVIDENCE)) AS CORROBORATING_EVIDENCE,
    IFF(v.CONTRADICTING_EVIDENCE IS NULL, NULL,
        {SOURCE}.FN_MC_SCRUB_VARIANT(v.CONTRADICTING_EVIDENCE)) AS CONTRADICTING_EVIDENCE,
    IFF(v.LINKED_TICKETS IS NULL, NULL, {SOURCE}.FN_MC_SCRUB_VARIANT(v.LINKED_TICKETS)) AS LINKED_TICKETS,
    v.OBSERVE_OPAL_CHECKED,
    IFF(v.MC_SECTIONS IS NULL, NULL, {SOURCE}.FN_MC_SCRUB_VARIANT(v.MC_SECTIONS)) AS MC_SECTIONS,
    v.MODEL_ID, v.CREATED_AT_UTC
FROM {SOURCE}.QOE_AI_INVESTIGATION_VERDICT v
JOIN eligible_ids e ON e.VERDICT_ID = v.VERDICT_ID
WHERE v.VERDICT_ID = ?
  AND NOT COALESCE(v.IS_SYNTHETIC, FALSE)
LIMIT 1
"""
FAST_AI_VERDICTS_SQL = f"""
SELECT VERDICT_ID, ENTITY_ID, DISPLAY_NAME, TICK_END_UTC, TRIGGER_RULE, VERDICT_CLASS,
    IS_ACTIONABLE_INCIDENT, CONFIDENCE, PRIMARY_COMPONENT,
    ROOT_CAUSE_SUMMARY, RECOMMENDED_ACTION, MC_SECTIONS, MODEL_ID, CREATED_AT_UTC
FROM {SOURCE}.NETOPS_SNAP_AI_VERDICTS_24H
WHERE SNAP_GEN_ID = ?
"""
FAST_CITRIX_SUMMARY_SQL = f"""
SELECT HOUR_UTC, USER_CONNECTION_FAILURES, ATTEMPTS_TOTAL, HOUR_AVG_LOGON_SEC,
    TOTAL_SESSIONS_CONNECTED, AVG_LOGON_SEC, TOTAL_USER_FAILURES, TOTAL_FAILURES_4H, AS_OF_UTC
FROM {SOURCE}.NETOPS_SNAP_CITRIX_SUMMARY_4H
WHERE SNAP_GEN_ID = ?
ORDER BY HOUR_UTC ASC
"""
FAST_SITE_DOMAIN_CHIPS_SQL = f"""
SELECT SITE_CODE, WAN_STATE, LAN_STATE, WIFI_STATE, CITRIX_STATE, TEAMS_STATE, SYNTH_STATE, MAINT_STATE,
    WAN_MAX_UTIL_PCT, CITRIX_SESSIONS, CITRIX_FAILURES_1H, CITRIX_AVG_LOGON_SEC
FROM {SOURCE}.NETOPS_SNAP_SITE_DOMAIN_CHIPS_CURRENT
WHERE SNAP_GEN_ID = ?
"""
# Illustrative carrier suffixes — customize for your contracted ISPs.
CARRIER_SUFFIX_RE = re.compile(r"(?:chtr|twcc|lumn|ctl|vz|vzb|att|cmct|carriera|carrierb)$")
SITE_CODE_RE = re.compile(r"(?<![A-Z0-9])([A-Z]{2}[A-Z0-9]{5})(?![A-Z0-9])")
REF_TAIL_SITE_RE = re.compile(r"Ref#[A-Z0-9]{10,36}([A-Z]{2}[A-Z0-9]{5})\b", re.I)
DEVICE_HOST_RE = re.compile(r"\b([A-Z]{2}[A-Z0-9]{5}-[A-Z0-9-]{2,16}-[A-Z0-9]{2,6})\b", re.I)
CIRCUIT_EXTRACT_PATTERNS = (
    re.compile(r"\b\d{1,3}\.[A-Z0-9]{3,6}\.[A-Z0-9]{5,12}(?:\.[A-Z0-9.]{0,12})?\b", re.I),
    re.compile(r"\b\d{2}[A-Z]\d[A-Z]{2}\d{5,8}[A-Z]{2,6}\b", re.I),
    re.compile(r"\b[A-Z]{2,4}/[A-Z0-9]{3,6}/\d{4,10}/[A-Z0-9]{2,6}\b", re.I),
    re.compile(r"\bBWAN/[A-Z0-9./_-]{4,28}\b", re.I),
    re.compile(r"\bKIT[A-Z0-9]{6,18}\b", re.I),
    re.compile(r"\b8901\d{14,18}\b"),
    re.compile(r"\b[A-Z]{4}\.?\d{5,8}\.{0,2}(?:ATT|ATI|BRD|CHTR|LUMN|CTL|VZ|VZB)?\b", re.I),
    re.compile(r"\bPRO[A-Z]{4}\d{3,6}\b", re.I),
    re.compile(r"\b\d{9,11}\b"),
)
NON_CIRCUIT_TOKENS = frozenset({
    "missing", "starlink", "attwireless", "cellular", "dia", "mpls", "broadband",
    "iccid", "nd", "unknown", "none", "tbd", "na", "pending", "firstnet", "verizon",
    "cradlepoint", "satellite", "wireless", "backup",
})
# Illustrative carrier patterns — customize for your contracted ISPs.
CARRIER_PATTERNS = (
    ("spectrum", re.compile(r"\b(?:spectrum|charter|twc|twcc|chtr)\b", re.I)),
    ("lumen", re.compile(r"\b(?:lumen|centurylink|level\s*3|lumn|ctl)\b", re.I)),
    ("att", re.compile(r"\b(?:at&t|att|firstnet)\b", re.I)),
    ("comcast", re.compile(r"\b(?:comcast|comcastcable|xfinity|cmct)\b", re.I)),
    ("verizon", re.compile(r"\b(?:verizon|vzb|vzw|fios)\b", re.I)),
    ("frontier", re.compile(r"\bfrontier\b", re.I)),
    ("cox", re.compile(r"\bcox\b", re.I)),
    ("starlink", re.compile(r"\bstarlink\b", re.I)),
    ("tmobile", re.compile(r"\b(?:t-?mobile)\b", re.I)),
    ("carrier_a", re.compile(r"\bcarrier[\s_-]*a\b", re.I)),
    ("carrier_b", re.compile(r"\bcarrier[\s_-]*b\b", re.I)),
)
CIRCUIT_TYPE_PATTERNS = (
    ("dia", re.compile(r"\b(?:dia|dedicated\s+internet|edi|adi)\b", re.I)),
    ("mpls", re.compile(r"\bmpls\b", re.I)),
    ("broadband", re.compile(r"\b(?:broadband|cable|coax|dsl|fios|biz\s+internet)\b", re.I)),
    ("cellular", re.compile(r"\b(?:cellular|firstnet|cradlepoint|5g|lte|wireless\s+backup)\b", re.I)),
    ("starlink", re.compile(r"\b(?:starlink|satellite)\b", re.I)),
)
CELLULAR_WORK_RE = re.compile(
    r"\b(?:cellular|cradlepoint|firstnet|starlink|5g|lte|wireless\s+backup)\b",
    re.I,
)
NEW_CIRCUIT_ORDER_RE = re.compile(r"\bnew\s+circuit\s+order\s+request\b", re.I)
# Illustrative program subtask exclusions — customize to your deployment.
BOILERPLATE_PROGRAM_SUBTASK_RE = re.compile(
    r"(?:old\s+cradlepoint|recover\s+cradlepoint|new\s+cradlepoint|"
    r"starlink\s+line-of-site|landlord\s+approval|owner\s+approval|"
    r"site\s+survey|order\s*&\s*shipment|install\s+plan\s*&\s*scheduling|"
    r"installation\s*(?:and|&)\s*set-up\s*\|\s*starlink|"
    r"vehicle\s+network\s+standardization)",
    re.I,
)
TEAM_BY_AREA_LEAF = {
    "network edge and authorization": "WAN",
    "circuit asset management": "CARRIER",
    "site engineering and operations": "FIELD",
    "netops": "MC",
}
CANONICAL_AREA_BY_TEAM = {
    "WAN": "Network Edge and Authorization",
    "CARRIER": "Circuit Asset Management",
    "FIELD": "Site Engineering and Operations",
    "MC": "NetOps",
}
CANONICAL_CATEGORIES = {
    "OUTAGE_TICKET": "OUTAGE_TICKET",
    "DECOMMISSION": "DECOMMISSION",
    "DECOM": "DECOMMISSION",
    "TEST_AND_TURN_UP": "TEST_AND_TURN_UP",
    "TURN_UP": "TEST_AND_TURN_UP",
    "PROVISIONING": "PROVISIONING",
    "NETWORK_STORY": "NETWORK_STORY",
    "SITE_OPS": "NETWORK_STORY",
    "CIRCUIT_ASSET": "NETWORK_STORY",
}
PRIORITY_CATEGORIES = frozenset({"OUTAGE_TICKET", "DECOMMISSION", "TEST_AND_TURN_UP", "PROVISIONING"})
RECENT_STORY_DAYS = 180
MAX_SITE_NETWORK_STORIES = 8
MAX_MEMBER_NETWORK_STORIES = 3
MAX_CLOSED_STORIES_PER_SITE = 1
MAX_CLOSED_INCIDENTS_PER_SITE = 2
MAX_RECENT_CHANGES_PER_SITE = 1
MAX_TITLE_CHARS = 140
MAX_COMMENT_CHARS = 220
WIRE_BUDGET_TARGET_BYTES = 1_680_000
LINK_EVENT_TYPES = (
    "LINK_DEAD", "LINK_ALIVE", "EDGE_PHYSICAL_LINK_DOWN", "EDGE_PHYSICAL_LINK_UP",
    "EDGE_INTERFACE_DOWN", "EDGE_INTERFACE_UP",
)
FLAP_LOOKBACK_HOURS = 168
FLAP_PRIORITY_HOURS = 24
MIN_FLAP_TRANSITIONS = 3
MAX_FLAP_CIRCUITS = 100
MAX_FLAP_EVENTS_PER_CIRCUIT = 64
MAX_FLAP_EVENTS_TOTAL = 1_000
MAX_INTERFACE_CHARS = 8
MAX_DATAVERSE_TICKETS = 90
MAX_ACK_BY_CHARS = 24
MAX_TICKET_TYPE_CHARS = 16
MAX_VENDOR_TICKET_CHARS = 24
MAX_DISMISSALS = 50
MAX_DISMISSAL_REF_CHARS = 32
MAX_DISMISSAL_REASON_CHARS = 16
MAX_DISMISSAL_BY_CHARS = 24
MAX_DISMISSAL_NOTE_CHARS = 60


class PublishedFrameChanged(RuntimeError):
    pass


def worst_status(statuses):
    present = set(statuses)
    return next((status for status in SEVERITY_ORDER if status in present), "NO_DATA")


def wan_status(status_by_stream):
    return worst_status(status_by_stream.get(key) for key in WAN_STREAMS)


def cellular_backup_status(link_profile, wan_connectivity_score, link_counts):
    if link_profile != "DUAL_CIRCUIT":
        return "NO_DATA"
    active = link_counts.get("cellular_links_active") or 0
    if wan_connectivity_score is not None and wan_connectivity_score < THRESHOLDS["green_min"] and active:
        return "FAILOVER_ACTIVE"
    if active or link_counts.get("cellular_links_standby"):
        return "STANDBY"
    if link_counts.get("cellular_links_down"):
        return "BACKUP_DOWN"
    return "NO_DATA"


def is_velo_masking(status_by_stream):
    return (
        status_by_stream.get("WAN_LINK_QUALITY") in ("RED", "YELLOW")
        and status_by_stream.get("WAN_VELO_SDN") == "GREEN"
    )


def json_safe(value):
    if isinstance(value, dict):
        return {key: json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(item) for item in value]
    if isinstance(value, datetime):
        timestamp = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
        return timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        value = float(value)
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def utc_timestamp(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()


def compact_iso_utc(value):
    cleaned = clean_str(value)
    if not cleaned:
        return None
    try:
        return datetime.fromtimestamp(utc_timestamp(cleaned), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return cleaned


def latest_bucket_timestamp(as_of_utc):
    bucket_seconds = BUCKET_MINUTES * 60
    return utc_timestamp(as_of_utc) // bucket_seconds * bucket_seconds


def compact_run(anchor, run_start_utc, run_length, score):
    bucket_seconds = BUCKET_MINUTES * 60
    first = int((utc_timestamp(run_start_utc) - anchor) // bucket_seconds) + BUCKET_COUNT - 1
    last = first + int(run_length) - 1
    first, last = max(first, 0), min(last, BUCKET_COUNT - 1)
    if first > last:
        return None
    rounded_score = round(score, 2)
    return [first, rounded_score] if first == last else [first, rounded_score, last - first + 1]


def rounded(value, digits=2):
    return round(value, digits) if isinstance(value, (int, float)) and not isinstance(value, bool) else value


def omit_empty(mapping):
    return {key: value for key, value in mapping.items() if value is not None and value != "" and value != []}


def clean_str(value):
    if value is None:
        return None
    stripped = str(value).strip()
    return stripped or None


def to_bool(val):
    if isinstance(val, str):
        return val.strip().lower() in {"true", "1", "yes", "y"}
    return bool(val)


def scrub_sre_text(value):
    cleaned = clean_str(value)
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
    cleaned = re.sub(r"(?:\+?1[-.\s]?)?(?:\(\d{3}\)|\b\d{3})[-.\s]?\d{3}[-.\s]?\d{4}\b", "[REDACTED_PHONE]", cleaned)
    cleaned = re.sub(r"(?i)\bbearer\s+(?:\d+\s+)?\S+", "Bearer [REDACTED_TOKEN]", cleaned)
    cleaned = re.sub(
        r"(?i)\b(?:api[\s_-]?key|access[\s_-]?token|token|secret|password|passwd|pwd|passcode|passphrase|bearer)\s*[:=]\s*\S+",
        "[REDACTED_TOKEN]",
        cleaned,
    )
    cleaned = re.sub(r"\b(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)\b", "[REDACTED_IP]", cleaned)
    return cleaned


def clip_text(value, limit):
    cleaned = clean_str(value)
    if not cleaned:
        return None
    collapsed = re.sub(r"\s+", " ", cleaned)
    return collapsed if len(collapsed) <= limit else collapsed[: limit - 1].rstrip() + "…"


_WS_RE = re.compile(r"\s+")
_PIPE_WS_RE = re.compile(r"\s*\|\s*")
_CIRCUIT_PREFIX_RE = re.compile(r"^(?:iccid|att\s*cid|cid|kit\s*#)\s*[:#-]?\s*", re.I)
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]")
_DATE_TOKEN_RE = re.compile(r"20\d{6,14}")
_IPV4_RE = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
_URL_RE = re.compile(r"https?://\S+")
_EXTRACT_NOISE_RE = re.compile(
    r"\bRef#[A-Z0-9]+\b|\b(?:INC|CHG|PRB|REQ|RITM|SCTASK|AB#?)\d{5,10}\b"
    r"|\b(?:\d{1,3}\.){3}\d{1,3}\b|\(?\b\d{3}\)?[-.\s]\d{3}[-.\s]\d{4}\b",
    re.I,
)


def normalize_link_id(value):
    return _WS_RE.sub(" ", _PIPE_WS_RE.sub(" | ", str(value or ""))).strip().lower()


def normalize_circuit_token(value):
    cleaned = _CIRCUIT_PREFIX_RE.sub("", str(value or "").strip())
    token = _NON_ALNUM_RE.sub("", cleaned.lower())
    if len(token) < 5 or not any(ch.isdigit() for ch in token) or token in NON_CIRCUIT_TOKENS:
        return None
    if _DATE_TOKEN_RE.fullmatch(token):
        return None
    return token


def extract_circuit_strings(text):
    if not text:
        return []
    cleaned = _EXTRACT_NOISE_RE.sub(" ", _URL_RE.sub(" ", str(text)))
    matches = []
    for pattern in CIRCUIT_EXTRACT_PATTERNS:
        for found in pattern.findall(cleaned):
            candidate = found.strip().strip(".")
            if DEVICE_HOST_RE.fullmatch(candidate):
                continue
            if normalize_circuit_token(candidate):
                matches.append(candidate)
    return matches


@lru_cache(maxsize=8192)
def _core_circuit_tokens_cached(text):
    candidates = set()
    if "|" in text:
        parts = [part.strip() for part in text.split("|") if part.strip()]
        for part in parts[-2:]:
            if not DEVICE_HOST_RE.search(part):
                token = normalize_circuit_token(part)
                if token:
                    candidates.add(token)
    else:
        stripped_host = DEVICE_HOST_RE.sub(" ", text)
        stripped_ip = _IPV4_RE.sub(" ", stripped_host)
        if len(text) <= 48 and not DEVICE_HOST_RE.search(text) and not _WS_RE.search(stripped_ip.strip()):
            token = normalize_circuit_token(stripped_ip)
            if token:
                candidates.add(token)
    for extracted in extract_circuit_strings(text):
        token = normalize_circuit_token(extracted)
        if token:
            candidates.add(token)
    expanded = set(candidates)
    for token in candidates:
        stripped = CARRIER_SUFFIX_RE.sub("", token)
        if len(stripped) >= 6 and any(ch.isdigit() for ch in stripped):
            expanded.add(stripped)
    return frozenset(expanded)


def core_circuit_tokens(raw):
    if not raw:
        return set()
    text = str(raw).strip()
    if not text:
        return set()
    return set(_core_circuit_tokens_cached(text))


def extract_device_name(text):
    if not text:
        return None
    for match in DEVICE_HOST_RE.finditer(str(text)):
        device = match.group(1).upper()
        if not re.search(r"-SD\d{1,3}$", device):
            return device
    return None


def extract_site_codes(text):
    if not text:
        return []
    upper = str(text).upper()
    found = list(SITE_CODE_RE.findall(upper))
    found.extend(m.upper() for m in REF_TAIL_SITE_RE.findall(upper))
    return found


def detect_carriers(text):
    if not text:
        return set()
    raw = str(text)
    return {name for name, pattern in CARRIER_PATTERNS if pattern.search(raw)}


def detect_circuit_types(text):
    if not text:
        return set()
    raw = str(text)
    return {name for name, pattern in CIRCUIT_TYPE_PATTERNS if pattern.search(raw)}


def is_cellular_circuit(circuit):
    link_id = str(circuit.get("link_id") or "")
    return circuit.get("link_role") == "CELLULAR_BACKUP" or bool(CELLULAR_WORK_RE.search(link_id))


def is_starlink_circuit(circuit):
    return "starlink" in str(circuit.get("link_id") or "").lower()


def derive_team_short(area_path, team_short=None):
    cleaned = clean_str(team_short)
    if cleaned and cleaned != "OTHER":
        return cleaned
    area = clean_str(area_path) or ""
    for segment in reversed([part.strip() for part in area.split("\\") if part.strip()]):
        low = segment.lower()
        for prefix, code in TEAM_BY_AREA_LEAF.items():
            if low.startswith(prefix):
                return code
    leaf = area.rsplit("\\", 1)[-1].strip()
    return leaf or None


def normalize_category(category):
    cleaned = (clean_str(category) or "").upper()
    return CANONICAL_CATEGORIES.get(cleaned, "NETWORK_STORY")


def max_timestamp(values):
    valid = [compact_iso_utc(value) for value in values if clean_str(value)]
    return max(valid) if valid else None


def correlate(site, ref=None, text="", tags="", category="", incident_link_id=None, *,
              title="", incident_circuit_map=None, incident_number=None):
    circuits = site.get("circuits") or []
    ref_str = clean_str(ref) or ""
    title_str = str(title or "")
    text_str = str(text or "")
    if isinstance(tags, (list, tuple, set)):
        tags_str = " ".join(str(item) for item in tags if item)
    else:
        tags_str = str(tags or "")
    cat_norm = normalize_category(category) if category else ""
    resolved_inc_link = clean_str(incident_link_id)
    if not resolved_inc_link and incident_number and incident_circuit_map:
        resolved_inc_link = incident_circuit_map.get(str(incident_number).strip().upper())

    norm_to_link = {}
    token_to_links = {}
    for circuit in circuits:
        link_id = circuit.get("link_id")
        if not link_id:
            continue
        norm_to_link[normalize_link_id(link_id)] = link_id
        for token in core_circuit_tokens(link_id):
            token_to_links.setdefault(token, set()).add(link_id)

    if ref_str:
        exact = norm_to_link.get(normalize_link_id(ref_str))
        if exact:
            return {"scope": "CIRCUIT", "link_id": exact}

    ref_tokens = core_circuit_tokens(ref_str)
    for token in sorted(ref_tokens, key=len, reverse=True):
        matched_links = token_to_links.get(token)
        if matched_links and len(matched_links) == 1:
            return {"scope": "CIRCUIT", "link_id": next(iter(matched_links))}

    full_body = " ".join(part for part in (title_str, text_str) if part)
    body_tokens = core_circuit_tokens(full_body)
    for token in sorted(body_tokens, key=len, reverse=True):
        matched_links = token_to_links.get(token)
        if matched_links and len(matched_links) == 1:
            return {"scope": "CIRCUIT", "link_id": next(iter(matched_links))}

    if resolved_inc_link:
        exact_inc = norm_to_link.get(normalize_link_id(resolved_inc_link))
        if exact_inc:
            return {"scope": "CIRCUIT", "link_id": exact_inc}
        for token in sorted(core_circuit_tokens(resolved_inc_link), key=len, reverse=True):
            matched_links = token_to_links.get(token)
            if matched_links and len(matched_links) == 1:
                return {"scope": "CIRCUIT", "link_id": next(iter(matched_links))}

    device = extract_device_name(ref_str) or extract_device_name(title_str) or extract_device_name(text_str)
    ref_is_edge_host = bool(re.fullmatch(r"[A-Z]{2}[A-Z0-9]{5}-[A-Z0-9-]+-SD\d{1,3}", ref_str.strip(), re.I))
    if ref_tokens and not device and not ref_is_edge_host:
        return {"scope": "CIRCUIT_OFF_EDGE", "circuit_ref": ref_str}

    extracted_cids = extract_circuit_strings(full_body)
    if extracted_cids and not device:
        return {"scope": "CIRCUIT_OFF_EDGE", "circuit_ref": extracted_cids[0]}

    if resolved_inc_link and core_circuit_tokens(resolved_inc_link) and not extract_device_name(resolved_inc_link):
        return {"scope": "CIRCUIT_OFF_EDGE", "circuit_ref": resolved_inc_link}

    header_text = " ".join(part for part in (title_str, tags_str) if part)
    combined = " ".join(part for part in (ref_str, title_str, tags_str, text_str) if part)
    is_new_order = bool(NEW_CIRCUIT_ORDER_RE.search(combined)) or cat_norm == "PROVISIONING"

    if not is_new_order and circuits:
        fallback_scope = " ".join(part for part in (tags_str, text_str[:240]) if part)
        cellular_scope_text = header_text if title_str else fallback_scope
        if CELLULAR_WORK_RE.search(cellular_scope_text):
            if "starlink" in cellular_scope_text.lower():
                starlink_links = [c["link_id"] for c in circuits if is_starlink_circuit(c)]
                if len(starlink_links) == 1:
                    return {"scope": "CIRCUIT", "link_id": starlink_links[0]}
            cellular_links = [c["link_id"] for c in circuits if is_cellular_circuit(c)]
            if len(cellular_links) == 1:
                return {"scope": "CIRCUIT", "link_id": cellular_links[0]}

        item_carriers = detect_carriers(header_text) or detect_carriers(combined)
        item_types = detect_circuit_types(combined)
        if len(item_carriers) == 1:
            carrier = next(iter(item_carriers))
            carrier_matches = [c["link_id"] for c in circuits if carrier in detect_carriers(c.get("link_id"))]
            if len(carrier_matches) == 1:
                return {"scope": "CIRCUIT", "link_id": carrier_matches[0]}
            if len(carrier_matches) > 1 and len(item_types) == 1:
                ctype = next(iter(item_types))
                typed_matches = [lid for lid in carrier_matches if ctype in detect_circuit_types(lid)]
                if len(typed_matches) == 1:
                    return {"scope": "CIRCUIT", "link_id": typed_matches[0]}

    hub_code = str(site.get("site_code") or "").upper()
    members = {
        str(code).upper()
        for code in ((site.get("site_portal") or {}).get("campus_member_codes") or [])
        if code and str(code).upper() != hub_code
    }
    if members:
        for segment in (ref_str, title_str, tags_str, text_str):
            for code in extract_site_codes(segment):
                if code in members:
                    result = {"scope": "MEMBER", "site_code": code}
                    if device:
                        result["device"] = device
                    return result

    result = {"scope": "SITE"}
    if device:
        result["device"] = device
    return result


def _rounded_loss_pct(value):
    num = rounded(value, 8)
    if num is None:
        return None
    try:
        raw = float(value)
    except (TypeError, ValueError):
        raw = None
    if raw is not None and raw > 0.0 and num <= 0.0:
        return 0.00000001
    return num


def build_site(row):
    site = {key.lower(): row.get(key) for key in SITE_KEYS}
    statuses = {key: row.get(f"{key}_STATUS") or "NO_DATA" for key in STREAM_KEYS if key != "WAN_BACKUP_CELLULAR"}
    link_counts = {key.lower(): int(row.get(key) or 0) for key in LINK_COUNT_KEYS}
    backup_status = cellular_backup_status(site["link_profile"], row.get("WAN_CONNECTIVITY_SCORE"), link_counts)
    statuses["WAN_BACKUP_CELLULAR"] = backup_status
    current = {key: {"score": rounded(row.get(f"{key}_SCORE")), "status": statuses[key]} for key in STREAM_KEYS}
    current["WAN_BACKUP_CELLULAR"]["score"] = BACKUP_STATUS_SCORES.get(backup_status)
    ap_count = row.get("AP_DEVICE_COUNT")
    good_ap_count = row.get("AP_DEVICE_GOOD_HEALTH_COUNT")
    primary_wan_status = wan_status(statuses)
    site.update({
        "wan_status": primary_wan_status,
        "wireless_status": statuses["WIRELESS"],
        "overall_status": primary_wan_status,
        "cellular_backup_status": backup_status,
        "cellular_failover_active": backup_status == "FAILOVER_ACTIVE",
        "velo_masking_flag": is_velo_masking(statuses),
        "degraded_streams": [key for key in WAN_STREAMS if statuses[key] in ("RED", "YELLOW")],
        "link_counts": link_counts,
        "current": current,
        "streams": {key: [] for key in STREAM_KEYS},
        "circuits": [],
        "telemetry": {
            "ap_device_count": rounded(ap_count),
            "ap_device_good_health_count": rounded(good_ap_count),
            "ap_health_pct": (
                rounded(100 * good_ap_count / ap_count) if ap_count and good_ap_count is not None else None
            ),
            "wireless_client_count": rounded(row.get("WIRELESS_CLIENT_COUNT")),
            "wireless_client_health_pct": rounded(row.get("WIRELESS_CLIENT_HEALTH_PCT")),
            "edge_path_loss_pct": _rounded_loss_pct(row.get("EDGE_PATH_LOSS_PCT")),
            "edge_path_latency_ms": rounded(row.get("EDGE_PATH_LATENCY_MS"), 2),
            "edge_path_jitter_ms": rounded(row.get("EDGE_PATH_JITTER_MS"), 2),
            "edge_path_lost_pkts_15m": rounded(row.get("EDGE_PATH_LOST_PKTS_15M"), 0),
            "wan_max_util_pct": rounded(row.get("WAN_MAX_UTIL_PCT"), 1),
        },
        "solarwinds": {
            "status": clean_str(row.get("LAN_SOLARWINDS_STATUS")) or "UNMONITORED",
            "managed_nodes": int(row.get("SW_MANAGED_NODES") or 0),
            "known_managed_nodes": (
                int(row.get("SW_KNOWN_MANAGED_NODES"))
                if row.get("SW_KNOWN_MANAGED_NODES") is not None
                else None
            ),
            "nodes_unknown_status": (
                int(row.get("SW_NODES_UNKNOWN_STATUS"))
                if row.get("SW_NODES_UNKNOWN_STATUS") is not None
                else None
            ),
            "nodes_down": int(row.get("SW_NODES_DOWN") or 0),
            "uplinks_down": int(row.get("SW_UPLINKS_DOWN") or 0),
            "bgp_ospf_issues_1h": int(row.get("SW_BGP_OSPF_ISSUES_1H") or 0),
            "syslog_critical_15m": int(row.get("SYSLOG_CRITICAL_EVENTS_15M") or 0),
        },
    })
    return site


def has_12h_wan_dip(site):
    for key in WAN_STREAMS:
        for run in site["streams"].get(key, ()):
            if len(run) >= 2 and isinstance(run[1], (int, float)) and run[1] < THRESHOLDS["green_min"]:
                return True
    return False


def format_address(row):
    parts = [clean_str(row.get("STREET_ADDRESS")), clean_str(row.get("CITY")), clean_str(row.get("STATE"))]
    return ", ".join(part for part in parts if part) or None


def normalize_lookup_key(value):
    cleaned = re.sub(r"[^a-z0-9 ]+", " ", str(value or "").lower())
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned if len(cleaned) >= 8 else None


def build_entity_indexes(sites, site_portal_rows, edge_rows):
    code_to_entity = {}
    edge_to_entity = {}
    token_to_entities = {}
    address_candidates = {}
    name_candidates = {}
    campus_members_by_campus = {}
    site_portal_by_code = {}

    for row in site_portal_rows:
        code = clean_str(row.get("SITE_CODE"))
        if not code:
            continue
        code_upper = code.upper()
        site_portal_by_code[code_upper] = row
        campus_code = clean_str(row.get("CAMPUS_CODE"))
        if campus_code:
            campus_members_by_campus.setdefault(campus_code.upper(), set()).add(code_upper)

    standalone_owned_codes = {
        (clean_str(s.get("site_code")) or "").upper()
        for eid, s in sites.items()
        if (clean_str(s.get("site_code")) or "")
        and (clean_str(s.get("entity_kind")) or "").upper() != "CAMPUS"
        and not eid.upper().startswith("CAMPUS:")
    }

    for entity_id, site in sites.items():
        site_code = (clean_str(site.get("site_code")) or "").upper()
        if site_code:
            code_to_entity[site_code] = entity_id
        for circuit in site.get("circuits") or []:
            for token in core_circuit_tokens(circuit.get("link_id")):
                token_to_entities.setdefault(token, set()).add(entity_id)
        for ex in site.get("circuit_exclusions") or []:
            for token in core_circuit_tokens(ex.get("LINK_ID_NORM")):
                token_to_entities.setdefault(token, set()).add(entity_id)

        is_campus = (
            (clean_str(site.get("entity_kind")) or "").upper() == "CAMPUS"
            or entity_id.upper().startswith("CAMPUS:")
        )
        campus_key = entity_id.split(":", 1)[1].upper() if entity_id.upper().startswith("CAMPUS:") else None
        ss_row = site_portal_by_code.get(site_code)
        member_codes = set()
        if is_campus:
            if campus_key and campus_key in campus_members_by_campus:
                member_codes.update(campus_members_by_campus[campus_key])
            if ss_row and clean_str(ss_row.get("CAMPUS_CODE")):
                member_codes.update(campus_members_by_campus.get(ss_row["CAMPUS_CODE"].upper(), set()))
            member_codes = {
                mc for mc in member_codes
                if mc == site_code or mc not in standalone_owned_codes
            }
        if ss_row or member_codes:
            site_portal_info = omit_empty({
                "address": format_address(ss_row) if ss_row else None,
                "operational_status": clean_str(ss_row.get("OPERATIONAL_STATUS")) if ss_row else None,
                "campus_member_codes": sorted(member_codes) if len(member_codes) > 1 else None,
            })
            if site_portal_info:
                site["site_portal"] = site_portal_info
        for member_code in member_codes:
            code_to_entity.setdefault(member_code, entity_id)
            member_row = site_portal_by_code.get(member_code)
            if member_row:
                prev = clean_str(member_row.get("PREVIOUS_SITE_CODE"))
                if prev:
                    code_to_entity.setdefault(prev.upper(), entity_id)
                m_addr = normalize_lookup_key(member_row.get("STREET_ADDRESS"))
                if m_addr:
                    address_candidates.setdefault(m_addr, set()).add(entity_id)
                m_name = normalize_lookup_key(member_row.get("SITE_NAME"))
                if m_name:
                    name_candidates.setdefault(m_name, set()).add(entity_id)
        if ss_row:
            prev = clean_str(ss_row.get("PREVIOUS_SITE_CODE"))
            if prev:
                code_to_entity.setdefault(prev.upper(), entity_id)
            addr_key = normalize_lookup_key(ss_row.get("STREET_ADDRESS"))
            if addr_key:
                address_candidates.setdefault(addr_key, set()).add(entity_id)
            for name_field in ("SITE_NAME", "CAMPUS_NAME"):
                name_key = normalize_lookup_key(ss_row.get(name_field))
                if name_key:
                    name_candidates.setdefault(name_key, set()).add(entity_id)
        disp_key = normalize_lookup_key(site.get("display_name"))
        if disp_key:
            name_candidates.setdefault(disp_key, set()).add(entity_id)

    for row in edge_rows:
        entity_id = clean_str(row.get("ENTITY_ID"))
        if entity_id not in sites:
            edge_site = (clean_str(row.get("SITE_CODE")) or "").upper()
            entity_id = code_to_entity.get(edge_site)
        if not entity_id or entity_id not in sites:
            continue
        edge_info = omit_empty({
            "edge_name": clean_str(row.get("EDGE_NAME")),
            "edge_ip": clean_str(row.get("EDGE_IP")),
            "model_number": clean_str(row.get("MODEL_NUMBER")),
            "edge_state": clean_str(row.get("EDGE_STATE")),
            "edge_id": clean_str(row.get("EDGE_ID") or row.get("LOGICAL_ID")),
        })
        if edge_info:
            sites[entity_id].setdefault("edges", []).append(edge_info)
        edge_name = clean_str(row.get("EDGE_NAME"))
        if edge_name:
            edge_upper = edge_name.upper()
            edge_to_entity[edge_upper] = entity_id
            if len(edge_upper) >= 7:
                code_to_entity.setdefault(edge_upper[:7], entity_id)

    unambiguous_tokens = {k: next(iter(v)) for k, v in token_to_entities.items() if len(v) == 1}
    unambiguous_addresses = {k: next(iter(v)) for k, v in address_candidates.items() if len(v) == 1}
    unambiguous_names = {k: next(iter(v)) for k, v in name_candidates.items() if len(v) == 1}
    return code_to_entity, edge_to_entity, unambiguous_tokens, unambiguous_addresses, unambiguous_names


@lru_cache(maxsize=64)
def _compiled_edge_name_pattern(edge_names_tuple):
    if not edge_names_tuple:
        return None
    return re.compile("|".join(re.escape(name) for name in edge_names_tuple))


def resolve_entity(indexes, *, parsed_site=None, circuit_ref=None, ci_name=None, title="", tags="", body="",
                   incident_number=None, incident_entity_map=None):
    code_to_entity, edge_to_entity, unambiguous_tokens, unambiguous_addresses, unambiguous_names = indexes
    edge_pattern = None

    if parsed_site:
        p_upper = str(parsed_site).strip().upper()
        if p_upper in code_to_entity:
            return code_to_entity[p_upper]
        for code in extract_site_codes(p_upper):
            if code in code_to_entity:
                return code_to_entity[code]

    if ci_name:
        ci_upper = str(ci_name).strip().upper()
        if ci_upper in edge_to_entity:
            return edge_to_entity[ci_upper]
        for code in extract_site_codes(ci_upper):
            if code in code_to_entity:
                return code_to_entity[code]

    for token in sorted(core_circuit_tokens(circuit_ref), key=len, reverse=True):
        if token in unambiguous_tokens:
            return unambiguous_tokens[token]

    for segment in (title, tags, body):
        if not segment:
            continue
        seg_upper = str(segment).upper()
        for code in extract_site_codes(seg_upper):
            if code in code_to_entity:
                return code_to_entity[code]
        if edge_to_entity:
            if edge_pattern is None:
                edge_pattern = _compiled_edge_name_pattern(tuple(edge_to_entity.keys()))
            if edge_pattern is not None and edge_pattern.search(seg_upper) is not None:
                for edge_name, entity_id in edge_to_entity.items():
                    if edge_name in seg_upper:
                        return entity_id

    if incident_number and incident_entity_map:
        linked = incident_entity_map.get(str(incident_number).strip().upper())
        if linked:
            return linked

    for token in sorted(core_circuit_tokens(f"{title} {body}"), key=len, reverse=True):
        if token in unambiguous_tokens:
            return unambiguous_tokens[token]

    combined_norm = normalize_lookup_key(" ".join(str(p or "") for p in (title, body)))
    if combined_norm:
        padded = f" {combined_norm} "
        for addr_key, entity_id in unambiguous_addresses.items():
            if f" {addr_key} " in padded:
                return entity_id
        for name_key, entity_id in unambiguous_names.items():
            if f" {name_key} " in padded:
                return entity_id
    return None


def story_age_days(story, reference_ts):
    changed = story.get("changed_utc")
    if not changed or reference_ts is None:
        return 0.0
    try:
        return max(0.0, (reference_ts - utc_timestamp(changed)) / 86400.0)
    except ValueError:
        return 0.0


def story_priority_rank(story, reference_ts):
    scope = (story.get("match") or {}).get("scope") or "SITE"
    category = story.get("category") or "NETWORK_STORY"
    is_open = bool(story.get("is_open"))
    if scope == "CIRCUIT":
        return 0
    if scope == "CIRCUIT_OFF_EDGE":
        return 1
    if is_open and category in PRIORITY_CATEGORIES:
        return 2
    if scope == "MEMBER":
        return 3
    if category != "NETWORK_STORY":
        return 4
    if story_age_days(story, reference_ts) <= RECENT_STORY_DAYS:
        return 5
    return 6


def should_include_ado_row(row):
    wtype = (clean_str(row.get("WORK_ITEM_TYPE")) or "User Story").lower()
    if wtype in ("feature", "epic"):
        return False
    state_low = (clean_str(row.get("STATE")) or "").lower()
    title_str = clean_str(row.get("TITLE")) or ""
    tags_str = clean_str(row.get("TAGS")) or ""
    if BOILERPLATE_PROGRAM_SUBTASK_RE.search(f"{title_str} {tags_str}"):
        if state_low not in ("active", "in progress") and not clean_str(row.get("INCIDENT_NUMBER")):
            return False
    return True


def prioritize_and_cap_site_stories(stories, reference_ts, *, site_net_cap=MAX_SITE_NETWORK_STORIES):
    ordered = sorted(
        stories,
        key=lambda item: (
            story_priority_rank(item, reference_ts),
            0 if item.get("is_open") else 1,
            -(utc_timestamp(item["changed_utc"]) if item.get("changed_utc") else 0.0),
        ),
    )
    kept = []
    site_net_count = 0
    member_net_count = 0
    program_subtask_count = 0
    node_down_count = 0
    closed_count = 0

    for story in ordered:
        scope = (story.get("match") or {}).get("scope") or "SITE"
        category = story.get("category") or "NETWORK_STORY"
        is_open = bool(story.get("is_open"))
        state_low = (story.get("state") or "").lower()
        is_active_work = state_low in ("active", "in progress", "resolved")
        age_days = story_age_days(story, reference_ts)
        title_str = story.get("title") or ""

        if not is_open:
            if reference_ts is not None and age_days > 14:
                continue
            if category not in ("OUTAGE_TICKET", "DECOMMISSION") or closed_count >= MAX_CLOSED_STORIES_PER_SITE:
                continue
            closed_count += 1
            kept.append(story)
            continue

        if BOILERPLATE_PROGRAM_SUBTASK_RE.search(title_str):
            if program_subtask_count >= 1:
                continue
            program_subtask_count += 1

        if category == "OUTAGE_TICKET" and "node down" in title_str.lower() and scope != "CIRCUIT":
            if (reference_ts is not None and age_days > 14) or node_down_count >= 2:
                continue
            node_down_count += 1
        elif category == "OUTAGE_TICKET" and scope != "CIRCUIT":
            if reference_ts is not None and not is_active_work and age_days > 45 and not story.get("incident_number"):
                continue
        elif category in ("PROVISIONING", "TEST_AND_TURN_UP") and scope in ("SITE", "MEMBER"):
            if reference_ts is not None and not is_active_work and age_days > 90:
                continue
        elif category == "NETWORK_STORY" and scope == "SITE":
            if reference_ts is not None and not is_active_work and age_days > RECENT_STORY_DAYS:
                continue
            if site_net_count >= site_net_cap:
                continue
            site_net_count += 1
        elif category == "NETWORK_STORY" and scope == "MEMBER":
            if reference_ts is not None and not is_active_work and age_days > RECENT_STORY_DAYS:
                continue
            if member_net_count >= MAX_MEMBER_NETWORK_STORIES:
                continue
            member_net_count += 1

        kept.append(story)
    return kept


def trim_site_incidents(incidents):
    ordered = sorted(
        incidents,
        key=lambda item: (
            0 if item.get("is_active") else 1,
            -(utc_timestamp(item["updated_utc"]) if item.get("updated_utc") else 0.0),
        ),
    )
    kept = []
    closed_count = 0
    for inc in ordered:
        if not inc.get("is_active"):
            if closed_count >= MAX_CLOSED_INCIDENTS_PER_SITE:
                continue
            closed_count += 1
        kept.append(inc)
    return kept


def trim_site_changes(changes):
    window_rank = {"ACTIVE_NOW": 0, "UPCOMING": 1, "RECENT": 2}
    ordered = sorted(
        changes,
        key=lambda item: (window_rank.get(item.get("window_state"), 3), item.get("start_utc") or ""),
    )
    kept = []
    recent_count = 0
    for chg in ordered:
        if chg.get("window_state") == "RECENT":
            if recent_count >= MAX_RECENT_CHANGES_PER_SITE:
                continue
            recent_count += 1
        kept.append(chg)
    return kept


def serialized_len(payload):
    dumped = (
        json.dumps(payload, separators=(",", ":"), ensure_ascii=True)
        .replace("&", "\\u0026")
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
    )
    return len(dumped.encode("utf-8"))


def trim_encoded_flap_events(encoded, keep_count):
    if len(encoded) <= keep_count:
        return encoded
    cut = len(encoded) - keep_count
    prefix_seconds = sum(val >> 3 for val in encoded[:cut])
    first = encoded[cut]
    rebased_first = ((first >> 3) + prefix_seconds) * 8 + (first & 7)
    return [rebased_first, *encoded[cut + 1:]]


def filter_site_list(payload, key, predicate):
    for site in payload["sites"]:
        if key in site:
            kept = [item for item in site[key] if predicate(item)]
            if kept:
                site[key] = kept
            else:
                site.pop(key, None)


def trim_open_story_comments(payload, target_bytes):
    for drop_outage in (False, True):
        for site in payload["sites"]:
            for story in site.get("ado_stories") or []:
                if drop_outage or story.get("category") != "OUTAGE_TICKET":
                    story.pop("latest_comment", None)
        if serialized_len(payload) <= target_bytes:
            return True
    return False


STREAM_B64_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
STREAM_B64_IDX = {ch: idx for idx, ch in enumerate(STREAM_B64_CHARS)}
SW_PACK_KEYS = (
    "status", "managed_nodes", "known_managed_nodes", "nodes_unknown_status", "nodes_down",
    "nodes_critical", "nodes_warning", "nodes_snmp_fail", "uplinks_down", "high_util_interfaces",
    "max_util_pct", "bgp_ospf_issues_1h", "active_alerts_1h", "syslog_critical_15m", "as_of_utc",
)


def encode_lossless_stream(runs):
    if not runs or isinstance(runs, str):
        return runs
    vals = [1023] * BUCKET_COUNT
    backup_only = True
    for rec in runs:
        start = rec[0]
        score = rec[1]
        length = rec[2] if len(rec) > 2 else 1
        fsc = float(score)
        q = int(round(fsc * 100))
        if q < 0 or q > 1000 or abs(q / 100.0 - fsc) > 1e-6:
            return runs
        if q not in (200, 500, 1000):
            backup_only = False
        for idx in range(max(0, start), min(BUCKET_COUNT, start + length)):
            vals[idx] = q
    while vals and vals[-1] == 1023:
        vals.pop()
    if not vals:
        return []
    if backup_only:
        bmap = {1023: 0, 200: 1, 500: 2, 1000: 3}
        out = ["!"]
        for i in range(0, len(vals), 3):
            v0 = bmap[vals[i]]
            v1 = bmap[vals[i + 1]] if i + 1 < len(vals) else 0
            v2 = bmap[vals[i + 2]] if i + 2 < len(vals) else 0
            out.append(STREAM_B64_CHARS[(v0 << 4) | (v1 << 2) | v2])
        return "".join(out)
    out = ["~"]
    for i in range(0, len(vals), 3):
        v0 = vals[i]
        v1 = vals[i + 1] if i + 1 < len(vals) else 1023
        v2 = vals[i + 2] if i + 2 < len(vals) else 1023
        bits30 = (v0 << 20) | (v1 << 10) | v2
        out.append(STREAM_B64_CHARS[(bits30 >> 24) & 63])
        out.append(STREAM_B64_CHARS[(bits30 >> 18) & 63])
        out.append(STREAM_B64_CHARS[(bits30 >> 12) & 63])
        out.append(STREAM_B64_CHARS[(bits30 >> 6) & 63])
        out.append(STREAM_B64_CHARS[bits30 & 63])
    return "".join(out)


def decode_lossless_stream(records):
    if isinstance(records, str) and records.startswith("!"):
        rmap = {1: 2.0, 2: 5.0, 3: 10.0}
        out = {}
        idx = 0
        for ch in records[1:]:
            b = STREAM_B64_IDX.get(ch)
            if b is None:
                continue
            for shift in (4, 2, 0):
                if idx < BUCKET_COUNT:
                    code = (b >> shift) & 3
                    if code in rmap:
                        out[idx] = rmap[code]
                    idx += 1
        return out
    if isinstance(records, str) and records.startswith("~"):
        out = {}
        raw = records[1:]
        idx = 0
        for g in range(0, len(raw) - 4, 5):
            b0 = STREAM_B64_IDX.get(raw[g])
            b1 = STREAM_B64_IDX.get(raw[g + 1])
            b2 = STREAM_B64_IDX.get(raw[g + 2])
            b3 = STREAM_B64_IDX.get(raw[g + 3])
            b4 = STREAM_B64_IDX.get(raw[g + 4])
            if None in (b0, b1, b2, b3, b4):
                continue
            bits30 = (b0 << 24) | (b1 << 18) | (b2 << 12) | (b3 << 6) | b4
            for shift in (20, 10, 0):
                if idx < BUCKET_COUNT:
                    v = (bits30 >> shift) & 1023
                    if v <= 1000:
                        out[idx] = v / 100.0
                    idx += 1
        return out
    out = {}
    for rec in records or []:
        if isinstance(rec, list) and len(rec) >= 2:
            ln = rec[2] if len(rec) > 2 else 1
            for i in range(max(0, rec[0]), min(BUCKET_COUNT, rec[0] + ln)):
                out[i] = float(rec[1])
    return out


def encode_band_stream(runs, is_backup=False):
    if not runs or isinstance(runs, str):
        return runs
    chars = ["-"] * BUCKET_COUNT
    for rec in runs:
        start = rec[0]
        score = rec[1]
        length = rec[2] if len(rec) > 2 else 1
        if is_backup:
            ch = "S" if score == 10 else ("F" if score == 5 else ("D" if score == 2 else "-"))
        else:
            ch = (
                "G"
                if score >= THRESHOLDS["green_min"]
                else ("Y" if score >= THRESHOLDS["yellow_min"] else "R")
            )
        for idx in range(max(0, start), min(BUCKET_COUNT, start + length)):
            chars[idx] = ch
    return "".join(chars).rstrip("-")


def _populate_site_primary_lj(site, include_counts=False):
    circs = site.get("circuits")
    if not isinstance(circs, list) or not circs:
        return
    need_counts = include_counts and ("primary_counts" not in site or "backup_down_count" not in site)
    need_lj = "primary_lj_score" not in site or "primary_lj_band" not in site
    if not need_counts and not need_lj:
        return
    is_cmp_cap = _is_campus_site(site)
    dism_idxs = {
        d_rec[0]
        for d_rec in (site.get("dismissals") or [])
        if isinstance(d_rec, list) and d_rec and isinstance(d_rec[0], int)
    }
    site_dism = (not is_cmp_cap) and any(
        isinstance(d_rec, list) and d_rec and d_rec[0] is None
        for d_rec in (site.get("dismissals") or [])
    )
    member_dism_cap = {
        str(d_rec[0])[5:].upper()
        for d_rec in (site.get("dismissals") or [])
        if isinstance(d_rec, list)
        and d_rec
        and isinstance(d_rec[0], str)
        and str(d_rec[0]).lower().startswith("site:")
    }
    p_up = p_tot = b_down = 0
    lj_scores = []
    for idx_c, c_item in enumerate(circs):
        if isinstance(c_item, list):
            is_bkp = bool(c_item[1]) if len(c_item) > 1 else False
            st_c = str(c_item[2] or "").lower() if len(c_item) > 2 else ""
            lat_c = c_item[3] if len(c_item) > 3 else None
            jit_c = c_item[4] if len(c_item) > 4 else None
            raw_d6 = c_item[6] if len(c_item) > 6 else None
            exp_false_c = raw_d6 is False or raw_d6 == 0
            is_dism_c = bool(raw_d6) if raw_d6 is not None else False
            sc_c = str(c_item[7] or "").upper() if len(c_item) > 7 else ""
        else:
            is_bkp = c_item.get("link_role") == "CELLULAR_BACKUP"
            st_c = str(c_item.get("link_state") or "").lower()
            lat_c = c_item.get("latency_p95_ms")
            jit_c = c_item.get("jitter_p95_ms")
            exp_false_c = c_item.get("is_dismissed") is False
            is_dism_c = bool(c_item.get("is_dismissed"))
            sc_c = (clean_str(c_item.get("site_code")) or "").upper()
        is_down_c = st_c in ("dead", "disconnected", "initial", "unusable")
        if not exp_false_c and (
            idx_c in dism_idxs
            or is_dism_c
            or (site_dism and is_down_c)
            or (sc_c and sc_c in member_dism_cap and is_down_c)
        ):
            continue
        if is_bkp:
            if is_down_c:
                b_down += 1
            continue
        if st_c in ("", "standby"):
            continue
        p_tot += 1
        if not is_down_c:
            p_up += 1
            has_lat = isinstance(lat_c, (int, float)) and not isinstance(lat_c, bool) and lat_c >= 0
            has_jit = isinstance(jit_c, (int, float)) and not isinstance(jit_c, bool) and jit_c >= 0
            if has_lat:
                lf_v = min(1.0, max(0.0, (500.0 - float(lat_c)) / 440.0))
                jf_v = min(1.0, max(0.0, (30.0 - float(jit_c)) / 27.0)) if has_jit else lf_v
                lj_scores.append(5.0 * (lf_v + jf_v))
            elif has_jit:
                jf_v = min(1.0, max(0.0, (30.0 - float(jit_c)) / 27.0))
                lj_scores.append(10.0 * jf_v)
    if include_counts:
        site.setdefault("primary_counts", [p_up, p_tot])
        site.setdefault("backup_down_count", b_down)
    mean_lj = (sum(lj_scores) / len(lj_scores)) if lj_scores else None
    site.setdefault(
        "primary_lj_band",
        -1 if mean_lj is None else (0 if mean_lj < 6.0 else (1 if mean_lj < 8.5 else 2)),
    )
    site.setdefault(
        "primary_lj_score",
        round(mean_lj, 6) if mean_lj is not None else -1,
    )


def trim_last_resort_active_items(payload, reference_ts, target_bytes, *, protected_verdict_id=None):
    pool_list = list(payload.get("sp") or [])
    pool_idx = {val: i for i, val in enumerate(pool_list)}

    def _intern(val):
        if val is None:
            return None
        s = str(val)
        idx = pool_idx.get(s)
        if idx is None:
            idx = len(pool_list)
            pool_idx[s] = idx
            pool_list.append(s)
        return idx

    for site in payload["sites"]:
        if site.get("cellular_failover_active") is False:
            site.pop("cellular_failover_active", None)
        if site.get("velo_masking_flag") is False:
            site.pop("velo_masking_flag", None)
        if site.get("degraded_streams") == []:
            site.pop("degraded_streams", None)
        if site.get("link_tick_utc") == payload.get("as_of_utc"):
            site.pop("link_tick_utc", None)
        lc = site.get("link_counts")
        if isinstance(lc, dict):
            site["link_counts"] = [
                int(lc.get("wired_links_up") or 0),
                int(lc.get("wired_links_total") or 0),
                int(lc.get("cellular_links_active") or 0),
                int(lc.get("cellular_links_standby") or 0),
                int(lc.get("cellular_links_down") or 0),
            ]
        if isinstance(site.get("edges"), list):
            packed_edges = []
            for edge in site["edges"]:
                if isinstance(edge, dict):
                    vals = [
                        edge.get("edge_name"),
                        edge.get("edge_ip"),
                        edge.get("model_number"),
                        edge.get("edge_state"),
                        edge.get("edge_id"),
                    ]
                    while vals and vals[-1] is None:
                        vals.pop()
                    if vals:
                        packed_edges.append(vals)
                else:
                    packed_edges.append(edge)
            if packed_edges:
                site["edges"] = packed_edges
            else:
                site.pop("edges", None)
        if isinstance(site.get("circuits"), list):
            is_cmp = _is_campus_site(site)
            dism_idx_set = {
                d_rec[0]
                for d_rec in (site.get("dismissals") or [])
                if isinstance(d_rec, list) and d_rec and isinstance(d_rec[0], int)
            }
            has_site_dism = (not is_cmp) and any(
                isinstance(d_rec, list) and d_rec and d_rec[0] is None
                for d_rec in (site.get("dismissals") or [])
            )
            member_dism_sites = {
                str(d_rec[0])[5:].upper()
                for d_rec in (site.get("dismissals") or [])
                if isinstance(d_rec, list)
                and d_rec
                and isinstance(d_rec[0], str)
                and str(d_rec[0]).lower().startswith("site:")
            }
            packed_circuits = []
            for idx_c, c in enumerate(site["circuits"]):
                if isinstance(c, dict):
                    st_low = str(c.get("link_state") or "").lower()
                    c_sc = (clean_str(c.get("site_code")) or "").upper()
                    is_down_st = st_low in ("dead", "disconnected", "initial", "unusable")
                    explicit_false = c.get("is_dismissed") is False
                    mark_dism = False if explicit_false else bool(
                        c.get("is_dismissed")
                        or idx_c in dism_idx_set
                        or (has_site_dism and is_down_st)
                        or (c_sc and c_sc in member_dism_sites and is_down_st)
                    )
                    vals = [
                        c.get("link_id"),
                        1 if c.get("link_role") == "CELLULAR_BACKUP" else 0,
                        c.get("link_state"),
                        c.get("latency_p95_ms"),
                        c.get("jitter_p95_ms"),
                        c.get("loss_pkts_p95"),
                        0 if explicit_false else (1 if mark_dism else None),
                        c_sc or None,
                        c.get("loss_pct"),
                        c.get("link_quality_score"),
                        c.get("max_util_pct"),
                        c.get("edge_id"),
                        c.get("link_key"),
                    ]
                    while vals and vals[-1] is None:
                        vals.pop()
                    packed_circuits.append(vals)
                elif (
                    isinstance(c, list)
                    and (
                        idx_c in dism_idx_set
                        or (
                            has_site_dism
                            and len(c) > 2
                            and str(c[2] or "").lower() in ("dead", "disconnected", "initial", "unusable")
                        )
                    )
                    and not (len(c) > 6 and c[6] is not None)
                ):
                    ext_c = list(c)
                    while len(ext_c) < 6:
                        ext_c.append(None)
                    if len(ext_c) == 6:
                        ext_c.append(1)
                    else:
                        ext_c[6] = 1
                    packed_circuits.append(ext_c)
                else:
                    packed_circuits.append(c)
            site["circuits"] = packed_circuits
        sw = site.get("solarwinds")
        if isinstance(sw, dict):
            vals = [
                _intern(sw.get(k)) if k in ("status", "as_of_utc") else sw.get(k)
                for k in SW_PACK_KEYS
            ]
            while vals and vals[-1] is None:
                vals.pop()
            site["solarwinds"] = vals
        ai = site.get("ai_verdict")
        if isinstance(ai, dict):
            vals = [
                _intern(ai.get("verdict_class")),
                1 if ai.get("actionable") else (0 if ai.get("actionable") is False else None),
                ai.get("confidence"),
                _intern(ai.get("primary_component")),
                _intern(ai.get("trigger_rule")),
                _intern(ai.get("root_cause_summary")),
                _intern(ai.get("recommended_action")),
                _intern(ai.get("model_id")),
                _intern(ai.get("created_at_utc")),
                _intern(ai.get("tick_end_utc")),
                _intern(ai.get("verdict_id")),
                _intern(ai.get("event_key")),
                ai.get("mc_sections") if isinstance(ai.get("mc_sections"), dict) and ai.get("mc_sections") else None,
            ]
            while vals and vals[-1] is None:
                vals.pop()
            site["ai_verdict"] = vals
        streams = site.get("streams") or {}
        for s_key in ("WIRELESS", "WAN_VELO_SDN", "WAN_LINK_QUALITY", "WAN_CONNECTIVITY", "WAN_BACKUP_CELLULAR"):
            cur_runs = streams.get(s_key)
            if isinstance(cur_runs, list) and cur_runs:
                encoded = encode_lossless_stream(cur_runs)
                if not encoded:
                    streams.pop(s_key, None)
                elif serialized_len(encoded) < serialized_len(cur_runs):
                    streams[s_key] = encoded
    if pool_list:
        payload["sp"] = pool_list
    if serialized_len(payload) <= target_bytes:
        return payload
    max_events = max((len(e[4]) for s in payload["sites"] for e in s.get("flaps") or []), default=0)
    cap = max_events
    while cap > MIN_FLAP_TRANSITIONS and serialized_len(payload) > target_bytes:
        cap = max(MIN_FLAP_TRANSITIONS, cap // 2)
        for site in payload["sites"]:
            for entry in site.get("flaps") or []:
                entry[4] = trim_encoded_flap_events(entry[4], cap)
    if serialized_len(payload) <= target_bytes:
        return payload
    dv_candidates = []
    for site in payload["sites"]:
        for story in site.get("ado_stories") or []:
            if story.get("dv") and story["dv"][1] == 0:
                rank = story_priority_rank(story, reference_ts)
                sla_hours = story["dv"][0] if story["dv"][0] is not None else -1
                dv_candidates.append((-rank, sla_hours, story))
        for inc in site.get("servicenow_incidents") or []:
            if inc.get("dv") and inc["dv"][1] == 0:
                sla_hours = inc["dv"][0] if inc["dv"][0] is not None else -1
                dv_candidates.append((-1, sla_hours, inc))
    dv_candidates.sort(key=lambda item: (item[0], item[1]))
    for _, _, target in dv_candidates:
        target.pop("dv", None)
        if serialized_len(payload) <= target_bytes:
            return payload
    flap_refs = [
        (entry[3], len(entry[4]), site, entry)
        for site in payload["sites"]
        for entry in site.get("flaps") or []
    ]
    flap_refs.sort(key=lambda item: (item[0], item[1]))
    for _, _, site, entry in flap_refs:
        flaps = site.get("flaps")
        if flaps and entry in flaps:
            flaps.remove(entry)
            if not flaps:
                site.pop("flaps", None)
            if serialized_len(payload) <= target_bytes:
                return payload
    def _compact_sp():
        old_sp = payload.get("sp")
        if not isinstance(old_sp, list) or not old_sp:
            payload.pop("sp", None)
            return
        remap = {}
        new_sp = []

        def _keep(idx):
            if not isinstance(idx, int) or idx < 0 or idx >= len(old_sp):
                return idx
            mapped = remap.get(idx)
            if mapped is None:
                mapped = len(new_sp)
                remap[idx] = mapped
                new_sp.append(old_sp[idx])
            return mapped

        for s in payload["sites"]:
            sw_v = s.get("solarwinds")
            if isinstance(sw_v, list):
                for pos in (0, 14):
                    if pos < len(sw_v) and sw_v[pos] is not None:
                        sw_v[pos] = _keep(sw_v[pos])
            ai_v = s.get("ai_verdict")
            if isinstance(ai_v, list):
                for pos in (0, 3, 4, 5, 6, 7, 8, 9, 10, 11):
                    if pos < len(ai_v) and ai_v[pos] is not None:
                        ai_v[pos] = _keep(ai_v[pos])
        if new_sp:
            payload["sp"] = new_sp
        else:
            payload.pop("sp", None)

    def _pooled_indices_ai(rec):
        if not isinstance(rec, list):
            return ()
        return tuple(rec[p] for p in (0, 3, 4, 5, 6, 7, 8, 9, 10, 11) if p < len(rec) and isinstance(rec[p], int))

    def _pooled_indices_sw(rec):
        if not isinstance(rec, list):
            return ()
        return tuple(rec[p] for p in (0, 14) if p < len(rec) and isinstance(rec[p], int))

    sp_ref = payload.get("sp") or []
    ref_counts = [0] * len(sp_ref)
    for s in payload["sites"]:
        for idx in _pooled_indices_ai(s.get("ai_verdict")):
            if 0 <= idx < len(ref_counts):
                ref_counts[idx] += 1
        for idx in _pooled_indices_sw(s.get("solarwinds")):
            if 0 <= idx < len(ref_counts):
                ref_counts[idx] += 1

    for site in payload["sites"]:
        obs_ev = site.get("observe_sre_events")
        if isinstance(obs_ev, list):
            if len(obs_ev) == 1:
                site["observe_sre"] = obs_ev[0]
                site.pop("observe_sre_events", None)
            elif len(obs_ev) > 1:
                site.pop("observe_sre", None)
    if serialized_len(payload) <= target_bytes:
        return payload

    def _prune_sre_alert_keys(dropped_keys):
        if not dropped_keys:
            return
        sre_alerts = payload.get("sre_alerts")
        if not isinstance(sre_alerts, list) or not sre_alerts:
            return
        kept_alerts = [
            alert for alert in sre_alerts
            if not (
                isinstance(alert, dict)
                and str(alert.get("site_code") or "").upper() != "FLEET"
                and alert.get("event_key") in dropped_keys
            )
        ]
        if kept_alerts:
            payload["sre_alerts"] = kept_alerts
        else:
            payload.pop("sre_alerts", None)

    for site in payload["sites"]:
        ai_list = site.get("ai_verdicts")
        if isinstance(ai_list, list) and len(ai_list) > 1:
            primary_key = None
            ai_single = site.get("ai_verdict")
            if isinstance(ai_single, dict):
                primary_key = (
                    clean_str(ai_single.get("event_key"))
                    or _verdict_event_key(site.get("entity_id"), ai_single)
                )
            elif isinstance(ai_single, list):
                def _unpool_str(raw_v):
                    if isinstance(raw_v, int) and 0 <= raw_v < len(pool_list):
                        return pool_list[raw_v]
                    return clean_str(raw_v)
                ek_raw = _unpool_str(ai_single[11]) if len(ai_single) > 11 else None
                vid_raw = _unpool_str(ai_single[10]) if len(ai_single) > 10 else None
                primary_key = ek_raw or (
                    f"verdict:{site.get('entity_id')}:{vid_raw}" if vid_raw else None
                )
            elif isinstance(ai_list[0], dict):
                primary_key = (
                    clean_str(ai_list[0].get("event_key"))
                    or _verdict_event_key(site.get("entity_id"), ai_list[0])
                )
            prot_v = (
                next(
                    (
                        v for v in ai_list
                        if isinstance(v, dict) and clean_str(v.get("verdict_id")) == protected_verdict_id
                    ),
                    None,
                )
                if protected_verdict_id
                else None
            )
            focused_vs = [v for v in ai_list if isinstance(v, dict) and v.get("focus_circuit_id")]
            kept_list = []
            if prot_v is not None:
                kept_list.append(prot_v)
            if ai_single is not None and focused_vs:
                if focused_vs[0] not in kept_list:
                    kept_list.append(focused_vs[0])
            elif ai_single is None and not kept_list:
                kept_list = ai_list[:1]
            kept_keys = {primary_key} if primary_key else set()
            for kv in kept_list:
                if isinstance(kv, dict):
                    kvk = clean_str(kv.get("event_key")) or _verdict_event_key(site.get("entity_id"), kv)
                    if kvk:
                        kept_keys.add(kvk)
            dropped_keys = set()
            for v in ai_list:
                if isinstance(v, dict):
                    vk = clean_str(v.get("event_key")) or _verdict_event_key(site.get("entity_id"), v)
                    if vk and vk not in kept_keys:
                        dropped_keys.add(vk)
            if kept_list:
                site["ai_verdicts"] = kept_list
            else:
                site.pop("ai_verdicts", None)
            _prune_sre_alert_keys(dropped_keys)
            if serialized_len(payload) <= target_bytes:
                _compact_sp()
                if serialized_len(payload) <= target_bytes:
                    return payload

    obs_status_rank = {"GREEN": 0, "NO_DATA": 1, "UNKNOWN": 1, "YELLOW": 2, "RED": 3}
    for site in sorted(
        (
            s for s in payload["sites"]
            if isinstance(s.get("observe_sre_events"), list) and len(s["observe_sre_events"]) > 1
        ),
        key=lambda s: obs_status_rank.get(str(s.get("overall_status") or "").upper(), 1),
    ):
        obs_ev = site.pop("observe_sre_events", None) or []
        if obs_ev:
            site["observe_sre"] = obs_ev[0]
            dropped_keys = {ev.get("event_key") for ev in obs_ev[1:] if isinstance(ev, dict) and ev.get("event_key")}
            _prune_sre_alert_keys(dropped_keys)
        if serialized_len(payload) <= target_bytes:
            return payload

    excess = serialized_len(payload) - target_bytes
    def _site_rank_verdict(s_obj):
        if "ai_verdict" in s_obj and s_obj["ai_verdict"] is not None:
            return s_obj["ai_verdict"]
        vlist = s_obj.get("ai_verdicts")
        if isinstance(vlist, list) and vlist:
            return vlist[0]
        return None

    ai_drop = sorted(
        (
            (
                1
                if (
                    rv[1]
                    if isinstance(rv, list) and len(rv) > 1
                    else (rv.get("actionable") if isinstance(rv, dict) else 0)
                )
                else 0,
                1 if s.get("overall_status") in ("RED", "YELLOW") else 0,
                (
                    rv[2]
                    if isinstance(rv, list) and len(rv) > 2
                    else (rv.get("confidence") if isinstance(rv, dict) else 0.0)
                )
                or 0.0,
                s,
            )
            for s in payload["sites"]
            for rv in (_site_rank_verdict(s),)
            if rv is not None
        ),
        key=lambda item: (item[0], item[1], item[2]),
    )
    def _unpool_str(raw_val):
        cur_pool = payload.get("sp") or []
        if isinstance(raw_val, int) and 0 <= raw_val < len(cur_pool):
            return cur_pool[raw_val]
        return clean_str(raw_val)

    def _site_ai_single_vid(s_obj):
        av = s_obj.get("ai_verdict")
        if isinstance(av, dict):
            return clean_str(av.get("verdict_id"))
        if isinstance(av, list) and len(av) > 10:
            return _unpool_str(av[10])
        return None

    for _, _, _, site in ai_drop:
        if protected_verdict_id:
            s_vid = _site_ai_single_vid(site)
            cur_list = site.get("ai_verdicts")
            prot_entry = (
                next(
                    (
                        v for v in cur_list
                        if isinstance(v, dict) and clean_str(v.get("verdict_id")) == protected_verdict_id
                    ),
                    None,
                )
                if isinstance(cur_list, list)
                else None
            )
            if s_vid == protected_verdict_id:
                dropped_sec = site.pop("ai_verdicts", None)
                if isinstance(dropped_sec, list):
                    keep_ek = None
                    av_cur = site.get("ai_verdict")
                    if isinstance(av_cur, dict):
                        keep_ek = (
                            clean_str(av_cur.get("event_key"))
                            or _verdict_event_key(site.get("entity_id"), av_cur)
                        )
                    elif isinstance(av_cur, list) and len(av_cur) > 11:
                        keep_ek = _unpool_str(av_cur[11])
                    drop_eks = {
                        clean_str(v.get("event_key")) or _verdict_event_key(site.get("entity_id"), v)
                        for v in dropped_sec
                        if isinstance(v, dict)
                    } - ({keep_ek} if keep_ek else set())
                    _prune_sre_alert_keys(drop_eks)
                    _compact_sp()
                    cur_sz = serialized_len(payload)
                    if cur_sz <= target_bytes:
                        return payload
                    excess = cur_sz - target_bytes
                    sp_ref = payload.get("sp") or []
                    ref_counts = [0] * len(sp_ref)
                    for s_rem in payload["sites"]:
                        for idx in _pooled_indices_ai(s_rem.get("ai_verdict")):
                            if 0 <= idx < len(ref_counts):
                                ref_counts[idx] += 1
                continue
            if prot_entry is not None:
                keep_ek = (
                    clean_str(prot_entry.get("event_key"))
                    or _verdict_event_key(site.get("entity_id"), prot_entry)
                )
                drop_eks = set()
                old_av = site.pop("ai_verdict", None)
                if isinstance(old_av, dict):
                    old_ek = clean_str(old_av.get("event_key")) or _verdict_event_key(site.get("entity_id"), old_av)
                    if old_ek and old_ek != keep_ek:
                        drop_eks.add(old_ek)
                elif isinstance(old_av, list) and len(old_av) > 11:
                    old_ek = _unpool_str(old_av[11])
                    if old_ek and old_ek != keep_ek:
                        drop_eks.add(old_ek)
                for v in (cur_list or []):
                    if isinstance(v, dict):
                        vek = clean_str(v.get("event_key")) or _verdict_event_key(site.get("entity_id"), v)
                        if vek and vek != keep_ek:
                            drop_eks.add(vek)
                site["ai_verdicts"] = [prot_entry]
                _prune_sre_alert_keys(drop_eks)
                _compact_sp()
                cur_sz = serialized_len(payload)
                if cur_sz <= target_bytes:
                    return payload
                excess = cur_sz - target_bytes
                sp_ref = payload.get("sp") or []
                ref_counts = [0] * len(sp_ref)
                for s_rem in payload["sites"]:
                    for idx in _pooled_indices_ai(s_rem.get("ai_verdict")):
                        if 0 <= idx < len(ref_counts):
                            ref_counts[idx] += 1
                continue
        dropped_list = site.pop("ai_verdicts", None)
        dropped = site.pop("ai_verdict", None)
        if dropped is not None or dropped_list is not None:
            freed = (serialized_len(dropped) + 14) if dropped is not None else 0
            if dropped_list is not None:
                freed += serialized_len(dropped_list) + 15
            sre_alerts = payload.get("sre_alerts")
            if isinstance(sre_alerts, list) and sre_alerts:
                s_eid = site.get("entity_id")
                s_code = site.get("site_code")
                kept_alerts = []
                for alert in sre_alerts:
                    is_pruned_verdict = (
                        isinstance(alert, dict)
                        and alert.get("source") == "qoe_ai_verdict"
                        and (
                            (s_eid is not None and alert.get("entity_id") == s_eid)
                            or (s_code and alert.get("site_code") == s_code)
                        )
                    )
                    if is_pruned_verdict:
                        freed += serialized_len(alert) + 1
                    else:
                        kept_alerts.append(alert)
                if kept_alerts:
                    payload["sre_alerts"] = kept_alerts
                else:
                    payload.pop("sre_alerts", None)
            for idx in set(_pooled_indices_ai(dropped)):
                if 0 <= idx < len(ref_counts):
                    cnt_matches = sum(1 for x in _pooled_indices_ai(dropped) if x == idx)
                    ref_counts[idx] -= cnt_matches
                    if ref_counts[idx] <= 0:
                        freed += serialized_len(sp_ref[idx]) + 1
            excess -= freed
            if excess <= 0:
                _compact_sp()
                if serialized_len(payload) <= target_bytes:
                    return payload
                sp_ref = payload.get("sp") or []
                ref_counts = [0] * len(sp_ref)
                for s_rem in payload["sites"]:
                    for i_rem in _pooled_indices_ai(s_rem.get("ai_verdict")):
                        if 0 <= i_rem < len(ref_counts):
                            ref_counts[i_rem] += 1
                    for i_rem in _pooled_indices_sw(s_rem.get("solarwinds")):
                        if 0 <= i_rem < len(ref_counts):
                            ref_counts[i_rem] += 1
                excess = serialized_len(payload) - target_bytes
    _compact_sp()
    if serialized_len(payload) <= target_bytes:
        return payload

    obs_drop_sites = sorted(
        (s for s in payload["sites"] if "observe_sre" in s or "observe_sre_events" in s),
        key=lambda s: obs_status_rank.get(str(s.get("overall_status") or "").upper(), 1),
    )
    for site in obs_drop_sites:
        dropped_keys = set()
        obs_ev = site.pop("observe_sre_events", None)
        if isinstance(obs_ev, list):
            for ev in obs_ev:
                if isinstance(ev, dict) and ev.get("event_key"):
                    dropped_keys.add(ev["event_key"])
        obs_one = site.pop("observe_sre", None)
        if isinstance(obs_one, dict) and obs_one.get("event_key"):
            dropped_keys.add(obs_one["event_key"])
        _prune_sre_alert_keys(dropped_keys)
        if serialized_len(payload) <= target_bytes:
            return payload

    sp_ref = payload.get("sp") or []
    ref_counts = [0] * len(sp_ref)
    for s in payload["sites"]:
        for idx in _pooled_indices_ai(s.get("ai_verdict")):
            if 0 <= idx < len(ref_counts):
                ref_counts[idx] += 1
        for idx in _pooled_indices_sw(s.get("solarwinds")):
            if 0 <= idx < len(ref_counts):
                ref_counts[idx] += 1
    excess = serialized_len(payload) - target_bytes
    sw_drop = sorted(
        (
            (
                SOLARWINDS_STATUS_RANK.get(
                    str(
                        (
                            sp_ref[s["solarwinds"][0]]
                            if isinstance(s["solarwinds"], list)
                            and s["solarwinds"]
                            and isinstance(s["solarwinds"][0], int)
                            and 0 <= s["solarwinds"][0] < len(sp_ref)
                            else (s["solarwinds"].get("status") if isinstance(s["solarwinds"], dict) else "")
                        )
                        or ""
                    ).upper(),
                    0,
                ),
                1 if s.get("overall_status") in ("RED", "YELLOW") else 0,
                s,
            )
            for s in payload["sites"]
            if "solarwinds" in s
        ),
        key=lambda item: (item[0], item[1]),
    )
    for _, _, site in sw_drop:
        dropped = site.pop("solarwinds", None)
        if dropped is not None:
            freed = serialized_len(dropped) + 14
            for idx in set(_pooled_indices_sw(dropped)):
                if 0 <= idx < len(ref_counts):
                    cnt_matches = sum(1 for x in _pooled_indices_sw(dropped) if x == idx)
                    ref_counts[idx] -= cnt_matches
                    if ref_counts[idx] <= 0:
                        freed += serialized_len(sp_ref[idx]) + 1
            excess -= freed
            if excess <= 0:
                _compact_sp()
                if serialized_len(payload) <= target_bytes:
                    return payload
                sp_ref = payload.get("sp") or []
                ref_counts = [0] * len(sp_ref)
                for s_rem in payload["sites"]:
                    for i_rem in _pooled_indices_sw(s_rem.get("solarwinds")):
                        if 0 <= i_rem < len(ref_counts):
                            ref_counts[i_rem] += 1
                excess = serialized_len(payload) - target_bytes
    _compact_sp()
    if serialized_len(payload) <= target_bytes:
        return payload

    excess = serialized_len(payload) - target_bytes
    for key in ("servicenow_changes", "ado_stories", "servicenow_incidents", "dismissals"):
        for site in payload["sites"]:
            if key in site:
                dropped = site.pop(key, None)
                excess -= serialized_len(dropped) + len(key) + 4
                if excess <= 0 and serialized_len(payload) <= target_bytes:
                    return payload
    def _circuit_cap_priority(c):
        if isinstance(c, list):
            lid = str(c[0] or "") if len(c) > 0 else ""
            is_bkp = bool(c[1]) if len(c) > 1 else False
            st = str(c[2] or "").lower() if len(c) > 2 else ""
            lat = float(c[3] or 0.0) if len(c) > 3 and c[3] is not None else 0.0
            jit = float(c[4] or 0.0) if len(c) > 4 and c[4] is not None else 0.0
            loss = float(c[5] or 0.0) if len(c) > 5 and c[5] is not None else 0.0
            is_dism = bool(c[6]) if len(c) > 6 else False
        elif isinstance(c, dict):
            lid = str(c.get("link_id") or "")
            is_bkp = c.get("link_role") == "CELLULAR_BACKUP"
            st = str(c.get("link_state") or "").lower()
            lat = float(c.get("latency_p95_ms") or 0.0)
            jit = float(c.get("jitter_p95_ms") or 0.0)
            loss = float(c.get("loss_pkts_p95") or 0.0)
            is_dism = bool(c.get("is_dismissed"))
        else:
            return (3, 3, 0.0, 0.0, 0.0, "")
        role_rank = 2 if is_dism else (1 if is_bkp else 0)
        state_rank = 0 if st in ("dead", "disconnected", "initial", "unusable") else (2 if st == "standby" else 1)
        return (role_rank, state_rank, -loss, -lat, -jit, lid)

    for max_circuits in (4, 2, 1):
        for site in payload["sites"]:
            circs = site.get("circuits")
            if isinstance(circs, list) and len(circs) > max_circuits:
                orig_total = int(site.get("circuits_total") or len(circs))
                _populate_site_primary_lj(site, include_counts=True)
                ranked = sorted(range(len(circs)), key=lambda idx: _circuit_cap_priority(circs[idx]))
                kept_indices = ranked[:max_circuits]
                idx_map = {old_i: new_i for new_i, old_i in enumerate(kept_indices)}
                if isinstance(site.get("dismissals"), list):
                    for d_rec in site["dismissals"]:
                        if isinstance(d_rec, list) and d_rec and isinstance(d_rec[0], int):
                            old_i = d_rec[0]
                            if old_i in idx_map:
                                d_rec[0] = idx_map[old_i]
                            elif 0 <= old_i < len(circs):
                                old_c = circs[old_i]
                                d_rec[0] = old_c[0] if isinstance(old_c, list) else old_c.get("link_id")
                if isinstance(site.get("flaps"), list):
                    remapped_flaps = []
                    for f_rec in site["flaps"]:
                        if isinstance(f_rec, list) and f_rec and isinstance(f_rec[0], int) and f_rec[0] in idx_map:
                            f_rec[0] = idx_map[f_rec[0]]
                            remapped_flaps.append(f_rec)
                    if remapped_flaps:
                        site["flaps"] = remapped_flaps
                    else:
                        site.pop("flaps", None)
                site["circuits"] = [circs[i] for i in kept_indices]
                site["circuits_total"] = orig_total
        if serialized_len(payload) <= target_bytes:
            return payload
    return payload


def _trim_secondary_ai_verdicts(payload, target_bytes):
    if serialized_len(payload) <= target_bytes:
        return True
    for site in payload.get("sites") or []:
        vlist = site.get("ai_verdicts")
        if isinstance(vlist, list) and len(vlist) > 1:
            trimmed_hist = []
            for idx, item in enumerate(vlist):
                if idx == 0 or not isinstance(item, dict):
                    trimmed_hist.append(item)
                    continue
                compact = {
                    k: v for k, v in item.items()
                    if k not in ("mc_sections", "recommended_action")
                }
                if compact.get("root_cause_summary"):
                    compact["root_cause_summary"] = clip_text(compact["root_cause_summary"], 280)
                trimmed_hist.append(compact)
            site["ai_verdicts"] = trimmed_hist
    return serialized_len(payload) <= target_bytes


def enforce_payload_wire_budget(
    payload, reference_ts, target_bytes=WIRE_BUDGET_TARGET_BYTES, *, protected_verdict_id=None
):
    if serialized_len(payload) <= target_bytes:
        return payload
    if _trim_secondary_ai_verdicts(payload, target_bytes):
        return payload
    for site in payload["sites"]:
        site["streams"] = {key: runs for key, runs in site["streams"].items() if runs}
        site["telemetry"] = {key: val for key, val in site["telemetry"].items() if val is not None}
    for net_cap in (4, 2, 1):
        if serialized_len(payload) <= target_bytes:
            return payload
        for site in payload["sites"]:
            if "ado_stories" in site:
                trimmed = prioritize_and_cap_site_stories(site["ado_stories"], reference_ts, site_net_cap=net_cap)
                if trimmed:
                    site["ado_stories"] = trimmed
                else:
                    site.pop("ado_stories", None)
    if serialized_len(payload) <= target_bytes:
        return payload
    filter_site_list(payload, "servicenow_incidents", lambda inc: bool(inc.get("is_active")))
    if serialized_len(payload) <= target_bytes:
        return payload
    filter_site_list(payload, "servicenow_changes", lambda chg: chg.get("window_state") != "RECENT")
    if serialized_len(payload) <= target_bytes:
        return payload
    filter_site_list(payload, "ado_stories", lambda st: bool(st.get("is_open")))
    if serialized_len(payload) <= target_bytes:
        return payload
    if trim_open_story_comments(payload, target_bytes):
        return payload

    return trim_last_resort_active_items(
        payload, reference_ts, target_bytes, protected_verdict_id=protected_verdict_id
    )


def encode_link_events(t0, events):
    encoded, previous = [], t0
    for event_ts, type_code in events:
        encoded.append((event_ts - previous) * 8 + type_code)
        previous = event_ts
    return encoded


def collapse_state_changes(events):
    changes = []
    for event_ts, type_code in events:
        if not changes or changes[-1][1] % 2 != type_code % 2:
            changes.append((event_ts, type_code))
    return changes


def edge_index(site, edge_name):
    wanted = (clean_str(edge_name) or "").upper()
    names = [(edge.get("edge_name") or "").upper() for edge in site.get("edges") or []]
    return names.index(wanted) if wanted and wanted in names else None


def flap_candidates(sites, rows, t0):
    grouped = {}
    for row in rows:
        site = sites.get(row.get("ENTITY_ID"))
        event_type = row.get("EVENT_TYPE")
        type_code = LINK_EVENT_TYPES.index(event_type) if event_type in LINK_EVENT_TYPES else None
        if site is None or type_code is None or not row.get("EVENT_UTC"):
            continue
        event_dt = utc_timestamp(row["EVENT_UTC"])
        event_ts = int(event_dt)
        if event_ts < t0:
            continue
        key = (row["ENTITY_ID"], normalize_link_id(row.get("LINK_ID")))
        entry = grouped.get(key)
        if entry is None:
            entry = {"site": site, "row": row, "latest_dt": event_dt, "events": []}
            grouped[key] = entry
        elif event_dt >= entry["latest_dt"]:
            entry["row"] = row
            entry["latest_dt"] = event_dt
        entry["events"].append((event_ts, type_code))
    for (_, link_norm), group in grouped.items():
        circuits = group["site"]["circuits"]
        index = next((i for i, c in enumerate(circuits) if normalize_link_id(c.get("link_id")) == link_norm), None)
        events = collapse_state_changes(sorted(group["events"]))
        if index is None or circuits[index].get("link_role") != "PRIMARY" or is_cellular_circuit(circuits[index]):
            continue
        if len(events) < MIN_FLAP_TRANSITIONS:
            continue
        yield group["site"], index, group["row"], events


def attach_link_flaps(payload, sites, rows, vco_as_of):
    if not vco_as_of:
        return
    end = int(utc_timestamp(vco_as_of))
    t0 = end - FLAP_LOOKBACK_HOURS * 3600
    priority_from = end - FLAP_PRIORITY_HOURS * 3600
    candidates = sorted(
        flap_candidates(sites, rows, t0),
        key=lambda item: (-sum(1 for ts, _ in item[3] if ts >= priority_from), -len(item[3]), -item[3][-1][0]),
    )
    kept_circuits = kept_events = 0
    for site, index, row, events in candidates:
        latest = events[-MAX_FLAP_EVENTS_PER_CIRCUIT:]
        if kept_circuits == MAX_FLAP_CIRCUITS or kept_events + len(latest) > MAX_FLAP_EVENTS_TOTAL:
            break
        site.setdefault("flaps", []).append([
            index,
            edge_index(site, row.get("EDGE_NAME")),
            clip_text(row.get("INTERFACE"), MAX_INTERFACE_CHARS) or "",
            len(events),
            encode_link_events(t0, latest),
        ])
        kept_circuits += 1
        kept_events += len(latest)
    payload["flap_window"] = {"t0": t0, "hours": FLAP_LOOKBACK_HOURS, "types": list(LINK_EVENT_TYPES)}


def epoch_minutes(value):
    cleaned = clean_str(value)
    return int(utc_timestamp(cleaned) // 60) if cleaned else None


def normalize_dataverse_text(value, limit):
    cleaned = clip_text(value, limit)
    return None if not cleaned or cleaned.lower() == "not provided" else cleaned


def dataverse_fields(row):
    sla_days = row.get("SLA_AGE_DAYS")
    return [
        round(float(sla_days) * 24) if sla_days is not None else None,
        1 if to_bool(row.get("ESCALATED")) else 0,
        normalize_dataverse_text(row.get("ACKNOWLEDGED_BY"), MAX_ACK_BY_CHARS),
        epoch_minutes(row.get("ACKNOWLEDGED_UTC")),
        normalize_dataverse_text(row.get("TICKET_TYPE"), MAX_TICKET_TYPE_CHARS),
    ]


def attach_dataverse_tickets(sites, rows):
    stories = {str(s.get("id")): s for site in sites.values() for s in site.get("ado_stories") or []}
    incidents = {
        str(i.get("number")).upper(): i
        for site in sites.values()
        for i in site.get("servicenow_incidents") or []
    }
    active = sorted(
        (row for row in rows if to_bool(row.get("IS_ACTIVE"))),
        key=lambda row: (not to_bool(row.get("ESCALATED")), -float(row.get("SLA_AGE_DAYS") or 0)),
    )
    attached = 0
    for row in active:
        ado_key = clean_str(row.get("ADO_WORK_ITEM_ID"))
        snow_key = clean_str(row.get("SNOW_NUMBER"))
        target = stories.get(str(ado_key)) if ado_key else None
        if target is None and snow_key:
            target = incidents.get(snow_key.upper())
        if target is None or "dv" in target:
            continue
        target["dv"] = dataverse_fields(row)
        vendor_ticket = normalize_dataverse_text(row.get("VENDOR_TICKET"), MAX_VENDOR_TICKET_CHARS)
        if vendor_ticket and not target.get("vendor_ticket"):
            target["vendor_ticket"] = vendor_ticket
        attached += 1
        if attached == MAX_DATAVERSE_TICKETS:
            return


def attach_vendor_ticket_updates(sites, rows):
    if not rows:
        return
    stories = {str(s.get("id")): s for site in sites.values() for s in site.get("ado_stories") or []}
    stories_by_inc = {}
    for site in sites.values():
        for st_item in site.get("ado_stories") or []:
            inc_num = clean_str(st_item.get("incident_number"))
            if inc_num:
                stories_by_inc.setdefault(inc_num.upper(), []).append(st_item)
    incidents = {
        str(i.get("number")).upper(): i
        for site in sites.values()
        for i in site.get("servicenow_incidents") or []
    }
    ordered_rows = sorted(
        rows,
        key=lambda row: str(row.get("CREATED_AT_UTC") or ""),
        reverse=True,
    )
    applied_status_targets = set()
    applied_vt_targets = set()
    for row in ordered_rows:
        ado_key = clean_str(row.get("ADO_WORK_ITEM_ID"))
        snow_key = clean_str(row.get("SNOW_NUMBER"))
        targets = []
        if ado_key:
            if str(ado_key) in stories:
                targets.append(stories[str(ado_key)])
            if snow_key:
                snow_up = snow_key.upper()
                if snow_up in incidents and incidents[snow_up] not in targets:
                    targets.append(incidents[snow_up])
        elif snow_key:
            snow_up = snow_key.upper()
            linked_stories = stories_by_inc.get(snow_up) or []
            if len(linked_stories) == 1:
                targets.append(linked_stories[0])
            if snow_up in incidents and incidents[snow_up] not in targets:
                targets.append(incidents[snow_up])
        if not targets:
            continue
        vendor_ticket = normalize_dataverse_text(row.get("VENDOR_TICKET"), MAX_VENDOR_TICKET_CHARS)
        recovery_status = clean_str(row.get("RECOVERY_STATUS"))
        note = scrub_sre_text(row.get("UPDATE_NOTE_SCRUBBED"))
        for target in targets:
            tid = id(target)
            if vendor_ticket and tid not in applied_vt_targets:
                target["vendor_ticket"] = vendor_ticket
                applied_vt_targets.add(tid)
            if tid not in applied_status_targets:
                applied_status_targets.add(tid)
                if recovery_status:
                    target["recovery_status"] = recovery_status[:80]
                if note:
                    target["update_note"] = note[:240]


def attach_cts_reconciliation(sites, rows):
    if not rows:
        return
    stories = {str(s.get("id")): s for site in sites.values() for s in site.get("ado_stories") or []}
    incidents = {
        str(i.get("number")).upper(): i
        for site in sites.values()
        for i in site.get("servicenow_incidents") or []
    }
    for row in rows:
        state = clean_str(row.get("AUTO_RECOVERY_STATE"))
        if not state:
            continue
        ado_key = clean_str(row.get("ADO_WORK_ITEM_ID"))
        snow_key = clean_str(row.get("SNOW_NUMBER"))
        target = stories.get(str(ado_key)) if ado_key else None
        if target is None and snow_key:
            target = incidents.get(snow_key.upper())
        if target is None:
            continue
        target["auto_recovery_state"] = state
        evidence = clean_str(row.get("EVIDENCE_SUMMARY"))
        if evidence:
            target["auto_recovery_evidence"] = evidence[:200]


MAX_SHARED_ALERT_DISMISSALS = 200


def _visible_sre_event_keys(payload):
    keys = set()
    for ev in payload.get("sre_alerts") or []:
        if isinstance(ev, dict) and ev.get("event_key"):
            keys.add(str(ev["event_key"]))
    for site in payload.get("sites") or []:
        if not isinstance(site, dict):
            continue
        for v in ([site.get("ai_verdict")] if site.get("ai_verdict") else []) + list(site.get("ai_verdicts") or []):
            if isinstance(v, dict) and v.get("event_key"):
                keys.add(str(v["event_key"]))
        obs_items = ([site.get("observe_sre")] if site.get("observe_sre") else []) + list(
            site.get("observe_sre_events") or []
        )
        for ev in obs_items:
            if isinstance(ev, dict) and ev.get("event_key"):
                keys.add(str(ev["event_key"]))
    return keys


def attach_alert_dismissals(payload, rows):
    if not rows:
        return
    visible_keys = _visible_sre_event_keys(payload)
    if not visible_keys:
        return
    dismissed = []
    seen = set()
    for row in rows:
        if not to_bool(row.get("IS_ACTIVE")):
            continue
        event_key = clean_str(row.get("EVENT_KEY"))
        if not event_key or event_key in seen or event_key not in visible_keys:
            continue
        seen.add(event_key)
        dismissed.append(event_key)
        if len(dismissed) >= MAX_SHARED_ALERT_DISMISSALS:
            break
    if dismissed:
        payload["shared_dismissed_sre_alerts"] = dismissed


def _is_campus_site(site):
    if (clean_str(site.get("entity_kind")) or "").upper() == "CAMPUS":
        return True
    if str(site.get("entity_id") or "").upper().startswith("CAMPUS:"):
        return True
    if len((site.get("site_portal") or {}).get("campus_member_codes") or []) > 1:
        return True
    ent_sc = (clean_str(site.get("site_code")) or "").upper()
    for c in site.get("circuits") or []:
        if isinstance(c, dict):
            csc = (clean_str(c.get("site_code") or c.get("_phys_site")) or "").upper()
            if csc and csc != ent_sc:
                return True
    return False


def _circuit_in_physical_site_scope(site, ckt, target_site_upper, is_campus):
    if not isinstance(ckt, dict):
        return False
    if ckt.get("_sql_dism") is False:
        return False
    phys = (clean_str(ckt.get("_phys_site") or ckt.get("site_code")) or "").upper()
    if phys:
        return (not target_site_upper) or (phys == target_site_upper)
    if not is_campus:
        return True
    if "_sql_dism" in ckt:
        return bool(ckt["_sql_dism"])
    ent_sc = (clean_str(site.get("site_code")) or "").upper()
    return bool(target_site_upper and target_site_upper == ent_sc)


def dismissal_ref(site, circuit_ref, *, target_site_code=None):
    raw_ref = clean_str(circuit_ref)
    is_campus = _is_campus_site(site)
    target_upper = (clean_str(target_site_code) or clean_str(site.get("site_code")) or "").upper()
    if not raw_ref:
        return f"site:{target_upper}" if (is_campus and target_upper) else None
    all_circuits = site.get("circuits") or []
    scoped_pairs = [
        (idx, c)
        for idx, c in enumerate(all_circuits)
        if _circuit_in_physical_site_scope(site, c, target_upper, is_campus)
    ]
    scoped_site = {**site, "circuits": [c for _, c in scoped_pairs]}
    match = correlate(scoped_site, ref=raw_ref)
    if match["scope"] == "CIRCUIT":
        for orig_idx, c in scoped_pairs:
            if c.get("link_id") == match["link_id"]:
                return orig_idx
    if match["scope"] == "CIRCUIT_OFF_EDGE":
        return clip_text(match["circuit_ref"], MAX_DISMISSAL_REF_CHARS)
    return clip_text(raw_ref, MAX_DISMISSAL_REF_CHARS)


def attach_cts_dismissals(sites, indexes, rows):
    newest = sorted(
        (row for row in rows if to_bool(row.get("IS_ACTIVE"))),
        key=lambda row: (
            1
            if (clean_str(row.get("DISMISSED_BY")) or "").upper() in ("AUTO_LIFECYCLE", "SNOWFLAKE_CTS_AUTOMATION")
            else 0,
            -(epoch_minutes(row.get("DISMISSED_UTC")) or 0),
        ),
    )
    code_to_entity = indexes[0] if indexes else {}
    attached = 0
    for row in newest:
        raw_site = clean_str(row.get("SITE_CODE"))
        target_site_upper = None
        if raw_site:
            s_up = raw_site.upper()
            entity_id = code_to_entity.get(s_up)
            if entity_id:
                target_site_upper = s_up
            else:
                for cand in extract_site_codes(s_up):
                    if cand in code_to_entity:
                        entity_id = code_to_entity[cand]
                        target_site_upper = cand
                        break
        else:
            entity_id = resolve_entity(indexes, circuit_ref=row.get("CIRCUIT_REF"))
        if not entity_id:
            continue
        site = sites[entity_id]
        is_campus = _is_campus_site(site)
        ref = dismissal_ref(site, row.get("CIRCUIT_REF"), target_site_code=target_site_upper)
        if isinstance(ref, int) and 0 <= ref < len(site.get("circuits") or []):
            ckt_obj = site["circuits"][ref]
            if isinstance(ckt_obj, dict) and not (is_campus and ckt_obj.get("_sql_dism") is False):
                ckt_obj["is_dismissed"] = True
        elif ref is None or (isinstance(ref, str) and ref.startswith("site:")):
            eff_target = target_site_upper or (clean_str(site.get("site_code")) or "").upper()
            for ckt_obj in site.get("circuits") or []:
                if not _circuit_in_physical_site_scope(site, ckt_obj, eff_target, is_campus):
                    continue
                if is_campus and ckt_obj.get("_sql_dism") is False:
                    continue
                if str(ckt_obj.get("link_state") or "").lower() in (
                    "dead", "disconnected", "initial", "unusable"
                ):
                    ckt_obj["is_dismissed"] = True
        if attached < MAX_DISMISSALS:
            site.setdefault("dismissals", []).append([
                ref,
                clip_text(row.get("REASON"), MAX_DISMISSAL_REASON_CHARS),
                clip_text(row.get("DISMISSED_BY"), MAX_DISMISSAL_BY_CHARS),
                clip_text(row.get("NOTE"), MAX_DISMISSAL_NOTE_CHARS),
                epoch_minutes(row.get("DISMISSED_UTC")),
            ])
            attached += 1


SOLARWINDS_STATUS_RANK = {
    "UNMONITORED": 0,
    "GREEN": 1,
    "AMBER": 2,
    "RED": 3,
}


def attach_solarwinds_status(sites, rows, indexes=None):
    if not rows:
        return
    code_to_entity = indexes[0] if indexes else {}
    standalone_owned_codes = {
        (clean_str(s.get("site_code")) or "").upper()
        for eid, s in sites.items()
        if (clean_str(s.get("site_code")) or "")
        and (clean_str(s.get("entity_kind")) or "").upper() != "CAMPUS"
        and not eid.upper().startswith("CAMPUS:")
    }
    by_code = {}
    for entity_id, site in sites.items():
        is_campus = (
            (clean_str(site.get("entity_kind")) or "").upper() == "CAMPUS"
            or entity_id.upper().startswith("CAMPUS:")
        )
        codes = set()
        code = clean_str(site.get("site_code"))
        home_upper = code.upper() if code else ""
        if home_upper:
            codes.add(home_upper)
        if is_campus:
            for member in (site.get("site_portal") or {}).get("campus_member_codes") or []:
                m_clean = clean_str(member)
                if m_clean:
                    m_up = m_clean.upper()
                    if m_up == home_upper or m_up not in standalone_owned_codes:
                        codes.add(m_up)
        if is_campus:
            for edge in site.get("edges") or []:
                e_name = clean_str(edge.get("edge_name"))
                if e_name and len(e_name) >= 7:
                    e_up = e_name[:7].upper()
                    if e_up == home_upper or e_up not in standalone_owned_codes:
                        codes.add(e_up)
        for c in codes:
            by_code.setdefault(c, set()).add(entity_id)
    for code, entity_id in code_to_entity.items():
        if entity_id in sites:
            site = sites[entity_id]
            c_up = code.upper()
            home_upper = (clean_str(site.get("site_code")) or "").upper()
            is_campus = (
                (clean_str(site.get("entity_kind")) or "").upper() == "CAMPUS"
                or entity_id.upper().startswith("CAMPUS:")
            )
            if c_up == home_upper or (is_campus and c_up not in standalone_owned_codes):
                by_code.setdefault(c_up, set()).add(entity_id)

    agg_by_entity = {}
    for row in json_safe(rows):
        code = clean_str(row.get("SITE_CODE"))
        if not code:
            continue
        target_ids = by_code.get(code.upper()) or set()
        status = (clean_str(row.get("LAN_SOLARWINDS_STATUS")) or "UNMONITORED").upper()
        managed = int(row.get("SW_MANAGED_NODES") or 0)
        raw_known = row.get("SW_KNOWN_MANAGED_NODES")
        raw_unk = row.get("SW_NODES_UNKNOWN_STATUS")
        if raw_known is not None and raw_unk is not None:
            known_managed = int(raw_known)
            unknown_nodes = int(raw_unk)
        elif status == "UNMONITORED" and managed > 0:
            known_managed = 0
            unknown_nodes = managed
        else:
            known_managed = managed
            unknown_nodes = max(0, managed - known_managed)
        max_util = rounded(row.get("SW_MAX_UTIL_PCT"), 1)
        as_of = compact_iso_utc(row.get("SW_NODE_AS_OF_UTC"))
        for entity_id in target_ids:
            acc = agg_by_entity.setdefault(entity_id, {
                "status": "UNMONITORED",
                "managed_nodes": 0,
                "known_managed_nodes": 0,
                "nodes_unknown_status": 0,
                "nodes_down": 0,
                "nodes_critical": 0,
                "nodes_warning": 0,
                "nodes_snmp_fail": 0,
                "uplinks_down": 0,
                "high_util_interfaces": 0,
                "max_util_pct": None,
                "bgp_ospf_issues_1h": 0,
                "active_alerts_1h": 0,
                "syslog_critical_15m": 0,
                "as_of_utc": None,
            })
            if SOLARWINDS_STATUS_RANK.get(status, 0) > SOLARWINDS_STATUS_RANK.get(acc["status"], 0):
                acc["status"] = status
            acc["managed_nodes"] += managed
            acc["known_managed_nodes"] += known_managed
            acc["nodes_unknown_status"] += unknown_nodes
            acc["nodes_down"] += int(row.get("SW_NODES_DOWN") or 0)
            acc["nodes_critical"] += int(row.get("SW_NODES_CRITICAL") or 0)
            acc["nodes_warning"] += int(row.get("SW_NODES_WARNING") or 0)
            acc["nodes_snmp_fail"] += int(row.get("SW_NODES_SNMP_FAIL") or 0)
            acc["uplinks_down"] += int(row.get("SW_UPLINKS_DOWN") or 0)
            acc["high_util_interfaces"] += int(row.get("SW_HIGH_UTIL_INTERFACES") or 0)
            if max_util is not None and (acc["max_util_pct"] is None or max_util > acc["max_util_pct"]):
                acc["max_util_pct"] = max_util
            acc["bgp_ospf_issues_1h"] += int(row.get("SW_BGP_OSPF_ISSUES_1H") or 0)
            acc["active_alerts_1h"] += int(row.get("SW_ACTIVE_ALERTS_1H") or 0)
            acc["syslog_critical_15m"] += int(row.get("SYSLOG_CRITICAL_EVENTS_15M") or 0)
            if as_of and (acc["as_of_utc"] is None or as_of > acc["as_of_utc"]):
                acc["as_of_utc"] = as_of

    for entity_id, acc in agg_by_entity.items():
        if acc["status"] == "GREEN" and acc["nodes_unknown_status"] > 0:
            acc["status"] = "AMBER" if acc["known_managed_nodes"] > 0 else "UNMONITORED"
        prior = dict(sites[entity_id].get("solarwinds") or {})
        prior_status = (clean_str(prior.get("status")) or "UNMONITORED").upper()
        if SOLARWINDS_STATUS_RANK.get(prior_status, 0) > SOLARWINDS_STATUS_RANK.get(acc["status"], 0):
            acc["status"] = prior_status
        for count_key in (
            "managed_nodes",
            "known_managed_nodes",
            "nodes_unknown_status",
            "nodes_down",
            "uplinks_down",
            "bgp_ospf_issues_1h",
            "syslog_critical_15m",
        ):
            acc[count_key] = max(int(acc.get(count_key) or 0), int(prior.get(count_key) or 0))
        if acc["status"] == "GREEN" and acc["nodes_unknown_status"] > 0:
            acc["status"] = "AMBER" if acc["known_managed_nodes"] > 0 else "UNMONITORED"
        sites[entity_id]["solarwinds"] = omit_empty(acc)


def _verdict_event_key(entity_id, verdict):
    vid = clean_str(verdict.get("verdict_id")) if isinstance(verdict, dict) else None
    if vid:
        return f"verdict:{vid}"
    ev_ts = (verdict.get("tick_end_utc") or verdict.get("created_at_utc") or "") if isinstance(verdict, dict) else ""
    vc = clean_str(verdict.get("verdict_class")) if isinstance(verdict, dict) else ""
    return f"verdict:{entity_id}:{ev_ts or vc}"


def attach_ai_verdicts(sites, rows):
    if not rows:
        return
    by_code = {}
    for site in sites.values():
        code = clean_str(site.get("site_code"))
        if code:
            by_code.setdefault(code.upper(), []).append(site)
    best_by_entity = {}
    for row in json_safe(rows):
        eid = clean_str(row.get("ENTITY_ID"))
        targets = []
        exact_match = False
        if eid and eid in sites:
            targets = [(eid, sites[eid])]
            exact_match = True
        elif eid and ":" in eid:
            code = eid.split(":", 1)[1].strip().upper()
            targets = [( clean_str(s.get("entity_id")) or "", s) for s in (by_code.get(code) or [])]
        if not targets:
            continue
        raw_mc = row.get("MC_SECTIONS")
        if isinstance(raw_mc, str):
            try:
                raw_mc = json.loads(raw_mc)
            except Exception:
                raw_mc = None
        def _preview_scrub(val, limit=280):
            return clip_text(scrub_sre_text(val), limit)

        raw_focus_ckt = clean_str(row.get("FOCUS_CIRCUIT_ID")) or (
            clean_str(raw_mc.get("focus_circuit_id")) if isinstance(raw_mc, dict) else None
        )
        focus_ckt = (scrub_sre_text(raw_focus_ckt) or "")[:1040] or None if raw_focus_ckt else None
        mc_sections = None
        if isinstance(raw_mc, dict):
            mc_sections = omit_empty({
                "use_case": clean_str(raw_mc.get("use_case")),
                "summary": _preview_scrub(raw_mc.get("summary"), 280),
                "impact": _preview_scrub(raw_mc.get("impact"), 280),
                "evidence": _preview_scrub(raw_mc.get("evidence"), 280),
                "assessment": _preview_scrub(raw_mc.get("assessment"), 280),
                "next_action": _preview_scrub(raw_mc.get("next_action"), 280),
                "recommended_team": clean_str(raw_mc.get("recommended_team")),
                "consensus_status": clean_str(raw_mc.get("consensus_status")),
                "escalate_to_observe_sre": to_bool(raw_mc.get("escalate_to_observe_sre")),
                "observe_sre_summary": _preview_scrub(raw_mc.get("observe_sre_summary"), 280),
                "focus_circuit_id": focus_ckt,
            })
        verdict = omit_empty({
            "verdict_id": clean_str(row.get("VERDICT_ID")),
            "verdict_class": clean_str(row.get("VERDICT_CLASS")),
            "actionable": to_bool(row.get("IS_ACTIONABLE_INCIDENT")),
            "confidence": rounded(row.get("CONFIDENCE"), 2),
            "primary_component": clean_str(row.get("PRIMARY_COMPONENT")),
            "trigger_rule": clean_str(row.get("TRIGGER_RULE")),
            "focus_circuit_id": focus_ckt,
            "root_cause_summary": _preview_scrub(row.get("ROOT_CAUSE_SUMMARY"), 320),
            "recommended_action": _preview_scrub(row.get("RECOMMENDED_ACTION"), 260),
            "mc_sections": mc_sections or None,
            "model_id": clean_str(row.get("MODEL_ID")),
            "created_at_utc": compact_iso_utc(row.get("CREATED_AT_UTC")),
            "tick_end_utc": compact_iso_utc(row.get("TICK_END_UTC")),
        })
        if not verdict.get("verdict_class"):
            continue

        def _sort_ts(raw_val):
            cleaned = clean_str(raw_val)
            if not cleaned:
                return (0, -1.0, "")
            try:
                return (1, utc_timestamp(cleaned), "")
            except ValueError:
                return (0, -1.0, cleaned)

        raw_tick = row.get("TICK_END_UTC")
        raw_created = row.get("CREATED_AT_UTC")
        primary_ts = _sort_ts(raw_tick if clean_str(raw_tick) else raw_created)
        created_ts = _sort_ts(raw_created)
        rank_key = (
            1 if exact_match else 0,
            primary_ts,
            created_ts,
            verdict.get("verdict_id") or "",
            1 if verdict.get("actionable") else 0,
            verdict.get("verdict_class") or "",
        )
        for target_eid, site in targets:
            v_item = dict(verdict)
            v_item["event_key"] = _verdict_event_key(target_eid, v_item)
            bucket = best_by_entity.setdefault(target_eid, {"site": site, "items": []})
            bucket["items"].append((rank_key, v_item))
    for bucket in best_by_entity.values():
        site = bucket["site"]
        items_sorted = sorted(bucket["items"], key=lambda pair: pair[0], reverse=True)
        all_deduped = []
        seen_vkeys = set()
        for _, v_item in items_sorted:
            vk = v_item["event_key"]
            if vk in seen_vkeys:
                continue
            seen_vkeys.add(vk)
            all_deduped.append(v_item)
        if all_deduped:
            top5 = all_deduped[:5]
            site_wide_all = [v for v in all_deduped if not v.get("focus_circuit_id")]
            if site_wide_all and site_wide_all[0] not in top5:
                top5 = top5 + [site_wide_all[0]]
            if site_wide_all:
                site["ai_verdict"] = site_wide_all[0]
            if len(top5) > 1 or not site_wide_all:
                site["ai_verdicts"] = top5


def fetch_verdict_full_detail(session, verdict_id, allowed_verdict_ids=None, allow_unscoped_preload=False):
    vid = clean_str(verdict_id)
    if not vid or not re.match(r"^[A-Za-z0-9_.:-]{2,80}$", vid):
        return None
    if allowed_verdict_ids is not None and vid in allowed_verdict_ids:
        rows = session.sql(VERDICT_DETAIL_DIRECT_SQL, params=[vid]).collect()
    elif allow_unscoped_preload:
        rows = session.sql(VERDICT_DETAIL_SQL, params=[vid]).collect()
    else:
        return None
    if not rows:
        return None
    if hasattr(rows[0], "as_dict"):
        raw_row = rows[0].as_dict()
    elif isinstance(rows[0], dict):
        raw_row = dict(rows[0])
    else:
        return None
    row = json_safe(raw_row)
    raw_mc = row.get("MC_SECTIONS")
    if isinstance(raw_mc, str):
        try:
            raw_mc = json.loads(raw_mc)
        except Exception:
            raw_mc = None

    def _full_scrub_det(val, limit=None):
        s = scrub_sre_text(val)
        if not s:
            return None
        if limit is None or len(s) <= limit:
            return s
        return s[:limit].rstrip()

    _ticket_id_re = re.compile(
        r"^(?:INC\d{6,10}|CHG\d{6,10}|PRB\d{6,10}|RITM\d{6,10}|REQ\d{6,10}|AB#\d{4,10}|[A-Z]{2,6}[-_#]?\d{5,12}|\d{9,10})$",
        re.IGNORECASE,
    )

    def _parse_list_det(val):
        if isinstance(val, str):
            try:
                val = json.loads(val)
            except Exception:
                return []
        if not isinstance(val, list):
            return []
        return [s for s in (_full_scrub_det(x, 2000) for x in val) if s]

    def _parse_tickets_det(val):
        if isinstance(val, str):
            try:
                val = json.loads(val)
            except Exception:
                return []
        if not isinstance(val, list):
            return []
        out = []
        for item in val:
            if isinstance(item, str):
                s = item.strip()
                if _ticket_id_re.fullmatch(s):
                    out.append(s)
                else:
                    sc = _full_scrub_det(s, 200)
                    if sc:
                        out.append(sc)
            elif isinstance(item, dict):
                tid_str = ""
                for k in ("ticket_id", "id", "number", "ticket", "vendor_ticket"):
                    raw_v = item.get(k)
                    if isinstance(raw_v, str) and raw_v.strip():
                        vs = raw_v.strip()
                        tid_str = vs if _ticket_id_re.fullmatch(vs) else (_full_scrub_det(vs, 200) or "")
                        if tid_str:
                            break
                src_v = _full_scrub_det(item.get("source"), 80) if isinstance(item.get("source"), str) else ""
                if tid_str:
                    out.append(f"{tid_str} ({src_v})" if src_v else tid_str)
            elif item is not None:
                s = str(item).strip()
                if _ticket_id_re.fullmatch(s):
                    out.append(s)
                else:
                    sc = _full_scrub_det(s, 200)
                    if sc:
                        out.append(sc)
        return out

    mc_sections = None
    if isinstance(raw_mc, dict):
        mc_sections = omit_empty({
            "use_case": clean_str(raw_mc.get("use_case")),
            "summary": _full_scrub_det(raw_mc.get("summary")),
            "impact": _full_scrub_det(raw_mc.get("impact")),
            "evidence": _full_scrub_det(raw_mc.get("evidence")),
            "assessment": _full_scrub_det(raw_mc.get("assessment")),
            "next_action": _full_scrub_det(raw_mc.get("next_action")),
            "recommended_team": clean_str(raw_mc.get("recommended_team")),
            "consensus_status": clean_str(raw_mc.get("consensus_status")),
            "escalate_to_observe_sre": to_bool(raw_mc.get("escalate_to_observe_sre")),
            "observe_sre_summary": _full_scrub_det(raw_mc.get("observe_sre_summary")),
            "focus_circuit_id": (
                (scrub_sre_text(raw_mc.get("focus_circuit_id")) or "")[:1040] or None
                if clean_str(raw_mc.get("focus_circuit_id"))
                else None
            ),
        })
    return omit_empty({
        "verdict_id": clean_str(row.get("VERDICT_ID")),
        "entity_id": clean_str(row.get("ENTITY_ID")),
        "verdict_class": clean_str(row.get("VERDICT_CLASS")),
        "actionable": to_bool(row.get("IS_ACTIONABLE_INCIDENT")),
        "confidence": rounded(row.get("CONFIDENCE"), 2),
        "primary_component": clean_str(row.get("PRIMARY_COMPONENT")),
        "trigger_rule": clean_str(row.get("TRIGGER_RULE")),
        "focus_circuit_id": (mc_sections or {}).get("focus_circuit_id"),
        "root_cause_summary": _full_scrub_det(row.get("ROOT_CAUSE_SUMMARY")),
        "recommended_action": _full_scrub_det(row.get("RECOMMENDED_ACTION")),
        "corroborating_evidence": _parse_list_det(row.get("CORROBORATING_EVIDENCE")),
        "contradicting_evidence": _parse_list_det(row.get("CONTRADICTING_EVIDENCE")),
        "linked_tickets": _parse_tickets_det(row.get("LINKED_TICKETS")),
        "observe_opal_checked": to_bool(row.get("OBSERVE_OPAL_CHECKED")),
        "mc_sections": mc_sections or None,
        "model_id": clean_str(row.get("MODEL_ID")),
        "created_at_utc": compact_iso_utc(row.get("CREATED_AT_UTC")),
        "tick_end_utc": compact_iso_utc(row.get("TICK_END_UTC")),
    })


def attach_observe_sre_events(payload, sites, rows):
    by_code = {}
    for site in sites.values():
        code = clean_str(site.get("site_code"))
        if code:
            by_code.setdefault(code.upper(), []).append(site)
    events = []
    seen_keys = set()
    for row in json_safe(rows or []):
        eid = clean_str(row.get("ENTITY_ID"))
        sc = (clean_str(row.get("SITE_CODE")) or "").upper()
        site = None
        if eid and eid in sites:
            site = sites[eid]
        elif sc and sc in by_code:
            site = by_code[sc][0]
        elif eid and ":" in eid:
            code = eid.split(":", 1)[1].strip().upper()
            if code in by_code:
                site = by_code[code][0]
        ev_key = clean_str(row.get("EVENT_KEY")) or clean_str(row.get("CHAT_ID"))
        if not ev_key:
            continue
        ev_ts = compact_iso_utc(row.get("EVENT_TIME_UTC")) or compact_iso_utc(row.get("LOADED_AT_UTC"))
        item = omit_empty({
            "event_key": ev_key,
            "chat_id": clean_str(row.get("CHAT_ID")),
            "source": "observe_ai_sre",
            "entity_id": (site.get("entity_id") if site else eid),
            "site_code": (site.get("site_code") if site else sc) or None,
            "display_name": (site.get("display_name") if site else None),
            "edge_name": clean_str(row.get("EDGE_NAME")),
            "alarm_id": clean_str(row.get("ALARM_ID")),
            "monitor_id": clean_str(row.get("MONITOR_ID")),
            "monitor_name": clip_text(row.get("MONITOR_NAME"), 180),
            "severity": clean_str(row.get("SEVERITY")),
            "actor_kind": clean_str(row.get("ACTOR_KIND")),
            "operation": clean_str(row.get("OPERATION")),
            "model_id": clean_str(row.get("MODEL_ID")),
            "observe_alert_url": clean_str(row.get("OBSERVE_ALERT_URL")),
            "observe_chat_url": clean_str(row.get("OBSERVE_CHAT_URL")),
            "observe_sre_summary": clip_text(scrub_sre_text(row.get("OBSERVE_SRE_SUMMARY")), 360),
            "observe_sre_outcome": clean_str(row.get("OBSERVE_SRE_OUTCOME")),
            "event_time_utc": ev_ts,
        })
        if site is not None:
            ev_list = site.setdefault("observe_sre_events", [])
            if not any(existing.get("event_key") == ev_key for existing in ev_list):
                ev_list.append(item)
                ev_list.sort(key=lambda x: (x.get("event_time_utc") or "", x.get("event_key") or ""), reverse=True)
        if ev_key not in seen_keys:
            seen_keys.add(ev_key)
            events.append(item)
    for site in sites.values():
        obs_list = site.get("observe_sre_events")
        if isinstance(obs_list, list):
            if len(obs_list) == 1:
                site["observe_sre"] = obs_list[0]
                site.pop("observe_sre_events", None)
            elif len(obs_list) > 1:
                site.pop("observe_sre", None)
            else:
                site.pop("observe_sre_events", None)
                site.pop("observe_sre", None)
    for site in sites.values():
        ai_list = site.get("ai_verdicts")
        if not isinstance(ai_list, list) or not ai_list:
            single_ai = site.get("ai_verdict")
            ai_list = [single_ai] if isinstance(single_ai, dict) else []
        for ai in ai_list:
            if not isinstance(ai, dict) or not ai.get("verdict_class"):
                continue
            if ai.get("focus_circuit_id"):
                continue
            vc = str(ai.get("verdict_class"))
            is_fp = "FALSE_POSITIVE" in vc.upper()
            if not ai.get("actionable") and is_fp:
                continue
            ev_ts = ai.get("tick_end_utc") or ai.get("created_at_utc")
            ev_key = clean_str(ai.get("event_key")) or _verdict_event_key(site.get("entity_id"), ai)
            if ev_key in seen_keys:
                continue
            seen_keys.add(ev_key)
            mc_sec = ai.get("mc_sections") if isinstance(ai.get("mc_sections"), dict) else {}
            events.append(omit_empty({
                "event_key": ev_key,
                "verdict_id": clean_str(ai.get("verdict_id")),
                "source": "qoe_ai_verdict",
                "entity_id": site.get("entity_id"),
                "site_code": site.get("site_code"),
                "display_name": site.get("display_name"),
                "verdict_class": vc,
                "actionable": bool(ai.get("actionable")),
                "confidence": ai.get("confidence"),
                "primary_component": ai.get("primary_component"),
                "summary": clip_text(mc_sec.get("summary") or ai.get("root_cause_summary"), 280),
                "recommended_team": clean_str(mc_sec.get("recommended_team")),
                "consensus_status": clean_str(mc_sec.get("consensus_status")),
                "escalate_to_observe_sre": bool(mc_sec.get("escalate_to_observe_sre")),
                "observe_sre_summary": clip_text(mc_sec.get("observe_sre_summary"), 280),
                "event_time_utc": ev_ts,
            }))
    if events:
        events.sort(
            key=lambda x: (
                1 if str(x.get("site_code") or "").upper() == "FLEET" else 0,
                1 if x.get("actionable") else 0,
                1 if x.get("source") == "observe_ai_sre" else 0,
                x.get("event_time_utc") or "",
                x.get("event_key") or "",
            ),
            reverse=True,
        )
        payload["sre_alerts"] = events[:16]


def _normalize_chip_state(value, *, allow_active=False):
    raw = (clean_str(value) or "").lower()
    if raw in ("ok", "green"):
        return "ok"
    if raw in ("degraded", "yellow", "amber"):
        return "degraded"
    if raw in ("bad", "red"):
        return "bad"
    if allow_active and raw == "active":
        return "active"
    return "no_data"


def _worst_chip_state(states):
    order = {"no_data": 0, "ok": 1, "degraded": 2, "bad": 3}
    best = "no_data"
    for st in states:
        norm = _normalize_chip_state(st)
        if order[norm] > order[best]:
            best = norm
    return best


def attach_citrix_summary(payload, rows):
    safe_rows = json_safe(rows or [])
    if not safe_rows:
        payload["citrix_summary"] = {
            "status": "awaiting_ingest",
            "total_sessions_connected": None,
            "avg_logon_sec": None,
            "total_user_failures_4h": None,
            "hourly": [],
            "as_of_utc": None,
        }
        return
    ordered = sorted(safe_rows, key=lambda r: clean_str(r.get("HOUR_UTC")) or "")
    latest = ordered[-1]
    hourly = []
    has_attempts_data = False
    for row in ordered[-4:]:
        raw_fail = row.get("USER_CONNECTION_FAILURES")
        raw_att = row.get("ATTEMPTS_TOTAL")
        if raw_fail is not None or raw_att is not None:
            has_attempts_data = True
        hourly.append({
            "hour_utc": compact_iso_utc(row.get("HOUR_UTC")) or clean_str(row.get("HOUR_UTC")),
            "failures": int(raw_fail) if raw_fail is not None else None,
            "attempts": int(raw_att) if raw_att is not None else None,
            "avg_logon_sec": rounded(row.get("HOUR_AVG_LOGON_SEC"), 2),
        })
    total_failures = latest.get("TOTAL_USER_FAILURES")
    if total_failures is None:
        total_failures = latest.get("TOTAL_FAILURES_4H")
    if total_failures is None and has_attempts_data:
        total_failures = sum(item["failures"] for item in hourly if item["failures"] is not None)
    payload["citrix_summary"] = {
        "status": "ok",
        "total_sessions_connected": (
            int(latest["TOTAL_SESSIONS_CONNECTED"])
            if latest.get("TOTAL_SESSIONS_CONNECTED") is not None
            else None
        ),
        "avg_logon_sec": rounded(latest.get("AVG_LOGON_SEC"), 2),
        "total_user_failures_4h": int(total_failures) if total_failures is not None else None,
        "hourly": hourly,
        "as_of_utc": compact_iso_utc(latest.get("AS_OF_UTC")) or clean_str(latest.get("AS_OF_UTC")),
    }


def attach_domain_chips(sites, rows):
    by_code = {}
    for row in json_safe(rows or []):
        code = (clean_str(row.get("SITE_CODE")) or "").upper()
        if code:
            by_code[code] = row
    for site in sites.values():
        codes = []
        primary_code = (clean_str(site.get("site_code")) or "").upper()
        if primary_code:
            codes.append(primary_code)
        ss = site.get("site_portal") if isinstance(site.get("site_portal"), dict) else {}
        for mc in ss.get("campus_member_codes") or []:
            c_up = (clean_str(mc) or "").upper()
            if c_up and c_up not in codes:
                codes.append(c_up)
        matched = [by_code[c] for c in codes if c in by_code]
        wan_default = _normalize_chip_state(site.get("wan_status"))
        wifi_default = _normalize_chip_state(site.get("wireless_status"))
        sw_obj = site.get("solarwinds") if isinstance(site.get("solarwinds"), dict) else {}
        lan_default = _normalize_chip_state(sw_obj.get("status"))
        has_active_chg = any(
            (clean_str(ch.get("window_state")) or "").upper() == "ACTIVE_NOW"
            for ch in (site.get("servicenow_changes") or [])
            if isinstance(ch, dict)
        )
        maint_state = "active" if (
            has_active_chg
            or any(_normalize_chip_state(r.get("MAINT_STATE"), allow_active=True) == "active" for r in matched)
        ) else "no_data"
        if matched:
            wan_st = _worst_chip_state([wan_default, *(r.get("WAN_STATE") for r in matched)])
            lan_st = _worst_chip_state([lan_default, *(r.get("LAN_STATE") for r in matched)])
            wifi_st = _worst_chip_state([wifi_default, *(r.get("WIFI_STATE") for r in matched)])
            citrix_st = _worst_chip_state([r.get("CITRIX_STATE") for r in matched])
            teams_st = _worst_chip_state([r.get("TEAMS_STATE") for r in matched])
            synth_st = _worst_chip_state([r.get("SYNTH_STATE") for r in matched])
            sessions_vals = [int(r["CITRIX_SESSIONS"]) for r in matched if r.get("CITRIX_SESSIONS") is not None]
            fail_vals = [int(r["CITRIX_FAILURES_1H"]) for r in matched if r.get("CITRIX_FAILURES_1H") is not None]
            logon_vals = [
                float(r["CITRIX_AVG_LOGON_SEC"]) for r in matched if r.get("CITRIX_AVG_LOGON_SEC") is not None
            ]
            util_vals = [float(r["WAN_MAX_UTIL_PCT"]) for r in matched if r.get("WAN_MAX_UTIL_PCT") is not None]
            chips = {
                "wan": wan_st,
                "lan": lan_st,
                "wifi": wifi_st,
                "citrix": citrix_st,
                "teams": teams_st,
                "synth": synth_st,
                "maint": maint_state,
            }
            if sessions_vals:
                chips["citrix_sessions"] = sum(sessions_vals)
            if fail_vals:
                chips["citrix_failures_1h"] = sum(fail_vals)
            if logon_vals:
                chips["citrix_avg_logon_sec"] = rounded(sum(logon_vals) / len(logon_vals), 2)
            if util_vals:
                chips["wan_max_util_pct"] = rounded(max(util_vals), 1)
                if isinstance(site.get("telemetry"), dict) and site["telemetry"].get("wan_max_util_pct") is None:
                    site["telemetry"]["wan_max_util_pct"] = chips["wan_max_util_pct"]
        else:
            chips = {
                "wan": wan_default,
                "lan": lan_default,
                "wifi": wifi_default,
                "citrix": "no_data",
                "teams": "no_data",
                "synth": "no_data",
                "maint": maint_state,
            }
            telem_util = (
                site["telemetry"].get("wan_max_util_pct")
                if isinstance(site.get("telemetry"), dict)
                else None
            )
            if telem_util is not None:
                chips["wan_max_util_pct"] = rounded(telem_util, 1)
        site["domain_chips"] = chips


def attach_power_eco(sites, rows):
    if not rows:
        return
    by_site = {}
    for row in json_safe(rows):
        sc = str(row.get("SITE_CODE") or "").strip().upper()
        if not sc:
            continue
        raw_alarms = row.get("ECO_TOP_ALARMS")
        if isinstance(raw_alarms, str):
            try:
                raw_alarms = json.loads(raw_alarms)
            except Exception:
                raw_alarms = []
        top_alarms = raw_alarms[:3] if isinstance(raw_alarms, list) else []
        by_site[sc] = {
            "state": row.get("STATE_ABBR"),
            "county": row.get("COUNTY_NAME_NORM"),
            "bucket_end_utc": row.get("BUCKET_END_UTC"),
            "customers_out": int(row.get("CUSTOMERS_OUT") or 0) if row.get("CUSTOMERS_OUT") is not None else None,
            "outage_pct": rounded(row.get("OUTAGE_PCT"), 4) if row.get("OUTAGE_PCT") is not None else None,
            "severity": row.get("POWER_OUTAGE_SEVERITY") or "NO_DATA",
            "eco_devices": int(row.get("ECO_DEVICE_COUNT") or 0),
            "eco_ups": int(row.get("ECO_UPS_COUNT") or 0),
            "eco_ats_pdu": int(row.get("ECO_ATS_PDU_COUNT") or 0),
            "eco_crit": int(row.get("ECO_OPEN_CRITICAL_ALARMS") or 0),
            "eco_warn": int(row.get("ECO_OPEN_WARNING_ALARMS") or 0),
            "eco_pwr_alarms": int(row.get("ECO_BATTERY_OR_POWER_ALARMS") or 0),
            "eco_comm_lost": int(row.get("ECO_COMM_LOST_DEVICES") or 0),
            "eco_top_alarms": top_alarms,
            "eco_alarms_sync_utc": row.get("ECO_ALARMS_SYNC_UTC"),
            "correlation": str(row.get("POWER_CORRELATION_STATE") or "NORMAL"),
        }
    rank = {
        "CONFIRMED_UTILITY_AND_UPS": 5,
        "ECO_COMM_LOSS_DURING_OUTAGE": 4,
        "ONSITE_UPS_CRITICAL": 3,
        "UTILITY_OUTAGE_NEARBY": 2,
        "UTILITY_OUTAGE_LOW": 1,
        "NORMAL": 0,
    }
    for site in sites.values():
        codes = [str(site.get("site_code") or "").strip().upper()]
        site_portal = site.get("site_portal") or {}
        for m in site_portal.get("campus_member_codes") or []:
            codes.append(str(m).strip().upper())
        matched_pairs = [(c, by_site[c]) for c in dict.fromkeys(codes) if c in by_site]
        if not matched_pairs:
            continue
        matched = [m for _, m in matched_pairs]
        best = max(
            matched,
            key=lambda x: (
                rank.get(x["correlation"], 0),
                int(x["customers_out"] or 0),
                x["eco_pwr_alarms"],
                x["eco_crit"],
                x["eco_devices"],
            ),
        )
        merged_alarms = []
        for m in sorted(
            matched,
            key=lambda x: (rank.get(x["correlation"], 0), x["eco_pwr_alarms"], x["eco_crit"]),
            reverse=True,
        ):
            for al in m.get("eco_top_alarms") or []:
                if len(merged_alarms) < 5:
                    merged_alarms.append(al)
        member_map = {}
        for mc_code, m in matched_pairs:
            member_map[mc_code] = {
                "correlation": m["correlation"],
                "county": m["county"],
                "state": m["state"],
                "customers_out": m["customers_out"],
                "severity": m["severity"],
                "eco_ups": m["eco_ups"],
                "eco_crit": m["eco_crit"],
                "eco_warn": m["eco_warn"],
                "eco_pwr_alarms": m["eco_pwr_alarms"],
                "eco_comm_lost": m["eco_comm_lost"],
            }
        pe_obj = {
            **best,
            "eco_devices": sum(m["eco_devices"] for m in matched),
            "eco_ups": sum(m["eco_ups"] for m in matched),
            "eco_ats_pdu": sum(m["eco_ats_pdu"] for m in matched),
            "eco_crit": sum(m["eco_crit"] for m in matched),
            "eco_warn": sum(m["eco_warn"] for m in matched),
            "eco_pwr_alarms": sum(m["eco_pwr_alarms"] for m in matched),
            "eco_comm_lost": sum(m["eco_comm_lost"] for m in matched),
            "eco_top_alarms": merged_alarms,
        }
        if member_map:
            pe_obj["member_map"] = member_map
        site["power_eco"] = pe_obj


def build_payload(rollup_rows, stream_run_rows, circuit_rows, *, exclusion_rows=None, site_portal_rows=None,
                  edge_rows=None, incident_rows=None, change_rows=None, ado_rows=None,
                  link_event_rows=None, dataverse_rows=None, dismissal_rows=None,
                  solarwinds_rows=None, ai_verdict_rows=None, observe_sre_rows=None,
                  citrix_summary_rows=None, domain_chip_rows=None,
                  vendor_ticket_update_rows=None, cts_reconciliation_rows=None,
                  alert_dismissal_rows=None, power_eco_rows=None):
    sites = {}
    anchors = {}
    for row in json_safe(rollup_rows):
        site = build_site(row)
        sites[site["entity_id"]] = site
        if site["as_of_utc"]:
            anchors[site["entity_id"]] = latest_bucket_timestamp(site["as_of_utc"])

    for row in json_safe(stream_run_rows):
        site = sites.get(row.get("ENTITY_ID"))
        anchor = anchors.get(row.get("ENTITY_ID"))
        if (site is None or anchor is None or row.get("STREAM_KEY") not in site["streams"]
                or row.get("RUN_START_UTC") is None or row.get("STREAM_SCORE") is None
                or not row.get("RUN_LENGTH")):
            continue
        run = compact_run(anchor, row["RUN_START_UTC"], row["RUN_LENGTH"], row["STREAM_SCORE"])
        if run is not None:
            site["streams"][row["STREAM_KEY"]].append(run)

    for row in json_safe(circuit_rows):
        site = sites.get(row.get("ENTITY_ID"))
        if site is not None:
            ckt = {key.lower(): rounded(row.get(key)) for key in CIRCUIT_KEYS}
            if row.get("LOSS_PCT") is not None:
                ckt["loss_pct"] = rounded(row.get("LOSS_PCT"), 4)
            if row.get("MAX_UTIL_PCT") is not None:
                ckt["max_util_pct"] = rounded(row.get("MAX_UTIL_PCT"), 1)
            if row.get("LINK_QUALITY_SCORE") is not None:
                ckt["link_quality_score"] = rounded(row.get("LINK_QUALITY_SCORE"), 2)
            if "IS_DISMISSED" in row and row.get("IS_DISMISSED") is not None:
                sql_d = to_bool(row.get("IS_DISMISSED"))
                ckt["_sql_dism"] = sql_d
                if sql_d:
                    ckt["is_dismissed"] = True
            edge_id_val = clean_str(row.get("EDGE_ID"))
            if edge_id_val:
                ckt["edge_id"] = edge_id_val
            link_key_val = clean_str(row.get("LINK_KEY"))
            if link_key_val:
                ckt["link_key"] = link_key_val
            phys_sc = (clean_str(row.get("PHYSICAL_SITE_CODE") or row.get("SITE_CODE")) or "").upper()
            if phys_sc:
                ckt["_phys_site"] = phys_sc
                ckt["site_code"] = phys_sc
            site["circuits"].append(ckt)

    for site in sites.values():
        for runs in site["streams"].values():
            runs.sort(key=lambda run: run[0])
        if has_12h_wan_dip(site):
            site["has_12h_wan_dip"] = True

    safe_exclusions = json_safe(exclusion_rows or [])
    safe_site_portal = json_safe(site_portal_rows or [])
    safe_edges = json_safe(edge_rows or [])
    safe_incidents = json_safe(incident_rows or [])
    safe_changes = json_safe(change_rows or [])
    safe_ado = json_safe(ado_rows or [])

    for row in safe_exclusions:
        site = sites.get(row.get("ENTITY_ID"))
        if site is not None and row.get("ACTIVE") is not False:
            link_norm = clean_str(row.get("LINK_ID_NORM"))
            reason = clip_text(row.get("REASON"), 160)
            site.setdefault("circuit_exclusions", []).append(omit_empty({
                "LINK_ID_NORM": link_norm,
                "link_id": link_norm,
                "REASON": reason,
                "reason": reason,
                "EXCLUDED_BY": clean_str(row.get("EXCLUDED_BY")),
                "ACTIVE": True,
            }))

    indexes = build_entity_indexes(sites, safe_site_portal, safe_edges)
    incident_entity_map = {}
    incident_circuit_map = {}

    for row in safe_incidents:
        number = clean_str(row.get("NUMBER"))
        if not number:
            continue
        short_desc = row.get("SHORT_DESCRIPTION") or ""
        body = " ".join(
            part for part in (
                clean_str(row.get("DESCRIPTION_TEXT")),
                clean_str(row.get("WORK_NOTES_TEXT")),
            ) if part
        )
        circuit_ref = clean_str(row.get("CIRCUIT_REF"))
        ci_name = clean_str(row.get("CMDB_CI_NAME"))
        entity_id = resolve_entity(
            indexes,
            circuit_ref=circuit_ref,
            ci_name=ci_name,
            title=short_desc,
            body=body,
        )
        if not entity_id:
            continue
        site = sites[entity_id]
        match = correlate(
            site,
            ref=circuit_ref or ci_name,
            text=f"{short_desc} {body}".strip(),
            title=short_desc,
        )
        incident_entity_map[number.upper()] = entity_id
        if match.get("scope") == "CIRCUIT" and match.get("link_id"):
            incident_circuit_map[number.upper()] = match["link_id"]
        elif match.get("scope") == "CIRCUIT_OFF_EDGE" and match.get("circuit_ref"):
            incident_circuit_map[number.upper()] = match["circuit_ref"]
        updated_ts = compact_iso_utc(row.get("UPDATED_UTC"))
        off_edge_ref = match.get("circuit_ref") if match.get("scope") == "CIRCUIT_OFF_EDGE" else None
        site.setdefault("servicenow_incidents", []).append(omit_empty({
            "number": number,
            "state": clean_str(row.get("STATE")),
            "is_active": to_bool(row.get("IS_ACTIVE")),
            "source": clean_str(row.get("SOURCE")),
            "short_description": clip_text(short_desc, MAX_TITLE_CHARS),
            "vendor_ticket": clean_str(row.get("VENDOR_TICKET")),
            "circuit_id": off_edge_ref,
            "updated_utc": updated_ts,
            "match": match,
        }))

    unambiguous_tokens = indexes[2]
    for row in safe_changes:
        number = clean_str(row.get("NUMBER"))
        if not number:
            continue
        title = row.get("SHORT_DESCRIPTION") or ""
        body = row.get("DESCRIPTION_TEXT") or ""
        matched_refs = {}
        for extracted in extract_circuit_strings(f"{title} {body}"):
            for token in core_circuit_tokens(extracted):
                eid = unambiguous_tokens.get(token)
                if eid:
                    matched_refs.setdefault(eid, []).append(extracted)
                    break
        if not matched_refs:
            fallback_eid = resolve_entity(
                indexes,
                parsed_site=clean_str(row.get("SITE_CODE")),
                title=title,
                body=body,
            )
            if fallback_eid:
                matched_refs[fallback_eid] = [None]
        full_text = f"{title} {body}".strip()
        for entity_id, refs in matched_refs.items():
            site = sites[entity_id]
            seen_matches = {}
            for extracted_ref in refs:
                match = correlate(site, ref=extracted_ref, text=full_text, title=title)
                scope = match.get("scope")
                if scope == "CIRCUIT":
                    sig = ("CIRCUIT", match.get("link_id"))
                elif scope == "CIRCUIT_OFF_EDGE":
                    sig = ("CIRCUIT_OFF_EDGE", normalize_link_id(match.get("circuit_ref")))
                elif scope == "MEMBER":
                    sig = ("MEMBER", match.get("site_code"))
                else:
                    sig = ("SITE", None)
                seen_matches.setdefault(sig, match)
            has_specific = any(sig[0] != "SITE" for sig in seen_matches)
            for sig, match in seen_matches.items():
                if has_specific and sig[0] == "SITE":
                    continue
                site.setdefault("servicenow_changes", []).append(omit_empty({
                    "number": number,
                    "window_state": clean_str(row.get("WINDOW_STATE")),
                    "vendor": clean_str(row.get("VENDOR")),
                    "vendor_change_number": clean_str(row.get("VENDOR_CHANGE_NUMBER")),
                    "short_description": clip_text(title, MAX_TITLE_CHARS),
                    "start_utc": compact_iso_utc(row.get("START_UTC")),
                    "end_utc": compact_iso_utc(row.get("END_UTC")),
                    "match": match,
                }))

    first_site = next(iter(sites.values()), {})
    as_of_utc = first_site.get("as_of_utc")
    reference_ts = utc_timestamp(as_of_utc) if as_of_utc else None

    for row in safe_ado:
        work_item_id = row.get("WORK_ITEM_ID")
        if work_item_id is None or not should_include_ado_row(row):
            continue
        title = row.get("TITLE") or ""
        tags = row.get("TAGS") or ""
        body = row.get("DESCRIPTION_TEXT") or ""
        parsed_cid = clean_str(row.get("PARSED_CIRCUIT_ID"))
        inc_num = clean_str(row.get("INCIDENT_NUMBER"))
        entity_id = resolve_entity(
            indexes,
            parsed_site=row.get("PARSED_SITE_CODE"),
            circuit_ref=parsed_cid,
            title=title,
            tags=tags,
            body=body,
            incident_number=inc_num,
            incident_entity_map=incident_entity_map,
        )
        if not entity_id:
            continue
        site = sites[entity_id]
        category = normalize_category(row.get("CATEGORY"))
        inc_link = incident_circuit_map.get(inc_num.upper()) if inc_num else None
        match = correlate(
            site,
            ref=parsed_cid,
            text=f"{title} {body}".strip(),
            tags=tags,
            category=category,
            incident_link_id=inc_link,
            title=title,
        )
        comment_text = clip_text(row.get("LATEST_COMMENT_TEXT"), MAX_COMMENT_CHARS)
        latest_comment = omit_empty({
            "author": clean_str(row.get("LATEST_COMMENT_AUTHOR")),
            "text": comment_text,
        }) if comment_text else None
        team_code = derive_team_short(row.get("AREA_PATH"), row.get("TEAM_SHORT"))
        area_path = CANONICAL_AREA_BY_TEAM.get(team_code) or clean_str(row.get("AREA_PATH"))
        off_edge_ref = match.get("circuit_ref") if match.get("scope") == "CIRCUIT_OFF_EDGE" else None
        site.setdefault("ado_stories", []).append(omit_empty({
            "id": int(work_item_id) if isinstance(work_item_id, (int, float)) else work_item_id,
            "area_path": area_path,
            "team": team_code,
            "category": category,
            "state": clean_str(row.get("STATE")),
            "is_open": to_bool(row.get("IS_OPEN")),
            "title": clip_text(title, MAX_TITLE_CHARS),
            "assigned_to": clean_str(row.get("ASSIGNED_TO")),
            "acknowledged_by": clean_str(row.get("ACKNOWLEDGED_BY")),
            "circuit_id": off_edge_ref or parsed_cid,
            "incident_number": inc_num,
            "vendor": clean_str(row.get("VENDOR")),
            "vendor_ticket": clean_str(row.get("VENDOR_TICKET")),
            "lcon_name": clean_str(row.get("LCON_NAME")),
            "lcon_phone": clean_str(row.get("LCON_PHONE")),
            "execution_status": clean_str(row.get("EXECUTION_STATUS")),
            "disconnect_date": clean_str(row.get("DISCONNECT_DATE")),
            "circuit_inv_url": clean_str(row.get("CIRCUIT_INV_URL")),
            "latest_comment": latest_comment,
            "changed_utc": compact_iso_utc(row.get("CHANGED_UTC")),
            "match": match,
        }))

    for site in sites.values():
        if "servicenow_incidents" in site:
            trimmed_inc = trim_site_incidents(site["servicenow_incidents"])
            if trimmed_inc:
                site["servicenow_incidents"] = trimmed_inc
            else:
                site.pop("servicenow_incidents", None)
        if "servicenow_changes" in site:
            trimmed_chg = trim_site_changes(site["servicenow_changes"])
            if trimmed_chg:
                site["servicenow_changes"] = trimmed_chg
            else:
                site.pop("servicenow_changes", None)
        if "ado_stories" in site:
            trimmed_ado = prioritize_and_cap_site_stories(site["ado_stories"], reference_ts)
            if trimmed_ado:
                site["ado_stories"] = trimmed_ado
            else:
                site.pop("ado_stories", None)

    safe_link_events = json_safe(link_event_rows or [])
    safe_dataverse = json_safe(dataverse_rows or [])
    safe_dismissals = json_safe(dismissal_rows or [])

    vco_as_of = max_timestamp([r.get("LOADED_AT_UTC") for r in safe_link_events])
    dataverse_as_of = max_timestamp(
        [r.get("LOADED_AT_UTC") for r in safe_dataverse]
        + [r.get("LOADED_AT_UTC") for r in safe_dismissals]
    )

    attach_dataverse_tickets(sites, safe_dataverse)
    attach_vendor_ticket_updates(sites, json_safe(vendor_ticket_update_rows or []))
    attach_cts_reconciliation(sites, json_safe(cts_reconciliation_rows or []))
    attach_cts_dismissals(sites, indexes, safe_dismissals)
    for s_clean in sites.values():
        has_site_disms = bool(s_clean.get("dismissals"))
        for c_clean in s_clean.get("circuits") or []:
            if isinstance(c_clean, dict):
                if has_site_disms and c_clean.get("_sql_dism") is False and "is_dismissed" not in c_clean:
                    c_clean["is_dismissed"] = False
                c_clean.pop("_sql_dism", None)
                c_clean.pop("_phys_site", None)

    frame_id = first_site.get("frame_id")
    source_sync = {
        "observe": {"as_of_utc": as_of_utc},
        "servicenow": {
            "as_of_utc": max_timestamp(
                [r.get("UPDATED_UTC") for r in safe_incidents]
                + [r.get("UPDATED_UTC") for r in safe_changes]
            )
        },
        "ado": {
            "as_of_utc": max_timestamp(
                [r.get("LOADED_AT_UTC") or r.get("CHANGED_UTC") for r in safe_ado]
            )
        },
        "site_portal": {"as_of_utc": max_timestamp([r.get("AS_OF_UTC") for r in safe_site_portal])},
        "vco": {"as_of_utc": vco_as_of},
        "dataverse": {"as_of_utc": dataverse_as_of},
    }

    raw_payload = {
        "sites": list(sites.values()),
        "as_of_utc": as_of_utc,
        "frame_id": frame_id,
        "thresholds": THRESHOLDS.copy(),
        "backup_status_scores": BACKUP_STATUS_SCORES.copy(),
        "bucket_minutes": BUCKET_MINUTES,
        "bucket_count": BUCKET_COUNT,
        "source_sync": source_sync,
        "external_links": EXTERNAL_LINKS.copy(),
    }
    attach_link_flaps(raw_payload, sites, safe_link_events, vco_as_of)
    attach_solarwinds_status(sites, solarwinds_rows, indexes=indexes)
    attach_ai_verdicts(sites, ai_verdict_rows)
    attach_observe_sre_events(raw_payload, sites, observe_sre_rows)
    attach_citrix_summary(raw_payload, citrix_summary_rows)
    attach_domain_chips(sites, domain_chip_rows)
    attach_alert_dismissals(raw_payload, json_safe(alert_dismissal_rows or []))
    attach_power_eco(sites, power_eco_rows)

    for site in sites.values():
        _populate_site_primary_lj(site, include_counts=False)
        if site.get("frame_id") == frame_id:
            site.pop("frame_id")
        if site.get("as_of_utc") == as_of_utc:
            site.pop("as_of_utc")

    payload = json_safe(raw_payload)
    enforce_payload_wire_budget(payload, reference_ts)
    return payload


def render_html(data, template):
    marker = "__MC_DATA_INCLUDE__"
    if template.count(marker) != 1:
        raise ValueError("dashboard template must contain exactly one data include marker")
    payload = json.dumps(data, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
    payload = payload.replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")
    return template.replace(marker, f"<script>window.MC_DATA = {payload};</script>", 1)


def _session_connection_lock(session):
    conn = _get_effective_raw_connection(session)
    return _connection_lock(conn) if conn is not None else nullcontext()


def _raw_snowflake_connection(session):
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
        connector = importlib.import_module("snowflake.connector")
        return conn.cursor(connector.DictCursor)
    except Exception:
        return conn.cursor()


def _cursor_rows_as_dicts(cursor):
    rows = cursor.fetchall()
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


def _execute_conn_dicts(conn, query, params=None):
    with _connection_lock(conn):
        formatted_sql = _format_connector_sql(conn, query)
        cursor = _open_dict_cursor(conn)
        try:
            if params is None:
                cursor.execute(formatted_sql)
            else:
                cursor.execute(formatted_sql, tuple(params))
            return _cursor_rows_as_dicts(cursor)
        except Exception as exc:
            if _is_connection_lost_error(exc):
                _mark_connection_force_closed(conn)
            raise
        finally:
            try:
                cursor.close()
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


def _execute_session_conn_dicts(session, conn, query, params=None):
    try:
        return _execute_conn_dicts(conn, query, params=params)
    except Exception as exc:
        if _is_connection_lost_error(exc) and _is_readonly_select_sql(query):
            reconnected = _reconnect_session_raw_connection(session)
            if reconnected is not None and reconnected is not conn:
                return _execute_conn_dicts(reconnected, query, params=params)
        raise


def _query_rows(session, query, params=None):
    conn = _raw_snowflake_connection(session)
    if conn is not None:
        return _execute_session_conn_dicts(session, conn, query, params=params)
    with _session_connection_lock(session):
        if params is None:
            return session.sql(query).collect()
        return session.sql(query, params=list(params)).collect()


def collect_dicts(session, query, params=None):
    return [row.as_dict() if hasattr(row, "as_dict") else dict(row) for row in _query_rows(session, query, params)]


def collect_optional_dicts(session, query, params=None):
    try:
        return collect_dicts(session, query, params=params)
    except Exception as exc:
        logging.getLogger(__name__).warning("Optional enrichment query failed: %s", exc)
        return []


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


def _execute_sync_batch(session, primary_conn, named_queries, max_workers=WORKER_POOL_MAX_SIZE):
    results = {}
    logger = logging.getLogger(__name__)
    _ensure_owner_st_conn(session)
    normalized = []
    for item in named_queries:
        if len(item) == 5:
            key, query, optional, params, fallback_sql = item
        elif len(item) == 4:
            key, query, optional, params = item
            fallback_sql = None
        else:
            key, query, optional = item
            params = None
            fallback_sql = None
        normalized.append((key, query, optional, params, fallback_sql))

    def _run_serial_one(current_conn, key, query, optional, params, fallback_sql=None):
        try:
            return key, _execute_conn_dicts(current_conn, query, params=params), current_conn
        except Exception as exc:
            if _is_connection_lost_error(exc) and _is_readonly_select_sql(query):
                reconnected = _reconnect_session_raw_connection(session)
                if reconnected is not None and reconnected is not current_conn:
                    try:
                        return key, _execute_conn_dicts(reconnected, query, params=params), reconnected
                    except Exception as retry_exc:
                        exc = retry_exc
                        current_conn = reconnected
            if _is_connection_closed(current_conn):
                raise exc
            if fallback_sql:
                logger.warning("Snapshot query %s failed (%s); falling back to canonical query", key, exc)
                return _run_serial_one(current_conn, key, fallback_sql, optional, None, None)
            if not optional:
                raise exc
            logger.warning("Optional enrichment query %s failed: %s", key, exc)
            return key, [], current_conn

    worker_limit = max(1, min(int(max_workers or WORKER_POOL_MAX_SIZE), len(normalized)))
    factory, use_global_pool = _get_worker_conn_factory(session, primary_conn)
    extra_conns = []
    if worker_limit > 1 and callable(factory):
        extra_conns = _borrow_pooled_worker_connections(
            primary_conn, factory, use_global_pool, worker_limit - 1
        )
    all_conns = [primary_conn, *extra_conns]
    if len(all_conns) == 1:
        active_conn = primary_conn
        for key, query, optional, params, fallback_sql in normalized:
            k, rows, active_conn = _run_serial_one(active_conn, key, query, optional, params, fallback_sql)
            results[k] = rows
        return results

    conn_pool = queue.LifoQueue()
    for conn in all_conns:
        conn_pool.put(conn)
    batch_lock = threading.Lock()
    live_worker_count = len(all_conns)

    def _retire_batch_conn(dead_conn):
        nonlocal live_worker_count
        if dead_conn is primary_conn:
            reconnected = _reconnect_session_raw_connection(session, allow_st_lookup=False)
            if reconnected is not None and reconnected is not primary_conn:
                conn_pool.put(reconnected)
                return
        if use_global_pool and dead_conn is not primary_conn:
            with _WORKER_POOL_GUARD:
                if dead_conn in _WORKER_POOL_CONNS:
                    _WORKER_POOL_CONNS.remove(dead_conn)
        replacement = None
        if callable(factory):
            replacements = _borrow_pooled_worker_connections(
                primary_conn, factory, use_global_pool, 1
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

    def _run_pool_query(key, query, optional, params):
        last_exc = None
        for attempt in range(2):
            target_conn = _acquire_batch_conn()
            try:
                return _execute_conn_dicts(target_conn, query, params=params), None
            except Exception as exc:
                last_exc = exc
                should_retry = (
                    attempt == 0
                    and _is_connection_lost_error(exc)
                    and _is_readonly_select_sql(query)
                )
                if not should_retry:
                    return None, exc
            finally:
                if not _is_connection_closed(target_conn):
                    conn_pool.put(target_conn)
                else:
                    _retire_batch_conn(target_conn)
        return None, last_exc

    def _task(spec):
        key, query, optional, params, fallback_sql = spec
        rows, err = _run_pool_query(key, query, optional, params)
        if err is None:
            return key, rows
        if fallback_sql:
            logger.warning("Snapshot query %s failed (%s); falling back to canonical query", key, err)
            fb_rows, fb_err = _run_pool_query(key, fallback_sql, optional, None)
            if fb_err is None:
                return key, fb_rows
            err = fb_err
        if optional:
            logger.warning("Optional enrichment query %s failed: %s", key, err)
            return key, []
        raise err

    try:
        with ThreadPoolExecutor(max_workers=len(all_conns)) as pool:
            for key, rows in pool.map(_task, normalized):
                results[key] = rows
    finally:
        _return_pooled_worker_connections(extra_conns, use_global_pool)
    if _is_connection_closed(primary_conn) and _raw_snowflake_connection(session) is primary_conn:
        _reconnect_session_raw_connection(session)
    return results


def _fetch_generation_status(session, generation_id):
    rows = collect_optional_dicts(session, FAST_GEN_STATUS_SQL, params=[generation_id])
    if not rows:
        rows = collect_optional_dicts(session, FAST_GEN_STATUS_LEGACY_SQL, params=[generation_id])
    return rows[0] if rows else None


def _is_generation_published(session, generation_id):
    rows = collect_optional_dicts(session, FAST_GEN_ACTIVE_COUNT_SQL, params=[generation_id])
    if not rows:
        return False
    row = rows[0]
    cnt = row.get("CNT")
    if cnt is None:
        cnt = next(iter(row.values()), 0)
    return int(cnt or 0) > 0


def _resolve_snapshot_meta(session, generation_id=None):
    requested = str(generation_id or "").strip()
    if requested:
        gen_row = _fetch_generation_status(session, requested)
        if not gen_row:
            raise PublishedFrameChanged(f"Snapshot generation {requested} was superseded before load")
        return {
            "generation_id": requested,
            "frame_id": str(gen_row.get("FRAME_ID") or ""),
            "expected_rollup_rows": int(gen_row.get("ROLLUP_ROWS") or 0),
            "snap_schema_version": int(gen_row.get("SNAP_SCHEMA_VERSION") or 1),
        }
    rows = collect_optional_dicts(session, FAST_META_SQL)
    if not rows:
        rows = collect_optional_dicts(session, FAST_META_LEGACY_SQL)
    if not rows:
        return None
    row = rows[0]
    if not bool(row.get("IS_FRESH")) or not row.get("FRAME_ID"):
        return None
    current_gen = str(row.get("GENERATION_ID") or "").strip()
    if not current_gen:
        return None
    gen_row = _fetch_generation_status(session, current_gen)
    expected_rollup_rows = int(gen_row.get("ROLLUP_ROWS") or 0) if gen_row else 0
    schema_ver = int(
        (gen_row.get("SNAP_SCHEMA_VERSION") if gen_row else None)
        or row.get("SNAP_SCHEMA_VERSION")
        or 1
    )
    return {
        "generation_id": current_gen,
        "frame_id": str(row["FRAME_ID"]),
        "source_as_of_utc": row.get("SOURCE_AS_OF_UTC"),
        "expected_rollup_rows": expected_rollup_rows,
        "snap_schema_version": schema_ver,
    }


def build_netops_data_fast(session, generation_id=None):
    conn = _raw_snowflake_connection(session)
    if conn is None:
        return _build_netops_data_canonical(session)
    meta = _resolve_snapshot_meta(session, generation_id=generation_id)
    if meta is None:
        return _build_netops_data_canonical(session)
    gen_id = meta["generation_id"]
    expected_rollup_rows = int(meta.get("expected_rollup_rows") or 0)
    use_v2_enrichment_snaps = int(meta.get("snap_schema_version") or 1) >= 2
    enrichment_queries = (
        [
            ("incident_rows", FAST_SERVICENOW_INCIDENTS_SQL, True, (gen_id,), SERVICENOW_INCIDENTS_SQL),
            ("change_rows", FAST_SERVICENOW_CHANGES_SQL, True, (gen_id,), SERVICENOW_CHANGES_SQL),
            ("dataverse_rows", FAST_DATAVERSE_TICKETS_SQL, True, (gen_id,), DATAVERSE_TICKETS_SQL),
            ("dismissal_rows", FAST_CTS_DISMISSALS_SQL, True, (gen_id,), CTS_DISMISSALS_SQL),
            ("ai_verdict_rows", FAST_AI_VERDICTS_SQL, True, (gen_id,), AI_VERDICTS_SQL),
            ("citrix_summary_rows", FAST_CITRIX_SUMMARY_SQL, True, (gen_id,), CITRIX_SUMMARY_SQL),
            ("domain_chip_rows", FAST_SITE_DOMAIN_CHIPS_SQL, True, (gen_id,), SITE_DOMAIN_CHIPS_SQL),
        ]
        if use_v2_enrichment_snaps
        else [
            ("incident_rows", SERVICENOW_INCIDENTS_SQL, True, None),
            ("change_rows", SERVICENOW_CHANGES_SQL, True, None),
            ("dataverse_rows", DATAVERSE_TICKETS_SQL, True, None),
            ("dismissal_rows", CTS_DISMISSALS_SQL, True, None),
            ("ai_verdict_rows", AI_VERDICTS_SQL, True, None),
            ("citrix_summary_rows", CITRIX_SUMMARY_SQL, True, None),
            ("domain_chip_rows", SITE_DOMAIN_CHIPS_SQL, True, None),
        ]
    )
    batch = _execute_sync_batch(
        session,
        conn,
        [
            ("rollups", FAST_ROLLUP_SQL, False, (gen_id,)),
            ("stream_runs", FAST_STREAM_RUN_SQL, False, (gen_id,)),
            ("circuits", FAST_CIRCUIT_SQL, False, (gen_id, gen_id)),
            ("exclusions", EXCLUSION_SQL, True, None),
            ("site_portal_rows", SITE_PORTAL_SQL, True, None),
            ("edge_rows", FAST_EDGE_INVENTORY_SQL, True, (gen_id,)),
            ("ado_rows", ADO_WORKITEMS_SQL, True, None),
            ("link_event_rows", FAST_LINK_TRANSITIONS_SQL, True, (gen_id,)),
            ("solarwinds_rows", FAST_SOLARWINDS_SITE_SQL, True, (gen_id,)),
            ("observe_sre_rows", OBSERVE_AI_SRE_EVENTS_SQL, True, None),
            ("vendor_ticket_update_rows", VENDOR_TICKET_UPDATES_SQL, True, None),
            ("cts_reconciliation_rows", CTS_AUTO_RECONCILIATION_SQL, True, None),
            ("alert_dismissal_rows", ALERT_DISMISSALS_SQL, True, None),
            ("power_eco_rows", POWER_ECO_SQL, True, None),
            ("ondemand_ai_verdict_rows", ONDEMAND_AI_VERDICTS_SQL, True, None),
            *enrichment_queries,
        ],
    )
    rollups = [{k: v for k, v in row.items() if k != "SNAP_GEN_ID"} for row in batch["rollups"]]
    if not _is_generation_published(session, gen_id) or (
        expected_rollup_rows > 0 and len(rollups) < expected_rollup_rows
    ):
        raise PublishedFrameChanged(f"Snapshot generation {gen_id} was evicted during batch read")
    final_conn = _raw_snowflake_connection(session)
    if final_conn is not None and _is_connection_closed(final_conn):
        raise RuntimeError("Primary Snowflake connection closed during Network Operations build")
    if not rollups:
        return build_payload([], [], [])
    return build_payload(
        rollups,
        batch["stream_runs"],
        batch["circuits"],
        exclusion_rows=batch["exclusions"],
        site_portal_rows=batch["site_portal_rows"],
        edge_rows=batch["edge_rows"],
        incident_rows=batch["incident_rows"],
        change_rows=batch["change_rows"],
        ado_rows=batch["ado_rows"],
        link_event_rows=batch["link_event_rows"],
        dataverse_rows=batch["dataverse_rows"],
        dismissal_rows=batch["dismissal_rows"],
        solarwinds_rows=batch["solarwinds_rows"],
        ai_verdict_rows=list(batch["ai_verdict_rows"] or []) + list(batch.get("ondemand_ai_verdict_rows") or []),
        observe_sre_rows=batch["observe_sre_rows"],
        citrix_summary_rows=batch["citrix_summary_rows"],
        domain_chip_rows=batch["domain_chip_rows"],
        vendor_ticket_update_rows=batch["vendor_ticket_update_rows"],
        cts_reconciliation_rows=batch["cts_reconciliation_rows"],
        alert_dismissal_rows=batch["alert_dismissal_rows"],
        power_eco_rows=batch.get("power_eco_rows"),
    )


def _build_netops_data_canonical(session):
    rollups = collect_dicts(session, ROLLUP_SQL)
    if not rollups:
        return build_payload([], [], [])
    frame_id = rollups[0]["FRAME_ID"]
    stream_runs = collect_dicts(session, STREAM_RUN_SQL)
    circuits = collect_dicts(session, CIRCUIT_SQL)
    latest_frames = collect_dicts(session, LATEST_FRAME_SQL)
    if not latest_frames:
        raise RuntimeError("no published frame available during dashboard fetch")
    if latest_frames[0]["FRAME_ID"] != frame_id:
        raise PublishedFrameChanged("published frame changed during dashboard fetch; refresh to retry")
    exclusions = collect_optional_dicts(session, EXCLUSION_SQL)
    site_portal_rows = collect_optional_dicts(session, SITE_PORTAL_SQL)
    edge_rows = collect_optional_dicts(session, EDGE_INVENTORY_SQL)
    incident_rows = collect_optional_dicts(session, SERVICENOW_INCIDENTS_SQL)
    change_rows = collect_optional_dicts(session, SERVICENOW_CHANGES_SQL)
    ado_rows = collect_optional_dicts(session, ADO_WORKITEMS_SQL)
    link_event_rows = collect_optional_dicts(session, LINK_TRANSITIONS_SQL)
    dataverse_rows = collect_optional_dicts(session, DATAVERSE_TICKETS_SQL)
    dismissal_rows = collect_optional_dicts(session, CTS_DISMISSALS_SQL)
    solarwinds_rows = collect_optional_dicts(session, SOLARWINDS_SITE_SQL)
    ai_verdict_rows = collect_optional_dicts(session, AI_VERDICTS_SQL)
    observe_sre_rows = collect_optional_dicts(session, OBSERVE_AI_SRE_EVENTS_SQL)
    citrix_summary_rows = collect_optional_dicts(session, CITRIX_SUMMARY_SQL)
    domain_chip_rows = collect_optional_dicts(session, SITE_DOMAIN_CHIPS_SQL)
    vendor_ticket_update_rows = collect_optional_dicts(session, VENDOR_TICKET_UPDATES_SQL)
    cts_reconciliation_rows = collect_optional_dicts(session, CTS_AUTO_RECONCILIATION_SQL)
    alert_dismissal_rows = collect_optional_dicts(session, ALERT_DISMISSALS_SQL)
    power_eco_rows = collect_optional_dicts(session, POWER_ECO_SQL)
    ai_verdict_rows = ai_verdict_rows + collect_optional_dicts(session, ONDEMAND_AI_VERDICTS_SQL)
    return build_payload(
        rollups,
        stream_runs,
        circuits,
        exclusion_rows=exclusions,
        site_portal_rows=site_portal_rows,
        edge_rows=edge_rows,
        incident_rows=incident_rows,
        change_rows=change_rows,
        ado_rows=ado_rows,
        link_event_rows=link_event_rows,
        dataverse_rows=dataverse_rows,
        dismissal_rows=dismissal_rows,
        solarwinds_rows=solarwinds_rows,
        ai_verdict_rows=ai_verdict_rows,
        observe_sre_rows=observe_sre_rows,
        citrix_summary_rows=citrix_summary_rows,
        domain_chip_rows=domain_chip_rows,
        vendor_ticket_update_rows=vendor_ticket_update_rows,
        cts_reconciliation_rows=cts_reconciliation_rows,
        alert_dismissal_rows=alert_dismissal_rows,
        power_eco_rows=power_eco_rows,
    )


def build_netops_data(session, generation_id=None):
    if _raw_snowflake_connection(session) is not None:
        return build_netops_data_fast(session, generation_id=generation_id)
    return _build_netops_data_canonical(session)
