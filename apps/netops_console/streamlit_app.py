import datetime
import json
import logging
import re
import sys
import time
import uuid
from pathlib import Path

import streamlit as st
import streamlit.components.v1 as components

ENRICHMENT_CACHE_TTL_SECONDS = 300
ENRICHMENT_FRESHNESS_SQL = (
    "SELECT "
    "(SELECT MAX(LOADED_AT_UTC) FROM {source}.V_NETOPS_ADO_WORKITEMS_LIVE) AS ADO_TS, "
    "(SELECT MAX(LOADED_AT_UTC) FROM {source}.V_NETOPS_LINK_TRANSITIONS_7D) AS VCO_TS, "
    "(SELECT MAX(LOADED_AT_UTC) FROM {source}.V_NETOPS_CRM_CARRIER_TICKETS) AS DV_TS, "
    "(SELECT MAX(LOADED_AT_UTC) FROM {source}.V_NETOPS_CTS_DISMISSALS) AS DISMISS_TS, "
    "(SELECT MAX(UPDATED_UTC) FROM {source}.V_NETOPS_SERVICENOW_INCIDENTS_14D) AS INC_TS, "
    "(SELECT MAX(UPDATED_UTC) FROM {source}.V_NETOPS_SERVICENOW_CHANGES_WINDOW) AS CHG_TS, "
    "(SELECT MAX(SW_NODE_AS_OF_UTC) FROM {source}.V_NETOPS_SOLARWINDS_SITE_CURRENT) AS SW_TS, "
    "(SELECT MAX(CREATED_AT_UTC) FROM {source}.QOE_AI_INVESTIGATION_VERDICT "
    "WHERE CREATED_AT_UTC >= DATEADD('hour', -24, CURRENT_TIMESTAMP())) AS AI_TS"
)
FAST_FRESHNESS_SQL = (
    "SELECT FRAME_ID, GENERATION_ID, ADO_TS, VCO_TS, DV_TS, DISMISS_TS, INC_TS, CHG_TS, SW_TS, AI_TS, "
    "(REFRESHED_AT_UTC >= DATEADD('minute', -12, CURRENT_TIMESTAMP())) AS IS_FRESH "
    "FROM {source}.NETOPS_SNAP_META LIMIT 1"
)

APP_DIRECTORY = Path(__file__).resolve().parent
if str(APP_DIRECTORY) not in sys.path:
    sys.path.insert(0, str(APP_DIRECTORY))

IFRAME_HEIGHT = 860
FULL_VIEWPORT_CSS = """
<style>
  .stApp, [data-testid="stAppViewContainer"] {
    background: #0b0f16 !important;
    color: #e9eef5 !important;
  }
  .block-container, [data-testid="stMainBlockContainer"] {
    padding: 0.25rem 0.45rem 0.2rem !important;
    max-width: 100% !important;
  }
  header[data-testid="stHeader"], footer:not(.footer) { display: none !important; }
  iframe[srcdoc], div[data-testid="stIFrame"] iframe, div[data-testid="stHtml"] iframe {
    height: calc(100vh - 64px) !important;
    min-height: 560px !important;
    width: 100% !important;
    border: 0 !important;
  }
</style>
"""


def _has_raw_snowflake_connection(session):
    conn = getattr(session, "connection", None)
    return (
        conn is not None
        and callable(getattr(conn, "cursor", None))
        and isinstance(getattr(conn, "_paramstyle", None), str)
    )


def active_snowpark_session():
    from netops_data import resolve_snowpark_session

    return resolve_snowpark_session(st)


def fetch_latest_frame_id():
    from netops_data import LATEST_FRAME_SQL, collect_dicts

    rows = collect_dicts(active_snowpark_session(), LATEST_FRAME_SQL)
    if not rows:
        return None
    val = rows[0].get("FRAME_ID")
    if val is None:
        val = next(iter(rows[0].values()), None)
    return str(val) if val is not None else None


def _build_snapshot_refresh_token(row, frame_id=None, bucket=None):
    resolved_frame = str(row["FRAME_ID"]) if frame_id is None else str(frame_id)
    resolved_bucket = int(time.time() // ENRICHMENT_CACHE_TTL_SECONDS) if bucket is None else bucket
    stamps = "|".join(
        str(row.get(key) or "")
        for key in (
            "GENERATION_ID", "ADO_TS", "VCO_TS", "DV_TS", "DISMISS_TS", "INC_TS", "CHG_TS", "SW_TS", "AI_TS"
        )
    )
    return f"{resolved_frame}|{resolved_bucket}|{stamps}"


def _extract_generation_id(refresh_token):
    parts = str(refresh_token or "").split("|")
    if len(parts) >= 11 and parts[2]:
        return parts[2]
    return None


def resolve_dashboard_target(session=None):
    from netops_data import SOURCE, collect_optional_dicts

    if session is None:
        try:
            session = active_snowpark_session()
        except Exception:
            frame_id = fetch_latest_frame_id()
            return frame_id, fetch_refresh_token(frame_id)
    if _has_raw_snowflake_connection(session):
        fast_rows = collect_optional_dicts(session, FAST_FRESHNESS_SQL.format(source=SOURCE))
        if (
            fast_rows
            and fast_rows[0].get("IS_FRESH")
            and fast_rows[0].get("FRAME_ID") is not None
            and fast_rows[0].get("GENERATION_ID")
        ):
            row = fast_rows[0]
            frame_id = str(row["FRAME_ID"])
            return frame_id, _build_snapshot_refresh_token(row, frame_id=frame_id)
    frame_id = fetch_latest_frame_id()
    return frame_id, fetch_refresh_token(frame_id)


def fetch_refresh_token(frame_id=None):
    from netops_data import SOURCE, collect_optional_dicts

    try:
        session = active_snowpark_session()
    except Exception:
        resolved_frame = fetch_latest_frame_id() if frame_id is None else frame_id
        return str(resolved_frame) if resolved_frame is not None else None
    bucket = int(time.time() // ENRICHMENT_CACHE_TTL_SECONDS)
    if _has_raw_snowflake_connection(session):
        fast_rows = collect_optional_dicts(session, FAST_FRESHNESS_SQL.format(source=SOURCE))
        if fast_rows and fast_rows[0].get("IS_FRESH") and fast_rows[0].get("FRAME_ID") is not None:
            row = fast_rows[0]
            return _build_snapshot_refresh_token(row, frame_id=frame_id, bucket=bucket)
    resolved_frame = fetch_latest_frame_id() if frame_id is None else frame_id
    rows = collect_optional_dicts(session, ENRICHMENT_FRESHNESS_SQL.format(source=SOURCE))
    if not rows:
        return f"{resolved_frame}|{bucket}"
    row = rows[0]
    stamps = "|".join(
        str(row.get(key) or "")
        for key in ("ADO_TS", "VCO_TS", "DV_TS", "DISMISS_TS", "INC_TS", "CHG_TS", "SW_TS", "AI_TS")
    )
    return f"{resolved_frame}|{bucket}|{stamps}"


_V2_COMPONENT_CACHE = {}


def _extract_between(text, start_token, end_token):
    if start_token not in text:
        return None
    after_start = text.split(start_token, 1)[1]
    if end_token not in after_start:
        return None
    return after_start.split(end_token, 1)[0]


def _extract_v2_parts(template_text):
    css_raw = _extract_between(template_text, "<style>", "</style>")
    body_src = _extract_between(template_text, "<body>", "__MC_DATA_INCLUDE__")
    after_marker = template_text.split("__MC_DATA_INCLUDE__", 1)[1] if "__MC_DATA_INCLUDE__" in template_text else None
    script_src = _extract_between(after_marker, "<script>", "</script>") if after_marker is not None else None
    if css_raw is None or body_src is None or script_src is None:
        return None
    css_src = css_raw if "\n" in css_raw.strip() else css_raw.replace("}", "}\n", 1)
    if "\n" not in css_src.strip():
        css_src = ":root{}\n" + css_src
    scoped_css = css_src.replace(
        "body{",
        "body, [data-testid=\"stBidiComponentRegular\"], #mc-v2-host{",
        1,
    )
    js_src = (
        "export default function(component) {\n"
        " const cleanup = () => { if (typeof window.__cleanupNetOps === 'function')"
        " window.__cleanupNetOps(); };\n"
        " const { data, parentElement } = component;\n"
        " window.__mcTriggerOperatorAction = function(p) {"
        " if (typeof component.setTriggerValue === 'function')"
        " component.setTriggerValue('operator_action', JSON.stringify(p)); };\n"
        " let parsed = data;\n"
        " if (typeof data === 'string') { try { parsed = JSON.parse(data); } catch { parsed = {}; } }\n"
        " const sitesNode = parentElement ? parentElement.querySelector('#sites') : document.getElementById('sites');\n"
        " if (typeof window.__applyNetOpsData === 'function' && sitesNode"
        " && window.__mcBoundSitesNode === sitesNode) {\n"
        "  window.__applyNetOpsData(parsed);\n"
        "  return cleanup;\n"
        " }\n"
        " window.MC_DATA = parsed || {};\n"
        " if (parentElement) {\n"
        "  let styleEl = parentElement.querySelector('style[data-mc-style=\"1\"]')"
        "   || parentElement.querySelector('style');\n"
        "  if (!styleEl) {\n"
        "   styleEl = document.createElement('style');\n"
        "   styleEl.textContent = " + json.dumps(scoped_css) + ";\n"
        "  } else {\n"
        "   styleEl.textContent = " + json.dumps(scoped_css) + ";\n"
        "  }\n"
        "  styleEl.setAttribute('data-mc-style', '1');\n"
        "  let host = parentElement.querySelector('#mc-v2-host');\n"
        "  if (!host) { host = document.createElement('div'); host.id = 'mc-v2-host'; }\n"
        "  host.innerHTML = " + json.dumps(body_src) + ";\n"
        "  parentElement.replaceChildren(styleEl, host);\n"
        " }\n"
        " (function(){" + script_src + "})();\n"
        " window.__mcBoundSitesNode = parentElement"
        " ? parentElement.querySelector('#sites') : document.getElementById('sites');\n"
        " return cleanup;\n"
        "}"
    )
    return {"css": css_src, "html": body_src, "js": js_src}


def _get_v2_component(template_mtime):
    v2 = getattr(getattr(st, "components", None), "v2", None)
    comp_fn = getattr(v2, "component", None)
    if not callable(comp_fn):
        return None
    cached = _V2_COMPONENT_CACHE.get(template_mtime)
    if cached is not None:
        return cached
    template_text = (APP_DIRECTORY / "netops_console.html").read_text(encoding="utf-8")
    parts = _extract_v2_parts(template_text)
    if parts is None:
        return None
    try:
        mounted = comp_fn(
            "netops_live_shell",
            html=parts["html"],
            css=parts["css"],
            js=parts["js"],
            isolate_styles=False,
        )
    except Exception:
        return None
    _V2_COMPONENT_CACHE.clear()
    _V2_COMPONENT_CACHE[template_mtime] = mounted
    return mounted


@st.cache_data(max_entries=2, ttl=ENRICHMENT_CACHE_TTL_SECONDS, show_spinner=False)
def load_cached_dashboard_data(frame_id, template_mtime, refresh_token=""):
    from netops_data import PublishedFrameChanged, build_netops_data

    generation_id = _extract_generation_id(refresh_token)
    data = build_netops_data(active_snowpark_session(), generation_id=generation_id)
    if str(data["frame_id"]) != str(frame_id) and data["sites"]:
        raise PublishedFrameChanged("published frame changed before dashboard fetch; retry required")
    return data


@st.cache_data(max_entries=2, ttl=ENRICHMENT_CACHE_TTL_SECONDS, show_spinner=False)
def load_cached_dashboard_html(frame_id, template_mtime, refresh_token=""):
    from netops_data import render_html

    data = load_cached_dashboard_data(frame_id, template_mtime, refresh_token=refresh_token)
    template = (APP_DIRECTORY / "netops_console.html").read_text(encoding="utf-8")
    return render_html(data, template)


def _load_dashboard_with_retry(loader_fn, template_mtime):
    from netops_data import PublishedFrameChanged

    for attempt in range(2):
        try:
            frame_id, refresh_token = resolve_dashboard_target()
            if refresh_token and refresh_token != str(frame_id):
                result = loader_fn(frame_id, template_mtime, refresh_token=refresh_token)
            else:
                result = loader_fn(frame_id, template_mtime)
            session_state = getattr(st, "session_state", None)
            if session_state is not None:
                session_state["_mc_last_refresh_token"] = refresh_token
            return frame_id, refresh_token, result
        except PublishedFrameChanged:
            logging.getLogger(__name__).exception("Published frame changed during dashboard fetch")
            if attempt == 1:
                raise


def load_dashboard_payload_with_retry(template_mtime):
    return _load_dashboard_with_retry(load_cached_dashboard_data, template_mtime)


def load_dashboard_html(template_mtime):
    frame_id, _refresh_token, html = _load_dashboard_with_retry(load_cached_dashboard_html, template_mtime)
    return frame_id, html


RECOVERY_STATUS_OPTIONS = (
    "Awaiting Vendor Response",
    "Vendor Investigating",
    "Technician Dispatched",
    "Repair In Progress",
    "Monitoring After Repair",
    "Resolved - Pending Confirmation",
    "Closed",
)
DISMISSAL_REASON_OPTIONS = (
    "In Provisioning",
    "Decommissioned",
    "Incorrect Alert",
    "Other",
)
ALLOWED_OPERATOR_NOTE_CODES = (
    "",
    "CARRIER_DISPATCHED",
    "FIBER_SPLICE_IN_PROGRESS",
    "CPE_POWER_VERIFIED",
    "WAITING_ON_SITE_ACCESS",
    "MONITORING_POST_REPAIR",
    "CONFIRMED_RESOLVED",
)
ALLOWED_ALERT_DISMISSAL_REASONS = (
    "ACKNOWLEDGED_IN_WORK",
    "KNOWN_MAINTENANCE",
    "DECOMMISSION",
    "TEST_AND_TURN_UP",
    "FALSE_POSITIVE",
    "RESTORED",
)
AUTHORIZED_OPERATOR_ROLE_QUERIES = (
    "SHOW GRANTS OF ROLE NETOPS_ENG_ROLE",
    "SHOW GRANTS OF ROLE NETOPS_ADMIN_ROLE",
    "SHOW GRANTS OF ROLE NETOPS_ADMIN_ROLE",
    "SHOW GRANTS OF ROLE NETOPS_INFRA_ROLE",
)
AI_INVESTIGATE_ROLE_QUERIES = (
    "SHOW GRANTS OF ROLE NETOPS_ENG_ROLE",
    "SHOW GRANTS OF ROLE NETOPS_ADMIN_ROLE",
)
OPERATOR_USERS_CACHE_TTL_SECONDS = 300
_OPERATOR_USERS_CACHE = {"ts": 0.0, "users": frozenset()}
_AI_INVESTIGATE_USERS_CACHE = {"ts": 0.0, "users": frozenset()}
SAFE_SITE_CODE_RE = __import__("re").compile(r"^[A-Z0-9]{4,12}$")
SAFE_TOKEN_RE = __import__("re").compile(r"^[A-Za-z0-9._:/# -]{1,120}$")
SAFE_ALERT_EVENT_KEY_RE = __import__("re").compile(r"^[^\x00-\x1f\x7f]{1,600}$")
SAFE_VENDOR_NAME_RE = __import__("re").compile(r"^[A-Za-z0-9 _.&/'()-]{1,80}$")
SAFE_SNOW_NUMBER_RE = __import__("re").compile(r"^INC\d{6,12}$", __import__("re").IGNORECASE)
BARE_9_OR_10_DIGIT_RE = __import__("re").compile(r"(?<![A-Za-z0-9])\d{9,10}(?![A-Za-z0-9])")


def _validate_carrier_or_circuit_id(value, field_name, *, max_len=120):
    cleaned = _validate_operator_token(value, field_name, required=False, max_len=max_len)
    if cleaned and BARE_9_OR_10_DIGIT_RE.search(cleaned):
        raise ValueError(f"Invalid {field_name}: bare 9- or 10-digit personal/phone numbers are not allowed")
    return cleaned


def _parse_ado_work_item_id(raw_value):
    cleaned = str(raw_value or "").strip()
    if not cleaned:
        return None
    if cleaned.upper().startswith("AB#"):
        cleaned = cleaned[3:].strip()
    if not cleaned.isdigit() or not (1 <= len(cleaned) <= 12):
        raise ValueError("Invalid ado_work_item_id")
    return int(cleaned)


def _resolve_viewer_identities(st_module):
    identities = []
    for attr in ("user", "experimental_user"):
        user_obj = getattr(st_module, attr, None)
        if user_obj is None:
            continue
        if isinstance(user_obj, dict):
            candidates = (user_obj.get("user_name"), user_obj.get("email"))
        else:
            candidates = (
                getattr(user_obj, "user_name", None),
                getattr(user_obj, "email", None),
            )
        for cand in candidates:
            cleaned = str(cand or "").strip().upper()
            if cleaned and cleaned not in identities:
                identities.append(cleaned)
    return identities


def _load_authorized_operator_users(session, *, use_cache=True):
    now_ts = time.time()
    if use_cache and (now_ts - _OPERATOR_USERS_CACHE["ts"]) < OPERATOR_USERS_CACHE_TTL_SECONDS:
        return _OPERATOR_USERS_CACHE["users"]
    users = set()
    any_ok = False
    for query in AUTHORIZED_OPERATOR_ROLE_QUERIES:
        try:
            rows = session.sql(query).collect()
            any_ok = True
        except Exception:
            continue
        for row in rows or []:
            granted_to = ""
            grantee = ""
            if isinstance(row, dict):
                granted_to = str(row.get("granted_to") or row.get("GRANTED_TO") or "").strip().upper()
                grantee = str(row.get("grantee_name") or row.get("GRANTEE_NAME") or "").strip().upper()
            else:
                try:
                    granted_to = str(row["granted_to"]).strip().upper()
                    grantee = str(row["grantee_name"]).strip().upper()
                except Exception:
                    if len(row) >= 4:
                        granted_to = str(row[2] or "").strip().upper()
                        grantee = str(row[3] or "").strip().upper()
            if granted_to == "USER" and grantee:
                users.add(grantee)
    frozen = frozenset(users)
    if any_ok and use_cache:
        _OPERATOR_USERS_CACHE["ts"] = now_ts
        _OPERATOR_USERS_CACHE["users"] = frozen
    return frozen


def _load_authorized_ai_investigate_users(session, *, use_cache=True):
    now_ts = time.time()
    if use_cache and (now_ts - _AI_INVESTIGATE_USERS_CACHE["ts"]) < OPERATOR_USERS_CACHE_TTL_SECONDS:
        return _AI_INVESTIGATE_USERS_CACHE["users"]
    users = set()
    any_ok = False
    for query in AI_INVESTIGATE_ROLE_QUERIES:
        try:
            rows = session.sql(query).collect()
            any_ok = True
        except Exception:
            continue
        for row in rows or []:
            granted_to = ""
            grantee = ""
            if isinstance(row, dict):
                granted_to = str(row.get("granted_to") or row.get("GRANTED_TO") or "").strip().upper()
                raw_g = row.get("grantee_name") if "grantee_name" in row else row.get("GRANTEE_NAME")
                grantee = raw_g if isinstance(raw_g, str) else ""
            else:
                try:
                    granted_to = str(row["granted_to"]).strip().upper()
                    raw_g = row["grantee_name"]
                    grantee = raw_g if isinstance(raw_g, str) else ""
                except Exception:
                    if len(row) >= 4:
                        granted_to = str(row[2] or "").strip().upper()
                        grantee = row[3] if isinstance(row[3], str) else ""
            if granted_to == "USER" and grantee:
                users.add(grantee)
    frozen = frozenset(users)
    if any_ok and use_cache:
        _AI_INVESTIGATE_USERS_CACHE["ts"] = now_ts
        _AI_INVESTIGATE_USERS_CACHE["users"] = frozen
    return frozen


def _is_authorized_mc_operator(session, st_module=None, *, use_cache=True):
    target_st = st if st_module is None else st_module
    identities = _resolve_viewer_identities(target_st)
    if not identities:
        return False
    authorized_users = _load_authorized_operator_users(session, use_cache=use_cache)
    return any(ident in authorized_users for ident in identities)


def _resolve_trusted_snowflake_usernames(st_module):
    usernames = []
    for attr in ("user", "experimental_user"):
        user_obj = getattr(st_module, attr, None)
        if user_obj is None:
            continue
        raw_name = user_obj.get("user_name") if isinstance(user_obj, dict) else getattr(user_obj, "user_name", None)
        if isinstance(raw_name, str) and raw_name and raw_name not in usernames:
            usernames.append(raw_name)
    return usernames


def _is_authorized_ai_investigator(session, st_module=None, *, use_cache=True):
    target_st = st if st_module is None else st_module
    usernames = _resolve_trusted_snowflake_usernames(target_st)
    if not usernames:
        return False
    authorized_users = _load_authorized_ai_investigate_users(session, use_cache=use_cache)
    return any(uname in authorized_users for uname in usernames)


def _validate_operator_token(value, field_name, *, required=False, max_len=120, pattern=SAFE_TOKEN_RE):
    cleaned = str(value or "").strip()
    if not cleaned:
        if required:
            raise ValueError(f"{field_name} is required")
        return ""
    if len(cleaned) > max_len or not pattern.fullmatch(cleaned):
        raise ValueError(f"Invalid {field_name}")
    return cleaned


def _execute_operator_write(session, sql, params, *, st_module=None, require_auth=True):
    if require_auth and not _is_authorized_mc_operator(session, st_module=st_module):
        raise PermissionError("Read-only viewer role is not authorized to perform operator writes")
    session.sql(sql, params=params).collect()


def log_vendor_ticket_update(
    session,
    *,
    ado_work_item_id=None,
    snow_number="",
    site_code="",
    circuit_id="",
    vendor_name="",
    vendor_ticket="",
    recovery_status="Vendor Investigating",
    update_note="",
    st_module=None,
):
    from netops_data import SOURCE

    site_clean = _validate_operator_token(
        str(site_code or "").upper(), "site_code", required=False, max_len=12, pattern=SAFE_SITE_CODE_RE
    )
    snow_clean = _validate_operator_token(
        str(snow_number or "").upper(), "snow_number", required=False, max_len=16, pattern=SAFE_SNOW_NUMBER_RE
    )
    ckt_clean = _validate_carrier_or_circuit_id(circuit_id, "circuit_id", max_len=120)
    vendor_clean = _validate_operator_token(
        vendor_name, "vendor_name", required=False, max_len=80, pattern=SAFE_VENDOR_NAME_RE
    )
    vt_clean = _validate_carrier_or_circuit_id(vendor_ticket, "vendor_ticket", max_len=64)
    status_clean = str(recovery_status or "Vendor Investigating").strip()
    if status_clean not in RECOVERY_STATUS_OPTIONS:
        raise ValueError("Invalid recovery_status")
    note_clean = str(update_note or "").strip().upper()
    if note_clean not in ALLOWED_OPERATOR_NOTE_CODES:
        raise ValueError("Invalid update_note code")
    now_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    update_id = f"op_mc_{uuid.uuid4().hex[:16]}"
    ado_int = _parse_ado_work_item_id(ado_work_item_id)
    _execute_operator_write(
        session,
        f"""
        INSERT INTO {SOURCE}.MC_VENDOR_TICKET_UPDATES (
            UPDATE_ID, CREATED_AT_UTC, ADO_WORK_ITEM_ID, SNOW_NUMBER, SITE_CODE,
            CIRCUIT_ID, VENDOR_NAME, VENDOR_TICKET, RECOVERY_STATUS,
            UPDATE_NOTE_SCRUBBED, CREATED_BY_ROLE, SOURCE, CONFIDENCE
        )
        SELECT
            ?, ?, ?, NULLIF(TRIM(?), ''), NULLIF(UPPER(TRIM(?)), ''),
            NULLIF(TRIM(?), ''), NULLIF(TRIM(?), ''), NULLIF(TRIM(?), ''), ?,
            {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(?), CURRENT_ROLE(), 'mc_operator_ui', 1.0
        """,
        [
            update_id,
            now_utc,
            ado_int,
            snow_clean,
            site_clean,
            ckt_clean,
            vendor_clean,
            vt_clean,
            status_clean,
            note_clean,
        ],
        st_module=st_module,
    )
    return update_id


def upsert_operator_circuit_dismissal(
    session,
    *,
    site_code,
    circuit_ref="",
    reason="Decommissioned",
    note="",
    is_active=True,
    st_module=None,
):
    from netops_data import SOURCE

    site_clean = _validate_operator_token(
        str(site_code or "").upper(), "site_code", required=True, max_len=12, pattern=SAFE_SITE_CODE_RE
    )
    ckt_clean = _validate_carrier_or_circuit_id(circuit_ref, "circuit_ref", max_len=120)
    reason_clean = str(reason or "Other").strip()
    if reason_clean not in DISMISSAL_REASON_OPTIONS:
        raise ValueError("Invalid dismissal reason")
    raw_note = str(note or "").strip().upper()
    if raw_note not in ("", "OPERATOR_ACTION"):
        raise ValueError("Invalid dismissal note code")
    note_clean = raw_note or "OPERATOR_ACTION"
    now_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    item_key = f"circuit|{site_clean}|{ckt_clean}" if ckt_clean else f"site|{site_clean}"

    if not is_active:
        _execute_operator_write(
            session,
            f"""
            UPDATE {SOURCE}.MC_OPERATOR_DISMISSALS
            SET IS_ACTIVE = FALSE, LOADED_AT_UTC = ?
            WHERE UPPER(TRIM(SITE_CODE)) = ?
              AND (
                  (? = '' AND COALESCE(TRIM(CIRCUIT_REF), '') = '')
                  OR (? <> '' AND UPPER(TRIM(COALESCE(CIRCUIT_REF, ''))) = UPPER(TRIM(?)))
              )
              AND COALESCE(IS_ACTIVE, FALSE) = TRUE
            """,
            [now_utc, site_clean, ckt_clean, ckt_clean, ckt_clean],
            st_module=st_module,
        )
        restore_id = f"mc_op_restore_{site_clean}_{ckt_clean or 'SITE'}"[:120]
        _execute_operator_write(
            session,
            f"""
            MERGE INTO {SOURCE}.MC_OPERATOR_DISMISSALS T
            USING (SELECT ? AS STATE_ID) S
            ON T.STATE_ID = S.STATE_ID
            WHEN MATCHED THEN UPDATE SET
                T.ITEM_KEY = ?,
                T.SITE_CODE = ?,
                T.CIRCUIT_REF = NULLIF(TRIM(?), ''),
                T.REASON = ?,
                T.NOTE = {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(?),
                T.DISMISSED_BY = 'OPERATOR',
                T.DISMISSED_UTC = ?,
                T.IS_ACTIVE = FALSE,
                T.LOADED_AT_UTC = ?
            WHEN NOT MATCHED THEN INSERT (
                STATE_ID, ITEM_KEY, SITE_CODE, CIRCUIT_REF, REASON, NOTE,
                DISMISSED_BY, DISMISSED_UTC, IS_ACTIVE, LOADED_AT_UTC
            ) VALUES (
                ?, ?, ?, NULLIF(TRIM(?), ''), ?, {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(?),
                'OPERATOR', ?, FALSE, ?
            )
            """,
            [
                restore_id,
                item_key, site_clean, ckt_clean, reason_clean, note_clean, now_utc, now_utc,
                restore_id, item_key, site_clean, ckt_clean, reason_clean, note_clean, now_utc, now_utc,
            ],
            st_module=st_module,
        )
        return restore_id

    state_id = f"mc_op_{site_clean}_{ckt_clean or 'SITE'}"[:120]
    _execute_operator_write(
        session,
        f"""
        MERGE INTO {SOURCE}.MC_OPERATOR_DISMISSALS T
        USING (SELECT ? AS STATE_ID) S
        ON T.STATE_ID = S.STATE_ID
        WHEN MATCHED THEN UPDATE SET
            T.ITEM_KEY = ?,
            T.SITE_CODE = ?,
            T.CIRCUIT_REF = NULLIF(TRIM(?), ''),
            T.REASON = ?,
            T.NOTE = {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(?),
            T.DISMISSED_BY = 'OPERATOR',
            T.DISMISSED_UTC = ?,
            T.IS_ACTIVE = TRUE,
            T.LOADED_AT_UTC = ?
        WHEN NOT MATCHED THEN INSERT (
            STATE_ID, ITEM_KEY, SITE_CODE, CIRCUIT_REF, REASON, NOTE,
            DISMISSED_BY, DISMISSED_UTC, IS_ACTIVE, LOADED_AT_UTC
        ) VALUES (
            ?, ?, ?, NULLIF(TRIM(?), ''), ?, {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(?),
            'OPERATOR', ?, TRUE, ?
        )
        """,
        [
            state_id,
            item_key, site_clean, ckt_clean, reason_clean, note_clean, now_utc, now_utc,
            state_id, item_key, site_clean, ckt_clean, reason_clean, note_clean, now_utc, now_utc,
        ],
        st_module=st_module,
    )
    return state_id


def upsert_shared_alert_dismissal(
    session,
    *,
    event_key,
    site_code="",
    reason="",
    is_active=True,
    st_module=None,
):
    from netops_data import SOURCE

    key_clean = _validate_operator_token(
        event_key, "event_key", required=True, max_len=600, pattern=SAFE_ALERT_EVENT_KEY_RE
    )
    site_clean = _validate_operator_token(
        str(site_code or "").upper(), "site_code", required=False, max_len=12, pattern=SAFE_SITE_CODE_RE
    )
    reason_clean = str(reason or "").strip().upper() or "ACKNOWLEDGED_IN_WORK"
    if reason_clean not in ALLOWED_ALERT_DISMISSAL_REASONS:
        raise ValueError("Invalid alert dismissal reason")
    now_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    _execute_operator_write(
        session,
        f"""
        MERGE INTO {SOURCE}.MC_ALERT_DISMISSALS T
        USING (SELECT ? AS EVENT_KEY) S
        ON T.EVENT_KEY = S.EVENT_KEY
        WHEN MATCHED THEN UPDATE SET
            T.SITE_CODE = NULLIF(UPPER(TRIM(?)), ''),
            T.REASON = {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(?),
            T.DISMISSED_BY_ROLE = CURRENT_ROLE(),
            T.DISMISSED_AT_UTC = ?,
            T.IS_ACTIVE = ?
        WHEN NOT MATCHED THEN INSERT (
            EVENT_KEY, SITE_CODE, REASON, DISMISSED_BY_ROLE, DISMISSED_AT_UTC, IS_ACTIVE
        ) VALUES (
            ?, NULLIF(UPPER(TRIM(?)), ''), {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(?), CURRENT_ROLE(), ?, ?
        )
        """,
        [
            key_clean, site_clean, reason_clean, now_utc, bool(is_active),
            key_clean, site_clean, reason_clean, now_utc, bool(is_active),
        ],
        st_module=st_module,
    )
    return key_clean


def render_operator_actions_bar():
    if not callable(getattr(st, "expander", None)):
        return
    try:
        authorized = _is_authorized_mc_operator(active_snowpark_session(), st_module=st)
    except Exception:
        authorized = False
    if not authorized:
        return
    with st.expander("Operator & Vendor Ticket Actions", expanded=False):
        st.caption(
            "Snowflake-only overlay tables (never writes to ServiceNow, ADO, or carrier portals): "
            "Log Carrier Ticket -> MC_VENDOR_TICKET_UPDATES (enriches Outage & Vendor Tickets + Site Drawer); "
            "Circuit Not an Outage -> MC_OPERATOR_DISMISSALS (suppresses circuit across tiles & flaps); "
            "SRE Alert Dismiss -> MC_ALERT_DISMISSALS (team-wide banner dismiss/restore)."
        )
        tab_ticket, tab_circuit, tab_alert = st.tabs([
            "Log Carrier Ticket / Status",
            "Circuit Not an Outage / Restore",
            "Team-Wide SRE Alert Dismiss / Restore",
        ])
        with tab_ticket:
            with st.form("mc_vendor_ticket_form", clear_on_submit=True):
                c1, c2, c3 = st.columns(3)
                ado_id = c1.text_input("ADO Work Item ID")
                snow_num = c2.text_input("ServiceNow INC #")
                site_code = c3.text_input("Site Code (e.g. CAHOSP1)")
                c4, c5, c6 = st.columns(3)
                vendor_name = c4.text_input("Carrier / Vendor")
                vendor_ticket = c5.text_input("Carrier Ticket #")
                recovery_status = c6.selectbox("Recovery Status", RECOVERY_STATUS_OPTIONS)
                circuit_id = st.text_input("Circuit ID (optional)")
                update_note = st.selectbox("Status Stage Code", ALLOWED_OPERATOR_NOTE_CODES)
                if st.form_submit_button("Save Carrier Update"):
                    if not (ado_id.strip() or snow_num.strip()):
                        st.warning("Enter an ADO Work Item ID or ServiceNow INC # so the update links to a ticket.")
                    else:
                        try:
                            uid = log_vendor_ticket_update(
                                active_snowpark_session(),
                                ado_work_item_id=ado_id,
                                snow_number=snow_num,
                                site_code=site_code,
                                circuit_id=circuit_id,
                                vendor_name=vendor_name,
                                vendor_ticket=vendor_ticket,
                                recovery_status=recovery_status,
                                update_note=update_note,
                            )
                            st.success(f"Saved vendor ticket update ({uid}).")
                        except Exception as exc:
                            st.error(f"Could not save vendor ticket update: {exc}")
        with tab_circuit:
            with st.form("mc_circuit_dismissal_form", clear_on_submit=True):
                c1, c2, c3 = st.columns(3)
                d_site = c1.text_input("Site Code")
                d_ckt = c2.text_input("Circuit ID / Ref (blank for site)")
                d_reason = c3.selectbox("Reason", DISMISSAL_REASON_OPTIONS)
                d_note = "OPERATOR_ACTION"
                d_mode = st.radio("Action", ["Mark Not an Outage", "Restore"], horizontal=True)
                if st.form_submit_button("Apply Circuit Action"):
                    if not d_site.strip():
                        st.warning("Site Code is required.")
                    else:
                        try:
                            sid = upsert_operator_circuit_dismissal(
                                active_snowpark_session(),
                                site_code=d_site,
                                circuit_ref=d_ckt,
                                reason=d_reason,
                                note=d_note,
                                is_active=(d_mode == "Mark Not an Outage"),
                            )
                            st.success(f"Updated circuit dismissal ({sid}).")
                        except Exception as exc:
                            st.error(f"Could not update circuit dismissal: {exc}")
        with tab_alert:
            with st.form("mc_sre_alert_dismissal_form", clear_on_submit=True):
                c1, c2 = st.columns(2)
                a_key = c1.text_input("SRE Alert Event Key")
                a_site = c2.text_input("Site Code (optional)")
                a_reason = st.selectbox("Dismissal Reason Code", ALLOWED_ALERT_DISMISSAL_REASONS)
                a_mode = st.radio("Alert Action", ["Dismiss Team-Wide", "Restore Team-Wide"], horizontal=True)
                if st.form_submit_button("Apply Alert Action"):
                    if not a_key.strip():
                        st.warning("SRE Alert Event Key is required.")
                    else:
                        try:
                            ek = upsert_shared_alert_dismissal(
                                active_snowpark_session(),
                                event_key=a_key,
                                site_code=a_site,
                                reason=a_reason,
                                is_active=(a_mode == "Dismiss Team-Wide"),
                            )
                            st.success(f"Updated shared SRE alert dismissal ({ek}).")
                        except Exception as exc:
                            st.error(f"Could not update shared SRE alert dismissal: {exc}")


@st.fragment(run_every=30)
def watch_new_frame():
    try:
        latest_token = fetch_refresh_token()
    except Exception:
        logging.getLogger(__name__).exception("Network Operations frame polling failed")
        st.warning("Frame polling failed. The displayed snapshot may be stale.")
        return
    if latest_token != st.session_state.get("netops_refresh_token"):
        st.rerun(scope="app")


def _publish_ondemand_verdict_overlay(session, verdict_id, focus_circuit_id=None):
    from netops_data import SOURCE, scrub_sre_text
    if not verdict_id:
        return False
    safe_focus_ckt = (scrub_sre_text(focus_circuit_id) or "")[:1040]

    def _scrub_obj_py(obj):
        if isinstance(obj, str):
            return scrub_sre_text(obj) or ""
        if isinstance(obj, list):
            return [_scrub_obj_py(x) for x in obj]
        if isinstance(obj, dict):
            return {k: _scrub_obj_py(v) for k, v in obj.items()}
        return obj

    try:
        src_rows = session.sql(
            f"""
            SELECT ROOT_CAUSE_SUMMARY, RECOMMENDED_ACTION, MC_SECTIONS
            FROM {SOURCE}.QOE_AI_INVESTIGATION_VERDICT
            WHERE VERDICT_ID = ?
            LIMIT 1
            """,
            params=[verdict_id],
        ).collect()
        py_sum = None
        py_act = None
        py_mc_json = None
        if src_rows:
            r0 = src_rows[0]
            if isinstance(r0, dict):
                raw_s = r0.get("ROOT_CAUSE_SUMMARY")
                raw_a = r0.get("RECOMMENDED_ACTION")
                raw_m = r0.get("MC_SECTIONS")
            elif hasattr(r0, "as_dict"):
                d0 = r0.as_dict()
                raw_s = d0.get("ROOT_CAUSE_SUMMARY")
                raw_a = d0.get("RECOMMENDED_ACTION")
                raw_m = d0.get("MC_SECTIONS")
            elif isinstance(r0, (list, tuple)) and len(r0) >= 3:
                raw_s, raw_a, raw_m = r0[0], r0[1], r0[2]
            else:
                raw_s, raw_a, raw_m = None, None, None
            if raw_s is not None:
                py_sum = scrub_sre_text(raw_s)
            if raw_a is not None:
                py_act = scrub_sre_text(raw_a)
            if raw_m is not None:
                try:
                    parsed_m = json.loads(raw_m) if isinstance(raw_m, str) else raw_m
                    py_mc_json = json.dumps(_scrub_obj_py(parsed_m), separators=(",", ":"))
                except Exception:
                    py_mc_json = None
        session.sql(
            f"""
            MERGE INTO {SOURCE}.MC_ONDEMAND_VERDICT_OVERLAY t
            USING (
                SELECT VERDICT_ID, ENTITY_ID, DISPLAY_NAME, TICK_END_UTC,
                       TRIGGER_RULE, VERDICT_CLASS, IS_ACTIONABLE_INCIDENT, CONFIDENCE,
                       PRIMARY_COMPONENT,
                       COALESCE(
                           {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(?),
                           {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(ROOT_CAUSE_SUMMARY)
                       ) AS ROOT_CAUSE_SUMMARY,
                       COALESCE(
                           {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(?),
                           {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(RECOMMENDED_ACTION)
                       ) AS RECOMMENDED_ACTION,
                       IFF(
                           ? IS NOT NULL,
                           {SOURCE}.FN_MC_SCRUB_VARIANT(TRY_PARSE_JSON(?)),
                           IFF(
                               MC_SECTIONS IS NULL,
                               NULL,
                               {SOURCE}.FN_MC_SCRUB_VARIANT(MC_SECTIONS)
                           )
                       ) AS MC_SECTIONS,
                       {SOURCE}.FN_MC_SCRUB_SNAPSHOT_TEXT(
                           COALESCE(NULLIF(TRIM(?), ''), MC_SECTIONS:focus_circuit_id::VARCHAR)
                       ) AS FOCUS_CIRCUIT_ID,
                       MODEL_ID, CREATED_AT_UTC
                FROM {SOURCE}.QOE_AI_INVESTIGATION_VERDICT
                WHERE VERDICT_ID = ?
                LIMIT 1
            ) s
            ON t.VERDICT_ID = s.VERDICT_ID
            WHEN MATCHED THEN UPDATE SET
                t.ROOT_CAUSE_SUMMARY = s.ROOT_CAUSE_SUMMARY,
                t.RECOMMENDED_ACTION = s.RECOMMENDED_ACTION,
                t.MC_SECTIONS = s.MC_SECTIONS,
                t.FOCUS_CIRCUIT_ID = s.FOCUS_CIRCUIT_ID,
                t.CREATED_AT_UTC = s.CREATED_AT_UTC
            WHEN NOT MATCHED THEN INSERT (
                VERDICT_ID, ENTITY_ID, DISPLAY_NAME, TICK_END_UTC,
                TRIGGER_RULE, VERDICT_CLASS, IS_ACTIONABLE_INCIDENT, CONFIDENCE,
                PRIMARY_COMPONENT, ROOT_CAUSE_SUMMARY, RECOMMENDED_ACTION,
                MC_SECTIONS, FOCUS_CIRCUIT_ID, MODEL_ID, CREATED_AT_UTC
            ) VALUES (
                s.VERDICT_ID, s.ENTITY_ID, s.DISPLAY_NAME, s.TICK_END_UTC,
                s.TRIGGER_RULE, s.VERDICT_CLASS, s.IS_ACTIONABLE_INCIDENT, s.CONFIDENCE,
                s.PRIMARY_COMPONENT, s.ROOT_CAUSE_SUMMARY, s.RECOMMENDED_ACTION,
                s.MC_SECTIONS, s.FOCUS_CIRCUIT_ID, s.MODEL_ID, s.CREATED_AT_UTC
            )
            """,
            params=[py_sum, py_act, py_mc_json, py_mc_json, safe_focus_ckt, verdict_id],
        ).collect()
        try:
            session.sql(
                f"""
                DELETE FROM {SOURCE}.MC_ONDEMAND_VERDICT_OVERLAY
                WHERE CREATED_AT_UTC < DATEADD('hour', -2, SYSDATE())
                """
            ).collect()
        except Exception:
            logging.getLogger(__name__).warning("Overlay retention cleanup skipped", exc_info=True)
        return True
    except Exception:
        logging.getLogger(__name__).warning(
            "Could not merge on-demand verdict into MC_ONDEMAND_VERDICT_OVERLAY",
            exc_info=True,
        )
        return False


def _cache_verdict_detail(verdict_id, detail, status="ok"):
    if not verdict_id:
        return
    st.session_state["_mc_active_verdict_id"] = verdict_id
    store = st.session_state.setdefault("_mc_verdict_details", {})
    entry = {"verdict_id": verdict_id, "status": status}
    if status == "ok" and isinstance(detail, dict):
        entry["detail"] = detail
    store[verdict_id] = entry
    if len(store) > 32:
        oldest_keys = list(store.keys())[:-32]
        for k in oldest_keys:
            store.pop(k, None)


def run_on_demand_ai_investigation(session, *, entity_id, circuit_id=None, force_observe_sre=False):
    from netops_data import SOURCE, fetch_verdict_full_detail
    eid = str(entity_id or "").strip()
    if not re.match(r"^(CAMPUS|STANDALONE):[A-Za-z0-9_-]{2,24}$", eid):
        raise ValueError("Invalid entity_id")
    raw_ckt = str(circuit_id or "").strip()
    if len(raw_ckt) > 1040:
        raise ValueError("Invalid circuit_id: exceeds maximum length (1040)")
    ckt = raw_ckt or None
    force_obs = bool(force_observe_sre)
    rows = session.sql(
        f"CALL {SOURCE}.SP_QOE_AI_CHECK_ENTITY_OPERATOR(?, ?, ?)",
        params=[eid, ckt, force_obs],
    ).collect()
    raw = rows[0][0] if rows else {}
    parsed = json.loads(raw) if isinstance(raw, str) else (raw if isinstance(raw, dict) else {})
    verdict_id = parsed.get("VERDICT_ID") or parsed.get("verdict_id")
    if verdict_id:
        published_ok = _publish_ondemand_verdict_overlay(session, verdict_id, focus_circuit_id=ckt)
        parsed["_overlay_published"] = published_ok
        try:
            st.session_state["mc_preload_verdict_allowance"] = {
                "verdict_id": str(verdict_id),
                "expires_epoch": time.time() + 180.0,
            }
            full_det = fetch_verdict_full_detail(session, verdict_id, allow_unscoped_preload=True)
            if full_det:
                _cache_verdict_detail(verdict_id, full_det, status="ok")
            else:
                _cache_verdict_detail(verdict_id, None, status="not_found")
        except Exception:
            logging.getLogger(__name__).warning("Optional verdict detail preload failed", exc_info=True)
    return parsed


def _clear_dashboard_caches():
    for fn in (load_cached_dashboard_data, load_cached_dashboard_html):
        clear_fn = getattr(fn, "clear", None)
        if callable(clear_fn):
            clear_fn()


def _handle_operator_action_trigger(raw_payload):
    if not raw_payload:
        return False
    try:
        payload = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
    except Exception:
        st.session_state["_mc_op_flash"] = {"ok": False, "msg": "Invalid operator action payload."}
        return True
    if not isinstance(payload, dict):
        return False
    action_id = str(payload.get("action_id") or "").strip()
    if action_id and st.session_state.get("_mc_last_op_action_id") == action_id:
        return False
    if action_id:
        st.session_state["_mc_last_op_action_id"] = action_id
    try:
        session = active_snowpark_session()
        action_type = str(payload.get("action_type") or "").strip()
        if action_type == "load_verdict_detail":
            from netops_data import fetch_verdict_full_detail
            verdict_id = str(payload.get("verdict_id") or "").strip()
            if verdict_id:
                try:
                    allowed_ids = st.session_state.get("mc_published_verdict_ids")
                    detail = fetch_verdict_full_detail(
                        session,
                        verdict_id,
                        allowed_verdict_ids=allowed_ids if isinstance(allowed_ids, set) else None,
                    )
                    _cache_verdict_detail(verdict_id, detail, status="ok" if detail else "not_found")
                except Exception:
                    _cache_verdict_detail(verdict_id, None, status="error")
            return True
        if action_type == "run_ai_investigation":
            if not _is_authorized_ai_investigator(session, st_module=st, use_cache=False):
                st.session_state["_mc_op_flash"] = {
                    "ok": False,
                    "scope": "ai_investigation",
                    "action_id": action_id,
                    "msg": "Not authorized: AI investigation requires NETOPS_ENG_ROLE or NETOPS_ADMIN_ROLE.",
                }
                return True
        elif not _is_authorized_mc_operator(session, st_module=st):
            st.session_state["_mc_op_flash"] = {"ok": False, "msg": "Operator write permission required."}
            return True
        if action_type == "vendor_ticket":
            ado_id = str(payload.get("ado_work_item_id") or "").strip()
            snow_num = str(payload.get("snow_number") or "").strip()
            if not (ado_id or snow_num):
                st.session_state["_mc_op_flash"] = {
                    "ok": False,
                    "msg": "Enter an ADO Work Item ID or ServiceNow INC # so the update links to a ticket.",
                }
                return True
            uid = log_vendor_ticket_update(
                session,
                ado_work_item_id=ado_id,
                snow_number=snow_num,
                site_code=str(payload.get("site_code") or ""),
                circuit_id=str(payload.get("circuit_id") or ""),
                vendor_name=str(payload.get("vendor_name") or ""),
                vendor_ticket=str(payload.get("vendor_ticket") or ""),
                recovery_status=str(payload.get("recovery_status") or ""),
                update_note=str(payload.get("update_note") or ""),
            )
            _clear_dashboard_caches()
            st.session_state["_mc_op_flash"] = {"ok": True, "msg": f"Saved vendor ticket update ({uid})."}
            return True
        if action_type == "circuit_dismissal":
            site_code = str(payload.get("site_code") or "").strip()
            if not site_code:
                st.session_state["_mc_op_flash"] = {"ok": False, "msg": "Site Code is required."}
                return True
            sid = upsert_operator_circuit_dismissal(
                session,
                site_code=site_code,
                circuit_ref=str(payload.get("circuit_ref") or ""),
                reason=str(payload.get("reason") or ""),
                note="OPERATOR_ACTION",
                is_active=bool(payload.get("is_active", True)),
            )
            _clear_dashboard_caches()
            st.session_state["_mc_op_flash"] = {"ok": True, "msg": f"Updated circuit dismissal ({sid})."}
            return True
        if action_type == "alert_dismissal":
            event_key = str(payload.get("event_key") or "").strip()
            if not event_key:
                st.session_state["_mc_op_flash"] = {"ok": False, "msg": "SRE Alert Event Key is required."}
                return True
            ek = upsert_shared_alert_dismissal(
                session,
                event_key=event_key,
                site_code=str(payload.get("site_code") or ""),
                reason=str(payload.get("reason") or ""),
                is_active=bool(payload.get("is_active", True)),
            )
            _clear_dashboard_caches()
            st.session_state["_mc_op_flash"] = {"ok": True, "msg": f"Updated shared SRE alert dismissal ({ek})."}
            return True
        if action_type == "run_ai_investigation":
            entity_id = str(payload.get("entity_id") or "").strip()
            if not re.match(r"^(CAMPUS|STANDALONE):[A-Za-z0-9_-]{2,24}$", entity_id):
                st.session_state["_mc_op_flash"] = {
                    "ok": False,
                    "scope": "ai_investigation",
                    "msg": "Invalid Site / Campus entity_id for AI investigation.",
                }
                return True
            raw_circuit_id = str(payload.get("circuit_id") or "").strip()
            if len(raw_circuit_id) > 1040:
                st.session_state["_mc_op_flash"] = {
                    "ok": False,
                    "scope": "ai_investigation",
                    "action_id": action_id,
                    "msg": "Invalid circuit identifier: exceeds maximum length (1040).",
                }
                return True
            circuit_id = raw_circuit_id or None
            raw_force_obs = payload.get("force_observe_sre", False)
            if raw_force_obs is None:
                raw_force_obs = False
            if not isinstance(raw_force_obs, bool):
                st.session_state["_mc_op_flash"] = {
                    "ok": False,
                    "scope": "ai_investigation",
                    "action_id": action_id,
                    "msg": "Invalid force_observe_sre value: expected boolean.",
                }
                return True
            force_obs = raw_force_obs
            res = run_on_demand_ai_investigation(
                session,
                entity_id=entity_id,
                circuit_id=circuit_id,
                force_observe_sre=force_obs,
            )
            status = str(res.get("STATUS") or "").upper()
            verdict_id = res.get("VERDICT_ID") or res.get("verdict_id")
            if status == "CATALOG_UNAVAILABLE":
                st.session_state["_mc_op_flash"] = {
                    "ok": False,
                    "scope": "ai_investigation",
                    "action_id": action_id,
                    "msg": "Published site catalog is temporarily unavailable; retry after the next 5m refresh.",
                }
                return True
            if status == "INVALID_ENTITY":
                st.session_state["_mc_op_flash"] = {
                    "ok": False,
                    "scope": "ai_investigation",
                    "action_id": action_id,
                    "msg": "Selected site is not in the current published catalog.",
                }
                return True
            if status == "AMBIGUOUS_CIRCUIT":
                st.session_state["_mc_op_flash"] = {
                    "ok": False,
                    "scope": "ai_investigation",
                    "msg": "Multiple edges match this circuit label; select a specific edge::circuit.",
                }
                return True
            if status in ("INVALID_CIRCUIT", "NO_CIRCUIT_TELEMETRY"):
                st.session_state["_mc_op_flash"] = {
                    "ok": False,
                    "scope": "ai_investigation",
                    "msg": "Selected circuit has no 24h telemetry on this site.",
                }
                return True
            if res.get("SKIPPED_BUDGET") or status == "SKIPPED_BUDGET":
                st.session_state["_mc_op_flash"] = {
                    "ok": False,
                    "scope": "ai_investigation",
                    "msg": "Hourly AI investigation budget reached; try again later.",
                }
                return True
            if res.get("IN_FLIGHT") or res.get("SKIPPED_CLAIMED") or status == "IN_FLIGHT":
                st.session_state["_mc_op_flash"] = {
                    "ok": False,
                    "scope": "ai_investigation",
                    "msg": "An AI investigation is already in progress for this site.",
                }
                return True
            if res.get("FAILED") or status == "FAILED" or not verdict_id:
                logging.getLogger(__name__).warning(
                    "On-demand AI investigation did not complete (status=%s)", status
                )
                st.session_state["_mc_op_flash"] = {
                    "ok": False,
                    "scope": "ai_investigation",
                    "msg": "AI investigation failed; check Snowflake procedure logs for details.",
                }
                return True
            _clear_dashboard_caches()
            vclass = str(res.get("VERDICT_CLASS") or res.get("verdict_class") or "COMPLETED")
            conf_raw = res.get("CONFIDENCE") if res.get("CONFIDENCE") is not None else res.get("confidence")
            conf_str = f" ({round(float(conf_raw) * 100)}%)" if isinstance(conf_raw, (int, float)) else ""
            esc_status = str(res.get("OBSERVE_ESCALATION_STATUS") or "").upper()
            mc_sec = res.get("MC_SECTIONS") or res.get("mc_sections") or {}
            if not esc_status and isinstance(mc_sec, dict):
                if mc_sec.get("consensus_status") == "ESCALATION_QUEUE_ERROR":
                    esc_status = "ESCALATION_QUEUE_ERROR"
                elif mc_sec.get("escalate_to_observe_sre"):
                    esc_status = "QUEUED_FOR_OBSERVE_SRE"
            if esc_status == "QUEUED_FOR_OBSERVE_SRE":
                obs_note = " · Queued for Observe AI SRE"
            elif esc_status == "ESCALATION_QUEUE_ERROR":
                obs_note = " · Observe AI SRE escalation queue error"
            else:
                obs_note = ""
            from netops_data import scrub_sre_text
            site_lbl = entity_id.split(":", 1)[1] if ":" in entity_id else entity_id
            safe_ckt_lbl = scrub_sre_text(circuit_id) if circuit_id else ""
            ckt_note = f" [{safe_ckt_lbl}]" if safe_ckt_lbl else ""
            published_ok = res.get("_overlay_published", True)
            tail_note = (
                f" — open {site_lbl} drawer for full output."
                if published_ok
                else " — pending next 5m snapshot sync before appearing in drawer."
            )
            st.session_state["_mc_op_flash"] = {
                "ok": True,
                "scope": "ai_investigation",
                "action_id": action_id,
                "verdict_id": str(verdict_id),
                "entity_id": entity_id,
                "msg": f"AI Investigation complete for {site_lbl}{ckt_note}: {vclass}{conf_str}{obs_note}{tail_note}",
            }
            return True
        st.session_state["_mc_op_flash"] = {"ok": False, "msg": f"Unsupported operator action: {action_type}"}
        return True
    except Exception:
        logging.getLogger(__name__).exception("Network Operations operator action failed")
        is_ai_act = payload.get("action_type") == "run_ai_investigation"
        flash_err = {
            "ok": False,
            "msg": (
                "AI investigation failed; check Snowflake procedure logs for details."
                if is_ai_act
                else "Operator action failed; check Snowflake logs for details."
            ),
        }
        if is_ai_act:
            flash_err["scope"] = "ai_investigation"
            if action_id:
                flash_err["action_id"] = action_id
        st.session_state["_mc_op_flash"] = flash_err
        return True


def main():
    st.set_page_config(page_title="Network Operations · Live Telemetry Dashboard", layout="wide")
    st.markdown(FULL_VIEWPORT_CSS, unsafe_allow_html=True)
    try:
        template_mtime = (APP_DIRECTORY / "netops_console.html").stat().st_mtime_ns
        v2_component = _get_v2_component(template_mtime)
        if v2_component is not None:
            frame_id, refresh_token, data = load_dashboard_payload_with_retry(template_mtime)
            html = None
        else:
            frame_id, html = load_dashboard_html(template_mtime)
            data = None
            refresh_token = st.session_state.get("_mc_last_refresh_token")
            if not refresh_token:
                refresh_token = fetch_refresh_token(frame_id)
    except Exception:
        logging.getLogger(__name__).exception("Network Operations snapshot loading failed")
        st.error("The live snapshot could not be loaded. No sample data is being shown.")
        if st.button("Retry live snapshot"):
            st.rerun(scope="app")
        return
    st.session_state["netops_frame_id"] = frame_id
    st.session_state["netops_refresh_token"] = refresh_token
    if v2_component is not None and data is not None:
        try:
            _sess_auth = active_snowpark_session()
            can_operate = bool(_is_authorized_mc_operator(_sess_auth, st_module=st))
            can_ai_investigate = bool(_is_authorized_ai_investigator(_sess_auth, st_module=st))
        except Exception:
            can_operate = False
            can_ai_investigate = False

        def _extract_payload_verdict_ids(_payload_obj):
            _sp_pool = _payload_obj.get("sp") if isinstance(_payload_obj.get("sp"), list) else []
            _vids = set()
            for _s in (_payload_obj.get("sites") or []):
                if not isinstance(_s, dict):
                    continue
                _v0 = _s.get("ai_verdict")
                if isinstance(_v0, dict) and _v0.get("verdict_id"):
                    _vids.add(str(_v0["verdict_id"]))
                elif isinstance(_v0, list) and len(_v0) > 10:
                    _raw = _v0[10]
                    if isinstance(_raw, int) and 0 <= _raw < len(_sp_pool):
                        _uv = str(_sp_pool[_raw])
                    else:
                        _uv = str(_raw) if _raw else None
                    if _uv:
                        _vids.add(_uv)
                for _vi in (_s.get("ai_verdicts") or []):
                    if isinstance(_vi, dict) and _vi.get("verdict_id"):
                        _vids.add(str(_vi["verdict_id"]))
            return _vids

        now_ts = time.time()
        preload = st.session_state.get("mc_preload_verdict_allowance")
        pre_vid = ""
        if isinstance(preload, dict):
            _pv = str(preload.get("verdict_id") or "").strip()
            _pe = float(preload.get("expires_epoch") or 0.0)
            if _pv and _pe > now_ts:
                pre_vid = _pv
            else:
                st.session_state.pop("mc_preload_verdict_allowance", None)
        prov_vids = _extract_payload_verdict_ids(data)
        prov_allowed = set(prov_vids) | ({pre_vid} if pre_vid else set())
        active_vid = st.session_state.get("_mc_active_verdict_id")
        verdict_details = st.session_state.get("_mc_verdict_details")
        if active_vid and active_vid not in prov_allowed:
            st.session_state.pop("_mc_active_verdict_id", None)
            if isinstance(verdict_details, dict):
                verdict_details.pop(active_vid, None)
            active_vid = None
        render_data = dict(data)
        render_data["can_operate"] = can_operate
        render_data["can_ai_investigate"] = can_ai_investigate
        if active_vid and isinstance(verdict_details, dict) and active_vid in verdict_details:
            render_data["active_verdict_detail"] = verdict_details[active_vid]
        flash = st.session_state.pop("_mc_op_flash", None)
        if flash is not None:
            render_data["operator_action_flash"] = flash
        final_render = render_data
        payload_json = json.dumps(final_render, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
        from netops_data import WIRE_BUDGET_TARGET_BYTES, enforce_payload_wire_budget
        if len(payload_json.encode("utf-8")) > WIRE_BUDGET_TARGET_BYTES and "active_verdict_detail" in render_data:
            detail_json = json.dumps(
                render_data["active_verdict_detail"], separators=(",", ":"), ensure_ascii=True
            )
            detail_bytes = len(detail_json.encode("utf-8"))
            trimmed_copy = json.loads(json.dumps(render_data))
            trimmed_copy.pop("active_verdict_detail", None)
            enforce_payload_wire_budget(
                trimmed_copy,
                time.time(),
                target_bytes=max(200_000, WIRE_BUDGET_TARGET_BYTES - detail_bytes - 4096),
                protected_verdict_id=active_vid,
            )
            trimmed_copy["active_verdict_detail"] = render_data["active_verdict_detail"]
            final_render = trimmed_copy
        final_pub_vids = _extract_payload_verdict_ids(final_render)
        if pre_vid and pre_vid in final_pub_vids:
            st.session_state.pop("mc_preload_verdict_allowance", None)
            pre_vid = ""
        final_allowed = set(final_pub_vids) | ({pre_vid} if pre_vid else set())
        st.session_state["mc_published_verdict_ids"] = final_allowed
        if active_vid and active_vid not in final_allowed:
            final_render.pop("active_verdict_detail", None)
            st.session_state.pop("_mc_active_verdict_id", None)
            if isinstance(verdict_details, dict):
                verdict_details.pop(active_vid, None)
        payload_json = json.dumps(final_render, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
        res = v2_component(data=payload_json, key="mc_live_view", on_operator_action_change=lambda: None)
        trigger_val = res.get("operator_action") if isinstance(res, dict) else getattr(res, "operator_action", None)
        if trigger_val and _handle_operator_action_trigger(trigger_val):
            rerun_fn = getattr(st, "rerun", None)
            if callable(rerun_fn):
                try:
                    rerun_fn(scope="app")
                except TypeError:
                    rerun_fn()
    else:
        components.html(html, height=IFRAME_HEIGHT, scrolling=True, tab_index=0)
        render_operator_actions_bar()
    watch_new_frame()


if __name__ == "__main__":
    main()
