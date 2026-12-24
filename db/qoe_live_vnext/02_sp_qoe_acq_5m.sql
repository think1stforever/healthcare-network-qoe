USE ROLE NETOPS_ENG_ROLE;
USE WAREHOUSE NETOPS_WH_S;
USE DATABASE NETOPS_DB;
USE SCHEMA TELEMETRY_STG;


CREATE OR REPLACE PROCEDURE SP_QOE_REFRESH_EDGE_DIM()
COPY GRANTS
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python==1.59.0', 'requests==2.34.2', 'pandas==2.3.3', 'pyarrow==24.0.0')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (QOE_OBSERVE_EAI)
SECRETS = ('cred' = NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET)
EXECUTE AS OWNER
AS
$$
import json
import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
import _snowflake
import pandas as pd
import requests

DEFAULT_PLATFORM_CONFIG = {
    "OBSERVE_CUSTOMER_ID": "000000000000",
    "DS_SDWAN_PROMETHEUS": "41000001",
    "DS_SDWAN_EDGES": "41000002",
    "DS_WIRELESS_HEALTH": "41000003",
    "DS_VELO_LINK_SCORE": "41000004",
    "DS_VELO_PATH_SCORE": "41000005",
    "DS_AI_SRE_EVENTS": "41000101",
    "DS_MONITOR_ALARMS": "41000102",
    "DS_SOLARWINDS_LOGS": "41000103",
    "DS_SOLARWINDS_METRICS": "41000104",
    "DS_SYSLOG_ALL_LOGS": "41000105",
    "DS_OBS_SYNC_DATASTREAM": "41000106",
    "DS_OBS_SYNC_DATASET": "41000107",
    "DS_POWER_OUTAGE": "41000108",
    "DS_CITRIX_SESSIONS_5M": "41000109",
    "DS_CITRIX_ATTEMPTS_5M": "41000110",
    "DS_SITE_HEALTH_30M": "41000111",
    "DS_MASS_OUTAGE": "41000112",
    "ENTERPRISE_SITE_DEFAULT": "Enterprise",
}


def _load_platform_config(session) -> dict:
    cfg = dict(DEFAULT_PLATFORM_CONFIG)
    try:
        rows = session.sql(
            "SELECT CONFIG_KEY, CONFIG_VALUE FROM NETOPS_DB.TELEMETRY_STG.QOE_PLATFORM_CONFIG"
        ).collect()
        for r in rows:
            k = str(r["CONFIG_KEY"] or "").strip().upper()
            v = str(r["CONFIG_VALUE"] or "").strip()
            if k and v:
                cfg[k] = v
    except Exception:
        pass
    return cfg

EXCL_RE = re.compile(r"^(STAGED|LAB)[_-]", re.IGNORECASE)

OPAL_EDGES = """
make_col valid_from:row_start_time(), valid_to:row_end_time(), links_json:string(links), edge_ip:string(edgeIP)
make_table
pick_col valid_from, valid_to, logicalId, Name, siteCode, edgeState, is_non_production, is_business_partner, links_json,
    haState, modelNumber, edge_ip, serviceUpDuration
make_col latest_vf:window(max(valid_from), group_by(logicalId))
make_col latest_state:window(any_not_null(if(valid_from = latest_vf, string(edgeState), string_null())), group_by(logicalId))
make_col last_diff_vf:window(max(if(string(edgeState) != latest_state, valid_from, timestamp_null())), group_by(logicalId))
make_col state_since_vf:window(min(if(string(edgeState) = latest_state and (is_null(last_diff_vf) or valid_from > last_diff_vf), valid_from, timestamp_null())), group_by(logicalId))
filter valid_from = latest_vf
"""

def _auth_header(customer_id: str) -> str:
    raw = _snowflake.get_generic_secret_string("cred")
    token = raw
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict) and "token" in parsed:
            token = parsed["token"]
    except Exception:
        pass
    token = str(token).strip()
    cred = token if " " in token else f"{customer_id} {token}"
    return f"Bearer {cred}"

def _ts_str(val):
    if val is None or val == "":
        return None
    s = str(val).strip()
    if s.lstrip("-").isdigit():
        dt = datetime.fromtimestamp(int(s) / 1e9, tz=timezone.utc)
    else:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")

def _to_bool(val):
    if isinstance(val, bool):
        return val
    if val is None:
        return None
    return str(val).strip().lower() == "true"

def _text(val):
    text = "" if val is None else str(val).strip()
    return text or None

def _stage_load(session, tmp_tbl: str, ddl_cols: str, df: pd.DataFrame):
    tag = uuid.uuid4().hex[:12]
    local_path = f"/tmp/{tmp_tbl}_{tag}.parquet"
    stage_prefix = f"@QOE_VNEXT_INGEST_STAGE/{tmp_tbl}_{tag}"
    df.to_parquet(local_path, index=False)
    try:
        session.sql(f"CREATE OR REPLACE TRANSIENT TABLE {tmp_tbl} ({ddl_cols})").collect()
        session.file.put(local_path, stage_prefix, auto_compress=False, overwrite=True)
        session.sql(f"""
            COPY INTO {tmp_tbl}
            FROM {stage_prefix}
            FILE_FORMAT = (TYPE = PARQUET)
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        """).collect()
    finally:
        try:
            session.sql(f"REMOVE {stage_prefix}").collect()
        except Exception:
            pass
        if os.path.exists(local_path):
            os.remove(local_path)

def run(session):
    run_id = f"edge_dim_{uuid.uuid4().hex[:12]}"
    t0 = time.perf_counter()
    now_utc = datetime.now(timezone.utc)
    cfg = _load_platform_config(session)
    customer_id = cfg["OBSERVE_CUSTOMER_ID"]
    ds_edges = cfg["DS_SDWAN_EDGES"]
    export_url = f"https://{customer_id}.observeinc.com/v1/meta/export/query"
    enterprise_default = cfg["ENTERPRISE_SITE_DEFAULT"].strip().upper()
    start_s = (now_utc - timedelta(hours=26)).strftime("%Y-%m-%dT%H:%M:%SZ")
    end_s = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

    body = {
        "query": {
            "outputStage": "main",
            "stages": [{
                "stageID": "main",
                "input": [{"inputName": "src", "datasetId": ds_edges}],
                "pipeline": OPAL_EDGES,
            }],
        },
        "rowCount": "50000",
    }
    resp = requests.post(
        export_url,
        params={"startTime": start_s, "endTime": end_s},
        headers={
            "Authorization": _auth_header(customer_id),
            "Content-Type": "application/json",
            "Accept": "application/x-ndjson",
        },
        json=body,
        timeout=(10, 60),
    )
    if resp.status_code != 200:
        raise RuntimeError(f"Observe {ds_edges} HTTP {resp.status_code}")

    rows = []
    now_str = now_utc.strftime("%Y-%m-%d %H:%M:%S.%f")
    for line in resp.text.splitlines():
        if not line.strip():
            continue
        rec = json.loads(line)
        lid = rec.get("logicalId")
        if not lid:
            continue
        name = str(rec.get("Name") or "").strip()
        excl = bool(EXCL_RE.match(name))
        extracted = None if (excl or not name) else name.split("-", 1)[0].strip().upper()
        vco_links = []
        raw_links = rec.get("links_json")
        if raw_links:
            try:
                parsed_links = json.loads(raw_links) if isinstance(raw_links, str) else raw_links
                if isinstance(parsed_links, list):
                    vco_links = sorted({
                        re.sub(r"\s+", " ", str(lk.get("display_name") or "").strip())
                        for lk in parsed_links
                        if isinstance(lk, dict) and str(lk.get("display_name") or "").strip()
                    })
            except Exception:
                vco_links = []
        rows.append({
            "LOGICAL_ID": str(lid),
            "EDGE_NAME": name or None,
            "RAW_SITE_CODE": (lambda s: None if not s or s == enterprise_default else s)(str(rec.get("siteCode") or "").strip().upper()),
            "EDGE_STATE": (str(rec.get("edgeState")).strip().upper() if rec.get("edgeState") else None),
            "IS_NON_PRODUCTION": _to_bool(rec.get("is_non_production")),
            "IS_BUSINESS_PARTNER": _to_bool(rec.get("is_business_partner")),
            "VALID_FROM_UTC": _ts_str(rec.get("state_since_vf") or rec.get("valid_from")),
            "VALID_TO_UTC": _ts_str(rec.get("valid_to")),
            "EXTRACTED_SITE_CODE": extracted,
            "EXCLUDED_PREFIX": excl,
            "VCO_LINK_NAMES_JSON": json.dumps(vco_links),
            "UPDATED_AT_UTC": now_str,
            "HA_STATE": _text(rec.get("haState")),
            "MODEL_NUMBER": _text(rec.get("modelNumber")),
            "EDGE_IP": _text(rec.get("edge_ip")),
            "SERVICE_UP_DURATION": _text(rec.get("serviceUpDuration")),
        })

    if not rows:
        raise RuntimeError(f"Observe {ds_edges} returned 0 rows")

    tmp = f"STG_EDGE_DIM_{uuid.uuid4().hex[:10].upper()}"
    ddl = """
        LOGICAL_ID VARCHAR(256), EDGE_NAME VARCHAR(512), RAW_SITE_CODE VARCHAR(128),
        EDGE_STATE VARCHAR(64), IS_NON_PRODUCTION BOOLEAN, IS_BUSINESS_PARTNER BOOLEAN,
        VALID_FROM_UTC VARCHAR(64), VALID_TO_UTC VARCHAR(64),
        EXTRACTED_SITE_CODE VARCHAR(64), EXCLUDED_PREFIX BOOLEAN,
        VCO_LINK_NAMES_JSON VARCHAR(16777216), UPDATED_AT_UTC VARCHAR(64),
        HA_STATE VARCHAR(64), MODEL_NUMBER VARCHAR(128), EDGE_IP VARCHAR(64), SERVICE_UP_DURATION VARCHAR(64)
    """
    try:
        _stage_load(session, tmp, ddl, pd.DataFrame(rows))
        session.sql(f"""
            MERGE INTO QOE_DIM_SDWAN_EDGE_CURRENT t
            USING (
                SELECT LOGICAL_ID, EDGE_NAME, RAW_SITE_CODE, EDGE_STATE,
                       IS_NON_PRODUCTION, IS_BUSINESS_PARTNER,
                       TRY_TO_TIMESTAMP_NTZ(VALID_FROM_UTC) AS VALID_FROM_UTC,
                       TRY_TO_TIMESTAMP_NTZ(VALID_TO_UTC) AS VALID_TO_UTC,
                       EXTRACTED_SITE_CODE, EXCLUDED_PREFIX,
                       TRY_PARSE_JSON(VCO_LINK_NAMES_JSON) AS VCO_LINK_NAMES,
                       TRY_TO_TIMESTAMP_NTZ(UPDATED_AT_UTC) AS UPDATED_AT_UTC,
                       HA_STATE, MODEL_NUMBER, EDGE_IP,
                       TRY_TO_NUMBER(SERVICE_UP_DURATION) AS SERVICE_UP_DURATION
                FROM {tmp}
                QUALIFY ROW_NUMBER() OVER (PARTITION BY LOGICAL_ID ORDER BY TRY_TO_TIMESTAMP_NTZ(VALID_FROM_UTC) DESC NULLS LAST) = 1
            ) s
            ON t.LOGICAL_ID = s.LOGICAL_ID
            WHEN MATCHED AND (t.UPDATED_AT_UTC IS NULL OR s.UPDATED_AT_UTC IS NULL OR s.UPDATED_AT_UTC >= t.UPDATED_AT_UTC) THEN UPDATE SET
                EDGE_NAME = s.EDGE_NAME, RAW_SITE_CODE = s.RAW_SITE_CODE,
                EDGE_STATE = s.EDGE_STATE, IS_NON_PRODUCTION = s.IS_NON_PRODUCTION,
                IS_BUSINESS_PARTNER = s.IS_BUSINESS_PARTNER,
                VALID_FROM_UTC = s.VALID_FROM_UTC, VALID_TO_UTC = s.VALID_TO_UTC,
                EXTRACTED_SITE_CODE = s.EXTRACTED_SITE_CODE, EXCLUDED_PREFIX = s.EXCLUDED_PREFIX,
                VCO_LINK_NAMES = COALESCE(s.VCO_LINK_NAMES, t.VCO_LINK_NAMES),
                UPDATED_AT_UTC = s.UPDATED_AT_UTC,
                HA_STATE = s.HA_STATE, MODEL_NUMBER = s.MODEL_NUMBER,
                EDGE_IP = s.EDGE_IP, SERVICE_UP_DURATION = s.SERVICE_UP_DURATION
            WHEN NOT MATCHED THEN INSERT (
                LOGICAL_ID, EDGE_NAME, RAW_SITE_CODE, EDGE_STATE,
                IS_NON_PRODUCTION, IS_BUSINESS_PARTNER, VALID_FROM_UTC, VALID_TO_UTC,
                EXTRACTED_SITE_CODE, EXCLUDED_PREFIX, VCO_LINK_NAMES, UPDATED_AT_UTC,
                HA_STATE, MODEL_NUMBER, EDGE_IP, SERVICE_UP_DURATION
            ) VALUES (
                s.LOGICAL_ID, s.EDGE_NAME, s.RAW_SITE_CODE, s.EDGE_STATE,
                s.IS_NON_PRODUCTION, s.IS_BUSINESS_PARTNER, s.VALID_FROM_UTC, s.VALID_TO_UTC,
                s.EXTRACTED_SITE_CODE, s.EXCLUDED_PREFIX, s.VCO_LINK_NAMES, s.UPDATED_AT_UTC,
                s.HA_STATE, s.MODEL_NUMBER, s.EDGE_IP, s.SERVICE_UP_DURATION
            )
        """).collect()
    finally:
        session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

    dur = round(time.perf_counter() - t0, 3)
    session.sql(
        """INSERT INTO QOE_INGEST_RUN_LOG
           (RUN_ID, JOB_NAME, STATUS, STARTED_AT_UTC, COMPLETED_AT_UTC, DURATION_S,
            WINDOW_START_UTC, WINDOW_END_UTC, EDGE_DIM_ROWS)
           VALUES (?, 'SP_QOE_REFRESH_EDGE_DIM', 'SUCCESS', TRY_TO_TIMESTAMP_NTZ(?),
                   CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ, ?,
                   TRY_TO_TIMESTAMP_NTZ(?), TRY_TO_TIMESTAMP_NTZ(?), ?)""",
        params=[run_id, now_str, dur, start_s.replace("T", " ").replace("Z", ""), end_s.replace("T", " ").replace("Z", ""), len(rows)],
    ).collect()
    return {"status": "SUCCESS", "run_id": run_id, "edge_dim_rows": len(rows), "duration_s": dur}
$$;

CREATE OR REPLACE PROCEDURE SP_QOE_REFRESH_SW_NODE_DIM()
COPY GRANTS
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python==1.59.0', 'requests==2.34.2', 'pandas==2.3.3', 'pyarrow==24.0.0')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (QOE_OBSERVE_EAI)
SECRETS = ('cred' = NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET)
EXECUTE AS OWNER
AS
$$
import json
import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
import _snowflake
import pandas as pd
import requests

DEFAULT_PLATFORM_CONFIG = {
    "OBSERVE_CUSTOMER_ID": "000000000000",
    "DS_SDWAN_PROMETHEUS": "41000001",
    "DS_SDWAN_EDGES": "41000002",
    "DS_WIRELESS_HEALTH": "41000003",
    "DS_VELO_LINK_SCORE": "41000004",
    "DS_VELO_PATH_SCORE": "41000005",
    "DS_AI_SRE_EVENTS": "41000101",
    "DS_MONITOR_ALARMS": "41000102",
    "DS_SOLARWINDS_LOGS": "41000103",
    "DS_SOLARWINDS_METRICS": "41000104",
    "DS_SYSLOG_ALL_LOGS": "41000105",
    "DS_OBS_SYNC_DATASTREAM": "41000106",
    "DS_OBS_SYNC_DATASET": "41000107",
    "DS_POWER_OUTAGE": "41000108",
    "DS_CITRIX_SESSIONS_5M": "41000109",
    "DS_CITRIX_ATTEMPTS_5M": "41000110",
    "DS_SITE_HEALTH_30M": "41000111",
    "DS_MASS_OUTAGE": "41000112",
    "ENTERPRISE_SITE_DEFAULT": "Enterprise",
}


def _load_platform_config(session) -> dict:
    cfg = dict(DEFAULT_PLATFORM_CONFIG)
    try:
        rows = session.sql(
            "SELECT CONFIG_KEY, CONFIG_VALUE FROM NETOPS_DB.TELEMETRY_STG.QOE_PLATFORM_CONFIG"
        ).collect()
        for r in rows:
            k = str(r["CONFIG_KEY"] or "").strip().upper()
            v = str(r["CONFIG_VALUE"] or "").strip()
            if k and v:
                cfg[k] = v
    except Exception:
        pass
    return cfg

SITE_CODE_RE = re.compile(r"^[A-Z]{2}[A-Z0-9]{5}$")
IPV4_RE = re.compile(r"^\d{1,3}(?:\.\d{1,3}){3}$")
BAD_SITE_TOKENS = {"IPSI", ".FACILITY", "FACILITY", "UNKNOWN", "NONE", "NULL"}

OPAL_SW_NODE_DIM = """
filter string(resource_attributes['service.name']) = "solarwinds-swis-poller"
filter string(attributes['solarwinds.dataset']) = "node_inventory"
make_col event_time_utc:timestamp,
    node_id:int64(attributes['node.id']),
    node_caption:string(attributes['node.caption']),
    node_ip:string(attributes['node.ip']),
    node_facility:string(attributes['node.facility']),
    node_vendor:string(attributes['node.vendor']),
    node_platform:string(attributes['node.platform']),
    node_tier:string(attributes['node.tier_level']),
    payload_json:body
filter not is_null(node_id)
make_table
make_col latest_ts:window(max(event_time_utc), group_by(node_id))
filter event_time_utc = latest_ts
dedup node_id
pick_col event_time_utc, node_id, node_caption, node_ip, node_facility, node_vendor, node_platform, node_tier, payload_json
"""

def _auth_header(customer_id: str) -> str:
    raw = _snowflake.get_generic_secret_string("cred")
    token = raw
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict) and "token" in parsed:
            token = parsed["token"]
    except Exception:
        pass
    token = str(token).strip()
    cred = token if " " in token else f"{customer_id} {token}"
    return f"Bearer {cred}"

def _clean_site_code(*candidates):
    for raw in candidates:
        if raw is None:
            continue
        s = str(raw).strip().upper()
        if not s or s in BAD_SITE_TOKENS or IPV4_RE.match(s) or s.startswith("."):
            continue
        tok = re.split(r"[\s\-._/]+", s)[0]
        if not tok or tok in BAD_SITE_TOKENS or IPV4_RE.match(tok):
            continue
        if len(tok) == 9 and tok.endswith("NT"):
            tok = tok[:7]
        elif len(tok) == 8 and tok.endswith("NT"):
            tok = tok[:6]
        if SITE_CODE_RE.match(tok):
            return tok
    return None

def _ts_str(val):
    if val is None or val == "":
        return None
    s = str(val).strip()
    if not s:
        return None
    if s.isdigit():
        ns = int(s)
        sec, rem_ns = divmod(ns, 1_000_000_000)
        dt_ns = datetime.fromtimestamp(sec, tz=timezone.utc).replace(microsecond=rem_ns // 1000)
        return dt_ns.strftime("%Y-%m-%d %H:%M:%S.%f")
    iso = s[:-1] + "+00:00" if s.endswith(("Z", "z")) else s
    m_frac = re.match(r"^(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2})\.(\d+)(.*)$", iso)
    if m_frac:
        iso = f"{m_frac.group(1)}.{m_frac.group(2)[:6].ljust(6, '0')}{m_frac.group(3)}"
    try:
        dt = datetime.fromisoformat(iso.replace(" ", "T", 1))
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    except ValueError:
        if s.endswith(("Z", "z")):
            s = s[:-1]
        s = s.replace("T", " ")
        if "." in s:
            base, frac = s.split(".", 1)
            s = f"{base}.{frac[:6]}"
        return s

def _to_bool(val):
    if val is None or val == "":
        return None
    if isinstance(val, bool):
        return val
    return str(val).strip().lower() in ("true", "1", "yes")

def _int(val):
    if val is None or val == "":
        return None
    try:
        return int(float(val))
    except Exception:
        return None

PII_BEARER_JWT_PAT_RE = re.compile(
    r"(?:\bBearer\s+(?:\d+\s+)?[A-Za-z0-9._~+/=-]{16,}|\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b|\b(?:github_pat|ghp|gho|ghu|ghs|ghr|pat|sfpat)_[A-Za-z0-9_]{16,}\b)",
    re.IGNORECASE,
)
PII_MRN_RE = re.compile(r"\b(?:MRN|Medical\s+Record\s+Number)\s*[:=#]?\s*[A-Z0-9-]{6,14}\b", re.IGNORECASE)
PII_EMAIL_UPN_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
PII_SSN_RE = re.compile(
    r"(?<!\d)(?:\d{3}-\d{2}-\d{4}|\b(?:SSN|Social\s+Security(?:\s+(?:Number|Num|No|#))?)\s*[:=#-]?\s*\d{3}[-.\s]?\d{2}[-.\s]?\d{4})(?!\d)",
    re.IGNORECASE,
)
PII_MAC_RE = re.compile(r"\b(?:[0-9A-Fa-f]{2}[:-]){5}[0-9A-Fa-f]{2}\b|\b(?:[0-9A-Fa-f]{4}\.){2}[0-9A-Fa-f]{4}\b")
PII_PHONE_RE = re.compile(
    r"(?<!\d)(?:\+1\d{10}|(?:\+?1[-.\s]?)?(?:\(\d{3}\)[-.\s]?\d{3}[-.\s]?\d{4}|\d{3}[-.\s]\d{3}[-.\s]?\d{4})|\b(?:(?:phone|tel|mobile|cell|lcon|contact|call)(?:\s+(?:phone|number|num|no))?\s*[:=#-]?\s*)(?:\+?1)?\d{10})(?!\d)",
    re.IGNORECASE,
)

def _sanitize_sw_text(val, limit=256):
    if val is None:
        return None
    s = str(val).strip()
    if not s:
        return None
    s = PII_BEARER_JWT_PAT_RE.sub("[REDACTED_TOKEN]", s)
    s = PII_MRN_RE.sub("[REDACTED_MRN]", s)
    s = PII_EMAIL_UPN_RE.sub("[REDACTED_EMAIL]", s)
    s = PII_SSN_RE.sub("[REDACTED_SSN]", s)
    s = PII_MAC_RE.sub("[REDACTED_MAC]", s)
    s = PII_PHONE_RE.sub("[REDACTED_PHONE]", s)
    s = re.sub(r"\s+", " ", s).strip()
    if not s:
        return None
    return s[:limit] if limit else s

def _text(val, limit=None):
    return _sanitize_sw_text(val, limit=limit)

def _stage_load(session, tmp_tbl: str, ddl_cols: str, df: pd.DataFrame):
    fname = f"{tmp_tbl}.parquet"
    local_path = f"/tmp/{fname}"
    df.to_parquet(local_path, index=False, engine="pyarrow")
    try:
        session.sql(f"CREATE OR REPLACE TRANSIENT TABLE {tmp_tbl} ({ddl_cols})").collect()
        session.file.put(local_path, f"@QOE_VNEXT_INGEST_STAGE/{tmp_tbl}", auto_compress=False, overwrite=True)
        session.sql(
            f"COPY INTO {tmp_tbl} FROM @QOE_VNEXT_INGEST_STAGE/{tmp_tbl} "
            f"FILE_FORMAT=(TYPE=PARQUET) MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE"
        ).collect()
    finally:
        try:
            session.sql(f"REMOVE @QOE_VNEXT_INGEST_STAGE/{tmp_tbl}").collect()
        except Exception:
            pass
        if os.path.exists(local_path):
            os.remove(local_path)

def _align_dim_mid_5m(start_dt: datetime, end_dt: datetime):
    mid_epoch = int((start_dt.timestamp() + end_dt.timestamp()) // 2)
    aligned_epoch = (mid_epoch // 300) * 300
    mid_dt = datetime.fromtimestamp(aligned_epoch, tz=timezone.utc)
    if mid_dt <= start_dt:
        aligned_epoch += 300
        mid_dt = datetime.fromtimestamp(aligned_epoch, tz=timezone.utc)
    if mid_dt <= start_dt or mid_dt >= end_dt:
        return None
    return mid_dt


def _fetch_dim_window(auth: str, export_url: str, ds_sw_logs: str, start_dt: datetime, end_dt: datetime, row_count: int = 25000):
    resp = requests.post(
        export_url,
        params={
            "startTime": start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "endTime": end_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
        headers={
            "Authorization": auth,
            "Accept": "application/x-ndjson",
            "Content-Type": "application/json",
        },
        json={
            "query": {
                "stages": [{
                    "stageID": "s1",
                    "input": [{"inputName": "main", "datasetId": ds_sw_logs}],
                    "pipeline": OPAL_SW_NODE_DIM,
                }]
            },
            "rowCount": "25000" if row_count == 25000 else str(int(row_count)),
        },
        timeout=90,
    )
    resp.raise_for_status()
    return [json.loads(line) for line in resp.text.splitlines() if line.strip()]


def _fetch_dim_checked(
    auth: str,
    export_url: str,
    ds_sw_logs: str,
    start_dt: datetime,
    end_dt: datetime,
    row_count: int = 25000,
    min_window_s: int = 300,
):
    recs = _fetch_dim_window(auth, export_url, ds_sw_logs, start_dt, end_dt, row_count)
    if len(recs) < row_count:
        return recs, False
    if (end_dt - start_dt).total_seconds() <= min_window_s:
        return recs, True
    mid_dt = _align_dim_mid_5m(start_dt, end_dt)
    if mid_dt is None:
        return recs, True
    left_recs, left_trunc = _fetch_dim_checked(auth, export_url, ds_sw_logs, start_dt, mid_dt, row_count, min_window_s)
    right_recs, right_trunc = _fetch_dim_checked(auth, export_url, ds_sw_logs, mid_dt, end_dt, row_count, min_window_s)
    return left_recs + right_recs, (left_trunc or right_trunc)


def run(session):
    run_id = f"swdim_{uuid.uuid4().hex[:12]}"
    t0 = time.perf_counter()
    now_utc = datetime.now(timezone.utc)
    now_str = now_utc.strftime("%Y-%m-%d %H:%M:%S.%f")
    cfg = _load_platform_config(session)
    customer_id = cfg["OBSERVE_CUSTOMER_ID"]
    ds_sw_logs = cfg["DS_SOLARWINDS_LOGS"]
    export_url = f"https://{customer_id}.observeinc.com/v1/meta/export/query"
    start_dt = now_utc - timedelta(minutes=90)
    end_s = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    start_s = start_dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    raw_records, dim_truncated = _fetch_dim_checked(_auth_header(customer_id), export_url, ds_sw_logs, start_dt, now_utc, 25000, 300)
    latest_by_nid = {}
    for r in raw_records:
        nid_chk = _int(r.get("node_id"))
        if nid_chk is None:
            continue
        ev_ts = _ts_str(r.get("event_time_utc")) or ""
        prev = latest_by_nid.get(nid_chk)
        if prev is None or ev_ts >= prev[0]:
            latest_by_nid[nid_chk] = (ev_ts, r)

    rows = []
    for _, r in latest_by_nid.values():
        nid = _int(r.get("node_id"))
        if nid is None:
            continue
        payload = {}
        raw_payload = r.get("payload_json")
        if isinstance(raw_payload, str) and raw_payload.strip():
            try:
                parsed = json.loads(raw_payload)
                if isinstance(parsed, dict):
                    payload = parsed
            except Exception:
                pass
        elif isinstance(raw_payload, dict):
            payload = raw_payload

        caption = _sanitize_sw_text(payload.get("Caption") or r.get("node_caption"), 512)
        sys_name = _sanitize_sw_text(payload.get("SysName"), 512)
        facility = _sanitize_sw_text(payload.get("Facility") or r.get("node_facility"), 512)
        campus_acronym = _sanitize_sw_text(payload.get("Facility_Campus_Acronym"), 64)
        site_code = _clean_site_code(campus_acronym, facility, caption, sys_name)

        rows.append({
            "NODE_ID": nid,
            "NODE_CAPTION": caption,
            "SYS_NAME": sys_name,
            "IP_ADDRESS": _text(payload.get("IPAddress") or r.get("node_ip"), 64),
            "SITE_CODE": site_code,
            "FACILITY": facility,
            "FACILITY_CAMPUS_ACRONYM": campus_acronym,
            "TIER_LEVEL": _text(payload.get("Tier_Level") or r.get("node_tier"), 64),
            "VENDOR": _text(payload.get("Vendor") or r.get("node_vendor"), 256),
            "MACHINE_TYPE": _text(payload.get("MachineType"), 256),
            "PLATFORM": _text(payload.get("Platform") or r.get("node_platform"), 128),
            "DEVICE_CLASS": _text(payload.get("Device_Class"), 128),
            "DEVICE_FAMILY": _text(payload.get("Device_Family"), 128),
            "DEVICE_TYPE": _text(payload.get("Device_Type"), 128),
            "CORE_DEVICE": _to_bool(payload.get("Core_Device")),
            "CLINICAL_NETWORKS": _to_bool(payload.get("ClinicalNetworksTag")),
            "IDF_CLOSET": _text(payload.get("IDF_Closet"), 256),
            "RESPONSIBLE_TEAM": _text(payload.get("ResponsibleTeam"), 256),
            "TRANSPORT": _text(payload.get("Transport"), 128),
            "STATUS": _int(payload.get("Status")),
            "STATUS_DESCRIPTION": _text(payload.get("StatusDescription"), 1024),
            "UNMANAGED": _to_bool(payload.get("UnManaged")),
            "LAST_SYNC_UTC": _ts_str(payload.get("LastSync") or r.get("event_time_utc")),
            "UPDATED_AT_UTC": now_str,
        })

    if not rows:
        return {"status": "EMPTY", "run_id": run_id, "sw_node_dim_rows": 0}

    df = pd.DataFrame(rows)
    tmp = f"TMP_QOE_SW_NODE_DIM_{uuid.uuid4().hex[:8].upper()}"
    ddl_cols = """
        NODE_ID NUMBER(18,0), NODE_CAPTION VARCHAR(512), SYS_NAME VARCHAR(512),
        IP_ADDRESS VARCHAR(64), SITE_CODE VARCHAR(64), FACILITY VARCHAR(512),
        FACILITY_CAMPUS_ACRONYM VARCHAR(64), TIER_LEVEL VARCHAR(64), VENDOR VARCHAR(256),
        MACHINE_TYPE VARCHAR(256), PLATFORM VARCHAR(128), DEVICE_CLASS VARCHAR(128),
        DEVICE_FAMILY VARCHAR(128), DEVICE_TYPE VARCHAR(128), CORE_DEVICE BOOLEAN,
        CLINICAL_NETWORKS BOOLEAN, IDF_CLOSET VARCHAR(256), RESPONSIBLE_TEAM VARCHAR(256),
        TRANSPORT VARCHAR(128), STATUS NUMBER(10,0), STATUS_DESCRIPTION VARCHAR(1024),
        UNMANAGED BOOLEAN, LAST_SYNC_UTC VARCHAR(64), UPDATED_AT_UTC VARCHAR(64)
    """
    try:
        _stage_load(session, tmp, ddl_cols, df)
        session.sql(f"""
            MERGE INTO QOE_DIM_SOLARWINDS_NODE_CURRENT t
            USING (
                SELECT
                    NODE_ID, NODE_CAPTION, SYS_NAME, IP_ADDRESS, SITE_CODE, FACILITY,
                    FACILITY_CAMPUS_ACRONYM, TIER_LEVEL, VENDOR, MACHINE_TYPE, PLATFORM,
                    DEVICE_CLASS, DEVICE_FAMILY, DEVICE_TYPE, CORE_DEVICE, CLINICAL_NETWORKS,
                    IDF_CLOSET, RESPONSIBLE_TEAM, TRANSPORT, STATUS, STATUS_DESCRIPTION,
                    UNMANAGED,
                    TRY_TO_TIMESTAMP_NTZ(LAST_SYNC_UTC) AS LAST_SYNC_UTC,
                    TRY_TO_TIMESTAMP_NTZ(UPDATED_AT_UTC) AS UPDATED_AT_UTC
                FROM {tmp}
                QUALIFY ROW_NUMBER() OVER (PARTITION BY NODE_ID ORDER BY TRY_TO_TIMESTAMP_NTZ(LAST_SYNC_UTC) DESC NULLS LAST) = 1
            ) s
            ON t.NODE_ID = s.NODE_ID
            WHEN MATCHED AND (t.LAST_SYNC_UTC IS NULL OR (s.LAST_SYNC_UTC IS NOT NULL AND s.LAST_SYNC_UTC >= t.LAST_SYNC_UTC)) THEN UPDATE SET
                NODE_CAPTION = s.NODE_CAPTION,
                SYS_NAME = s.SYS_NAME,
                IP_ADDRESS = s.IP_ADDRESS,
                SITE_CODE = s.SITE_CODE,
                FACILITY = s.FACILITY,
                FACILITY_CAMPUS_ACRONYM = s.FACILITY_CAMPUS_ACRONYM,
                TIER_LEVEL = s.TIER_LEVEL,
                VENDOR = s.VENDOR,
                MACHINE_TYPE = s.MACHINE_TYPE,
                PLATFORM = s.PLATFORM,
                DEVICE_CLASS = s.DEVICE_CLASS,
                DEVICE_FAMILY = s.DEVICE_FAMILY,
                DEVICE_TYPE = s.DEVICE_TYPE,
                CORE_DEVICE = s.CORE_DEVICE,
                CLINICAL_NETWORKS = s.CLINICAL_NETWORKS,
                IDF_CLOSET = s.IDF_CLOSET,
                RESPONSIBLE_TEAM = s.RESPONSIBLE_TEAM,
                TRANSPORT = s.TRANSPORT,
                STATUS = s.STATUS,
                STATUS_DESCRIPTION = s.STATUS_DESCRIPTION,
                UNMANAGED = s.UNMANAGED,
                LAST_SYNC_UTC = s.LAST_SYNC_UTC,
                UPDATED_AT_UTC = s.UPDATED_AT_UTC
            WHEN NOT MATCHED THEN INSERT (
                NODE_ID, NODE_CAPTION, SYS_NAME, IP_ADDRESS, SITE_CODE, FACILITY,
                FACILITY_CAMPUS_ACRONYM, TIER_LEVEL, VENDOR, MACHINE_TYPE, PLATFORM,
                DEVICE_CLASS, DEVICE_FAMILY, DEVICE_TYPE, CORE_DEVICE, CLINICAL_NETWORKS,
                IDF_CLOSET, RESPONSIBLE_TEAM, TRANSPORT, STATUS, STATUS_DESCRIPTION,
                UNMANAGED, LAST_SYNC_UTC, UPDATED_AT_UTC
            ) VALUES (
                s.NODE_ID, s.NODE_CAPTION, s.SYS_NAME, s.IP_ADDRESS, s.SITE_CODE, s.FACILITY,
                s.FACILITY_CAMPUS_ACRONYM, s.TIER_LEVEL, s.VENDOR, s.MACHINE_TYPE, s.PLATFORM,
                s.DEVICE_CLASS, s.DEVICE_FAMILY, s.DEVICE_TYPE, s.CORE_DEVICE, s.CLINICAL_NETWORKS,
                s.IDF_CLOSET, s.RESPONSIBLE_TEAM, s.TRANSPORT, s.STATUS, s.STATUS_DESCRIPTION,
                s.UNMANAGED, s.LAST_SYNC_UTC, s.UPDATED_AT_UTC
            )
        """).collect()
    finally:
        session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

    dur = round(time.perf_counter() - t0, 3)
    run_status = "PARTIAL" if dim_truncated else "SUCCESS"
    details_json = json.dumps({"sw_node_dim_truncated": bool(dim_truncated)})
    session.sql(
        """INSERT INTO QOE_INGEST_RUN_LOG
           (RUN_ID, JOB_NAME, STATUS, STARTED_AT_UTC, COMPLETED_AT_UTC, DURATION_S,
            WINDOW_START_UTC, WINDOW_END_UTC, SW_NODE_ROWS, DETAILS)
           SELECT ?, 'SP_QOE_REFRESH_SW_NODE_DIM', ?, TRY_TO_TIMESTAMP_NTZ(?),
                  CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ, ?,
                  TRY_TO_TIMESTAMP_NTZ(?), TRY_TO_TIMESTAMP_NTZ(?), ?, PARSE_JSON(?)""",
        params=[
            run_id, run_status, now_str, dur,
            start_s.replace("T", " ").replace("Z", ""),
            end_s.replace("T", " ").replace("Z", ""),
            len(rows), details_json,
        ],
    ).collect()
    return {
        "status": run_status,
        "truncated": dim_truncated,
        "run_id": run_id,
        "sw_node_dim_rows": len(rows),
        "duration_s": dur,
    }
$$;



CREATE OR REPLACE PROCEDURE SP_QOE_ACQ_5M(P_END_UTC VARCHAR DEFAULT NULL)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python==1.59.0', 'requests==2.34.2', 'pandas==2.3.3', 'pyarrow==24.0.0')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (QOE_OBSERVE_EAI)
SECRETS = ('cred' = NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET)
EXECUTE AS OWNER
AS
$$
import hashlib
import json
import os
import re
import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import _snowflake
import pandas as pd
import requests

DEFAULT_PLATFORM_CONFIG = {
    "OBSERVE_CUSTOMER_ID": "000000000000",
    "DS_SDWAN_PROMETHEUS": "41000001",
    "DS_SDWAN_EDGES": "41000002",
    "DS_WIRELESS_HEALTH": "41000003",
    "DS_VELO_LINK_SCORE": "41000004",
    "DS_VELO_PATH_SCORE": "41000005",
    "DS_AI_SRE_EVENTS": "41000101",
    "DS_MONITOR_ALARMS": "41000102",
    "DS_SOLARWINDS_LOGS": "41000103",
    "DS_SOLARWINDS_METRICS": "41000104",
    "DS_SYSLOG_ALL_LOGS": "41000105",
    "DS_OBS_SYNC_DATASTREAM": "41000106",
    "DS_OBS_SYNC_DATASET": "41000107",
    "DS_POWER_OUTAGE": "41000108",
    "DS_CITRIX_SESSIONS_5M": "41000109",
    "DS_CITRIX_ATTEMPTS_5M": "41000110",
    "DS_SITE_HEALTH_30M": "41000111",
    "DS_MASS_OUTAGE": "41000112",
    "ENTERPRISE_SITE_DEFAULT": "Enterprise",
}


def _load_platform_config(session) -> dict:
    cfg = dict(DEFAULT_PLATFORM_CONFIG)
    try:
        rows = session.sql(
            "SELECT CONFIG_KEY, CONFIG_VALUE FROM NETOPS_DB.TELEMETRY_STG.QOE_PLATFORM_CONFIG"
        ).collect()
        for r in rows:
            k = str(r["CONFIG_KEY"] or "").strip().upper()
            v = str(r["CONFIG_VALUE"] or "").strip()
            if k and v:
                cfg[k] = v
    except Exception:
        pass
    return cfg

CUSTOMER_ID = DEFAULT_PLATFORM_CONFIG["OBSERVE_CUSTOMER_ID"]
EXPORT_URL = f"https://{CUSTOMER_ID}.observeinc.com/v1/meta/export/query"

OPAL_RAW7 = """
filter metric = "up"
    or (metric = "vceLinkState" and value = 1)
    or metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge"
    or metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge"
    or metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge"
    or metric = "vceLinkTotRxPkts" or metric = "vceLinkTotTxPkts"
    or metric = "vceLinkTotRxBytes" or metric = "vceLinkTotTxbytes"
    or metric = "vceLinkCapacityBpsGaugeRx" or metric = "vceLinkCapacityBpsGaugeTx"
make_col event_time_utc:row_start_time(),
    logical_id:string(labels.logical_id),
    edge_name:string(labels.edge_name),
    link_name:string(labels.vceLinkName),
    link_state:string(labels.vceLinkState),
    labels_json:string(labels)
make_table
pick_col event_time_utc, metric, value, logical_id, edge_name, link_name, link_state, labels_json
"""

OPAL_EDGE_QUAL = """
filter metric = "vcePathRxAveLatency" or metric = "vcePathTxAveLatency"
    or metric = "vcePathRxLostPktGauge" or metric = "vcePathTxLostPktGauge"
    or metric = "vcePathRxJitterGauge" or metric = "vcePathTxJitterGauge"
    or metric = "vcePathRxPkt" or metric = "vcePathTxPkt"
dedup
make_col source_event_time_utc:row_start_time(),
    logical_id:string(labels.logical_id),
    path_peer:string(labels.vcePathPeerName),
    series_if_id:string(labels.vcePathIfIntId),
    series_ip:string(labels.vcePathIp),
    series_gw:string(labels.vcePathGwAddr),
    has_val:not is_null(value)
filter not is_null(logical_id) and not is_null(path_peer)
make_col prev_val:window(lag(value, 1), group_by(has_val, metric, logical_id, path_peer, series_if_id, series_ip, series_gw), order_by(source_event_time_utc)),
    prev_ts:window(lag(source_event_time_utc, 1), group_by(has_val, metric, logical_id, path_peer, series_if_id, series_ip, series_gw), order_by(source_event_time_utc))
make_col dt_ms:if(has_val, int64((source_event_time_utc - prev_ts) / 1ms), int64_null())
make_col counter_increase:if(not has_val or is_null(prev_val) or is_null(dt_ms) or dt_ms <= 0 or dt_ms > 900000 or float64(value) < float64(prev_val), float64_null(), float64(value) - float64(prev_val))
make_col direction:if(metric = "vcePathRxAveLatency" or metric = "vcePathRxLostPktGauge" or metric = "vcePathRxJitterGauge" or metric = "vcePathRxPkt", "RX", "TX"),
    metric_kind:if(metric = "vcePathRxAveLatency" or metric = "vcePathTxAveLatency", "latency", if(metric = "vcePathRxJitterGauge" or metric = "vcePathTxJitterGauge", "jitter", if(metric = "vcePathRxPkt" or metric = "vcePathTxPkt", "pkt", "loss")))
make_table
statsby
    lat_val:any_not_null(if(has_val and metric_kind = "latency", float64(value), float64_null())),
    jit_val:any_not_null(if(has_val and metric_kind = "jitter", float64(value), float64_null())),
    lost_delta:any_not_null(if(has_val and metric_kind = "loss", counter_increase, float64_null())),
    tot_delta:any_not_null(if(has_val and metric_kind = "pkt", counter_increase, float64_null())),
    prev_ts_lost:any_not_null(if(has_val and metric_kind = "loss" and not is_null(counter_increase), prev_ts, timestamp_null())),
    prev_ts_tot:any_not_null(if(has_val and metric_kind = "pkt" and not is_null(counter_increase), prev_ts, timestamp_null())),
    dt_lost_ms:any_not_null(if(has_val and metric_kind = "loss" and not is_null(counter_increase), dt_ms, int64_null())),
    dt_tot_ms:any_not_null(if(has_val and metric_kind = "pkt" and not is_null(counter_increase), dt_ms, int64_null())),
    group_by(source_event_time_utc, logical_id, direction, path_peer, series_if_id, series_ip, series_gw)
make_col poll_paired:(not is_null(lost_delta) and not is_null(tot_delta) and not is_null(prev_ts_lost) and not is_null(prev_ts_tot) and prev_ts_lost = prev_ts_tot and dt_lost_ms > 0 and dt_lost_ms <= 900000 and dt_lost_ms = dt_tot_ms and lost_delta >= 0.0 and tot_delta >= 0.0)
make_col paired_lost:if(poll_paired, lost_delta, 0.0),
    paired_tot:if(poll_paired, tot_delta, 0.0),
    n_paired_polls:if(poll_paired, 1, 0)
make_event source_event_time_utc
timechart 5m,
    n_latency_samples:sum(if(not is_null(lat_val), 1, 0)),
    latency_sum_ms:sum(coalesce(lat_val, 0.0)),
    n_jitter_samples:sum(if(not is_null(jit_val), 1, 0)),
    jitter_sum_ms:sum(coalesce(jit_val, 0.0)),
    n_loss_samples:sum(n_paired_polls),
    paired_lost_pkts:sum(paired_lost),
    paired_total_pkts:sum(paired_tot),
    group_by(logical_id, direction)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_table
make_col avg_latency_ms:if(n_latency_samples > 0, latency_sum_ms / float64(n_latency_samples), float64_null()),
    avg_jitter_ms:if(n_jitter_samples > 0, jitter_sum_ms / float64(n_jitter_samples), float64_null()),
    lost_pkts_total:if(n_loss_samples > 0, paired_lost_pkts, float64_null()),
    total_pkts_total:if(n_loss_samples > 0, paired_total_pkts, float64_null()),
    loss_pct:if(n_loss_samples > 0 and paired_total_pkts >= 100.0, if(100.0 * paired_lost_pkts / paired_total_pkts > 100.0, 100.0, if(100.0 * paired_lost_pkts / paired_total_pkts < 0.0, 0.0, 100.0 * paired_lost_pkts / paired_total_pkts)), float64_null())
pick_col bucket_start_utc, bucket_end_utc, logical_id, direction, n_latency_samples, avg_latency_ms, n_jitter_samples, avg_jitter_ms, n_loss_samples, lost_pkts_total, total_pkts_total, loss_pct
"""
OPAL_HB = """
filter starts_with(string(metric), "vcePath") or starts_with(string(metric), "vceLink")
make_col source_event_time_utc:row_start_time(),
    logical_id:string(labels.logical_id),
    success_row:if(not is_null(value), 1, 0),
    null_row:if(is_null(value), 1, 0)
filter not is_null(logical_id)
timechart 5m,
    n_success_polls:count_distinct_exact(if(success_row = 1, source_event_time_utc, timestamp_null())),
    n_null_placeholder_rows:sum(null_row),
    bucket_last_success_ts_utc:max(if(success_row = 1, source_event_time_utc, timestamp_null())),
    bucket_last_poll_ts_utc:max(source_event_time_utc),
    group_by(logical_id)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_table
pick_col bucket_start_utc, bucket_end_utc, logical_id, n_success_polls, n_null_placeholder_rows, bucket_last_success_ts_utc, bucket_last_poll_ts_utc
"""

OPAL_WIRELESS = """
timechart 5m,
    n_site_samples:count(),
    ap_device_count:last(ap_device_count),
    ap_device_good_health_count:last(ap_device_good_health_count),
    client_count:last(client_count),
    client_health_good_count:last(client_good_health_count),
    client_health_pct:last(client_health_pct),
    wireless_client_count:last(wireless_client_count),
    wireless_client_good_health_count:last(wireless_client_good_health_count),
    wireless_client_health_pct:last(wireless_client_health_pct),
    client_data_usage_bytes:last(client_data_usage_bytes),
    network_device_count:last(network_device_count),
    network_device_good_health_count:last(network_device_good_health_count),
    issue_count:last(issue_count),
    p1_issue_count:last(p1_issue_count),
    p2_issue_count:last(p2_issue_count),
    source_hierarchy:last(site_hierarchy),
    source_site_type:last(site_type),
    group_by(site_id, site_code)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_table
pick_col bucket_start_utc, bucket_end_utc, site_id, site_code, n_site_samples, ap_device_count, ap_device_good_health_count, client_count, client_health_good_count, client_health_pct, wireless_client_count, wireless_client_good_health_count, wireless_client_health_pct, client_data_usage_bytes, network_device_count, network_device_good_health_count, issue_count, p1_issue_count, p2_issue_count, source_hierarchy, source_site_type
"""

OPAL_VELO_LINK = """
make_col logical_id:string(labels.logical_id),
    edge_name:string(labels.edge_name),
    link_name:string(labels.vceLinkName)
filter not is_null(logical_id) and not is_null(link_name)
timechart 5m,
    voice_score:avg(float64(VoiceScore)),
    video_score:avg(float64(VideoScore)),
    tx_score:avg(float64(TransactionalScore)),
    n_samples:count(),
    edge_name:last(edge_name),
    group_by(logical_id, link_name)
make_col bucket_end_utc:row_end_time()
make_table
pick_col bucket_end_utc, logical_id, edge_name, link_name, voice_score, video_score, tx_score, n_samples
"""

OPAL_VELO_HUB = """
make_col logical_id:string(labels.logical_id),
    edge_name:string(labels.edge_name),
    peer_name:string(labels.vcePathPeerName)
filter not is_null(logical_id) and not is_null(peer_name)
timechart 5m,
    voice_score:avg(float64(VoiceScore)),
    video_score:avg(float64(VideoScore)),
    tx_score:avg(float64(TransactionalScore)),
    n_samples:count(),
    edge_name:last(edge_name),
    group_by(logical_id, peer_name)
make_col bucket_end_utc:row_end_time()
make_table
pick_col bucket_end_utc, logical_id, edge_name, peer_name, voice_score, video_score, tx_score, n_samples
"""

def _auth_header() -> str:
    raw = _snowflake.get_generic_secret_string("cred")
    token = raw
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict) and "token" in parsed:
            token = parsed["token"]
    except Exception:
        pass
    token = str(token).strip()
    cred = token if " " in token else f"{CUSTOMER_ID} {token}"
    return f"Bearer {cred}"

def _parse_dt(val):
    if val is None or val == "":
        return None
    s = str(val).strip()
    if s.lstrip("-").isdigit():
        iv = int(s)
        if abs(iv) > 10**15:
            return datetime.fromtimestamp(iv / 1e9, tz=timezone.utc)
        if abs(iv) > 10**12:
            return datetime.fromtimestamp(iv / 1e3, tz=timezone.utc)
        return datetime.fromtimestamp(iv, tz=timezone.utc)
    dt_v = datetime.fromisoformat(s.replace("Z", "+00:00"))
    return dt_v.replace(tzinfo=timezone.utc) if dt_v.tzinfo is None else dt_v.astimezone(timezone.utc)

def _fmt_dt(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f") if dt is not None else None


SITE_CODE_RE = re.compile(r"^[A-Z]{2}[A-Z0-9]{5}$")
IPV4_RE = re.compile(r"^\d{1,3}(?:\.\d{1,3}){3}$")
BAD_SITE_TOKENS = {"IPSI", ".FACILITY", "FACILITY", "UNKNOWN", "NONE", "NULL"}

OPAL_SW_NODE_5M = """
filter string(resource_attributes['service.name']) = "solarwinds-swis-poller"
    and (metric = "solarwinds.node.up"
         or metric = "solarwinds.node.status"
         or metric = "solarwinds.node.unmanaged"
         or metric = "solarwinds.node.response_time_ms"
         or metric = "solarwinds.node.packet_loss_percent"
         or metric = "solarwinds.node.cpu_load_percent"
         or metric = "solarwinds.node.memory_used_percent"
         or metric = "solarwinds.node.uptime_seconds")
make_col node_id:int64(attributes['node.id']),
    node_caption:string(attributes['node.caption']),
    node_ip:string(attributes['node.ip']),
    node_facility:string(attributes['node.facility']),
    node_vendor:string(attributes['node.vendor']),
    node_platform:string(attributes['node.platform']),
    node_tier:string(attributes['node.tier_level']),
    fac_tok:upper(split_part(string(attributes['node.facility']), " ", 1)),
    cap_tok:upper(split_part(string(attributes['node.caption']), "-", 1))
make_col fac_clean:if(strlen(fac_tok) = 9 and ends_with(fac_tok, "NT"), substring(fac_tok, 0, 7), fac_tok),
    cap_clean:if(strlen(cap_tok) = 9 and ends_with(cap_tok, "NT"), substring(cap_tok, 0, 7), cap_tok)
make_col site_code:if(strlen(fac_clean) = 7 and match_regex(fac_clean, /^[A-Z]{2}[A-Z0-9]{5}$/), fac_clean, if(strlen(cap_clean) = 7 and match_regex(cap_clean, /^[A-Z]{2}[A-Z0-9]{5}$/), cap_clean, string_null()))
filter not is_null(node_id)
timechart 5m,
    node_up:last_not_null(if(metric = "solarwinds.node.up", float64(value), float64_null())),
    node_status:last_not_null(if(metric = "solarwinds.node.status", float64(value), float64_null())),
    unmanaged:last_not_null(if(metric = "solarwinds.node.unmanaged", float64(value), float64_null())),
    response_time_ms:avg(if(metric = "solarwinds.node.response_time_ms", float64(value), float64_null())),
    packet_loss_pct:max(if(metric = "solarwinds.node.packet_loss_percent", float64(value), float64_null())),
    cpu_load_pct:avg(if(metric = "solarwinds.node.cpu_load_percent", float64(value), float64_null())),
    memory_used_pct:avg(if(metric = "solarwinds.node.memory_used_percent", float64(value), float64_null())),
    uptime_seconds:last_not_null(if(metric = "solarwinds.node.uptime_seconds", float64(value), float64_null())),
    node_caption:last_not_null(node_caption),
    node_ip:last_not_null(node_ip),
    node_facility:last_not_null(node_facility),
    node_vendor:last_not_null(node_vendor),
    node_platform:last_not_null(node_platform),
    node_tier:last_not_null(node_tier),
    site_code:last_not_null(site_code),
    group_by(node_id)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_table
pick_col bucket_start_utc, bucket_end_utc, node_id, node_caption, node_ip, site_code, node_facility, node_vendor, node_platform, node_tier, node_up, node_status, unmanaged, response_time_ms, packet_loss_pct, cpu_load_pct, memory_used_pct, uptime_seconds
"""

# Customize interface-caption uplink tag markers (e.g., ((W)), ((L)), ((M)), ((WLC)), ((TA))) to match your network naming convention.
OPAL_SW_IFACE_SITE_5M = """
filter string(resource_attributes['service.name']) = "solarwinds-swis-poller"
    and starts_with(metric, "solarwinds.interface.")
make_col node_id:int64(attributes['node.id']),
    iface_id:int64(attributes['interface.id']),
    iface_caption:string(attributes['interface.caption']),
    fac_tok:upper(split_part(string(attributes['node.facility']), " ", 1)),
    cap_tok:upper(split_part(string(attributes['node.caption']), "-", 1))
make_col fac_clean:if(strlen(fac_tok) = 9 and ends_with(fac_tok, "NT"), substring(fac_tok, 0, 7), fac_tok),
    cap_clean:if(strlen(cap_tok) = 9 and ends_with(cap_tok, "NT"), substring(cap_tok, 0, 7), cap_tok)
make_col site_code:if(strlen(fac_clean) = 7 and match_regex(fac_clean, /^[A-Z]{2}[A-Z0-9]{5}$/), fac_clean, if(strlen(cap_clean) = 7 and match_regex(cap_clean, /^[A-Z]{2}[A-Z0-9]{5}$/), cap_clean, string_null()))
filter not is_null(iface_id) and not is_null(site_code)
timechart 5m,
    iface_status:last_not_null(if(metric = "solarwinds.interface.status", float64(value), float64_null())),
    in_util_pct:max(if(metric = "solarwinds.interface.in_util_percent", float64(value), float64_null())),
    out_util_pct:max(if(metric = "solarwinds.interface.out_util_percent", float64(value), float64_null())),
    in_errors_hr:max(if(metric = "solarwinds.interface.in_errors_hour", float64(value), float64_null())),
    out_errors_hr:max(if(metric = "solarwinds.interface.out_errors_hour", float64(value), float64_null())),
    in_discards_hr:max(if(metric = "solarwinds.interface.in_discards_hour", float64(value), float64_null())),
    out_discards_hr:max(if(metric = "solarwinds.interface.out_discards_hour", float64(value), float64_null())),
    site_code:last_not_null(site_code),
    iface_caption:last_not_null(iface_caption),
    group_by(iface_id)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time(),
    is_wan_or_uplink:contains(iface_caption, "((W))") or contains(iface_caption, "((L))") or contains(iface_caption, "((M))") or contains(iface_caption, "((WLC))") or contains(iface_caption, "((TA))")
make_table
statsby
    n_interfaces:count(),
    n_up:sum(if(iface_status = 1.0, 1, 0)),
    n_down:sum(if(iface_status = 2.0, 1, 0)),
    n_uplink_down:sum(if(iface_status = 2.0 and is_wan_or_uplink, 1, 0)),
    n_high_util_80:sum(if(coalesce(in_util_pct, 0.0) >= 80.0 or coalesce(out_util_pct, 0.0) >= 80.0, 1, 0)),
    n_high_util_90:sum(if(coalesce(in_util_pct, 0.0) >= 90.0 or coalesce(out_util_pct, 0.0) >= 90.0, 1, 0)),
    n_with_errors:sum(if(coalesce(in_errors_hr, 0.0) >= 10.0 or coalesce(out_errors_hr, 0.0) >= 10.0, 1, 0)),
    max_util_pct:max(if(coalesce(in_util_pct, 0.0) >= coalesce(out_util_pct, 0.0), in_util_pct, out_util_pct)),
    total_errors_hr:sum(coalesce(in_errors_hr, 0.0) + coalesce(out_errors_hr, 0.0)),
    total_discards_hr:sum(coalesce(in_discards_hr, 0.0) + coalesce(out_discards_hr, 0.0)),
    group_by(bucket_start_utc, bucket_end_utc, site_code)
"""

OPAL_SW_EVENTS_5M = """
filter string(resource_attributes['service.name']) = "solarwinds-swis-poller"
make_col sw_dataset:string(attributes['solarwinds.dataset'])
filter sw_dataset = "alert_active" or sw_dataset = "node_state_change" or sw_dataset = "routing_neighbor" or sw_dataset = "interface_issue"
make_col event_time_utc:timestamp,
    severity_text:string(fields['severity_text']),
    node_id:int64(attributes['node.id']),
    node_caption:string(attributes['node.caption']),
    node_ip:string(attributes['node.ip']),
    node_facility:string(attributes['node.facility']),
    node_vendor:string(attributes['node.vendor']),
    node_tier:string(attributes['node.tier_level']),
    fac_tok:upper(split_part(string(attributes['node.facility']), " ", 1)),
    cap_tok:upper(split_part(string(attributes['node.caption']), "-", 1)),
    alert_name:string(attributes['alert.name']),
    alert_object_type:string(attributes['alert.entity_type']),
    alert_state:coalesce(string(attributes['node.status_desc']), string(attributes['interface.status_desc']), string(attributes['alert.severity'])),
    neighbor_ip:string(attributes['neighbor.ip']),
    protocol_name:string(attributes['neighbor.protocol']),
    routing_status:string(attributes['neighbor.protocol_status_desc']),
    alert_id:coalesce(string(attributes['alert.active_id']), string(attributes['alert.object_id']), string(attributes['alert.id'])),
    neighbor_id:coalesce(string(attributes['neighbor.id']), string(attributes['neighbor.neighbor_id'])),
    interface_name:coalesce(string(attributes['interface.name']), string(attributes['interface.caption'])),
    raw_summary:coalesce(string(attributes['alert.entity_caption']), string(attributes['node.status_desc']), string(attributes['interface.status_desc']), string(attributes['neighbor.protocol_status_desc']))
make_col fac_clean:if(strlen(fac_tok) = 9 and ends_with(fac_tok, "NT"), substring(fac_tok, 0, 7), fac_tok),
    cap_clean:if(strlen(cap_tok) = 9 and ends_with(cap_tok, "NT"), substring(cap_tok, 0, 7), cap_tok)
make_col site_code:if(strlen(fac_clean) = 7 and match_regex(fac_clean, /^[A-Z]{2}[A-Z0-9]{5}$/), fac_clean, if(strlen(cap_clean) = 7 and match_regex(cap_clean, /^[A-Z]{2}[A-Z0-9]{5}$/), cap_clean, string_null()))
make_table
pick_col event_time_utc, sw_dataset, severity_text, site_code, node_id, node_caption, node_ip, node_facility, node_vendor, node_tier, alert_id, neighbor_id, alert_name, alert_object_type, alert_state, neighbor_ip, protocol_name, routing_status, interface_name, raw_summary
"""

OPAL_SYSLOG_SITE_5M = """
make_col host_raw:upper(split_part(string(hostname), ".", 1)),
    msg_upper:upper(coalesce(string(message), string(body), ""))
make_col host_prefix:split_part(host_raw, "-", 1)
make_col site_code:if(strlen(host_prefix) = 9 and ends_with(host_prefix, "NT"), substring(host_prefix, 0, 7), if(strlen(host_prefix) = 8 and ends_with(host_prefix, "NT"), substring(host_prefix, 0, 6), host_prefix))
filter strlen(site_code) = 7 and match_regex(site_code, /^[A-Z]{2}[A-Z0-9]{5}$/)
timechart 5m,
    total_events:count(),
    link_updown_events:sum(if(contains(msg_upper, "LINK-3-UPDOWN") or contains(msg_upper, "LINEPROTO-5-UPDOWN") or contains(msg_upper, "LINK_UPDOWN"), 1, 0)),
    bgp_ospf_events:sum(if(contains(msg_upper, "%BGP-") or contains(msg_upper, "%OSPF-") or contains(msg_upper, "ADJCHANGE"), 1, 0)),
    env_power_events:sum(if(contains(msg_upper, "%PLATFORM_ENV") or contains(msg_upper, "%ENV-") or contains(msg_upper, "%ENVMON-") or contains(msg_upper, "POWER") or contains(msg_upper, "FAN_FAIL") or match_regex(msg_upper, /(^|[^A-Z0-9])(TEMP(ERATURE)?|OVERTEMP|THERMAL)([^A-Z0-9]|$)/), 1, 0)),
    wlc_events:sum(if(contains(msg_upper, "APF") or contains(msg_upper, "CAPWAP") or contains(msg_upper, "DOT11") or contains(msg_upper, "LWAPP"), 1, 0)),
    firewall_deny_events:sum(if(contains(msg_upper, "DENY") or contains(msg_upper, "THREAT") or contains(msg_upper, "DROP"), 1, 0)),
    distinct_hosts:count_distinct_exact(string(hostname)),
    group_by(site_code)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_table
pick_col bucket_start_utc, bucket_end_utc, site_code, total_events, link_updown_events, bgp_ospf_events, env_power_events, wlc_events, firewall_deny_events, distinct_hosts
"""

def _clean_site_code(*candidates):
    for raw in candidates:
        if raw is None:
            continue
        s = str(raw).strip().upper()
        if not s or s in BAD_SITE_TOKENS or IPV4_RE.match(s) or s.startswith("."):
            continue
        tok = re.split(r"[\s\-._/]+", s)[0]
        if not tok or tok in BAD_SITE_TOKENS or IPV4_RE.match(tok):
            continue
        if len(tok) == 9 and tok.endswith("NT"):
            tok = tok[:7]
        elif len(tok) == 8 and tok.endswith("NT"):
            tok = tok[:6]
        if SITE_CODE_RE.match(tok):
            return tok
    return None

PII_BEARER_JWT_PAT_RE = re.compile(
    r"(?:\bBearer\s+(?:\d+\s+)?[A-Za-z0-9._~+/=-]{16,}|\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b|\b(?:github_pat|ghp|gho|ghu|ghs|ghr|pat|sfpat)_[A-Za-z0-9_]{16,}\b)",
    re.IGNORECASE,
)
PII_MRN_RE = re.compile(r"\b(?:MRN|Medical\s+Record\s+Number)\s*[:=#]?\s*[A-Z0-9-]{6,14}\b", re.IGNORECASE)
PII_EMAIL_UPN_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
PII_SSN_RE = re.compile(
    r"(?<!\d)(?:\d{3}-\d{2}-\d{4}|\b(?:SSN|Social\s+Security(?:\s+(?:Number|Num|No|#))?)\s*[:=#-]?\s*\d{3}[-.\s]?\d{2}[-.\s]?\d{4})(?!\d)",
    re.IGNORECASE,
)
PII_MAC_RE = re.compile(r"\b(?:[0-9A-Fa-f]{2}[:-]){5}[0-9A-Fa-f]{2}\b|\b(?:[0-9A-Fa-f]{4}\.){2}[0-9A-Fa-f]{4}\b")
PII_PHONE_RE = re.compile(
    r"(?<!\d)(?:\+1\d{10}|(?:\+?1[-.\s]?)?(?:\(\d{3}\)[-.\s]?\d{3}[-.\s]?\d{4}|\d{3}[-.\s]\d{3}[-.\s]?\d{4})|\b(?:(?:phone|tel|mobile|cell|lcon|contact|call)(?:\s+(?:phone|number|num|no))?\s*[:=#-]?\s*)(?:\+?1)?\d{10})(?!\d)",
    re.IGNORECASE,
)

def _sanitize_sw_text(val, limit=256):
    if val is None:
        return None
    s = str(val).strip()
    if not s:
        return None
    s = PII_BEARER_JWT_PAT_RE.sub("[REDACTED_TOKEN]", s)
    s = PII_MRN_RE.sub("[REDACTED_MRN]", s)
    s = PII_EMAIL_UPN_RE.sub("[REDACTED_EMAIL]", s)
    s = PII_SSN_RE.sub("[REDACTED_SSN]", s)
    s = PII_MAC_RE.sub("[REDACTED_MAC]", s)
    s = PII_PHONE_RE.sub("[REDACTED_PHONE]", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s[:limit] if s else None

def _build_sw_event_row(r: dict, now_str: str):
    ev_dt = _parse_dt(r.get("event_time_utc"))
    sw_ds = r.get("sw_dataset")
    if ev_dt is None or not sw_ds:
        return None
    nid = _int(r.get("node_id"))
    sc = _clean_site_code(r.get("site_code"), r.get("node_facility"), r.get("node_caption"))
    node_caption = _sanitize_sw_text(r.get("node_caption"), 512)
    node_ip = _sanitize_sw_text(r.get("node_ip"), 64)
    alert_name = _sanitize_sw_text(r.get("alert_name"), 512)
    alert_object_type = _sanitize_sw_text(r.get("alert_object_type"), 128)
    alert_state = _sanitize_sw_text(r.get("alert_state"), 128)
    neighbor_ip = _sanitize_sw_text(r.get("neighbor_ip"), 64)
    protocol_name = _sanitize_sw_text(r.get("protocol_name"), 64)
    routing_status = _sanitize_sw_text(r.get("routing_status"), 128)
    alert_id = _sanitize_sw_text(r.get("alert_id"), 128)
    neighbor_id = _sanitize_sw_text(r.get("neighbor_id"), 128)
    interface_name = _sanitize_sw_text(r.get("interface_name"), 256)
    event_summary = _sanitize_sw_text(r.get("raw_summary") or r.get("event_summary"), 256)
    dev_key = str(nid) if nid is not None else (node_ip or node_caption or sc or "").strip().upper()
    ds_low = str(sw_ds).strip().lower()
    if ds_low == "alert_active":
        raw_obj_key = "|".join([
            "ALERT",
            dev_key,
            (alert_object_type or "").strip().upper(),
            (alert_name or "").strip().upper(),
            (interface_name or "").strip().upper(),
            (event_summary or "").strip().upper(),
        ])
    elif ds_low == "routing_neighbor":
        raw_obj_key = "|".join([
            "NBR",
            dev_key,
            (protocol_name or "").strip().upper(),
            (neighbor_ip or "").strip().upper(),
            (interface_name or "").strip().upper(),
        ])
    else:
        raw_obj_key = "|".join([ds_low.upper(), dev_key, (interface_name or "").strip().upper()])
    source_object_key = hashlib.sha256(raw_obj_key.encode("utf-8")).hexdigest()
    ev_parts = [
        _fmt_dt(ev_dt),
        str(sw_ds)[:64],
        str(nid if nid is not None else ""),
        alert_id or "",
        neighbor_id or "",
        alert_name or "",
        alert_object_type or "",
        alert_state or "",
        neighbor_ip or "",
        protocol_name or "",
        routing_status or "",
        interface_name or "",
        event_summary or "",
    ]
    if nid is None:
        ev_parts.extend([sc or "", node_caption or "", node_ip or ""])
    ev_key = "|".join(ev_parts)
    return {
        "EVENT_HASH": hashlib.sha256(ev_key.encode("utf-8")).hexdigest(),
        "EVENT_TIME_UTC": _fmt_dt(ev_dt),
        "SW_DATASET": str(sw_ds)[:64],
        "SEVERITY_TEXT": _sanitize_sw_text(r.get("severity_text"), 32),
        "SITE_CODE": sc,
        "NODE_ID": nid,
        "NODE_CAPTION": node_caption,
        "NODE_IP": node_ip,
        "NODE_FACILITY": _sanitize_sw_text(r.get("node_facility"), 512),
        "NODE_VENDOR": _sanitize_sw_text(r.get("node_vendor"), 256),
        "NODE_TIER": _sanitize_sw_text(r.get("node_tier"), 64),
        "ALERT_NAME": alert_name,
        "ALERT_OBJECT_TYPE": alert_object_type,
        "ALERT_STATE": alert_state,
        "NEIGHBOR_IP": neighbor_ip,
        "PROTOCOL_NAME": protocol_name,
        "ROUTING_STATUS": routing_status,
        "INTERFACE_NAME": interface_name,
        "EVENT_SUMMARY": event_summary,
        "SOURCE_OBJECT_KEY": source_object_key,
        "INGESTED_AT_UTC": now_str,
    }

def _to_bool(val):
    if val is None or val == "":
        return None
    if isinstance(val, bool):
        return val
    try:
        return float(val) != 0.0
    except Exception:
        return str(val).strip().lower() in ("true", "1", "yes")

def _bucket_end_5m(dt: datetime) -> datetime:
    epoch_s = int(dt.timestamp())
    return datetime.fromtimestamp(((epoch_s // 300) + 1) * 300, tz=timezone.utc)

def _flt(v):
    if v is None or v == "":
        return None
    try:
        return float(v)
    except Exception:
        return None

def _int(v):
    if v is None or v == "":
        return None
    try:
        return int(float(v))
    except Exception:
        return None

def _stage_load(session, tmp_tbl: str, ddl_cols: str, df: pd.DataFrame):
    tag = uuid.uuid4().hex[:12]
    local_path = f"/tmp/{tmp_tbl}_{tag}.parquet"
    stage_prefix = f"@QOE_VNEXT_INGEST_STAGE/{tmp_tbl}_{tag}"
    df.to_parquet(local_path, index=False)
    try:
        session.sql(f"CREATE OR REPLACE TRANSIENT TABLE {tmp_tbl} ({ddl_cols})").collect()
        session.file.put(local_path, stage_prefix, auto_compress=False, overwrite=True)
        session.sql(f"""
            COPY INTO {tmp_tbl}
            FROM {stage_prefix}
            FILE_FORMAT = (TYPE = PARQUET)
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        """).collect()
    finally:
        try:
            session.sql(f"REMOVE {stage_prefix}").collect()
        except Exception:
            pass
        if os.path.exists(local_path):
            os.remove(local_path)

def _fetch_observe(auth: str, dataset_id: str, opal: str, start_dt: datetime, end_dt: datetime, row_count: int = 100000):
    t0 = time.perf_counter()
    body = {
        "query": {
            "outputStage": "main",
            "stages": [{
                "stageID": "main",
                "input": [{"inputName": "src", "datasetId": str(dataset_id)}],
                "pipeline": opal,
            }],
        },
        "rowCount": str(row_count),
    }
    resp = requests.post(
        EXPORT_URL,
        params={
            "startTime": start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "endTime": end_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
        headers={
            "Authorization": auth,
            "Content-Type": "application/json",
            "Accept": "application/x-ndjson",
        },
        json=body,
        timeout=(10, 90),
    )
    if resp.status_code != 200:
        raise RuntimeError(f"Observe ds={dataset_id} HTTP {resp.status_code}")
    records = [json.loads(line) for line in resp.text.splitlines() if line.strip()]
    return records, round(time.perf_counter() - t0, 3)

def _align_mid_5m(start_dt: datetime, end_dt: datetime):
    mid_epoch = int((start_dt.timestamp() + end_dt.timestamp()) // 2)
    aligned_epoch = (mid_epoch // 300) * 300
    mid_dt = datetime.fromtimestamp(aligned_epoch, tz=timezone.utc)
    if mid_dt <= start_dt:
        aligned_epoch += 300
        mid_dt = datetime.fromtimestamp(aligned_epoch, tz=timezone.utc)
    if mid_dt <= start_dt or mid_dt >= end_dt:
        return None
    return mid_dt

def _filter_owned_buckets(records: list, own_start: datetime, own_end: datetime, bucket_col: str | None):
    if not bucket_col:
        return records
    kept = []
    for r in records:
        be_dt = _parse_dt(r.get(bucket_col))
        if be_dt is not None and own_start < be_dt <= own_end:
            kept.append(r)
    return kept

def _fetch_observe_checked(
    auth: str,
    dataset_id: str,
    opal: str,
    start_dt: datetime,
    end_dt: datetime,
    row_count: int = 100000,
    min_window_s: int = 300,
    lookback_minutes: int = 0,
    bucket_col: str | None = None,
):
    query_start = start_dt - timedelta(minutes=lookback_minutes) if lookback_minutes > 0 else start_dt
    records, elapsed = _fetch_observe(auth, dataset_id, opal, query_start, end_dt, row_count)
    truncated = len(records) >= row_count
    if not truncated:
        return _filter_owned_buckets(records, start_dt, end_dt, bucket_col), elapsed, False
    span_s = (end_dt - start_dt).total_seconds()
    if span_s <= min_window_s:
        return _filter_owned_buckets(records, start_dt, end_dt, bucket_col), elapsed, True
    mid_dt = _align_mid_5m(start_dt, end_dt)
    if mid_dt is None:
        return _filter_owned_buckets(records, start_dt, end_dt, bucket_col), elapsed, True
    left_recs, left_s, left_trunc = _fetch_observe_checked(
        auth, dataset_id, opal, start_dt, mid_dt, row_count, min_window_s, lookback_minutes, bucket_col
    )
    right_recs, right_s, right_trunc = _fetch_observe_checked(
        auth, dataset_id, opal, mid_dt, end_dt, row_count, min_window_s, lookback_minutes, bucket_col
    )
    return left_recs + right_recs, round(elapsed + left_s + right_s, 3), (left_trunc or right_trunc)

OPAL_AI_SRE_EVENTS = """
filter string(caller) = "aisre"
make_col cid:string(chat_id),
    op_s:string(operation),
    mod_s:string(model_id),
    is_auto_svc:if(string(user_id) = "74804", 1, 0),
    tokens_total:int64(tokens.total),
    credits_total:float64(credits.total)
filter not is_null(cid) and strlen(cid) > 0
timechart 5m,
    event_time_utc:min(timestamp),
    model_id:any_not_null(mod_s),
    operation:any_not_null(op_s),
    auto_svc:max(is_auto_svc),
    total_tokens:sum(tokens_total),
    total_credits:sum(credits_total),
    group_by(cid)
make_col bucket_start_utc:row_start_time()
make_table
pick_col cid, bucket_start_utc, event_time_utc, model_id, operation, auto_svc, total_tokens, total_credits
"""

STRICT_SRE_SITE_CODE_RE = re.compile(r"^[A-Z]{2}[A-Z0-9]{5}$")
AI_SRE_TRIAGE_MONITORS = frozenset({
    "Platform/SD-WAN Link Flapping",
    "Platform/SD-WAN Site Link Quality Trend",
})

OPAL_MONITOR_ALARMS_SRE = """
make_table
filter (string(MonitorName) = "Platform/SD-WAN Link Flapping" or string(MonitorName) = "Platform/SD-WAN Site Link Quality Trend")
    and string(Severity) = "Warning"
make_col alarm_id:string(AlarmId),
    monitor_id:string(MonitorId),
    monitor_name:string(MonitorName),
    severity:string(Severity),
    event_time_utc:Start,
    captured_values_json:string(CapturedValues)
pick_col alarm_id, monitor_id, monitor_name, severity, event_time_utc, captured_values_json
"""

def _norm_captured_link_key(val):
    raw = str(val or "").strip()
    if not raw:
        return None
    norm = re.sub(r"\s+", " ", re.sub(r"\s*\|\s*", "|", raw)).upper()
    if not norm or len(norm) > 512:
        return None
    return norm


def _read_captured_col_name(node):
    if not isinstance(node, dict):
        return ""
    _col_obj = node.get("column")
    _col_path = _col_obj.get("columnPath") if isinstance(_col_obj, dict) else None
    if isinstance(_col_path, dict):
        return str(_col_path.get("name") or "").strip().lower()
    if isinstance(_col_obj, str):
        return _col_obj.strip().lower()
    return ""


def _extract_alarm_captured_edge_ids(captured_values_json):
    if not captured_values_json:
        return set(), False
    try:
        parsed = json.loads(captured_values_json) if isinstance(captured_values_json, str) else captured_values_json
    except Exception:
        return set(), False
    id_vals = set()
    overlong = False
    edge_id_keys = frozenset({
        "edge_id", "edgeid", "logical_id", "logicalid", "velo_edge_id", "veloedgeid",
        "device_id", "deviceid", "source_uuid",
    })

    def _rec(sv):
        nonlocal overlong
        if len(sv) > 512:
            overlong = True
        else:
            id_vals.add(sv)

    def _visit(node):
        if isinstance(node, dict):
            col_name = _read_captured_col_name(node)
            if col_name and "value" in node:
                sv = str(node.get("value") or "").strip()
                if sv and col_name in edge_id_keys:
                    _rec(sv)
                return
            for k, v in node.items():
                kl = str(k).strip().lower()
                if isinstance(v, (dict, list)):
                    _visit(v)
                elif v is not None:
                    sv = str(v).strip()
                    if sv and kl in edge_id_keys:
                        _rec(sv)
        elif isinstance(node, list):
            for item in node:
                _visit(item)

    _visit(parsed)
    return id_vals, overlong


def _extract_alarm_captured_targets(captured_values_json):
    if not captured_values_json:
        return None, None, False
    try:
        parsed = json.loads(captured_values_json) if isinstance(captured_values_json, str) else captured_values_json
    except Exception:
        return None, None, False
    edge_vals = set()
    link_vals = set()
    edge_overlong = False
    link_overlong = False
    edge_keys = frozenset({
        "edge_name", "edgename", "device_name", "devicename", "device", "router",
    })
    link_keys = frozenset({
        "link_name", "linkname", "link_id", "linkid", "link_key", "linkkey",
        "interface_name", "interfacename", "interface", "wan_link", "wanlink", "circuit_id", "circuitid",
    })

    def _record_edge(sv):
        nonlocal edge_overlong
        if len(sv) > 512:
            edge_overlong = True
        else:
            edge_vals.add(sv)

    def _record_link(sv):
        nonlocal link_overlong
        nk = _norm_captured_link_key(sv)
        if nk is None:
            link_overlong = True
        else:
            link_vals.add(nk)

    def _visit(node):
        if isinstance(node, dict):
            col_name = _read_captured_col_name(node)
            if col_name and "value" in node:
                sv = str(node.get("value") or "").strip()
                if sv:
                    if col_name in edge_keys:
                        _record_edge(sv)
                    elif col_name in link_keys:
                        _record_link(sv)
                return
            for k, v in node.items():
                kl = str(k).strip().lower()
                if isinstance(v, (dict, list)):
                    _visit(v)
                elif v is not None:
                    sv = str(v).strip()
                    if not sv:
                        continue
                    if kl in edge_keys:
                        _record_edge(sv)
                    elif kl in link_keys:
                        _record_link(sv)
        elif isinstance(node, list):
            for item in node:
                _visit(item)

    _visit(parsed)
    if edge_overlong or link_overlong or len(edge_vals) > 1 or len(link_vals) > 1:
        return None, None, True
    cap_edge = next(iter(edge_vals)) if len(edge_vals) == 1 else None
    cap_link = next(iter(link_vals)) if len(link_vals) == 1 else None
    return cap_edge, cap_link, False


def _extract_alarm_identifiers(captured_values_json, valid_site_codes=None):
    if not captured_values_json:
        return None, None
    try:
        parsed = json.loads(captured_values_json) if isinstance(captured_values_json, str) else captured_values_json
    except Exception:
        parsed = None
    explicit_site_candidates = []
    fallback_site_candidates = []
    edge_id = None
    if isinstance(parsed, dict):
        for k, v in parsed.items():
            kl = str(k).lower()
            sv = str(v).strip() if v is not None else ""
            if not sv:
                continue
            if any(tok in kl for tok in ("site_code", "sitecode")):
                explicit_site_candidates.append(sv)
            elif any(tok in kl for tok in ("site", "facility")):
                fallback_site_candidates.append(sv)
            if edge_id is None and any(tok in kl for tok in ("edge_id", "edgeid", "logical_id", "logicalid", "source_uuid")):
                edge_id = sv[:128]
        for v in parsed.values():
            if v is not None:
                fallback_site_candidates.append(str(v).strip())
    elif isinstance(parsed, list):
        for item in parsed:
            if isinstance(item, dict):
                col_name = _read_captured_col_name(item)
                if col_name and "value" in item:
                    sv = str(item.get("value") or "").strip()
                    if sv:
                        if any(tok in col_name for tok in ("site_code", "sitecode")):
                            explicit_site_candidates.append(sv)
                        elif any(tok in col_name for tok in ("site", "facility")):
                            fallback_site_candidates.append(sv)
                        elif edge_id is None and any(
                            tok in col_name for tok in ("edge_id", "edgeid", "logical_id", "logicalid", "source_uuid")
                        ):
                            edge_id = sv[:128]
                        else:
                            fallback_site_candidates.append(sv)
                    continue
                s_c, e_c = _extract_alarm_identifiers(item, valid_site_codes=valid_site_codes)
                if s_c:
                    explicit_site_candidates.append(s_c)
                if edge_id is None and e_c:
                    edge_id = e_c
            elif item is not None:
                fallback_site_candidates.append(str(item).strip())
    else:
        fallback_site_candidates.append(str(captured_values_json))
    site_candidates = explicit_site_candidates + fallback_site_candidates
    if any(str(c or "").strip().upper() == "FLEET" for c in site_candidates):
        return "FLEET", edge_id
    valid_set = {str(s).strip().upper() for s in (valid_site_codes or ())} if valid_site_codes else None
    first_match = None
    for cand in site_candidates:
        cleaned = _clean_site_code(cand)
        if not (cleaned and STRICT_SRE_SITE_CODE_RE.match(cleaned)):
            continue
        if valid_set is not None and cleaned in valid_set:
            return cleaned, edge_id
        if first_match is None:
            first_match = cleaned
    return first_match, edge_id

def _classify_sre_actor_kind(operation, user_val=None):
    op_l = str(operation or "").strip().lower()
    usr_l = str(user_val or "").strip().lower()
    if any(tok in op_l for tok in ("triage", "auto", "alert")) or any(
        tok in usr_l for tok in ("service", "triage", "bot", "system")
    ):
        return "AUTO_TRIAGE"
    return "INTERACTIVE_SRE"

def _build_ai_sre_event_rows(
    sre_recs,
    alarm_recs,
    site_entity_map,
    now_str,
    customer_id=CUSTOMER_ID,
    edge_inventory_by_id=None,
    edge_inventory_by_site=None,
):
    edge_by_id = edge_inventory_by_id or {}
    edge_by_site = edge_inventory_by_site or {}
    parsed_alarms = []
    seen_alarms = set()
    for a in alarm_recs or []:
        raw_aid = str(a.get("alarm_id") or a.get("AlarmId") or "").strip()
        if not raw_aid or len(raw_aid) > 512:
            continue
        alarm_id = raw_aid
        monitor_name = str(a.get("monitor_name") or a.get("MonitorName") or "").strip()[:512]
        severity = str(a.get("severity") or a.get("Severity") or "").strip()[:64]
        adt = _parse_dt(a.get("event_time_utc") or a.get("timestamp"))
        if adt is None or monitor_name not in AI_SRE_TRIAGE_MONITORS:
            continue
        if severity.lower() != "warning":
            continue
        if raw_aid in seen_alarms:
            continue
        seen_alarms.add(raw_aid)
        parsed_alarms.append((alarm_id, monitor_name, severity, adt, a))

    chats_by_id = {}
    for r in sre_recs or []:
        chat_id = str(r.get("cid") or r.get("chat_id") or "").strip()[:120]
        evt_dt = _parse_dt(r.get("event_time_utc") or r.get("timestamp"))
        if not chat_id or evt_dt is None:
            continue
        auto_svc_flag = (_int(r.get("auto_svc")) or 0) == 1
        op_val = str(r.get("operation") or "").strip()[:128] or None
        actor_raw = str(r.get("actor_kind") or "").strip().upper()
        model_val = str(r.get("model_id") or "").strip()[:128] or None
        tok_val = _int(r.get("total_tokens"))
        cred_val = _flt(r.get("total_credits"))
        existing = chats_by_id.get(chat_id)
        if existing is None:
            chats_by_id[chat_id] = {
                "chat_id": chat_id,
                "dt": evt_dt,
                "auto_svc": auto_svc_flag,
                "operation": op_val,
                "actor_raw": actor_raw,
                "model_id": model_val,
                "total_tokens": tok_val,
                "total_credits": cred_val,
            }
        else:
            if evt_dt < existing["dt"]:
                existing["dt"] = evt_dt
            existing["auto_svc"] = existing["auto_svc"] or auto_svc_flag
            if not existing["operation"] and op_val:
                existing["operation"] = op_val
            if actor_raw == "AUTO_TRIAGE" or (not existing["actor_raw"] and actor_raw):
                existing["actor_raw"] = actor_raw
            if not existing["model_id"] and model_val:
                existing["model_id"] = model_val
            if tok_val is not None:
                existing["total_tokens"] = (existing["total_tokens"] or 0) + tok_val
            if cred_val is not None:
                existing["total_credits"] = (existing["total_credits"] or 0.0) + cred_val
    parsed_chats = list(chats_by_id.values())

    rows = []
    seen = set()
    for alarm_id, monitor_name, severity, adt, a in parsed_alarms:
        ev_key = f"alarm:{alarm_id}"
        if ev_key in seen:
            continue
        seen.add(ev_key)
        cap_json = a.get("captured_values_json") or a.get("CapturedValues")
        raw_site_code, raw_edge_id = _extract_alarm_identifiers(
            cap_json,
            valid_site_codes=set(site_entity_map.keys()),
        )
        cap_edge_raw, cap_link_key, target_invalid = _extract_alarm_captured_targets(cap_json)
        cap_edge_ids, cap_ids_overlong = _extract_alarm_captured_edge_ids(cap_json)
        if cap_ids_overlong:
            target_invalid = True
        _ev_ts_cmp = _fmt_dt(adt)

        def _edge_in_window(_ei, _ts_s):
            if not isinstance(_ei, dict):
                return False
            if _ei.get("is_active") is False:
                return False
            _vf = _ei.get("valid_from_utc")
            _vt = _ei.get("valid_to_utc")
            if _vf and _ts_s and str(_vf) > str(_ts_s):
                return False
            if _vt and _ts_s and str(_vt) < str(_ts_s):
                return False
            return True

        resolved_cap_edge_info = None
        if not target_invalid and cap_edge_ids:
            resolved_inv_ids = set()
            _cand_edge_info = None
            for _cid in cap_edge_ids:
                _ci = edge_by_id.get(_cid)
                if not _ci or not _edge_in_window(_ci, _ev_ts_cmp):
                    target_invalid = True
                    _cand_edge_info = None
                    break
                _cand_edge_info = _ci
                _canon_id = str(_ci.get("logical_id") or _ci.get("edge_id") or _cid).strip().upper()
                resolved_inv_ids.add(_canon_id)
            if len(resolved_inv_ids) != 1 or target_invalid:
                target_invalid = True
                resolved_cap_edge_info = None
            else:
                resolved_cap_edge_info = _cand_edge_info
        raw_alarm_id_full = str(a.get("alarm_id") or a.get("AlarmId") or "").strip()
        aid_edge = None
        aid_link = None
        if "::" in raw_alarm_id_full:
            _ae, _al = [p.strip() for p in raw_alarm_id_full.split("::", 1)]
            if _ae and _al:
                if len(_ae) > 512 or len(_al) > 512:
                    target_invalid = True
                else:
                    aid_edge = _ae
                    aid_link = _norm_captured_link_key(_al)
                    if aid_link is None:
                        target_invalid = True
        elif raw_alarm_id_full:
            _kv_links = [
                _m.group(1).strip()
                for _m in re.finditer(r"(?i)(?:^|[;,\s])(?:link_id|link_key|link|circuit)\s*=\s*([^;,\r\n]+)", raw_alarm_id_full)
                if _m.group(1).strip()
            ]
            if len(_kv_links) > 1:
                target_invalid = True
            elif len(_kv_links) == 1:
                aid_link = _norm_captured_link_key(_kv_links[0])
                if aid_link is None:
                    target_invalid = True
        _legacy_edge_info = None
        if not target_invalid and resolved_cap_edge_info is None and raw_edge_id:
            _leg_ci = edge_by_id.get(raw_edge_id)
            if _leg_ci and _edge_in_window(_leg_ci, _ev_ts_cmp):
                _legacy_edge_info = _leg_ci
            elif _leg_ci is not None:
                target_invalid = True
        edge_info = None if target_invalid else (resolved_cap_edge_info or _legacy_edge_info)
        _auth_raw_id = None if resolved_cap_edge_info is not None else (raw_edge_id if _legacy_edge_info else None)
        site_code = None
        edge_name = None
        captured_edge_id = None
        captured_edge_name = None
        if raw_site_code == "FLEET":
            site_code = "FLEET"
            edge_name = "FLEET"
            entity_id = None
            cap_link_key = None
        else:
            if edge_info:
                cand_sc = str(edge_info.get("site_code") or "").strip().upper()
                if STRICT_SRE_SITE_CODE_RE.match(cand_sc) and cand_sc in site_entity_map:
                    site_code = cand_sc
                edge_name = str(edge_info.get("edge_name") or "").strip()[:512] or None
                _resolved_eid = str(
                    edge_info.get("logical_id")
                    or edge_info.get("edge_id")
                    or (next(iter(cap_edge_ids)) if len(cap_edge_ids) == 1 else "")
                    or _auth_raw_id
                    or ""
                ).strip()
                _known_edge_aliases = {
                    str(x).strip().upper()
                    for x in (
                        edge_name,
                        _auth_raw_id,
                        edge_info.get("edge_id"),
                        edge_info.get("logical_id"),
                        *(cap_edge_ids if resolved_cap_edge_info is not None else ()),
                    )
                    if x and str(x).strip()
                }
                if cap_edge_raw and _known_edge_aliases and cap_edge_raw.strip().upper() not in _known_edge_aliases:
                    target_invalid = True
                if aid_edge and _known_edge_aliases and aid_edge.strip().upper() not in _known_edge_aliases:
                    target_invalid = True
                if not target_invalid:
                    captured_edge_id = _resolved_eid[:256] if (_resolved_eid and len(_resolved_eid) <= 256) else None
                    _cand_cap_e = (edge_name or cap_edge_raw or aid_edge or _resolved_eid or "").strip()
                    captured_edge_name = _cand_cap_e if (_cand_cap_e and len(_cand_cap_e) <= 512) else None
            elif not target_invalid:
                if cap_edge_raw and aid_edge and cap_edge_raw.strip().upper() != aid_edge.strip().upper():
                    target_invalid = True
                else:
                    _cand_cap_e = (cap_edge_raw or aid_edge or "").strip()
                    captured_edge_name = _cand_cap_e if (_cand_cap_e and len(_cand_cap_e) <= 512) else None
            if not target_invalid:
                if cap_link_key and aid_link and cap_link_key != aid_link:
                    target_invalid = True
                elif not cap_link_key and aid_link:
                    cap_link_key = aid_link
            if not site_code and raw_site_code and STRICT_SRE_SITE_CODE_RE.match(raw_site_code) and raw_site_code in site_entity_map:
                site_code = raw_site_code
                if not edge_name:
                    edge_name = str(edge_by_site.get(site_code) or "").strip()[:512] or None
            if not target_invalid and not captured_edge_id and captured_edge_name and site_code:
                _site_matches_valid = []
                _cand_u = captured_edge_name.strip().upper()
                for _ek, _ei in edge_by_id.items():
                    if not isinstance(_ei, dict):
                        continue
                    if str(_ei.get("site_code") or "").strip().upper() != site_code:
                        continue
                    if not _edge_in_window(_ei, _ev_ts_cmp):
                        continue
                    _en_u = str(_ei.get("edge_name") or "").strip().upper()
                    _lid_u = str(_ei.get("logical_id") or _ei.get("edge_id") or _ek).strip().upper()
                    if _cand_u in (_en_u, _lid_u):
                        _mid = str(_ei.get("logical_id") or _ei.get("edge_id") or _ek).strip()
                        if _mid:
                            _site_matches_valid.append(_mid)
                _uniq_matches = sorted(set(_site_matches_valid))
                if len(_uniq_matches) == 1 and len(_uniq_matches[0]) <= 256:
                    captured_edge_id = _uniq_matches[0]
                elif edge_by_id:
                    target_invalid = True
            entity_id = site_entity_map.get(site_code) if site_code else None
            if not entity_id:
                edge_name = None
                captured_edge_id = None
                captured_edge_name = None
                cap_link_key = None
                site_code = None
            elif target_invalid or not captured_edge_name or not cap_link_key:
                captured_edge_id = None
                captured_edge_name = None
                cap_link_key = None

        rows.append({
            "EVENT_KEY": ev_key,
            "CHAT_ID": ev_key,
            "EVENT_TIME_UTC": _fmt_dt(adt),
            "ENTITY_ID": str(entity_id)[:256] if entity_id else None,
            "SITE_CODE": str(site_code)[:32] if site_code else None,
            "EDGE_NAME": edge_name,
            "CAPTURED_EDGE_ID": captured_edge_id,
            "CAPTURED_EDGE_NAME": captured_edge_name,
            "CAPTURED_LINK_KEY": cap_link_key,
            "ALARM_ID": alarm_id,
            "MONITOR_ID": str(a.get("monitor_id") or a.get("MonitorId") or "").strip()[:64] or None,
            "MONITOR_NAME": monitor_name,
            "SEVERITY": severity,
            "ACTOR_KIND": "OBSERVE_AI_MONITOR_ALARM",
            "OPERATION": "monitor_triage_alarm",
            "MODEL_ID": None,
            "TOTAL_TOKENS": None,
            "TOTAL_CREDITS": None,
            "OBSERVE_ALERT_URL": (
                (lambda _u: _u if len(_u) <= 4096 else None)(
                    f"https://{customer_id}.observeinc.com/monitor-alert?alertId={urllib.parse.quote(alarm_id, safe='')}"
                )
            ),
            "OBSERVE_CHAT_URL": None,
            "LOADED_AT_UTC": now_str,
        })
    for c in parsed_chats:
        chat_id = c["chat_id"]
        ev_key = f"chat:{chat_id}"[:128]
        if ev_key in seen:
            continue
        seen.add(ev_key)
        if c["auto_svc"]:
            actor_kind = "AUTO_TRIAGE"
        elif c["actor_raw"] in ("AUTO_TRIAGE", "INTERACTIVE_SRE"):
            actor_kind = c["actor_raw"]
        else:
            actor_kind = _classify_sre_actor_kind(c["operation"])
        rows.append({
            "EVENT_KEY": ev_key,
            "CHAT_ID": chat_id,
            "EVENT_TIME_UTC": _fmt_dt(c["dt"]),
            "ENTITY_ID": None,
            "SITE_CODE": None,
            "EDGE_NAME": None,
            "CAPTURED_EDGE_ID": None,
            "CAPTURED_EDGE_NAME": None,
            "CAPTURED_LINK_KEY": None,
            "ALARM_ID": None,
            "MONITOR_ID": None,
            "MONITOR_NAME": None,
            "SEVERITY": None,
            "ACTOR_KIND": actor_kind[:32],
            "OPERATION": c["operation"],
            "MODEL_ID": c["model_id"],
            "TOTAL_TOKENS": c["total_tokens"],
            "TOTAL_CREDITS": c["total_credits"],
            "OBSERVE_ALERT_URL": None,
            "OBSERVE_CHAT_URL": None,
            "LOADED_AT_UTC": now_str,
        })
    return rows

def _floor_5m_utc(dt: datetime) -> datetime:
    dt_utc = dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    floored_min = (dt_utc.minute // 5) * 5
    return dt_utc.replace(minute=floored_min, second=0, microsecond=0)

def _build_ai_sre_chat_bucket_rows(sre_recs, now_str):
    buckets = {}
    for r in sre_recs or []:
        chat_id = str(r.get("cid") or r.get("chat_id") or "").strip()[:120]
        evt_dt = _parse_dt(r.get("event_time_utc") or r.get("timestamp"))
        if not chat_id or evt_dt is None:
            continue
        b_dt = _parse_dt(r.get("bucket_start_utc"))
        if b_dt is None:
            b_epoch = _int(r.get("bucket_epoch_s"))
            if b_epoch is not None and b_epoch > 0:
                b_dt = datetime.fromtimestamp(b_epoch, tz=timezone.utc)
            else:
                b_dt = _floor_5m_utc(evt_dt)
        b_key = (chat_id, _fmt_dt(b_dt))
        auto_svc_val = 1 if (_int(r.get("auto_svc")) or 0) == 1 else 0
        op_val = str(r.get("operation") or "").strip()[:128] or None
        model_val = str(r.get("model_id") or "").strip()[:128] or None
        tok_val = _int(r.get("total_tokens"))
        cred_val = _flt(r.get("total_credits"))
        existing = buckets.get(b_key)
        if existing is None:
            buckets[b_key] = {
                "CHAT_ID": chat_id,
                "BUCKET_START_UTC": _fmt_dt(b_dt),
                "FIRST_EVENT_TIME_UTC": _fmt_dt(evt_dt),
                "AUTO_SVC": auto_svc_val,
                "MODEL_ID": model_val,
                "OPERATION": op_val,
                "TOTAL_TOKENS": tok_val,
                "TOTAL_CREDITS": cred_val,
                "LOADED_AT_UTC": now_str,
                "_dt": evt_dt,
            }
        else:
            if evt_dt < existing["_dt"]:
                existing["_dt"] = evt_dt
                existing["FIRST_EVENT_TIME_UTC"] = _fmt_dt(evt_dt)
            existing["AUTO_SVC"] = max(existing["AUTO_SVC"], auto_svc_val)
            if not existing["MODEL_ID"] and model_val:
                existing["MODEL_ID"] = model_val
            if not existing["OPERATION"] and op_val:
                existing["OPERATION"] = op_val
            if tok_val is not None:
                existing["TOTAL_TOKENS"] = (existing["TOTAL_TOKENS"] or 0) + tok_val
            if cred_val is not None:
                existing["TOTAL_CREDITS"] = (existing["TOTAL_CREDITS"] or 0.0) + cred_val
    out = []
    for rec in buckets.values():
        rec.pop("_dt", None)
        out.append(rec)
    return out

def _parse_explicit_bool(val):
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)) and val in (0, 1):
        return bool(val)
    if isinstance(val, str):
        low = val.strip().lower()
        if low in ("true", "1", "yes"):
            return True
        if low in ("false", "0", "no"):
            return False
    return None


def _classify_alarm_poll_payload(payload: dict, now_str: str):
    payload = payload if isinstance(payload, dict) else {}
    parsed_act = _parse_explicit_bool(payload.get("isActive"))
    if parsed_act is None:
        parsed_act = _parse_explicit_bool(payload.get("active"))
    end_raw = payload.get("endTime") or payload.get("endedAt") or payload.get("resolvedAt")
    ended_utc = str(end_raw)[:64] if end_raw else None
    st_norm = str(payload.get("status") or payload.get("state") or "").strip().lower()
    closed_states = ("resolved", "closed", "ended", "cleared", "inactive", "ok")
    open_states = ("open", "firing", "active", "triggered", "ongoing")
    if ended_utc is not None or st_norm in closed_states or parsed_act is False:
        return False, ended_utc, None
    if parsed_act is True or st_norm in open_states:
        return True, None, now_str
    return None, None, None


def _select_alarm_poll_candidates(rows: list, existing_meta: dict, limit: int = 25) -> list:
    candidates = []
    for r in rows:
        aid = str(r.get("ALARM_ID") or "").strip()
        if str(r.get("ACTOR_KIND") or "").upper() != "OBSERVE_AI_MONITOR_ALARM" or not aid:
            continue
        prev_active, prev_polled = existing_meta.get(aid, (None, ""))
        if prev_active is False:
            continue
        candidates.append((prev_polled or "", str(r.get("EVENT_TIME_UTC") or ""), r))
    candidates.sort(key=lambda t: t[1], reverse=True)
    candidates.sort(key=lambda t: t[0])
    return [t[2] for t in candidates[:limit]]


def _poll_alarm_candidates_bounded(
    candidates: list,
    fetch_fn,
    now_str: str,
    customer_id: str,
    max_workers: int = 6,
    deadline_s: float = 12.0,
    edge_inventory_by_id: dict = None,
) -> int:
    if not candidates:
        return 0
    from concurrent.futures import wait as _cf_wait

    deadline = time.monotonic() + deadline_s
    started_indices = set()
    completed = 0

    def _run_one(idx: int, aid: str):
        started_indices.add(idx)
        return fetch_fn(aid)

    def _mark_attempted_error(rec: dict):
        rec["ALARM_LAST_POLLED_UTC"] = now_str
        rec["ALARM_IS_ACTIVE"] = None
        rec["ALARM_CONFIRMED_ACTIVE_UTC"] = None

    pool = ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(candidates))))
    try:
        fut_to_pair = {
            pool.submit(_run_one, idx, str(rec.get("ALARM_ID") or "").strip()): (idx, rec)
            for idx, rec in enumerate(candidates)
        }
        rem = max(0.0, deadline - time.monotonic())
        done, not_done = _cf_wait(list(fut_to_pair.keys()), timeout=rem)

        for fut in done:
            _, rec = fut_to_pair[fut]
            try:
                status_code, payload = fut.result()
            except Exception:
                _mark_attempted_error(rec)
                continue
            rec["ALARM_LAST_POLLED_UTC"] = now_str
            completed += 1
            if status_code == 200 and isinstance(payload, dict):
                try:
                    _rec_aid = str(rec.get("ALARM_ID") or "").strip()
                    _pay_aids = {
                        str(payload.get(_k) or "").strip()
                        for _k in ("id", "alarmId", "alarm_id", "alertId", "alert_id")
                        if str(payload.get(_k) or "").strip()
                    }
                    if _rec_aid and _pay_aids and any(_pa != _rec_aid for _pa in _pay_aids):
                        _mark_attempted_error(rec)
                        continue
                    is_act, ended_utc, conf_utc = _classify_alarm_poll_payload(payload, now_str)
                    rec["ALARM_IS_ACTIVE"] = is_act
                    rec["ALARM_ENDED_UTC"] = ended_utc
                    rec["ALARM_CONFIRMED_ACTIVE_UTC"] = conf_utc
                    auto_inv = payload.get("automaticInvestigation")
                    _auto_inv_outcome = None
                    _auto_inv_cid = ""
                    if isinstance(auto_inv, dict):
                        _auto_inv_outcome = str(auto_inv.get("outcome") or "").strip()[:64] or None
                        _auto_inv_cid = str(auto_inv.get("chatId") or auto_inv.get("id") or "").strip()
                    chats = payload.get("aiChats")
                    rec["SUMMARY_SCOPED_TO_TARGET"] = False
                    _chat_selected = False
                    if isinstance(chats, list) and chats:
                        _rec_eid = str(rec.get("CAPTURED_EDGE_ID") or "").strip().upper()
                        _rec_enm = str(rec.get("CAPTURED_EDGE_NAME") or "").strip().upper()
                        _rec_lk = str(rec.get("CAPTURED_LINK_KEY") or "").strip().upper()
                        _inv_map = edge_inventory_by_id if isinstance(edge_inventory_by_id, dict) else {}
                        _rec_sc = str(rec.get("SITE_CODE") or "").strip().upper()
                        _rec_ev_ts = str(rec.get("EVENT_TIME_UTC") or now_str or "").strip()

                        def _chat_edge_in_window(_ei):
                            if not isinstance(_ei, dict):
                                return False
                            if _ei.get("is_active") is False:
                                return False
                            _vf = _ei.get("valid_from_utc")
                            _vt = _ei.get("valid_to_utc")
                            if _vf and _rec_ev_ts and str(_vf) > _rec_ev_ts:
                                return False
                            if _vt and _rec_ev_ts and str(_vt) < _rec_ev_ts:
                                return False
                            return True

                        def _collect_container_alarm_ids(obj, _depth=0):
                            _out = set()
                            if _depth > 8 or obj is None:
                                return _out
                            if isinstance(obj, str):
                                _s = obj.strip()
                                if (_s.startswith("{") and _s.endswith("}")) or (_s.startswith("[") and _s.endswith("]")):
                                    try:
                                        obj = json.loads(_s)
                                    except Exception:
                                        return _out
                                else:
                                    return _out
                            if isinstance(obj, dict):
                                _cname = _read_captured_col_name(obj).lower()
                                if _cname in ("alarmid", "alarm_id", "alertid", "alert_id"):
                                    _av = str(obj.get("value") or obj.get("val") or "").strip()
                                    if _av:
                                        _out.add(_av)
                                for _k, _v in obj.items():
                                    _kl = str(_k or "").strip().lower()
                                    if _kl in ("alarmid", "alarm_id", "alertid", "alert_id") and isinstance(_v, (str, int)):
                                        _av = str(_v).strip()
                                        if _av:
                                            _out.add(_av)
                                    elif isinstance(_v, (dict, list, str)):
                                        _out |= _collect_container_alarm_ids(_v, _depth + 1)
                            elif isinstance(obj, list):
                                for _it in obj:
                                    _out |= _collect_container_alarm_ids(_it, _depth + 1)
                            return _out

                        def _chat_is_eligible(ch):
                            if not isinstance(ch, dict):
                                return False
                            _ch_aids = _collect_container_alarm_ids(ch)
                            for _ck in ("capturedValues", "captured_values", "target", "context", "metadata"):
                                _cv = ch.get(_ck)
                                if _cv is not None:
                                    _ch_aids |= _collect_container_alarm_ids(_cv)
                            if _rec_aid and _ch_aids and any(_ca != _rec_aid for _ca in _ch_aids):
                                return False
                            _ch_sc = str(ch.get("site_code") or ch.get("siteCode") or "").strip().upper()
                            if _ch_sc and _rec_sc and _ch_sc != _rec_sc:
                                return False
                            for _ck in ("capturedValues", "captured_values", "target", "context", "metadata"):
                                _cv = ch.get(_ck)
                                if isinstance(_cv, dict):
                                    _sub_sc = str(_cv.get("site_code") or _cv.get("siteCode") or "").strip().upper()
                                    if _sub_sc and _rec_sc and _sub_sc != _rec_sc:
                                        return False
                            return True

                        def _chat_target_verified(ch):
                            if not (_chat_is_eligible(ch) and _rec_eid and _rec_lk):
                                return False
                            _containers = []
                            for _ck in ("capturedValues", "captured_values", "target", "context", "metadata"):
                                _cv = ch.get(_ck)
                                if _cv is not None:
                                    _containers.append(_cv)
                            _top_only = {
                                _k: _v for _k, _v in ch.items()
                                if _k not in ("capturedValues", "captured_values", "target", "context", "metadata")
                            }
                            if _top_only:
                                _containers.append(_top_only)

                            _all_eids = []
                            _all_enms = set()
                            _all_links = set()
                            for _ct in _containers:
                                _ce_raw, _cl_raw, _c_inv = _extract_alarm_captured_targets(_ct)
                                _ce_ids, _ce_ol = _extract_alarm_captured_edge_ids(_ct)
                                if _c_inv or _ce_ol:
                                    return False
                                if _ce_ids:
                                    _all_eids.extend(_ce_ids)
                                if _ce_raw:
                                    _all_enms.add(_ce_raw.strip().upper())
                                if _cl_raw:
                                    _all_links.add(_cl_raw.strip().upper())

                            if len(_all_links) != 1 or next(iter(_all_links)) != _rec_lk:
                                return False
                            if not _all_eids and not _all_enms:
                                return False
                            if _all_eids:
                                if not _inv_map:
                                    return False
                                _resolved_ids = set()
                                _matched_ei = None
                                for _ce in _all_eids:
                                    _ei = _inv_map.get(_ce)
                                    if not _ei or not _chat_edge_in_window(_ei):
                                        return False
                                    _lid = str(_ei.get("logical_id") or _ei.get("edge_id") or _ce).strip().upper()
                                    _resolved_ids.add(_lid)
                                    _matched_ei = _ei
                                if len(_resolved_ids) != 1 or next(iter(_resolved_ids)) != _rec_eid:
                                    return False
                                if _all_enms:
                                    if len(_all_enms) != 1 or not _rec_sc:
                                        return False
                                    _cn = next(iter(_all_enms))
                                    _inv_enm = str((_matched_ei or {}).get("edge_name") or "").strip().upper()
                                    _allowed_names = {_rec_eid}
                                    if _inv_enm:
                                        _allowed_names.add(_inv_enm)
                                    if _cn not in _allowed_names:
                                        return False
                                return True
                            if _all_enms:
                                if len(_all_enms) != 1 or not (_inv_map and _rec_sc):
                                    return False
                                _cn = next(iter(_all_enms))
                                _site_lids_valid = set()
                                for _ek, _ei in _inv_map.items():
                                    if not isinstance(_ei, dict):
                                        continue
                                    if str(_ei.get("site_code") or "").strip().upper() != _rec_sc:
                                        continue
                                    if not _chat_edge_in_window(_ei):
                                        continue
                                    _en_u = str(_ei.get("edge_name") or "").strip().upper()
                                    _lid_u = str(_ei.get("logical_id") or _ei.get("edge_id") or _ek).strip().upper()
                                    if _cn in (_en_u, _lid_u):
                                        _site_lids_valid.add(_lid_u)
                                return len(_site_lids_valid) == 1 and next(iter(_site_lids_valid)) == _rec_eid
                            return False

                        def _chat_has_conflicting_target(ch):
                            _containers = []
                            for _ck in ("capturedValues", "captured_values", "target", "context", "metadata"):
                                _cv = ch.get(_ck)
                                if _cv is not None:
                                    _containers.append(_cv)
                            _top_only = {
                                _k: _v for _k, _v in ch.items()
                                if _k not in ("capturedValues", "captured_values", "target", "context", "metadata")
                            }
                            if _top_only:
                                _containers.append(_top_only)
                            _all_eids = []
                            _all_enms = set()
                            _all_links = set()
                            for _ct in _containers:
                                _ce_raw, _cl_raw, _c_inv = _extract_alarm_captured_targets(_ct)
                                _ce_ids, _ce_ol = _extract_alarm_captured_edge_ids(_ct)
                                if _c_inv or _ce_ol:
                                    return True
                                if _ce_ids:
                                    _all_eids.extend(_ce_ids)
                                if _ce_raw:
                                    _all_enms.add(_ce_raw.strip().upper())
                                if _cl_raw:
                                    _all_links.add(_cl_raw.strip().upper())
                            if not _all_eids and not _all_enms and not _all_links:
                                return False
                            if _all_links:
                                if not _rec_lk or any(_lk != _rec_lk for _lk in _all_links):
                                    return True
                            _fb_id_lid = None
                            if _all_eids:
                                if not _inv_map:
                                    return True
                                _fb_lids = set()
                                for _ce in _all_eids:
                                    _ei = _inv_map.get(_ce)
                                    if not _ei or not _chat_edge_in_window(_ei):
                                        return True
                                    if _rec_sc and str(_ei.get("site_code") or "").strip().upper() != _rec_sc:
                                        return True
                                    _lid = str(_ei.get("logical_id") or _ei.get("edge_id") or _ce).strip().upper()
                                    _fb_lids.add(_lid)
                                if len(_fb_lids) != 1:
                                    return True
                                _fb_id_lid = next(iter(_fb_lids))
                                if _rec_eid and _fb_id_lid != _rec_eid:
                                    return True
                            if _all_enms:
                                if len(_all_enms) != 1 or not (_inv_map and _rec_sc):
                                    return True
                                _cn = next(iter(_all_enms))
                                _fb_name_lids = set()
                                for _ek, _ei in _inv_map.items():
                                    if not isinstance(_ei, dict):
                                        continue
                                    if str(_ei.get("site_code") or "").strip().upper() != _rec_sc:
                                        continue
                                    if not _chat_edge_in_window(_ei):
                                        continue
                                    _en_u = str(_ei.get("edge_name") or "").strip().upper()
                                    _lid_u = str(_ei.get("logical_id") or _ei.get("edge_id") or _ek).strip().upper()
                                    if _cn in (_en_u, _lid_u):
                                        _fb_name_lids.add(_lid_u)
                                if len(_fb_name_lids) != 1:
                                    return True
                                _fb_name_lid = next(iter(_fb_name_lids))
                                if _fb_id_lid and _fb_name_lid != _fb_id_lid:
                                    return True
                                if _rec_eid and _fb_name_lid != _rec_eid:
                                    return True
                            return False

                        def _chat_usable_text(ch):
                            _s_raw = str(ch.get("summary") or "").strip()
                            if _s_raw:
                                return _s_raw
                            return str(ch.get("label") or "").strip()

                        eligible_chats = [c for c in chats if _chat_is_eligible(c)]
                        verified_chats = [c for c in eligible_chats if _chat_target_verified(c)]
                        fallback_chats = [c for c in eligible_chats if not _chat_has_conflicting_target(c)]
                        _ver_with_txt = [c for c in verified_chats if _chat_usable_text(c)]
                        _fb_with_txt = [c for c in fallback_chats if _chat_usable_text(c)]
                        _c0_verified = False
                        if _ver_with_txt:
                            c0 = _ver_with_txt[0]
                            _c0_verified = True
                        elif _fb_with_txt:
                            c0 = _fb_with_txt[0]
                        elif verified_chats:
                            c0 = verified_chats[0]
                        elif fallback_chats:
                            c0 = fallback_chats[0]
                        else:
                            c0 = None
                        _SRE_OUTCOME_ALIASES = {
                            "CONFIRMED_OUTAGE": "INCIDENT_CONFIRMED",
                            "ISSUE_CONFIRMED": "INCIDENT_CONFIRMED",
                            "TRUE_POSITIVE": "INCIDENT_CONFIRMED",
                            "NO_ISSUE_FOUND": "NO_ISSUE",
                            "FALSE_ALARM": "FALSE_POSITIVE",
                        }
                        _ALLOWED_SRE_OUTCOMES = frozenset({
                            "ISSUE_FOUND", "INCIDENT_CONFIRMED", "CONFIRMED", "ROOT_CAUSE_IDENTIFIED",
                            "NO_ISSUE", "FALSE_POSITIVE", "BENIGN", "NO_ACTION_NEEDED",
                            "MITIGATED", "RESOLVED", "INCONCLUSIVE", "NEEDS_REVIEW",
                            "IN_PROGRESS", "COMPLETED", "ESCALATED", "SKIPPED", "FAILED",
                        })

                        def _norm_sre_outcome(raw_o):
                            _s = str(raw_o or "").strip().upper()
                            _s = _SRE_OUTCOME_ALIASES.get(_s, _s)
                            if _s in _ALLOWED_SRE_OUTCOMES:
                                return _s[:64]
                            return None

                        if c0 is not None:
                            _chat_selected = True
                            cid = str(c0.get("id") or "").strip()
                            summary = _chat_usable_text(c0)
                            _chat_out = _norm_sre_outcome(c0.get("outcome") or c0.get("triageOutcome"))
                            _auto_norm = _norm_sre_outcome(_auto_inv_outcome)
                            if _chat_out:
                                rec["OBSERVE_SRE_OUTCOME"] = _chat_out
                            elif _auto_norm and cid and _auto_inv_cid and cid == _auto_inv_cid:
                                rec["OBSERVE_SRE_OUTCOME"] = _auto_norm
                            else:
                                rec["OBSERVE_SRE_OUTCOME"] = None
                            if summary:
                                summary = re.sub(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b", "[REDACTED_EMAIL]", summary)
                                summary = re.sub(r"\b\d{3}-\d{2}-\d{4}\b", "[REDACTED_SSN]", summary)
                                summary = re.sub(r"(?i)\b(?:mrn|medical\s*record(?:\s*(?:no|num|number|#))?|patient\s*id)\s*[:#=-]?\s*[A-Z0-9-]{5,}\b", "[REDACTED_MRN]", summary)
                                summary = re.sub(r"(?i)\b(?:dob|date\s*of\s*birth|birth\s*date)\s*[:=#-]?\s*\d{1,4}[/-]\d{1,2}[/-]\d{1,4}\b", "[REDACTED_DOB]", summary)
                                summary = re.sub(r"(?:\+?1[-.\s]?)?(?:\(\d{3}\)|\b\d{3})[-.\s]?\d{3}[-.\s]?\d{4}\b", "[REDACTED_PHONE]", summary)
                                summary = re.sub(r"(?i)\bbearer\s+(?:\d+\s+)?\S+", "Bearer [REDACTED_TOKEN]", summary)
                                summary = re.sub(r"(?i)\b(?:api[\s_-]?key|access[\s_-]?token|token|secret|password|passwd|pwd|passcode|passphrase)\s*[:=]\s*\S+", "[REDACTED_TOKEN]", summary)
                                summary = re.sub(r"\b(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)\b", "[REDACTED_IP]", summary)
                                summary = re.sub(
                                    r"(?i)(?<!Device[ \t])(?<!Edge[ \t])(?<!Monitor[ \t])(?<!Interface[ \t])(?<!Link[ \t])(?<!Site[ \t])(?<!Host[ \t])\b(Name|Contact|LCON|Caller|Tech|Technician|Reported[ \t]+by|Engineer)[ \t]*[:=-][ \t]*(?:(?!Reported[ \t]+by[ \t]*[:=-])[^\W\d_]+(?:[.'\u2018\u2019-][^\W\d_]+)*(?![^\W\d_.'\u2018\u2019-]|[ \t]*[:=-]))(?:[ \t]+(?!Reported[ \t]+by[ \t]*[:=-])[^\W\d_]+(?:[.'\u2018\u2019-][^\W\d_]+)*(?![^\W\d_.'\u2018\u2019-]|[ \t]*[:=-])){0,3}",
                                    r"\1: [REDACTED]",
                                    summary,
                                )
                                rec["OBSERVE_SRE_SUMMARY"] = summary[:4000]
                                rec["SUMMARY_SCOPED_TO_TARGET"] = _c0_verified
                            if cid:
                                _chat_url = f"https://{customer_id}.observeinc.com/ai-sre?chatId={urllib.parse.quote(cid, safe='')}"
                                if len(_chat_url) <= 1024:
                                    rec["OBSERVE_CHAT_URL"] = _chat_url
                    if not _chat_selected and _auto_inv_outcome:
                        _auto_norm_fb = _norm_sre_outcome(_auto_inv_outcome)
                        if _auto_norm_fb:
                            rec["OBSERVE_SRE_OUTCOME"] = _auto_norm_fb
                except Exception:
                    _mark_attempted_error(rec)
            else:
                rec["ALARM_IS_ACTIVE"] = None
                rec["ALARM_CONFIRMED_ACTIVE_UTC"] = None

        for fut in not_done:
            idx, rec = fut_to_pair[fut]
            canceled = fut.cancel()
            if canceled and idx not in started_indices:
                continue
            if idx in started_indices:
                _mark_attempted_error(rec)
    finally:
        pool.shutdown(wait=False, cancel_futures=True)
    return completed


def _ingest_observe_ai_sre_events(session, auth: str, end_dt: datetime, now_str: str, timings: dict, cfg: dict | None = None):
    cfg = cfg or DEFAULT_PLATFORM_CONFIG
    customer_id = cfg["OBSERVE_CUSTOMER_ID"]
    ds_ai_sre = cfg["DS_AI_SRE_EVENTS"]
    ds_monitor_alarms = cfg["DS_MONITOR_ALARMS"]
    sre_t0 = time.perf_counter()
    end_sre = _floor_5m_utc(end_dt)
    start_sre = _floor_5m_utc(end_sre - timedelta(hours=2))
    start_alarms = end_dt - timedelta(hours=24)
    session.sql("""
        CREATE TABLE IF NOT EXISTS QOE_OBSERVE_AI_SRE_EVENT (
            EVENT_KEY VARCHAR(600) NOT NULL,
            CHAT_ID VARCHAR(600) NOT NULL,
            EVENT_TIME_UTC TIMESTAMP_NTZ NOT NULL,
            ENTITY_ID VARCHAR(256),
            SITE_CODE VARCHAR(32),
            EDGE_NAME VARCHAR(512),
            CAPTURED_EDGE_ID VARCHAR(256),
            CAPTURED_EDGE_NAME VARCHAR(512),
            CAPTURED_LINK_KEY VARCHAR(512),
            ALARM_ID VARCHAR(512),
            MONITOR_ID VARCHAR(64),
            MONITOR_NAME VARCHAR(512),
            SEVERITY VARCHAR(64),
            ACTOR_KIND VARCHAR(32),
            OPERATION VARCHAR(128),
            MODEL_ID VARCHAR(128),
            TOTAL_TOKENS NUMBER(18,0),
            TOTAL_CREDITS FLOAT,
            OBSERVE_ALERT_URL VARCHAR(4096),
            OBSERVE_CHAT_URL VARCHAR(1024),
            OBSERVE_SRE_SUMMARY VARCHAR(4000),
            OBSERVE_SRE_OUTCOME VARCHAR(64),
            SUMMARY_SCOPED_TO_TARGET BOOLEAN DEFAULT FALSE,
            ALARM_IS_ACTIVE BOOLEAN,
            ALARM_ENDED_UTC TIMESTAMP_NTZ,
            ALARM_LAST_POLLED_UTC TIMESTAMP_NTZ,
            ALARM_CONFIRMED_ACTIVE_UTC TIMESTAMP_NTZ,
            LOADED_AT_UTC TIMESTAMP_NTZ NOT NULL
        )
    """).collect()
    session.sql("ALTER TABLE IF EXISTS QOE_OBSERVE_AI_SRE_EVENT ADD COLUMN IF NOT EXISTS OBSERVE_SRE_SUMMARY VARCHAR(4000)").collect()
    session.sql("ALTER TABLE IF EXISTS QOE_OBSERVE_AI_SRE_EVENT ADD COLUMN IF NOT EXISTS OBSERVE_SRE_OUTCOME VARCHAR(64)").collect()
    session.sql("ALTER TABLE IF EXISTS QOE_OBSERVE_AI_SRE_EVENT ADD COLUMN IF NOT EXISTS ALARM_IS_ACTIVE BOOLEAN").collect()
    session.sql("ALTER TABLE IF EXISTS QOE_OBSERVE_AI_SRE_EVENT ADD COLUMN IF NOT EXISTS ALARM_ENDED_UTC TIMESTAMP_NTZ").collect()
    session.sql("ALTER TABLE IF EXISTS QOE_OBSERVE_AI_SRE_EVENT ADD COLUMN IF NOT EXISTS ALARM_LAST_POLLED_UTC TIMESTAMP_NTZ").collect()
    session.sql("ALTER TABLE IF EXISTS QOE_OBSERVE_AI_SRE_EVENT ADD COLUMN IF NOT EXISTS ALARM_CONFIRMED_ACTIVE_UTC TIMESTAMP_NTZ").collect()
    session.sql("ALTER TABLE IF EXISTS QOE_OBSERVE_AI_SRE_EVENT ADD COLUMN IF NOT EXISTS CAPTURED_EDGE_ID VARCHAR(256)").collect()
    session.sql("ALTER TABLE IF EXISTS QOE_OBSERVE_AI_SRE_EVENT ADD COLUMN IF NOT EXISTS CAPTURED_EDGE_NAME VARCHAR(512)").collect()
    session.sql("ALTER TABLE IF EXISTS QOE_OBSERVE_AI_SRE_EVENT ADD COLUMN IF NOT EXISTS CAPTURED_LINK_KEY VARCHAR(512)").collect()
    session.sql("ALTER TABLE IF EXISTS QOE_OBSERVE_AI_SRE_EVENT ADD COLUMN IF NOT EXISTS SUMMARY_SCOPED_TO_TARGET BOOLEAN DEFAULT FALSE").collect()
    session.sql("""
        CREATE TABLE IF NOT EXISTS QOE_OBSERVE_AI_SRE_CHAT_BUCKET_5M (
            CHAT_ID VARCHAR(128) NOT NULL,
            BUCKET_START_UTC TIMESTAMP_NTZ NOT NULL,
            FIRST_EVENT_TIME_UTC TIMESTAMP_NTZ NOT NULL,
            AUTO_SVC NUMBER(1,0),
            MODEL_ID VARCHAR(128),
            OPERATION VARCHAR(128),
            TOTAL_TOKENS NUMBER(18,0),
            TOTAL_CREDITS FLOAT,
            LOADED_AT_UTC TIMESTAMP_NTZ NOT NULL
        )
    """).collect()
    sre_recs = []
    try:
        sre_recs, sre_s, sre_trunc = _fetch_observe_checked(
            auth, ds_ai_sre, OPAL_AI_SRE_EVENTS, start_sre, end_sre, 5000
        )
        timings["ai_sre_s"] = sre_s
        if sre_trunc:
            timings["ai_sre_truncated"] = True
    except Exception as exc:
        timings["ai_sre_err"] = str(exc)[:180]
    alarm_recs = []
    try:
        alarm_recs, alarm_s, alarm_trunc = _fetch_observe_checked(
            auth, ds_monitor_alarms, OPAL_MONITOR_ALARMS_SRE, start_alarms, end_dt + timedelta(minutes=5), 5000
        )
        timings["ai_sre_alarms_s"] = alarm_s
        if alarm_trunc:
            timings["ai_sre_alarms_truncated"] = True
    except Exception as exc:
        timings["ai_sre_alarms_err"] = str(exc)[:180]
    if not sre_recs and not alarm_recs:
        timings["ai_sre_total_s"] = round(time.perf_counter() - sre_t0, 3)
        return 0
    site_entity_map = {}
    try:
        map_rows = session.sql("""
            WITH latest_snap AS (
                SELECT MAX(MAPPING_SNAPSHOT_ID) AS SNAP_ID
                FROM QOE_DASHBOARD_LIVE_MAPPING
            ),
            site_ent AS (
                SELECT UPPER(TRIM(m.PHYSICAL_SITE_CODE)) AS SITE_CODE,
                       MIN(m.ENTITY_ID) AS ENTITY_ID,
                       COUNT(DISTINCT m.ENTITY_ID) AS N_ENT
                FROM QOE_DASHBOARD_LIVE_MAPPING m
                JOIN latest_snap s ON s.SNAP_ID = m.MAPPING_SNAPSHOT_ID
                WHERE m.PHYSICAL_SITE_CODE IS NOT NULL
                  AND m.ENTITY_ID IS NOT NULL
                GROUP BY UPPER(TRIM(m.PHYSICAL_SITE_CODE))
            )
            SELECT SITE_CODE, ENTITY_ID
            FROM site_ent
            WHERE N_ENT = 1
        """).collect()
        for mr in map_rows:
            sc = str(mr["SITE_CODE"] or "").strip().upper()
            eid = str(mr["ENTITY_ID"] or "").strip()
            if sc and eid and STRICT_SRE_SITE_CODE_RE.match(sc):
                site_entity_map[sc] = eid
    except Exception as exc:
        timings["ai_sre_map_err"] = str(exc)[:180]
    edge_inventory_by_id = {}
    edge_inventory_by_site = {}
    edge_inventory_ok = False
    try:
        edge_rows = session.sql("""
            WITH latest_snap AS (
                SELECT MAX(MAPPING_SNAPSHOT_ID) AS SNAP_ID
                FROM QOE_DASHBOARD_LIVE_MAPPING
            ),
            sdwan_map AS (
                SELECT m.SOURCE_UUID AS EDGE_ID,
                       MIN(UPPER(TRIM(m.PHYSICAL_SITE_CODE))) AS PHYSICAL_SITE_CODE
                FROM QOE_DASHBOARD_LIVE_MAPPING m
                JOIN latest_snap s ON s.SNAP_ID = m.MAPPING_SNAPSHOT_ID
                WHERE m.RECORD_KIND = 'SOURCE'
                  AND m.SOURCE_DOMAIN = 'sdwan'
                  AND m.PHYSICAL_SITE_CODE IS NOT NULL
                GROUP BY m.SOURCE_UUID
            )
            SELECT e.LOGICAL_ID AS EDGE_ID,
                   COALESCE(sm.PHYSICAL_SITE_CODE, UPPER(TRIM(e.EXTRACTED_SITE_CODE))) AS SITE_CODE,
                   e.EDGE_NAME,
                   e.VALID_FROM_UTC,
                   e.VALID_TO_UTC
            FROM QOE_DIM_SDWAN_EDGE_CURRENT e
            LEFT JOIN sdwan_map sm ON sm.EDGE_ID = e.LOGICAL_ID
            WHERE e.EDGE_NAME IS NOT NULL
        """).collect()
        site_edge_names = {}
        for er in edge_rows:
            ed_id = str(er["EDGE_ID"] or "").strip()
            ed_sc = str(er["SITE_CODE"] or "").strip().upper()
            ed_nm = str(er["EDGE_NAME"] or "").strip()[:512]
            _raw_vf = er["VALID_FROM_UTC"] if "VALID_FROM_UTC" in er else None
            _raw_vt = er["VALID_TO_UTC"] if "VALID_TO_UTC" in er else None
            ed_vf = _fmt_dt(_parse_dt(_raw_vf)) if _raw_vf is not None else None
            ed_vt = _fmt_dt(_parse_dt(_raw_vt)) if _raw_vt is not None else None
            if ed_id and ed_nm:
                edge_inventory_by_id[ed_id] = {
                    "site_code": ed_sc,
                    "edge_name": ed_nm,
                    "logical_id": ed_id,
                    "valid_from_utc": ed_vf,
                    "valid_to_utc": ed_vt,
                }
            if ed_sc and ed_nm and STRICT_SRE_SITE_CODE_RE.match(ed_sc) and (ed_vt is None or ed_vt >= now_str):
                site_edge_names.setdefault(ed_sc, set()).add(ed_nm)
        for ed_sc, names_set in site_edge_names.items():
            edge_inventory_by_site[ed_sc] = next(iter(names_set)) if len(names_set) == 1 else None
        edge_inventory_ok = True
    except Exception as exc:
        edge_inventory_ok = False
        timings["ai_sre_edge_err"] = str(exc)[:180]
    bucket_rows = _build_ai_sre_chat_bucket_rows(sre_recs, now_str)
    rolled_sre_recs = sre_recs
    if bucket_rows:
        tmp_b = f"STG_AISRE_B_{uuid.uuid4().hex[:10].upper()}"
        ddl_b = """
            CHAT_ID VARCHAR(128), BUCKET_START_UTC VARCHAR(64), FIRST_EVENT_TIME_UTC VARCHAR(64),
            AUTO_SVC NUMBER(1,0), MODEL_ID VARCHAR(128), OPERATION VARCHAR(128),
            TOTAL_TOKENS NUMBER(18,0), TOTAL_CREDITS FLOAT, LOADED_AT_UTC VARCHAR(64)
        """
        try:
            _stage_load(session, tmp_b, ddl_b, pd.DataFrame(bucket_rows))
            session.sql(f"""
                MERGE INTO QOE_OBSERVE_AI_SRE_CHAT_BUCKET_5M t
                USING (
                    SELECT CHAT_ID,
                           TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                           TRY_TO_TIMESTAMP_NTZ(FIRST_EVENT_TIME_UTC) AS FIRST_EVENT_TIME_UTC,
                           AUTO_SVC, MODEL_ID, OPERATION, TOTAL_TOKENS, TOTAL_CREDITS,
                           TRY_TO_TIMESTAMP_NTZ(LOADED_AT_UTC) AS LOADED_AT_UTC
                    FROM {tmp_b}
                    WHERE CHAT_ID IS NOT NULL AND BUCKET_START_UTC IS NOT NULL
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY CHAT_ID, BUCKET_START_UTC ORDER BY LOADED_AT_UTC DESC) = 1
                ) s
                ON t.CHAT_ID = s.CHAT_ID AND t.BUCKET_START_UTC = s.BUCKET_START_UTC
                WHEN MATCHED THEN UPDATE SET
                    FIRST_EVENT_TIME_UTC = LEAST(t.FIRST_EVENT_TIME_UTC, s.FIRST_EVENT_TIME_UTC),
                    AUTO_SVC = GREATEST(COALESCE(t.AUTO_SVC, 0), COALESCE(s.AUTO_SVC, 0)),
                    MODEL_ID = COALESCE(s.MODEL_ID, t.MODEL_ID),
                    OPERATION = COALESCE(s.OPERATION, t.OPERATION),
                    TOTAL_TOKENS = GREATEST(COALESCE(t.TOTAL_TOKENS, 0), COALESCE(s.TOTAL_TOKENS, 0)),
                    TOTAL_CREDITS = GREATEST(COALESCE(t.TOTAL_CREDITS, 0.0), COALESCE(s.TOTAL_CREDITS, 0.0)),
                    LOADED_AT_UTC = s.LOADED_AT_UTC
                WHEN NOT MATCHED THEN INSERT (
                    CHAT_ID, BUCKET_START_UTC, FIRST_EVENT_TIME_UTC, AUTO_SVC, MODEL_ID,
                    OPERATION, TOTAL_TOKENS, TOTAL_CREDITS, LOADED_AT_UTC
                ) VALUES (
                    s.CHAT_ID, s.BUCKET_START_UTC, s.FIRST_EVENT_TIME_UTC, s.AUTO_SVC, s.MODEL_ID,
                    s.OPERATION, s.TOTAL_TOKENS, s.TOTAL_CREDITS, s.LOADED_AT_UTC
                )
            """).collect()
            agg_rows = session.sql(f"""
                SELECT b.CHAT_ID AS CID,
                       MIN(b.FIRST_EVENT_TIME_UTC) AS EVENT_TIME_UTC,
                       MAX(COALESCE(b.AUTO_SVC, 0)) AS AUTO_SVC,
                       ANY_VALUE(b.MODEL_ID) AS MODEL_ID,
                       ANY_VALUE(b.OPERATION) AS OPERATION,
                       SUM(b.TOTAL_TOKENS) AS TOTAL_TOKENS,
                       SUM(b.TOTAL_CREDITS) AS TOTAL_CREDITS
                FROM QOE_OBSERVE_AI_SRE_CHAT_BUCKET_5M b
                WHERE b.CHAT_ID IN (SELECT DISTINCT CHAT_ID FROM {tmp_b})
                GROUP BY b.CHAT_ID
            """).collect()
            if agg_rows:
                rolled_sre_recs = [
                    {
                        "cid": ar["CID"],
                        "event_time_utc": ar["EVENT_TIME_UTC"],
                        "auto_svc": ar["AUTO_SVC"],
                        "model_id": ar["MODEL_ID"],
                        "operation": ar["OPERATION"],
                        "total_tokens": ar["TOTAL_TOKENS"],
                        "total_credits": ar["TOTAL_CREDITS"],
                    }
                    for ar in agg_rows
                ]
        finally:
            session.sql(f"DROP TABLE IF EXISTS {tmp_b}").collect()
    rows = _build_ai_sre_event_rows(
        rolled_sre_recs,
        alarm_recs,
        site_entity_map,
        now_str,
        customer_id,
        edge_inventory_by_id=edge_inventory_by_id,
        edge_inventory_by_site=edge_inventory_by_site,
    )
    if not rows:
        timings["ai_sre_total_s"] = round(time.perf_counter() - sre_t0, 3)
        return 0
    for rec in rows:
        rec.setdefault("OBSERVE_SRE_SUMMARY", None)
        rec.setdefault("OBSERVE_SRE_OUTCOME", None)
        rec.setdefault("SUMMARY_SCOPED_TO_TARGET", False)
        rec.setdefault("ALARM_IS_ACTIVE", None)
        rec.setdefault("ALARM_ENDED_UTC", None)
        rec.setdefault("ALARM_LAST_POLLED_UTC", None)
        rec.setdefault("ALARM_CONFIRMED_ACTIVE_UTC", None)
        if str(rec.get("ACTOR_KIND") or "").upper() == "OBSERVE_AI_MONITOR_ALARM":
            op_up = str(rec.get("OPERATION") or "").upper()
            if op_up in ("RESOLVED", "CLOSED", "ENDED", "CLEARED"):
                rec["ALARM_IS_ACTIVE"] = False

    def _fetch_alert_detail(aid: str, timeout_s: float = 4.0):
        resp = requests.get(
            f"https://{customer_id}.observeinc.com/v1/alerts/{urllib.parse.quote(str(aid), safe='')}",
            headers={"Authorization": auth, "Accept": "application/json"},
            timeout=timeout_s,
        )
        return resp.status_code, (resp.json() or {} if resp.status_code == 200 else None)


    _all_upstream_aids = {
        str(r.get("ALARM_ID") or "").strip()
        for r in rows
        if isinstance(r, dict) and r.get("ALARM_ID")
    }
    _long_cands = []
    _prefix_probe_cands = []
    for _lr in rows:
        if not (isinstance(_lr, dict) and _lr.get("ALARM_ID") and len(str(_lr["ALARM_ID"])) > 120 and _lr.get("EVENT_KEY")):
            continue
        _aid_full = str(_lr["ALARM_ID"])
        _new_key = str(_lr["EVENT_KEY"])
        _h16 = hashlib.sha256(_aid_full.encode("utf-8")).hexdigest()[:16]
        for _old_k in dict.fromkeys((
            f"alarm:{_aid_full[:122]}",
            f"alarm:{_aid_full[:128]}",
            f"alarm:{_aid_full[:105]}_{_h16}",
            f"alarm:{_aid_full[:103]}_{_h16}",
            f"alarm:{_aid_full[:103]}#{_h16}",
        )):
            if _old_k != _new_key:
                _long_cands.append({
                    "OLD_KEY": _old_k,
                    "NEW_KEY": _new_key,
                    "RAW_AID": _aid_full,
                    "EXPECTED_STORED_AID": _aid_full,
                })
        if len(_aid_full) > 128:
            _p128 = _aid_full[:128]
            _has_sibling_prefix = any(
                _other != _aid_full and _other.startswith(_p128)
                for _other in _all_upstream_aids
            )
            if not _has_sibling_prefix:
                _prefix_probe_cands.append({
                    "OLD_KEY": f"alarm:{_aid_full[:122]}",
                    "NEW_KEY": _new_key,
                    "RAW_AID": _aid_full,
                    "EXPECTED_STORED_AID": _p128,
                    "SITE_CODE": _lr.get("SITE_CODE"),
                    "EDGE_NAME": _lr.get("EDGE_NAME"),
                    "MONITOR_ID": _lr.get("MONITOR_ID"),
                    "MONITOR_NAME": _lr.get("MONITOR_NAME"),
                    "EVENT_TIME_UTC": _lr.get("EVENT_TIME_UTC"),
                })
    if _prefix_probe_cands:
        try:
            _p_keys = sorted({c["OLD_KEY"] for c in _prefix_probe_cands})
            _p_ph = ", ".join(["?"] * len(_p_keys))
            _db_p_rows = session.sql(
                f"""
                SELECT EVENT_KEY, ALARM_ID, SITE_CODE, EDGE_NAME, MONITOR_ID, MONITOR_NAME,
                       TO_VARCHAR(EVENT_TIME_UTC, 'YYYY-MM-DD HH24:MI:SS.FF6') AS EVENT_TIME_STR
                FROM QOE_OBSERVE_AI_SRE_EVENT
                WHERE EVENT_KEY IN ({_p_ph})
                  AND LENGTH(COALESCE(ALARM_ID, '')) = 128
                """,
                params=_p_keys,
            ).collect()
            _db_p_map = {
                (str(dr["EVENT_KEY"]), str(dr["ALARM_ID"])): (
                    str(dr["SITE_CODE"] or "").strip().upper(),
                    str(dr["EDGE_NAME"] or "").strip().upper(),
                    str(dr["MONITOR_ID"] or "").strip(),
                    str(dr["MONITOR_NAME"] or "").strip(),
                    str(dr["EVENT_TIME_STR"] or "").strip(),
                )
                for dr in (_db_p_rows or [])
            }
            _max_rekey_probes = 4
            _rekey_deadline = time.monotonic() + 3.0
            _probes_used = 0
            for _pc in _prefix_probe_cands:
                if _probes_used >= _max_rekey_probes or time.monotonic() >= _rekey_deadline:
                    break
                _db_meta = _db_p_map.get((_pc["OLD_KEY"], _pc["EXPECTED_STORED_AID"]))
                if not _db_meta:
                    continue
                _inc_sc = str(_pc.get("SITE_CODE") or "").strip().upper()
                _inc_en = str(_pc.get("EDGE_NAME") or "").strip().upper()
                _inc_mid = str(_pc.get("MONITOR_ID") or "").strip()
                _inc_mn = str(_pc.get("MONITOR_NAME") or "").strip()
                _inc_ts = str(_pc.get("EVENT_TIME_UTC") or "").strip()
                if not (_inc_sc and _inc_mid and _inc_mn and _inc_ts):
                    continue
                if _db_meta != (_inc_sc, _inc_en, _inc_mid, _inc_mn, _inc_ts):
                    continue
                _rem_s = _rekey_deadline - time.monotonic()
                if _rem_s <= 0.05:
                    break
                _probes_used += 1
                try:
                    _p_status, _ = _fetch_alert_detail(_pc["EXPECTED_STORED_AID"], timeout_s=min(1.5, _rem_s))
                    if _p_status != 404:
                        continue
                except Exception:
                    continue
                _long_cands.append({
                    "OLD_KEY": _pc["OLD_KEY"],
                    "NEW_KEY": _pc["NEW_KEY"],
                    "RAW_AID": _pc["RAW_AID"],
                    "EXPECTED_STORED_AID": _pc["EXPECTED_STORED_AID"],
                })
        except Exception:
            pass
    if _long_cands:
        _rk_sfx = uuid.uuid4().hex[:10].upper()
        tmp_rk = f"TMP_QOE_RK_CAND_{_rk_sfx}"
        tmp_map = f"TMP_QOE_RK_MAP_{_rk_sfx}"
        try:
            _stage_load(
                session,
                tmp_rk,
                "OLD_KEY VARCHAR(600), NEW_KEY VARCHAR(600), RAW_AID VARCHAR(512), EXPECTED_STORED_AID VARCHAR(512)",
                pd.DataFrame(_long_cands),
            )
            session.sql(f"""
                CREATE OR REPLACE TRANSIENT TABLE {tmp_map} AS
                WITH matched AS (
                    SELECT DISTINCT t.EVENT_KEY AS OLD_KEY, t.ALARM_ID AS OLD_ALARM_ID, c.NEW_KEY, c.RAW_AID, t.SITE_CODE, t.MONITOR_ID, t.EVENT_TIME_UTC
                    FROM QOE_OBSERVE_AI_SRE_EVENT t
                    JOIN {tmp_rk} c ON t.EVENT_KEY = c.OLD_KEY
                    WHERE t.EVENT_KEY <> c.NEW_KEY
                      AND t.ALARM_ID = c.EXPECTED_STORED_AID
                ),
                unambig_old AS (
                    SELECT OLD_KEY
                    FROM matched
                    GROUP BY OLD_KEY
                    HAVING COUNT(DISTINCT NEW_KEY) = 1
                ),
                unambig_new AS (
                    SELECT m.NEW_KEY
                    FROM matched m
                    JOIN unambig_old u ON u.OLD_KEY = m.OLD_KEY
                    GROUP BY m.NEW_KEY
                    HAVING COUNT(DISTINCT m.OLD_KEY) = 1
                )
                SELECT m.OLD_KEY, m.OLD_ALARM_ID, m.NEW_KEY, m.RAW_AID, m.SITE_CODE, m.MONITOR_ID, m.EVENT_TIME_UTC
                FROM matched m
                JOIN unambig_old uo ON uo.OLD_KEY = m.OLD_KEY
                JOIN unambig_new un ON un.NEW_KEY = m.NEW_KEY
            """).collect()
            _rk_cnt_rows = session.sql(f"SELECT COUNT(*) FROM {tmp_map}").collect()
            _rk_cnt = int(_rk_cnt_rows[0][0]) if (_rk_cnt_rows and _rk_cnt_rows[0]) else 0
            if _rk_cnt > 0:
                try:
                    _has_mc_dism = bool(
                        session.sql(
                            """
                            SELECT 1
                            FROM NETOPS_DB.INFORMATION_SCHEMA.TABLES
                            WHERE TABLE_SCHEMA = 'TELEMETRY_STG'
                              AND TABLE_NAME = 'MC_ALERT_DISMISSALS'
                            LIMIT 1
                            """
                        ).collect()
                    )
                except Exception:
                    _has_mc_dism = False
                session.sql("BEGIN").collect()
                try:
                    session.sql(f"""
                        UPDATE QOE_OBSERVE_AI_SRE_EVENT t
                        SET EVENT_KEY = m.NEW_KEY,
                            CHAT_ID = IFF(t.CHAT_ID = t.EVENT_KEY, m.NEW_KEY, t.CHAT_ID),
                            ALARM_ID = m.RAW_AID
                        FROM {tmp_map} m
                        WHERE t.EVENT_KEY = m.OLD_KEY
                          AND NOT EXISTS (
                              SELECT 1 FROM QOE_OBSERVE_AI_SRE_EVENT e2 WHERE e2.EVENT_KEY = m.NEW_KEY
                          )
                    """).collect()
                    session.sql(f"""
                        UPDATE QOE_OBSERVE_AI_SRE_EVENT dst
                        SET OBSERVE_SRE_SUMMARY = CASE
                                WHEN EQUAL_NULL(dst.CAPTURED_EDGE_ID, src.CAPTURED_EDGE_ID)
                                     AND EQUAL_NULL(dst.CAPTURED_EDGE_NAME, src.CAPTURED_EDGE_NAME)
                                     AND EQUAL_NULL(dst.CAPTURED_LINK_KEY, src.CAPTURED_LINK_KEY)
                                     AND COALESCE(src.SUMMARY_SCOPED_TO_TARGET, FALSE) = TRUE
                                     AND src.OBSERVE_SRE_SUMMARY IS NOT NULL
                                     AND COALESCE(dst.SUMMARY_SCOPED_TO_TARGET, FALSE) = FALSE
                                    THEN src.OBSERVE_SRE_SUMMARY
                                WHEN (
                                         EQUAL_NULL(dst.CAPTURED_EDGE_ID, src.CAPTURED_EDGE_ID)
                                         AND EQUAL_NULL(dst.CAPTURED_EDGE_NAME, src.CAPTURED_EDGE_NAME)
                                         AND EQUAL_NULL(dst.CAPTURED_LINK_KEY, src.CAPTURED_LINK_KEY)
                                     )
                                     OR (
                                         dst.CAPTURED_EDGE_ID IS NULL
                                         AND dst.CAPTURED_EDGE_NAME IS NULL
                                         AND dst.CAPTURED_LINK_KEY IS NULL
                                     )
                                    THEN COALESCE(dst.OBSERVE_SRE_SUMMARY, src.OBSERVE_SRE_SUMMARY)
                                ELSE dst.OBSERVE_SRE_SUMMARY
                            END,
                            OBSERVE_SRE_OUTCOME = CASE
                                WHEN EQUAL_NULL(dst.CAPTURED_EDGE_ID, src.CAPTURED_EDGE_ID)
                                     AND EQUAL_NULL(dst.CAPTURED_EDGE_NAME, src.CAPTURED_EDGE_NAME)
                                     AND EQUAL_NULL(dst.CAPTURED_LINK_KEY, src.CAPTURED_LINK_KEY)
                                     AND COALESCE(src.SUMMARY_SCOPED_TO_TARGET, FALSE) = TRUE
                                     AND src.OBSERVE_SRE_SUMMARY IS NOT NULL
                                     AND COALESCE(dst.SUMMARY_SCOPED_TO_TARGET, FALSE) = FALSE
                                    THEN src.OBSERVE_SRE_OUTCOME
                                WHEN (
                                         EQUAL_NULL(dst.CAPTURED_EDGE_ID, src.CAPTURED_EDGE_ID)
                                         AND EQUAL_NULL(dst.CAPTURED_EDGE_NAME, src.CAPTURED_EDGE_NAME)
                                         AND EQUAL_NULL(dst.CAPTURED_LINK_KEY, src.CAPTURED_LINK_KEY)
                                     )
                                     OR (
                                         dst.CAPTURED_EDGE_ID IS NULL
                                         AND dst.CAPTURED_EDGE_NAME IS NULL
                                         AND dst.CAPTURED_LINK_KEY IS NULL
                                     )
                                    THEN CASE
                                        WHEN dst.OBSERVE_SRE_SUMMARY IS NOT NULL THEN dst.OBSERVE_SRE_OUTCOME
                                        WHEN src.OBSERVE_SRE_SUMMARY IS NOT NULL THEN src.OBSERVE_SRE_OUTCOME
                                        WHEN dst.OBSERVE_SRE_OUTCOME IS NOT NULL OR dst.OBSERVE_CHAT_URL IS NOT NULL
                                            THEN dst.OBSERVE_SRE_OUTCOME
                                        ELSE src.OBSERVE_SRE_OUTCOME
                                    END
                                ELSE dst.OBSERVE_SRE_OUTCOME
                            END,
                            OBSERVE_CHAT_URL = CASE
                                WHEN EQUAL_NULL(dst.CAPTURED_EDGE_ID, src.CAPTURED_EDGE_ID)
                                     AND EQUAL_NULL(dst.CAPTURED_EDGE_NAME, src.CAPTURED_EDGE_NAME)
                                     AND EQUAL_NULL(dst.CAPTURED_LINK_KEY, src.CAPTURED_LINK_KEY)
                                     AND COALESCE(src.SUMMARY_SCOPED_TO_TARGET, FALSE) = TRUE
                                     AND src.OBSERVE_SRE_SUMMARY IS NOT NULL
                                     AND COALESCE(dst.SUMMARY_SCOPED_TO_TARGET, FALSE) = FALSE
                                    THEN src.OBSERVE_CHAT_URL
                                WHEN (
                                         EQUAL_NULL(dst.CAPTURED_EDGE_ID, src.CAPTURED_EDGE_ID)
                                         AND EQUAL_NULL(dst.CAPTURED_EDGE_NAME, src.CAPTURED_EDGE_NAME)
                                         AND EQUAL_NULL(dst.CAPTURED_LINK_KEY, src.CAPTURED_LINK_KEY)
                                     )
                                     OR (
                                         dst.CAPTURED_EDGE_ID IS NULL
                                         AND dst.CAPTURED_EDGE_NAME IS NULL
                                         AND dst.CAPTURED_LINK_KEY IS NULL
                                     )
                                    THEN CASE
                                        WHEN dst.OBSERVE_SRE_SUMMARY IS NOT NULL THEN dst.OBSERVE_CHAT_URL
                                        WHEN src.OBSERVE_SRE_SUMMARY IS NOT NULL THEN src.OBSERVE_CHAT_URL
                                        WHEN dst.OBSERVE_SRE_OUTCOME IS NOT NULL OR dst.OBSERVE_CHAT_URL IS NOT NULL
                                            THEN dst.OBSERVE_CHAT_URL
                                        ELSE src.OBSERVE_CHAT_URL
                                    END
                                ELSE dst.OBSERVE_CHAT_URL
                            END,
                            SUMMARY_SCOPED_TO_TARGET = CASE
                                WHEN EQUAL_NULL(dst.CAPTURED_EDGE_ID, src.CAPTURED_EDGE_ID)
                                     AND EQUAL_NULL(dst.CAPTURED_EDGE_NAME, src.CAPTURED_EDGE_NAME)
                                     AND EQUAL_NULL(dst.CAPTURED_LINK_KEY, src.CAPTURED_LINK_KEY)
                                     AND COALESCE(src.SUMMARY_SCOPED_TO_TARGET, FALSE) = TRUE
                                     AND src.OBSERVE_SRE_SUMMARY IS NOT NULL
                                     AND COALESCE(dst.SUMMARY_SCOPED_TO_TARGET, FALSE) = FALSE
                                    THEN TRUE
                                WHEN dst.OBSERVE_SRE_SUMMARY IS NOT NULL
                                    THEN COALESCE(dst.SUMMARY_SCOPED_TO_TARGET, FALSE)
                                WHEN EQUAL_NULL(dst.CAPTURED_EDGE_ID, src.CAPTURED_EDGE_ID)
                                     AND EQUAL_NULL(dst.CAPTURED_EDGE_NAME, src.CAPTURED_EDGE_NAME)
                                     AND EQUAL_NULL(dst.CAPTURED_LINK_KEY, src.CAPTURED_LINK_KEY)
                                    THEN COALESCE(src.SUMMARY_SCOPED_TO_TARGET, FALSE)
                                ELSE FALSE
                            END,
                            ALARM_IS_ACTIVE = IFF(
                                src.ALARM_LAST_POLLED_UTC IS NOT NULL
                                AND (dst.ALARM_LAST_POLLED_UTC IS NULL OR src.ALARM_LAST_POLLED_UTC > dst.ALARM_LAST_POLLED_UTC),
                                src.ALARM_IS_ACTIVE,
                                dst.ALARM_IS_ACTIVE
                            ),
                            ALARM_ENDED_UTC = IFF(
                                src.ALARM_LAST_POLLED_UTC IS NOT NULL
                                AND (dst.ALARM_LAST_POLLED_UTC IS NULL OR src.ALARM_LAST_POLLED_UTC > dst.ALARM_LAST_POLLED_UTC),
                                src.ALARM_ENDED_UTC,
                                dst.ALARM_ENDED_UTC
                            ),
                            ALARM_CONFIRMED_ACTIVE_UTC = IFF(
                                src.ALARM_LAST_POLLED_UTC IS NOT NULL
                                AND (dst.ALARM_LAST_POLLED_UTC IS NULL OR src.ALARM_LAST_POLLED_UTC > dst.ALARM_LAST_POLLED_UTC),
                                src.ALARM_CONFIRMED_ACTIVE_UTC,
                                dst.ALARM_CONFIRMED_ACTIVE_UTC
                            ),
                            ALARM_LAST_POLLED_UTC = IFF(
                                src.ALARM_LAST_POLLED_UTC IS NOT NULL
                                AND (dst.ALARM_LAST_POLLED_UTC IS NULL OR src.ALARM_LAST_POLLED_UTC > dst.ALARM_LAST_POLLED_UTC),
                                src.ALARM_LAST_POLLED_UTC,
                                dst.ALARM_LAST_POLLED_UTC
                            )
                        FROM {tmp_map} m
                        JOIN QOE_OBSERVE_AI_SRE_EVENT src ON src.EVENT_KEY = m.OLD_KEY
                        WHERE dst.EVENT_KEY = m.NEW_KEY
                    """).collect()
                    session.sql(f"""
                        DELETE FROM QOE_OBSERVE_AI_SRE_EVENT t
                        USING {tmp_map} m
                        WHERE t.EVENT_KEY = m.OLD_KEY
                          AND EXISTS (
                              SELECT 1 FROM QOE_OBSERVE_AI_SRE_EVENT e2 WHERE e2.EVENT_KEY = m.NEW_KEY
                          )
                    """).collect()
                    if _has_mc_dism:
                        session.sql(f"""
                            UPDATE MC_ALERT_DISMISSALS dst
                            SET SITE_CODE = COALESCE(legacy.SITE_CODE, dst.SITE_CODE),
                                REASON = legacy.REASON,
                                DISMISSED_BY_ROLE = legacy.DISMISSED_BY_ROLE,
                                DISMISSED_AT_UTC = legacy.DISMISSED_AT_UTC,
                                IS_ACTIVE = legacy.IS_ACTIVE
                            FROM MC_ALERT_DISMISSALS legacy
                            JOIN {tmp_map} m ON legacy.EVENT_KEY = m.OLD_KEY
                            WHERE dst.EVENT_KEY = m.NEW_KEY
                              AND TRY_TO_TIMESTAMP_NTZ(legacy.DISMISSED_AT_UTC) IS NOT NULL
                              AND (
                                  TRY_TO_TIMESTAMP_NTZ(dst.DISMISSED_AT_UTC) IS NULL
                                  OR TRY_TO_TIMESTAMP_NTZ(legacy.DISMISSED_AT_UTC) > TRY_TO_TIMESTAMP_NTZ(dst.DISMISSED_AT_UTC)
                              )
                        """).collect()
                        session.sql(f"""
                            DELETE FROM MC_ALERT_DISMISSALS d
                            USING {tmp_map} m
                            WHERE d.EVENT_KEY = m.OLD_KEY
                              AND EXISTS (
                                  SELECT 1 FROM MC_ALERT_DISMISSALS d2 WHERE d2.EVENT_KEY = m.NEW_KEY
                              )
                        """).collect()
                        session.sql(f"""
                            UPDATE MC_ALERT_DISMISSALS d
                            SET EVENT_KEY = m.NEW_KEY
                            FROM {tmp_map} m
                            WHERE d.EVENT_KEY = m.OLD_KEY
                        """).collect()
                    session.sql(f"""
                        UPDATE QOE_AI_TRIGGER_QUEUE q
                        SET TRIGGER_SNAPSHOT = OBJECT_INSERT(
                            OBJECT_INSERT(q.TRIGGER_SNAPSHOT, 'observe_event_key', m.NEW_KEY, TRUE),
                            'observe_alarm_id',
                            m.RAW_AID,
                            TRUE
                        )
                        FROM (
                            SELECT
                                m0.*,
                                COUNT(*) OVER (
                                    PARTITION BY m0.OLD_KEY, m0.OLD_ALARM_ID,
                                        UPPER(TRIM(COALESCE(m0.SITE_CODE, ''))),
                                        COALESCE(m0.MONITOR_ID, ''),
                                        DATE_TRUNC('second', m0.EVENT_TIME_UTC)
                                ) AS SEC_BUCKET_CNT
                            FROM {tmp_map} m0
                        ) m
                        WHERE q.TRIGGER_SNAPSHOT:observe_event_key::VARCHAR = m.OLD_KEY
                          AND q.TRIGGER_SNAPSHOT:observe_alarm_id::VARCHAR = m.OLD_ALARM_ID
                          AND (
                              q.TRIGGER_SNAPSHOT:site_code::VARCHAR IS NULL
                              OR UPPER(TRIM(q.TRIGGER_SNAPSHOT:site_code::VARCHAR)) = UPPER(TRIM(COALESCE(m.SITE_CODE, '')))
                          )
                          AND (
                              q.TRIGGER_SNAPSHOT:observe_monitor_id::VARCHAR IS NULL
                              OR EQUAL_NULL(q.TRIGGER_SNAPSHOT:observe_monitor_id::VARCHAR, m.MONITOR_ID)
                          )
                          AND (
                              q.TRIGGER_SNAPSHOT:observe_event_time_utc::VARCHAR IS NULL
                              OR (
                                  CONTAINS(q.TRIGGER_SNAPSHOT:observe_event_time_utc::VARCHAR, '.')
                                  AND TRY_TO_TIMESTAMP_NTZ(q.TRIGGER_SNAPSHOT:observe_event_time_utc::VARCHAR) = m.EVENT_TIME_UTC
                              )
                              OR (
                                  NOT CONTAINS(q.TRIGGER_SNAPSHOT:observe_event_time_utc::VARCHAR, '.')
                                  AND m.SEC_BUCKET_CNT = 1
                                  AND DATE_TRUNC('second', m.EVENT_TIME_UTC) = TRY_TO_TIMESTAMP_NTZ(q.TRIGGER_SNAPSHOT:observe_event_time_utc::VARCHAR)
                              )
                          )
                    """).collect()
                    session.sql(f"""
                        MERGE INTO QOE_OBSERVE_AI_SRE_KEY_ALIAS t
                        USING (
                            SELECT OLD_KEY, OLD_ALARM_ID, NEW_KEY, RAW_AID, SITE_CODE, MONITOR_ID, EVENT_TIME_UTC
                            FROM {tmp_map}
                        ) s
                        ON t.OLD_EVENT_KEY = s.OLD_KEY
                       AND t.OLD_ALARM_ID = s.OLD_ALARM_ID
                       AND t.NEW_EVENT_KEY = s.NEW_KEY
                       AND EQUAL_NULL(t.SITE_CODE, s.SITE_CODE)
                       AND EQUAL_NULL(t.MONITOR_ID, s.MONITOR_ID)
                       AND EQUAL_NULL(t.EVENT_TIME_UTC, s.EVENT_TIME_UTC)
                        WHEN MATCHED THEN UPDATE SET
                            NEW_EVENT_KEY = s.NEW_KEY,
                            NEW_ALARM_ID = s.RAW_AID,
                            SITE_CODE = s.SITE_CODE,
                            MONITOR_ID = s.MONITOR_ID,
                            EVENT_TIME_UTC = s.EVENT_TIME_UTC,
                            CREATED_AT_UTC = SYSDATE()
                        WHEN NOT MATCHED THEN INSERT (
                            OLD_EVENT_KEY, OLD_ALARM_ID, NEW_EVENT_KEY, NEW_ALARM_ID,
                            SITE_CODE, MONITOR_ID, EVENT_TIME_UTC, CREATED_AT_UTC
                        ) VALUES (
                            s.OLD_KEY, s.OLD_ALARM_ID, s.NEW_KEY, s.RAW_AID,
                            s.SITE_CODE, s.MONITOR_ID, s.EVENT_TIME_UTC, SYSDATE()
                        )
                    """).collect()
                    session.sql("COMMIT").collect()
                except Exception:
                    try:
                        session.sql("ROLLBACK").collect()
                    except Exception:
                        pass
                    raise
        except Exception as _rk_exc:
            timings["ai_sre_rekey_err"] = str(_rk_exc)[:180]
        finally:
            try:
                session.sql(f"DROP TABLE IF EXISTS {tmp_map}").collect()
            except Exception:
                pass
            try:
                session.sql(f"DROP TABLE IF EXISTS {tmp_rk}").collect()
            except Exception:
                pass

    existing_meta = {}
    try:
        ex_rows = session.sql("""
            SELECT ALARM_ID, ALARM_IS_ACTIVE, ALARM_LAST_POLLED_UTC
            FROM QOE_OBSERVE_AI_SRE_EVENT
            WHERE ACTOR_KIND = 'OBSERVE_AI_MONITOR_ALARM'
              AND ALARM_ID IS NOT NULL
              AND EVENT_TIME_UTC >= DATEADD('hour', -24, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
        """).collect()
        for er in ex_rows:
            existing_meta[str(er["ALARM_ID"]).strip()] = (
                er["ALARM_IS_ACTIVE"],
                str(er["ALARM_LAST_POLLED_UTC"] or ""),
            )
    except Exception:
        existing_meta = {}


    alarm_candidates = _select_alarm_poll_candidates(rows, existing_meta, limit=25)
    _poll_alarm_candidates_bounded(
        alarm_candidates,
        _fetch_alert_detail,
        now_str,
        customer_id,
        max_workers=6,
        deadline_s=12.0,
        edge_inventory_by_id=edge_inventory_by_id,
    )
    tmp = f"STG_AISRE_{uuid.uuid4().hex[:10].upper()}"
    ddl = """
        EVENT_KEY VARCHAR(600), CHAT_ID VARCHAR(600), EVENT_TIME_UTC VARCHAR(64),
        ENTITY_ID VARCHAR(256), SITE_CODE VARCHAR(32), EDGE_NAME VARCHAR(512),
        CAPTURED_EDGE_ID VARCHAR(256), CAPTURED_EDGE_NAME VARCHAR(512), CAPTURED_LINK_KEY VARCHAR(512),
        ALARM_ID VARCHAR(512), MONITOR_ID VARCHAR(64), MONITOR_NAME VARCHAR(512),
        SEVERITY VARCHAR(64), ACTOR_KIND VARCHAR(32), OPERATION VARCHAR(128),
        MODEL_ID VARCHAR(128), TOTAL_TOKENS NUMBER(18,0), TOTAL_CREDITS FLOAT,
        OBSERVE_ALERT_URL VARCHAR(4096), OBSERVE_CHAT_URL VARCHAR(1024),
        OBSERVE_SRE_SUMMARY VARCHAR(4000), OBSERVE_SRE_OUTCOME VARCHAR(64),
        SUMMARY_SCOPED_TO_TARGET BOOLEAN, ALARM_IS_ACTIVE BOOLEAN, ALARM_ENDED_UTC VARCHAR(64),
        ALARM_LAST_POLLED_UTC VARCHAR(64), ALARM_CONFIRMED_ACTIVE_UTC VARCHAR(64),
        LOADED_AT_UTC VARCHAR(64)
    """
    try:
        _stage_load(session, tmp, ddl, pd.DataFrame(rows))
        inv_ok_sql = "TRUE" if edge_inventory_ok else "FALSE"
        session.sql(f"""
            MERGE INTO QOE_OBSERVE_AI_SRE_EVENT t
            USING (
                SELECT EVENT_KEY, CHAT_ID, TRY_TO_TIMESTAMP_NTZ(EVENT_TIME_UTC) AS EVENT_TIME_UTC,
                       ENTITY_ID, SITE_CODE, EDGE_NAME, CAPTURED_EDGE_ID, CAPTURED_EDGE_NAME, CAPTURED_LINK_KEY, ALARM_ID, MONITOR_ID, MONITOR_NAME,
                       SEVERITY, ACTOR_KIND, OPERATION, MODEL_ID, TOTAL_TOKENS, TOTAL_CREDITS,
                       OBSERVE_ALERT_URL, OBSERVE_CHAT_URL,
                       OBSERVE_SRE_SUMMARY, OBSERVE_SRE_OUTCOME, SUMMARY_SCOPED_TO_TARGET,
                       ALARM_IS_ACTIVE, TRY_TO_TIMESTAMP_NTZ(ALARM_ENDED_UTC) AS ALARM_ENDED_UTC,
                       TRY_TO_TIMESTAMP_NTZ(ALARM_LAST_POLLED_UTC) AS ALARM_LAST_POLLED_UTC,
                       TRY_TO_TIMESTAMP_NTZ(ALARM_CONFIRMED_ACTIVE_UTC) AS ALARM_CONFIRMED_ACTIVE_UTC,
                       TRY_TO_TIMESTAMP_NTZ(LOADED_AT_UTC) AS LOADED_AT_UTC
                FROM {tmp}
                WHERE EVENT_KEY IS NOT NULL AND EVENT_TIME_UTC IS NOT NULL
                QUALIFY ROW_NUMBER() OVER (PARTITION BY EVENT_KEY ORDER BY EVENT_TIME_UTC DESC) = 1
            ) s
            ON t.EVENT_KEY = s.EVENT_KEY
            WHEN MATCHED THEN UPDATE SET
                CHAT_ID = IFF(
                    t.ACTOR_KIND IN ('AUTO_TRIAGE', 'INTERACTIVE_SRE')
                    AND s.ACTOR_KIND NOT IN ('AUTO_TRIAGE', 'INTERACTIVE_SRE'),
                    t.CHAT_ID,
                    COALESCE(s.CHAT_ID, t.CHAT_ID)
                ),
                EVENT_TIME_UTC = IFF(
                    STARTSWITH(t.EVENT_KEY, 'chat:'),
                    LEAST(t.EVENT_TIME_UTC, s.EVENT_TIME_UTC),
                    s.EVENT_TIME_UTC
                ),
                ENTITY_ID = COALESCE(s.ENTITY_ID, t.ENTITY_ID),
                SITE_CODE = COALESCE(s.SITE_CODE, t.SITE_CODE),
                EDGE_NAME = COALESCE(s.EDGE_NAME, t.EDGE_NAME),
                CAPTURED_EDGE_ID = IFF(STARTSWITH(s.EVENT_KEY, 'chat:') OR NOT {inv_ok_sql}, t.CAPTURED_EDGE_ID, s.CAPTURED_EDGE_ID),
                CAPTURED_EDGE_NAME = IFF(STARTSWITH(s.EVENT_KEY, 'chat:') OR NOT {inv_ok_sql}, t.CAPTURED_EDGE_NAME, s.CAPTURED_EDGE_NAME),
                CAPTURED_LINK_KEY = IFF(STARTSWITH(s.EVENT_KEY, 'chat:') OR NOT {inv_ok_sql}, t.CAPTURED_LINK_KEY, s.CAPTURED_LINK_KEY),
                ALARM_ID = COALESCE(s.ALARM_ID, t.ALARM_ID),
                MONITOR_ID = COALESCE(s.MONITOR_ID, t.MONITOR_ID),
                MONITOR_NAME = COALESCE(s.MONITOR_NAME, t.MONITOR_NAME),
                SEVERITY = COALESCE(s.SEVERITY, t.SEVERITY),
                ACTOR_KIND = IFF(
                    t.ACTOR_KIND IN ('AUTO_TRIAGE', 'INTERACTIVE_SRE')
                    AND s.ACTOR_KIND NOT IN ('AUTO_TRIAGE', 'INTERACTIVE_SRE'),
                    t.ACTOR_KIND,
                    s.ACTOR_KIND
                ),
                OPERATION = IFF(
                    t.ACTOR_KIND IN ('AUTO_TRIAGE', 'INTERACTIVE_SRE')
                    AND s.ACTOR_KIND NOT IN ('AUTO_TRIAGE', 'INTERACTIVE_SRE'),
                    t.OPERATION,
                    COALESCE(s.OPERATION, t.OPERATION)
                ),
                MODEL_ID = COALESCE(s.MODEL_ID, t.MODEL_ID),
                TOTAL_TOKENS = GREATEST(COALESCE(t.TOTAL_TOKENS, 0), COALESCE(s.TOTAL_TOKENS, 0)),
                TOTAL_CREDITS = GREATEST(COALESCE(t.TOTAL_CREDITS, 0.0), COALESCE(s.TOTAL_CREDITS, 0.0)),
                OBSERVE_ALERT_URL = COALESCE(s.OBSERVE_ALERT_URL, t.OBSERVE_ALERT_URL),
                OBSERVE_CHAT_URL = CASE
                    WHEN (
                        STARTSWITH(s.EVENT_KEY, 'chat:') OR NOT {inv_ok_sql}
                        OR (
                            EQUAL_NULL(t.CAPTURED_EDGE_ID, s.CAPTURED_EDGE_ID)
                            AND EQUAL_NULL(t.CAPTURED_EDGE_NAME, s.CAPTURED_EDGE_NAME)
                            AND EQUAL_NULL(t.CAPTURED_LINK_KEY, s.CAPTURED_LINK_KEY)
                        )
                    )
                    AND COALESCE(t.SUMMARY_SCOPED_TO_TARGET, FALSE) = TRUE
                    AND t.OBSERVE_SRE_SUMMARY IS NOT NULL
                    AND COALESCE(s.SUMMARY_SCOPED_TO_TARGET, FALSE) = FALSE
                        THEN t.OBSERVE_CHAT_URL
                    WHEN STARTSWITH(s.EVENT_KEY, 'chat:') OR NOT {inv_ok_sql}
                        OR (t.CAPTURED_EDGE_ID IS NULL AND t.CAPTURED_EDGE_NAME IS NULL AND t.CAPTURED_LINK_KEY IS NULL)
                        OR (
                            EQUAL_NULL(t.CAPTURED_EDGE_ID, s.CAPTURED_EDGE_ID)
                            AND EQUAL_NULL(t.CAPTURED_EDGE_NAME, s.CAPTURED_EDGE_NAME)
                            AND EQUAL_NULL(t.CAPTURED_LINK_KEY, s.CAPTURED_LINK_KEY)
                        )
                        THEN CASE
                            WHEN s.OBSERVE_SRE_SUMMARY IS NOT NULL THEN s.OBSERVE_CHAT_URL
                            WHEN t.OBSERVE_SRE_SUMMARY IS NOT NULL THEN t.OBSERVE_CHAT_URL
                            WHEN s.OBSERVE_SRE_OUTCOME IS NOT NULL OR s.OBSERVE_CHAT_URL IS NOT NULL
                                THEN s.OBSERVE_CHAT_URL
                            ELSE t.OBSERVE_CHAT_URL
                        END
                    ELSE s.OBSERVE_CHAT_URL
                END,
                OBSERVE_SRE_SUMMARY = CASE
                    WHEN (
                        STARTSWITH(s.EVENT_KEY, 'chat:') OR NOT {inv_ok_sql}
                        OR (
                            EQUAL_NULL(t.CAPTURED_EDGE_ID, s.CAPTURED_EDGE_ID)
                            AND EQUAL_NULL(t.CAPTURED_EDGE_NAME, s.CAPTURED_EDGE_NAME)
                            AND EQUAL_NULL(t.CAPTURED_LINK_KEY, s.CAPTURED_LINK_KEY)
                        )
                    )
                    AND COALESCE(t.SUMMARY_SCOPED_TO_TARGET, FALSE) = TRUE
                    AND t.OBSERVE_SRE_SUMMARY IS NOT NULL
                    AND COALESCE(s.SUMMARY_SCOPED_TO_TARGET, FALSE) = FALSE
                        THEN t.OBSERVE_SRE_SUMMARY
                    WHEN STARTSWITH(s.EVENT_KEY, 'chat:') OR NOT {inv_ok_sql}
                        OR (t.CAPTURED_EDGE_ID IS NULL AND t.CAPTURED_EDGE_NAME IS NULL AND t.CAPTURED_LINK_KEY IS NULL)
                        OR (
                            EQUAL_NULL(t.CAPTURED_EDGE_ID, s.CAPTURED_EDGE_ID)
                            AND EQUAL_NULL(t.CAPTURED_EDGE_NAME, s.CAPTURED_EDGE_NAME)
                            AND EQUAL_NULL(t.CAPTURED_LINK_KEY, s.CAPTURED_LINK_KEY)
                        )
                        THEN COALESCE(s.OBSERVE_SRE_SUMMARY, t.OBSERVE_SRE_SUMMARY)
                    ELSE s.OBSERVE_SRE_SUMMARY
                END,
                OBSERVE_SRE_OUTCOME = CASE
                    WHEN (
                        STARTSWITH(s.EVENT_KEY, 'chat:') OR NOT {inv_ok_sql}
                        OR (
                            EQUAL_NULL(t.CAPTURED_EDGE_ID, s.CAPTURED_EDGE_ID)
                            AND EQUAL_NULL(t.CAPTURED_EDGE_NAME, s.CAPTURED_EDGE_NAME)
                            AND EQUAL_NULL(t.CAPTURED_LINK_KEY, s.CAPTURED_LINK_KEY)
                        )
                    )
                    AND COALESCE(t.SUMMARY_SCOPED_TO_TARGET, FALSE) = TRUE
                    AND t.OBSERVE_SRE_SUMMARY IS NOT NULL
                    AND COALESCE(s.SUMMARY_SCOPED_TO_TARGET, FALSE) = FALSE
                        THEN t.OBSERVE_SRE_OUTCOME
                    WHEN STARTSWITH(s.EVENT_KEY, 'chat:') OR NOT {inv_ok_sql}
                        OR (t.CAPTURED_EDGE_ID IS NULL AND t.CAPTURED_EDGE_NAME IS NULL AND t.CAPTURED_LINK_KEY IS NULL)
                        OR (
                            EQUAL_NULL(t.CAPTURED_EDGE_ID, s.CAPTURED_EDGE_ID)
                            AND EQUAL_NULL(t.CAPTURED_EDGE_NAME, s.CAPTURED_EDGE_NAME)
                            AND EQUAL_NULL(t.CAPTURED_LINK_KEY, s.CAPTURED_LINK_KEY)
                        )
                        THEN CASE
                            WHEN s.OBSERVE_SRE_SUMMARY IS NOT NULL THEN s.OBSERVE_SRE_OUTCOME
                            WHEN t.OBSERVE_SRE_SUMMARY IS NOT NULL THEN t.OBSERVE_SRE_OUTCOME
                            WHEN s.OBSERVE_SRE_OUTCOME IS NOT NULL OR s.OBSERVE_CHAT_URL IS NOT NULL
                                THEN s.OBSERVE_SRE_OUTCOME
                            ELSE t.OBSERVE_SRE_OUTCOME
                        END
                    ELSE s.OBSERVE_SRE_OUTCOME
                END,
                SUMMARY_SCOPED_TO_TARGET = CASE
                    WHEN (
                        STARTSWITH(s.EVENT_KEY, 'chat:') OR NOT {inv_ok_sql}
                        OR (
                            EQUAL_NULL(t.CAPTURED_EDGE_ID, s.CAPTURED_EDGE_ID)
                            AND EQUAL_NULL(t.CAPTURED_EDGE_NAME, s.CAPTURED_EDGE_NAME)
                            AND EQUAL_NULL(t.CAPTURED_LINK_KEY, s.CAPTURED_LINK_KEY)
                        )
                    )
                    AND COALESCE(t.SUMMARY_SCOPED_TO_TARGET, FALSE) = TRUE
                    AND t.OBSERVE_SRE_SUMMARY IS NOT NULL
                    AND COALESCE(s.SUMMARY_SCOPED_TO_TARGET, FALSE) = FALSE
                        THEN TRUE
                    WHEN s.OBSERVE_SRE_SUMMARY IS NOT NULL
                        THEN COALESCE(s.SUMMARY_SCOPED_TO_TARGET, FALSE)
                    WHEN STARTSWITH(s.EVENT_KEY, 'chat:') OR NOT {inv_ok_sql}
                        OR (
                            EQUAL_NULL(t.CAPTURED_EDGE_ID, s.CAPTURED_EDGE_ID)
                            AND EQUAL_NULL(t.CAPTURED_EDGE_NAME, s.CAPTURED_EDGE_NAME)
                            AND EQUAL_NULL(t.CAPTURED_LINK_KEY, s.CAPTURED_LINK_KEY)
                        )
                        THEN COALESCE(t.SUMMARY_SCOPED_TO_TARGET, FALSE)
                    ELSE FALSE
                END,
                ALARM_IS_ACTIVE = CASE
                    WHEN s.ALARM_LAST_POLLED_UTC IS NOT NULL THEN s.ALARM_IS_ACTIVE
                    WHEN s.ALARM_IS_ACTIVE IS NOT NULL THEN s.ALARM_IS_ACTIVE
                    WHEN t.ALARM_IS_ACTIVE = TRUE AND t.ALARM_CONFIRMED_ACTIVE_UTC >= DATEADD('minute', -30, s.LOADED_AT_UTC) THEN TRUE
                    WHEN t.ALARM_IS_ACTIVE = FALSE THEN FALSE
                    ELSE NULL
                END,
                ALARM_ENDED_UTC = COALESCE(s.ALARM_ENDED_UTC, t.ALARM_ENDED_UTC),
                ALARM_LAST_POLLED_UTC = COALESCE(s.ALARM_LAST_POLLED_UTC, t.ALARM_LAST_POLLED_UTC),
                ALARM_CONFIRMED_ACTIVE_UTC = CASE
                    WHEN s.ALARM_LAST_POLLED_UTC IS NOT NULL THEN s.ALARM_CONFIRMED_ACTIVE_UTC
                    ELSE t.ALARM_CONFIRMED_ACTIVE_UTC
                END,
                LOADED_AT_UTC = s.LOADED_AT_UTC
            WHEN NOT MATCHED THEN INSERT (
                EVENT_KEY, CHAT_ID, EVENT_TIME_UTC, ENTITY_ID, SITE_CODE, EDGE_NAME,
                CAPTURED_EDGE_ID, CAPTURED_EDGE_NAME, CAPTURED_LINK_KEY,
                ALARM_ID, MONITOR_ID, MONITOR_NAME, SEVERITY, ACTOR_KIND, OPERATION,
                MODEL_ID, TOTAL_TOKENS, TOTAL_CREDITS, OBSERVE_ALERT_URL, OBSERVE_CHAT_URL,
                OBSERVE_SRE_SUMMARY, OBSERVE_SRE_OUTCOME, SUMMARY_SCOPED_TO_TARGET, ALARM_IS_ACTIVE, ALARM_ENDED_UTC,
                ALARM_LAST_POLLED_UTC, ALARM_CONFIRMED_ACTIVE_UTC, LOADED_AT_UTC
            ) VALUES (
                s.EVENT_KEY, s.CHAT_ID, s.EVENT_TIME_UTC, s.ENTITY_ID, s.SITE_CODE, s.EDGE_NAME,
                s.CAPTURED_EDGE_ID, s.CAPTURED_EDGE_NAME, s.CAPTURED_LINK_KEY,
                s.ALARM_ID, s.MONITOR_ID, s.MONITOR_NAME, s.SEVERITY, s.ACTOR_KIND, s.OPERATION,
                s.MODEL_ID, s.TOTAL_TOKENS, s.TOTAL_CREDITS, s.OBSERVE_ALERT_URL, s.OBSERVE_CHAT_URL,
                s.OBSERVE_SRE_SUMMARY, s.OBSERVE_SRE_OUTCOME,
                COALESCE(s.SUMMARY_SCOPED_TO_TARGET, FALSE),
                s.ALARM_IS_ACTIVE, s.ALARM_ENDED_UTC,
                s.ALARM_LAST_POLLED_UTC, s.ALARM_CONFIRMED_ACTIVE_UTC, s.LOADED_AT_UTC
            )
        """).collect()
    finally:
        session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()
    timings["ai_sre_total_s"] = round(time.perf_counter() - sre_t0, 3)
    return len(rows)

OPAL_CITRIX_SESSIONS_5M = """
filter not is_null(site_code) and string(site_code) != "" and lower(string(site_code)) != "unmapped"
make_table
pick_col interval_start, interval_end, collected_at, site_code, sessions_connected, sessions_without_client_ip
"""

OPAL_CITRIX_ATTEMPTS_5M = """
filter not is_null(site_code) and string(site_code) != "" and lower(string(site_code)) != "unmapped"
make_table
pick_col interval_start, interval_end, collected_at, site_code, attempts_total, attempts_succeeded, attempts_failed, attempts_timed_out_or_canceled, attempts_aborted, attempts_other, logons_measured, logon_duration_ms_sum, failure_stages, failure_categories
"""

OPAL_OBSERVE_SITE_HEALTH_30M = """
filter not is_null(site_code) and string(site_code) != "" and lower(string(site_code)) != "unmapped" and lower(string(site_code)) != "cloud"
make_table
pick_col bucket_end, site_code, source, rule_key, sub_type, state, value, baseline_value, threshold, tests, failures, baseline_ready, monitored, ready_minutes
"""

def run(session, p_end_utc=None):
    global CUSTOMER_ID, EXPORT_URL
    cfg = _load_platform_config(session)
    CUSTOMER_ID = cfg["OBSERVE_CUSTOMER_ID"]
    EXPORT_URL = f"https://{CUSTOMER_ID}.observeinc.com/v1/meta/export/query"
    ds_prom = cfg["DS_SDWAN_PROMETHEUS"]
    ds_wl = cfg["DS_WIRELESS_HEALTH"]
    ds_vlink = cfg["DS_VELO_LINK_SCORE"]
    ds_vhub = cfg["DS_VELO_PATH_SCORE"]
    ds_sw_metrics = cfg["DS_SOLARWINDS_METRICS"]
    ds_sw_logs = cfg["DS_SOLARWINDS_LOGS"]
    ds_syslog = cfg["DS_SYSLOG_ALL_LOGS"]
    ds_citrix_sess = cfg["DS_CITRIX_SESSIONS_5M"]
    ds_citrix_att = cfg["DS_CITRIX_ATTEMPTS_5M"]
    ds_site_health = cfg["DS_SITE_HEALTH_30M"]
    run_id = f"acq5m_{uuid.uuid4().hex[:12]}"
    t0 = time.perf_counter()
    now_utc = datetime.now(timezone.utc)
    now_str = _fmt_dt(now_utc)

    if p_end_utc:
        end_dt = _parse_dt(p_end_utc)
    else:
        anchor = now_utc - timedelta(seconds=60)
        end_dt = anchor.replace(second=0, microsecond=0) - timedelta(minutes=anchor.minute % 5)

    start_raw7 = end_dt - timedelta(minutes=20)
    start_eq = end_dt - timedelta(minutes=20)
    keep_eq_after = end_dt - timedelta(minutes=10)
    start_hb = end_dt - timedelta(minutes=10)
    start_wl = end_dt - timedelta(minutes=60)
    start_velo = end_dt - timedelta(minutes=15)
    start_sw = end_dt - timedelta(minutes=15)
    start_sw_ev = end_dt - timedelta(minutes=20)
    start_syslog = end_dt - timedelta(minutes=15)
    start_citrix_sess = end_dt - timedelta(minutes=30)
    start_citrix_att = end_dt - timedelta(minutes=120)
    start_site_health = end_dt - timedelta(minutes=180)

    auth = _auth_header()
    timings = {}
    stream_issues = []
    counts = {
        "raw7": 0, "edge_qual": 0, "hb": 0, "wireless": 0,
        "velo_link": 0, "velo_hub": 0, "sw_node": 0,
        "sw_iface_site": 0, "sw_events": 0, "syslog_site": 0,
        "citrix_sessions": 0, "citrix_attempts": 0, "site_health": 0,
        "ai_sre": 0,
    }

    try:
        with ThreadPoolExecutor(max_workers=13) as pool:
            f_raw7 = pool.submit(_fetch_observe_checked, auth, ds_prom, OPAL_RAW7, start_raw7, end_dt, 450000)
            f_eq = pool.submit(_fetch_observe_checked, auth, ds_prom, OPAL_EDGE_QUAL, keep_eq_after, end_dt, 100000, 300, 15, "bucket_end_utc")
            f_hb = pool.submit(_fetch_observe_checked, auth, ds_prom, OPAL_HB, start_hb, end_dt, 100000, 300, 0, "bucket_end_utc")
            f_wl = pool.submit(_fetch_observe_checked, auth, ds_wl, OPAL_WIRELESS, start_wl, end_dt, 100000, 300, 0, "bucket_end_utc")
            f_vlink = pool.submit(_fetch_observe_checked, auth, ds_vlink, OPAL_VELO_LINK, start_velo, end_dt, 100000)
            f_vhub = pool.submit(_fetch_observe_checked, auth, ds_vhub, OPAL_VELO_HUB, start_velo, end_dt, 150000)
            f_sw_node = pool.submit(_fetch_observe_checked, auth, ds_sw_metrics, OPAL_SW_NODE_5M, start_sw, end_dt, 50000, 300, 0, "bucket_end_utc")
            f_sw_iface = pool.submit(_fetch_observe_checked, auth, ds_sw_metrics, OPAL_SW_IFACE_SITE_5M, start_sw, end_dt, 25000, 300, 0, "bucket_end_utc")
            f_sw_ev = pool.submit(_fetch_observe_checked, auth, ds_sw_logs, OPAL_SW_EVENTS_5M, start_sw_ev, end_dt, 25000)
            f_syslog = pool.submit(_fetch_observe_checked, auth, ds_syslog, OPAL_SYSLOG_SITE_5M, start_syslog, end_dt, 25000, 300, 0, "bucket_end_utc")
            f_citrix_sess = pool.submit(_fetch_observe_checked, auth, ds_citrix_sess, OPAL_CITRIX_SESSIONS_5M, start_citrix_sess, end_dt, 50000)
            f_citrix_att = pool.submit(_fetch_observe_checked, auth, ds_citrix_att, OPAL_CITRIX_ATTEMPTS_5M, start_citrix_att, end_dt, 50000)
            f_site_health = pool.submit(_fetch_observe_checked, auth, ds_site_health, OPAL_OBSERVE_SITE_HEALTH_30M, start_site_health, end_dt, 100000)

            raw7_recs, timings["raw7_s"], raw7_trunc = f_raw7.result()
            if raw7_trunc:
                timings["raw7_truncated"] = True
                stream_issues.append("raw7:truncated")
            eq_recs, timings["edge_qual_s"], eq_trunc = f_eq.result()
            if eq_trunc:
                timings["edge_qual_truncated"] = True
                stream_issues.append("edge_qual:truncated")
            hb_recs, timings["hb_s"], hb_trunc = f_hb.result()
            if hb_trunc:
                timings["hb_truncated"] = True
                stream_issues.append("hb:truncated")
            wl_recs, timings["wireless_s"], wl_trunc = f_wl.result()
            if wl_trunc:
                timings["wireless_truncated"] = True
                stream_issues.append("wireless:truncated")

            try:
                vlink_recs, timings["velo_link_s"], vlink_trunc = f_vlink.result()
                if vlink_trunc:
                    timings["velo_link_truncated"] = True
                    stream_issues.append("velo_link:truncated")
            except Exception as exc:
                vlink_recs, timings["velo_link_err"] = [], str(exc)[:180]
                stream_issues.append(f"velo_link:{str(exc)[:120]}")
            try:
                vhub_recs, timings["velo_hub_s"], vhub_trunc = f_vhub.result()
                if vhub_trunc:
                    timings["velo_hub_truncated"] = True
                    stream_issues.append("velo_hub:truncated")
            except Exception as exc:
                vhub_recs, timings["velo_hub_err"] = [], str(exc)[:180]
                stream_issues.append(f"velo_hub:{str(exc)[:120]}")
            try:
                sw_node_recs, timings["sw_node_s"], sw_node_trunc = f_sw_node.result()
                if sw_node_trunc:
                    timings["sw_node_truncated"] = True
                    stream_issues.append("sw_node:truncated")
            except Exception as exc:
                sw_node_recs, timings["sw_node_err"] = [], str(exc)[:180]
                stream_issues.append(f"sw_node:{str(exc)[:120]}")
            try:
                sw_iface_recs, timings["sw_iface_s"], sw_iface_trunc = f_sw_iface.result()
                if sw_iface_trunc:
                    timings["sw_iface_truncated"] = True
                    stream_issues.append("sw_iface:truncated")
            except Exception as exc:
                sw_iface_recs, timings["sw_iface_err"] = [], str(exc)[:180]
                stream_issues.append(f"sw_iface:{str(exc)[:120]}")
            try:
                sw_ev_recs, timings["sw_ev_s"], sw_ev_trunc = f_sw_ev.result()
                if sw_ev_trunc:
                    timings["sw_ev_truncated"] = True
                    stream_issues.append("sw_ev:truncated")
            except Exception as exc:
                sw_ev_recs, timings["sw_ev_err"] = [], str(exc)[:180]
                stream_issues.append(f"sw_ev:{str(exc)[:120]}")
            try:
                syslog_recs, timings["syslog_s"], syslog_trunc = f_syslog.result()
                if syslog_trunc:
                    timings["syslog_truncated"] = True
                    stream_issues.append("syslog:truncated")
            except Exception as exc:
                syslog_recs, timings["syslog_err"] = [], str(exc)[:180]
                stream_issues.append(f"syslog:{str(exc)[:120]}")
            try:
                citrix_sess_recs, timings["citrix_sessions_s"], cs_trunc = f_citrix_sess.result()
                if cs_trunc:
                    timings["citrix_sessions_truncated"] = True
                    stream_issues.append("citrix_sessions:truncated")
            except Exception as exc:
                citrix_sess_recs, timings["citrix_sessions_err"] = [], str(exc)[:180]
                stream_issues.append(f"citrix_sessions:{str(exc)[:120]}")
            try:
                citrix_att_recs, timings["citrix_attempts_s"], ca_trunc = f_citrix_att.result()
                if ca_trunc:
                    timings["citrix_attempts_truncated"] = True
                    stream_issues.append("citrix_attempts:truncated")
            except Exception as exc:
                citrix_att_recs, timings["citrix_attempts_err"] = [], str(exc)[:180]
                stream_issues.append(f"citrix_attempts:{str(exc)[:120]}")
            try:
                site_health_recs, timings["site_health_s"], sh_trunc = f_site_health.result()
                if sh_trunc:
                    timings["site_health_truncated"] = True
                    stream_issues.append("site_health:truncated")
            except Exception as exc:
                site_health_recs, timings["site_health_err"] = [], str(exc)[:180]
                stream_issues.append(f"site_health:{str(exc)[:120]}")

        t_merge0 = time.perf_counter()
        modified_ticks = []
        raw7_rows = []
        for r in raw7_recs:
            ev_dt = _parse_dt(r.get("event_time_utc"))
            lid = r.get("logical_id")
            met = r.get("metric")
            if ev_dt is None or not lid or not met:
                continue
            be_dt = _bucket_end_5m(ev_dt)
            modified_ticks.append(be_dt)
            ljson = str(r.get("labels_json") or "")
            raw7_rows.append({
                "EVENT_TIME_UTC": _fmt_dt(ev_dt),
                "BUCKET_END_UTC": _fmt_dt(be_dt),
                "METRIC": str(met),
                "VALUE": _flt(r.get("value")),
                "LOGICAL_ID": str(lid),
                "EDGE_NAME": (str(r.get("edge_name")) if r.get("edge_name") is not None else None),
                "LINK_NAME": (str(r.get("link_name")) if r.get("link_name") is not None else None),
                "LINK_STATE": (str(r.get("link_state")).strip().lower() if r.get("link_state") is not None and str(r.get("link_state")).strip() else None),
                "LABELS_HASH": hashlib.sha256(ljson.encode("utf-8")).hexdigest(),
                "INGESTED_AT_UTC": now_str,
            })

        if raw7_rows:
            tmp = f"STG_RAW7_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                EVENT_TIME_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), METRIC VARCHAR(64),
                VALUE FLOAT, LOGICAL_ID VARCHAR(256), EDGE_NAME VARCHAR(512),
                LINK_NAME VARCHAR(512), LINK_STATE VARCHAR(32), LABELS_HASH VARCHAR(64), INGESTED_AT_UTC VARCHAR(64)
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(raw7_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_RAW_LINK_7M t
                    USING (
                        SELECT TRY_TO_TIMESTAMP_NTZ(EVENT_TIME_UTC) AS EVENT_TIME_UTC,
                               TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                               METRIC, VALUE, LOGICAL_ID, EDGE_NAME, LINK_NAME, LINK_STATE, LABELS_HASH,
                               TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                        FROM {tmp}
                        QUALIFY ROW_NUMBER() OVER (PARTITION BY EVENT_TIME_UTC, METRIC, LOGICAL_ID, LABELS_HASH ORDER BY INGESTED_AT_UTC DESC) = 1
                    ) s
                    ON t.BUCKET_END_UTC >= TRY_TO_TIMESTAMP_NTZ('{_fmt_dt(start_raw7)}')
                       AND t.EVENT_TIME_UTC = s.EVENT_TIME_UTC
                       AND t.METRIC = s.METRIC
                       AND t.LOGICAL_ID = s.LOGICAL_ID
                       AND t.LABELS_HASH = s.LABELS_HASH
                    WHEN MATCHED THEN UPDATE SET
                        VALUE = s.VALUE, EDGE_NAME = s.EDGE_NAME, LINK_NAME = s.LINK_NAME,
                        LINK_STATE = s.LINK_STATE, INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        EVENT_TIME_UTC, BUCKET_END_UTC, METRIC, VALUE, LOGICAL_ID,
                        EDGE_NAME, LINK_NAME, LINK_STATE, LABELS_HASH, INGESTED_AT_UTC
                    ) VALUES (
                        s.EVENT_TIME_UTC, s.BUCKET_END_UTC, s.METRIC, s.VALUE, s.LOGICAL_ID,
                        s.EDGE_NAME, s.LINK_NAME, s.LINK_STATE, s.LABELS_HASH, s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["raw7"] = len(raw7_rows)
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()


        eq_rows = []
        for r in eq_recs:
            bs_dt = _parse_dt(r.get("bucket_start_utc"))
            be_dt = _parse_dt(r.get("bucket_end_utc"))
            lid = r.get("logical_id")
            direction = r.get("direction")
            if bs_dt is None or be_dt is None or not lid or not direction:
                continue
            if be_dt <= keep_eq_after:
                continue
            modified_ticks.append(be_dt)
            eq_rows.append({
                "BUCKET_START_UTC": _fmt_dt(bs_dt),
                "BUCKET_END_UTC": _fmt_dt(be_dt),
                "LOGICAL_ID": str(lid),
                "DIRECTION": str(direction),
                "N_LATENCY_SAMPLES": _int(r.get("n_latency_samples")) or 0,
                "AVG_LATENCY_MS": _flt(r.get("avg_latency_ms")),
                "N_JITTER_SAMPLES": _int(r.get("n_jitter_samples")) or 0,
                "AVG_JITTER_MS": _flt(r.get("avg_jitter_ms")),
                "N_LOSS_SAMPLES": _int(r.get("n_loss_samples")) or 0,
                "LOST_PKTS_SUM": _flt(r.get("lost_pkts_total")),
                "TOTAL_PKTS_SUM": _flt(r.get("total_pkts_total")),
                "LOSS_PCT": _flt(r.get("loss_pct")),
                "INGESTED_AT_UTC": now_str,
            })

        if eq_rows:
            tmp = f"STG_EQ_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), LOGICAL_ID VARCHAR(256),
                DIRECTION VARCHAR(4), N_LATENCY_SAMPLES NUMBER(10,0), AVG_LATENCY_MS FLOAT,
                N_JITTER_SAMPLES NUMBER(10,0), AVG_JITTER_MS FLOAT,
                N_LOSS_SAMPLES NUMBER(10,0), LOST_PKTS_SUM FLOAT, TOTAL_PKTS_SUM FLOAT, LOSS_PCT FLOAT,
                INGESTED_AT_UTC VARCHAR(64)
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(eq_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_RAW_EDGE_QUALITY_5M t
                    USING (
                        SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                               TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                               LOGICAL_ID, DIRECTION, N_LATENCY_SAMPLES, AVG_LATENCY_MS,
                               N_JITTER_SAMPLES, AVG_JITTER_MS, N_LOSS_SAMPLES, LOST_PKTS_SUM,
                               TOTAL_PKTS_SUM, LOSS_PCT,
                               TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                        FROM {tmp}
                        QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, LOGICAL_ID, DIRECTION ORDER BY INGESTED_AT_UTC DESC) = 1
                    ) s
                    ON t.BUCKET_END_UTC >= TRY_TO_TIMESTAMP_NTZ('{_fmt_dt(keep_eq_after)}')
                       AND t.BUCKET_END_UTC = s.BUCKET_END_UTC
                       AND t.LOGICAL_ID = s.LOGICAL_ID
                       AND t.DIRECTION = s.DIRECTION
                    WHEN MATCHED THEN UPDATE SET
                        BUCKET_START_UTC = s.BUCKET_START_UTC, N_LATENCY_SAMPLES = s.N_LATENCY_SAMPLES,
                        AVG_LATENCY_MS = s.AVG_LATENCY_MS, N_JITTER_SAMPLES = s.N_JITTER_SAMPLES,
                        AVG_JITTER_MS = s.AVG_JITTER_MS, N_LOSS_SAMPLES = s.N_LOSS_SAMPLES,
                        LOST_PKTS_SUM = s.LOST_PKTS_SUM, TOTAL_PKTS_SUM = s.TOTAL_PKTS_SUM,
                        LOSS_PCT = s.LOSS_PCT, INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        BUCKET_START_UTC, BUCKET_END_UTC, LOGICAL_ID, DIRECTION,
                        N_LATENCY_SAMPLES, AVG_LATENCY_MS, N_JITTER_SAMPLES, AVG_JITTER_MS,
                        N_LOSS_SAMPLES, LOST_PKTS_SUM, TOTAL_PKTS_SUM, LOSS_PCT, INGESTED_AT_UTC
                    ) VALUES (
                        s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.LOGICAL_ID, s.DIRECTION,
                        s.N_LATENCY_SAMPLES, s.AVG_LATENCY_MS, s.N_JITTER_SAMPLES, s.AVG_JITTER_MS,
                        s.N_LOSS_SAMPLES, s.LOST_PKTS_SUM, s.TOTAL_PKTS_SUM, s.LOSS_PCT, s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["edge_qual"] = len(eq_rows)
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()


        hb_rows = []
        for r in hb_recs:
            bs_dt = _parse_dt(r.get("bucket_start_utc"))
            be_dt = _parse_dt(r.get("bucket_end_utc"))
            lid = r.get("logical_id")
            if bs_dt is None or be_dt is None or not lid:
                continue
            modified_ticks.append(be_dt)
            hb_rows.append({
                "BUCKET_START_UTC": _fmt_dt(bs_dt),
                "BUCKET_END_UTC": _fmt_dt(be_dt),
                "LOGICAL_ID": str(lid),
                "N_SUCCESS_POLLS": _int(r.get("n_success_polls")) or 0,
                "N_NULL_PLACEHOLDER_ROWS": _int(r.get("n_null_placeholder_rows")) or 0,
                "BUCKET_LAST_SUCCESS_TS_UTC": _fmt_dt(_parse_dt(r.get("bucket_last_success_ts_utc"))),
                "BUCKET_LAST_POLL_TS_UTC": _fmt_dt(_parse_dt(r.get("bucket_last_poll_ts_utc"))),
                "INGESTED_AT_UTC": now_str,
            })

        if hb_rows:
            tmp = f"STG_HB_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), LOGICAL_ID VARCHAR(256),
                N_SUCCESS_POLLS NUMBER(10,0), N_NULL_PLACEHOLDER_ROWS NUMBER(10,0),
                BUCKET_LAST_SUCCESS_TS_UTC VARCHAR(64), BUCKET_LAST_POLL_TS_UTC VARCHAR(64),
                INGESTED_AT_UTC VARCHAR(64)
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(hb_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_RAW_EDGE_HEARTBEAT_5M t
                    USING (
                        SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                               TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                               LOGICAL_ID, N_SUCCESS_POLLS, N_NULL_PLACEHOLDER_ROWS,
                               TRY_TO_TIMESTAMP_NTZ(BUCKET_LAST_SUCCESS_TS_UTC) AS BUCKET_LAST_SUCCESS_TS_UTC,
                               TRY_TO_TIMESTAMP_NTZ(BUCKET_LAST_POLL_TS_UTC) AS BUCKET_LAST_POLL_TS_UTC,
                               TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                        FROM {tmp}
                        QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, LOGICAL_ID ORDER BY INGESTED_AT_UTC DESC) = 1
                    ) s
                    ON t.BUCKET_END_UTC >= TRY_TO_TIMESTAMP_NTZ('{_fmt_dt(start_hb)}')
                       AND t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.LOGICAL_ID = s.LOGICAL_ID
                    WHEN MATCHED THEN UPDATE SET
                        BUCKET_START_UTC = s.BUCKET_START_UTC, N_SUCCESS_POLLS = s.N_SUCCESS_POLLS,
                        N_NULL_PLACEHOLDER_ROWS = s.N_NULL_PLACEHOLDER_ROWS,
                        BUCKET_LAST_SUCCESS_TS_UTC = s.BUCKET_LAST_SUCCESS_TS_UTC,
                        BUCKET_LAST_POLL_TS_UTC = s.BUCKET_LAST_POLL_TS_UTC,
                        INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        BUCKET_START_UTC, BUCKET_END_UTC, LOGICAL_ID, N_SUCCESS_POLLS,
                        N_NULL_PLACEHOLDER_ROWS, BUCKET_LAST_SUCCESS_TS_UTC, BUCKET_LAST_POLL_TS_UTC,
                        INGESTED_AT_UTC
                    ) VALUES (
                        s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.LOGICAL_ID, s.N_SUCCESS_POLLS,
                        s.N_NULL_PLACEHOLDER_ROWS, s.BUCKET_LAST_SUCCESS_TS_UTC, s.BUCKET_LAST_POLL_TS_UTC,
                        s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["hb"] = len(hb_rows)
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()


        wl_rows = []
        for r in wl_recs:
            bs_dt = _parse_dt(r.get("bucket_start_utc"))
            be_dt = _parse_dt(r.get("bucket_end_utc"))
            sid = r.get("site_id")
            sc = r.get("site_code")
            if bs_dt is None or be_dt is None or not sid or not sc:
                continue
            modified_ticks.append(be_dt)
            wl_rows.append({
                "BUCKET_START_UTC": _fmt_dt(bs_dt),
                "BUCKET_END_UTC": _fmt_dt(be_dt),
                "SITE_ID": str(sid),
                "SITE_CODE": str(sc).strip().upper(),
                "N_SITE_SAMPLES": _int(r.get("n_site_samples")) or 0,
                "AP_DEVICE_COUNT": _int(r.get("ap_device_count")),
                "AP_DEVICE_GOOD_HEALTH_COUNT": _int(r.get("ap_device_good_health_count")),
                "CLIENT_COUNT": _int(r.get("client_count")),
                "CLIENT_HEALTH_GOOD_COUNT": _int(r.get("client_health_good_count")),
                "CLIENT_HEALTH_PCT": _flt(r.get("client_health_pct")),
                "WIRELESS_CLIENT_COUNT": _int(r.get("wireless_client_count")),
                "WIRELESS_CLIENT_GOOD_HEALTH_COUNT": _int(r.get("wireless_client_good_health_count")),
                "WIRELESS_CLIENT_HEALTH_PCT": _flt(r.get("wireless_client_health_pct")),
                "CLIENT_DATA_USAGE_BYTES": _int(r.get("client_data_usage_bytes")),
                "NETWORK_DEVICE_COUNT": _int(r.get("network_device_count")),
                "NETWORK_DEVICE_GOOD_HEALTH_COUNT": _int(r.get("network_device_good_health_count")),
                "ISSUE_COUNT": _int(r.get("issue_count")),
                "P1_ISSUE_COUNT": _int(r.get("p1_issue_count")),
                "P2_ISSUE_COUNT": _int(r.get("p2_issue_count")),
                "SOURCE_HIERARCHY": (str(r.get("source_hierarchy")) if r.get("source_hierarchy") is not None else ""),
                "SOURCE_SITE_TYPE": (str(r.get("source_site_type")) if r.get("source_site_type") is not None else None),
                "INGESTED_AT_UTC": now_str,
            })

        if wl_rows:
            tmp = f"STG_WL_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64),
                SITE_ID VARCHAR(64), SITE_CODE VARCHAR(64), N_SITE_SAMPLES NUMBER(10,0),
                AP_DEVICE_COUNT NUMBER(10,0), AP_DEVICE_GOOD_HEALTH_COUNT NUMBER(10,0),
                CLIENT_COUNT NUMBER(10,0), CLIENT_HEALTH_GOOD_COUNT NUMBER(10,0), CLIENT_HEALTH_PCT FLOAT,
                WIRELESS_CLIENT_COUNT NUMBER(10,0), WIRELESS_CLIENT_GOOD_HEALTH_COUNT NUMBER(10,0),
                WIRELESS_CLIENT_HEALTH_PCT FLOAT, CLIENT_DATA_USAGE_BYTES NUMBER(20,0),
                NETWORK_DEVICE_COUNT NUMBER(10,0), NETWORK_DEVICE_GOOD_HEALTH_COUNT NUMBER(10,0),
                ISSUE_COUNT NUMBER(10,0), P1_ISSUE_COUNT NUMBER(10,0), P2_ISSUE_COUNT NUMBER(10,0),
                SOURCE_HIERARCHY VARCHAR(1024), SOURCE_SITE_TYPE VARCHAR(128), INGESTED_AT_UTC VARCHAR(64)
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(wl_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_RAW_WIRELESS_5M t
                    USING (
                        SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                               TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                               SITE_ID, SITE_CODE, N_SITE_SAMPLES, AP_DEVICE_COUNT, AP_DEVICE_GOOD_HEALTH_COUNT,
                               CLIENT_COUNT, CLIENT_HEALTH_GOOD_COUNT, CLIENT_HEALTH_PCT,
                               WIRELESS_CLIENT_COUNT, WIRELESS_CLIENT_GOOD_HEALTH_COUNT, WIRELESS_CLIENT_HEALTH_PCT,
                               CLIENT_DATA_USAGE_BYTES, NETWORK_DEVICE_COUNT, NETWORK_DEVICE_GOOD_HEALTH_COUNT,
                               ISSUE_COUNT, P1_ISSUE_COUNT, P2_ISSUE_COUNT, SOURCE_HIERARCHY, SOURCE_SITE_TYPE,
                               TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                        FROM {tmp}
                        QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, SITE_ID ORDER BY INGESTED_AT_UTC DESC) = 1
                    ) s
                    ON t.BUCKET_END_UTC >= TRY_TO_TIMESTAMP_NTZ('{_fmt_dt(start_wl)}')
                       AND t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.SITE_ID = s.SITE_ID
                    WHEN MATCHED THEN UPDATE SET
                        BUCKET_START_UTC = s.BUCKET_START_UTC, SITE_CODE = s.SITE_CODE,
                        N_SITE_SAMPLES = s.N_SITE_SAMPLES, AP_DEVICE_COUNT = s.AP_DEVICE_COUNT,
                        AP_DEVICE_GOOD_HEALTH_COUNT = s.AP_DEVICE_GOOD_HEALTH_COUNT,
                        CLIENT_COUNT = s.CLIENT_COUNT, CLIENT_HEALTH_GOOD_COUNT = s.CLIENT_HEALTH_GOOD_COUNT,
                        CLIENT_HEALTH_PCT = s.CLIENT_HEALTH_PCT,
                        WIRELESS_CLIENT_COUNT = s.WIRELESS_CLIENT_COUNT,
                        WIRELESS_CLIENT_GOOD_HEALTH_COUNT = s.WIRELESS_CLIENT_GOOD_HEALTH_COUNT,
                        WIRELESS_CLIENT_HEALTH_PCT = s.WIRELESS_CLIENT_HEALTH_PCT,
                        CLIENT_DATA_USAGE_BYTES = s.CLIENT_DATA_USAGE_BYTES,
                        NETWORK_DEVICE_COUNT = s.NETWORK_DEVICE_COUNT,
                        NETWORK_DEVICE_GOOD_HEALTH_COUNT = s.NETWORK_DEVICE_GOOD_HEALTH_COUNT,
                        ISSUE_COUNT = s.ISSUE_COUNT, P1_ISSUE_COUNT = s.P1_ISSUE_COUNT,
                        P2_ISSUE_COUNT = s.P2_ISSUE_COUNT, SOURCE_HIERARCHY = s.SOURCE_HIERARCHY,
                        SOURCE_SITE_TYPE = s.SOURCE_SITE_TYPE, INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        BUCKET_START_UTC, BUCKET_END_UTC, SITE_ID, SITE_CODE, N_SITE_SAMPLES,
                        AP_DEVICE_COUNT, AP_DEVICE_GOOD_HEALTH_COUNT, CLIENT_COUNT, CLIENT_HEALTH_GOOD_COUNT,
                        CLIENT_HEALTH_PCT, WIRELESS_CLIENT_COUNT, WIRELESS_CLIENT_GOOD_HEALTH_COUNT,
                        WIRELESS_CLIENT_HEALTH_PCT, CLIENT_DATA_USAGE_BYTES, NETWORK_DEVICE_COUNT,
                        NETWORK_DEVICE_GOOD_HEALTH_COUNT, ISSUE_COUNT, P1_ISSUE_COUNT, P2_ISSUE_COUNT,
                        SOURCE_HIERARCHY, SOURCE_SITE_TYPE, INGESTED_AT_UTC
                    ) VALUES (
                        s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.SITE_ID, s.SITE_CODE, s.N_SITE_SAMPLES,
                        s.AP_DEVICE_COUNT, s.AP_DEVICE_GOOD_HEALTH_COUNT, s.CLIENT_COUNT, s.CLIENT_HEALTH_GOOD_COUNT,
                        s.CLIENT_HEALTH_PCT, s.WIRELESS_CLIENT_COUNT, s.WIRELESS_CLIENT_GOOD_HEALTH_COUNT,
                        s.WIRELESS_CLIENT_HEALTH_PCT, s.CLIENT_DATA_USAGE_BYTES, s.NETWORK_DEVICE_COUNT,
                        s.NETWORK_DEVICE_GOOD_HEALTH_COUNT, s.ISSUE_COUNT, s.P1_ISSUE_COUNT, s.P2_ISSUE_COUNT,
                        s.SOURCE_HIERARCHY, s.SOURCE_SITE_TYPE, s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["wireless"] = len(wl_rows)
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()


        vlink_rows = []
        for r in vlink_recs:
            be_dt = _parse_dt(r.get("bucket_end_utc"))
            lid = r.get("logical_id")
            lnk = r.get("link_name")
            if be_dt is None or not lid or not lnk:
                continue
            vo, vi, tx = _flt(r.get("voice_score")), _flt(r.get("video_score")), _flt(r.get("tx_score"))
            vals = [x for x in (vo, vi, tx) if x is not None]
            vlink_rows.append({
                "BUCKET_END_UTC": _fmt_dt(be_dt),
                "EDGE_ID": str(lid),
                "EDGE_NAME": (str(r.get("edge_name")) if r.get("edge_name") is not None else None),
                "LINK_ID": str(lnk),
                "VOICE_SCORE": vo,
                "VIDEO_SCORE": vi,
                "TX_SCORE": tx,
                "VELO_SCORE": (round(sum(vals) / len(vals), 2) if vals else None),
                "N_SAMPLES": _int(r.get("n_samples")) or 0,
                "INGESTED_AT_UTC": now_str,
            })

        if vlink_rows:
            tmp = f"STG_VLNK_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                BUCKET_END_UTC VARCHAR(64), EDGE_ID VARCHAR(256), EDGE_NAME VARCHAR(512),
                LINK_ID VARCHAR(512), VOICE_SCORE FLOAT, VIDEO_SCORE FLOAT, TX_SCORE FLOAT,
                VELO_SCORE FLOAT, N_SAMPLES NUMBER(10,0), INGESTED_AT_UTC VARCHAR(64)
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(vlink_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_VELO_LINK_SCORE_5M t
                    USING (
                        SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                               EDGE_ID, EDGE_NAME, LINK_ID, VOICE_SCORE, VIDEO_SCORE, TX_SCORE,
                               VELO_SCORE, N_SAMPLES, TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                        FROM {tmp}
                        QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, EDGE_ID, LINK_ID ORDER BY INGESTED_AT_UTC DESC) = 1
                    ) s
                    ON t.BUCKET_END_UTC >= TRY_TO_TIMESTAMP_NTZ('{_fmt_dt(start_velo)}')
                       AND t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.EDGE_ID = s.EDGE_ID AND t.LINK_ID = s.LINK_ID
                    WHEN MATCHED THEN UPDATE SET
                        EDGE_NAME = s.EDGE_NAME, VOICE_SCORE = s.VOICE_SCORE, VIDEO_SCORE = s.VIDEO_SCORE,
                        TX_SCORE = s.TX_SCORE, VELO_SCORE = s.VELO_SCORE, N_SAMPLES = s.N_SAMPLES,
                        INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        BUCKET_END_UTC, EDGE_ID, EDGE_NAME, LINK_ID, VOICE_SCORE, VIDEO_SCORE,
                        TX_SCORE, VELO_SCORE, N_SAMPLES, INGESTED_AT_UTC
                    ) VALUES (
                        s.BUCKET_END_UTC, s.EDGE_ID, s.EDGE_NAME, s.LINK_ID, s.VOICE_SCORE, s.VIDEO_SCORE,
                        s.TX_SCORE, s.VELO_SCORE, s.N_SAMPLES, s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["velo_link"] = len(vlink_rows)
            except Exception as exc:
                timings["velo_link_merge_err"] = str(exc)[:180]
                stream_issues.append(f"velo_link_merge:{str(exc)[:120]}")
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        vhub_rows = []
        for r in vhub_recs:
            be_dt = _parse_dt(r.get("bucket_end_utc"))
            lid = r.get("logical_id")
            peer = r.get("peer_name")
            if be_dt is None or not lid or not peer:
                continue
            pstr = str(peer).strip()
            is_hub = pstr.lower().startswith("vcg") or ("-" not in pstr)
            if not is_hub:
                continue
            vo, vi, tx = _flt(r.get("voice_score")), _flt(r.get("video_score")), _flt(r.get("tx_score"))
            vals = [x for x in (vo, vi, tx) if x is not None]
            vhub_rows.append({
                "BUCKET_END_UTC": _fmt_dt(be_dt),
                "EDGE_ID": str(lid),
                "EDGE_NAME": (str(r.get("edge_name")) if r.get("edge_name") is not None else None),
                "PEER_NAME": pstr,
                "IS_HUB_CLUSTER": True,
                "VOICE_SCORE": vo,
                "VIDEO_SCORE": vi,
                "TX_SCORE": tx,
                "VELO_SCORE": (round(sum(vals) / len(vals), 2) if vals else None),
                "N_SAMPLES": _int(r.get("n_samples")) or 0,
                "INGESTED_AT_UTC": now_str,
            })

        if vhub_rows:
            tmp = f"STG_VHUB_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                BUCKET_END_UTC VARCHAR(64), EDGE_ID VARCHAR(256), EDGE_NAME VARCHAR(512),
                PEER_NAME VARCHAR(256), IS_HUB_CLUSTER BOOLEAN, VOICE_SCORE FLOAT, VIDEO_SCORE FLOAT,
                TX_SCORE FLOAT, VELO_SCORE FLOAT, N_SAMPLES NUMBER(10,0), INGESTED_AT_UTC VARCHAR(64)
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(vhub_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_VELO_HUB_SCORE_5M t
                    USING (
                        SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                               EDGE_ID, EDGE_NAME, PEER_NAME, IS_HUB_CLUSTER, VOICE_SCORE, VIDEO_SCORE,
                               TX_SCORE, VELO_SCORE, N_SAMPLES, TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                        FROM {tmp}
                        QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, EDGE_ID, PEER_NAME ORDER BY INGESTED_AT_UTC DESC) = 1
                    ) s
                    ON t.BUCKET_END_UTC >= TRY_TO_TIMESTAMP_NTZ('{_fmt_dt(start_velo)}')
                       AND t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.EDGE_ID = s.EDGE_ID AND t.PEER_NAME = s.PEER_NAME
                    WHEN MATCHED THEN UPDATE SET
                        EDGE_NAME = s.EDGE_NAME, IS_HUB_CLUSTER = s.IS_HUB_CLUSTER,
                        VOICE_SCORE = s.VOICE_SCORE, VIDEO_SCORE = s.VIDEO_SCORE,
                        TX_SCORE = s.TX_SCORE, VELO_SCORE = s.VELO_SCORE, N_SAMPLES = s.N_SAMPLES,
                        INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        BUCKET_END_UTC, EDGE_ID, EDGE_NAME, PEER_NAME, IS_HUB_CLUSTER, VOICE_SCORE, VIDEO_SCORE,
                        TX_SCORE, VELO_SCORE, N_SAMPLES, INGESTED_AT_UTC
                    ) VALUES (
                        s.BUCKET_END_UTC, s.EDGE_ID, s.EDGE_NAME, s.PEER_NAME, s.IS_HUB_CLUSTER, s.VOICE_SCORE, s.VIDEO_SCORE,
                        s.TX_SCORE, s.VELO_SCORE, s.N_SAMPLES, s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["velo_hub"] = len(vhub_rows)
            except Exception as exc:
                timings["velo_hub_merge_err"] = str(exc)[:180]
                stream_issues.append(f"velo_hub_merge:{str(exc)[:120]}")
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        sw_node_rows = []
        for r in sw_node_recs:
            bs_dt = _parse_dt(r.get("bucket_start_utc"))
            be_dt = _parse_dt(r.get("bucket_end_utc"))
            nid = _int(r.get("node_id"))
            if bs_dt is None or be_dt is None or nid is None:
                continue
            sc = _clean_site_code(r.get("site_code"), r.get("node_facility"), r.get("node_caption"))
            sw_node_rows.append({
                "BUCKET_START_UTC": _fmt_dt(bs_dt),
                "BUCKET_END_UTC": _fmt_dt(be_dt),
                "NODE_ID": nid,
                "SITE_CODE": sc,
                "NODE_CAPTION": _sanitize_sw_text(r.get("node_caption"), 512),
                "NODE_IP": _sanitize_sw_text(r.get("node_ip"), 64),
                "NODE_FACILITY": _sanitize_sw_text(r.get("node_facility"), 512),
                "NODE_VENDOR": _sanitize_sw_text(r.get("node_vendor"), 256),
                "NODE_PLATFORM": _sanitize_sw_text(r.get("node_platform"), 128),
                "NODE_TIER": _sanitize_sw_text(r.get("node_tier"), 64),
                "NODE_UP": _flt(r.get("node_up")),
                "NODE_STATUS": _int(r.get("node_status")),
                "UNMANAGED": _to_bool(r.get("unmanaged")),
                "RESPONSE_TIME_MS": _flt(r.get("response_time_ms")),
                "PACKET_LOSS_PCT": _flt(r.get("packet_loss_pct")),
                "CPU_LOAD_PCT": _flt(r.get("cpu_load_pct")),
                "MEMORY_USED_PCT": _flt(r.get("memory_used_pct")),
                "UPTIME_SECONDS": _flt(r.get("uptime_seconds")),
                "INGESTED_AT_UTC": now_str,
            })

        if sw_node_rows:
            tmp = f"STG_SW_NODE_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), NODE_ID NUMBER(18,0),
                SITE_CODE VARCHAR(64), NODE_CAPTION VARCHAR(512), NODE_IP VARCHAR(64),
                NODE_FACILITY VARCHAR(512), NODE_VENDOR VARCHAR(256), NODE_PLATFORM VARCHAR(128),
                NODE_TIER VARCHAR(64), NODE_UP FLOAT, NODE_STATUS NUMBER(10,0), UNMANAGED BOOLEAN,
                RESPONSE_TIME_MS FLOAT, PACKET_LOSS_PCT FLOAT, CPU_LOAD_PCT FLOAT,
                MEMORY_USED_PCT FLOAT, UPTIME_SECONDS FLOAT, INGESTED_AT_UTC VARCHAR(64)
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(sw_node_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_RAW_SW_NODE_5M t
                    USING (
                        SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                               TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                               NODE_ID, SITE_CODE, NODE_CAPTION, NODE_IP, NODE_FACILITY,
                               NODE_VENDOR, NODE_PLATFORM, NODE_TIER, NODE_UP, NODE_STATUS,
                               UNMANAGED, RESPONSE_TIME_MS, PACKET_LOSS_PCT, CPU_LOAD_PCT,
                               MEMORY_USED_PCT, UPTIME_SECONDS,
                               TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                        FROM {tmp}
                        QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, NODE_ID ORDER BY INGESTED_AT_UTC DESC) = 1
                    ) s
                    ON t.BUCKET_END_UTC >= TRY_TO_TIMESTAMP_NTZ('{_fmt_dt(start_sw)}')
                       AND t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.NODE_ID = s.NODE_ID
                    WHEN MATCHED THEN UPDATE SET
                        BUCKET_START_UTC = s.BUCKET_START_UTC, SITE_CODE = s.SITE_CODE,
                        NODE_CAPTION = s.NODE_CAPTION, NODE_IP = s.NODE_IP, NODE_FACILITY = s.NODE_FACILITY,
                        NODE_VENDOR = s.NODE_VENDOR, NODE_PLATFORM = s.NODE_PLATFORM, NODE_TIER = s.NODE_TIER,
                        NODE_UP = s.NODE_UP, NODE_STATUS = s.NODE_STATUS, UNMANAGED = s.UNMANAGED,
                        RESPONSE_TIME_MS = s.RESPONSE_TIME_MS, PACKET_LOSS_PCT = s.PACKET_LOSS_PCT,
                        CPU_LOAD_PCT = s.CPU_LOAD_PCT, MEMORY_USED_PCT = s.MEMORY_USED_PCT,
                        UPTIME_SECONDS = s.UPTIME_SECONDS, INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        BUCKET_START_UTC, BUCKET_END_UTC, NODE_ID, SITE_CODE, NODE_CAPTION, NODE_IP,
                        NODE_FACILITY, NODE_VENDOR, NODE_PLATFORM, NODE_TIER, NODE_UP, NODE_STATUS,
                        UNMANAGED, RESPONSE_TIME_MS, PACKET_LOSS_PCT, CPU_LOAD_PCT, MEMORY_USED_PCT,
                        UPTIME_SECONDS, INGESTED_AT_UTC
                    ) VALUES (
                        s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.NODE_ID, s.SITE_CODE, s.NODE_CAPTION, s.NODE_IP,
                        s.NODE_FACILITY, s.NODE_VENDOR, s.NODE_PLATFORM, s.NODE_TIER, s.NODE_UP, s.NODE_STATUS,
                        s.UNMANAGED, s.RESPONSE_TIME_MS, s.PACKET_LOSS_PCT, s.CPU_LOAD_PCT, s.MEMORY_USED_PCT,
                        s.UPTIME_SECONDS, s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["sw_node"] = len(sw_node_rows)
            except Exception as exc:
                timings["sw_node_merge_err"] = str(exc)[:180]
                stream_issues.append(f"sw_node_merge:{str(exc)[:120]}")
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        sw_iface_rows = []
        for r in sw_iface_recs:
            bs_dt = _parse_dt(r.get("bucket_start_utc"))
            be_dt = _parse_dt(r.get("bucket_end_utc"))
            sc = _clean_site_code(r.get("site_code"))
            if bs_dt is None or be_dt is None or not sc:
                continue
            sw_iface_rows.append({
                "BUCKET_START_UTC": _fmt_dt(bs_dt),
                "BUCKET_END_UTC": _fmt_dt(be_dt),
                "SITE_CODE": sc,
                "N_INTERFACES": _int(r.get("n_interfaces")) or 0,
                "N_UP": _int(r.get("n_up")) or 0,
                "N_DOWN": _int(r.get("n_down")) or 0,
                "N_UPLINK_DOWN": _int(r.get("n_uplink_down")) or 0,
                "N_HIGH_UTIL_80": _int(r.get("n_high_util_80")) or 0,
                "N_HIGH_UTIL_90": _int(r.get("n_high_util_90")) or 0,
                "N_WITH_ERRORS": _int(r.get("n_with_errors")) or 0,
                "MAX_UTIL_PCT": _flt(r.get("max_util_pct")),
                "TOTAL_ERRORS_HR": _flt(r.get("total_errors_hr")),
                "TOTAL_DISCARDS_HR": _flt(r.get("total_discards_hr")),
                "INGESTED_AT_UTC": now_str,
            })

        if sw_iface_rows:
            tmp = f"STG_SW_IFACE_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), SITE_CODE VARCHAR(64),
                N_INTERFACES NUMBER(10,0), N_UP NUMBER(10,0), N_DOWN NUMBER(10,0),
                N_UPLINK_DOWN NUMBER(10,0), N_HIGH_UTIL_80 NUMBER(10,0), N_HIGH_UTIL_90 NUMBER(10,0),
                N_WITH_ERRORS NUMBER(10,0), MAX_UTIL_PCT FLOAT, TOTAL_ERRORS_HR FLOAT,
                TOTAL_DISCARDS_HR FLOAT, INGESTED_AT_UTC VARCHAR(64)
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(sw_iface_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_RAW_SW_IFACE_SITE_5M t
                    USING (
                        SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                               TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                               SITE_CODE, N_INTERFACES, N_UP, N_DOWN, N_UPLINK_DOWN,
                               N_HIGH_UTIL_80, N_HIGH_UTIL_90, N_WITH_ERRORS, MAX_UTIL_PCT,
                               TOTAL_ERRORS_HR, TOTAL_DISCARDS_HR,
                               TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                        FROM {tmp}
                        QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, SITE_CODE ORDER BY INGESTED_AT_UTC DESC) = 1
                    ) s
                    ON t.BUCKET_END_UTC >= TRY_TO_TIMESTAMP_NTZ('{_fmt_dt(start_sw)}')
                       AND t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.SITE_CODE = s.SITE_CODE
                    WHEN MATCHED THEN UPDATE SET
                        BUCKET_START_UTC = s.BUCKET_START_UTC, N_INTERFACES = s.N_INTERFACES,
                        N_UP = s.N_UP, N_DOWN = s.N_DOWN, N_UPLINK_DOWN = s.N_UPLINK_DOWN,
                        N_HIGH_UTIL_80 = s.N_HIGH_UTIL_80, N_HIGH_UTIL_90 = s.N_HIGH_UTIL_90,
                        N_WITH_ERRORS = s.N_WITH_ERRORS, MAX_UTIL_PCT = s.MAX_UTIL_PCT,
                        TOTAL_ERRORS_HR = s.TOTAL_ERRORS_HR, TOTAL_DISCARDS_HR = s.TOTAL_DISCARDS_HR,
                        INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        BUCKET_START_UTC, BUCKET_END_UTC, SITE_CODE, N_INTERFACES, N_UP, N_DOWN,
                        N_UPLINK_DOWN, N_HIGH_UTIL_80, N_HIGH_UTIL_90, N_WITH_ERRORS, MAX_UTIL_PCT,
                        TOTAL_ERRORS_HR, TOTAL_DISCARDS_HR, INGESTED_AT_UTC
                    ) VALUES (
                        s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.SITE_CODE, s.N_INTERFACES, s.N_UP, s.N_DOWN,
                        s.N_UPLINK_DOWN, s.N_HIGH_UTIL_80, s.N_HIGH_UTIL_90, s.N_WITH_ERRORS, s.MAX_UTIL_PCT,
                        s.TOTAL_ERRORS_HR, s.TOTAL_DISCARDS_HR, s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["sw_iface_site"] = len(sw_iface_rows)
            except Exception as exc:
                timings["sw_iface_merge_err"] = str(exc)[:180]
                stream_issues.append(f"sw_iface_merge:{str(exc)[:120]}")
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        sw_ev_rows = []
        for r in sw_ev_recs:
            ev_row = _build_sw_event_row(r, now_str)
            if ev_row is not None:
                sw_ev_rows.append(ev_row)

        if sw_ev_rows:
            tmp = f"STG_SW_EV_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                EVENT_HASH VARCHAR(64), EVENT_TIME_UTC VARCHAR(64), SW_DATASET VARCHAR(64),
                SEVERITY_TEXT VARCHAR(32), SITE_CODE VARCHAR(64), NODE_ID NUMBER(18,0),
                NODE_CAPTION VARCHAR(512), NODE_IP VARCHAR(64), NODE_FACILITY VARCHAR(512),
                NODE_VENDOR VARCHAR(256), NODE_TIER VARCHAR(64),
                ALERT_NAME VARCHAR(512), ALERT_OBJECT_TYPE VARCHAR(128), ALERT_STATE VARCHAR(128),
                NEIGHBOR_IP VARCHAR(64), PROTOCOL_NAME VARCHAR(64), ROUTING_STATUS VARCHAR(128),
                INTERFACE_NAME VARCHAR(256), EVENT_SUMMARY VARCHAR(512),
                SOURCE_OBJECT_KEY VARCHAR(256), INGESTED_AT_UTC VARCHAR(64)
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(sw_ev_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_RAW_SW_EVENTS t
                    USING (
                        SELECT EVENT_HASH, TRY_TO_TIMESTAMP_NTZ(EVENT_TIME_UTC) AS EVENT_TIME_UTC,
                               SW_DATASET, SEVERITY_TEXT, SITE_CODE, NODE_ID, NODE_CAPTION,
                               NODE_IP, NODE_FACILITY, NODE_VENDOR, NODE_TIER,
                               ALERT_NAME, ALERT_OBJECT_TYPE, ALERT_STATE, NEIGHBOR_IP,
                               PROTOCOL_NAME, ROUTING_STATUS, INTERFACE_NAME, EVENT_SUMMARY,
                               SOURCE_OBJECT_KEY,
                               TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                        FROM {tmp}
                        QUALIFY ROW_NUMBER() OVER (PARTITION BY EVENT_HASH ORDER BY INGESTED_AT_UTC DESC) = 1
                    ) s
                    ON t.EVENT_TIME_UTC >= TRY_TO_TIMESTAMP_NTZ('{_fmt_dt(start_sw_ev)}')
                       AND t.EVENT_HASH = s.EVENT_HASH
                    WHEN MATCHED THEN UPDATE SET
                        SITE_CODE = s.SITE_CODE, SEVERITY_TEXT = s.SEVERITY_TEXT,
                        ALERT_NAME = s.ALERT_NAME, ALERT_OBJECT_TYPE = s.ALERT_OBJECT_TYPE,
                        ALERT_STATE = s.ALERT_STATE, NEIGHBOR_IP = s.NEIGHBOR_IP,
                        PROTOCOL_NAME = s.PROTOCOL_NAME, ROUTING_STATUS = s.ROUTING_STATUS,
                        INTERFACE_NAME = s.INTERFACE_NAME, EVENT_SUMMARY = s.EVENT_SUMMARY,
                        SOURCE_OBJECT_KEY = s.SOURCE_OBJECT_KEY,
                        INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        EVENT_HASH, EVENT_TIME_UTC, SW_DATASET, SEVERITY_TEXT, SITE_CODE, NODE_ID,
                        NODE_CAPTION, NODE_IP, NODE_FACILITY, NODE_VENDOR, NODE_TIER,
                        ALERT_NAME, ALERT_OBJECT_TYPE, ALERT_STATE, NEIGHBOR_IP,
                        PROTOCOL_NAME, ROUTING_STATUS, INTERFACE_NAME, EVENT_SUMMARY,
                        SOURCE_OBJECT_KEY, INGESTED_AT_UTC
                    ) VALUES (
                        s.EVENT_HASH, s.EVENT_TIME_UTC, s.SW_DATASET, s.SEVERITY_TEXT, s.SITE_CODE, s.NODE_ID,
                        s.NODE_CAPTION, s.NODE_IP, s.NODE_FACILITY, s.NODE_VENDOR, s.NODE_TIER,
                        s.ALERT_NAME, s.ALERT_OBJECT_TYPE, s.ALERT_STATE, s.NEIGHBOR_IP,
                        s.PROTOCOL_NAME, s.ROUTING_STATUS, s.INTERFACE_NAME, s.EVENT_SUMMARY,
                        s.SOURCE_OBJECT_KEY, s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["sw_events"] = len(sw_ev_rows)
            except Exception as exc:
                timings["sw_ev_merge_err"] = str(exc)[:180]
                stream_issues.append(f"sw_ev_merge:{str(exc)[:120]}")
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        syslog_rows = []
        for r in syslog_recs:
            bs_dt = _parse_dt(r.get("bucket_start_utc"))
            be_dt = _parse_dt(r.get("bucket_end_utc"))
            sc = _clean_site_code(r.get("site_code"))
            if bs_dt is None or be_dt is None or not sc:
                continue
            syslog_rows.append({
                "BUCKET_START_UTC": _fmt_dt(bs_dt),
                "BUCKET_END_UTC": _fmt_dt(be_dt),
                "SITE_CODE": sc,
                "TOTAL_EVENTS": _int(r.get("total_events")) or 0,
                "LINK_UPDOWN_EVENTS": _int(r.get("link_updown_events")) or 0,
                "BGP_OSPF_EVENTS": _int(r.get("bgp_ospf_events")) or 0,
                "ENV_POWER_EVENTS": _int(r.get("env_power_events")) or 0,
                "WLC_EVENTS": _int(r.get("wlc_events")) or 0,
                "FIREWALL_DENY_EVENTS": _int(r.get("firewall_deny_events")) or 0,
                "DISTINCT_HOSTS": _int(r.get("distinct_hosts")) or 0,
                "INGESTED_AT_UTC": now_str,
            })

        if syslog_rows:
            tmp = f"STG_SYSLOG_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), SITE_CODE VARCHAR(64),
                TOTAL_EVENTS NUMBER(18,0), LINK_UPDOWN_EVENTS NUMBER(18,0), BGP_OSPF_EVENTS NUMBER(18,0),
                ENV_POWER_EVENTS NUMBER(18,0), WLC_EVENTS NUMBER(18,0), FIREWALL_DENY_EVENTS NUMBER(18,0),
                DISTINCT_HOSTS NUMBER(10,0), INGESTED_AT_UTC VARCHAR(64)
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(syslog_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_RAW_SYSLOG_SITE_5M t
                    USING (
                        SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                               TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                               SITE_CODE, TOTAL_EVENTS, LINK_UPDOWN_EVENTS, BGP_OSPF_EVENTS,
                               ENV_POWER_EVENTS, WLC_EVENTS, FIREWALL_DENY_EVENTS, DISTINCT_HOSTS,
                               TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                        FROM {tmp}
                        QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, SITE_CODE ORDER BY INGESTED_AT_UTC DESC) = 1
                    ) s
                    ON t.BUCKET_END_UTC >= TRY_TO_TIMESTAMP_NTZ('{_fmt_dt(start_syslog)}')
                       AND t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.SITE_CODE = s.SITE_CODE
                    WHEN MATCHED THEN UPDATE SET
                        BUCKET_START_UTC = s.BUCKET_START_UTC, TOTAL_EVENTS = s.TOTAL_EVENTS,
                        LINK_UPDOWN_EVENTS = s.LINK_UPDOWN_EVENTS, BGP_OSPF_EVENTS = s.BGP_OSPF_EVENTS,
                        ENV_POWER_EVENTS = s.ENV_POWER_EVENTS, WLC_EVENTS = s.WLC_EVENTS,
                        FIREWALL_DENY_EVENTS = s.FIREWALL_DENY_EVENTS, DISTINCT_HOSTS = s.DISTINCT_HOSTS,
                        INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        BUCKET_START_UTC, BUCKET_END_UTC, SITE_CODE, TOTAL_EVENTS, LINK_UPDOWN_EVENTS,
                        BGP_OSPF_EVENTS, ENV_POWER_EVENTS, WLC_EVENTS, FIREWALL_DENY_EVENTS,
                        DISTINCT_HOSTS, INGESTED_AT_UTC
                    ) VALUES (
                        s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.SITE_CODE, s.TOTAL_EVENTS, s.LINK_UPDOWN_EVENTS,
                        s.BGP_OSPF_EVENTS, s.ENV_POWER_EVENTS, s.WLC_EVENTS, s.FIREWALL_DENY_EVENTS,
                        s.DISTINCT_HOSTS, s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["syslog_site"] = len(syslog_rows)
            except Exception as exc:
                timings["syslog_merge_err"] = str(exc)[:180]
                stream_issues.append(f"syslog_merge:{str(exc)[:120]}")
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        cs_dedup = {}
        for r in citrix_sess_recs:
            be_dt = _parse_dt(r.get("interval_end"))
            bs_dt = _parse_dt(r.get("interval_start"))
            sc = str(r.get("site_code") or "").strip().upper()
            if be_dt is None or not sc or sc == "UNMAPPED":
                continue
            if bs_dt is None:
                bs_dt = be_dt - timedelta(minutes=5)
            coll_dt = _parse_dt(r.get("collected_at"))
            sess_cnt = _int(r.get("sessions_connected"))
            if sess_cnt is None:
                sess_cnt = 0
            key = (_fmt_dt(be_dt), sc)
            prev = cs_dedup.get(key)
            if prev is None or sess_cnt >= prev["SESSIONS_CONNECTED"]:
                cs_dedup[key] = {
                    "BUCKET_START_UTC": _fmt_dt(bs_dt),
                    "BUCKET_END_UTC": _fmt_dt(be_dt),
                    "SITE_CODE": sc[:64],
                    "SESSIONS_CONNECTED": sess_cnt,
                    "SESSIONS_WITHOUT_CLIENT_IP": _int(r.get("sessions_without_client_ip")),
                    "COLLECTED_AT_UTC": _fmt_dt(coll_dt) if coll_dt is not None else None,
                    "INGESTED_AT_UTC": now_str,
                }
        citrix_sess_rows = list(cs_dedup.values())
        if citrix_sess_rows:
            tmp = f"STG_CTX_SESS_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                BUCKET_START_UTC TIMESTAMP_NTZ, BUCKET_END_UTC TIMESTAMP_NTZ, SITE_CODE VARCHAR(64),
                SESSIONS_CONNECTED NUMBER(18,0), SESSIONS_WITHOUT_CLIENT_IP NUMBER(18,0),
                COLLECTED_AT_UTC TIMESTAMP_NTZ, INGESTED_AT_UTC TIMESTAMP_NTZ
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(citrix_sess_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_RAW_CITRIX_SESSIONS_5M t
                    USING {tmp} s
                    ON t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.SITE_CODE = s.SITE_CODE
                    WHEN MATCHED THEN UPDATE SET
                        BUCKET_START_UTC = s.BUCKET_START_UTC,
                        SESSIONS_CONNECTED = s.SESSIONS_CONNECTED,
                        SESSIONS_WITHOUT_CLIENT_IP = s.SESSIONS_WITHOUT_CLIENT_IP,
                        COLLECTED_AT_UTC = COALESCE(s.COLLECTED_AT_UTC, t.COLLECTED_AT_UTC),
                        INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        BUCKET_START_UTC, BUCKET_END_UTC, SITE_CODE, SESSIONS_CONNECTED,
                        SESSIONS_WITHOUT_CLIENT_IP, COLLECTED_AT_UTC, INGESTED_AT_UTC
                    ) VALUES (
                        s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.SITE_CODE, s.SESSIONS_CONNECTED,
                        s.SESSIONS_WITHOUT_CLIENT_IP, s.COLLECTED_AT_UTC, s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["citrix_sessions"] = len(citrix_sess_rows)
            except Exception as exc:
                timings["citrix_sessions_merge_err"] = str(exc)[:180]
                stream_issues.append(f"citrix_sessions_merge:{str(exc)[:120]}")
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        ca_dedup = {}
        for r in citrix_att_recs:
            be_dt = _parse_dt(r.get("interval_end"))
            bs_dt = _parse_dt(r.get("interval_start"))
            sc = str(r.get("site_code") or "").strip().upper()
            if be_dt is None and bs_dt is not None:
                be_dt = bs_dt + timedelta(minutes=5)
            if be_dt is None or not sc or sc == "UNMAPPED":
                continue
            if bs_dt is None:
                bs_dt = be_dt - timedelta(minutes=5)
            coll_dt = _parse_dt(r.get("collected_at"))
            att_tot = _int(r.get("attempts_total")) or 0
            att_ok = _int(r.get("attempts_succeeded")) or 0
            att_fail = _int(r.get("attempts_failed")) or 0
            att_to = _int(r.get("attempts_timed_out_or_canceled")) or 0
            att_ab = _int(r.get("attempts_aborted")) or 0
            att_oth = _int(r.get("attempts_other"))
            user_fails = att_fail + att_to + att_ab
            logons_m = _int(r.get("logons_measured"))
            logon_ms = _int(r.get("logon_duration_ms_sum"))
            avg_logon = (float(logon_ms) / 1000.0 / float(logons_m)) if (logons_m and logons_m > 0 and logon_ms is not None) else None
            key = (_fmt_dt(be_dt), sc)
            prev = ca_dedup.get(key)
            prev_tot = prev["ATTEMPTS_TOTAL"] if prev is not None else -1
            prev_lm = (prev["LOGONS_MEASURED"] or -1) if prev is not None else -1
            if prev is None or (att_tot, logons_m or -1) >= (prev_tot, prev_lm):
                ca_dedup[key] = {
                    "BUCKET_START_UTC": _fmt_dt(bs_dt),
                    "BUCKET_END_UTC": _fmt_dt(be_dt),
                    "SITE_CODE": sc[:64],
                    "ATTEMPTS_TOTAL": att_tot,
                    "ATTEMPTS_SUCCEEDED": att_ok,
                    "ATTEMPTS_FAILED": att_fail,
                    "ATTEMPTS_TIMED_OUT_OR_CANCELED": att_to,
                    "ATTEMPTS_ABORTED": att_ab,
                    "ATTEMPTS_OTHER": att_oth,
                    "USER_CONNECTION_FAILURES": user_fails,
                    "LOGONS_MEASURED": logons_m,
                    "LOGON_DURATION_MS_SUM": logon_ms,
                    "AVG_LOGON_SEC": avg_logon,
                    "FAILURE_STAGES": (str(r.get("failure_stages"))[:2048] if r.get("failure_stages") is not None else None),
                    "FAILURE_CATEGORIES": (str(r.get("failure_categories"))[:2048] if r.get("failure_categories") is not None else None),
                    "COLLECTED_AT_UTC": _fmt_dt(coll_dt) if coll_dt is not None else None,
                    "INGESTED_AT_UTC": now_str,
                }
        citrix_att_rows = list(ca_dedup.values())
        if citrix_att_rows:
            tmp = f"STG_CTX_ATT_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                BUCKET_START_UTC TIMESTAMP_NTZ, BUCKET_END_UTC TIMESTAMP_NTZ, SITE_CODE VARCHAR(64),
                ATTEMPTS_TOTAL NUMBER(18,0), ATTEMPTS_SUCCEEDED NUMBER(18,0), ATTEMPTS_FAILED NUMBER(18,0),
                ATTEMPTS_TIMED_OUT_OR_CANCELED NUMBER(18,0), ATTEMPTS_ABORTED NUMBER(18,0), ATTEMPTS_OTHER NUMBER(18,0),
                USER_CONNECTION_FAILURES NUMBER(18,0), LOGONS_MEASURED NUMBER(18,0), LOGON_DURATION_MS_SUM NUMBER(18,0),
                AVG_LOGON_SEC FLOAT, FAILURE_STAGES VARCHAR(2048), FAILURE_CATEGORIES VARCHAR(2048),
                COLLECTED_AT_UTC TIMESTAMP_NTZ, INGESTED_AT_UTC TIMESTAMP_NTZ
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(citrix_att_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_RAW_CITRIX_ATTEMPTS_5M t
                    USING {tmp} s
                    ON t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.SITE_CODE = s.SITE_CODE
                    WHEN MATCHED AND s.ATTEMPTS_TOTAL >= COALESCE(t.ATTEMPTS_TOTAL, 0) THEN UPDATE SET
                        BUCKET_START_UTC = s.BUCKET_START_UTC,
                        ATTEMPTS_TOTAL = s.ATTEMPTS_TOTAL,
                        ATTEMPTS_SUCCEEDED = s.ATTEMPTS_SUCCEEDED,
                        ATTEMPTS_FAILED = s.ATTEMPTS_FAILED,
                        ATTEMPTS_TIMED_OUT_OR_CANCELED = s.ATTEMPTS_TIMED_OUT_OR_CANCELED,
                        ATTEMPTS_ABORTED = s.ATTEMPTS_ABORTED,
                        ATTEMPTS_OTHER = s.ATTEMPTS_OTHER,
                        USER_CONNECTION_FAILURES = s.USER_CONNECTION_FAILURES,
                        LOGONS_MEASURED = GREATEST(COALESCE(s.LOGONS_MEASURED, 0), COALESCE(t.LOGONS_MEASURED, 0)),
                        LOGON_DURATION_MS_SUM = IFF(COALESCE(s.LOGONS_MEASURED, 0) >= COALESCE(t.LOGONS_MEASURED, 0), s.LOGON_DURATION_MS_SUM, t.LOGON_DURATION_MS_SUM),
                        AVG_LOGON_SEC = IFF(COALESCE(s.LOGONS_MEASURED, 0) >= COALESCE(t.LOGONS_MEASURED, 0), s.AVG_LOGON_SEC, t.AVG_LOGON_SEC),
                        FAILURE_STAGES = COALESCE(s.FAILURE_STAGES, t.FAILURE_STAGES),
                        FAILURE_CATEGORIES = COALESCE(s.FAILURE_CATEGORIES, t.FAILURE_CATEGORIES),
                        COLLECTED_AT_UTC = COALESCE(s.COLLECTED_AT_UTC, t.COLLECTED_AT_UTC),
                        INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        BUCKET_START_UTC, BUCKET_END_UTC, SITE_CODE,
                        ATTEMPTS_TOTAL, ATTEMPTS_SUCCEEDED, ATTEMPTS_FAILED,
                        ATTEMPTS_TIMED_OUT_OR_CANCELED, ATTEMPTS_ABORTED, ATTEMPTS_OTHER,
                        USER_CONNECTION_FAILURES, LOGONS_MEASURED, LOGON_DURATION_MS_SUM,
                        AVG_LOGON_SEC, FAILURE_STAGES, FAILURE_CATEGORIES,
                        COLLECTED_AT_UTC, INGESTED_AT_UTC
                    ) VALUES (
                        s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.SITE_CODE,
                        s.ATTEMPTS_TOTAL, s.ATTEMPTS_SUCCEEDED, s.ATTEMPTS_FAILED,
                        s.ATTEMPTS_TIMED_OUT_OR_CANCELED, s.ATTEMPTS_ABORTED, s.ATTEMPTS_OTHER,
                        s.USER_CONNECTION_FAILURES, s.LOGONS_MEASURED, s.LOGON_DURATION_MS_SUM,
                        s.AVG_LOGON_SEC, s.FAILURE_STAGES, s.FAILURE_CATEGORIES,
                        s.COLLECTED_AT_UTC, s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["citrix_attempts"] = len(citrix_att_rows)
            except Exception as exc:
                timings["citrix_attempts_merge_err"] = str(exc)[:180]
                stream_issues.append(f"citrix_attempts_merge:{str(exc)[:120]}")
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        sh_dedup = {}
        for r in site_health_recs:
            be_dt = _parse_dt(r.get("bucket_end"))
            sc = str(r.get("site_code") or "").strip().upper()
            src = str(r.get("source") or "").strip()
            st_val = str(r.get("state") or "").strip().lower()
            if be_dt is None or not sc or not src or not st_val or sc in {"UNMAPPED", "CLOUD"}:
                continue
            key = (_fmt_dt(be_dt), sc, src)
            sh_dedup[key] = {
                "BUCKET_END_UTC": _fmt_dt(be_dt),
                "SITE_CODE": sc[:64],
                "SOURCE": src[:128],
                "RULE_KEY": (str(r.get("rule_key"))[:128] if r.get("rule_key") is not None else None),
                "SUB_TYPE": (str(r.get("sub_type"))[:64] if r.get("sub_type") is not None else None),
                "STATE": st_val[:32],
                "VALUE": _flt(r.get("value")),
                "BASELINE_VALUE": _flt(r.get("baseline_value")),
                "THRESHOLD": _flt(r.get("threshold")),
                "TESTS": _int(r.get("tests")),
                "FAILURES": _int(r.get("failures")),
                "BASELINE_READY": _to_bool(r.get("baseline_ready")),
                "MONITORED": _to_bool(r.get("monitored")),
                "READY_MINUTES": _int(r.get("ready_minutes")),
                "INGESTED_AT_UTC": now_str,
            }
        site_health_rows = list(sh_dedup.values())
        if site_health_rows:
            tmp = f"STG_SITE_HLTH_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                BUCKET_END_UTC TIMESTAMP_NTZ, SITE_CODE VARCHAR(64), SOURCE VARCHAR(128),
                RULE_KEY VARCHAR(128), SUB_TYPE VARCHAR(64), STATE VARCHAR(32),
                VALUE FLOAT, BASELINE_VALUE FLOAT, THRESHOLD FLOAT,
                TESTS NUMBER(18,0), FAILURES NUMBER(18,0),
                BASELINE_READY BOOLEAN, MONITORED BOOLEAN, READY_MINUTES NUMBER(10,0),
                INGESTED_AT_UTC TIMESTAMP_NTZ
            """
            try:
                _stage_load(session, tmp, ddl, pd.DataFrame(site_health_rows))
                session.sql(f"""
                    MERGE INTO QOE_LIVE_OBSERVE_SITE_HEALTH_30M t
                    USING {tmp} s
                    ON t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.SITE_CODE = s.SITE_CODE AND t.SOURCE = s.SOURCE
                    WHEN MATCHED THEN UPDATE SET
                        RULE_KEY = s.RULE_KEY, SUB_TYPE = s.SUB_TYPE, STATE = s.STATE,
                        VALUE = s.VALUE, BASELINE_VALUE = s.BASELINE_VALUE, THRESHOLD = s.THRESHOLD,
                        TESTS = s.TESTS, FAILURES = s.FAILURES, BASELINE_READY = s.BASELINE_READY,
                        MONITORED = s.MONITORED, READY_MINUTES = s.READY_MINUTES, INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        BUCKET_END_UTC, SITE_CODE, SOURCE, RULE_KEY, SUB_TYPE, STATE,
                        VALUE, BASELINE_VALUE, THRESHOLD, TESTS, FAILURES,
                        BASELINE_READY, MONITORED, READY_MINUTES, INGESTED_AT_UTC
                    ) VALUES (
                        s.BUCKET_END_UTC, s.SITE_CODE, s.SOURCE, s.RULE_KEY, s.SUB_TYPE, s.STATE,
                        s.VALUE, s.BASELINE_VALUE, s.THRESHOLD, s.TESTS, s.FAILURES,
                        s.BASELINE_READY, s.MONITORED, s.READY_MINUTES, s.INGESTED_AT_UTC
                    )
                """).collect()
                counts["site_health"] = len(site_health_rows)
            except Exception as exc:
                timings["site_health_merge_err"] = str(exc)[:180]
                stream_issues.append(f"site_health_merge:{str(exc)[:120]}")
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        try:
            counts["ai_sre"] = _ingest_observe_ai_sre_events(session, auth, end_dt, now_str, timings, cfg=cfg)
        except Exception as exc:
            timings["ai_sre_err"] = str(exc)[:180]

        timings["merge_s"] = round(time.perf_counter() - t_merge0, 3)
        if stream_issues:
            timings["stream_issues"] = stream_issues
        run_status = "PARTIAL" if stream_issues else "SUCCESS"
        dur = round(time.perf_counter() - t0, 3)
        min_mod = _fmt_dt(min(modified_ticks)) if modified_ticks else None

        session.sql(
            """INSERT INTO QOE_INGEST_RUN_LOG
               (RUN_ID, JOB_NAME, STATUS, STARTED_AT_UTC, COMPLETED_AT_UTC, DURATION_S,
                WINDOW_START_UTC, WINDOW_END_UTC, MIN_MODIFIED_TICK_UTC,
                RAW7_ROWS, EDGE_QUALITY_ROWS, HEARTBEAT_ROWS, WIRELESS_ROWS,
                SW_NODE_ROWS, SW_IFACE_SITE_ROWS, SW_EVENT_ROWS, SYSLOG_SITE_ROWS,
                CITRIX_SESSION_ROWS, CITRIX_ATTEMPT_ROWS, SITE_HEALTH_ROWS, DETAILS)
               SELECT ?, 'SP_QOE_ACQ_5M', ?, TRY_TO_TIMESTAMP_NTZ(?),
                      CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ, ?,
                      TRY_TO_TIMESTAMP_NTZ(?), TRY_TO_TIMESTAMP_NTZ(?), TRY_TO_TIMESTAMP_NTZ(?),
                      ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, PARSE_JSON(?)""",
            params=[
                run_id, run_status, now_str, dur, _fmt_dt(start_raw7), _fmt_dt(end_dt), min_mod,
                counts["raw7"], counts["edge_qual"], counts["hb"], counts["wireless"],
                counts["sw_node"], counts["sw_iface_site"], counts["sw_events"], counts["syslog_site"],
                counts["citrix_sessions"], counts["citrix_attempts"], counts["site_health"],
                json.dumps(timings),
            ],
        ).collect()
        return {
            "status": run_status, "run_id": run_id, "window_end_utc": _fmt_dt(end_dt),
            "duration_s": dur, "timings": timings,
            "counts": counts,
            "min_modified_tick_utc": min_mod,
        }
    except Exception as exc:
        dur = round(time.perf_counter() - t0, 3)
        err = f"{type(exc).__name__}: {str(exc)[:1500]}"
        session.sql(
            """INSERT INTO QOE_INGEST_RUN_LOG
               (RUN_ID, JOB_NAME, STATUS, STARTED_AT_UTC, COMPLETED_AT_UTC, DURATION_S,
                WINDOW_START_UTC, WINDOW_END_UTC, ERROR_MESSAGE)
               VALUES (?, 'SP_QOE_ACQ_5M', 'FAILED', TRY_TO_TIMESTAMP_NTZ(?),
                       CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ, ?,
                       TRY_TO_TIMESTAMP_NTZ(?), TRY_TO_TIMESTAMP_NTZ(?), ?)""",
            params=[run_id, now_str, dur, _fmt_dt(start_raw7), _fmt_dt(end_dt), err],
        ).collect()
        raise
$$;


CREATE OR REPLACE PROCEDURE SP_QOE_BACKFILL_WINDOW(
    P_START_UTC VARCHAR,
    P_END_UTC VARCHAR,
    P_INCLUDE_RAW7_HOURS NUMBER DEFAULT 26
)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python==1.59.0', 'requests==2.34.2', 'pandas==2.3.3', 'pyarrow==24.0.0')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (QOE_OBSERVE_EAI)
SECRETS = ('cred' = NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET)
EXECUTE AS OWNER
AS
$$
import hashlib
import json
import os
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import _snowflake
import pandas as pd
import requests

DEFAULT_PLATFORM_CONFIG = {
    "OBSERVE_CUSTOMER_ID": "000000000000",
    "DS_SDWAN_PROMETHEUS": "41000001",
    "DS_SDWAN_EDGES": "41000002",
    "DS_WIRELESS_HEALTH": "41000003",
    "DS_VELO_LINK_SCORE": "41000004",
    "DS_VELO_PATH_SCORE": "41000005",
    "DS_AI_SRE_EVENTS": "41000101",
    "DS_MONITOR_ALARMS": "41000102",
    "DS_SOLARWINDS_LOGS": "41000103",
    "DS_SOLARWINDS_METRICS": "41000104",
    "DS_SYSLOG_ALL_LOGS": "41000105",
    "DS_OBS_SYNC_DATASTREAM": "41000106",
    "DS_OBS_SYNC_DATASET": "41000107",
    "DS_POWER_OUTAGE": "41000108",
    "DS_CITRIX_SESSIONS_5M": "41000109",
    "DS_CITRIX_ATTEMPTS_5M": "41000110",
    "DS_SITE_HEALTH_30M": "41000111",
    "DS_MASS_OUTAGE": "41000112",
    "ENTERPRISE_SITE_DEFAULT": "Enterprise",
}


def _load_platform_config(session) -> dict:
    cfg = dict(DEFAULT_PLATFORM_CONFIG)
    try:
        rows = session.sql(
            "SELECT CONFIG_KEY, CONFIG_VALUE FROM NETOPS_DB.TELEMETRY_STG.QOE_PLATFORM_CONFIG"
        ).collect()
        for r in rows:
            k = str(r["CONFIG_KEY"] or "").strip().upper()
            v = str(r["CONFIG_VALUE"] or "").strip()
            if k and v:
                cfg[k] = v
    except Exception:
        pass
    return cfg

CUSTOMER_ID = DEFAULT_PLATFORM_CONFIG["OBSERVE_CUSTOMER_ID"]
EXPORT_URL = f"https://{CUSTOMER_ID}.observeinc.com/v1/meta/export/query"

OPAL_LINK_AGG = """
filter (metric = "vceLinkState" and value = 1)
    or metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge"
    or metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge"
    or metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge"
    or metric = "vceLinkTotRxPkts" or metric = "vceLinkTotTxPkts"
dedup
make_col source_event_time_utc:row_start_time(),
    logical_id:string(labels.logical_id),
    link_name:string(labels.vceLinkName),
    link_state_lbl:string(labels.vceLinkState),
    labels_key:string(labels),
    has_val:not is_null(value)
filter not is_null(logical_id) and not is_null(link_name)
make_col prev_poll_ts:window(lag(source_event_time_utc, 1), group_by(metric, logical_id, link_name, labels_key), order_by(source_event_time_utc)),
    prev_val:window(lag(value, 1), group_by(has_val, metric, logical_id, link_name, labels_key), order_by(source_event_time_utc)),
    prev_ts:window(lag(source_event_time_utc, 1), group_by(has_val, metric, logical_id, link_name, labels_key), order_by(source_event_time_utc))
make_col dt_ms:if(has_val, int64((source_event_time_utc - prev_ts) / 1ms), int64_null()),
    poll_contiguous:(has_val and not is_null(prev_ts) and not is_null(prev_poll_ts) and prev_ts = prev_poll_ts)
make_col pkt_delta:if(not poll_contiguous or is_null(prev_val) or is_null(dt_ms) or dt_ms <= 0 or dt_ms > 360000 or float64(value) < float64(prev_val), float64_null(), float64(value) - float64(prev_val))
make_col direction:if(metric = "vceLinkState", "STATE", if(metric = "vceLinkRxLatencyGauge" or metric = "vceLinkRxJitterGauge" or metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTotRxPkts", "RX", "TX"))
make_table
statsby
    poll_has_val:max(if(has_val, 1, 0)),
    poll_state:any_not_null(if(has_val and metric = "vceLinkState" and float64(value) = 1.0, link_state_lbl, string_null())),
    dir_lat:any_not_null(if(has_val and (metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge"), float64(value), float64_null())),
    dir_jit:any_not_null(if(has_val and (metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge"), float64(value), float64_null())),
    dir_lost:any_not_null(if(has_val and (metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge"), float64(value), float64_null())),
    dir_gauge_prev_ts:any_not_null(if(poll_contiguous and (metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and not is_null(dt_ms) and dt_ms > 0 and dt_ms <= 360000, prev_ts, timestamp_null())),
    dir_tot_delta:any_not_null(if(poll_contiguous and (metric = "vceLinkTotRxPkts" or metric = "vceLinkTotTxPkts"), pkt_delta, float64_null())),
    dir_tot_prev_ts:any_not_null(if(poll_contiguous and (metric = "vceLinkTotRxPkts" or metric = "vceLinkTotTxPkts") and not is_null(pkt_delta), prev_ts, timestamp_null())),
    dir_dt_ms:any_not_null(if(poll_contiguous and (metric = "vceLinkTotRxPkts" or metric = "vceLinkTotTxPkts") and not is_null(pkt_delta), dt_ms, int64_null())),
    group_by(source_event_time_utc, logical_id, link_name, labels_key, direction)
make_col dir_paired:(not is_null(dir_lost) and dir_lost >= 0.0 and not is_null(dir_tot_delta) and dir_tot_delta >= 100.0 and not is_null(dir_dt_ms) and dir_dt_ms > 0 and dir_dt_ms <= 360000 and not is_null(dir_gauge_prev_ts) and dir_gauge_prev_ts = dir_tot_prev_ts)
make_col dir_loss_pct:if(dir_paired, if((dir_lost / dir_tot_delta) * 100.0 > 100.0, 100.0, if((dir_lost / dir_tot_delta) * 100.0 < 0.0, 0.0, (dir_lost / dir_tot_delta) * 100.0)), float64_null())
make_col poll_loss_max:window(max(dir_loss_pct), group_by(source_event_time_utc, logical_id, link_name, labels_key)),
    poll_loss_rank:window(row_number(), group_by(source_event_time_utc, logical_id, link_name, labels_key), order_by(direction))
make_col poll_loss_pct:if(poll_loss_rank = 1, poll_loss_max, float64_null())
make_event source_event_time_utc
timechart 5m,
    n_link_success_polls:count_distinct_exact(if(poll_has_val = 1, source_event_time_utc, timestamp_null())),
    link_state:last_not_null(poll_state),
    n_latency_samples:sum(if(not is_null(dir_lat), 1, 0)),
    n_jitter_samples:sum(if(not is_null(dir_jit), 1, 0)),
    n_loss_samples:sum(if(not is_null(dir_lost), 1, 0)),
    latency_p50_ms:percentile(dir_lat, 0.50),
    latency_p95_ms:percentile(dir_lat, 0.95),
    latency_max_ms:max(dir_lat),
    jitter_p50_ms:percentile(dir_jit, 0.50),
    jitter_p95_ms:percentile(dir_jit, 0.95),
    jitter_max_ms:max(dir_jit),
    loss_pkts_p50:percentile(dir_lost, 0.50),
    loss_pkts_p95:percentile(dir_lost, 0.95),
    loss_pkts_max:max(dir_lost),
    loss_p50_pct:percentile(poll_loss_pct, 0.50),
    loss_p95_pct:percentile(poll_loss_pct, 0.95),
    loss_max_pct:max(poll_loss_pct),
    group_by(logical_id, link_name)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_table
pick_col bucket_start_utc, bucket_end_utc, logical_id, link_name, link_state, n_link_success_polls, n_latency_samples, n_jitter_samples, n_loss_samples, latency_p50_ms, latency_p95_ms, latency_max_ms, jitter_p50_ms, jitter_p95_ms, jitter_max_ms, loss_pkts_p50, loss_pkts_p95, loss_pkts_max, loss_p50_pct, loss_p95_pct, loss_max_pct
"""

OPAL_EDGE_QUAL = """
filter metric = "vcePathRxAveLatency" or metric = "vcePathTxAveLatency"
    or metric = "vcePathRxLostPktGauge" or metric = "vcePathTxLostPktGauge"
    or metric = "vcePathRxJitterGauge" or metric = "vcePathTxJitterGauge"
    or metric = "vcePathRxPkt" or metric = "vcePathTxPkt"
dedup
make_col source_event_time_utc:row_start_time(),
    logical_id:string(labels.logical_id),
    path_peer:string(labels.vcePathPeerName),
    series_if_id:string(labels.vcePathIfIntId),
    series_ip:string(labels.vcePathIp),
    series_gw:string(labels.vcePathGwAddr),
    has_val:not is_null(value)
filter not is_null(logical_id) and not is_null(path_peer)
make_col prev_val:window(lag(value, 1), group_by(has_val, metric, logical_id, path_peer, series_if_id, series_ip, series_gw), order_by(source_event_time_utc)),
    prev_ts:window(lag(source_event_time_utc, 1), group_by(has_val, metric, logical_id, path_peer, series_if_id, series_ip, series_gw), order_by(source_event_time_utc))
make_col dt_ms:if(has_val, int64((source_event_time_utc - prev_ts) / 1ms), int64_null())
make_col counter_increase:if(not has_val or is_null(prev_val) or is_null(dt_ms) or dt_ms <= 0 or dt_ms > 900000 or float64(value) < float64(prev_val), float64_null(), float64(value) - float64(prev_val))
make_col direction:if(metric = "vcePathRxAveLatency" or metric = "vcePathRxLostPktGauge" or metric = "vcePathRxJitterGauge" or metric = "vcePathRxPkt", "RX", "TX"),
    metric_kind:if(metric = "vcePathRxAveLatency" or metric = "vcePathTxAveLatency", "latency", if(metric = "vcePathRxJitterGauge" or metric = "vcePathTxJitterGauge", "jitter", if(metric = "vcePathRxPkt" or metric = "vcePathTxPkt", "pkt", "loss")))
make_table
statsby
    lat_val:any_not_null(if(has_val and metric_kind = "latency", float64(value), float64_null())),
    jit_val:any_not_null(if(has_val and metric_kind = "jitter", float64(value), float64_null())),
    lost_delta:any_not_null(if(has_val and metric_kind = "loss", counter_increase, float64_null())),
    tot_delta:any_not_null(if(has_val and metric_kind = "pkt", counter_increase, float64_null())),
    prev_ts_lost:any_not_null(if(has_val and metric_kind = "loss" and not is_null(counter_increase), prev_ts, timestamp_null())),
    prev_ts_tot:any_not_null(if(has_val and metric_kind = "pkt" and not is_null(counter_increase), prev_ts, timestamp_null())),
    dt_lost_ms:any_not_null(if(has_val and metric_kind = "loss" and not is_null(counter_increase), dt_ms, int64_null())),
    dt_tot_ms:any_not_null(if(has_val and metric_kind = "pkt" and not is_null(counter_increase), dt_ms, int64_null())),
    group_by(source_event_time_utc, logical_id, direction, path_peer, series_if_id, series_ip, series_gw)
make_col poll_paired:(not is_null(lost_delta) and not is_null(tot_delta) and not is_null(prev_ts_lost) and not is_null(prev_ts_tot) and prev_ts_lost = prev_ts_tot and dt_lost_ms > 0 and dt_lost_ms <= 900000 and dt_lost_ms = dt_tot_ms and lost_delta >= 0.0 and tot_delta >= 0.0)
make_col paired_lost:if(poll_paired, lost_delta, 0.0),
    paired_tot:if(poll_paired, tot_delta, 0.0),
    n_paired_polls:if(poll_paired, 1, 0)
make_event source_event_time_utc
timechart 5m,
    n_latency_samples:sum(if(not is_null(lat_val), 1, 0)),
    latency_sum_ms:sum(coalesce(lat_val, 0.0)),
    n_jitter_samples:sum(if(not is_null(jit_val), 1, 0)),
    jitter_sum_ms:sum(coalesce(jit_val, 0.0)),
    n_loss_samples:sum(n_paired_polls),
    paired_lost_pkts:sum(paired_lost),
    paired_total_pkts:sum(paired_tot),
    group_by(logical_id, direction)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_table
make_col avg_latency_ms:if(n_latency_samples > 0, latency_sum_ms / float64(n_latency_samples), float64_null()),
    avg_jitter_ms:if(n_jitter_samples > 0, jitter_sum_ms / float64(n_jitter_samples), float64_null()),
    lost_pkts_total:if(n_loss_samples > 0, paired_lost_pkts, float64_null()),
    total_pkts_total:if(n_loss_samples > 0, paired_total_pkts, float64_null()),
    loss_pct:if(n_loss_samples > 0 and paired_total_pkts >= 100.0, if(100.0 * paired_lost_pkts / paired_total_pkts > 100.0, 100.0, if(100.0 * paired_lost_pkts / paired_total_pkts < 0.0, 0.0, 100.0 * paired_lost_pkts / paired_total_pkts)), float64_null())
pick_col bucket_start_utc, bucket_end_utc, logical_id, direction, n_latency_samples, avg_latency_ms, n_jitter_samples, avg_jitter_ms, n_loss_samples, lost_pkts_total, total_pkts_total, loss_pct
"""
OPAL_HB = """
filter starts_with(string(metric), "vcePath") or starts_with(string(metric), "vceLink")
make_col source_event_time_utc:row_start_time(),
    logical_id:string(labels.logical_id),
    success_row:if(not is_null(value), 1, 0),
    null_row:if(is_null(value), 1, 0)
filter not is_null(logical_id)
timechart 5m,
    n_success_polls:count_distinct_exact(if(success_row = 1, source_event_time_utc, timestamp_null())),
    n_null_placeholder_rows:sum(null_row),
    bucket_last_success_ts_utc:max(if(success_row = 1, source_event_time_utc, timestamp_null())),
    bucket_last_poll_ts_utc:max(source_event_time_utc),
    group_by(logical_id)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_table
pick_col bucket_start_utc, bucket_end_utc, logical_id, n_success_polls, n_null_placeholder_rows, bucket_last_success_ts_utc, bucket_last_poll_ts_utc
"""

OPAL_WIRELESS = """
timechart 5m,
    n_site_samples:count(),
    ap_device_count:last(ap_device_count),
    ap_device_good_health_count:last(ap_device_good_health_count),
    client_count:last(client_count),
    client_health_good_count:last(client_good_health_count),
    client_health_pct:last(client_health_pct),
    wireless_client_count:last(wireless_client_count),
    wireless_client_good_health_count:last(wireless_client_good_health_count),
    wireless_client_health_pct:last(wireless_client_health_pct),
    client_data_usage_bytes:last(client_data_usage_bytes),
    network_device_count:last(network_device_count),
    network_device_good_health_count:last(network_device_good_health_count),
    issue_count:last(issue_count),
    p1_issue_count:last(p1_issue_count),
    p2_issue_count:last(p2_issue_count),
    source_hierarchy:last(site_hierarchy),
    source_site_type:last(site_type),
    group_by(site_id, site_code)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_table
pick_col bucket_start_utc, bucket_end_utc, site_id, site_code, n_site_samples, ap_device_count, ap_device_good_health_count, client_count, client_health_good_count, client_health_pct, wireless_client_count, wireless_client_good_health_count, wireless_client_health_pct, client_data_usage_bytes, network_device_count, network_device_good_health_count, issue_count, p1_issue_count, p2_issue_count, source_hierarchy, source_site_type
"""

OPAL_VELO_LINK = """
make_col logical_id:string(labels.logical_id),
    edge_name:string(labels.edge_name),
    link_name:string(labels.vceLinkName)
filter not is_null(logical_id) and not is_null(link_name)
timechart 5m,
    voice_score:avg(float64(VoiceScore)),
    video_score:avg(float64(VideoScore)),
    tx_score:avg(float64(TransactionalScore)),
    n_samples:count(),
    edge_name:last(edge_name),
    group_by(logical_id, link_name)
make_col bucket_end_utc:row_end_time()
make_table
pick_col bucket_end_utc, logical_id, edge_name, link_name, voice_score, video_score, tx_score, n_samples
"""

OPAL_VELO_HUB = """
make_col logical_id:string(labels.logical_id),
    edge_name:string(labels.edge_name),
    peer_name:string(labels.vcePathPeerName)
filter not is_null(logical_id) and not is_null(peer_name)
timechart 5m,
    voice_score:avg(float64(VoiceScore)),
    video_score:avg(float64(VideoScore)),
    tx_score:avg(float64(TransactionalScore)),
    n_samples:count(),
    edge_name:last(edge_name),
    group_by(logical_id, peer_name)
make_col bucket_end_utc:row_end_time()
make_table
pick_col bucket_end_utc, logical_id, edge_name, peer_name, voice_score, video_score, tx_score, n_samples
"""

def _auth_header() -> str:
    raw = _snowflake.get_generic_secret_string("cred")
    token = raw
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict) and "token" in parsed:
            token = parsed["token"]
    except Exception:
        pass
    token = str(token).strip()
    cred = token if " " in token else f"{CUSTOMER_ID} {token}"
    return f"Bearer {cred}"

def _parse_dt(val):
    if val is None or val == "":
        return None
    s = str(val).strip()
    if s.lstrip("-").isdigit():
        return datetime.fromtimestamp(int(s) / 1e9, tz=timezone.utc)
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc)

def _fmt_dt(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f") if dt is not None else None

def _flt(v):
    if v is None or v == "":
        return None
    try:
        return float(v)
    except Exception:
        return None

def _int(v):
    if v is None or v == "":
        return None
    try:
        return int(float(v))
    except Exception:
        return None

def _stage_load(session, tmp_tbl: str, ddl_cols: str, df: pd.DataFrame):
    tag = uuid.uuid4().hex[:12]
    local_path = f"/tmp/{tmp_tbl}_{tag}.parquet"
    stage_prefix = f"@QOE_VNEXT_INGEST_STAGE/{tmp_tbl}_{tag}"
    df.to_parquet(local_path, index=False)
    try:
        session.sql(f"CREATE OR REPLACE TRANSIENT TABLE {tmp_tbl} ({ddl_cols})").collect()
        session.file.put(local_path, stage_prefix, auto_compress=False, overwrite=True)
        session.sql(f"""
            COPY INTO {tmp_tbl}
            FROM {stage_prefix}
            FILE_FORMAT = (TYPE = PARQUET)
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        """).collect()
    finally:
        try:
            session.sql(f"REMOVE {stage_prefix}").collect()
        except Exception:
            pass
        if os.path.exists(local_path):
            os.remove(local_path)

def _fetch(auth, ds, opal, st, en, row_count: int = 100000):
    body = {
        "query": {"outputStage": "main", "stages": [{"stageID": "main", "input": [{"inputName": "src", "datasetId": str(ds)}], "pipeline": opal}]},
        "rowCount": str(row_count),
    }
    resp = requests.post(
        EXPORT_URL,
        params={"startTime": st.strftime("%Y-%m-%dT%H:%M:%SZ"), "endTime": en.strftime("%Y-%m-%dT%H:%M:%SZ")},
        headers={"Authorization": auth, "Content-Type": "application/json", "Accept": "application/x-ndjson"},
        json=body,
        timeout=(10, 180),
    )
    if resp.status_code != 200:
        raise RuntimeError(f"Backfill Observe ds={ds} {st}..{en} HTTP {resp.status_code}")
    return [json.loads(l) for l in resp.text.splitlines() if l.strip()]

def _align_mid_5m(st: datetime, en: datetime):
    mid_epoch = int((st.timestamp() + en.timestamp()) // 2)
    aligned_epoch = (mid_epoch // 300) * 300
    mid = datetime.fromtimestamp(aligned_epoch, tz=timezone.utc)
    if mid <= st:
        aligned_epoch += 300
        mid = datetime.fromtimestamp(aligned_epoch, tz=timezone.utc)
    if mid <= st or mid >= en:
        return None
    return mid

def _filter_owned_buckets(rows: list, own_start: datetime, own_end: datetime, bucket_col: str | None):
    if not bucket_col:
        return rows
    kept = []
    for r in rows:
        be_dt = _parse_dt(r.get(bucket_col))
        if be_dt is not None and own_start < be_dt <= own_end:
            kept.append(r)
    return kept

def _fetch_checked(
    auth,
    ds,
    opal,
    st,
    en,
    row_count: int = 100000,
    min_window_s: int = 300,
    lookback_minutes: int = 0,
    bucket_col: str | None = None,
):
    query_start = st - timedelta(minutes=lookback_minutes) if lookback_minutes > 0 else st
    rows = _fetch(auth, ds, opal, query_start, en, row_count=row_count)
    if len(rows) < row_count:
        return _filter_owned_buckets(rows, st, en, bucket_col), False
    span_s = (en - st).total_seconds()
    if span_s <= min_window_s:
        return _filter_owned_buckets(rows, st, en, bucket_col), True
    mid = _align_mid_5m(st, en)
    if mid is None:
        return _filter_owned_buckets(rows, st, en, bucket_col), True
    left_rows, left_trunc = _fetch_checked(
        auth, ds, opal, st, mid, row_count=row_count, min_window_s=min_window_s,
        lookback_minutes=lookback_minutes, bucket_col=bucket_col,
    )
    right_rows, right_trunc = _fetch_checked(
        auth, ds, opal, mid, en, row_count=row_count, min_window_s=min_window_s,
        lookback_minutes=lookback_minutes, bucket_col=bucket_col,
    )
    return left_rows + right_rows, (left_trunc or right_trunc)


SITE_CODE_RE = re.compile(r"^[A-Z]{2}[A-Z0-9]{5}$")
IPV4_RE = re.compile(r"^\d{1,3}(?:\.\d{1,3}){3}$")
BAD_SITE_TOKENS = {"IPSI", ".FACILITY", "FACILITY", "UNKNOWN", "NONE", "NULL"}

OPAL_SW_NODE_5M = """
filter string(resource_attributes['service.name']) = "solarwinds-swis-poller"
    and (metric = "solarwinds.node.up"
         or metric = "solarwinds.node.status"
         or metric = "solarwinds.node.unmanaged"
         or metric = "solarwinds.node.response_time_ms"
         or metric = "solarwinds.node.packet_loss_percent"
         or metric = "solarwinds.node.cpu_load_percent"
         or metric = "solarwinds.node.memory_used_percent"
         or metric = "solarwinds.node.uptime_seconds")
make_col node_id:int64(attributes['node.id']),
    node_caption:string(attributes['node.caption']),
    node_ip:string(attributes['node.ip']),
    node_facility:string(attributes['node.facility']),
    node_vendor:string(attributes['node.vendor']),
    node_platform:string(attributes['node.platform']),
    node_tier:string(attributes['node.tier_level']),
    fac_tok:upper(split_part(string(attributes['node.facility']), " ", 1)),
    cap_tok:upper(split_part(string(attributes['node.caption']), "-", 1))
make_col fac_clean:if(strlen(fac_tok) = 9 and ends_with(fac_tok, "NT"), substring(fac_tok, 0, 7), fac_tok),
    cap_clean:if(strlen(cap_tok) = 9 and ends_with(cap_tok, "NT"), substring(cap_tok, 0, 7), cap_tok)
make_col site_code:if(strlen(fac_clean) = 7 and match_regex(fac_clean, /^[A-Z]{2}[A-Z0-9]{5}$/), fac_clean, if(strlen(cap_clean) = 7 and match_regex(cap_clean, /^[A-Z]{2}[A-Z0-9]{5}$/), cap_clean, string_null()))
filter not is_null(node_id)
timechart 5m,
    node_up:last_not_null(if(metric = "solarwinds.node.up", float64(value), float64_null())),
    node_status:last_not_null(if(metric = "solarwinds.node.status", float64(value), float64_null())),
    unmanaged:last_not_null(if(metric = "solarwinds.node.unmanaged", float64(value), float64_null())),
    response_time_ms:avg(if(metric = "solarwinds.node.response_time_ms", float64(value), float64_null())),
    packet_loss_pct:max(if(metric = "solarwinds.node.packet_loss_percent", float64(value), float64_null())),
    cpu_load_pct:avg(if(metric = "solarwinds.node.cpu_load_percent", float64(value), float64_null())),
    memory_used_pct:avg(if(metric = "solarwinds.node.memory_used_percent", float64(value), float64_null())),
    uptime_seconds:last_not_null(if(metric = "solarwinds.node.uptime_seconds", float64(value), float64_null())),
    node_caption:last_not_null(node_caption),
    node_ip:last_not_null(node_ip),
    node_facility:last_not_null(node_facility),
    node_vendor:last_not_null(node_vendor),
    node_platform:last_not_null(node_platform),
    node_tier:last_not_null(node_tier),
    site_code:last_not_null(site_code),
    group_by(node_id)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_table
pick_col bucket_start_utc, bucket_end_utc, node_id, node_caption, node_ip, site_code, node_facility, node_vendor, node_platform, node_tier, node_up, node_status, unmanaged, response_time_ms, packet_loss_pct, cpu_load_pct, memory_used_pct, uptime_seconds
"""

# Customize interface-caption uplink tag markers (e.g., ((W)), ((L)), ((M)), ((WLC)), ((TA))) to match your network naming convention.
OPAL_SW_IFACE_SITE_5M = """
filter string(resource_attributes['service.name']) = "solarwinds-swis-poller"
    and starts_with(metric, "solarwinds.interface.")
make_col node_id:int64(attributes['node.id']),
    iface_id:int64(attributes['interface.id']),
    iface_caption:string(attributes['interface.caption']),
    fac_tok:upper(split_part(string(attributes['node.facility']), " ", 1)),
    cap_tok:upper(split_part(string(attributes['node.caption']), "-", 1))
make_col fac_clean:if(strlen(fac_tok) = 9 and ends_with(fac_tok, "NT"), substring(fac_tok, 0, 7), fac_tok),
    cap_clean:if(strlen(cap_tok) = 9 and ends_with(cap_tok, "NT"), substring(cap_tok, 0, 7), cap_tok)
make_col site_code:if(strlen(fac_clean) = 7 and match_regex(fac_clean, /^[A-Z]{2}[A-Z0-9]{5}$/), fac_clean, if(strlen(cap_clean) = 7 and match_regex(cap_clean, /^[A-Z]{2}[A-Z0-9]{5}$/), cap_clean, string_null()))
filter not is_null(iface_id) and not is_null(site_code)
timechart 5m,
    iface_status:last_not_null(if(metric = "solarwinds.interface.status", float64(value), float64_null())),
    in_util_pct:max(if(metric = "solarwinds.interface.in_util_percent", float64(value), float64_null())),
    out_util_pct:max(if(metric = "solarwinds.interface.out_util_percent", float64(value), float64_null())),
    in_errors_hr:max(if(metric = "solarwinds.interface.in_errors_hour", float64(value), float64_null())),
    out_errors_hr:max(if(metric = "solarwinds.interface.out_errors_hour", float64(value), float64_null())),
    in_discards_hr:max(if(metric = "solarwinds.interface.in_discards_hour", float64(value), float64_null())),
    out_discards_hr:max(if(metric = "solarwinds.interface.out_discards_hour", float64(value), float64_null())),
    site_code:last_not_null(site_code),
    iface_caption:last_not_null(iface_caption),
    group_by(iface_id)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time(),
    is_wan_or_uplink:contains(iface_caption, "((W))") or contains(iface_caption, "((L))") or contains(iface_caption, "((M))") or contains(iface_caption, "((WLC))") or contains(iface_caption, "((TA))")
make_table
statsby
    n_interfaces:count(),
    n_up:sum(if(iface_status = 1.0, 1, 0)),
    n_down:sum(if(iface_status = 2.0, 1, 0)),
    n_uplink_down:sum(if(iface_status = 2.0 and is_wan_or_uplink, 1, 0)),
    n_high_util_80:sum(if(coalesce(in_util_pct, 0.0) >= 80.0 or coalesce(out_util_pct, 0.0) >= 80.0, 1, 0)),
    n_high_util_90:sum(if(coalesce(in_util_pct, 0.0) >= 90.0 or coalesce(out_util_pct, 0.0) >= 90.0, 1, 0)),
    n_with_errors:sum(if(coalesce(in_errors_hr, 0.0) >= 10.0 or coalesce(out_errors_hr, 0.0) >= 10.0, 1, 0)),
    max_util_pct:max(if(coalesce(in_util_pct, 0.0) >= coalesce(out_util_pct, 0.0), in_util_pct, out_util_pct)),
    total_errors_hr:sum(coalesce(in_errors_hr, 0.0) + coalesce(out_errors_hr, 0.0)),
    total_discards_hr:sum(coalesce(in_discards_hr, 0.0) + coalesce(out_discards_hr, 0.0)),
    group_by(bucket_start_utc, bucket_end_utc, site_code)
"""

OPAL_SW_EVENTS_5M = """
filter string(resource_attributes['service.name']) = "solarwinds-swis-poller"
make_col sw_dataset:string(attributes['solarwinds.dataset'])
filter sw_dataset = "alert_active" or sw_dataset = "node_state_change" or sw_dataset = "routing_neighbor" or sw_dataset = "interface_issue"
make_col event_time_utc:timestamp,
    severity_text:string(fields['severity_text']),
    node_id:int64(attributes['node.id']),
    node_caption:string(attributes['node.caption']),
    node_ip:string(attributes['node.ip']),
    node_facility:string(attributes['node.facility']),
    node_vendor:string(attributes['node.vendor']),
    node_tier:string(attributes['node.tier_level']),
    fac_tok:upper(split_part(string(attributes['node.facility']), " ", 1)),
    cap_tok:upper(split_part(string(attributes['node.caption']), "-", 1)),
    alert_name:string(attributes['alert.name']),
    alert_object_type:string(attributes['alert.entity_type']),
    alert_state:coalesce(string(attributes['node.status_desc']), string(attributes['interface.status_desc']), string(attributes['alert.severity'])),
    neighbor_ip:string(attributes['neighbor.ip']),
    protocol_name:string(attributes['neighbor.protocol']),
    routing_status:string(attributes['neighbor.protocol_status_desc']),
    alert_id:coalesce(string(attributes['alert.active_id']), string(attributes['alert.object_id']), string(attributes['alert.id'])),
    neighbor_id:coalesce(string(attributes['neighbor.id']), string(attributes['neighbor.neighbor_id'])),
    interface_name:coalesce(string(attributes['interface.name']), string(attributes['interface.caption'])),
    raw_summary:coalesce(string(attributes['alert.entity_caption']), string(attributes['node.status_desc']), string(attributes['interface.status_desc']), string(attributes['neighbor.protocol_status_desc']))
make_col fac_clean:if(strlen(fac_tok) = 9 and ends_with(fac_tok, "NT"), substring(fac_tok, 0, 7), fac_tok),
    cap_clean:if(strlen(cap_tok) = 9 and ends_with(cap_tok, "NT"), substring(cap_tok, 0, 7), cap_tok)
make_col site_code:if(strlen(fac_clean) = 7 and match_regex(fac_clean, /^[A-Z]{2}[A-Z0-9]{5}$/), fac_clean, if(strlen(cap_clean) = 7 and match_regex(cap_clean, /^[A-Z]{2}[A-Z0-9]{5}$/), cap_clean, string_null()))
make_table
pick_col event_time_utc, sw_dataset, severity_text, site_code, node_id, node_caption, node_ip, node_facility, node_vendor, node_tier, alert_id, neighbor_id, alert_name, alert_object_type, alert_state, neighbor_ip, protocol_name, routing_status, interface_name, raw_summary
"""

OPAL_SYSLOG_SITE_5M = """
make_col host_raw:upper(split_part(string(hostname), ".", 1)),
    msg_upper:upper(coalesce(string(message), string(body), ""))
make_col host_prefix:split_part(host_raw, "-", 1)
make_col site_code:if(strlen(host_prefix) = 9 and ends_with(host_prefix, "NT"), substring(host_prefix, 0, 7), if(strlen(host_prefix) = 8 and ends_with(host_prefix, "NT"), substring(host_prefix, 0, 6), host_prefix))
filter strlen(site_code) = 7 and match_regex(site_code, /^[A-Z]{2}[A-Z0-9]{5}$/)
timechart 5m,
    total_events:count(),
    link_updown_events:sum(if(contains(msg_upper, "LINK-3-UPDOWN") or contains(msg_upper, "LINEPROTO-5-UPDOWN") or contains(msg_upper, "LINK_UPDOWN"), 1, 0)),
    bgp_ospf_events:sum(if(contains(msg_upper, "%BGP-") or contains(msg_upper, "%OSPF-") or contains(msg_upper, "ADJCHANGE"), 1, 0)),
    env_power_events:sum(if(contains(msg_upper, "%PLATFORM_ENV") or contains(msg_upper, "%ENV-") or contains(msg_upper, "%ENVMON-") or contains(msg_upper, "POWER") or contains(msg_upper, "FAN_FAIL") or match_regex(msg_upper, /(^|[^A-Z0-9])(TEMP(ERATURE)?|OVERTEMP|THERMAL)([^A-Z0-9]|$)/), 1, 0)),
    wlc_events:sum(if(contains(msg_upper, "APF") or contains(msg_upper, "CAPWAP") or contains(msg_upper, "DOT11") or contains(msg_upper, "LWAPP"), 1, 0)),
    firewall_deny_events:sum(if(contains(msg_upper, "DENY") or contains(msg_upper, "THREAT") or contains(msg_upper, "DROP"), 1, 0)),
    distinct_hosts:count_distinct_exact(string(hostname)),
    group_by(site_code)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_table
pick_col bucket_start_utc, bucket_end_utc, site_code, total_events, link_updown_events, bgp_ospf_events, env_power_events, wlc_events, firewall_deny_events, distinct_hosts
"""

def _clean_site_code(*candidates):
    for raw in candidates:
        if raw is None:
            continue
        s = str(raw).strip().upper()
        if not s or s in BAD_SITE_TOKENS or IPV4_RE.match(s) or s.startswith("."):
            continue
        tok = re.split(r"[\s\-._/]+", s)[0]
        if not tok or tok in BAD_SITE_TOKENS or IPV4_RE.match(tok):
            continue
        if len(tok) == 9 and tok.endswith("NT"):
            tok = tok[:7]
        elif len(tok) == 8 and tok.endswith("NT"):
            tok = tok[:6]
        if SITE_CODE_RE.match(tok):
            return tok
    return None

PII_BEARER_JWT_PAT_RE = re.compile(
    r"(?:\bBearer\s+(?:\d+\s+)?[A-Za-z0-9._~+/=-]{16,}|\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b|\b(?:github_pat|ghp|gho|ghu|ghs|ghr|pat|sfpat)_[A-Za-z0-9_]{16,}\b)",
    re.IGNORECASE,
)
PII_MRN_RE = re.compile(r"\b(?:MRN|Medical\s+Record\s+Number)\s*[:=#]?\s*[A-Z0-9-]{6,14}\b", re.IGNORECASE)
PII_EMAIL_UPN_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
PII_SSN_RE = re.compile(
    r"(?<!\d)(?:\d{3}-\d{2}-\d{4}|\b(?:SSN|Social\s+Security(?:\s+(?:Number|Num|No|#))?)\s*[:=#-]?\s*\d{3}[-.\s]?\d{2}[-.\s]?\d{4})(?!\d)",
    re.IGNORECASE,
)
PII_MAC_RE = re.compile(r"\b(?:[0-9A-Fa-f]{2}[:-]){5}[0-9A-Fa-f]{2}\b|\b(?:[0-9A-Fa-f]{4}\.){2}[0-9A-Fa-f]{4}\b")
PII_PHONE_RE = re.compile(
    r"(?<!\d)(?:\+1\d{10}|(?:\+?1[-.\s]?)?(?:\(\d{3}\)[-.\s]?\d{3}[-.\s]?\d{4}|\d{3}[-.\s]\d{3}[-.\s]?\d{4})|\b(?:(?:phone|tel|mobile|cell|lcon|contact|call)(?:\s+(?:phone|number|num|no))?\s*[:=#-]?\s*)(?:\+?1)?\d{10})(?!\d)",
    re.IGNORECASE,
)

def _sanitize_sw_text(val, limit=256):
    if val is None:
        return None
    s = str(val).strip()
    if not s:
        return None
    s = PII_BEARER_JWT_PAT_RE.sub("[REDACTED_TOKEN]", s)
    s = PII_MRN_RE.sub("[REDACTED_MRN]", s)
    s = PII_EMAIL_UPN_RE.sub("[REDACTED_EMAIL]", s)
    s = PII_SSN_RE.sub("[REDACTED_SSN]", s)
    s = PII_MAC_RE.sub("[REDACTED_MAC]", s)
    s = PII_PHONE_RE.sub("[REDACTED_PHONE]", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s[:limit] if s else None

def _build_sw_event_row(r: dict, now_str: str):
    ev_dt = _parse_dt(r.get("event_time_utc"))
    sw_ds = r.get("sw_dataset")
    if ev_dt is None or not sw_ds:
        return None
    nid = _int(r.get("node_id"))
    sc = _clean_site_code(r.get("site_code"), r.get("node_facility"), r.get("node_caption"))
    node_caption = _sanitize_sw_text(r.get("node_caption"), 512)
    node_ip = _sanitize_sw_text(r.get("node_ip"), 64)
    alert_name = _sanitize_sw_text(r.get("alert_name"), 512)
    alert_object_type = _sanitize_sw_text(r.get("alert_object_type"), 128)
    alert_state = _sanitize_sw_text(r.get("alert_state"), 128)
    neighbor_ip = _sanitize_sw_text(r.get("neighbor_ip"), 64)
    protocol_name = _sanitize_sw_text(r.get("protocol_name"), 64)
    routing_status = _sanitize_sw_text(r.get("routing_status"), 128)
    alert_id = _sanitize_sw_text(r.get("alert_id"), 128)
    neighbor_id = _sanitize_sw_text(r.get("neighbor_id"), 128)
    interface_name = _sanitize_sw_text(r.get("interface_name"), 256)
    event_summary = _sanitize_sw_text(r.get("raw_summary") or r.get("event_summary"), 256)
    dev_key = str(nid) if nid is not None else (node_ip or node_caption or sc or "").strip().upper()
    ds_low = str(sw_ds).strip().lower()
    if ds_low == "alert_active":
        raw_obj_key = "|".join([
            "ALERT",
            dev_key,
            (alert_object_type or "").strip().upper(),
            (alert_name or "").strip().upper(),
            (interface_name or "").strip().upper(),
            (event_summary or "").strip().upper(),
        ])
    elif ds_low == "routing_neighbor":
        raw_obj_key = "|".join([
            "NBR",
            dev_key,
            (protocol_name or "").strip().upper(),
            (neighbor_ip or "").strip().upper(),
            (interface_name or "").strip().upper(),
        ])
    else:
        raw_obj_key = "|".join([ds_low.upper(), dev_key, (interface_name or "").strip().upper()])
    source_object_key = hashlib.sha256(raw_obj_key.encode("utf-8")).hexdigest()
    ev_parts = [
        _fmt_dt(ev_dt),
        str(sw_ds)[:64],
        str(nid if nid is not None else ""),
        alert_id or "",
        neighbor_id or "",
        alert_name or "",
        alert_object_type or "",
        alert_state or "",
        neighbor_ip or "",
        protocol_name or "",
        routing_status or "",
        interface_name or "",
        event_summary or "",
    ]
    if nid is None:
        ev_parts.extend([sc or "", node_caption or "", node_ip or ""])
    ev_key = "|".join(ev_parts)
    return {
        "EVENT_HASH": hashlib.sha256(ev_key.encode("utf-8")).hexdigest(),
        "EVENT_TIME_UTC": _fmt_dt(ev_dt),
        "SW_DATASET": str(sw_ds)[:64],
        "SEVERITY_TEXT": _sanitize_sw_text(r.get("severity_text"), 32),
        "SITE_CODE": sc,
        "NODE_ID": nid,
        "NODE_CAPTION": node_caption,
        "NODE_IP": node_ip,
        "NODE_FACILITY": _sanitize_sw_text(r.get("node_facility"), 512),
        "NODE_VENDOR": _sanitize_sw_text(r.get("node_vendor"), 256),
        "NODE_TIER": _sanitize_sw_text(r.get("node_tier"), 64),
        "ALERT_NAME": alert_name,
        "ALERT_OBJECT_TYPE": alert_object_type,
        "ALERT_STATE": alert_state,
        "NEIGHBOR_IP": neighbor_ip,
        "PROTOCOL_NAME": protocol_name,
        "ROUTING_STATUS": routing_status,
        "INTERFACE_NAME": interface_name,
        "EVENT_SUMMARY": event_summary,
        "SOURCE_OBJECT_KEY": source_object_key,
        "INGESTED_AT_UTC": now_str,
    }

def _to_bool(val):
    if val is None or val == "":
        return None
    if isinstance(val, bool):
        return val
    try:
        return float(val) != 0.0
    except Exception:
        return str(val).strip().lower() in ("true", "1", "yes")

def _chunks(start_dt, end_dt, hours):
    cur = start_dt
    out = []
    step = timedelta(hours=hours)
    while cur < end_dt:
        nxt = min(cur + step, end_dt)
        out.append((cur, nxt))
        cur = nxt
    return out

def _chunks_minutes(start_dt, end_dt, minutes):
    cur = start_dt
    out = []
    step = timedelta(minutes=minutes)
    while cur < end_dt:
        nxt = min(cur + step, end_dt)
        out.append((cur, nxt))
        cur = nxt
    return out

def run(session, p_start_utc, p_end_utc, p_include_raw7_hours=26):
    global CUSTOMER_ID, EXPORT_URL
    cfg = _load_platform_config(session)
    CUSTOMER_ID = cfg["OBSERVE_CUSTOMER_ID"]
    EXPORT_URL = f"https://{CUSTOMER_ID}.observeinc.com/v1/meta/export/query"
    ds_prom = cfg["DS_SDWAN_PROMETHEUS"]
    ds_edges = cfg["DS_SDWAN_EDGES"]
    ds_wl = cfg["DS_WIRELESS_HEALTH"]
    ds_sw_metrics = cfg["DS_SOLARWINDS_METRICS"]
    ds_sw_logs = cfg["DS_SOLARWINDS_LOGS"]
    ds_syslog = cfg["DS_SYSLOG_ALL_LOGS"]
    run_id = f"bf_{uuid.uuid4().hex[:12]}"
    t0 = time.perf_counter()
    now_str = _fmt_dt(datetime.now(timezone.utc))
    start_dt = _parse_dt(p_start_utc)
    end_dt = _parse_dt(p_end_utc)
    auth = _auth_header()

    link_chunks = _chunks(start_dt, end_dt, 4)
    eq_chunks = _chunks(start_dt, end_dt, 6)
    hb_chunks = _chunks(start_dt, end_dt, 6)
    wl_chunks = _chunks(start_dt, end_dt, 12)
    sw_node_chunks = _chunks_minutes(start_dt, end_dt, 30)
    sw_chunks = _chunks(start_dt, end_dt, 2)

    counts = {"link_feat": 0, "edge_qual": 0, "hb": 0, "wireless": 0, "sw_node": 0, "sw_iface_site": 0, "sw_events": 0, "syslog_site": 0}
    details = {}
    stream_issues = []

    def _iter_chunk_batches(seq, batch_size=4):
        for idx in range(0, len(seq), batch_size):
            yield seq[idx : idx + batch_size]

    def _mark_trunc(flag_key, issue_tag):
        details[flag_key] = True
        if issue_tag not in stream_issues:
            stream_issues.append(issue_tag)

    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            for batch in _iter_chunk_batches(eq_chunks, 4):
                futs = [(cs, ce, pool.submit(_fetch_checked, auth, ds_prom, OPAL_EDGE_QUAL, cs, ce, 100000, 300, 15, "bucket_end_utc")) for cs, ce in batch]
                eq_rows = []
                for cs, ce, f in futs:
                    chunk_rows, truncated = f.result()
                    if truncated:
                        _mark_trunc("edge_qual_truncated", "edge_qual:truncated")
                    for r in chunk_rows:
                        bs_dt = _parse_dt(r.get("bucket_start_utc"))
                        be_dt = _parse_dt(r.get("bucket_end_utc"))
                        if bs_dt is None or be_dt is None or be_dt <= cs or be_dt > ce or not r.get("logical_id"):
                            continue
                        eq_rows.append({
                            "BUCKET_START_UTC": _fmt_dt(bs_dt), "BUCKET_END_UTC": _fmt_dt(be_dt),
                            "LOGICAL_ID": str(r["logical_id"]), "DIRECTION": str(r["direction"]),
                            "N_LATENCY_SAMPLES": _int(r.get("n_latency_samples")) or 0, "AVG_LATENCY_MS": _flt(r.get("avg_latency_ms")),
                            "N_JITTER_SAMPLES": _int(r.get("n_jitter_samples")) or 0, "AVG_JITTER_MS": _flt(r.get("avg_jitter_ms")),
                            "N_LOSS_SAMPLES": _int(r.get("n_loss_samples")) or 0, "LOST_PKTS_SUM": _flt(r.get("lost_pkts_total")),
                            "TOTAL_PKTS_SUM": _flt(r.get("total_pkts_total")), "LOSS_PCT": _flt(r.get("loss_pct")),
                            "INGESTED_AT_UTC": now_str,
                        })
                    chunk_rows = None
                futs = None
                if eq_rows:
                    tmp = f"STG_BF_EQ_{uuid.uuid4().hex[:8].upper()}"
                    ddl = "BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), LOGICAL_ID VARCHAR(256), DIRECTION VARCHAR(4), N_LATENCY_SAMPLES NUMBER(10,0), AVG_LATENCY_MS FLOAT, N_JITTER_SAMPLES NUMBER(10,0), AVG_JITTER_MS FLOAT, N_LOSS_SAMPLES NUMBER(10,0), LOST_PKTS_SUM FLOAT, TOTAL_PKTS_SUM FLOAT, LOSS_PCT FLOAT, INGESTED_AT_UTC VARCHAR(64)"
                    try:
                        _stage_load(session, tmp, ddl, pd.DataFrame(eq_rows))
                        session.sql(f"""
                            MERGE INTO QOE_LIVE_RAW_EDGE_QUALITY_5M t
                            USING (
                                SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                                       TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                                       LOGICAL_ID, DIRECTION, N_LATENCY_SAMPLES, AVG_LATENCY_MS,
                                       N_JITTER_SAMPLES, AVG_JITTER_MS, N_LOSS_SAMPLES, LOST_PKTS_SUM,
                                       TOTAL_PKTS_SUM, LOSS_PCT,
                                       TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                                FROM {tmp}
                                QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, LOGICAL_ID, DIRECTION ORDER BY INGESTED_AT_UTC DESC) = 1
                            ) s
                            ON t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.LOGICAL_ID = s.LOGICAL_ID AND t.DIRECTION = s.DIRECTION
                            WHEN MATCHED THEN UPDATE SET BUCKET_START_UTC=s.BUCKET_START_UTC, N_LATENCY_SAMPLES=s.N_LATENCY_SAMPLES, AVG_LATENCY_MS=s.AVG_LATENCY_MS, N_JITTER_SAMPLES=s.N_JITTER_SAMPLES, AVG_JITTER_MS=s.AVG_JITTER_MS, N_LOSS_SAMPLES=s.N_LOSS_SAMPLES, LOST_PKTS_SUM=s.LOST_PKTS_SUM, TOTAL_PKTS_SUM=s.TOTAL_PKTS_SUM, LOSS_PCT=s.LOSS_PCT, INGESTED_AT_UTC=s.INGESTED_AT_UTC
                            WHEN NOT MATCHED THEN INSERT (BUCKET_START_UTC, BUCKET_END_UTC, LOGICAL_ID, DIRECTION, N_LATENCY_SAMPLES, AVG_LATENCY_MS, N_JITTER_SAMPLES, AVG_JITTER_MS, N_LOSS_SAMPLES, LOST_PKTS_SUM, TOTAL_PKTS_SUM, LOSS_PCT, INGESTED_AT_UTC)
                            VALUES (s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.LOGICAL_ID, s.DIRECTION, s.N_LATENCY_SAMPLES, s.AVG_LATENCY_MS, s.N_JITTER_SAMPLES, s.AVG_JITTER_MS, s.N_LOSS_SAMPLES, s.LOST_PKTS_SUM, s.TOTAL_PKTS_SUM, s.LOSS_PCT, s.INGESTED_AT_UTC)
                        """).collect()
                        counts["edge_qual"] += len(eq_rows)
                    finally:
                        session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()
                    eq_rows = None

        with ThreadPoolExecutor(max_workers=4) as pool:
            for batch in _iter_chunk_batches(hb_chunks, 4):
                futs = [(cs, ce, pool.submit(_fetch_checked, auth, ds_prom, OPAL_HB, cs, ce, 100000, 300, 0, "bucket_end_utc")) for cs, ce in batch]
                hb_rows = []
                for cs, ce, f in futs:
                    chunk_rows, truncated = f.result()
                    if truncated:
                        _mark_trunc("hb_truncated", "hb:truncated")
                    for r in chunk_rows:
                        bs_dt = _parse_dt(r.get("bucket_start_utc"))
                        be_dt = _parse_dt(r.get("bucket_end_utc"))
                        if bs_dt is None or be_dt is None or be_dt <= cs or be_dt > ce or not r.get("logical_id"):
                            continue
                        hb_rows.append({
                            "BUCKET_START_UTC": _fmt_dt(bs_dt), "BUCKET_END_UTC": _fmt_dt(be_dt),
                            "LOGICAL_ID": str(r["logical_id"]),
                            "N_SUCCESS_POLLS": _int(r.get("n_success_polls")) or 0,
                            "N_NULL_PLACEHOLDER_ROWS": _int(r.get("n_null_placeholder_rows")) or 0,
                            "BUCKET_LAST_SUCCESS_TS_UTC": _fmt_dt(_parse_dt(r.get("bucket_last_success_ts_utc"))),
                            "BUCKET_LAST_POLL_TS_UTC": _fmt_dt(_parse_dt(r.get("bucket_last_poll_ts_utc"))),
                            "INGESTED_AT_UTC": now_str,
                        })
                    chunk_rows = None
                futs = None
                if hb_rows:
                    tmp = f"STG_BF_HB_{uuid.uuid4().hex[:8].upper()}"
                    ddl = "BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), LOGICAL_ID VARCHAR(256), N_SUCCESS_POLLS NUMBER(10,0), N_NULL_PLACEHOLDER_ROWS NUMBER(10,0), BUCKET_LAST_SUCCESS_TS_UTC VARCHAR(64), BUCKET_LAST_POLL_TS_UTC VARCHAR(64), INGESTED_AT_UTC VARCHAR(64)"
                    try:
                        _stage_load(session, tmp, ddl, pd.DataFrame(hb_rows))
                        session.sql(f"""
                            MERGE INTO QOE_LIVE_RAW_EDGE_HEARTBEAT_5M t
                            USING (
                                SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                                       TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                                       LOGICAL_ID, N_SUCCESS_POLLS, N_NULL_PLACEHOLDER_ROWS,
                                       TRY_TO_TIMESTAMP_NTZ(BUCKET_LAST_SUCCESS_TS_UTC) AS BUCKET_LAST_SUCCESS_TS_UTC,
                                       TRY_TO_TIMESTAMP_NTZ(BUCKET_LAST_POLL_TS_UTC) AS BUCKET_LAST_POLL_TS_UTC,
                                       TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                                FROM {tmp}
                                QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, LOGICAL_ID ORDER BY INGESTED_AT_UTC DESC) = 1
                            ) s
                            ON t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.LOGICAL_ID = s.LOGICAL_ID
                            WHEN MATCHED THEN UPDATE SET BUCKET_START_UTC=s.BUCKET_START_UTC, N_SUCCESS_POLLS=s.N_SUCCESS_POLLS, N_NULL_PLACEHOLDER_ROWS=s.N_NULL_PLACEHOLDER_ROWS, BUCKET_LAST_SUCCESS_TS_UTC=s.BUCKET_LAST_SUCCESS_TS_UTC, BUCKET_LAST_POLL_TS_UTC=s.BUCKET_LAST_POLL_TS_UTC, INGESTED_AT_UTC=s.INGESTED_AT_UTC
                            WHEN NOT MATCHED THEN INSERT (BUCKET_START_UTC, BUCKET_END_UTC, LOGICAL_ID, N_SUCCESS_POLLS, N_NULL_PLACEHOLDER_ROWS, BUCKET_LAST_SUCCESS_TS_UTC, BUCKET_LAST_POLL_TS_UTC, INGESTED_AT_UTC)
                            VALUES (s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.LOGICAL_ID, s.N_SUCCESS_POLLS, s.N_NULL_PLACEHOLDER_ROWS, s.BUCKET_LAST_SUCCESS_TS_UTC, s.BUCKET_LAST_POLL_TS_UTC, s.INGESTED_AT_UTC)
                        """).collect()
                        counts["hb"] += len(hb_rows)
                    finally:
                        session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()
                    hb_rows = None

        with ThreadPoolExecutor(max_workers=4) as pool:
            for batch in _iter_chunk_batches(wl_chunks, 4):
                futs = [(cs, ce, pool.submit(_fetch_checked, auth, ds_wl, OPAL_WIRELESS, cs, ce, 100000, 300, 0, "bucket_end_utc")) for cs, ce in batch]
                wl_rows = []
                for cs, ce, f in futs:
                    chunk_rows, truncated = f.result()
                    if truncated:
                        _mark_trunc("wireless_truncated", "wireless:truncated")
                    for r in chunk_rows:
                        bs_dt = _parse_dt(r.get("bucket_start_utc"))
                        be_dt = _parse_dt(r.get("bucket_end_utc"))
                        if bs_dt is None or be_dt is None or be_dt <= cs or be_dt > ce or not r.get("site_id") or not r.get("site_code"):
                            continue
                        wl_rows.append({
                            "BUCKET_START_UTC": _fmt_dt(bs_dt), "BUCKET_END_UTC": _fmt_dt(be_dt),
                            "SITE_ID": str(r["site_id"]), "SITE_CODE": str(r["site_code"]).strip().upper(),
                            "N_SITE_SAMPLES": _int(r.get("n_site_samples")) or 0,
                            "AP_DEVICE_COUNT": _int(r.get("ap_device_count")),
                            "AP_DEVICE_GOOD_HEALTH_COUNT": _int(r.get("ap_device_good_health_count")),
                            "CLIENT_COUNT": _int(r.get("client_count")),
                            "CLIENT_HEALTH_GOOD_COUNT": _int(r.get("client_health_good_count")),
                            "CLIENT_HEALTH_PCT": _flt(r.get("client_health_pct")),
                            "WIRELESS_CLIENT_COUNT": _int(r.get("wireless_client_count")),
                            "WIRELESS_CLIENT_GOOD_HEALTH_COUNT": _int(r.get("wireless_client_good_health_count")),
                            "WIRELESS_CLIENT_HEALTH_PCT": _flt(r.get("wireless_client_health_pct")),
                            "CLIENT_DATA_USAGE_BYTES": _int(r.get("client_data_usage_bytes")),
                            "NETWORK_DEVICE_COUNT": _int(r.get("network_device_count")),
                            "NETWORK_DEVICE_GOOD_HEALTH_COUNT": _int(r.get("network_device_good_health_count")),
                            "ISSUE_COUNT": _int(r.get("issue_count")),
                            "P1_ISSUE_COUNT": _int(r.get("p1_issue_count")),
                            "P2_ISSUE_COUNT": _int(r.get("p2_issue_count")),
                            "SOURCE_HIERARCHY": (str(r.get("source_hierarchy")) if r.get("source_hierarchy") is not None else ""),
                            "SOURCE_SITE_TYPE": (str(r.get("source_site_type")) if r.get("source_site_type") is not None else None),
                            "INGESTED_AT_UTC": now_str,
                        })
                    chunk_rows = None
                futs = None
                if wl_rows:
                    tmp = f"STG_BF_WL_{uuid.uuid4().hex[:8].upper()}"
                    ddl = "BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), SITE_ID VARCHAR(64), SITE_CODE VARCHAR(64), N_SITE_SAMPLES NUMBER(10,0), AP_DEVICE_COUNT NUMBER(10,0), AP_DEVICE_GOOD_HEALTH_COUNT NUMBER(10,0), CLIENT_COUNT NUMBER(10,0), CLIENT_HEALTH_GOOD_COUNT NUMBER(10,0), CLIENT_HEALTH_PCT FLOAT, WIRELESS_CLIENT_COUNT NUMBER(10,0), WIRELESS_CLIENT_GOOD_HEALTH_COUNT NUMBER(10,0), WIRELESS_CLIENT_HEALTH_PCT FLOAT, CLIENT_DATA_USAGE_BYTES NUMBER(20,0), NETWORK_DEVICE_COUNT NUMBER(10,0), NETWORK_DEVICE_GOOD_HEALTH_COUNT NUMBER(10,0), ISSUE_COUNT NUMBER(10,0), P1_ISSUE_COUNT NUMBER(10,0), P2_ISSUE_COUNT NUMBER(10,0), SOURCE_HIERARCHY VARCHAR(1024), SOURCE_SITE_TYPE VARCHAR(128), INGESTED_AT_UTC VARCHAR(64)"
                    try:
                        _stage_load(session, tmp, ddl, pd.DataFrame(wl_rows))
                        session.sql(f"""
                            MERGE INTO QOE_LIVE_RAW_WIRELESS_5M t
                            USING (
                                SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                                       TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                                       SITE_ID, SITE_CODE, N_SITE_SAMPLES, AP_DEVICE_COUNT, AP_DEVICE_GOOD_HEALTH_COUNT,
                                       CLIENT_COUNT, CLIENT_HEALTH_GOOD_COUNT, CLIENT_HEALTH_PCT,
                                       WIRELESS_CLIENT_COUNT, WIRELESS_CLIENT_GOOD_HEALTH_COUNT, WIRELESS_CLIENT_HEALTH_PCT,
                                       CLIENT_DATA_USAGE_BYTES, NETWORK_DEVICE_COUNT, NETWORK_DEVICE_GOOD_HEALTH_COUNT,
                                       ISSUE_COUNT, P1_ISSUE_COUNT, P2_ISSUE_COUNT, SOURCE_HIERARCHY, SOURCE_SITE_TYPE,
                                       TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                                FROM {tmp}
                                QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, SITE_ID ORDER BY INGESTED_AT_UTC DESC) = 1
                            ) s
                            ON t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.SITE_ID = s.SITE_ID
                            WHEN MATCHED THEN UPDATE SET BUCKET_START_UTC=s.BUCKET_START_UTC, SITE_CODE=s.SITE_CODE, N_SITE_SAMPLES=s.N_SITE_SAMPLES, AP_DEVICE_COUNT=s.AP_DEVICE_COUNT, AP_DEVICE_GOOD_HEALTH_COUNT=s.AP_DEVICE_GOOD_HEALTH_COUNT, CLIENT_COUNT=s.CLIENT_COUNT, CLIENT_HEALTH_GOOD_COUNT=s.CLIENT_HEALTH_GOOD_COUNT, CLIENT_HEALTH_PCT=s.CLIENT_HEALTH_PCT, WIRELESS_CLIENT_COUNT=s.WIRELESS_CLIENT_COUNT, WIRELESS_CLIENT_GOOD_HEALTH_COUNT=s.WIRELESS_CLIENT_GOOD_HEALTH_COUNT, WIRELESS_CLIENT_HEALTH_PCT=s.WIRELESS_CLIENT_HEALTH_PCT, CLIENT_DATA_USAGE_BYTES=s.CLIENT_DATA_USAGE_BYTES, NETWORK_DEVICE_COUNT=s.NETWORK_DEVICE_COUNT, NETWORK_DEVICE_GOOD_HEALTH_COUNT=s.NETWORK_DEVICE_GOOD_HEALTH_COUNT, ISSUE_COUNT=s.ISSUE_COUNT, P1_ISSUE_COUNT=s.P1_ISSUE_COUNT, P2_ISSUE_COUNT=s.P2_ISSUE_COUNT, SOURCE_HIERARCHY=s.SOURCE_HIERARCHY, SOURCE_SITE_TYPE=s.SOURCE_SITE_TYPE, INGESTED_AT_UTC=s.INGESTED_AT_UTC
                            WHEN NOT MATCHED THEN INSERT (BUCKET_START_UTC, BUCKET_END_UTC, SITE_ID, SITE_CODE, N_SITE_SAMPLES, AP_DEVICE_COUNT, AP_DEVICE_GOOD_HEALTH_COUNT, CLIENT_COUNT, CLIENT_HEALTH_GOOD_COUNT, CLIENT_HEALTH_PCT, WIRELESS_CLIENT_COUNT, WIRELESS_CLIENT_GOOD_HEALTH_COUNT, WIRELESS_CLIENT_HEALTH_PCT, CLIENT_DATA_USAGE_BYTES, NETWORK_DEVICE_COUNT, NETWORK_DEVICE_GOOD_HEALTH_COUNT, ISSUE_COUNT, P1_ISSUE_COUNT, P2_ISSUE_COUNT, SOURCE_HIERARCHY, SOURCE_SITE_TYPE, INGESTED_AT_UTC)
                            VALUES (s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.SITE_ID, s.SITE_CODE, s.N_SITE_SAMPLES, s.AP_DEVICE_COUNT, s.AP_DEVICE_GOOD_HEALTH_COUNT, s.CLIENT_COUNT, s.CLIENT_HEALTH_GOOD_COUNT, s.CLIENT_HEALTH_PCT, s.WIRELESS_CLIENT_COUNT, s.WIRELESS_CLIENT_GOOD_HEALTH_COUNT, s.WIRELESS_CLIENT_HEALTH_PCT, s.CLIENT_DATA_USAGE_BYTES, s.NETWORK_DEVICE_COUNT, s.NETWORK_DEVICE_GOOD_HEALTH_COUNT, s.ISSUE_COUNT, s.P1_ISSUE_COUNT, s.P2_ISSUE_COUNT, s.SOURCE_HIERARCHY, s.SOURCE_SITE_TYPE, s.INGESTED_AT_UTC)
                        """).collect()
                        counts["wireless"] += len(wl_rows)
                    finally:
                        session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()
                    wl_rows = None

        with ThreadPoolExecutor(max_workers=4) as pool:
            for batch in _iter_chunk_batches(link_chunks, 4):
                futs = [(cs, ce, pool.submit(_fetch_checked, auth, ds_prom, OPAL_LINK_AGG, cs, ce, 100000, 300, 15, "bucket_end_utc")) for cs, ce in batch]
                lk_rows = []
                for cs, ce, f in futs:
                    chunk_rows, truncated = f.result()
                    if truncated:
                        _mark_trunc("link_feat_truncated", "link_feat:truncated")
                    for r in chunk_rows:
                        bs_dt = _parse_dt(r.get("bucket_start_utc"))
                        be_dt = _parse_dt(r.get("bucket_end_utc"))
                        lid = r.get("logical_id")
                        ln = r.get("link_name")
                        if bs_dt is None or be_dt is None or be_dt <= cs or be_dt > ce or not lid or not ln:
                            continue
                        n_polls = _int(r.get("n_link_success_polls")) or 0
                        raw_ls = r.get("link_state")
                        lk_state = str(raw_ls).strip().lower() if raw_ls is not None and str(raw_ls).strip() else None
                        lk_up = (
                            None
                            if n_polls == 0
                            else (False if lk_state in ("dead", "disconnected", "initial", "unusable") else True)
                        )
                        lk_rows.append({
                            "BUCKET_START_UTC": _fmt_dt(bs_dt), "BUCKET_END_UTC": _fmt_dt(be_dt),
                            "EDGE_ID": str(lid), "LINK_ID": str(ln),
                            "LINK_SILENT": n_polls == 0, "LINK_STATE": lk_state, "LINK_UP": lk_up,
                            "N_LINK_SUCCESS_POLLS": n_polls,
                            "N_LATENCY_SAMPLES": _int(r.get("n_latency_samples")) or 0,
                            "N_JITTER_SAMPLES": _int(r.get("n_jitter_samples")) or 0,
                            "N_LOSS_SAMPLES": _int(r.get("n_loss_samples")) or 0,
                            "LATENCY_P50_MS": _flt(r.get("latency_p50_ms")),
                            "LATENCY_P95_MS": _flt(r.get("latency_p95_ms")),
                            "LATENCY_MAX_MS": _flt(r.get("latency_max_ms")),
                            "JITTER_P50_MS": _flt(r.get("jitter_p50_ms")),
                            "JITTER_P95_MS": _flt(r.get("jitter_p95_ms")),
                            "JITTER_MAX_MS": _flt(r.get("jitter_max_ms")),
                            "LOSS_PKTS_P50": _flt(r.get("loss_pkts_p50")),
                            "LOSS_PKTS_P95": _flt(r.get("loss_pkts_p95")),
                            "LOSS_PKTS_MAX": _flt(r.get("loss_pkts_max")),
                            "LOSS_P50_PCT": _flt(r.get("loss_p50_pct")),
                            "LOSS_P95_PCT": _flt(r.get("loss_p95_pct")),
                            "LOSS_MAX_PCT": _flt(r.get("loss_max_pct")),
                            "CREATED_AT_UTC": now_str,
                        })
                    chunk_rows = None
                futs = None
                if lk_rows:
                    tmp = f"STG_BF_LK_{uuid.uuid4().hex[:8].upper()}"
                    ddl = "BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), EDGE_ID VARCHAR(256), LINK_ID VARCHAR(512), LINK_SILENT BOOLEAN, LINK_STATE VARCHAR(32), LINK_UP BOOLEAN, N_LINK_SUCCESS_POLLS NUMBER(10,0), N_LATENCY_SAMPLES NUMBER(10,0), N_JITTER_SAMPLES NUMBER(10,0), N_LOSS_SAMPLES NUMBER(10,0), LATENCY_P50_MS FLOAT, LATENCY_P95_MS FLOAT, LATENCY_MAX_MS FLOAT, JITTER_P50_MS FLOAT, JITTER_P95_MS FLOAT, JITTER_MAX_MS FLOAT, LOSS_PKTS_P50 FLOAT, LOSS_PKTS_P95 FLOAT, LOSS_PKTS_MAX FLOAT, LOSS_P50_PCT FLOAT, LOSS_P95_PCT FLOAT, LOSS_MAX_PCT FLOAT, CREATED_AT_UTC VARCHAR(64)"
                    try:
                        _stage_load(session, tmp, ddl, pd.DataFrame(lk_rows))
                        session.sql(f"""
                            MERGE INTO QOE_LIVE_FEAT_SDWAN_LINK_5M t
                            USING (
                                SELECT TRY_TO_TIMESTAMP_NTZ(s.BUCKET_START_UTC) AS BUCKET_START_UTC,
                                       TRY_TO_TIMESTAMP_NTZ(s.BUCKET_END_UTC) AS BUCKET_END_UTC,
                                       s.EDGE_ID, s.LINK_ID, s.LINK_SILENT, s.LINK_STATE, s.LINK_UP, s.N_LINK_SUCCESS_POLLS,
                                       s.N_LATENCY_SAMPLES, s.N_JITTER_SAMPLES, s.N_LOSS_SAMPLES,
                                       s.LATENCY_P50_MS, s.LATENCY_P95_MS, s.LATENCY_MAX_MS,
                                       s.JITTER_P50_MS, s.JITTER_P95_MS, s.JITTER_MAX_MS,
                                       s.LOSS_PKTS_P50, s.LOSS_PKTS_P95, s.LOSS_PKTS_MAX,
                                       s.LOSS_P50_PCT, s.LOSS_P95_PCT, s.LOSS_MAX_PCT,
                                       e.EXTRACTED_SITE_CODE AS SITE_CODE,
                                       TRY_TO_TIMESTAMP_NTZ(s.CREATED_AT_UTC) AS CREATED_AT_UTC
                                FROM {tmp} s
                                LEFT JOIN QOE_DIM_SDWAN_EDGE_CURRENT e ON e.LOGICAL_ID = s.EDGE_ID
                                QUALIFY ROW_NUMBER() OVER (PARTITION BY s.BUCKET_END_UTC, s.EDGE_ID, s.LINK_ID ORDER BY s.CREATED_AT_UTC DESC) = 1
                            ) src
                            ON t.TICK_END_UTC = src.BUCKET_END_UTC AND t.EDGE_ID = src.EDGE_ID AND t.LINK_ID = src.LINK_ID AND t.REPLAY_MODE = 'as_of_event'
                            WHEN MATCHED THEN UPDATE SET
                                LINK_SILENT=src.LINK_SILENT,
                                LINK_STATE=COALESCE(src.LINK_STATE, t.LINK_STATE),
                                LINK_UP=CASE WHEN src.N_LINK_SUCCESS_POLLS = 0 THEN NULL
                                             WHEN COALESCE(src.LINK_STATE, t.LINK_STATE) IN ('dead','disconnected','initial','unusable') THEN FALSE
                                             ELSE TRUE END,
                                N_LINK_SUCCESS_POLLS=src.N_LINK_SUCCESS_POLLS,
                                N_LATENCY_SAMPLES=src.N_LATENCY_SAMPLES, N_JITTER_SAMPLES=src.N_JITTER_SAMPLES, N_LOSS_SAMPLES=src.N_LOSS_SAMPLES,
                                LATENCY_P50_MS=src.LATENCY_P50_MS, LATENCY_P95_MS=src.LATENCY_P95_MS, LATENCY_MAX_MS=src.LATENCY_MAX_MS,
                                JITTER_P50_MS=src.JITTER_P50_MS, JITTER_P95_MS=src.JITTER_P95_MS, JITTER_MAX_MS=src.JITTER_MAX_MS,
                                LOSS_PKTS_P50=src.LOSS_PKTS_P50, LOSS_PKTS_P95=src.LOSS_PKTS_P95, LOSS_PKTS_MAX=src.LOSS_PKTS_MAX,
                                LOSS_P50_PCT=src.LOSS_P50_PCT, LOSS_P95_PCT=src.LOSS_P95_PCT, LOSS_MAX_PCT=src.LOSS_MAX_PCT,
                                SITE_CODE=src.SITE_CODE, CREATED_AT_UTC=src.CREATED_AT_UTC
                            WHEN NOT MATCHED THEN INSERT (
                                ARRIVAL_CUTOFF_UTC, BUCKET_END_UTC, BUCKET_START_UTC, CONTEXT_HASH, CREATED_AT_UTC,
                                EDGE_ID, FEATURE_MATERIALIZATION_ID, FEATURE_VERSION, INCIDENT_ID,
                                JITTER_MAX_MS, JITTER_P50_MS, JITTER_P95_MS, LATENCY_MAX_MS, LATENCY_P50_MS, LATENCY_P95_MS,
                                LINK_ID, LINK_SILENT, LINK_STATE, LINK_UP, LOSS_MAX_PCT, LOSS_P50_PCT, LOSS_P95_PCT,
                                LOSS_PKTS_MAX, LOSS_PKTS_P50, LOSS_PKTS_P95,
                                N_JITTER_SAMPLES, N_LATENCY_SAMPLES, N_LINK_SUCCESS_POLLS, N_LOSS_SAMPLES,
                                OPAL_SHA256, REFERENCE_AS_OF_UTC, REFERENCE_POLICY, REPLAY_MODE, SCOPE_HASH,
                                SITE_CODE, SOURCE_DATASET_IDS, TICK_END_UTC
                            ) VALUES (
                                NULL, src.BUCKET_END_UTC, src.BUCKET_START_UTC, 'vnext-backfill', src.CREATED_AT_UTC,
                                src.EDGE_ID, '{run_id}', 'vnext-2.0', 'LIVE_FLEET',
                                src.JITTER_MAX_MS, src.JITTER_P50_MS, src.JITTER_P95_MS, src.LATENCY_MAX_MS, src.LATENCY_P50_MS, src.LATENCY_P95_MS,
                                src.LINK_ID, src.LINK_SILENT, src.LINK_STATE, src.LINK_UP, src.LOSS_MAX_PCT, src.LOSS_P50_PCT, src.LOSS_P95_PCT,
                                src.LOSS_PKTS_MAX, src.LOSS_PKTS_P50, src.LOSS_PKTS_P95,
                                src.N_JITTER_SAMPLES, src.N_LATENCY_SAMPLES, src.N_LINK_SUCCESS_POLLS, src.N_LOSS_SAMPLES,
                                'vnext-opal-link-bf', src.CREATED_AT_UTC, 'facility_master_daily', 'as_of_event', 'full-fleet',
                                src.SITE_CODE, ARRAY_CONSTRUCT('{ds_prom}','{ds_edges}'), src.BUCKET_END_UTC
                            )
                        """).collect()
                        counts["link_feat"] += len(lk_rows)
                    finally:
                        session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()
                    lk_rows = None

        try:
            with ThreadPoolExecutor(max_workers=4) as pool:
                for batch in _iter_chunk_batches(sw_node_chunks, 4):
                    futs = [(cs, ce, pool.submit(_fetch_checked, auth, ds_sw_metrics, OPAL_SW_NODE_5M, cs, ce, 100000, 300, 0, "bucket_end_utc")) for cs, ce in batch]
                    sw_node_rows = []
                    for cs, ce, f in futs:
                        chunk_rows, truncated = f.result()
                        if truncated:
                            _mark_trunc("sw_node_truncated", "sw_node:truncated")
                        for r in chunk_rows:
                            bs_dt = _parse_dt(r.get("bucket_start_utc"))
                            be_dt = _parse_dt(r.get("bucket_end_utc"))
                            nid = _int(r.get("node_id"))
                            if bs_dt is None or be_dt is None or be_dt <= cs or be_dt > ce or nid is None:
                                continue
                            sc = _clean_site_code(r.get("site_code"), r.get("node_facility"), r.get("node_caption"))
                            sw_node_rows.append({
                                "BUCKET_START_UTC": _fmt_dt(bs_dt), "BUCKET_END_UTC": _fmt_dt(be_dt),
                                "NODE_ID": nid, "SITE_CODE": sc,
                                "NODE_CAPTION": _sanitize_sw_text(r.get("node_caption"), 512),
                                "NODE_IP": _sanitize_sw_text(r.get("node_ip"), 64),
                                "NODE_FACILITY": _sanitize_sw_text(r.get("node_facility"), 512),
                                "NODE_VENDOR": _sanitize_sw_text(r.get("node_vendor"), 256),
                                "NODE_PLATFORM": _sanitize_sw_text(r.get("node_platform"), 128),
                                "NODE_TIER": _sanitize_sw_text(r.get("node_tier"), 64),
                                "NODE_UP": _flt(r.get("node_up")), "NODE_STATUS": _int(r.get("node_status")),
                                "UNMANAGED": _to_bool(r.get("unmanaged")),
                                "RESPONSE_TIME_MS": _flt(r.get("response_time_ms")),
                                "PACKET_LOSS_PCT": _flt(r.get("packet_loss_pct")),
                                "CPU_LOAD_PCT": _flt(r.get("cpu_load_pct")),
                                "MEMORY_USED_PCT": _flt(r.get("memory_used_pct")),
                                "UPTIME_SECONDS": _flt(r.get("uptime_seconds")),
                                "INGESTED_AT_UTC": now_str,
                            })
                        chunk_rows = None
                    futs = None
                    if sw_node_rows:
                        tmp = f"STG_BF_SWN_{uuid.uuid4().hex[:8].upper()}"
                        ddl = "BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), NODE_ID NUMBER(18,0), SITE_CODE VARCHAR(64), NODE_CAPTION VARCHAR(512), NODE_IP VARCHAR(64), NODE_FACILITY VARCHAR(512), NODE_VENDOR VARCHAR(256), NODE_PLATFORM VARCHAR(128), NODE_TIER VARCHAR(64), NODE_UP FLOAT, NODE_STATUS NUMBER(10,0), UNMANAGED BOOLEAN, RESPONSE_TIME_MS FLOAT, PACKET_LOSS_PCT FLOAT, CPU_LOAD_PCT FLOAT, MEMORY_USED_PCT FLOAT, UPTIME_SECONDS FLOAT, INGESTED_AT_UTC VARCHAR(64)"
                        try:
                            _stage_load(session, tmp, ddl, pd.DataFrame(sw_node_rows))
                            session.sql(f"""
                                MERGE INTO QOE_LIVE_RAW_SW_NODE_5M t
                                USING (
                                    SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                                           TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                                           NODE_ID, SITE_CODE, NODE_CAPTION, NODE_IP, NODE_FACILITY,
                                           NODE_VENDOR, NODE_PLATFORM, NODE_TIER, NODE_UP, NODE_STATUS,
                                           UNMANAGED, RESPONSE_TIME_MS, PACKET_LOSS_PCT, CPU_LOAD_PCT,
                                           MEMORY_USED_PCT, UPTIME_SECONDS,
                                           TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                                    FROM {tmp}
                                    QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, NODE_ID ORDER BY INGESTED_AT_UTC DESC) = 1
                                ) s
                                ON t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.NODE_ID = s.NODE_ID
                                WHEN MATCHED THEN UPDATE SET BUCKET_START_UTC=s.BUCKET_START_UTC, SITE_CODE=s.SITE_CODE, NODE_CAPTION=s.NODE_CAPTION, NODE_IP=s.NODE_IP, NODE_FACILITY=s.NODE_FACILITY, NODE_VENDOR=s.NODE_VENDOR, NODE_PLATFORM=s.NODE_PLATFORM, NODE_TIER=s.NODE_TIER, NODE_UP=s.NODE_UP, NODE_STATUS=s.NODE_STATUS, UNMANAGED=s.UNMANAGED, RESPONSE_TIME_MS=s.RESPONSE_TIME_MS, PACKET_LOSS_PCT=s.PACKET_LOSS_PCT, CPU_LOAD_PCT=s.CPU_LOAD_PCT, MEMORY_USED_PCT=s.MEMORY_USED_PCT, UPTIME_SECONDS=s.UPTIME_SECONDS, INGESTED_AT_UTC=s.INGESTED_AT_UTC
                                WHEN NOT MATCHED THEN INSERT (BUCKET_START_UTC, BUCKET_END_UTC, NODE_ID, SITE_CODE, NODE_CAPTION, NODE_IP, NODE_FACILITY, NODE_VENDOR, NODE_PLATFORM, NODE_TIER, NODE_UP, NODE_STATUS, UNMANAGED, RESPONSE_TIME_MS, PACKET_LOSS_PCT, CPU_LOAD_PCT, MEMORY_USED_PCT, UPTIME_SECONDS, INGESTED_AT_UTC)
                                VALUES (s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.NODE_ID, s.SITE_CODE, s.NODE_CAPTION, s.NODE_IP, s.NODE_FACILITY, s.NODE_VENDOR, s.NODE_PLATFORM, s.NODE_TIER, s.NODE_UP, s.NODE_STATUS, s.UNMANAGED, s.RESPONSE_TIME_MS, s.PACKET_LOSS_PCT, s.CPU_LOAD_PCT, s.MEMORY_USED_PCT, s.UPTIME_SECONDS, s.INGESTED_AT_UTC)
                            """).collect()
                            counts["sw_node"] += len(sw_node_rows)
                        finally:
                            session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()
                        sw_node_rows = None
        except Exception as exc:
            details["sw_node_err"] = str(exc)[:180]
            stream_issues.append(f"sw_node:{str(exc)[:120]}")

        try:
            with ThreadPoolExecutor(max_workers=4) as pool:
                for batch in _iter_chunk_batches(sw_chunks, 4):
                    futs = [(cs, ce, pool.submit(_fetch_checked, auth, ds_sw_metrics, OPAL_SW_IFACE_SITE_5M, cs, ce, 100000, 300, 0, "bucket_end_utc")) for cs, ce in batch]
                    sw_iface_rows = []
                    for cs, ce, f in futs:
                        chunk_rows, truncated = f.result()
                        if truncated:
                            _mark_trunc("sw_iface_truncated", "sw_iface:truncated")
                        for r in chunk_rows:
                            bs_dt = _parse_dt(r.get("bucket_start_utc"))
                            be_dt = _parse_dt(r.get("bucket_end_utc"))
                            sc = _clean_site_code(r.get("site_code"))
                            if bs_dt is None or be_dt is None or be_dt <= cs or be_dt > ce or not sc:
                                continue
                            sw_iface_rows.append({
                                "BUCKET_START_UTC": _fmt_dt(bs_dt), "BUCKET_END_UTC": _fmt_dt(be_dt),
                                "SITE_CODE": sc,
                                "N_INTERFACES": _int(r.get("n_interfaces")) or 0,
                                "N_UP": _int(r.get("n_up")) or 0,
                                "N_DOWN": _int(r.get("n_down")) or 0,
                                "N_UPLINK_DOWN": _int(r.get("n_uplink_down")) or 0,
                                "N_HIGH_UTIL_80": _int(r.get("n_high_util_80")) or 0,
                                "N_HIGH_UTIL_90": _int(r.get("n_high_util_90")) or 0,
                                "N_WITH_ERRORS": _int(r.get("n_with_errors")) or 0,
                                "MAX_UTIL_PCT": _flt(r.get("max_util_pct")),
                                "TOTAL_ERRORS_HR": _flt(r.get("total_errors_hr")),
                                "TOTAL_DISCARDS_HR": _flt(r.get("total_discards_hr")),
                                "INGESTED_AT_UTC": now_str,
                            })
                        chunk_rows = None
                    futs = None
                    if sw_iface_rows:
                        tmp = f"STG_BF_SWI_{uuid.uuid4().hex[:8].upper()}"
                        ddl = "BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), SITE_CODE VARCHAR(64), N_INTERFACES NUMBER(10,0), N_UP NUMBER(10,0), N_DOWN NUMBER(10,0), N_UPLINK_DOWN NUMBER(10,0), N_HIGH_UTIL_80 NUMBER(10,0), N_HIGH_UTIL_90 NUMBER(10,0), N_WITH_ERRORS NUMBER(10,0), MAX_UTIL_PCT FLOAT, TOTAL_ERRORS_HR FLOAT, TOTAL_DISCARDS_HR FLOAT, INGESTED_AT_UTC VARCHAR(64)"
                        try:
                            _stage_load(session, tmp, ddl, pd.DataFrame(sw_iface_rows))
                            session.sql(f"""
                                MERGE INTO QOE_LIVE_RAW_SW_IFACE_SITE_5M t
                                USING (
                                    SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                                           TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                                           SITE_CODE, N_INTERFACES, N_UP, N_DOWN, N_UPLINK_DOWN,
                                           N_HIGH_UTIL_80, N_HIGH_UTIL_90, N_WITH_ERRORS, MAX_UTIL_PCT,
                                           TOTAL_ERRORS_HR, TOTAL_DISCARDS_HR,
                                           TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                                    FROM {tmp}
                                    QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, SITE_CODE ORDER BY INGESTED_AT_UTC DESC) = 1
                                ) s
                                ON t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.SITE_CODE = s.SITE_CODE
                                WHEN MATCHED THEN UPDATE SET BUCKET_START_UTC=s.BUCKET_START_UTC, N_INTERFACES=s.N_INTERFACES, N_UP=s.N_UP, N_DOWN=s.N_DOWN, N_UPLINK_DOWN=s.N_UPLINK_DOWN, N_HIGH_UTIL_80=s.N_HIGH_UTIL_80, N_HIGH_UTIL_90=s.N_HIGH_UTIL_90, N_WITH_ERRORS=s.N_WITH_ERRORS, MAX_UTIL_PCT=s.MAX_UTIL_PCT, TOTAL_ERRORS_HR=s.TOTAL_ERRORS_HR, TOTAL_DISCARDS_HR=s.TOTAL_DISCARDS_HR, INGESTED_AT_UTC=s.INGESTED_AT_UTC
                                WHEN NOT MATCHED THEN INSERT (BUCKET_START_UTC, BUCKET_END_UTC, SITE_CODE, N_INTERFACES, N_UP, N_DOWN, N_UPLINK_DOWN, N_HIGH_UTIL_80, N_HIGH_UTIL_90, N_WITH_ERRORS, MAX_UTIL_PCT, TOTAL_ERRORS_HR, TOTAL_DISCARDS_HR, INGESTED_AT_UTC)
                                VALUES (s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.SITE_CODE, s.N_INTERFACES, s.N_UP, s.N_DOWN, s.N_UPLINK_DOWN, s.N_HIGH_UTIL_80, s.N_HIGH_UTIL_90, s.N_WITH_ERRORS, s.MAX_UTIL_PCT, s.TOTAL_ERRORS_HR, s.TOTAL_DISCARDS_HR, s.INGESTED_AT_UTC)
                            """).collect()
                            counts["sw_iface_site"] += len(sw_iface_rows)
                        finally:
                            session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()
                        sw_iface_rows = None
        except Exception as exc:
            details["sw_iface_err"] = str(exc)[:180]
            stream_issues.append(f"sw_iface:{str(exc)[:120]}")

        try:
            with ThreadPoolExecutor(max_workers=4) as pool:
                for batch in _iter_chunk_batches(sw_chunks, 4):
                    futs = [(cs, ce, pool.submit(_fetch_checked, auth, ds_sw_logs, OPAL_SW_EVENTS_5M, cs, ce, 100000)) for cs, ce in batch]
                    sw_ev_rows = []
                    for cs, ce, f in futs:
                        chunk_rows, truncated = f.result()
                        if truncated:
                            _mark_trunc("sw_ev_truncated", "sw_ev:truncated")
                        for r in chunk_rows:
                            ev_row = _build_sw_event_row(r, now_str)
                            if ev_row is not None:
                                sw_ev_rows.append(ev_row)
                        chunk_rows = None
                    futs = None
                    if sw_ev_rows:
                        tmp = f"STG_BF_SWE_{uuid.uuid4().hex[:8].upper()}"
                        ddl = "EVENT_HASH VARCHAR(64), EVENT_TIME_UTC VARCHAR(64), SW_DATASET VARCHAR(64), SEVERITY_TEXT VARCHAR(32), SITE_CODE VARCHAR(64), NODE_ID NUMBER(18,0), NODE_CAPTION VARCHAR(512), NODE_IP VARCHAR(64), NODE_FACILITY VARCHAR(512), NODE_VENDOR VARCHAR(256), NODE_TIER VARCHAR(64), ALERT_NAME VARCHAR(512), ALERT_OBJECT_TYPE VARCHAR(128), ALERT_STATE VARCHAR(128), NEIGHBOR_IP VARCHAR(64), PROTOCOL_NAME VARCHAR(64), ROUTING_STATUS VARCHAR(128), INTERFACE_NAME VARCHAR(256), EVENT_SUMMARY VARCHAR(512), SOURCE_OBJECT_KEY VARCHAR(256), INGESTED_AT_UTC VARCHAR(64)"
                        try:
                            _stage_load(session, tmp, ddl, pd.DataFrame(sw_ev_rows))
                            session.sql(f"""
                                MERGE INTO QOE_LIVE_RAW_SW_EVENTS t
                                USING (
                                    SELECT EVENT_HASH, TRY_TO_TIMESTAMP_NTZ(EVENT_TIME_UTC) AS EVENT_TIME_UTC,
                                           SW_DATASET, SEVERITY_TEXT, SITE_CODE, NODE_ID, NODE_CAPTION,
                                           NODE_IP, NODE_FACILITY, NODE_VENDOR, NODE_TIER,
                                           ALERT_NAME, ALERT_OBJECT_TYPE, ALERT_STATE, NEIGHBOR_IP,
                                           PROTOCOL_NAME, ROUTING_STATUS, INTERFACE_NAME, EVENT_SUMMARY,
                                           SOURCE_OBJECT_KEY,
                                           TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                                    FROM {tmp}
                                    QUALIFY ROW_NUMBER() OVER (PARTITION BY EVENT_HASH ORDER BY INGESTED_AT_UTC DESC) = 1
                                ) s
                                ON t.EVENT_HASH = s.EVENT_HASH
                                WHEN MATCHED THEN UPDATE SET SITE_CODE=s.SITE_CODE, SEVERITY_TEXT=s.SEVERITY_TEXT, ALERT_NAME=s.ALERT_NAME, ALERT_OBJECT_TYPE=s.ALERT_OBJECT_TYPE, ALERT_STATE=s.ALERT_STATE, NEIGHBOR_IP=s.NEIGHBOR_IP, PROTOCOL_NAME=s.PROTOCOL_NAME, ROUTING_STATUS=s.ROUTING_STATUS, INTERFACE_NAME=s.INTERFACE_NAME, EVENT_SUMMARY=s.EVENT_SUMMARY, SOURCE_OBJECT_KEY=s.SOURCE_OBJECT_KEY, INGESTED_AT_UTC=s.INGESTED_AT_UTC
                                WHEN NOT MATCHED THEN INSERT (EVENT_HASH, EVENT_TIME_UTC, SW_DATASET, SEVERITY_TEXT, SITE_CODE, NODE_ID, NODE_CAPTION, NODE_IP, NODE_FACILITY, NODE_VENDOR, NODE_TIER, ALERT_NAME, ALERT_OBJECT_TYPE, ALERT_STATE, NEIGHBOR_IP, PROTOCOL_NAME, ROUTING_STATUS, INTERFACE_NAME, EVENT_SUMMARY, SOURCE_OBJECT_KEY, INGESTED_AT_UTC)
                                VALUES (s.EVENT_HASH, s.EVENT_TIME_UTC, s.SW_DATASET, s.SEVERITY_TEXT, s.SITE_CODE, s.NODE_ID, s.NODE_CAPTION, s.NODE_IP, s.NODE_FACILITY, s.NODE_VENDOR, s.NODE_TIER, s.ALERT_NAME, s.ALERT_OBJECT_TYPE, s.ALERT_STATE, s.NEIGHBOR_IP, s.PROTOCOL_NAME, s.ROUTING_STATUS, s.INTERFACE_NAME, s.EVENT_SUMMARY, s.SOURCE_OBJECT_KEY, s.INGESTED_AT_UTC)
                            """).collect()
                            counts["sw_events"] += len(sw_ev_rows)
                        finally:
                            session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()
                        sw_ev_rows = None
        except Exception as exc:
            details["sw_ev_err"] = str(exc)[:180]
            stream_issues.append(f"sw_ev:{str(exc)[:120]}")

        try:
            with ThreadPoolExecutor(max_workers=4) as pool:
                for batch in _iter_chunk_batches(sw_chunks, 4):
                    futs = [(cs, ce, pool.submit(_fetch_checked, auth, ds_syslog, OPAL_SYSLOG_SITE_5M, cs, ce, 100000, 300, 0, "bucket_end_utc")) for cs, ce in batch]
                    syslog_rows = []
                    for cs, ce, f in futs:
                        chunk_rows, truncated = f.result()
                        if truncated:
                            _mark_trunc("syslog_truncated", "syslog:truncated")
                        for r in chunk_rows:
                            bs_dt = _parse_dt(r.get("bucket_start_utc"))
                            be_dt = _parse_dt(r.get("bucket_end_utc"))
                            sc = _clean_site_code(r.get("site_code"))
                            if bs_dt is None or be_dt is None or be_dt <= cs or be_dt > ce or not sc:
                                continue
                            syslog_rows.append({
                                "BUCKET_START_UTC": _fmt_dt(bs_dt), "BUCKET_END_UTC": _fmt_dt(be_dt),
                                "SITE_CODE": sc,
                                "TOTAL_EVENTS": _int(r.get("total_events")) or 0,
                                "LINK_UPDOWN_EVENTS": _int(r.get("link_updown_events")) or 0,
                                "BGP_OSPF_EVENTS": _int(r.get("bgp_ospf_events")) or 0,
                                "ENV_POWER_EVENTS": _int(r.get("env_power_events")) or 0,
                                "WLC_EVENTS": _int(r.get("wlc_events")) or 0,
                                "FIREWALL_DENY_EVENTS": _int(r.get("firewall_deny_events")) or 0,
                                "DISTINCT_HOSTS": _int(r.get("distinct_hosts")) or 0,
                                "INGESTED_AT_UTC": now_str,
                            })
                        chunk_rows = None
                    futs = None
                    if syslog_rows:
                        tmp = f"STG_BF_SYS_{uuid.uuid4().hex[:8].upper()}"
                        ddl = "BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), SITE_CODE VARCHAR(64), TOTAL_EVENTS NUMBER(18,0), LINK_UPDOWN_EVENTS NUMBER(18,0), BGP_OSPF_EVENTS NUMBER(18,0), ENV_POWER_EVENTS NUMBER(18,0), WLC_EVENTS NUMBER(18,0), FIREWALL_DENY_EVENTS NUMBER(18,0), DISTINCT_HOSTS NUMBER(10,0), INGESTED_AT_UTC VARCHAR(64)"
                        try:
                            _stage_load(session, tmp, ddl, pd.DataFrame(syslog_rows))
                            session.sql(f"""
                                MERGE INTO QOE_LIVE_RAW_SYSLOG_SITE_5M t
                                USING (
                                    SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                                           TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                                           SITE_CODE, TOTAL_EVENTS, LINK_UPDOWN_EVENTS, BGP_OSPF_EVENTS,
                                           ENV_POWER_EVENTS, WLC_EVENTS, FIREWALL_DENY_EVENTS, DISTINCT_HOSTS,
                                           TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                                    FROM {tmp}
                                    QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, SITE_CODE ORDER BY INGESTED_AT_UTC DESC) = 1
                                ) s
                                ON t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.SITE_CODE = s.SITE_CODE
                                WHEN MATCHED THEN UPDATE SET BUCKET_START_UTC=s.BUCKET_START_UTC, TOTAL_EVENTS=s.TOTAL_EVENTS, LINK_UPDOWN_EVENTS=s.LINK_UPDOWN_EVENTS, BGP_OSPF_EVENTS=s.BGP_OSPF_EVENTS, ENV_POWER_EVENTS=s.ENV_POWER_EVENTS, WLC_EVENTS=s.WLC_EVENTS, FIREWALL_DENY_EVENTS=s.FIREWALL_DENY_EVENTS, DISTINCT_HOSTS=s.DISTINCT_HOSTS, INGESTED_AT_UTC=s.INGESTED_AT_UTC
                                WHEN NOT MATCHED THEN INSERT (BUCKET_START_UTC, BUCKET_END_UTC, SITE_CODE, TOTAL_EVENTS, LINK_UPDOWN_EVENTS, BGP_OSPF_EVENTS, ENV_POWER_EVENTS, WLC_EVENTS, FIREWALL_DENY_EVENTS, DISTINCT_HOSTS, INGESTED_AT_UTC)
                                VALUES (s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.SITE_CODE, s.TOTAL_EVENTS, s.LINK_UPDOWN_EVENTS, s.BGP_OSPF_EVENTS, s.ENV_POWER_EVENTS, s.WLC_EVENTS, s.FIREWALL_DENY_EVENTS, s.DISTINCT_HOSTS, s.INGESTED_AT_UTC)
                            """).collect()
                            counts["syslog_site"] += len(syslog_rows)
                        finally:
                            session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()
                        syslog_rows = None
        except Exception as exc:
            details["syslog_err"] = str(exc)[:180]
            stream_issues.append(f"syslog:{str(exc)[:120]}")

        if stream_issues:
            details["stream_issues"] = stream_issues
        run_status = "PARTIAL" if stream_issues else "SUCCESS"
        dur = round(time.perf_counter() - t0, 3)
        session.sql(
            """INSERT INTO QOE_INGEST_RUN_LOG
               (RUN_ID, JOB_NAME, STATUS, STARTED_AT_UTC, COMPLETED_AT_UTC, DURATION_S,
                WINDOW_START_UTC, WINDOW_END_UTC, RAW7_ROWS, EDGE_QUALITY_ROWS, HEARTBEAT_ROWS, WIRELESS_ROWS,
                SW_NODE_ROWS, SW_IFACE_SITE_ROWS, SW_EVENT_ROWS, SYSLOG_SITE_ROWS, DETAILS)
               SELECT ?, 'SP_QOE_BACKFILL_WINDOW', ?, TRY_TO_TIMESTAMP_NTZ(?),
                      CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ, ?,
                      TRY_TO_TIMESTAMP_NTZ(?), TRY_TO_TIMESTAMP_NTZ(?), ?, ?, ?, ?, ?, ?, ?, ?, PARSE_JSON(?)""",
            params=[run_id, run_status, now_str, dur, _fmt_dt(start_dt), _fmt_dt(end_dt),
                    counts["link_feat"], counts["edge_qual"], counts["hb"], counts["wireless"],
                    counts["sw_node"], counts["sw_iface_site"], counts["sw_events"], counts["syslog_site"],
                    json.dumps(details)],
        ).collect()
        return {"status": run_status, "run_id": run_id, "duration_s": dur, "counts": counts, "details": details}
    except Exception as exc:
        dur = round(time.perf_counter() - t0, 3)
        err = f"{type(exc).__name__}: {str(exc)[:1500]}"
        session.sql(
            """INSERT INTO QOE_INGEST_RUN_LOG
               (RUN_ID, JOB_NAME, STATUS, STARTED_AT_UTC, COMPLETED_AT_UTC, DURATION_S,
                WINDOW_START_UTC, WINDOW_END_UTC, ERROR_MESSAGE)
               VALUES (?, 'SP_QOE_BACKFILL_WINDOW', 'FAILED', TRY_TO_TIMESTAMP_NTZ(?),
                       CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ, ?,
                       TRY_TO_TIMESTAMP_NTZ(?), TRY_TO_TIMESTAMP_NTZ(?), ?)""",
            params=[run_id, now_str, dur, _fmt_dt(start_dt), _fmt_dt(end_dt), err],
        ).collect()
        raise
$$;


CREATE OR REPLACE PROCEDURE SP_QOE_REPAIR_REF_1H()
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
    V_BF_RES VARIANT;
    V_MAT_RES VARIANT;
    V_END_UTC VARCHAR;
    V_START_UTC VARCHAR;
BEGIN
    V_END_UTC := TO_VARCHAR(
        DATEADD('minute', -MOD(MINUTE(CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ), 5),
                DATE_TRUNC('minute', CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)),
        'YYYY-MM-DD"T"HH24:MI:SS"Z"'
    );
    V_START_UTC := TO_VARCHAR(
        DATEADD('hour', -4, TO_TIMESTAMP_NTZ(:V_END_UTC, 'YYYY-MM-DD"T"HH24:MI:SS"Z"')),
        'YYYY-MM-DD"T"HH24:MI:SS"Z"'
    );
    CALL SP_QOE_BACKFILL_WINDOW(:V_START_UTC, :V_END_UTC, 4) INTO :V_BF_RES;
    CALL SP_QOE_MATERIALIZE_FEATURES(6) INTO :V_MAT_RES;
    RETURN OBJECT_CONSTRUCT('status', 'SUCCESS', 'repair_sweep', V_BF_RES, 'materialize_6h', V_MAT_RES);
END;
$$;
