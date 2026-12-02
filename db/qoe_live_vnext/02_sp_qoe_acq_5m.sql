-- ============================================================================
-- QoE Live vNext (5-Minute Full-Fleet Pipeline) — 02: Python Acquisition SPs
-- Target: HEALTH_OPS_DB.STG_OBSERVE | Role: HEALTH_OPS_ENG_ROLE (No ACCOUNTADMIN)
-- Uses existing QOE_OBSERVE_EAI + QOE_OBSERVE_API_SECRET (alias 'cred')
-- Uses named stage @QOE_VNEXT_INGEST_STAGE + TRANSIENT tables (owner's-rights safe)
-- ============================================================================

USE ROLE HEALTH_OPS_ENG_ROLE;
USE WAREHOUSE HEALTH_OPS_WH_S;
USE DATABASE HEALTH_OPS_DB;
USE SCHEMA STG_OBSERVE;

-- ----------------------------------------------------------------------------
-- 1. SP_QOE_REFRESH_EDGE_DIM: Hourly refresh of SD-WAN Edge Registry
-- ----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_QOE_REFRESH_EDGE_DIM()
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'requests', 'pandas', 'pyarrow')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (QOE_OBSERVE_EAI)
SECRETS = ('cred' = HEALTH_OPS_DB.STG_OBSERVE.QOE_OBSERVE_API_SECRET)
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


_DEFAULT_PLATFORM_CONFIG = {
    "OBSERVE_CUSTOMER_ID": "000000000000",
    "DS_SDWAN_PROMETHEUS": "41000001",
    "DS_SDWAN_EDGES": "41000002",
    "DS_WIRELESS_HEALTH": "41000003",
    "DS_VELO_LINK_SCORE": "41000004",
    "DS_VELO_PATH_SCORE": "41000005",
    "ENTERPRISE_SITE_DEFAULT": "Enterprise",
}


def _load_platform_config(session) -> dict:
    cfg = dict(_DEFAULT_PLATFORM_CONFIG)
    try:
        rows = session.sql(
            "SELECT CONFIG_KEY, CONFIG_VALUE FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_PLATFORM_CONFIG"
        ).collect()
        for r in rows:
            k = str(r["CONFIG_KEY"] or "").strip()
            v = str(r["CONFIG_VALUE"] or "").strip()
            if k and v:
                cfg[k] = v
    except Exception:
        pass
    return cfg

EXCL_RE = re.compile(r"^(STAGED|LAB)[_-]", re.IGNORECASE)

OPAL_EDGES = """
make_col valid_from:row_start_time(), valid_to:row_end_time(), links_json:string(links)
make_table
pick_col valid_from, valid_to, logicalId, Name, siteCode, edgeState, is_non_production, is_business_partner, links_json
make_col latest_vf:window(max(valid_from), group_by(logicalId))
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
            "VALID_FROM_UTC": _ts_str(rec.get("valid_from")),
            "VALID_TO_UTC": _ts_str(rec.get("valid_to")),
            "EXTRACTED_SITE_CODE": extracted,
            "EXCLUDED_PREFIX": excl,
            "VCO_LINK_NAMES_JSON": json.dumps(vco_links),
            "UPDATED_AT_UTC": now_str,
        })

    if not rows:
        raise RuntimeError(f"Observe {ds_edges} returned 0 rows")

    tmp = f"STG_EDGE_DIM_{uuid.uuid4().hex[:10].upper()}"
    ddl = """
        LOGICAL_ID VARCHAR(256), EDGE_NAME VARCHAR(512), RAW_SITE_CODE VARCHAR(128),
        EDGE_STATE VARCHAR(64), IS_NON_PRODUCTION BOOLEAN, IS_BUSINESS_PARTNER BOOLEAN,
        VALID_FROM_UTC VARCHAR(64), VALID_TO_UTC VARCHAR(64),
        EXTRACTED_SITE_CODE VARCHAR(64), EXCLUDED_PREFIX BOOLEAN,
        VCO_LINK_NAMES_JSON VARCHAR(16777216), UPDATED_AT_UTC VARCHAR(64)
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
                       TRY_TO_TIMESTAMP_NTZ(UPDATED_AT_UTC) AS UPDATED_AT_UTC
                FROM {tmp}
                QUALIFY ROW_NUMBER() OVER (PARTITION BY LOGICAL_ID ORDER BY TRY_TO_TIMESTAMP_NTZ(VALID_FROM_UTC) DESC NULLS LAST) = 1
            ) s
            ON t.LOGICAL_ID = s.LOGICAL_ID
            WHEN MATCHED THEN UPDATE SET
                EDGE_NAME = s.EDGE_NAME, RAW_SITE_CODE = s.RAW_SITE_CODE,
                EDGE_STATE = s.EDGE_STATE, IS_NON_PRODUCTION = s.IS_NON_PRODUCTION,
                IS_BUSINESS_PARTNER = s.IS_BUSINESS_PARTNER,
                VALID_FROM_UTC = s.VALID_FROM_UTC, VALID_TO_UTC = s.VALID_TO_UTC,
                EXTRACTED_SITE_CODE = s.EXTRACTED_SITE_CODE, EXCLUDED_PREFIX = s.EXCLUDED_PREFIX,
                VCO_LINK_NAMES = COALESCE(s.VCO_LINK_NAMES, t.VCO_LINK_NAMES),
                UPDATED_AT_UTC = s.UPDATED_AT_UTC
            WHEN NOT MATCHED THEN INSERT (
                LOGICAL_ID, EDGE_NAME, RAW_SITE_CODE, EDGE_STATE,
                IS_NON_PRODUCTION, IS_BUSINESS_PARTNER, VALID_FROM_UTC, VALID_TO_UTC,
                EXTRACTED_SITE_CODE, EXCLUDED_PREFIX, VCO_LINK_NAMES, UPDATED_AT_UTC
            ) VALUES (
                s.LOGICAL_ID, s.EDGE_NAME, s.RAW_SITE_CODE, s.EDGE_STATE,
                s.IS_NON_PRODUCTION, s.IS_BUSINESS_PARTNER, s.VALID_FROM_UTC, s.VALID_TO_UTC,
                s.EXTRACTED_SITE_CODE, s.EXCLUDED_PREFIX, s.VCO_LINK_NAMES, s.UPDATED_AT_UTC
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


-- ----------------------------------------------------------------------------
-- 2. SP_QOE_ACQ_5M: 4 Parallel Observe Calls -> Parquet Staging -> Idempotent MERGE
-- ----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_QOE_ACQ_5M(P_END_UTC VARCHAR DEFAULT NULL)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'requests', 'pandas', 'pyarrow')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (QOE_OBSERVE_EAI)
SECRETS = ('cred' = HEALTH_OPS_DB.STG_OBSERVE.QOE_OBSERVE_API_SECRET)
EXECUTE AS OWNER
AS
$$
import hashlib
import json
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import _snowflake
import pandas as pd
import requests


_DEFAULT_PLATFORM_CONFIG = {
    "OBSERVE_CUSTOMER_ID": "000000000000",
    "DS_SDWAN_PROMETHEUS": "41000001",
    "DS_SDWAN_EDGES": "41000002",
    "DS_WIRELESS_HEALTH": "41000003",
    "DS_VELO_LINK_SCORE": "41000004",
    "DS_VELO_PATH_SCORE": "41000005",
    "ENTERPRISE_SITE_DEFAULT": "Enterprise",
}


def _load_platform_config(session) -> dict:
    cfg = dict(_DEFAULT_PLATFORM_CONFIG)
    try:
        rows = session.sql(
            "SELECT CONFIG_KEY, CONFIG_VALUE FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_PLATFORM_CONFIG"
        ).collect()
        for r in rows:
            k = str(r["CONFIG_KEY"] or "").strip()
            v = str(r["CONFIG_VALUE"] or "").strip()
            if k and v:
                cfg[k] = v
    except Exception:
        pass
    return cfg


OPAL_RAW7 = """
filter metric = "up"
    or (metric = "vceLinkState" and value = 1)
    or metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge"
    or metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge"
    or metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge"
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
dedup
make_col source_event_time_utc:row_start_time(),
    logical_id:string(labels.logical_id),
    path_peer:string(labels.vcePathPeerName),
    series_if_id:string(labels.vcePathIfIntId),
    series_ip:string(labels.vcePathIp),
    series_gw:string(labels.vcePathGwAddr)
filter not is_null(logical_id) and not is_null(path_peer)
make_col prev_val:window(lag(value,1), group_by(metric,logical_id,path_peer,series_if_id,series_ip,series_gw), order_by(source_event_time_utc)),
    prev_ts:window(lag(source_event_time_utc,1), group_by(metric,logical_id,path_peer,series_if_id,series_ip,series_gw), order_by(source_event_time_utc))
make_col dt_ms:int64((source_event_time_utc - prev_ts) / 1ms)
make_col loss_increase:if(is_null(value) or is_null(prev_val) or is_null(dt_ms) or dt_ms <= 0 or dt_ms > 900000, float64_null(), if(float64(value) >= float64(prev_val), float64(value) - float64(prev_val), 0.0))
make_col direction:if(metric = "vcePathRxAveLatency" or metric = "vcePathRxLostPktGauge" or metric = "vcePathRxJitterGauge", "RX", "TX"),
    metric_kind:if(metric = "vcePathRxAveLatency" or metric = "vcePathTxAveLatency", "latency", if(metric = "vcePathRxJitterGauge" or metric = "vcePathTxJitterGauge", "jitter", "loss"))
timechart 5m,
    n_latency_samples:sum(if(metric_kind = "latency" and not is_null(value), 1, 0)),
    latency_sum_ms:sum(if(metric_kind = "latency" and not is_null(value), float64(value), 0.0)),
    n_jitter_samples:sum(if(metric_kind = "jitter" and not is_null(value), 1, 0)),
    jitter_sum_ms:sum(if(metric_kind = "jitter" and not is_null(value), float64(value), 0.0)),
    n_loss_samples:sum(if(metric_kind = "loss" and not is_null(loss_increase), 1, 0)),
    lost_pkts_sum:sum(if(metric_kind = "loss" and not is_null(loss_increase), loss_increase, 0.0)),
    group_by(logical_id, direction)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col avg_latency_ms:if(n_latency_samples > 0, latency_sum_ms / float64(n_latency_samples), float64_null()),
    avg_jitter_ms:if(n_jitter_samples > 0, jitter_sum_ms / float64(n_jitter_samples), float64_null()),
    lost_pkts_total:if(n_loss_samples > 0, lost_pkts_sum, float64_null())
make_table
pick_col bucket_start_utc, bucket_end_utc, logical_id, direction, n_latency_samples, avg_latency_ms, n_jitter_samples, avg_jitter_ms, n_loss_samples, lost_pkts_total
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

def _parse_dt(val):
    if val is None or val == "":
        return None
    s = str(val).strip()
    if s.lstrip("-").isdigit():
        return datetime.fromtimestamp(int(s) / 1e9, tz=timezone.utc)
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc)

def _fmt_dt(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f") if dt is not None else None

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

def _fetch_observe(export_url: str, auth: str, dataset_id: str, opal: str, start_dt: datetime, end_dt: datetime, row_count: int = 100000):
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
        export_url,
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

def run(session, p_end_utc=None):
    run_id = f"acq5m_{uuid.uuid4().hex[:12]}"
    t0 = time.perf_counter()
    now_utc = datetime.now(timezone.utc)
    now_str = _fmt_dt(now_utc)
    cfg = _load_platform_config(session)
    customer_id = cfg["OBSERVE_CUSTOMER_ID"]
    export_url = f"https://{customer_id}.observeinc.com/v1/meta/export/query"
    ds_prom = cfg["DS_SDWAN_PROMETHEUS"]
    ds_wl = cfg["DS_WIRELESS_HEALTH"]
    ds_vlink = cfg["DS_VELO_LINK_SCORE"]
    ds_vhub = cfg["DS_VELO_PATH_SCORE"]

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

    auth = _auth_header(customer_id)
    timings = {}

    try:
        with ThreadPoolExecutor(max_workers=6) as pool:
            f_raw7 = pool.submit(_fetch_observe, export_url, auth, ds_prom, OPAL_RAW7, start_raw7, end_dt, 250000)
            f_eq = pool.submit(_fetch_observe, export_url, auth, ds_prom, OPAL_EDGE_QUAL, start_eq, end_dt, 100000)
            f_hb = pool.submit(_fetch_observe, export_url, auth, ds_prom, OPAL_HB, start_hb, end_dt, 100000)
            f_wl = pool.submit(_fetch_observe, export_url, auth, ds_wl, OPAL_WIRELESS, start_wl, end_dt, 100000)
            f_vlink = pool.submit(_fetch_observe, export_url, auth, ds_vlink, OPAL_VELO_LINK, start_velo, end_dt, 100000)
            f_vhub = pool.submit(_fetch_observe, export_url, auth, ds_vhub, OPAL_VELO_HUB, start_velo, end_dt, 150000)

            raw7_recs, timings["raw7_s"] = f_raw7.result()
            eq_recs, timings["edge_qual_s"] = f_eq.result()
            hb_recs, timings["hb_s"] = f_hb.result()
            wl_recs, timings["wireless_s"] = f_wl.result()
            try:
                vlink_recs, timings["velo_link_s"] = f_vlink.result()
            except Exception as exc:
                vlink_recs, timings["velo_link_err"] = [], str(exc)[:180]
            try:
                vhub_recs, timings["velo_hub_s"] = f_vhub.result()
            except Exception as exc:
                vhub_recs, timings["velo_hub_err"] = [], str(exc)[:180]

        t_merge0 = time.perf_counter()
        modified_ticks = []

        # 1) MERGE Raw-7 (up + 6 vceLink*)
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
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        # 2) MERGE Edge Quality 5m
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
                "INGESTED_AT_UTC": now_str,
            })

        if eq_rows:
            tmp = f"STG_EQ_{uuid.uuid4().hex[:10].upper()}"
            ddl = """
                BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), LOGICAL_ID VARCHAR(256),
                DIRECTION VARCHAR(4), N_LATENCY_SAMPLES NUMBER(10,0), AVG_LATENCY_MS FLOAT,
                N_JITTER_SAMPLES NUMBER(10,0), AVG_JITTER_MS FLOAT,
                N_LOSS_SAMPLES NUMBER(10,0), LOST_PKTS_SUM FLOAT, INGESTED_AT_UTC VARCHAR(64)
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
                        LOST_PKTS_SUM = s.LOST_PKTS_SUM, INGESTED_AT_UTC = s.INGESTED_AT_UTC
                    WHEN NOT MATCHED THEN INSERT (
                        BUCKET_START_UTC, BUCKET_END_UTC, LOGICAL_ID, DIRECTION,
                        N_LATENCY_SAMPLES, AVG_LATENCY_MS, N_JITTER_SAMPLES, AVG_JITTER_MS,
                        N_LOSS_SAMPLES, LOST_PKTS_SUM, INGESTED_AT_UTC
                    ) VALUES (
                        s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.LOGICAL_ID, s.DIRECTION,
                        s.N_LATENCY_SAMPLES, s.AVG_LATENCY_MS, s.N_JITTER_SAMPLES, s.AVG_JITTER_MS,
                        s.N_LOSS_SAMPLES, s.LOST_PKTS_SUM, s.INGESTED_AT_UTC
                    )
                """).collect()
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        # 3) MERGE Unfiltered Heartbeat 5m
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
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        # 4) MERGE Wireless 5m (60m sliding sweep)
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
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        # 5) MERGE Observe VeloScore Link & Hub Cluster Path Scores (DS_VELO_LINK_SCORE / DS_VELO_PATH_SCORE)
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
            finally:
                session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

        timings["merge_s"] = round(time.perf_counter() - t_merge0, 3)
        dur = round(time.perf_counter() - t0, 3)
        min_mod = _fmt_dt(min(modified_ticks)) if modified_ticks else None

        session.sql(
            """INSERT INTO QOE_INGEST_RUN_LOG
               (RUN_ID, JOB_NAME, STATUS, STARTED_AT_UTC, COMPLETED_AT_UTC, DURATION_S,
                WINDOW_START_UTC, WINDOW_END_UTC, MIN_MODIFIED_TICK_UTC,
                RAW7_ROWS, EDGE_QUALITY_ROWS, HEARTBEAT_ROWS, WIRELESS_ROWS, DETAILS)
               SELECT ?, 'SP_QOE_ACQ_5M', 'SUCCESS', TRY_TO_TIMESTAMP_NTZ(?),
                      CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ, ?,
                      TRY_TO_TIMESTAMP_NTZ(?), TRY_TO_TIMESTAMP_NTZ(?), TRY_TO_TIMESTAMP_NTZ(?),
                      ?, ?, ?, ?, PARSE_JSON(?)""",
            params=[
                run_id, now_str, dur, _fmt_dt(start_raw7), _fmt_dt(end_dt), min_mod,
                len(raw7_rows), len(eq_rows), len(hb_rows), len(wl_rows), json.dumps(timings),
            ],
        ).collect()
        return {
            "status": "SUCCESS", "run_id": run_id, "window_end_utc": _fmt_dt(end_dt),
            "duration_s": dur, "timings": timings,
            "counts": {
                "raw7": len(raw7_rows), "edge_qual": len(eq_rows), "hb": len(hb_rows),
                "wireless": len(wl_rows), "velo_link": len(vlink_rows), "velo_hub": len(vhub_rows),
            },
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


-- ----------------------------------------------------------------------------
-- 3. SP_QOE_BACKFILL_WINDOW: Fast Chunked Full-Fleet Backfill (7d in <5 min)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_QOE_BACKFILL_WINDOW(
    P_START_UTC VARCHAR DEFAULT NULL,
    P_END_UTC VARCHAR DEFAULT NULL,
    P_LOOKBACK_HOURS NUMBER DEFAULT 168
)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'requests', 'pandas', 'pyarrow')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (QOE_OBSERVE_EAI)
SECRETS = ('cred' = HEALTH_OPS_DB.STG_OBSERVE.QOE_OBSERVE_API_SECRET)
EXECUTE AS OWNER
AS
$$
import json
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import _snowflake
import pandas as pd
import requests


_DEFAULT_PLATFORM_CONFIG = {
    "OBSERVE_CUSTOMER_ID": "000000000000",
    "DS_SDWAN_PROMETHEUS": "41000001",
    "DS_SDWAN_EDGES": "41000002",
    "DS_WIRELESS_HEALTH": "41000003",
    "DS_VELO_LINK_SCORE": "41000004",
    "DS_VELO_PATH_SCORE": "41000005",
    "ENTERPRISE_SITE_DEFAULT": "Enterprise",
}


def _load_platform_config(session) -> dict:
    cfg = dict(_DEFAULT_PLATFORM_CONFIG)
    try:
        rows = session.sql(
            "SELECT CONFIG_KEY, CONFIG_VALUE FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_PLATFORM_CONFIG"
        ).collect()
        for r in rows:
            k = str(r["CONFIG_KEY"] or "").strip()
            v = str(r["CONFIG_VALUE"] or "").strip()
            if k and v:
                cfg[k] = v
    except Exception:
        pass
    return cfg


OPAL_LINK_AGG = """
filter metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge"
    or metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge"
    or metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge"
dedup
make_col source_event_time_utc:row_start_time(),
    logical_id:string(labels.logical_id),
    link_name:string(labels.vceLinkName),
    labels_json:string(labels)
filter not is_null(logical_id) and not is_null(link_name)
make_col prev_val:window(lag(value,1), group_by(metric,logical_id,link_name,labels_json), order_by(source_event_time_utc)),
    prev_ts:window(lag(source_event_time_utc,1), group_by(metric,logical_id,link_name,labels_json), order_by(source_event_time_utc))
make_col dt_ms:int64((source_event_time_utc - prev_ts) / 1ms)
make_col loss_increase:if(is_null(value) or is_null(prev_val) or is_null(dt_ms) or dt_ms <= 0 or dt_ms > 900000, float64_null(), if(float64(value) >= float64(prev_val), float64(value) - float64(prev_val), 0.0))
make_col is_lat:if(metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge", 1, 0),
    is_jit:if(metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge", 1, 0),
    is_loss:if(metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge", 1, 0)
timechart 5m,
    n_link_success_polls:count_distinct_exact(if(not is_null(value), source_event_time_utc, timestamp_null())),
    n_latency_samples:sum(if(is_lat = 1 and not is_null(value), 1, 0)),
    n_jitter_samples:sum(if(is_jit = 1 and not is_null(value), 1, 0)),
    n_loss_samples:sum(if(is_loss = 1 and not is_null(loss_increase), 1, 0)),
    latency_p50_ms:percentile(if(is_lat = 1, float64(value), float64_null()), 0.50),
    latency_p95_ms:percentile(if(is_lat = 1, float64(value), float64_null()), 0.95),
    latency_max_ms:max(if(is_lat = 1, float64(value), float64_null())),
    jitter_p50_ms:percentile(if(is_jit = 1, float64(value), float64_null()), 0.50),
    jitter_p95_ms:percentile(if(is_jit = 1, float64(value), float64_null()), 0.95),
    jitter_max_ms:max(if(is_jit = 1, float64(value), float64_null())),
    loss_pkts_p50:percentile(if(is_loss = 1, loss_increase, float64_null()), 0.50),
    loss_pkts_p95:percentile(if(is_loss = 1, loss_increase, float64_null()), 0.95),
    loss_pkts_max:max(if(is_loss = 1, loss_increase, float64_null())),
    group_by(logical_id, link_name)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_table
pick_col bucket_start_utc, bucket_end_utc, logical_id, link_name, n_link_success_polls, n_latency_samples, n_jitter_samples, n_loss_samples, latency_p50_ms, latency_p95_ms, latency_max_ms, jitter_p50_ms, jitter_p95_ms, jitter_max_ms, loss_pkts_p50, loss_pkts_p95, loss_pkts_max
"""

OPAL_EDGE_QUAL = """
filter metric = "vcePathRxAveLatency" or metric = "vcePathTxAveLatency"
    or metric = "vcePathRxLostPktGauge" or metric = "vcePathTxLostPktGauge"
    or metric = "vcePathRxJitterGauge" or metric = "vcePathTxJitterGauge"
dedup
make_col source_event_time_utc:row_start_time(),
    logical_id:string(labels.logical_id),
    path_peer:string(labels.vcePathPeerName),
    series_if_id:string(labels.vcePathIfIntId),
    series_ip:string(labels.vcePathIp),
    series_gw:string(labels.vcePathGwAddr)
filter not is_null(logical_id) and not is_null(path_peer)
make_col prev_val:window(lag(value,1), group_by(metric,logical_id,path_peer,series_if_id,series_ip,series_gw), order_by(source_event_time_utc)),
    prev_ts:window(lag(source_event_time_utc,1), group_by(metric,logical_id,path_peer,series_if_id,series_ip,series_gw), order_by(source_event_time_utc))
make_col dt_ms:int64((source_event_time_utc - prev_ts) / 1ms)
make_col loss_increase:if(is_null(value) or is_null(prev_val) or is_null(dt_ms) or dt_ms <= 0 or dt_ms > 900000, float64_null(), if(float64(value) >= float64(prev_val), float64(value) - float64(prev_val), 0.0))
make_col direction:if(metric = "vcePathRxAveLatency" or metric = "vcePathRxLostPktGauge" or metric = "vcePathRxJitterGauge", "RX", "TX"),
    metric_kind:if(metric = "vcePathRxAveLatency" or metric = "vcePathTxAveLatency", "latency", if(metric = "vcePathRxJitterGauge" or metric = "vcePathTxJitterGauge", "jitter", "loss"))
timechart 5m,
    n_latency_samples:sum(if(metric_kind = "latency" and not is_null(value), 1, 0)),
    latency_sum_ms:sum(if(metric_kind = "latency" and not is_null(value), float64(value), 0.0)),
    n_jitter_samples:sum(if(metric_kind = "jitter" and not is_null(value), 1, 0)),
    jitter_sum_ms:sum(if(metric_kind = "jitter" and not is_null(value), float64(value), 0.0)),
    n_loss_samples:sum(if(metric_kind = "loss" and not is_null(loss_increase), 1, 0)),
    lost_pkts_sum:sum(if(metric_kind = "loss" and not is_null(loss_increase), loss_increase, 0.0)),
    group_by(logical_id, direction)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col avg_latency_ms:if(n_latency_samples > 0, latency_sum_ms / float64(n_latency_samples), float64_null()),
    avg_jitter_ms:if(n_jitter_samples > 0, jitter_sum_ms / float64(n_jitter_samples), float64_null()),
    lost_pkts_total:if(n_loss_samples > 0, lost_pkts_sum, float64_null())
make_table
pick_col bucket_start_utc, bucket_end_utc, logical_id, direction, n_latency_samples, avg_latency_ms, n_jitter_samples, avg_jitter_ms, n_loss_samples, lost_pkts_total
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

def _fetch(export_url, auth, ds, opal, st, en):
    body = {
        "query": {"outputStage": "main", "stages": [{"stageID": "main", "input": [{"inputName": "src", "datasetId": str(ds)}], "pipeline": opal}]},
        "rowCount": "100000",
    }
    resp = requests.post(
        export_url,
        params={"startTime": st.strftime("%Y-%m-%dT%H:%M:%SZ"), "endTime": en.strftime("%Y-%m-%dT%H:%M:%SZ")},
        headers={"Authorization": auth, "Content-Type": "application/json", "Accept": "application/x-ndjson"},
        json=body,
        timeout=(10, 180),
    )
    if resp.status_code != 200:
        raise RuntimeError(f"Backfill Observe ds={ds} {st}..{en} HTTP {resp.status_code}")
    return [json.loads(l) for l in resp.text.splitlines() if l.strip()]

def _chunks(start_dt, end_dt, hours):
    cur = start_dt
    out = []
    step = timedelta(hours=hours)
    while cur < end_dt:
        nxt = min(cur + step, end_dt)
        out.append((cur, nxt))
        cur = nxt
    return out

def run(session, p_start_utc=None, p_end_utc=None, p_lookback_hours=168):
    run_id = f"bf_{uuid.uuid4().hex[:12]}"
    t0 = time.perf_counter()
    now_utc = datetime.now(timezone.utc)
    now_str = _fmt_dt(now_utc)
    cfg = _load_platform_config(session)
    customer_id = cfg["OBSERVE_CUSTOMER_ID"]
    export_url = f"https://{customer_id}.observeinc.com/v1/meta/export/query"
    ds_prom = cfg["DS_SDWAN_PROMETHEUS"]
    ds_edges = cfg["DS_SDWAN_EDGES"]
    ds_wl = cfg["DS_WIRELESS_HEALTH"]

    if p_end_utc:
        end_dt = _parse_dt(p_end_utc)
    else:
        anchor = now_utc - timedelta(seconds=60)
        end_dt = anchor.replace(second=0, microsecond=0) - timedelta(minutes=anchor.minute % 5)

    if p_start_utc:
        start_dt = _parse_dt(p_start_utc)
    else:
        start_dt = end_dt - timedelta(hours=int(p_lookback_hours or 168))

    auth = _auth_header(customer_id)

    link_chunks = _chunks(start_dt, end_dt, 4)
    eq_chunks = _chunks(start_dt, end_dt, 6)
    hb_chunks = _chunks(start_dt, end_dt, 6)
    wl_chunks = _chunks(start_dt, end_dt, 12)

    counts = {"link_feat": 0, "edge_qual": 0, "hb": 0, "wireless": 0}

    # 1) Backfill Edge Quality (6h chunks, 4 workers, 20m lead-in)
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [(cs, ce, pool.submit(_fetch, export_url, auth, ds_prom, OPAL_EDGE_QUAL, cs - timedelta(minutes=20), ce)) for cs, ce in eq_chunks]
        eq_rows = []
        for cs, ce, f in futs:
            for r in f.result():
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
                    "INGESTED_AT_UTC": now_str,
                })
    if eq_rows:
        counts["edge_qual"] = len(eq_rows)
        tmp = f"STG_BF_EQ_{uuid.uuid4().hex[:8].upper()}"
        ddl = "BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), LOGICAL_ID VARCHAR(256), DIRECTION VARCHAR(4), N_LATENCY_SAMPLES NUMBER(10,0), AVG_LATENCY_MS FLOAT, N_JITTER_SAMPLES NUMBER(10,0), AVG_JITTER_MS FLOAT, N_LOSS_SAMPLES NUMBER(10,0), LOST_PKTS_SUM FLOAT, INGESTED_AT_UTC VARCHAR(64)"
        try:
            _stage_load(session, tmp, ddl, pd.DataFrame(eq_rows))
            session.sql(f"""
                MERGE INTO QOE_LIVE_RAW_EDGE_QUALITY_5M t
                USING (
                    SELECT TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                           TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                           LOGICAL_ID, DIRECTION, N_LATENCY_SAMPLES, AVG_LATENCY_MS,
                           N_JITTER_SAMPLES, AVG_JITTER_MS, N_LOSS_SAMPLES, LOST_PKTS_SUM,
                           TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                    FROM {tmp}
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY BUCKET_END_UTC, LOGICAL_ID, DIRECTION ORDER BY INGESTED_AT_UTC DESC) = 1
                ) s
                ON t.BUCKET_END_UTC = s.BUCKET_END_UTC AND t.LOGICAL_ID = s.LOGICAL_ID AND t.DIRECTION = s.DIRECTION
                WHEN MATCHED THEN UPDATE SET BUCKET_START_UTC=s.BUCKET_START_UTC, N_LATENCY_SAMPLES=s.N_LATENCY_SAMPLES, AVG_LATENCY_MS=s.AVG_LATENCY_MS, N_JITTER_SAMPLES=s.N_JITTER_SAMPLES, AVG_JITTER_MS=s.AVG_JITTER_MS, N_LOSS_SAMPLES=s.N_LOSS_SAMPLES, LOST_PKTS_SUM=s.LOST_PKTS_SUM, INGESTED_AT_UTC=s.INGESTED_AT_UTC
                WHEN NOT MATCHED THEN INSERT (BUCKET_START_UTC, BUCKET_END_UTC, LOGICAL_ID, DIRECTION, N_LATENCY_SAMPLES, AVG_LATENCY_MS, N_JITTER_SAMPLES, AVG_JITTER_MS, N_LOSS_SAMPLES, LOST_PKTS_SUM, INGESTED_AT_UTC)
                VALUES (s.BUCKET_START_UTC, s.BUCKET_END_UTC, s.LOGICAL_ID, s.DIRECTION, s.N_LATENCY_SAMPLES, s.AVG_LATENCY_MS, s.N_JITTER_SAMPLES, s.AVG_JITTER_MS, s.N_LOSS_SAMPLES, s.LOST_PKTS_SUM, s.INGESTED_AT_UTC)
            """).collect()
        finally:
            session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

    # 2) Backfill Heartbeat (6h chunks, 4 workers)
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [(cs, ce, pool.submit(_fetch, export_url, auth, ds_prom, OPAL_HB, cs, ce)) for cs, ce in hb_chunks]
        hb_rows = []
        for cs, ce, f in futs:
            for r in f.result():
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
    if hb_rows:
        counts["hb"] = len(hb_rows)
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
        finally:
            session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

    # 3) Backfill Wireless (12h chunks, 4 workers)
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [(cs, ce, pool.submit(_fetch, export_url, auth, ds_wl, OPAL_WIRELESS, cs, ce)) for cs, ce in wl_chunks]
        wl_rows = []
        for cs, ce, f in futs:
            for r in f.result():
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
    if wl_rows:
        counts["wireless"] = len(wl_rows)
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
        finally:
            session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

    # 4) Backfill Link 5m (4h chunks, 4 workers, 20m lead-in) directly into QOE_LIVE_FEAT_SDWAN_LINK_5M
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [(cs, ce, pool.submit(_fetch, export_url, auth, ds_prom, OPAL_LINK_AGG, cs - timedelta(minutes=20), ce)) for cs, ce in link_chunks]
        lk_rows = []
        for cs, ce, f in futs:
            for r in f.result():
                bs_dt = _parse_dt(r.get("bucket_start_utc"))
                be_dt = _parse_dt(r.get("bucket_end_utc"))
                lid = r.get("logical_id")
                ln = r.get("link_name")
                if bs_dt is None or be_dt is None or be_dt <= cs or be_dt > ce or not lid or not ln:
                    continue
                n_polls = _int(r.get("n_link_success_polls")) or 0
                lk_rows.append({
                    "BUCKET_START_UTC": _fmt_dt(bs_dt), "BUCKET_END_UTC": _fmt_dt(be_dt),
                    "EDGE_ID": str(lid), "LINK_ID": str(ln),
                    "LINK_SILENT": n_polls == 0, "LINK_UP": n_polls > 0,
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
                    "CREATED_AT_UTC": now_str,
                })
    if lk_rows:
        counts["link_feat"] = len(lk_rows)
        tmp = f"STG_BF_LK_{uuid.uuid4().hex[:8].upper()}"
        ddl = "BUCKET_START_UTC VARCHAR(64), BUCKET_END_UTC VARCHAR(64), EDGE_ID VARCHAR(256), LINK_ID VARCHAR(512), LINK_SILENT BOOLEAN, LINK_UP BOOLEAN, N_LINK_SUCCESS_POLLS NUMBER(10,0), N_LATENCY_SAMPLES NUMBER(10,0), N_JITTER_SAMPLES NUMBER(10,0), N_LOSS_SAMPLES NUMBER(10,0), LATENCY_P50_MS FLOAT, LATENCY_P95_MS FLOAT, LATENCY_MAX_MS FLOAT, JITTER_P50_MS FLOAT, JITTER_P95_MS FLOAT, JITTER_MAX_MS FLOAT, LOSS_PKTS_P50 FLOAT, LOSS_PKTS_P95 FLOAT, LOSS_PKTS_MAX FLOAT, CREATED_AT_UTC VARCHAR(64)"
        try:
            _stage_load(session, tmp, ddl, pd.DataFrame(lk_rows))
            session.sql(f"""
                MERGE INTO QOE_LIVE_FEAT_SDWAN_LINK_5M t
                USING (
                    SELECT TRY_TO_TIMESTAMP_NTZ(s.BUCKET_START_UTC) AS BUCKET_START_UTC,
                           TRY_TO_TIMESTAMP_NTZ(s.BUCKET_END_UTC) AS BUCKET_END_UTC,
                           s.EDGE_ID, s.LINK_ID, s.LINK_SILENT, s.LINK_UP, s.N_LINK_SUCCESS_POLLS,
                           s.N_LATENCY_SAMPLES, s.N_JITTER_SAMPLES, s.N_LOSS_SAMPLES,
                           s.LATENCY_P50_MS, s.LATENCY_P95_MS, s.LATENCY_MAX_MS,
                           s.JITTER_P50_MS, s.JITTER_P95_MS, s.JITTER_MAX_MS,
                           s.LOSS_PKTS_P50, s.LOSS_PKTS_P95, s.LOSS_PKTS_MAX,
                           e.EXTRACTED_SITE_CODE AS SITE_CODE,
                           TRY_TO_TIMESTAMP_NTZ(s.CREATED_AT_UTC) AS CREATED_AT_UTC
                    FROM {tmp} s
                    LEFT JOIN QOE_DIM_SDWAN_EDGE_CURRENT e ON e.LOGICAL_ID = s.EDGE_ID
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY s.BUCKET_END_UTC, s.EDGE_ID, s.LINK_ID ORDER BY s.CREATED_AT_UTC DESC) = 1
                ) src
                ON t.TICK_END_UTC = src.BUCKET_END_UTC AND t.EDGE_ID = src.EDGE_ID AND t.LINK_ID = src.LINK_ID AND t.REPLAY_MODE = 'as_of_event'
                WHEN MATCHED THEN UPDATE SET
                    LINK_SILENT=src.LINK_SILENT, LINK_UP=src.LINK_UP, N_LINK_SUCCESS_POLLS=src.N_LINK_SUCCESS_POLLS,
                    N_LATENCY_SAMPLES=src.N_LATENCY_SAMPLES, N_JITTER_SAMPLES=src.N_JITTER_SAMPLES, N_LOSS_SAMPLES=src.N_LOSS_SAMPLES,
                    LATENCY_P50_MS=src.LATENCY_P50_MS, LATENCY_P95_MS=src.LATENCY_P95_MS, LATENCY_MAX_MS=src.LATENCY_MAX_MS,
                    JITTER_P50_MS=src.JITTER_P50_MS, JITTER_P95_MS=src.JITTER_P95_MS, JITTER_MAX_MS=src.JITTER_MAX_MS,
                    LOSS_PKTS_P50=src.LOSS_PKTS_P50, LOSS_PKTS_P95=src.LOSS_PKTS_P95, LOSS_PKTS_MAX=src.LOSS_PKTS_MAX,
                    SITE_CODE=src.SITE_CODE, CREATED_AT_UTC=src.CREATED_AT_UTC
                WHEN NOT MATCHED THEN INSERT (
                    ARRIVAL_CUTOFF_UTC, BUCKET_END_UTC, BUCKET_START_UTC, CONTEXT_HASH, CREATED_AT_UTC,
                    EDGE_ID, FEATURE_MATERIALIZATION_ID, FEATURE_VERSION, INCIDENT_ID,
                    JITTER_MAX_MS, JITTER_P50_MS, JITTER_P95_MS, LATENCY_MAX_MS, LATENCY_P50_MS, LATENCY_P95_MS,
                    LINK_ID, LINK_SILENT, LINK_UP, LOSS_MAX_PCT, LOSS_P50_PCT, LOSS_P95_PCT,
                    LOSS_PKTS_MAX, LOSS_PKTS_P50, LOSS_PKTS_P95,
                    N_JITTER_SAMPLES, N_LATENCY_SAMPLES, N_LINK_SUCCESS_POLLS, N_LOSS_SAMPLES,
                    OPAL_SHA256, REFERENCE_AS_OF_UTC, REFERENCE_POLICY, REPLAY_MODE, SCOPE_HASH,
                    SITE_CODE, SOURCE_DATASET_IDS, TICK_END_UTC
                ) VALUES (
                    NULL, src.BUCKET_END_UTC, src.BUCKET_START_UTC, 'vnext-backfill', src.CREATED_AT_UTC,
                    src.EDGE_ID, '{run_id}', 'vnext-2.0', 'LIVE_FLEET',
                    src.JITTER_MAX_MS, src.JITTER_P50_MS, src.JITTER_P95_MS, src.LATENCY_MAX_MS, src.LATENCY_P50_MS, src.LATENCY_P95_MS,
                    src.LINK_ID, src.LINK_SILENT, src.LINK_UP, NULL, NULL, NULL,
                    src.LOSS_PKTS_MAX, src.LOSS_PKTS_P50, src.LOSS_PKTS_P95,
                    src.N_JITTER_SAMPLES, src.N_LATENCY_SAMPLES, src.N_LINK_SUCCESS_POLLS, src.N_LOSS_SAMPLES,
                    'vnext-opal-link-bf', src.CREATED_AT_UTC, 'facility_master_daily', 'as_of_event', 'full-fleet',
                    src.SITE_CODE, ARRAY_CONSTRUCT('{ds_prom}','{ds_edges}'), src.BUCKET_END_UTC
                )
            """).collect()
        finally:
            session.sql(f"DROP TABLE IF EXISTS {tmp}").collect()

    dur = round(time.perf_counter() - t0, 3)
    session.sql(
        """INSERT INTO QOE_INGEST_RUN_LOG
           (RUN_ID, JOB_NAME, STATUS, STARTED_AT_UTC, COMPLETED_AT_UTC, DURATION_S,
            WINDOW_START_UTC, WINDOW_END_UTC, RAW7_ROWS, EDGE_QUALITY_ROWS, HEARTBEAT_ROWS, WIRELESS_ROWS)
           VALUES (?, 'SP_QOE_BACKFILL_WINDOW', 'SUCCESS', TRY_TO_TIMESTAMP_NTZ(?),
                   CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ, ?,
                   TRY_TO_TIMESTAMP_NTZ(?), TRY_TO_TIMESTAMP_NTZ(?), ?, ?, ?, ?)""",
        params=[run_id, now_str, dur, _fmt_dt(start_dt), _fmt_dt(end_dt),
                counts["link_feat"], counts["edge_qual"], counts["hb"], counts["wireless"]],
    ).collect()
    return {"status": "SUCCESS", "run_id": run_id, "duration_s": dur, "counts": counts}
$$;


-- ----------------------------------------------------------------------------
-- 4. SP_QOE_REPAIR_REF_1H: Hourly Edge Dim Refresh + 4h Deep Repair Sweep
-- ----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_QOE_REPAIR_REF_1H()
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
    V_EDGE_RES VARIANT;
    V_BF_RES VARIANT;
    V_MAT_RES VARIANT;
    V_END_UTC VARCHAR;
    V_START_UTC VARCHAR;
BEGIN
    CALL SP_QOE_REFRESH_EDGE_DIM() INTO :V_EDGE_RES;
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
    RETURN OBJECT_CONSTRUCT('status', 'SUCCESS', 'edge_dim', V_EDGE_RES, 'repair_sweep', V_BF_RES, 'materialize_6h', V_MAT_RES);
END;
$$;
