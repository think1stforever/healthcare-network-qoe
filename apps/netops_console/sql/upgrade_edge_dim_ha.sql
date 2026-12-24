USE ROLE NETOPS_ENG_ROLE;
USE WAREHOUSE NETOPS_WH_S;

ALTER TABLE NETOPS_DB.TELEMETRY_STG.QOE_DIM_SDWAN_EDGE_CURRENT ADD COLUMN IF NOT EXISTS HA_STATE VARCHAR;
ALTER TABLE NETOPS_DB.TELEMETRY_STG.QOE_DIM_SDWAN_EDGE_CURRENT ADD COLUMN IF NOT EXISTS MODEL_NUMBER VARCHAR;
ALTER TABLE NETOPS_DB.TELEMETRY_STG.QOE_DIM_SDWAN_EDGE_CURRENT ADD COLUMN IF NOT EXISTS EDGE_IP VARCHAR;
ALTER TABLE NETOPS_DB.TELEMETRY_STG.QOE_DIM_SDWAN_EDGE_CURRENT ADD COLUMN IF NOT EXISTS SERVICE_UP_DURATION NUMBER;

CREATE OR REPLACE PROCEDURE NETOPS_DB.TELEMETRY_STG.SP_QOE_REFRESH_EDGE_DIM()
COPY GRANTS
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python','requests','pandas','pyarrow')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (QOE_OBSERVE_EAI)
SECRETS = ('cred'=NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET)
EXECUTE AS OWNER
AS $$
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
    cfg = _load_platform_config(session)
    customer_id = cfg["OBSERVE_CUSTOMER_ID"]
    ds_edges = cfg["DS_SDWAN_EDGES"]
    export_url = f"https://{customer_id}.observeinc.com/v1/meta/export/query"
    run_id = f"edge_dim_{uuid.uuid4().hex[:12]}"
    t0 = time.perf_counter()
    now_utc = datetime.now(timezone.utc)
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
            "RAW_SITE_CODE": (str(rec.get("siteCode")).strip().upper() if rec.get("siteCode") else None),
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
