USE ROLE NETOPS_ENG_ROLE;
USE WAREHOUSE NETOPS_WH_S;
USE DATABASE NETOPS_DB;
USE SCHEMA TELEMETRY_STG;

CREATE TRANSIENT TABLE IF NOT EXISTS NETOPS_DB.TELEMETRY_STG.MC_VENDOR_TICKET_UPDATES (
    UPDATE_ID VARCHAR PRIMARY KEY,
    CREATED_AT_UTC VARCHAR,
    ADO_WORK_ITEM_ID NUMBER,
    SNOW_NUMBER VARCHAR,
    SITE_CODE VARCHAR,
    CIRCUIT_ID VARCHAR,
    VENDOR_NAME VARCHAR,
    VENDOR_TICKET VARCHAR,
    RECOVERY_STATUS VARCHAR,
    UPDATE_NOTE_SCRUBBED VARCHAR,
    CREATED_BY_ROLE VARCHAR,
    SOURCE VARCHAR,
    CONFIDENCE FLOAT
) DATA_RETENTION_TIME_IN_DAYS = 0;

CREATE TRANSIENT TABLE IF NOT EXISTS NETOPS_DB.TELEMETRY_STG.MC_ALERT_DISMISSALS (
    EVENT_KEY VARCHAR PRIMARY KEY,
    SITE_CODE VARCHAR,
    REASON VARCHAR,
    DISMISSED_BY_ROLE VARCHAR,
    DISMISSED_AT_UTC VARCHAR,
    IS_ACTIVE BOOLEAN
) DATA_RETENTION_TIME_IN_DAYS = 0;

CREATE TRANSIENT TABLE IF NOT EXISTS NETOPS_DB.TELEMETRY_STG.MC_CTS_AUTO_RECONCILIATION (
    RECON_KEY VARCHAR PRIMARY KEY,
    ADO_WORK_ITEM_ID NUMBER,
    SNOW_NUMBER VARCHAR,
    SITE_CODE VARCHAR,
    CIRCUIT_ID VARCHAR,
    VENDOR_NAME VARCHAR,
    VENDOR_TICKET VARCHAR,
    AUTO_RECOVERY_STATE VARCHAR,
    EVIDENCE_SUMMARY VARCHAR,
    COMPUTED_AT_UTC VARCHAR
) DATA_RETENTION_TIME_IN_DAYS = 0;

ALTER TABLE IF EXISTS NETOPS_DB.TELEMETRY_STG.MC_VENDOR_TICKET_UPDATES SET DATA_RETENTION_TIME_IN_DAYS = 0;
ALTER TABLE IF EXISTS NETOPS_DB.TELEMETRY_STG.MC_ALERT_DISMISSALS SET DATA_RETENTION_TIME_IN_DAYS = 0;
ALTER TABLE IF EXISTS NETOPS_DB.TELEMETRY_STG.MC_CTS_AUTO_RECONCILIATION SET DATA_RETENTION_TIME_IN_DAYS = 0;

GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE NETOPS_DB.TELEMETRY_STG.MC_VENDOR_TICKET_UPDATES TO ROLE NETOPS_ENG_ROLE;
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE NETOPS_DB.TELEMETRY_STG.MC_ALERT_DISMISSALS TO ROLE NETOPS_ENG_ROLE;
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE NETOPS_DB.TELEMETRY_STG.MC_CTS_AUTO_RECONCILIATION TO ROLE NETOPS_ENG_ROLE;
REVOKE SELECT ON TABLE NETOPS_DB.TELEMETRY_STG.MC_VENDOR_TICKET_UPDATES FROM ROLE NETOPS_READ_ROLE;
REVOKE SELECT ON TABLE NETOPS_DB.TELEMETRY_STG.MC_ALERT_DISMISSALS FROM ROLE NETOPS_READ_ROLE;
REVOKE SELECT ON TABLE NETOPS_DB.TELEMETRY_STG.MC_CTS_AUTO_RECONCILIATION FROM ROLE NETOPS_READ_ROLE;

CREATE OR REPLACE FUNCTION NETOPS_DB.TELEMETRY_STG.FN_MC_NORM_VENDOR_FAMILY(RAW_VAL VARCHAR)
RETURNS VARCHAR
LANGUAGE SQL
IMMUTABLE
AS
$$
    CASE
        WHEN NULLIF(TRIM(COALESCE(RAW_VAL, '')), '') IS NULL THEN ''
        WHEN REGEXP_INSTR(COALESCE(RAW_VAL, ''), '(^|[^a-z0-9])at[[:space:]]*&[[:space:]]*t([^a-z0-9]|$)|(^|[^a-z0-9])att([^a-z0-9]|$)', 1, 1, 0, 'i') > 0 THEN 'att'
        WHEN REGEXP_INSTR(COALESCE(RAW_VAL, ''), '(^|[^a-z0-9])(lumen|centurylink|level[[:space:]]*3)([^a-z0-9]|$)', 1, 1, 0, 'i') > 0 THEN 'lumen'
        WHEN REGEXP_INSTR(COALESCE(RAW_VAL, ''), '(^|[^a-z0-9])(verizon|vzb|mci)([^a-z0-9]|$)', 1, 1, 0, 'i') > 0 THEN 'verizon'
        WHEN REGEXP_INSTR(COALESCE(RAW_VAL, ''), '(^|[^a-z0-9])(comcast|xfinity)([^a-z0-9]|$)', 1, 1, 0, 'i') > 0 THEN 'comcast'
        WHEN REGEXP_INSTR(COALESCE(RAW_VAL, ''), '(^|[^a-z0-9])(spectrum|charter)([^a-z0-9]|$)', 1, 1, 0, 'i') > 0 THEN 'spectrum'
        -- Illustrative vendor family normalization; customize for your contracted ISPs.
        WHEN REGEXP_INSTR(COALESCE(RAW_VAL, ''), '(^|[^a-z0-9])(frontier|ftr)([^a-z0-9]|$)', 1, 1, 0, 'i') > 0 THEN 'frontier'
        WHEN REGEXP_INSTR(COALESCE(RAW_VAL, ''), '(^|[^a-z0-9])windstream([^a-z0-9]|$)', 1, 1, 0, 'i') > 0 THEN 'windstream'
        WHEN REGEXP_INSTR(COALESCE(RAW_VAL, ''), '(^|[^a-z0-9])cox([^a-z0-9]|$)', 1, 1, 0, 'i') > 0 THEN 'cox'
        WHEN REGEXP_INSTR(COALESCE(RAW_VAL, ''), '(^|[^a-z0-9])carrier[[:space:]_-]*a([^a-z0-9]|$)', 1, 1, 0, 'i') > 0 THEN 'carriera'
        WHEN REGEXP_INSTR(COALESCE(RAW_VAL, ''), '(^|[^a-z0-9])carrier[[:space:]_-]*b([^a-z0-9]|$)', 1, 1, 0, 'i') > 0 THEN 'carrierb'
        ELSE REGEXP_REPLACE(LOWER(TRIM(COALESCE(RAW_VAL, ''))), '[^a-z0-9]+', '')
    END
$$;

GRANT USAGE ON FUNCTION NETOPS_DB.TELEMETRY_STG.FN_MC_NORM_VENDOR_FAMILY(VARCHAR) TO ROLE NETOPS_ENG_ROLE;

CREATE OR REPLACE PROCEDURE NETOPS_DB.TELEMETRY_STG.SP_MC_AUTOMATE_CTS_OPS()
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'run'
EXECUTE AS CALLER
AS
$$
import datetime
import json
import re

EMAIL_SCRUB_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
PHONE_SCRUB_RE = re.compile(
    r"(?:\+?1[-.\s]?)?(?:\(\d{3}\)[-.\s]?|\d{3}[-.\s])\d{3}[-.\s]\d{4}|\+1\d{10}\b"
)
SSN_SCRUB_RE = re.compile(r"\b\d{3}-\d{2}-\d{4}\b")
MRN_SCRUB_RE = re.compile(r"\b(?:MRN|PATIENT[ _-]?ID)\s*[:#=-]?\s*[A-Za-z0-9-]{4,}\b", re.IGNORECASE)

VALID_RECOVERY_STATUSES = frozenset({
    "Awaiting Vendor Response",
    "Vendor Investigating",
    "Technician Dispatched",
    "Repair In Progress",
    "Monitoring After Repair",
    "Resolved - Pending Confirmation",
    "Closed",
})


def scrub_text(val, limit=500):
    text = str(val or "").strip()
    if not text:
        return None
    text = EMAIL_SCRUB_RE.sub("[redacted-email]", text)
    text = SSN_SCRUB_RE.sub("[redacted-ssn]", text)
    text = MRN_SCRUB_RE.sub("[redacted-mrn]", text)
    text = PHONE_SCRUB_RE.sub("[redacted-phone]", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:limit] if text else None


def invoke_cortex_matcher(session, prompt_text):
    for model_name in ("gpt-4.1-mini", "openai-gpt-4.1"):
        try:
            rows = session.sql(
                "SELECT SNOWFLAKE.CORTEX.COMPLETE(?, ?)",
                params=[model_name, prompt_text],
            ).collect()
            if rows and rows[0][0]:
                return str(rows[0][0]), model_name
        except Exception:
            continue
    return None, None


def normalize_vendor_family(raw_val):
    cleaned = str(raw_val or "").strip().lower()
    if not cleaned:
        return ""
    tokens = set(re.findall(r"[a-z0-9]+", cleaned))
    if re.search(r"(?<![a-z0-9])at\s*&\s*t(?![a-z0-9])", cleaned) or "att" in tokens or ("at" in tokens and "t" in tokens):
        return "att"
    if "lumen" in tokens or "centurylink" in tokens or "level3" in tokens or ("level" in tokens and "3" in tokens):
        return "lumen"
    # Illustrative vendor family normalization — customize for your contracted ISPs.
    if "verizon" in tokens or "vzb" in tokens or "mci" in tokens:
        return "verizon"
    if "comcast" in tokens or "xfinity" in tokens:
        return "comcast"
    if "spectrum" in tokens or "charter" in tokens:
        return "spectrum"
    if "frontier" in tokens or "ftr" in tokens:
        return "frontier"
    if "windstream" in tokens:
        return "windstream"
    if "cox" in tokens:
        return "cox"
    if "carriera" in tokens:
        return "carriera"
    if "carrierb" in tokens:
        return "carrierb"
    return "".join(re.findall(r"[a-z0-9]+", cleaned))


def normalize_id_token(raw_val):
    return re.sub(r"[^A-Z0-9]", "", str(raw_val or "").strip().upper())


def parse_variant_list(raw_val):
    if raw_val is None:
        return []
    if isinstance(raw_val, (list, tuple)):
        return [str(x) for x in raw_val if x is not None]
    if isinstance(raw_val, str):
        stripped = raw_val.strip()
        if not stripped:
            return []
        try:
            loaded = json.loads(stripped)
            if isinstance(loaded, list):
                return [str(x) for x in loaded if x is not None]
        except Exception:
            return [stripped]
    return []


def has_identifier_conflict(email_vendor, email_tickets, email_circuits, cand):
    ev_fam = normalize_vendor_family(email_vendor)
    cv_fam = normalize_vendor_family(cand.get("vendor"))
    if ev_fam and cv_fam and ev_fam != cv_fam:
        return True
    email_vt_set = {normalize_id_token(t) for t in parse_variant_list(email_tickets) if normalize_id_token(t)}
    cand_vt = normalize_id_token(cand.get("vendor_ticket"))
    if email_vt_set and cand_vt and cand_vt not in email_vt_set:
        return True
    email_ckt_set = {
        normalize_id_token(c)
        for c in parse_variant_list(email_circuits)
        if len(normalize_id_token(c)) >= 6
    }
    cand_ckt = normalize_id_token(cand.get("circuit"))
    if email_ckt_set and len(cand_ckt) >= 6 and cand_ckt not in email_ckt_set:
        return True
    return False


def extract_json_object(raw_text):
    text = str(raw_text or "").strip()
    if not text:
        return None
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end <= start:
        return None
    try:
        parsed = json.loads(text[start:end + 1])
        return parsed if isinstance(parsed, dict) else None
    except Exception:
        return None


def run(session):
    now_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    session.sql("""
        CREATE OR REPLACE TEMPORARY TABLE NETOPS_DB.TELEMETRY_STG.TMP_MC_ACTIVE_AUTO_LIFECYCLE AS
        WITH LATEST_GEN AS (
            SELECT GENERATION_ID
            FROM NETOPS_DB.TELEMETRY_STG.NETOPS_SNAP_GENERATIONS
            WHERE STATUS = 'PUBLISHED'
            ORDER BY PUBLISHED_AT_UTC DESC NULLS LAST
            LIMIT 1
        ),
        LIVE_EDGE_LINKS AS (
            SELECT
                UPPER(TRIM(COALESCE(PHYSICAL_SITE_CODE, SPLIT_PART(ENTITY_ID, ':', 2)))) AS SITE_CODE,
                REGEXP_REPLACE(UPPER(TRIM(COALESCE(CIRCUIT_ID, ''))), '[^A-Z0-9]', '') AS CIRCUIT_NORM,
                REGEXP_REPLACE(UPPER(TRIM(COALESCE(TRIM(SPLIT_PART(LINK_ID, '|', 4)), ''))), '[^A-Z0-9]', '') AS LINK_CKT_NORM
            FROM NETOPS_DB.TELEMETRY_STG.NETOPS_SNAP_SDWAN_LINK_24H
            WHERE SNAP_GEN_ID = (SELECT GENERATION_ID FROM LATEST_GEN)
              AND NULLIF(TRIM(COALESCE(PHYSICAL_SITE_CODE, SPLIT_PART(ENTITY_ID, ':', 2))), '') IS NOT NULL
            GROUP BY 1, 2, 3
        ),
        HUMAN_RESTORES AS (
            SELECT
                UPPER(TRIM(SITE_CODE)) AS SITE_CODE,
                REGEXP_REPLACE(UPPER(TRIM(COALESCE(CIRCUIT_REF, ''))), '[^A-Z0-9]', '') AS CIRCUIT_NORM
            FROM NETOPS_DB.TELEMETRY_STG.MC_OPERATOR_DISMISSALS
            WHERE STARTSWITH(STATE_ID, 'mc_op_restore_')
              AND IS_ACTIVE = FALSE
        ),
        INV_NONPROD AS (
            SELECT
                'auto_lifecycle_inv_' || SHA2(UPPER(TRIM(I.SITE_CODE)) || '|' || UPPER(TRIM(COALESCE(I.CARRIER_CIRCUIT_ID, I.VENDOR_CIRCUIT_ID, I.ROW_KEY))), 256) AS STATE_ID,
                'circuit|' || UPPER(TRIM(I.SITE_CODE)) || '|' || UPPER(TRIM(COALESCE(I.CARRIER_CIRCUIT_ID, I.VENDOR_CIRCUIT_ID, I.ROW_KEY))) AS ITEM_KEY,
                UPPER(TRIM(I.SITE_CODE)) AS SITE_CODE,
                UPPER(TRIM(COALESCE(I.CARRIER_CIRCUIT_ID, I.VENDOR_CIRCUIT_ID, I.ROW_KEY))) AS CIRCUIT_REF,
                CASE
                    WHEN LOWER(I.STATUS) LIKE '%disconnect%' OR LOWER(I.STATUS) = 'inactive' THEN 'Decommissioned'
                    ELSE 'In Provisioning'
                END AS REASON,
                'Auto-suppressed by Snowflake CTS automation from circuit inventory status: ' || I.STATUS AS NOTE
            FROM NETOPS_DB.TELEMETRY_STG.NETOPS_CIRCUIT_INVENTORY I
            JOIN LIVE_EDGE_LINKS L
              ON L.SITE_CODE = UPPER(TRIM(I.SITE_CODE))
             AND LENGTH(REGEXP_REPLACE(UPPER(TRIM(COALESCE(I.CARRIER_CIRCUIT_ID, I.VENDOR_CIRCUIT_ID, ''))), '[^A-Z0-9]', '')) >= 6
             AND (
                 (L.CIRCUIT_NORM <> '' AND L.CIRCUIT_NORM = REGEXP_REPLACE(UPPER(TRIM(COALESCE(I.CARRIER_CIRCUIT_ID, I.VENDOR_CIRCUIT_ID, ''))), '[^A-Z0-9]', ''))
                 OR (L.LINK_CKT_NORM <> '' AND L.LINK_CKT_NORM = REGEXP_REPLACE(UPPER(TRIM(COALESCE(I.CARRIER_CIRCUIT_ID, I.VENDOR_CIRCUIT_ID, ''))), '[^A-Z0-9]', ''))
             )
            WHERE NULLIF(TRIM(I.SITE_CODE), '') IS NOT NULL
              AND NULLIF(TRIM(COALESCE(I.CARRIER_CIRCUIT_ID, I.VENDOR_CIRCUIT_ID)), '') IS NOT NULL
              AND I.STATUS IN (
                  'Disconnect Completed',
                  'Disconnect Ordered',
                  'Disconnection Approval Pending',
                  'Disconnect Request Approved',
                  'InActive',
                  'Test & Turn Up',
                  'Circuit Order / Delivery'
              )
            QUALIFY ROW_NUMBER() OVER (PARTITION BY STATE_ID ORDER BY I.SYNCED_UTC DESC NULLS LAST) = 1
        ),
        ADO_NONPROD AS (
            SELECT
                'auto_lifecycle_ado_' || TO_VARCHAR(A.WORK_ITEM_ID) AS STATE_ID,
                'circuit|' || UPPER(TRIM(A.PARSED_SITE_CODE)) || '|' || UPPER(TRIM(A.PARSED_CIRCUIT_ID)) AS ITEM_KEY,
                UPPER(TRIM(A.PARSED_SITE_CODE)) AS SITE_CODE,
                UPPER(TRIM(A.PARSED_CIRCUIT_ID)) AS CIRCUIT_REF,
                CASE
                    WHEN A.CATEGORY = 'DECOMMISSION' THEN 'Decommissioned'
                    ELSE 'In Provisioning'
                END AS REASON,
                'Auto-suppressed by Snowflake CTS automation from open ADO #' || TO_VARCHAR(A.WORK_ITEM_ID) || ' (' || A.CATEGORY || ')' AS NOTE
            FROM NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED A
            JOIN LIVE_EDGE_LINKS L
              ON L.SITE_CODE = UPPER(TRIM(A.PARSED_SITE_CODE))
             AND LENGTH(REGEXP_REPLACE(UPPER(TRIM(COALESCE(A.PARSED_CIRCUIT_ID, ''))), '[^A-Z0-9]', '')) >= 6
             AND (
                 (L.CIRCUIT_NORM <> '' AND L.CIRCUIT_NORM = REGEXP_REPLACE(UPPER(TRIM(A.PARSED_CIRCUIT_ID)), '[^A-Z0-9]', ''))
                 OR (L.LINK_CKT_NORM <> '' AND L.LINK_CKT_NORM = REGEXP_REPLACE(UPPER(TRIM(A.PARSED_CIRCUIT_ID)), '[^A-Z0-9]', ''))
             )
            WHERE A.IS_OPEN = TRUE
              AND A.CATEGORY IN ('DECOMMISSION', 'TEST_AND_TURN_UP')
              AND NULLIF(TRIM(A.PARSED_SITE_CODE), '') IS NOT NULL
              AND NULLIF(TRIM(A.PARSED_CIRCUIT_ID), '') IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (PARTITION BY STATE_ID ORDER BY A.CHANGED_UTC DESC NULLS LAST) = 1
        ),
        CANDIDATES AS (
            SELECT STATE_ID, ITEM_KEY, SITE_CODE, CIRCUIT_REF, REASON, NOTE FROM INV_NONPROD
            UNION ALL
            SELECT STATE_ID, ITEM_KEY, SITE_CODE, CIRCUIT_REF, REASON, NOTE FROM ADO_NONPROD
        )
        SELECT C.*
        FROM CANDIDATES C
        WHERE NOT EXISTS (
            SELECT 1
            FROM HUMAN_RESTORES HR
            WHERE HR.SITE_CODE = C.SITE_CODE
              AND HR.CIRCUIT_NORM <> ''
              AND HR.CIRCUIT_NORM = REGEXP_REPLACE(UPPER(TRIM(COALESCE(C.CIRCUIT_REF, ''))), '[^A-Z0-9]', '')
        )
    """).collect()

    lifecycle_res = session.sql("""
        MERGE INTO NETOPS_DB.TELEMETRY_STG.MC_OPERATOR_DISMISSALS T
        USING NETOPS_DB.TELEMETRY_STG.TMP_MC_ACTIVE_AUTO_LIFECYCLE S
        ON T.STATE_ID = S.STATE_ID
        WHEN MATCHED AND STARTSWITH(T.STATE_ID, 'auto_lifecycle_') AND (
            COALESCE(T.IS_ACTIVE, FALSE) = FALSE
            OR COALESCE(T.SITE_CODE, '') <> COALESCE(S.SITE_CODE, '')
            OR COALESCE(T.CIRCUIT_REF, '') <> COALESCE(S.CIRCUIT_REF, '')
            OR COALESCE(T.REASON, '') <> COALESCE(S.REASON, '')
            OR COALESCE(T.NOTE, '') <> COALESCE(S.NOTE, '')
            OR COALESCE(T.DISMISSED_BY, '') <> 'AUTO_LIFECYCLE'
        ) THEN UPDATE SET
            T.ITEM_KEY = S.ITEM_KEY,
            T.SITE_CODE = S.SITE_CODE,
            T.CIRCUIT_REF = S.CIRCUIT_REF,
            T.REASON = S.REASON,
            T.NOTE = S.NOTE,
            T.DISMISSED_BY = 'AUTO_LIFECYCLE',
            T.DISMISSED_UTC = CASE
                WHEN COALESCE(T.IS_ACTIVE, FALSE) = TRUE AND COALESCE(T.REASON, '') = COALESCE(S.REASON, '')
                    THEN COALESCE(T.DISMISSED_UTC, ?)
                ELSE ?
            END,
            T.IS_ACTIVE = TRUE,
            T.LOADED_AT_UTC = ?
        WHEN NOT MATCHED THEN INSERT (
            STATE_ID, ITEM_KEY, SITE_CODE, CIRCUIT_REF, REASON, NOTE,
            DISMISSED_BY, DISMISSED_UTC, IS_ACTIVE, LOADED_AT_UTC
        ) VALUES (
            S.STATE_ID, S.ITEM_KEY, S.SITE_CODE, S.CIRCUIT_REF, S.REASON, S.NOTE,
            'AUTO_LIFECYCLE', ?, TRUE, ?
        )
    """, params=[now_utc, now_utc, now_utc, now_utc, now_utc]).collect()
    auto_lifecycle_rows = int(sum((r[0] or 0) + (r[1] or 0) for r in lifecycle_res)) if lifecycle_res else 0

    deact_res = session.sql("""
        UPDATE NETOPS_DB.TELEMETRY_STG.MC_OPERATOR_DISMISSALS T
        SET IS_ACTIVE = FALSE,
            LOADED_AT_UTC = ?
        WHERE STARTSWITH(T.STATE_ID, 'auto_lifecycle_')
          AND COALESCE(T.IS_ACTIVE, FALSE) = TRUE
          AND NOT EXISTS (
              SELECT 1
              FROM NETOPS_DB.TELEMETRY_STG.TMP_MC_ACTIVE_AUTO_LIFECYCLE S
              WHERE S.STATE_ID = T.STATE_ID
          )
    """, params=[now_utc]).collect()
    auto_lifecycle_deactivated = int(deact_res[0][0]) if deact_res and deact_res[0] else 0

    det_res = session.sql("""
        MERGE INTO NETOPS_DB.TELEMETRY_STG.MC_VENDOR_TICKET_UPDATES T
        USING (
            WITH EMAIL_TOKENS AS (
                SELECT
                    E.ROW_ID,
                    COALESCE(NULLIF(E.MESSAGE_ID, ''), E.ROW_ID) AS MSG_KEY,
                    E.RECEIVED_UTC,
                    E.PARSED_VENDOR,
                    NETOPS_DB.TELEMETRY_STG.FN_MC_NORM_VENDOR_FAMILY(E.PARSED_VENDOR) AS VENDOR_FAMILY,
                    E.PARSED_INC_NUMBER,
                    E.SUGGESTED_STATUS,
                    E.SUBJECT,
                    E.BODY_SCRUBBED,
                    ARRAY_SIZE(COALESCE(E.PARSED_VENDOR_TICKETS, ARRAY_CONSTRUCT())) AS EMAIL_VT_COUNT,
                    UPPER(TRIM(VT.VALUE::VARCHAR)) AS EMAIL_VT,
                    UPPER(TRIM(CK.VALUE::VARCHAR)) AS EMAIL_CKT
                FROM NETOPS_DB.TELEMETRY_STG.MC_VENDOR_EMAIL_QUEUE E,
                LATERAL FLATTEN(INPUT => E.PARSED_VENDOR_TICKETS, OUTER => TRUE) VT,
                LATERAL FLATTEN(INPUT => E.PARSED_CIRCUIT_IDS, OUTER => TRUE) CK
                WHERE TRY_TO_TIMESTAMP_NTZ(E.RECEIVED_UTC) >= DATEADD('day', -14, SYSDATE())
            ),
            ADO_CANDIDATES AS (
                SELECT
                    A.*,
                    NETOPS_DB.TELEMETRY_STG.FN_MC_NORM_VENDOR_FAMILY(A.VENDOR) AS VENDOR_FAMILY
                FROM NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED A
                WHERE A.IS_OPEN = TRUE
            ),
            DV_CANDIDATES AS (
                SELECT
                    DV.*,
                    NETOPS_DB.TELEMETRY_STG.FN_MC_NORM_VENDOR_FAMILY(DV.VENDOR_NAME) AS VENDOR_FAMILY
                FROM NETOPS_DB.TELEMETRY_STG.NETOPS_CRM_CARRIER_TICKETS DV
            ),
            ALL_MATCHES AS (
                SELECT
                    ET.MSG_KEY,
                    'ado_' || TO_VARCHAR(A.WORK_ITEM_ID) AS TARGET_KEY,
                    'auto_email_' || ET.MSG_KEY || '_ado_' || TO_VARCHAR(A.WORK_ITEM_ID) AS UPDATE_ID,
                    COALESCE(ET.RECEIVED_UTC, ?) AS CREATED_AT_UTC,
                    A.WORK_ITEM_ID AS ADO_WORK_ITEM_ID,
                    COALESCE(NULLIF(A.INCIDENT_NUMBER, ''), ET.PARSED_INC_NUMBER) AS SNOW_NUMBER,
                    A.PARSED_SITE_CODE AS SITE_CODE,
                    A.PARSED_CIRCUIT_ID AS CIRCUIT_ID,
                    COALESCE(NULLIF(A.VENDOR, ''), ET.PARSED_VENDOR) AS VENDOR_NAME,
                    COALESCE(
                        NULLIF(A.VENDOR_TICKET, ''),
                        IFF(
                            (NULLIF(ET.EMAIL_VT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(A.VENDOR_TICKET, ''))) = ET.EMAIL_VT)
                            OR ET.EMAIL_VT_COUNT <= 1,
                            NULLIF(ET.EMAIL_VT, ''),
                            NULL
                        )
                    ) AS VENDOR_TICKET,
                    COALESCE(ET.SUGGESTED_STATUS, 'Vendor Investigating') AS RECOVERY_STATUS,
                    NETOPS_DB.TELEMETRY_STG.FN_MC_SCRUB_SNAPSHOT_TEXT(
                        LEFT(COALESCE(ET.SUBJECT, '') || ' — ' || COALESCE(ET.BODY_SCRUBBED, ''), 500)
                    ) AS UPDATE_NOTE_SCRUBBED,
                    'AUTO_LIFECYCLE' AS CREATED_BY_ROLE,
                    'email_deterministic' AS SOURCE,
                    CASE
                        WHEN NULLIF(ET.EMAIL_VT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(A.VENDOR_TICKET, ''))) = ET.EMAIL_VT THEN 1
                        WHEN NULLIF(ET.EMAIL_CKT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(A.PARSED_CIRCUIT_ID, ''))) = ET.EMAIL_CKT THEN 2
                        ELSE 3
                    END AS MATCH_PRIORITY,
                    CASE
                        WHEN NULLIF(ET.EMAIL_VT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(A.VENDOR_TICKET, ''))) = ET.EMAIL_VT THEN 0.96::FLOAT
                        WHEN NULLIF(ET.EMAIL_CKT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(A.PARSED_CIRCUIT_ID, ''))) = ET.EMAIL_CKT THEN 0.92::FLOAT
                        ELSE 0.88::FLOAT
                    END AS CONFIDENCE
                FROM EMAIL_TOKENS ET
                JOIN ADO_CANDIDATES A
                  ON (ET.VENDOR_FAMILY = '' OR A.VENDOR_FAMILY = '' OR ET.VENDOR_FAMILY = A.VENDOR_FAMILY)
                 AND (NULLIF(A.VENDOR_TICKET, '') IS NULL OR NULLIF(ET.EMAIL_VT, '') IS NULL OR UPPER(TRIM(A.VENDOR_TICKET)) = ET.EMAIL_VT)
                 AND (NULLIF(A.PARSED_CIRCUIT_ID, '') IS NULL OR NULLIF(ET.EMAIL_CKT, '') IS NULL OR UPPER(TRIM(A.PARSED_CIRCUIT_ID)) = ET.EMAIL_CKT)
                 AND (
                     (NULLIF(ET.EMAIL_VT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(A.VENDOR_TICKET, ''))) = ET.EMAIL_VT)
                     OR (NULLIF(ET.EMAIL_CKT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(A.PARSED_CIRCUIT_ID, ''))) = ET.EMAIL_CKT)
                     OR (NULLIF(ET.PARSED_INC_NUMBER, '') IS NOT NULL AND UPPER(TRIM(COALESCE(A.INCIDENT_NUMBER, ''))) = UPPER(TRIM(ET.PARSED_INC_NUMBER)))
                 )
                UNION ALL
                SELECT
                    ET.MSG_KEY,
                    COALESCE('ado_' || TO_VARCHAR(DV.ADO_WORK_ITEM_ID), 'dv_' || DV.DATAVERSE_ID) AS TARGET_KEY,
                    'auto_email_' || ET.MSG_KEY || '_' || COALESCE('ado_' || TO_VARCHAR(DV.ADO_WORK_ITEM_ID), 'dv_' || DV.DATAVERSE_ID) AS UPDATE_ID,
                    COALESCE(ET.RECEIVED_UTC, ?) AS CREATED_AT_UTC,
                    DV.ADO_WORK_ITEM_ID,
                    COALESCE(NULLIF(DV.SNOW_NUMBER, ''), ET.PARSED_INC_NUMBER) AS SNOW_NUMBER,
                    DV.SITE_CODE,
                    DV.CIRCUIT_ID,
                    COALESCE(NULLIF(DV.VENDOR_NAME, ''), ET.PARSED_VENDOR) AS VENDOR_NAME,
                    COALESCE(
                        NULLIF(DV.VENDOR_TICKET, ''),
                        IFF(
                            (NULLIF(ET.EMAIL_VT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(DV.VENDOR_TICKET, ''))) = ET.EMAIL_VT)
                            OR ET.EMAIL_VT_COUNT <= 1,
                            NULLIF(ET.EMAIL_VT, ''),
                            NULL
                        )
                    ) AS VENDOR_TICKET,
                    COALESCE(ET.SUGGESTED_STATUS, 'Vendor Investigating') AS RECOVERY_STATUS,
                    NETOPS_DB.TELEMETRY_STG.FN_MC_SCRUB_SNAPSHOT_TEXT(
                        LEFT(COALESCE(ET.SUBJECT, '') || ' — ' || COALESCE(ET.BODY_SCRUBBED, ''), 500)
                    ) AS UPDATE_NOTE_SCRUBBED,
                    'AUTO_LIFECYCLE' AS CREATED_BY_ROLE,
                    'email_deterministic' AS SOURCE,
                    CASE
                        WHEN NULLIF(ET.EMAIL_VT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(DV.VENDOR_TICKET, ''))) = ET.EMAIL_VT THEN 1
                        WHEN NULLIF(ET.EMAIL_CKT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(DV.CIRCUIT_ID, ''))) = ET.EMAIL_CKT THEN 2
                        ELSE 3
                    END AS MATCH_PRIORITY,
                    CASE
                        WHEN NULLIF(ET.EMAIL_VT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(DV.VENDOR_TICKET, ''))) = ET.EMAIL_VT THEN 0.97::FLOAT
                        WHEN NULLIF(ET.EMAIL_CKT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(DV.CIRCUIT_ID, ''))) = ET.EMAIL_CKT THEN 0.93::FLOAT
                        ELSE 0.89::FLOAT
                    END AS CONFIDENCE
                FROM EMAIL_TOKENS ET
                JOIN DV_CANDIDATES DV
                  ON (ET.VENDOR_FAMILY = '' OR DV.VENDOR_FAMILY = '' OR ET.VENDOR_FAMILY = DV.VENDOR_FAMILY)
                 AND (NULLIF(DV.VENDOR_TICKET, '') IS NULL OR NULLIF(ET.EMAIL_VT, '') IS NULL OR UPPER(TRIM(DV.VENDOR_TICKET)) = ET.EMAIL_VT)
                 AND (NULLIF(DV.CIRCUIT_ID, '') IS NULL OR NULLIF(ET.EMAIL_CKT, '') IS NULL OR UPPER(TRIM(DV.CIRCUIT_ID)) = ET.EMAIL_CKT)
                 AND (
                     (NULLIF(ET.EMAIL_VT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(DV.VENDOR_TICKET, ''))) = ET.EMAIL_VT)
                     OR (NULLIF(ET.EMAIL_CKT, '') IS NOT NULL AND UPPER(TRIM(COALESCE(DV.CIRCUIT_ID, ''))) = ET.EMAIL_CKT)
                     OR (NULLIF(ET.PARSED_INC_NUMBER, '') IS NOT NULL AND UPPER(TRIM(COALESCE(DV.SNOW_NUMBER, ''))) = UPPER(TRIM(ET.PARSED_INC_NUMBER)))
                 )
            ),
            DEDUPED_BY_TARGET AS (
                SELECT *
                FROM ALL_MATCHES
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY UPDATE_ID
                    ORDER BY MATCH_PRIORITY ASC, CONFIDENCE DESC, CREATED_AT_UTC DESC NULLS LAST
                ) = 1
            ),
            BEST_PER_MSG AS (
                SELECT
                    *,
                    MIN(MATCH_PRIORITY) OVER (PARTITION BY MSG_KEY) AS BEST_PRIORITY_FOR_MSG,
                    COUNT(DISTINCT TARGET_KEY) OVER (PARTITION BY MSG_KEY, MATCH_PRIORITY) AS TARGETS_AT_PRIORITY
                FROM DEDUPED_BY_TARGET
            )
            SELECT
                UPDATE_ID, CREATED_AT_UTC, ADO_WORK_ITEM_ID, SNOW_NUMBER, SITE_CODE,
                CIRCUIT_ID, VENDOR_NAME, VENDOR_TICKET, RECOVERY_STATUS,
                UPDATE_NOTE_SCRUBBED, CREATED_BY_ROLE, SOURCE, CONFIDENCE
            FROM BEST_PER_MSG
            WHERE MATCH_PRIORITY = BEST_PRIORITY_FOR_MSG
              AND (MATCH_PRIORITY < 3 OR TARGETS_AT_PRIORITY = 1)
        ) S
        ON T.UPDATE_ID = S.UPDATE_ID
        WHEN NOT MATCHED THEN INSERT (
            UPDATE_ID, CREATED_AT_UTC, ADO_WORK_ITEM_ID, SNOW_NUMBER, SITE_CODE,
            CIRCUIT_ID, VENDOR_NAME, VENDOR_TICKET, RECOVERY_STATUS,
            UPDATE_NOTE_SCRUBBED, CREATED_BY_ROLE, SOURCE, CONFIDENCE
        ) VALUES (
            S.UPDATE_ID, S.CREATED_AT_UTC, S.ADO_WORK_ITEM_ID, S.SNOW_NUMBER, S.SITE_CODE,
            S.CIRCUIT_ID, S.VENDOR_NAME, S.VENDOR_TICKET, S.RECOVERY_STATUS,
            S.UPDATE_NOTE_SCRUBBED, S.CREATED_BY_ROLE, S.SOURCE, S.CONFIDENCE
        )
    """, params=[now_utc, now_utc]).collect()
    det_email_matches = int(sum((r[0] or 0) for r in det_res)) if det_res else 0

    session.sql("""
        CREATE TRANSIENT TABLE IF NOT EXISTS NETOPS_DB.TELEMETRY_STG.MC_VENDOR_EMAIL_LLM_ATTEMPTS (
            MSG_KEY VARCHAR PRIMARY KEY,
            ATTEMPTED_AT_UTC VARCHAR,
            MATCHED BOOLEAN
        ) DATA_RETENTION_TIME_IN_DAYS = 0
    """).collect()
    session.sql(
        "DELETE FROM NETOPS_DB.TELEMETRY_STG.MC_VENDOR_EMAIL_LLM_ATTEMPTS "
        "WHERE TRY_TO_TIMESTAMP_NTZ(ATTEMPTED_AT_UTC) < DATEADD('day', -14, SYSDATE())"
    ).collect()

    unmatched_emails = session.sql("""
        SELECT
            COALESCE(NULLIF(E.MESSAGE_ID, ''), E.ROW_ID) AS MSG_KEY,
            E.RECEIVED_UTC,
            E.PARSED_VENDOR,
            NETOPS_DB.TELEMETRY_STG.FN_MC_SCRUB_SNAPSHOT_TEXT(E.SUBJECT) AS SUBJECT_SCRUBBED,
            NETOPS_DB.TELEMETRY_STG.FN_MC_SCRUB_SNAPSHOT_TEXT(LEFT(COALESCE(E.BODY_SCRUBBED, ''), 800)) AS BODY_SNIPPET,
            E.PARSED_VENDOR_TICKETS,
            E.PARSED_CIRCUIT_IDS
        FROM NETOPS_DB.TELEMETRY_STG.MC_VENDOR_EMAIL_QUEUE E
        WHERE TRY_TO_TIMESTAMP_NTZ(E.RECEIVED_UTC) >= DATEADD('day', -7, SYSDATE())
          AND NOT EXISTS (
              SELECT 1
              FROM NETOPS_DB.TELEMETRY_STG.MC_VENDOR_TICKET_UPDATES U
              WHERE CONTAINS(U.UPDATE_ID, COALESCE(NULLIF(E.MESSAGE_ID, ''), E.ROW_ID))
          )
          AND NOT EXISTS (
              SELECT 1
              FROM NETOPS_DB.TELEMETRY_STG.MC_VENDOR_EMAIL_LLM_ATTEMPTS A
              WHERE A.MSG_KEY = COALESCE(NULLIF(E.MESSAGE_ID, ''), E.ROW_ID)
          )
        QUALIFY ROW_NUMBER() OVER (PARTITION BY MSG_KEY ORDER BY E.RECEIVED_UTC DESC NULLS LAST) = 1
        ORDER BY E.RECEIVED_UTC DESC NULLS LAST
        LIMIT 8
    """).collect()

    cortex_matches = 0
    cortex_model_used = None
    if unmatched_emails:
        open_candidates = session.sql("""
            SELECT
                WORK_ITEM_ID,
                COALESCE(PARSED_SITE_CODE, '') AS SITE_CODE,
                COALESCE(PARSED_CIRCUIT_ID, '') AS CIRCUIT_ID,
                COALESCE(VENDOR, '') AS VENDOR,
                COALESCE(VENDOR_TICKET, '') AS VENDOR_TICKET,
                COALESCE(INCIDENT_NUMBER, '') AS INCIDENT_NUMBER,
                NETOPS_DB.TELEMETRY_STG.FN_MC_SCRUB_SNAPSHOT_TEXT(LEFT(COALESCE(TITLE, ''), 100)) AS TITLE
            FROM NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED
            WHERE IS_OPEN = TRUE
              AND CATEGORY = 'OUTAGE_TICKET'
            ORDER BY CHANGED_UTC DESC NULLS LAST
            LIMIT 40
        """).collect()
        cand_list = [
            {
                "ado_id": int(r[0]),
                "site": r[1],
                "circuit": r[2],
                "vendor": r[3],
                "vendor_ticket": r[4],
                "inc": r[5],
                "title": r[6] or "",
            }
            for r in open_candidates
        ]
        cand_by_id = {c["ado_id"]: c for c in cand_list}
        cand_json = json.dumps(cand_list)

        for row in unmatched_emails:
            msg_key, recv_utc, vendor, subj, body = row[0], row[1], row[2], row[3], row[4]
            email_vts = row[5] if len(row) > 5 else []
            email_ckts = row[6] if len(row) > 6 else []
            prompt = (
                "Match this carrier ticket email to at most one open ADO outage ticket from the JSON list. "
                "Return ONLY a JSON object with keys: vendor_ticket (string or null), recovery_status "
                "(one of: Awaiting Vendor Response, Vendor Investigating, Technician Dispatched, Repair In Progress, "
                "Monitoring After Repair, Resolved - Pending Confirmation, Closed), matched_ado_work_item_id "
                "(integer or null), scrubbed_summary (short string with zero emails/phones/names), confidence (0.0 to 1.0). "
                f"EMAIL_VENDOR: {vendor or ''} | "
                f"EMAIL_SUBJECT: {subj or ''} | "
                f"EMAIL_BODY: {body or ''} | "
                f"OPEN_ADO_CANDIDATES: {cand_json}"
            )
            raw_reply, used_model = invoke_cortex_matcher(session, prompt)
            if not used_model or raw_reply is None:
                continue
            cortex_model_used = used_model
            parsed = extract_json_object(raw_reply)
            session.sql(
                "MERGE INTO NETOPS_DB.TELEMETRY_STG.MC_VENDOR_EMAIL_LLM_ATTEMPTS T "
                "USING (SELECT ? AS MSG_KEY) S ON T.MSG_KEY = S.MSG_KEY "
                "WHEN NOT MATCHED THEN INSERT (MSG_KEY, ATTEMPTED_AT_UTC, MATCHED) VALUES (?, ?, FALSE)",
                params=[msg_key, msg_key, now_utc],
            ).collect()
            if not parsed:
                continue
            try:
                conf = float(parsed.get("confidence") or 0.0)
            except Exception:
                conf = 0.0
            matched_id = parsed.get("matched_ado_work_item_id")
            try:
                matched_id_int = int(matched_id) if matched_id is not None else None
            except Exception:
                matched_id_int = None
            if conf < 0.80 or matched_id_int not in cand_by_id:
                continue
            cand = cand_by_id[matched_id_int]
            if has_identifier_conflict(vendor, email_vts, email_ckts, cand):
                continue
            parsed_email_vt_list = [str(t).strip() for t in parse_variant_list(email_vts) if str(t).strip()]
            email_vt_norms = {normalize_id_token(t) for t in parsed_email_vt_list if normalize_id_token(t)}
            cand_vt_norm = normalize_id_token(cand.get("vendor_ticket"))
            model_vt_norm = normalize_id_token(parsed.get("vendor_ticket"))
            if model_vt_norm:
                allowed_norms = set(email_vt_norms)
                if cand_vt_norm:
                    allowed_norms.add(cand_vt_norm)
                if allowed_norms and model_vt_norm not in allowed_norms:
                    continue
            rec_status = str(parsed.get("recovery_status") or "").strip()
            if rec_status not in VALID_RECOVERY_STATUSES:
                rec_status = "Vendor Investigating"
            vt = cand["vendor_ticket"] or None
            if not vt and len(parsed_email_vt_list) == 1:
                only_vt = parsed_email_vt_list[0]
                if not (only_vt.isdigit() and len(only_vt) in (9, 10)):
                    vt = only_vt[:80]
            summary = scrub_text(parsed.get("scrubbed_summary") or subj, limit=400)
            upd_id = f"auto_email_llm_{msg_key}_ado_{matched_id_int}"
            session.sql(
                """
                MERGE INTO NETOPS_DB.TELEMETRY_STG.MC_VENDOR_TICKET_UPDATES T
                USING (SELECT ? AS UPDATE_ID) S
                ON T.UPDATE_ID = S.UPDATE_ID
                WHEN NOT MATCHED THEN INSERT (
                    UPDATE_ID, CREATED_AT_UTC, ADO_WORK_ITEM_ID, SNOW_NUMBER, SITE_CODE,
                    CIRCUIT_ID, VENDOR_NAME, VENDOR_TICKET, RECOVERY_STATUS,
                    UPDATE_NOTE_SCRUBBED, CREATED_BY_ROLE, SOURCE, CONFIDENCE
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    NETOPS_DB.TELEMETRY_STG.FN_MC_SCRUB_SNAPSHOT_TEXT(?),
                    'AUTO_LIFECYCLE', 'cortex_llm', ?
                )
                """,
                params=[
                    upd_id,
                    upd_id,
                    recv_utc or now_utc,
                    matched_id_int,
                    cand["inc"] or None,
                    cand["site"] or None,
                    cand["circuit"] or None,
                    vendor or cand["vendor"] or None,
                    vt,
                    rec_status,
                    summary,
                    conf,
                ],
            ).collect()
            session.sql(
                "UPDATE NETOPS_DB.TELEMETRY_STG.MC_VENDOR_EMAIL_LLM_ATTEMPTS SET MATCHED = TRUE WHERE MSG_KEY = ?",
                params=[msg_key],
            ).collect()
            cortex_matches += 1

    recon_res = session.sql("""
        MERGE INTO NETOPS_DB.TELEMETRY_STG.MC_CTS_AUTO_RECONCILIATION T
        USING (
            WITH VCO_FRESHNESS AS (
                SELECT
                    COUNT(*) AS TOTAL_EVENTS,
                    MAX(TRY_TO_TIMESTAMP_NTZ(LOADED_AT_UTC)) AS MAX_LOADED_TS
                FROM NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS
            ),
            VCO_FRESH_GUARD AS (
                SELECT 1 AS OK
                FROM VCO_FRESHNESS
                WHERE TOTAL_EVENTS > 0
                  AND MAX_LOADED_TS >= DATEADD('minute', -45, SYSDATE())
            ),
            SNOW_STATUS_BY_INC AS (
                SELECT
                    UPPER(TRIM(NUMBER)) AS INC_NUMBER,
                    MAX(STATE) AS SNOW_STATE,
                    MAX(IFF(LOWER(COALESCE(STATE, '')) NOT IN ('resolved', 'closed', 'canceled', 'cancelled'), 1, 0)) AS HAS_OPEN_STATE,
                    MAX(IFF(LOWER(COALESCE(STATE, '')) IN ('resolved', 'closed', 'canceled', 'cancelled'), 1, 0)) AS HAS_CLOSED_STATE
                FROM NETOPS_DB.TELEMETRY_STG.V_NETOPS_SERVICENOW_INCIDENTS_14D
                WHERE NULLIF(TRIM(NUMBER), '') IS NOT NULL
                GROUP BY 1
            ),
            RECENT_VCO_TRANSITIONS AS (
                SELECT
                    UPPER(TRIM(SITE_CODE)) AS SITE_CODE,
                    COUNT_IF(DIRECTION = 'DOWN') AS DOWN_CNT_60M,
                    COUNT_IF(DIRECTION = 'UP') AS UP_CNT_60M
                FROM NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS
                WHERE TRY_TO_TIMESTAMP_NTZ(EVENT_TS_UTC) >= DATEADD('minute', -60, SYSDATE())
                GROUP BY 1
            ),
            LATEST_GEN AS (
                SELECT GENERATION_ID
                FROM NETOPS_DB.TELEMETRY_STG.NETOPS_SNAP_GENERATIONS
                WHERE STATUS = 'PUBLISHED'
                ORDER BY PUBLISHED_AT_UTC DESC NULLS LAST
                LIMIT 1
            ),
            SNAP_TICK_BOUND AS (
                SELECT MAX(TICK_END_UTC) AS MAX_SNAP_TICK
                FROM NETOPS_DB.TELEMETRY_STG.NETOPS_SNAP_SITE_TICK_5M
                WHERE SNAP_GEN_ID = (SELECT GENERATION_ID FROM LATEST_GEN)
            ),
            CONNECTED_VCO_SITES AS (
                SELECT DISTINCT UPPER(TRIM(SITE_CODE)) AS SITE_CODE
                FROM NETOPS_DB.TELEMETRY_STG.NETOPS_SNAP_EDGE_INVENTORY
                WHERE SNAP_GEN_ID = (SELECT GENERATION_ID FROM LATEST_GEN)
                  AND UPPER(COALESCE(EDGE_STATE, '')) = 'CONNECTED'
                  AND NULLIF(TRIM(SITE_CODE), '') IS NOT NULL
            ),
            LATEST_LINK_STATES AS (
                SELECT
                    UPPER(TRIM(COALESCE(PHYSICAL_SITE_CODE, SPLIT_PART(ENTITY_ID, ':', 2)))) AS SITE_CODE,
                    REGEXP_REPLACE(UPPER(TRIM(COALESCE(CIRCUIT_ID, ''))), '[^A-Z0-9]', '') AS CIRCUIT_NORM,
                    REGEXP_REPLACE(UPPER(TRIM(COALESCE(TRIM(SPLIT_PART(LINK_ID, '|', 4)), ''))), '[^A-Z0-9]', '') AS LINK_CKT_NORM,
                    LOWER(COALESCE(LINK_STATE, '')) AS LINK_STATE_L,
                    LINK_UP_FLAG,
                    COALESCE(IS_DISMISSED, FALSE) AS IS_DISMISSED
                FROM NETOPS_DB.TELEMETRY_STG.NETOPS_SNAP_SDWAN_LINK_24H
                WHERE SNAP_GEN_ID = (SELECT GENERATION_ID FROM LATEST_GEN)
                  AND TICK_END_UTC >= DATEADD('minute', -30, SYSDATE())
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY ENTITY_ID, LINK_KEY
                    ORDER BY TICK_END_UTC DESC NULLS LAST
                ) = 1
            ),
            SITE_LINK_HEALTH AS (
                SELECT
                    SITE_CODE,
                    COUNT_IF(NOT IS_DISMISSED) AS ACTIVE_LINK_COUNT,
                    COUNT_IF(
                        NOT IS_DISMISSED
                        AND LINK_UP_FLAG >= 1.0
                        AND LINK_STATE_L NOT IN ('dead', 'disconnected', 'initial', 'unusable', 'down', 'offline', 'standby')
                    ) AS UP_LINK_COUNT,
                    COUNT_IF(
                        NOT IS_DISMISSED
                        AND LINK_STATE_L <> 'standby'
                        AND (
                            COALESCE(LINK_UP_FLAG, 0.0) < 1.0
                            OR LINK_STATE_L IN ('dead', 'disconnected', 'initial', 'unusable', 'down', 'offline')
                        )
                    ) AS DOWN_LINK_COUNT
                FROM LATEST_LINK_STATES
                GROUP BY 1
            ),
            SUSTAINED_GREEN_60M AS (
                SELECT
                    UPPER(TRIM(R.SITE_CODE)) AS SITE_CODE,
                    COUNT(DISTINCT CASE
                        WHEN T.WAN_CONNECTIVITY_STATUS = 'GREEN' AND T.WAN_LINK_QUALITY_STATUS = 'GREEN'
                            THEN T.TICK_END_UTC
                    END) AS DISTINCT_GREEN_TICKS_60M,
                    COUNT(DISTINCT CASE
                        WHEN COALESCE(T.WAN_CONNECTIVITY_STATUS, 'NO_DATA') <> 'GREEN'
                          OR COALESCE(T.WAN_LINK_QUALITY_STATUS, 'NO_DATA') <> 'GREEN'
                            THEN T.TICK_END_UTC
                    END) AS DISTINCT_NOT_GREEN_TICKS_60M
                FROM NETOPS_DB.TELEMETRY_STG.NETOPS_SNAP_SITE_TICK_5M T
                JOIN NETOPS_DB.TELEMETRY_STG.NETOPS_SNAP_SITE_ROLLUP_CURRENT R
                  ON R.ENTITY_ID = T.ENTITY_ID
                 AND R.SNAP_GEN_ID = T.SNAP_GEN_ID
                CROSS JOIN SNAP_TICK_BOUND B
                JOIN CONNECTED_VCO_SITES CS
                  ON CS.SITE_CODE = UPPER(TRIM(R.SITE_CODE))
                WHERE T.SNAP_GEN_ID = (SELECT GENERATION_ID FROM LATEST_GEN)
                  AND B.MAX_SNAP_TICK >= DATEADD('minute', -15, SYSDATE())
                  AND T.TICK_END_UTC BETWEEN DATEADD('minute', -55, B.MAX_SNAP_TICK) AND B.MAX_SNAP_TICK
                GROUP BY 1
                HAVING DISTINCT_GREEN_TICKS_60M >= 12
                   AND DISTINCT_NOT_GREEN_TICKS_60M = 0
            )
            SELECT
                'ado_' || TO_VARCHAR(A.WORK_ITEM_ID) AS RECON_KEY,
                A.WORK_ITEM_ID AS ADO_WORK_ITEM_ID,
                COALESCE(A.INCIDENT_NUMBER, DV.SNOW_NUMBER) AS SNOW_NUMBER,
                COALESCE(A.PARSED_SITE_CODE, DV.SITE_CODE) AS SITE_CODE,
                COALESCE(NULLIF(TRIM(A.PARSED_CIRCUIT_ID), ''), NULLIF(TRIM(DV.CIRCUIT_ID), '')) AS CIRCUIT_ID,
                COALESCE(NULLIF(TRIM(A.VENDOR), ''), NULLIF(TRIM(DV.VENDOR_NAME), '')) AS VENDOR_NAME,
                COALESCE(NULLIF(TRIM(A.VENDOR_TICKET), ''), NULLIF(TRIM(DV.VENDOR_TICKET), '')) AS VENDOR_TICKET,
                CASE
                    WHEN COALESCE(SLH.ACTIVE_LINK_COUNT, 0) > 0
                     AND COALESCE(SLH.UP_LINK_COUNT, 0) >= 1
                     AND COALESCE(SLH.DOWN_LINK_COUNT, 0) = 0
                     AND (
                         COALESCE(NULLIF(TRIM(A.PARSED_CIRCUIT_ID), ''), NULLIF(TRIM(DV.CIRCUIT_ID), ''), '') = ''
                         OR (
                             LENGTH(REGEXP_REPLACE(UPPER(TRIM(COALESCE(NULLIF(TRIM(A.PARSED_CIRCUIT_ID), ''), NULLIF(TRIM(DV.CIRCUIT_ID), ''), ''))), '[^A-Z0-9]', '')) >= 6
                             AND EXISTS (
                                 SELECT 1
                                 FROM LATEST_LINK_STATES LLS
                                 WHERE LLS.SITE_CODE = G.SITE_CODE
                                   AND NOT LLS.IS_DISMISSED
                                   AND LLS.LINK_UP_FLAG >= 1.0
                                   AND LLS.LINK_STATE_L NOT IN ('dead', 'disconnected', 'initial', 'unusable', 'down', 'offline', 'standby')
                                   AND (
                                       LLS.CIRCUIT_NORM = REGEXP_REPLACE(UPPER(TRIM(COALESCE(NULLIF(TRIM(A.PARSED_CIRCUIT_ID), ''), NULLIF(TRIM(DV.CIRCUIT_ID), ''), ''))), '[^A-Z0-9]', '')
                                       OR LLS.LINK_CKT_NORM = REGEXP_REPLACE(UPPER(TRIM(COALESCE(NULLIF(TRIM(A.PARSED_CIRCUIT_ID), ''), NULLIF(TRIM(DV.CIRCUIT_ID), ''), ''))), '[^A-Z0-9]', '')
                                   )
                             )
                         )
                     )
                        THEN 'VERIFIED_RECOVERED_60M'
                    ELSE 'SITE_GREEN_CHECK_CIRCUIT'
                END AS AUTO_RECOVERY_STATE,
                CASE
                    WHEN COALESCE(SLH.ACTIVE_LINK_COUNT, 0) > 0
                     AND COALESCE(SLH.UP_LINK_COUNT, 0) >= 1
                     AND COALESCE(SLH.DOWN_LINK_COUNT, 0) = 0
                     AND (
                         COALESCE(NULLIF(TRIM(A.PARSED_CIRCUIT_ID), ''), NULLIF(TRIM(DV.CIRCUIT_ID), ''), '') = ''
                         OR (
                             LENGTH(REGEXP_REPLACE(UPPER(TRIM(COALESCE(NULLIF(TRIM(A.PARSED_CIRCUIT_ID), ''), NULLIF(TRIM(DV.CIRCUIT_ID), ''), ''))), '[^A-Z0-9]', '')) >= 6
                             AND EXISTS (
                                 SELECT 1
                                 FROM LATEST_LINK_STATES LLS
                                 WHERE LLS.SITE_CODE = G.SITE_CODE
                                   AND NOT LLS.IS_DISMISSED
                                   AND LLS.LINK_UP_FLAG >= 1.0
                                   AND LLS.LINK_STATE_L NOT IN ('dead', 'disconnected', 'initial', 'unusable', 'down', 'offline', 'standby')
                                   AND (
                                       LLS.CIRCUIT_NORM = REGEXP_REPLACE(UPPER(TRIM(COALESCE(NULLIF(TRIM(A.PARSED_CIRCUIT_ID), ''), NULLIF(TRIM(DV.CIRCUIT_ID), ''), ''))), '[^A-Z0-9]', '')
                                       OR LLS.LINK_CKT_NORM = REGEXP_REPLACE(UPPER(TRIM(COALESCE(NULLIF(TRIM(A.PARSED_CIRCUIT_ID), ''), NULLIF(TRIM(DV.CIRCUIT_ID), ''), ''))), '[^A-Z0-9]', '')
                                   )
                             )
                         )
                     )
                        THEN 'ServiceNow ' || COALESCE(SC.SNOW_STATE, DV.SNOW_STATUS, 'Closed') || ' + ' || TO_VARCHAR(G.DISTINCT_GREEN_TICKS_60M) || ' contiguous GREEN 5m ticks + all site/ticket VCO links UP + 0 flaps in 60m'
                    ELSE 'ServiceNow ' || COALESCE(SC.SNOW_STATE, DV.SNOW_STATUS, 'Closed') || ' + site GREEN 60m (verify specific circuit link state before closing)'
                END AS EVIDENCE_SUMMARY,
                ? AS COMPUTED_AT_UTC
            FROM VCO_FRESH_GUARD FG
            CROSS JOIN NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED A
            LEFT JOIN NETOPS_DB.TELEMETRY_STG.NETOPS_CRM_CARRIER_TICKETS DV
              ON DV.ADO_WORK_ITEM_ID = A.WORK_ITEM_ID
            LEFT JOIN SNOW_STATUS_BY_INC SC
              ON SC.INC_NUMBER = UPPER(TRIM(COALESCE(NULLIF(TRIM(A.INCIDENT_NUMBER), ''), NULLIF(TRIM(DV.SNOW_NUMBER), ''), '')))
            JOIN SUSTAINED_GREEN_60M G
              ON G.SITE_CODE = UPPER(TRIM(COALESCE(NULLIF(TRIM(A.PARSED_SITE_CODE), ''), NULLIF(TRIM(DV.SITE_CODE), ''), '')))
            LEFT JOIN SITE_LINK_HEALTH SLH
              ON SLH.SITE_CODE = G.SITE_CODE
            LEFT JOIN RECENT_VCO_TRANSITIONS V
              ON V.SITE_CODE = G.SITE_CODE
            WHERE A.IS_OPEN = TRUE
              AND A.STATE IN ('New', 'Active')
              AND A.CATEGORY = 'OUTAGE_TICKET'
              AND COALESCE(SC.HAS_OPEN_STATE, 0) = 0
              AND (
                  COALESCE(SC.HAS_CLOSED_STATE, 0) = 1
                  OR LOWER(COALESCE(DV.SNOW_STATUS, '')) IN ('resolved', 'closed')
              )
              AND COALESCE(V.DOWN_CNT_60M, 0) = 0
              AND COALESCE(V.UP_CNT_60M, 0) = 0
            QUALIFY ROW_NUMBER() OVER (PARTITION BY A.WORK_ITEM_ID ORDER BY DV.MODIFIED_UTC DESC NULLS LAST) = 1
        ) S
        ON T.RECON_KEY = S.RECON_KEY
        WHEN MATCHED THEN UPDATE SET
            T.SNOW_NUMBER = S.SNOW_NUMBER,
            T.SITE_CODE = S.SITE_CODE,
            T.CIRCUIT_ID = S.CIRCUIT_ID,
            T.VENDOR_NAME = S.VENDOR_NAME,
            T.VENDOR_TICKET = S.VENDOR_TICKET,
            T.AUTO_RECOVERY_STATE = S.AUTO_RECOVERY_STATE,
            T.EVIDENCE_SUMMARY = S.EVIDENCE_SUMMARY,
            T.COMPUTED_AT_UTC = S.COMPUTED_AT_UTC
        WHEN NOT MATCHED THEN INSERT (
            RECON_KEY, ADO_WORK_ITEM_ID, SNOW_NUMBER, SITE_CODE, CIRCUIT_ID,
            VENDOR_NAME, VENDOR_TICKET, AUTO_RECOVERY_STATE, EVIDENCE_SUMMARY, COMPUTED_AT_UTC
        ) VALUES (
            S.RECON_KEY, S.ADO_WORK_ITEM_ID, S.SNOW_NUMBER, S.SITE_CODE, S.CIRCUIT_ID,
            S.VENDOR_NAME, S.VENDOR_TICKET, S.AUTO_RECOVERY_STATE, S.EVIDENCE_SUMMARY, S.COMPUTED_AT_UTC
        )
    """, params=[now_utc]).collect()
    recon_rows = int(sum((r[0] or 0) + (r[1] or 0) for r in recon_res)) if recon_res else 0

    session.sql(
        "DELETE FROM NETOPS_DB.TELEMETRY_STG.MC_CTS_AUTO_RECONCILIATION WHERE COMPUTED_AT_UTC <> ?",
        params=[now_utc],
    ).collect()

    total_recon = session.sql(
        "SELECT COUNT(*) FROM NETOPS_DB.TELEMETRY_STG.MC_CTS_AUTO_RECONCILIATION"
    ).collect()[0][0]
    total_updates = session.sql(
        "SELECT COUNT(*) FROM NETOPS_DB.TELEMETRY_STG.MC_VENDOR_TICKET_UPDATES"
    ).collect()[0][0]

    return {
        "auto_lifecycle_dismissals_merged": auto_lifecycle_rows,
        "auto_lifecycle_dismissals_deactivated": auto_lifecycle_deactivated,
        "deterministic_email_matches_inserted": det_email_matches,
        "cortex_email_matches_inserted": cortex_matches,
        "cortex_model_used": cortex_model_used,
        "reconciled_recovered_60m_merged": recon_rows,
        "active_recovered_60m_total": int(total_recon),
        "vendor_ticket_updates_total": int(total_updates),
        "computed_at_utc": now_utc,
    }
$$;

GRANT USAGE ON PROCEDURE NETOPS_DB.TELEMETRY_STG.SP_MC_AUTOMATE_CTS_OPS() TO ROLE NETOPS_ENG_ROLE;

CREATE OR REPLACE TASK NETOPS_DB.TELEMETRY_STG.TASK_MC_AUTOMATE_CTS_15M
    WAREHOUSE = NETOPS_WH_S
    SCHEDULE = 'USING CRON 6,21,36,51 * * * * UTC'
    ALLOW_OVERLAPPING_EXECUTION = FALSE
AS
    CALL NETOPS_DB.TELEMETRY_STG.SP_MC_AUTOMATE_CTS_OPS();

ALTER TASK NETOPS_DB.TELEMETRY_STG.TASK_MC_AUTOMATE_CTS_15M RESUME;
