# Note: `ct_*` column names below are generic CRM/Dataverse placeholders — map them
# to your own CRM, Dataverse, Salesforce, or Postgres ticket schema.
import argparse
import base64
import datetime
import gzip
import hashlib
import html
import importlib
import json
import os
import re
import sys
import urllib.parse
import urllib.request
from pathlib import Path

VCO_BASE_URL = os.environ.get("VCO_BASE_URL", "https://vco.example.velocloud.net/portal/rest")
VCO_ENTERPRISE_ID = int(os.environ.get("VCO_ENTERPRISE_ID", "0"))
VCO_ENTERPRISE_IDS = (VCO_ENTERPRISE_ID,)
PAT_ENV_VAR = "SNOWFLAKE_PAT_FILE"
CTS_SECRETS_ENV_VAR = "CTS_SECRETS_FILE"

SF_ACCOUNT = os.environ.get("SNOWFLAKE_ACCOUNT", "<YOUR_SNOWFLAKE_ACCOUNT>")
SF_USER_ENV_VAR = "SNOWFLAKE_USER"
SF_WAREHOUSE = os.environ.get("SNOWFLAKE_WAREHOUSE", "NETOPS_WH_S")
SF_ROLE = os.environ.get("SNOWFLAKE_ROLE", "NETOPS_ENG_ROLE")

DOWN_EVENTS = ("LINK_DEAD", "EDGE_PHYSICAL_LINK_DOWN", "EDGE_INTERFACE_DOWN")
UP_EVENTS = ("LINK_ALIVE", "EDGE_PHYSICAL_LINK_UP", "EDGE_INTERFACE_UP")
FLAP_EVENTS = (
    "LINK_DEAD",
    "LINK_ALIVE",
    "EDGE_PHYSICAL_LINK_DOWN",
    "EDGE_PHYSICAL_LINK_UP",
    "EDGE_INTERFACE_DOWN",
    "EDGE_INTERFACE_UP",
)

IFACE_RE = re.compile(r"\b((?:SFP|GE|LAN|WAN)\d+)\b", re.IGNORECASE)
SITE_CODE_PREFIX_RE = re.compile(r"^([A-Za-z0-9]{7})")
SITE_CODE_TOKEN_RE = re.compile(r"\b([A-Z]{2}[A-Z0-9]{5})\b")
EMAIL_ADDR_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
PHONE_SCRUB_RE = re.compile(
    r"(?:\+?1[-.\s]?)?(?:\(\d{3}\)[-.\s]?|\d{3}[-.\s])\d{3}[-.\s]\d{4}|\+1\d{10}\b"
)
SSN_SCRUB_RE = re.compile(r"\b\d{3}-\d{2}-\d{4}\b")
MRN_SCRUB_RE = re.compile(
    r"\b(?:MRN|MEDICAL\s+RECORD\s*(?:NUMBER|NO|#)?|PATIENT[ _-]?ID)\s*[:#=-]?\s*[A-Za-z0-9-]{4,}\b",
    re.IGNORECASE,
)
DOB_SCRUB_RE = re.compile(
    r"\b(?:DOB|DATE\s+OF\s+BIRTH|BIRTH\s*DATE)\s*[:#=-]?\s*(?:\d{1,2}[/-]\d{1,2}[/-]\d{2,4}|\d{4}-\d{2}-\d{2})\b",
    re.IGNORECASE,
)
HTML_TAG_RE = re.compile(r"<[^>]+>")
INC_NUMBER_RE = re.compile(r"\bINC\d{6,10}\b", re.IGNORECASE)
# Illustrative generic carrier ticket-number formats — customize to your carriers' ticket formats.
CARRIER_TICKET_PATTERNS = (
    re.compile(r"\b(?:TT|TKT|CASE|SR)-?\d{6,14}\b", re.IGNORECASE),
    re.compile(r"\b[A-Z]{2,4}-\d{6,12}\b", re.IGNORECASE),
    re.compile(
        r"(?:vendor|carrier|provider|isp|trouble|case|ticket)\s*(?:ticket|case|ref|number|id)?\s*[#:=\-\s]{1,4}([A-Z]{0,4}\d{6,14})\b",
        re.IGNORECASE,
    ),
)
CIRCUIT_ID_EMAIL_RE = re.compile(
    r"\b(?:\d{2}\.[A-Z0-9]{4}\.\d{5,8}\.\.[A-Z0-9]{2,6}|[A-Z0-9]{2,8}/[A-Z0-9]{2,10}/[A-Z0-9-]{3,16})\b",
    re.IGNORECASE,
)
# Illustrative carrier domain mapping — customize to your contracted ISPs.
DOMAIN_VENDOR_MAP = {
    "carrier-a.example": "CarrierA",
    "carrier-b.example": "CarrierB",
    "lumen.com": "Lumen",
    "centurylink.com": "Lumen",
    "level3.com": "Lumen",
    "ftr.com": "Frontier",
    "frontier.com": "Frontier",
    "att.com": "AT&T",
    "charter.com": "Charter/Spectrum",
    "spectrum.com": "Charter/Spectrum",
    "comcast.com": "Comcast",
    "verizon.com": "Verizon",
    "cox.com": "Cox",
    "windstream.com": "Windstream",
}

ADO_STATE_MAP = {
    # Example configurable Dataverse option-set codes (override to match your environment)
    100000021: "New",
    100000022: "Active",
    100000023: "Resolved",
    100000024: "Closed",
}
PRIORITY_MAP = {
    100000031: "1 - Critical",
    100000032: "2 - High",
    100000033: "3 - Medium",
    100000034: "4 - Low",
}
TICKET_TYPE_MAP = {
    100000000: "New Circuit",
    100000001: "Repair",
    100000002: "Disconnect",
    100000003: "Portal Creation",
    100000004: "Escalation",
    100000005: "Other",
}
SNOW_STATUS_MAP = {
    100000000: "New",
    100000001: "In Progress",
    100000002: "On Hold",
    100000003: "Resolved",
    100000004: "Closed",
}
ESCALATION_MAP = {
    100000000: "Normal",
    100000001: "At Risk",
    100000002: "Breached",
}
# Illustrative vendor alias mapping — customize to your contracted ISPs.
VENDOR_ALIASES = {
    "at&t/dsr": "AT&T/DSR",
    "att": "AT&T",
    "at&t": "AT&T",
    "colo-a/carrier-a cross connect": "CarrierA",
    "colo-b/carrier-a cross connect": "CarrierA",
}

DROP_VCO_MESSAGE_COL_SQL = """
ALTER TABLE NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS
    DROP COLUMN IF EXISTS MESSAGE
"""

BACKFILL_LEGACY_VCO_EVENT_ID_SQL = """
UPDATE NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS
SET ENTERPRISE_ID = COALESCE(ENTERPRISE_ID, 0),
    EVENT_ID = SUBSTR(
        SHA2(
            CONCAT_WS(
                '|',
                COALESCE(TO_VARCHAR(ENTERPRISE_ID), '0'),
                UPPER(TRIM(COALESCE(EDGE_NAME, TO_VARCHAR(EDGE_ID), ''))),
                COALESCE(EVENT_TS_UTC, ''),
                COALESCE(EVENT_TYPE, ''),
                COALESCE(
                    NULLIF(NULLIF(UPPER(TRIM(INTERFACE)), ''), 'UNKNOWN'),
                    IFF(
                        NULLIF(TRIM(LOGICAL_ID), '') IS NOT NULL
                        AND UPPER(TRIM(LOGICAL_ID)) <> 'UNKNOWN'
                        AND NOT ENDSWITH(UPPER(TRIM(LOGICAL_ID)), ':UNKNOWN')
                        AND NOT STARTSWITH(TRIM(LOGICAL_ID), COALESCE(TO_VARCHAR(ENTERPRISE_ID), '0') || ':'),
                        'LID:' || TRIM(LOGICAL_ID),
                        NULL
                    ),
                    'UNKNOWN'
                )
            ),
            256
        ),
        1,
        32
    )
WHERE EVENT_ID IS NULL
   OR EVENT_ID <> SUBSTR(
        SHA2(
            CONCAT_WS(
                '|',
                COALESCE(TO_VARCHAR(ENTERPRISE_ID), '0'),
                UPPER(TRIM(COALESCE(EDGE_NAME, TO_VARCHAR(EDGE_ID), ''))),
                COALESCE(EVENT_TS_UTC, ''),
                COALESCE(EVENT_TYPE, ''),
                COALESCE(
                    NULLIF(NULLIF(UPPER(TRIM(INTERFACE)), ''), 'UNKNOWN'),
                    IFF(
                        NULLIF(TRIM(LOGICAL_ID), '') IS NOT NULL
                        AND UPPER(TRIM(LOGICAL_ID)) <> 'UNKNOWN'
                        AND NOT ENDSWITH(UPPER(TRIM(LOGICAL_ID)), ':UNKNOWN')
                        AND NOT STARTSWITH(TRIM(LOGICAL_ID), COALESCE(TO_VARCHAR(ENTERPRISE_ID), '0') || ':'),
                        'LID:' || TRIM(LOGICAL_ID),
                        NULL
                    ),
                    'UNKNOWN'
                )
            ),
            256
        ),
        1,
        32
    )
"""

HAS_DUPLICATE_OR_NULL_VCO_EVENTS_SQL = """
SELECT
    (COUNT(*) - COUNT(DISTINCT EVENT_ID))
    + COALESCE(
        COUNT_IF(
            EVENT_ID IS NULL
            OR EVENT_ID <> SUBSTR(
                SHA2(
                    CONCAT_WS(
                        '|',
                        COALESCE(TO_VARCHAR(ENTERPRISE_ID), '0'),
                        UPPER(TRIM(COALESCE(EDGE_NAME, TO_VARCHAR(EDGE_ID), ''))),
                        COALESCE(EVENT_TS_UTC, ''),
                        COALESCE(EVENT_TYPE, ''),
                        COALESCE(
                    NULLIF(NULLIF(UPPER(TRIM(INTERFACE)), ''), 'UNKNOWN'),
                    IFF(
                        NULLIF(TRIM(LOGICAL_ID), '') IS NOT NULL
                        AND UPPER(TRIM(LOGICAL_ID)) <> 'UNKNOWN'
                        AND NOT ENDSWITH(UPPER(TRIM(LOGICAL_ID)), ':UNKNOWN')
                        AND NOT STARTSWITH(TRIM(LOGICAL_ID), COALESCE(TO_VARCHAR(ENTERPRISE_ID), '0') || ':'),
                        'LID:' || TRIM(LOGICAL_ID),
                        NULL
                    ),
                    'UNKNOWN'
                )
                    ),
                    256
                ),
                1,
                32
            )
        ),
        0
    )
FROM NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS
"""

ENSURE_VCO_EVENTS_DEDUP_TEMP_SQL = """
CREATE OR REPLACE TEMP TABLE NETOPS_DB.TELEMETRY_STG.TMP_VCO_EVENTS_DEDUP
LIKE NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS
"""

DEDUPE_VCO_EVENTS_SQL = """
INSERT OVERWRITE INTO NETOPS_DB.TELEMETRY_STG.TMP_VCO_EVENTS_DEDUP
SELECT *
FROM NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY EVENT_ID
    ORDER BY LOADED_AT_UTC DESC NULLS LAST, LINK_DISPLAY_NAME NULLS LAST, LOGICAL_ID NULLS LAST
) = 1
"""

REPLACE_VCO_EVENTS_FROM_DEDUP_SQL = """
INSERT OVERWRITE INTO NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS
SELECT * FROM NETOPS_DB.TELEMETRY_STG.TMP_VCO_EVENTS_DEDUP
"""

DELETE_SUPERSEDED_UNKNOWN_VCO_EVENTS_SQL = """
DELETE FROM NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS
USING (
    SELECT
        F.VALUE:event_id::VARCHAR AS EVENT_ID,
        COALESCE(F.VALUE:enterprise_id::NUMBER(18,0), 0) AS ENTERPRISE_ID,
        F.VALUE:event_ts_utc::VARCHAR AS EVENT_TS_UTC,
        F.VALUE:edge_name::VARCHAR AS EDGE_NAME,
        F.VALUE:interface::VARCHAR AS INTERFACE,
        F.VALUE:logical_id::VARCHAR AS LOGICAL_ID,
        F.VALUE:event_type::VARCHAR AS EVENT_TYPE
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%s))) F
    WHERE UPPER(TRIM(COALESCE(F.VALUE:interface::VARCHAR, 'UNKNOWN'))) <> 'UNKNOWN'
      AND TRIM(COALESCE(F.VALUE:logical_id::VARCHAR, '')) <> ''
      AND UPPER(TRIM(COALESCE(F.VALUE:logical_id::VARCHAR, ''))) <> 'UNKNOWN'
      AND NOT ENDSWITH(UPPER(TRIM(COALESCE(F.VALUE:logical_id::VARCHAR, ''))), ':UNKNOWN')
      AND NOT STARTSWITH(
          TRIM(COALESCE(F.VALUE:logical_id::VARCHAR, '')),
          COALESCE(TO_VARCHAR(F.VALUE:enterprise_id::NUMBER(18,0)), '0') || ':'
      )
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY
            COALESCE(F.VALUE:enterprise_id::NUMBER(18,0), 0),
            UPPER(TRIM(COALESCE(F.VALUE:edge_name::VARCHAR, ''))),
            COALESCE(F.VALUE:event_ts_utc::VARCHAR, ''),
            COALESCE(F.VALUE:event_type::VARCHAR, ''),
            COALESCE(F.VALUE:logical_id::VARCHAR, '')
        ORDER BY F.VALUE:link_display_name::VARCHAR NULLS LAST, F.VALUE:event_id::VARCHAR
    ) = 1
) S
WHERE UPPER(TRIM(COALESCE(VCO_LINK_TRANSITION_EVENTS.INTERFACE, 'UNKNOWN'))) = 'UNKNOWN'
  AND COALESCE(VCO_LINK_TRANSITION_EVENTS.ENTERPRISE_ID, 0) = S.ENTERPRISE_ID
  AND UPPER(TRIM(COALESCE(VCO_LINK_TRANSITION_EVENTS.EDGE_NAME, ''))) = UPPER(TRIM(COALESCE(S.EDGE_NAME, '')))
  AND COALESCE(VCO_LINK_TRANSITION_EVENTS.EVENT_TS_UTC, '') = COALESCE(S.EVENT_TS_UTC, '')
  AND COALESCE(VCO_LINK_TRANSITION_EVENTS.EVENT_TYPE, '') = COALESCE(S.EVENT_TYPE, '')
  AND COALESCE(VCO_LINK_TRANSITION_EVENTS.LOGICAL_ID, '') = COALESCE(S.LOGICAL_ID, '')
  AND EXISTS (
      SELECT 1
      FROM NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS E
      WHERE E.EVENT_ID = S.EVENT_ID
  )
"""

UPGRADE_UNKNOWN_VCO_EVENTS_SQL = """
UPDATE NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS
SET INTERFACE = S.INTERFACE,
    EVENT_ID = S.EVENT_ID,
    EDGE_ID = COALESCE(S.EDGE_ID, VCO_LINK_TRANSITION_EVENTS.EDGE_ID),
    SITE_CODE = COALESCE(S.SITE_CODE, VCO_LINK_TRANSITION_EVENTS.SITE_CODE),
    LINK_DISPLAY_NAME = COALESCE(S.LINK_DISPLAY_NAME, VCO_LINK_TRANSITION_EVENTS.LINK_DISPLAY_NAME),
    LOADED_AT_UTC = S.LOADED_AT_UTC
FROM (
    SELECT
        F.VALUE:event_id::VARCHAR AS EVENT_ID,
        COALESCE(F.VALUE:enterprise_id::NUMBER(18,0), 0) AS ENTERPRISE_ID,
        F.VALUE:event_ts_utc::VARCHAR AS EVENT_TS_UTC,
        F.VALUE:edge_id::NUMBER AS EDGE_ID,
        F.VALUE:edge_name::VARCHAR AS EDGE_NAME,
        F.VALUE:site_code::VARCHAR AS SITE_CODE,
        F.VALUE:interface::VARCHAR AS INTERFACE,
        F.VALUE:logical_id::VARCHAR AS LOGICAL_ID,
        F.VALUE:link_display_name::VARCHAR AS LINK_DISPLAY_NAME,
        F.VALUE:event_type::VARCHAR AS EVENT_TYPE,
        F.VALUE:loaded_at_utc::VARCHAR AS LOADED_AT_UTC
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%s))) F
    WHERE UPPER(TRIM(COALESCE(F.VALUE:interface::VARCHAR, 'UNKNOWN'))) <> 'UNKNOWN'
      AND TRIM(COALESCE(F.VALUE:logical_id::VARCHAR, '')) <> ''
      AND UPPER(TRIM(COALESCE(F.VALUE:logical_id::VARCHAR, ''))) <> 'UNKNOWN'
      AND NOT ENDSWITH(UPPER(TRIM(COALESCE(F.VALUE:logical_id::VARCHAR, ''))), ':UNKNOWN')
      AND NOT STARTSWITH(
          TRIM(COALESCE(F.VALUE:logical_id::VARCHAR, '')),
          COALESCE(TO_VARCHAR(F.VALUE:enterprise_id::NUMBER(18,0)), '0') || ':'
      )
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY
            COALESCE(F.VALUE:enterprise_id::NUMBER(18,0), 0),
            UPPER(TRIM(COALESCE(F.VALUE:edge_name::VARCHAR, ''))),
            COALESCE(F.VALUE:event_ts_utc::VARCHAR, ''),
            COALESCE(F.VALUE:event_type::VARCHAR, ''),
            COALESCE(F.VALUE:logical_id::VARCHAR, '')
        ORDER BY F.VALUE:link_display_name::VARCHAR NULLS LAST, F.VALUE:event_id::VARCHAR
    ) = 1
) S
WHERE UPPER(TRIM(COALESCE(VCO_LINK_TRANSITION_EVENTS.INTERFACE, 'UNKNOWN'))) = 'UNKNOWN'
  AND COALESCE(VCO_LINK_TRANSITION_EVENTS.ENTERPRISE_ID, 0) = S.ENTERPRISE_ID
  AND UPPER(TRIM(COALESCE(VCO_LINK_TRANSITION_EVENTS.EDGE_NAME, ''))) = UPPER(TRIM(COALESCE(S.EDGE_NAME, '')))
  AND COALESCE(VCO_LINK_TRANSITION_EVENTS.EVENT_TS_UTC, '') = COALESCE(S.EVENT_TS_UTC, '')
  AND COALESCE(VCO_LINK_TRANSITION_EVENTS.EVENT_TYPE, '') = COALESCE(S.EVENT_TYPE, '')
  AND COALESCE(VCO_LINK_TRANSITION_EVENTS.LOGICAL_ID, '') = COALESCE(S.LOGICAL_ID, '')
"""

MERGE_VCO_EVENTS_SQL = """
MERGE INTO NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS T
USING (
    WITH raw_batch AS (
        SELECT
            F.VALUE:event_id::VARCHAR AS RAW_EVENT_ID,
            COALESCE(F.VALUE:enterprise_id::NUMBER(18,0), 0) AS ENTERPRISE_ID,
            F.VALUE:event_ts_utc::VARCHAR AS EVENT_TS_UTC,
            F.VALUE:edge_id::NUMBER AS EDGE_ID,
            F.VALUE:edge_name::VARCHAR AS EDGE_NAME,
            F.VALUE:site_code::VARCHAR AS SITE_CODE,
            F.VALUE:interface::VARCHAR AS RAW_INTERFACE,
            F.VALUE:logical_id::VARCHAR AS LOGICAL_ID,
            F.VALUE:link_display_name::VARCHAR AS LINK_DISPLAY_NAME,
            F.VALUE:event_type::VARCHAR AS EVENT_TYPE,
            F.VALUE:direction::VARCHAR AS DIRECTION,
            F.VALUE:loaded_at_utc::VARCHAR AS LOADED_AT_UTC
        FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%s))) F
    ),
    existing_resolved AS (
        SELECT
            COALESCE(ENTERPRISE_ID, 0) AS ENTERPRISE_ID,
            UPPER(TRIM(COALESCE(EDGE_NAME, ''))) AS EDGE_NAME_NORM,
            COALESCE(EVENT_TS_UTC, '') AS EVENT_TS_NORM,
            COALESCE(EVENT_TYPE, '') AS EVENT_TYPE_NORM,
            COALESCE(LOGICAL_ID, '') AS LOGICAL_ID_NORM,
            EVENT_ID AS RESOLVED_EVENT_ID,
            INTERFACE AS RESOLVED_INTERFACE,
            LINK_DISPLAY_NAME AS RESOLVED_DISPLAY_NAME
        FROM NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS
        WHERE UPPER(TRIM(COALESCE(INTERFACE, 'UNKNOWN'))) <> 'UNKNOWN'
          AND TRIM(COALESCE(LOGICAL_ID, '')) <> ''
          AND UPPER(TRIM(COALESCE(LOGICAL_ID, ''))) <> 'UNKNOWN'
          AND NOT ENDSWITH(UPPER(TRIM(COALESCE(LOGICAL_ID, ''))), ':UNKNOWN')
          AND NOT STARTSWITH(TRIM(COALESCE(LOGICAL_ID, '')), COALESCE(TO_VARCHAR(ENTERPRISE_ID), '0') || ':')
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY
                COALESCE(ENTERPRISE_ID, 0),
                UPPER(TRIM(COALESCE(EDGE_NAME, ''))),
                COALESCE(EVENT_TS_UTC, ''),
                COALESCE(EVENT_TYPE, ''),
                COALESCE(LOGICAL_ID, '')
            ORDER BY LOADED_AT_UTC DESC NULLS LAST, EVENT_ID
        ) = 1
    ),
    reconciled AS (
        SELECT
            IFF(
                UPPER(TRIM(COALESCE(B.RAW_INTERFACE, 'UNKNOWN'))) = 'UNKNOWN'
                AND E.RESOLVED_EVENT_ID IS NOT NULL,
                E.RESOLVED_EVENT_ID,
                B.RAW_EVENT_ID
            ) AS EVENT_ID,
            B.ENTERPRISE_ID,
            B.EVENT_TS_UTC,
            B.EDGE_ID,
            B.EDGE_NAME,
            B.SITE_CODE,
            IFF(
                UPPER(TRIM(COALESCE(B.RAW_INTERFACE, 'UNKNOWN'))) = 'UNKNOWN'
                AND E.RESOLVED_INTERFACE IS NOT NULL,
                E.RESOLVED_INTERFACE,
                B.RAW_INTERFACE
            ) AS INTERFACE,
            B.LOGICAL_ID,
            COALESCE(B.LINK_DISPLAY_NAME, E.RESOLVED_DISPLAY_NAME) AS LINK_DISPLAY_NAME,
            B.EVENT_TYPE,
            B.DIRECTION,
            B.LOADED_AT_UTC
        FROM raw_batch B
        LEFT JOIN existing_resolved E
            ON UPPER(TRIM(COALESCE(B.RAW_INTERFACE, 'UNKNOWN'))) = 'UNKNOWN'
           AND TRIM(COALESCE(B.LOGICAL_ID, '')) <> ''
           AND UPPER(TRIM(COALESCE(B.LOGICAL_ID, ''))) <> 'UNKNOWN'
           AND NOT ENDSWITH(UPPER(TRIM(COALESCE(B.LOGICAL_ID, ''))), ':UNKNOWN')
           AND NOT STARTSWITH(TRIM(COALESCE(B.LOGICAL_ID, '')), TO_VARCHAR(B.ENTERPRISE_ID) || ':')
           AND E.ENTERPRISE_ID = B.ENTERPRISE_ID
           AND E.EDGE_NAME_NORM = UPPER(TRIM(COALESCE(B.EDGE_NAME, '')))
           AND E.EVENT_TS_NORM = COALESCE(B.EVENT_TS_UTC, '')
           AND E.EVENT_TYPE_NORM = COALESCE(B.EVENT_TYPE, '')
           AND E.LOGICAL_ID_NORM = COALESCE(B.LOGICAL_ID, '')
    )
    SELECT *
    FROM reconciled
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY EVENT_ID
        ORDER BY LINK_DISPLAY_NAME NULLS LAST, LOGICAL_ID NULLS LAST
    ) = 1
) S
ON T.EVENT_ID = S.EVENT_ID
WHEN MATCHED THEN UPDATE SET
    T.EVENT_ID = S.EVENT_ID,
    T.ENTERPRISE_ID = S.ENTERPRISE_ID,
    T.EDGE_ID = COALESCE(S.EDGE_ID, T.EDGE_ID),
    T.SITE_CODE = COALESCE(S.SITE_CODE, T.SITE_CODE),
    T.LOGICAL_ID = COALESCE(S.LOGICAL_ID, T.LOGICAL_ID),
    T.LINK_DISPLAY_NAME = COALESCE(S.LINK_DISPLAY_NAME, T.LINK_DISPLAY_NAME),
    T.DIRECTION = S.DIRECTION,
    T.LOADED_AT_UTC = S.LOADED_AT_UTC
WHEN NOT MATCHED THEN INSERT (
    EVENT_ID, ENTERPRISE_ID, EVENT_TS_UTC, EDGE_ID, EDGE_NAME, SITE_CODE, INTERFACE,
    LOGICAL_ID, LINK_DISPLAY_NAME, EVENT_TYPE, DIRECTION, LOADED_AT_UTC
) VALUES (
    S.EVENT_ID, S.ENTERPRISE_ID, S.EVENT_TS_UTC, S.EDGE_ID, S.EDGE_NAME, S.SITE_CODE, S.INTERFACE,
    S.LOGICAL_ID, S.LINK_DISPLAY_NAME, S.EVENT_TYPE, S.DIRECTION, S.LOADED_AT_UTC
)
"""

PRUNE_VCO_EVENTS_SQL = """
DELETE FROM NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS
WHERE TRY_TO_TIMESTAMP_NTZ(EVENT_TS_UTC) < DATEADD('day', -14, CURRENT_TIMESTAMP())
"""

MERGE_DATAVERSE_TICKETS_SQL = """
MERGE INTO NETOPS_DB.TELEMETRY_STG.NETOPS_CRM_CARRIER_TICKETS T
USING (
    SELECT
        F.VALUE:dataverse_id::VARCHAR AS DATAVERSE_ID,
        F.VALUE:ado_work_item_id::NUMBER AS ADO_WORK_ITEM_ID,
        F.VALUE:snow_number::VARCHAR AS SNOW_NUMBER,
        F.VALUE:vendor_name::VARCHAR AS VENDOR_NAME,
        F.VALUE:vendor_ticket::VARCHAR AS VENDOR_TICKET,
        F.VALUE:site_code::VARCHAR AS SITE_CODE,
        F.VALUE:circuit_id::VARCHAR AS CIRCUIT_ID,
        F.VALUE:sla_age_days::FLOAT AS SLA_AGE_DAYS,
        F.VALUE:escalation_label::VARCHAR AS ESCALATION_LABEL,
        F.VALUE:escalated::BOOLEAN AS ESCALATED,
        F.VALUE:snow_status::VARCHAR AS SNOW_STATUS,
        F.VALUE:ado_state::VARCHAR AS ADO_STATE,
        F.VALUE:ticket_type::VARCHAR AS TICKET_TYPE,
        F.VALUE:priority_label::VARCHAR AS PRIORITY_LABEL,
        F.VALUE:acknowledged::BOOLEAN AS ACKNOWLEDGED,
        F.VALUE:acknowledged_by::VARCHAR AS ACKNOWLEDGED_BY,
        F.VALUE:acknowledged_utc::VARCHAR AS ACKNOWLEDGED_UTC,
        F.VALUE:opened_utc::VARCHAR AS OPENED_UTC,
        F.VALUE:resolved_utc::VARCHAR AS RESOLVED_UTC,
        F.VALUE:modified_utc::VARCHAR AS MODIFIED_UTC,
        F.VALUE:version_number::NUMBER AS VERSION_NUMBER,
        F.VALUE:loaded_at_utc::VARCHAR AS LOADED_AT_UTC
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%s))) F
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY DATAVERSE_ID
        ORDER BY VERSION_NUMBER DESC NULLS LAST, MODIFIED_UTC DESC NULLS LAST
    ) = 1
) S
ON T.DATAVERSE_ID = S.DATAVERSE_ID
WHEN MATCHED THEN UPDATE SET
    T.ADO_WORK_ITEM_ID = S.ADO_WORK_ITEM_ID,
    T.SNOW_NUMBER = S.SNOW_NUMBER,
    T.VENDOR_NAME = S.VENDOR_NAME,
    T.VENDOR_TICKET = S.VENDOR_TICKET,
    T.SITE_CODE = S.SITE_CODE,
    T.CIRCUIT_ID = S.CIRCUIT_ID,
    T.SLA_AGE_DAYS = S.SLA_AGE_DAYS,
    T.ESCALATION_LABEL = S.ESCALATION_LABEL,
    T.ESCALATED = S.ESCALATED,
    T.SNOW_STATUS = S.SNOW_STATUS,
    T.ADO_STATE = S.ADO_STATE,
    T.TICKET_TYPE = S.TICKET_TYPE,
    T.PRIORITY_LABEL = S.PRIORITY_LABEL,
    T.ACKNOWLEDGED = S.ACKNOWLEDGED,
    T.ACKNOWLEDGED_BY = S.ACKNOWLEDGED_BY,
    T.ACKNOWLEDGED_UTC = S.ACKNOWLEDGED_UTC,
    T.OPENED_UTC = S.OPENED_UTC,
    T.RESOLVED_UTC = S.RESOLVED_UTC,
    T.MODIFIED_UTC = S.MODIFIED_UTC,
    T.VERSION_NUMBER = S.VERSION_NUMBER,
    T.LOADED_AT_UTC = S.LOADED_AT_UTC
WHEN NOT MATCHED THEN INSERT (
    DATAVERSE_ID, ADO_WORK_ITEM_ID, SNOW_NUMBER, VENDOR_NAME, VENDOR_TICKET,
    SITE_CODE, CIRCUIT_ID, SLA_AGE_DAYS, ESCALATION_LABEL, ESCALATED,
    SNOW_STATUS, ADO_STATE, TICKET_TYPE, PRIORITY_LABEL, ACKNOWLEDGED,
    ACKNOWLEDGED_BY, ACKNOWLEDGED_UTC, OPENED_UTC, RESOLVED_UTC, MODIFIED_UTC,
    VERSION_NUMBER, LOADED_AT_UTC
) VALUES (
    S.DATAVERSE_ID, S.ADO_WORK_ITEM_ID, S.SNOW_NUMBER, S.VENDOR_NAME, S.VENDOR_TICKET,
    S.SITE_CODE, S.CIRCUIT_ID, S.SLA_AGE_DAYS, S.ESCALATION_LABEL, S.ESCALATED,
    S.SNOW_STATUS, S.ADO_STATE, S.TICKET_TYPE, S.PRIORITY_LABEL, S.ACKNOWLEDGED,
    S.ACKNOWLEDGED_BY, S.ACKNOWLEDGED_UTC, S.OPENED_UTC, S.RESOLVED_UTC, S.MODIFIED_UTC,
    S.VERSION_NUMBER, S.LOADED_AT_UTC
)
"""

MERGE_DISMISSALS_SQL = """
MERGE INTO NETOPS_DB.TELEMETRY_STG.MC_OPERATOR_DISMISSALS T
USING (
    SELECT
        F.VALUE:state_id::VARCHAR AS STATE_ID,
        F.VALUE:item_key::VARCHAR AS ITEM_KEY,
        F.VALUE:site_code::VARCHAR AS SITE_CODE,
        F.VALUE:circuit_ref::VARCHAR AS CIRCUIT_REF,
        F.VALUE:reason::VARCHAR AS REASON,
        F.VALUE:note::VARCHAR AS NOTE,
        F.VALUE:dismissed_by::VARCHAR AS DISMISSED_BY,
        F.VALUE:dismissed_utc::VARCHAR AS DISMISSED_UTC,
        F.VALUE:is_active::BOOLEAN AS IS_ACTIVE,
        F.VALUE:loaded_at_utc::VARCHAR AS LOADED_AT_UTC
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%s))) F
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY STATE_ID
        ORDER BY DISMISSED_UTC DESC NULLS LAST
    ) = 1
) S
ON T.STATE_ID = S.STATE_ID
WHEN MATCHED THEN UPDATE SET
    T.ITEM_KEY = S.ITEM_KEY,
    T.SITE_CODE = S.SITE_CODE,
    T.CIRCUIT_REF = S.CIRCUIT_REF,
    T.REASON = S.REASON,
    T.NOTE = S.NOTE,
    T.DISMISSED_BY = S.DISMISSED_BY,
    T.DISMISSED_UTC = S.DISMISSED_UTC,
    T.IS_ACTIVE = S.IS_ACTIVE,
    T.LOADED_AT_UTC = S.LOADED_AT_UTC
WHEN NOT MATCHED THEN INSERT (
    STATE_ID, ITEM_KEY, SITE_CODE, CIRCUIT_REF, REASON,
    NOTE, DISMISSED_BY, DISMISSED_UTC, IS_ACTIVE, LOADED_AT_UTC
) VALUES (
    S.STATE_ID, S.ITEM_KEY, S.SITE_CODE, S.CIRCUIT_REF, S.REASON,
    S.NOTE, S.DISMISSED_BY, S.DISMISSED_UTC, S.IS_ACTIVE, S.LOADED_AT_UTC
)
"""

MERGE_CIRCUIT_INV_INVENTORY_SQL = """
MERGE INTO NETOPS_DB.TELEMETRY_STG.NETOPS_CIRCUIT_INVENTORY T
USING (
    SELECT
        F.VALUE:row_key::VARCHAR AS ROW_KEY,
        F.VALUE:site_code::VARCHAR AS SITE_CODE,
        F.VALUE:tier::VARCHAR AS TIER,
        F.VALUE:carrier::VARCHAR AS CARRIER,
        F.VALUE:carrier_circuit_id::VARCHAR AS CARRIER_CIRCUIT_ID,
        F.VALUE:vendor_circuit_id::VARCHAR AS VENDOR_CIRCUIT_ID,
        F.VALUE:lec_circuit_id::VARCHAR AS LEC_CIRCUIT_ID,
        F.VALUE:nid_circuit_id::VARCHAR AS NID_CIRCUIT_ID,
        F.VALUE:status::VARCHAR AS STATUS,
        F.VALUE:transport::VARCHAR AS TRANSPORT,
        F.VALUE:bandwidth_mbps::FLOAT AS BANDWIDTH_MBPS,
        F.VALUE:cer_ip::VARCHAR AS CER_IP,
        F.VALUE:business_partner::BOOLEAN AS BUSINESS_PARTNER,
        F.VALUE:snapshot_updated_utc::VARCHAR AS SNAPSHOT_UPDATED_UTC,
        F.VALUE:synced_utc::VARCHAR AS SYNCED_UTC
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%s))) F
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY ROW_KEY
        ORDER BY SNAPSHOT_UPDATED_UTC DESC NULLS LAST
    ) = 1
) S
ON T.ROW_KEY = S.ROW_KEY
WHEN MATCHED THEN UPDATE SET
    T.SITE_CODE = S.SITE_CODE,
    T.TIER = S.TIER,
    T.CARRIER = S.CARRIER,
    T.CARRIER_CIRCUIT_ID = S.CARRIER_CIRCUIT_ID,
    T.VENDOR_CIRCUIT_ID = S.VENDOR_CIRCUIT_ID,
    T.LEC_CIRCUIT_ID = S.LEC_CIRCUIT_ID,
    T.NID_CIRCUIT_ID = S.NID_CIRCUIT_ID,
    T.STATUS = S.STATUS,
    T.TRANSPORT = S.TRANSPORT,
    T.BANDWIDTH_MBPS = S.BANDWIDTH_MBPS,
    T.CER_IP = S.CER_IP,
    T.BUSINESS_PARTNER = S.BUSINESS_PARTNER,
    T.SNAPSHOT_UPDATED_UTC = S.SNAPSHOT_UPDATED_UTC,
    T.SYNCED_UTC = S.SYNCED_UTC
WHEN NOT MATCHED THEN INSERT (
    ROW_KEY, SITE_CODE, TIER, CARRIER, CARRIER_CIRCUIT_ID,
    VENDOR_CIRCUIT_ID, LEC_CIRCUIT_ID, NID_CIRCUIT_ID, STATUS,
    TRANSPORT, BANDWIDTH_MBPS, CER_IP, BUSINESS_PARTNER,
    SNAPSHOT_UPDATED_UTC, SYNCED_UTC
) VALUES (
    S.ROW_KEY, S.SITE_CODE, S.TIER, S.CARRIER, S.CARRIER_CIRCUIT_ID,
    S.VENDOR_CIRCUIT_ID, S.LEC_CIRCUIT_ID, S.NID_CIRCUIT_ID, S.STATUS,
    S.TRANSPORT, S.BANDWIDTH_MBPS, S.CER_IP, S.BUSINESS_PARTNER,
    S.SNAPSHOT_UPDATED_UTC, S.SYNCED_UTC
)
"""

MERGE_SW_COLLECTOR_OUTAGES_SQL = """
MERGE INTO NETOPS_DB.TELEMETRY_STG.NETOPS_NMS_COLLECTOR_OUTAGES T
USING (
    SELECT
        F.VALUE:outage_key::VARCHAR AS OUTAGE_KEY,
        F.VALUE:kind::VARCHAR AS KIND,
        F.VALUE:node::VARCHAR AS NODE,
        F.VALUE:site_code::VARCHAR AS SITE_CODE,
        F.VALUE:label::VARCHAR AS LABEL,
        F.VALUE:interface::VARCHAR AS INTERFACE,
        F.VALUE:vendor::VARCHAR AS VENDOR,
        F.VALUE:link_type::VARCHAR AS LINK_TYPE,
        F.VALUE:circuit_id::VARCHAR AS CIRCUIT_ID,
        F.VALUE:state::VARCHAR AS STATE,
        F.VALUE:alert_ids::VARIANT AS ALERT_IDS,
        F.VALUE:first_down_utc::VARCHAR AS FIRST_DOWN_UTC,
        F.VALUE:recovered_at_utc::VARCHAR AS RECOVERED_AT_UTC,
        F.VALUE:verify_state::VARCHAR AS VERIFY_STATE,
        F.VALUE:vco_state::VARCHAR AS VCO_STATE,
        F.VALUE:collector_host::VARCHAR AS COLLECTOR_HOST,
        F.VALUE:snapshot_updated_utc::VARCHAR AS SNAPSHOT_UPDATED_UTC,
        F.VALUE:synced_utc::VARCHAR AS SYNCED_UTC
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%s))) F
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY OUTAGE_KEY
        ORDER BY SNAPSHOT_UPDATED_UTC DESC NULLS LAST
    ) = 1
) S
ON T.OUTAGE_KEY = S.OUTAGE_KEY
WHEN MATCHED THEN UPDATE SET
    T.KIND = S.KIND,
    T.NODE = S.NODE,
    T.SITE_CODE = S.SITE_CODE,
    T.LABEL = S.LABEL,
    T.INTERFACE = S.INTERFACE,
    T.VENDOR = S.VENDOR,
    T.LINK_TYPE = S.LINK_TYPE,
    T.CIRCUIT_ID = S.CIRCUIT_ID,
    T.STATE = S.STATE,
    T.ALERT_IDS = S.ALERT_IDS,
    T.FIRST_DOWN_UTC = S.FIRST_DOWN_UTC,
    T.RECOVERED_AT_UTC = S.RECOVERED_AT_UTC,
    T.VERIFY_STATE = S.VERIFY_STATE,
    T.VCO_STATE = S.VCO_STATE,
    T.COLLECTOR_HOST = S.COLLECTOR_HOST,
    T.SNAPSHOT_UPDATED_UTC = S.SNAPSHOT_UPDATED_UTC,
    T.SYNCED_UTC = S.SYNCED_UTC
WHEN NOT MATCHED THEN INSERT (
    OUTAGE_KEY, KIND, NODE, SITE_CODE, LABEL, INTERFACE, VENDOR,
    LINK_TYPE, CIRCUIT_ID, STATE, ALERT_IDS, FIRST_DOWN_UTC,
    RECOVERED_AT_UTC, VERIFY_STATE, VCO_STATE, COLLECTOR_HOST,
    SNAPSHOT_UPDATED_UTC, SYNCED_UTC
) VALUES (
    S.OUTAGE_KEY, S.KIND, S.NODE, S.SITE_CODE, S.LABEL, S.INTERFACE, S.VENDOR,
    S.LINK_TYPE, S.CIRCUIT_ID, S.STATE, S.ALERT_IDS, S.FIRST_DOWN_UTC,
    S.RECOVERED_AT_UTC, S.VERIFY_STATE, S.VCO_STATE, S.COLLECTOR_HOST,
    S.SNAPSHOT_UPDATED_UTC, S.SYNCED_UTC
)
"""

ENSURE_VENDOR_EMAIL_QUEUE_SQL = """
CREATE TRANSIENT TABLE IF NOT EXISTS NETOPS_DB.TELEMETRY_STG.MC_VENDOR_EMAIL_QUEUE (
    ROW_ID VARCHAR PRIMARY KEY,
    MESSAGE_ID VARCHAR,
    RECEIVED_UTC VARCHAR,
    SENDER_DOMAIN VARCHAR,
    SUBJECT VARCHAR,
    BODY_SCRUBBED VARCHAR,
    PARSED_VENDOR VARCHAR,
    PARSED_VENDOR_TICKETS VARIANT,
    PARSED_CIRCUIT_IDS VARIANT,
    PARSED_INC_NUMBER VARCHAR,
    SUGGESTED_STATUS VARCHAR,
    LOADED_AT_UTC VARCHAR
) DATA_RETENTION_TIME_IN_DAYS = 0
"""

PRUNE_VENDOR_EMAIL_QUEUE_SQL = """
DELETE FROM NETOPS_DB.TELEMETRY_STG.MC_VENDOR_EMAIL_QUEUE
WHERE TRY_TO_TIMESTAMP_NTZ(RECEIVED_UTC) IS NULL
   OR TRY_TO_TIMESTAMP_NTZ(RECEIVED_UTC) < DATEADD('day', -14, CURRENT_TIMESTAMP())
   OR NOT REGEXP_LIKE(COALESCE(MESSAGE_ID, ''), '^[0-9a-f]{64}$')
"""

MERGE_VENDOR_EMAIL_QUEUE_SQL = """
MERGE INTO NETOPS_DB.TELEMETRY_STG.MC_VENDOR_EMAIL_QUEUE T
USING (
    SELECT
        F.VALUE:row_id::VARCHAR AS ROW_ID,
        F.VALUE:message_id::VARCHAR AS MESSAGE_ID,
        F.VALUE:received_utc::VARCHAR AS RECEIVED_UTC,
        F.VALUE:sender_domain::VARCHAR AS SENDER_DOMAIN,
        F.VALUE:subject::VARCHAR AS SUBJECT,
        F.VALUE:body_scrubbed::VARCHAR AS BODY_SCRUBBED,
        F.VALUE:parsed_vendor::VARCHAR AS PARSED_VENDOR,
        F.VALUE:parsed_vendor_tickets::VARIANT AS PARSED_VENDOR_TICKETS,
        F.VALUE:parsed_circuit_ids::VARIANT AS PARSED_CIRCUIT_IDS,
        F.VALUE:parsed_inc_number::VARCHAR AS PARSED_INC_NUMBER,
        F.VALUE:suggested_status::VARCHAR AS SUGGESTED_STATUS,
        F.VALUE:loaded_at_utc::VARCHAR AS LOADED_AT_UTC
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%s))) F
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY ROW_ID
        ORDER BY RECEIVED_UTC DESC NULLS LAST
    ) = 1
) S
ON T.ROW_ID = S.ROW_ID
WHEN MATCHED THEN UPDATE SET
    T.MESSAGE_ID = S.MESSAGE_ID,
    T.RECEIVED_UTC = S.RECEIVED_UTC,
    T.SENDER_DOMAIN = S.SENDER_DOMAIN,
    T.SUBJECT = S.SUBJECT,
    T.BODY_SCRUBBED = S.BODY_SCRUBBED,
    T.PARSED_VENDOR = S.PARSED_VENDOR,
    T.PARSED_VENDOR_TICKETS = S.PARSED_VENDOR_TICKETS,
    T.PARSED_CIRCUIT_IDS = S.PARSED_CIRCUIT_IDS,
    T.PARSED_INC_NUMBER = S.PARSED_INC_NUMBER,
    T.SUGGESTED_STATUS = S.SUGGESTED_STATUS,
    T.LOADED_AT_UTC = S.LOADED_AT_UTC
WHEN NOT MATCHED THEN INSERT (
    ROW_ID, MESSAGE_ID, RECEIVED_UTC, SENDER_DOMAIN, SUBJECT, BODY_SCRUBBED,
    PARSED_VENDOR, PARSED_VENDOR_TICKETS, PARSED_CIRCUIT_IDS,
    PARSED_INC_NUMBER, SUGGESTED_STATUS, LOADED_AT_UTC
) VALUES (
    S.ROW_ID, S.MESSAGE_ID, S.RECEIVED_UTC, S.SENDER_DOMAIN, S.SUBJECT, S.BODY_SCRUBBED,
    S.PARSED_VENDOR, S.PARSED_VENDOR_TICKETS, S.PARSED_CIRCUIT_IDS,
    S.PARSED_INC_NUMBER, S.SUGGESTED_STATUS, S.LOADED_AT_UTC
)
"""

ENRICH_CIRCUIT_INV_INVENTORY_FROM_AERO_SQL = """
MERGE INTO NETOPS_DB.TELEMETRY_STG.NETOPS_CIRCUIT_INVENTORY T
USING (
    SELECT
        'aero_' || TO_VARCHAR(ID) AS ROW_KEY,
        UPPER(TRIM(SITE_CODE::VARCHAR)) AS SITE_CODE,
        NULLIF(TRIM(TIER::VARCHAR), '') AS TIER,
        NULLIF(TRIM(PROVIDER_NAME::VARCHAR), '') AS CARRIER,
        NULLIF(TRIM(PROVIDER_CIRCUIT_ID::VARCHAR), '') AS CARRIER_CIRCUIT_ID,
        NULLIF(TRIM(LOCAL_EXCHANGE_CARRIER_CIRCUIT_ID::VARCHAR), '') AS LEC_CIRCUIT_ID,
        CASE
            WHEN LOWER(COALESCE(CIRCUIT_ORDER_CANCELLED_OR_DISCONNECTED::VARCHAR, ''))
                RLIKE '.*(cancel|disconnect|decom).*'
                THEN 'Disconnect Completed'
            ELSE 'In Production'
        END AS STATUS,
        NULLIF(TRIM(TRANSPORT_TYPE::VARCHAR), '') AS TRANSPORT,
        TRY_TO_DOUBLE(
            REGEXP_SUBSTR(
                COALESCE(
                    MPLS_ACCESS_SPEED_ORDERED_MBPS::VARCHAR,
                    INTERNET_ACCESS::VARCHAR,
                    BROADBANDSPEED::VARCHAR
                ),
                '[0-9]+(\\.[0-9]+)?'
            )
        ) AS BANDWIDTH_MBPS,
        NULLIF(TRIM(WAN_IPADDRESS_CUSTOMER_EDGE_ROUTER_CER::VARCHAR), '') AS CER_IP,
        FALSE AS BUSINESS_PARTNER,
        TO_VARCHAR(COALESCE(CHANGE_TS, CREATE_TS), 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS SNAPSHOT_UPDATED_UTC,
        %s AS SYNCED_UTC
    FROM NETOPS_DB.STG_INVENTORY.NET_WAN_CIRCUIT_DETAILS
    WHERE NULLIF(TRIM(SITE_CODE::VARCHAR), '') IS NOT NULL
      AND NULLIF(TRIM(PROVIDER_CIRCUIT_ID::VARCHAR), '') IS NOT NULL
      AND NOT EXISTS (
          SELECT 1
          FROM NETOPS_DB.TELEMETRY_STG.NETOPS_CIRCUIT_INVENTORY EXISTING
          WHERE UPPER(TRIM(EXISTING.SITE_CODE)) = UPPER(TRIM(NET_WAN_CIRCUIT_DETAILS.SITE_CODE::VARCHAR))
            AND UPPER(TRIM(COALESCE(EXISTING.CARRIER_CIRCUIT_ID, EXISTING.VENDOR_CIRCUIT_ID, ''))) =
                UPPER(TRIM(NET_WAN_CIRCUIT_DETAILS.PROVIDER_CIRCUIT_ID::VARCHAR))
            AND NOT STARTSWITH(EXISTING.ROW_KEY, 'aero_')
      )
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY UPPER(TRIM(SITE_CODE::VARCHAR)), UPPER(TRIM(PROVIDER_CIRCUIT_ID::VARCHAR))
        ORDER BY CHANGE_TS DESC NULLS LAST, ID DESC
    ) = 1
) S
ON T.ROW_KEY = S.ROW_KEY
WHEN MATCHED THEN UPDATE SET
    T.SITE_CODE = S.SITE_CODE,
    T.TIER = COALESCE(S.TIER, T.TIER),
    T.CARRIER = COALESCE(S.CARRIER, T.CARRIER),
    T.CARRIER_CIRCUIT_ID = S.CARRIER_CIRCUIT_ID,
    T.LEC_CIRCUIT_ID = COALESCE(S.LEC_CIRCUIT_ID, T.LEC_CIRCUIT_ID),
    T.STATUS = S.STATUS,
    T.TRANSPORT = COALESCE(S.TRANSPORT, T.TRANSPORT),
    T.BANDWIDTH_MBPS = COALESCE(S.BANDWIDTH_MBPS, T.BANDWIDTH_MBPS),
    T.CER_IP = COALESCE(S.CER_IP, T.CER_IP),
    T.SNAPSHOT_UPDATED_UTC = S.SNAPSHOT_UPDATED_UTC,
    T.SYNCED_UTC = S.SYNCED_UTC
WHEN NOT MATCHED THEN INSERT (
    ROW_KEY, SITE_CODE, TIER, CARRIER, CARRIER_CIRCUIT_ID,
    LEC_CIRCUIT_ID, STATUS, TRANSPORT, BANDWIDTH_MBPS, CER_IP,
    BUSINESS_PARTNER, SNAPSHOT_UPDATED_UTC, SYNCED_UTC
) VALUES (
    S.ROW_KEY, S.SITE_CODE, S.TIER, S.CARRIER, S.CARRIER_CIRCUIT_ID,
    S.LEC_CIRCUIT_ID, S.STATUS, S.TRANSPORT, S.BANDWIDTH_MBPS, S.CER_IP,
    S.BUSINESS_PARTNER, S.SNAPSHOT_UPDATED_UTC, S.SYNCED_UTC
)
"""


def iso_utc(dt_value):
    return dt_value.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def clean_str(value):
    if value is None:
        return None
    cleaned = re.sub(r"\s+", " ", str(value)).strip()
    return cleaned if cleaned else None


def normalize_iso_utc(raw_value):
    cleaned = clean_str(raw_value)
    if not cleaned:
        return None
    try:
        parsed = datetime.datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=datetime.timezone.utc)
        return iso_utc(parsed)
    except ValueError:
        return cleaned


def to_bool(value):
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"true", "1", "yes"}


def to_int(value):
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def to_float(value):
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def extract_site_code(name_or_text):
    cleaned = clean_str(name_or_text)
    if not cleaned:
        return None
    prefix_match = SITE_CODE_PREFIX_RE.match(cleaned)
    if prefix_match:
        candidate = prefix_match.group(1).upper()
        if SITE_CODE_TOKEN_RE.fullmatch(candidate):
            return candidate
    token_match = SITE_CODE_TOKEN_RE.search(cleaned.upper())
    return token_match.group(1) if token_match else None


def normalize_vendor(raw_vendor):
    cleaned = clean_str(html.unescape(str(raw_vendor))) if raw_vendor is not None else None
    if not cleaned:
        return None
    return VENDOR_ALIASES.get(cleaned.lower(), cleaned)


def load_snowflake_user():
    user = os.environ.get(SF_USER_ENV_VAR, "").strip()
    if not user:
        raise RuntimeError("Set SNOWFLAKE_USER before running sync_carrier_tickets.py")
    return user


def load_snowflake_pat():
    pat = os.environ.get("SNOWFLAKE_PAT", "").strip()
    if pat:
        return pat
    pat_file = os.environ.get(PAT_ENV_VAR, "").strip()
    if not pat_file:
        raise RuntimeError("Set SNOWFLAKE_PAT or SNOWFLAKE_PAT_FILE before running sync_carrier_tickets.py")
    return Path(pat_file).read_text(encoding="utf-8").strip()


def load_snowflake_private_key_der():
    pem_raw = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PEM", "").strip()
    if not pem_raw:
        pem_path = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH", "").strip()
        if not pem_path:
            return None
        pem_raw = Path(pem_path).read_text(encoding="utf-8").strip()
    if not pem_raw:
        return None
    m_b = re.search(r"-----BEGIN [^-]+-----", pem_raw)
    m_e = re.search(r"-----END [^-]+-----", pem_raw)
    if m_b and m_e:
        b_hdr, e_ftr = m_b.group(0), m_e.group(0)
        body_clean = re.sub(r"\s+", "", pem_raw[pem_raw.find(b_hdr) + len(b_hdr):pem_raw.rfind(e_ftr)])
        lines = [b_hdr] + [body_clean[i:i + 64] for i in range(0, len(body_clean), 64)] + [e_ftr]
        pem_raw = "\n".join(lines) + "\n"
    serialization = importlib.import_module("cryptography.hazmat.primitives.serialization")
    passphrase_raw = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "").strip()
    passphrase = passphrase_raw.encode("utf-8") if passphrase_raw else None
    private_key = serialization.load_pem_private_key(pem_raw.encode("utf-8"), password=passphrase)
    return private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def build_snowflake_connect_kwargs():
    sf_user = load_snowflake_user()
    account = os.environ.get("SNOWFLAKE_ACCOUNT", "").strip() or SF_ACCOUNT
    warehouse = os.environ.get("SNOWFLAKE_WAREHOUSE", "").strip() or SF_WAREHOUSE
    role = os.environ.get("SNOWFLAKE_ROLE", "").strip() or SF_ROLE
    base = {
        "account": account,
        "user": sf_user,
        "client_store_temporary_credential": False,
        "warehouse": warehouse,
        "role": role,
    }
    pkey_der = load_snowflake_private_key_der()
    has_pat = bool(os.environ.get("SNOWFLAKE_PAT", "").strip() or os.environ.get(PAT_ENV_VAR, "").strip())
    if pkey_der is not None and not has_pat:
        return {
            **base,
            "private_key": pkey_der,
        }
    return {
        **base,
        "authenticator": "PROGRAMMATIC_ACCESS_TOKEN",
        "token": load_snowflake_pat(),
    }


def load_cts_secrets():
    required = ("VCO_API_TOKEN", "CTS_TICKET_API_URL", "CTS_EMAIL_API_URL", "CTS_TICKET_API_KEY")
    secrets_file = os.environ.get(CTS_SECRETS_ENV_VAR, "").strip()
    if secrets_file:
        raw = json.loads(Path(secrets_file).read_text(encoding="utf-8"))
        missing = [key for key in required if not str(raw.get(key) or "").strip()]
        if missing:
            raise RuntimeError(f"Missing required keys in CTS secrets file: {', '.join(missing)}")
        return {key: str(raw[key]).strip() for key in required}
    env_values = {key: os.environ.get(key, "").strip() for key in required}
    missing_env = [key for key in required if not env_values[key]]
    if missing_env:
        missing_list = ", ".join(missing_env)
        raise RuntimeError(
            f"Set CTS_SECRETS_FILE or env vars ({missing_list}) before running sync_carrier_tickets.py"
        )
    return env_values


def http_json(url, *, method="GET", headers=None, payload=None, timeout=60):
    req_headers = dict(headers or {})
    body_bytes = None
    if payload is not None:
        body_bytes = json.dumps(payload).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/json")
    request = urllib.request.Request(url, data=body_bytes, headers=req_headers, method=method)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        text = response.read().decode("utf-8")
    return json.loads(text) if text.strip() else {}


def vco_post(method_path, body, vco_token):
    url = f"{VCO_BASE_URL}/{method_path}"
    headers = {
        "Authorization": f"Token {vco_token}",
        "Content-Type": "application/json",
    }
    data = http_json(url, method="POST", headers=headers, payload=body, timeout=60)
    if isinstance(data, dict) and data.get("error"):
        err = data["error"]
        msg = err.get("message", "unknown VCO error") if isinstance(err, dict) else str(err)
        raise RuntimeError(f"VCO API error on {method_path}: {msg}")
    return data


def resolve_vco_enterprise_ids(enterprise_ids=None):
    if enterprise_ids is not None:
        resolved = [int(eid) for eid in enterprise_ids if eid is not None]
        if resolved:
            return tuple(dict.fromkeys(resolved))
    env_val = os.environ.get("VCO_ENTERPRISE_IDS", "").strip()
    if env_val:
        parsed = [int(tok.strip()) for tok in env_val.split(",") if tok.strip().isdigit()]
        if parsed:
            return tuple(dict.fromkeys(parsed))
    return VCO_ENTERPRISE_IDS


def build_vco_link_lookups(vco_token, enterprise_ids=None):
    target_ids = resolve_vco_enterprise_ids(enterprise_ids)
    by_edge_iface = {}
    by_logical_id = {}
    by_edge_name = {}
    succeeded = 0
    last_error = None
    for enterprise_id in target_ids:
        try:
            edges = vco_post(
                "enterprise/getEnterpriseEdges",
                {"enterpriseId": enterprise_id, "with": ["recentLinks"]},
                vco_token,
            )
            succeeded += 1
        except Exception as exc:
            last_error = exc
            if enterprise_id == VCO_ENTERPRISE_ID:
                raise
            sys.stderr.write(f"WARNING: VCO getEnterpriseEdges skipped enterprise {enterprise_id}: {exc}\n")
            continue
        for edge in edges if isinstance(edges, list) else []:
            edge_name = clean_str(edge.get("name"))
            edge_id = to_int(edge.get("id"))
            if not edge_name:
                continue
            edge_upper = edge_name.upper()
            by_edge_name[(enterprise_id, edge_upper)] = edge_id
            for link in edge.get("recentLinks") or []:
                iface = (clean_str(link.get("interface")) or "").upper()
                logical_id = clean_str(link.get("logicalId"))
                display_name = clean_str(link.get("displayName"))
                link_edge_id = to_int(link.get("edgeId")) or edge_id
                info = {
                    "enterprise_id": enterprise_id,
                    "edge_id": link_edge_id,
                    "edge_name": edge_name,
                    "interface": iface or None,
                    "logical_id": logical_id,
                    "display_name": display_name,
                }
                if iface and (enterprise_id, edge_upper, iface) not in by_edge_iface:
                    by_edge_iface[(enterprise_id, edge_upper, iface)] = info
                if logical_id and (enterprise_id, logical_id) not in by_logical_id:
                    by_logical_id[(enterprise_id, logical_id)] = info
    if succeeded == 0 and last_error is not None:
        raise last_error
    return by_edge_iface, by_logical_id, by_edge_name


def parse_detail_dict(detail_value):
    if isinstance(detail_value, dict):
        return detail_value
    if not detail_value:
        return {}
    try:
        parsed = json.loads(detail_value)
        return parsed if isinstance(parsed, dict) else {}
    except (TypeError, ValueError):
        return {}


def parse_interface(detail_dict, message_text):
    logical_iface = clean_str(detail_dict.get("logicalInterface"))
    if logical_iface:
        return logical_iface.upper()
    match = IFACE_RE.search(str(message_text or ""))
    return match.group(1).upper() if match else None


def build_time_windows(now_dt, backfill_days, lookback_hours):
    if backfill_days and backfill_days > 0:
        windows = []
        for day_offset in range(backfill_days, 0, -1):
            win_start = now_dt - datetime.timedelta(days=day_offset)
            win_end = now_dt - datetime.timedelta(days=day_offset - 1)
            windows.append((iso_utc(win_start), iso_utc(win_end)))
        return windows
    hours = lookback_hours if lookback_hours and lookback_hours > 0 else 2.0
    win_start = now_dt - datetime.timedelta(hours=hours)
    return [(iso_utc(win_start), iso_utc(now_dt))]


def compute_vco_event_id(
    enterprise_id,
    edge_id,
    edge_name,
    event_ts_utc,
    event_type,
    interface=None,
    logical_id=None,
    raw_vco_id=None,
):
    _ = raw_vco_id
    ent_token = "0" if enterprise_id is None else str(enterprise_id)
    edge_token = (clean_str(edge_name) or "").upper()
    if not edge_token and edge_id is not None:
        edge_token = str(edge_id)
    iface_clean = (clean_str(interface) or "").upper()
    lid_clean = clean_str(logical_id) or ""
    if iface_clean and iface_clean != "UNKNOWN":
        link_token = iface_clean
    elif (
        lid_clean
        and lid_clean.upper() != "UNKNOWN"
        and not lid_clean.upper().endswith(":UNKNOWN")
        and not lid_clean.startswith(f"{ent_token}:")
    ):
        link_token = f"LID:{lid_clean}"
    else:
        link_token = "UNKNOWN"
    event_seed = "|".join([
        ent_token,
        edge_token,
        "" if event_ts_utc is None else str(event_ts_utc),
        "" if event_type is None else str(event_type),
        link_token,
    ])
    return hashlib.sha256(event_seed.encode("utf-8")).hexdigest()[:32]


def fetch_vco_transition_events(vco_token, windows, lookups, loaded_at_utc, enterprise_ids=None):
    by_edge_iface, by_logical_id, by_edge_name = lookups
    target_ids = resolve_vco_enterprise_ids(enterprise_ids)
    deduped = {}
    pages_fetched = 0
    for enterprise_id in target_ids:
        enterprise_failed = False
        for start_iso, end_iso in windows:
            if enterprise_failed:
                break
            interval = {"start": start_iso, "end": end_iso}
            for event_type in FLAP_EVENTS:
                if enterprise_failed:
                    break
                event_filter = {"rules": [{"field": "event", "op": "is", "values": [event_type]}]}
                next_token = None
                page_guard = 0
                while page_guard < 50:
                    body = {
                        "enterpriseId": enterprise_id,
                        "interval": interval,
                        "filter": event_filter,
                    }
                    if next_token:
                        body["nextPageLink"] = next_token
                    try:
                        resp = vco_post("event/getEnterpriseEvents", body, vco_token)
                    except Exception as exc:
                        if enterprise_id == VCO_ENTERPRISE_ID:
                            raise
                        sys.stderr.write(
                            f"WARNING: VCO getEnterpriseEvents skipped enterprise {enterprise_id}: {exc}\n"
                        )
                        enterprise_failed = True
                        break
                    pages_fetched += 1
                    page_guard += 1
                    raw_events = resp.get("data") if isinstance(resp, dict) else resp
                    for ev in raw_events or []:
                        etype = clean_str(ev.get("event"))
                        if etype not in FLAP_EVENTS:
                            continue
                        event_ts = normalize_iso_utc(ev.get("eventTime"))
                        edge_name = clean_str(ev.get("edgeName"))
                        if not event_ts or not edge_name:
                            continue
                        detail = parse_detail_dict(ev.get("detail"))
                        detail_lid = clean_str(detail.get("logicalId"))
                        message_text = clean_str(ev.get("message")) or ""
                        iface = parse_interface(detail, message_text)
                        edge_upper = edge_name.upper()
                        iface_hit = (
                            by_edge_iface.get((enterprise_id, edge_upper, iface))
                            or by_edge_iface.get((edge_upper, iface))
                        ) if iface else None
                        lid_hit = (
                            by_logical_id.get((enterprise_id, detail_lid))
                            or by_logical_id.get(detail_lid)
                        ) if detail_lid else None
                        resolved_iface = iface or (lid_hit.get("interface") if lid_hit else None) or "UNKNOWN"
                        resolved_lid = (
                            (iface_hit.get("logical_id") if iface_hit else None)
                            or detail_lid
                            or f"{enterprise_id}:{edge_name}:{resolved_iface}"
                        )
                        resolved_display = (
                            (iface_hit.get("display_name") if iface_hit else None)
                            or (lid_hit.get("display_name") if lid_hit else None)
                        )
                        resolved_edge_id = (
                            to_int(ev.get("edgeId"))
                            or (iface_hit.get("edge_id") if iface_hit else None)
                            or (lid_hit.get("edge_id") if lid_hit else None)
                            or by_edge_name.get((enterprise_id, edge_upper))
                            or by_edge_name.get(edge_upper)
                        )
                        event_id = compute_vco_event_id(
                            enterprise_id=enterprise_id,
                            edge_id=to_int(ev.get("edgeId")),
                            edge_name=edge_name,
                            event_ts_utc=event_ts,
                            event_type=etype,
                            interface=resolved_iface,
                            logical_id=detail_lid,
                        )
                        key = (enterprise_id, event_id)
                        existing = deduped.get(key)
                        if existing is None or (resolved_display and not existing.get("link_display_name")):
                            deduped[key] = {
                                "event_id": event_id,
                                "enterprise_id": enterprise_id,
                                "event_ts_utc": event_ts,
                                "edge_id": resolved_edge_id,
                                "edge_name": edge_name,
                                "site_code": extract_site_code(edge_name),
                                "interface": resolved_iface,
                                "logical_id": resolved_lid,
                                "link_display_name": resolved_display,
                                "event_type": etype,
                                "direction": "DOWN" if etype in DOWN_EVENTS else "UP",
                                "loaded_at_utc": loaded_at_utc,
                            }
                    meta = resp.get("metaData") if isinstance(resp, dict) else {}
                    has_more = isinstance(meta, dict) and bool(meta.get("more"))
                    if has_more and meta.get("nextPageLink"):
                        if page_guard >= 50:
                            sys.stderr.write(
                                f"WARNING: VCO pagination stopped at 50 pages for {event_type} "
                                f"({start_iso}..{end_iso})\n"
                            )
                            break
                        next_token = meta["nextPageLink"]
                    else:
                        if has_more:
                            sys.stderr.write(
                                f"WARNING: VCO response indicated more pages without nextPageLink for {event_type} "
                                f"({start_iso}..{end_iso})\n"
                            )
                        break
    return list(deduped.values()), pages_fetched


def choice_label(row, field_name, code_map):
    code = to_int(row.get(field_name))
    if code in code_map:
        return code_map[code]
    fmt_key = f"{field_name}@OData.Community.Display.V1.FormattedValue"
    return clean_str(row.get(fmt_key))


def fetch_dataverse_tickets(ticket_api_url, api_key, loaded_at_utc):
    headers = {"X-MC-Key": api_key, "Accept": "application/json"}
    expected_netloc = urllib.parse.urlsplit(ticket_api_url).netloc
    next_url = ticket_api_url
    raw_rows = []
    page_guard = 0
    while next_url and page_guard < 20:
        parsed_next = urllib.parse.urlsplit(next_url)
        if parsed_next.scheme != "https" or not parsed_next.netloc or parsed_next.netloc != expected_netloc:
            raise RuntimeError("Refusing to follow cross-origin or non-HTTPS Dataverse nextLink")
        data = http_json(next_url, method="GET", headers=headers, timeout=120)
        page_guard += 1
        page_rows = data.get("value") if isinstance(data, dict) else data
        if not isinstance(page_rows, list):
            raise RuntimeError("Unexpected response shape from CTS_TICKET_API_URL")
        raw_rows.extend(page_rows)
        next_url = (
            clean_str(data.get("@odata.nextLink") or data.get("nextLink"))
            if isinstance(data, dict)
            else None
        )
    if next_url:
        sys.stderr.write("WARNING: Dataverse ticket pagination stopped at 20 pages with nextLink remaining\n")
    records = []
    for row in raw_rows:
        dv_id = clean_str(row.get("ct_ticket_id"))
        if not dv_id:
            continue
        ado_id = to_int(row.get("ct_work_item_num")) or to_int(row.get("ct_work_item_id"))
        esc_code = to_int(row.get("ct_escalation_flag"))
        esc_label = choice_label(row, "ct_escalation_flag", ESCALATION_MAP)
        escalated = esc_code == 100000002 or (esc_label or "").lower() == "breached"
        vendor_ticket_raw = clean_str(row.get("ct_carrier_ticket_num"))
        vendor_ticket = (
            None
            if not vendor_ticket_raw or vendor_ticket_raw.lower() == "not provided"
            else vendor_ticket_raw
        )
        site_raw = clean_str(row.get("ct_site_code"))
        modified_raw = row.get("modifiedon") or row.get("ct_last_updated") or row.get("createdon")
        records.append({
            "dataverse_id": dv_id,
            "ado_work_item_id": ado_id,
            "snow_number": clean_str(row.get("ct_itsm_ticket_num")),
            "vendor_name": normalize_vendor(row.get("ct_carrier_name")),
            "vendor_ticket": vendor_ticket,
            "site_code": site_raw.upper() if site_raw else None,
            "circuit_id": clean_str(row.get("ct_circuit_id")),
            "sla_age_days": to_float(row.get("ct_sla_age_days")),
            "escalation_label": esc_label,
            "escalated": escalated,
            "snow_status": choice_label(row, "ct_itsm_status", SNOW_STATUS_MAP),
            "ado_state": choice_label(row, "ct_work_item_state", ADO_STATE_MAP),
            "ticket_type": choice_label(row, "ct_ticket_type", TICKET_TYPE_MAP),
            "priority_label": choice_label(row, "ct_priority", PRIORITY_MAP),
            "acknowledged": to_bool(row.get("ct_acknowledged")),
            "acknowledged_by": clean_str(row.get("ct_acknowledged_by")),
            "acknowledged_utc": normalize_iso_utc(row.get("ct_acknowledged_at")),
            "opened_utc": normalize_iso_utc(row.get("ct_itsm_opened_at")),
            "resolved_utc": normalize_iso_utc(row.get("ct_itsm_resolved_at")),
            "modified_utc": normalize_iso_utc(modified_raw),
            "version_number": to_int(row.get("versionnumber")),
            "loaded_at_utc": loaded_at_utc,
        })
    return records


def parse_item_key(item_key):
    cleaned = clean_str(item_key)
    if not cleaned:
        return None, None
    parts = [part.strip() for part in cleaned.split("|")]
    kind = parts[0].lower() if parts else ""
    if kind == "circuit" and len(parts) >= 3:
        site_code = extract_site_code(parts[1])
        circuit_ref = clean_str("|".join(parts[2:]))
        return site_code, circuit_ref
    if kind == "site" and len(parts) >= 2:
        return extract_site_code(parts[1]), None
    site_code = extract_site_code(cleaned)
    circuit_ref = clean_str(parts[-1]) if len(parts) >= 2 else None
    return site_code, circuit_ref


def fetch_operator_dismissals(email_api_url, api_key, loaded_at_utc):
    headers = {"X-MC-Key": api_key, "Accept": "application/json"}
    data = http_json(
        email_api_url,
        method="POST",
        headers=headers,
        payload={"action": "statelist"},
        timeout=60,
    )
    raw_rows = data.get("value") if isinstance(data, dict) else data
    if not isinstance(raw_rows, list):
        raise RuntimeError("Unexpected response shape from CTS_EMAIL_API_URL statelist")
    records = []
    for row in raw_rows:
        if str(row.get("ct_kind") or "").strip().lower() != "dismiss":
            continue
        state_id = clean_str(row.get("ct_app_state_id"))
        item_key = clean_str(row.get("ct_item_key"))
        if not state_id:
            continue
        value_obj = parse_detail_dict(row.get("ct_value"))
        site_code, circuit_ref = parse_item_key(item_key)
        dismissed_by = clean_str(value_obj.get("updated_by")) or clean_str(row.get("ct_updated_by"))
        dismissed_utc = normalize_iso_utc(value_obj.get("updated_utc") or row.get("ct_updated_on"))
        records.append({
            "state_id": state_id,
            "item_key": item_key,
            "site_code": site_code,
            "circuit_ref": circuit_ref,
            "reason": clean_str(value_obj.get("reason")),
            "note": clean_str(value_obj.get("note")),
            "dismissed_by": dismissed_by,
            "dismissed_utc": dismissed_utc,
            "is_active": to_bool(row.get("ct_active")),
            "loaded_at_utc": loaded_at_utc,
        })
    return records


def decode_swlist_payload(raw_payload):
    if isinstance(raw_payload, (dict, list)):
        return raw_payload
    text = clean_str(raw_payload)
    if not text:
        return None
    if text.startswith("gz:"):
        text = gzip.decompress(base64.b64decode(text[3:])).decode("utf-8")
    elif not text.lstrip().startswith(("{", "[")):
        text = gzip.decompress(base64.b64decode(text)).decode("utf-8")
    return json.loads(text)


def scalar_text(value):
    if value is None or isinstance(value, bool):
        return None
    if not isinstance(value, (str, int, float)):
        return None
    cleaned = re.sub(r"\s+", " ", str(value)).strip()
    if not cleaned or not any(ch.isalnum() for ch in cleaned):
        return None
    return cleaned


def normalize_identity_token(value):
    text = clean_str(value)
    if not text:
        return ""
    return re.sub(r"\s+", " ", text).upper()


MIN_CIRCUIT_INV_INVENTORY_ROWS = 100

CIRCUIT_INV_CIRCUIT_ID_FIELDS = (
    "carrier_circuit_id",
    "vendor_circuit_id",
    "lec_circuit_id",
    "nid_circuit_id",
)


def is_valid_inventory_snapshot_payload(payload):
    if not isinstance(payload, dict):
        return False
    rows = payload.get("rows")
    if not isinstance(rows, list) or not rows:
        return False
    columns = payload.get("columns")
    if isinstance(columns, list) and columns:
        col_set = {str(col).strip().lower() for col in columns}
        if "site_code" not in col_set or not any(field in col_set for field in CIRCUIT_INV_CIRCUIT_ID_FIELDS):
            return False
    elif not all(isinstance(row, dict) for row in rows):
        return False
    rows_with_site = 0
    rows_with_circuit_id = 0
    for row in rows:
        if isinstance(row, dict):
            item = row
        elif isinstance(row, list) and isinstance(columns, list) and len(row) == len(columns):
            item = dict(zip(columns, row))
        else:
            return False
        if scalar_text(item.get("site_code")):
            rows_with_site += 1
        if any(scalar_text(item.get(field)) for field in CIRCUIT_INV_CIRCUIT_ID_FIELDS):
            rows_with_circuit_id += 1
    total = len(rows)
    return 10 * rows_with_site >= 9 * total and 2 * rows_with_circuit_id >= total


def parse_circuit_inv_inventory_snapshot(payload, snapshot_updated_utc, synced_utc):
    if not isinstance(payload, dict):
        return []
    columns = payload.get("columns") or []
    rows = payload.get("rows") or []
    deduped = {}
    for row in rows:
        if isinstance(row, dict):
            item = row
        elif isinstance(row, list) and columns and len(row) == len(columns):
            item = dict(zip(columns, row))
        else:
            continue
        site_code = scalar_text(item.get("site_code"))
        if site_code:
            site_code = site_code.upper()
        carrier_cid = scalar_text(item.get("carrier_circuit_id"))
        vendor_cid = scalar_text(item.get("vendor_circuit_id"))
        lec_cid = scalar_text(item.get("lec_circuit_id"))
        nid_cid = scalar_text(item.get("nid_circuit_id"))
        carrier = normalize_vendor(scalar_text(item.get("carrier")))
        transport = scalar_text(item.get("transport"))
        status = scalar_text(item.get("status"))
        cer_ip = scalar_text(item.get("cer_ip"))
        primary_cid = (
            normalize_identity_token(carrier_cid)
            or normalize_identity_token(vendor_cid)
            or normalize_identity_token(lec_cid)
            or normalize_identity_token(nid_cid)
        )
        if not site_code or not (primary_cid or carrier or transport):
            continue
        key_seed = "|".join([
            site_code or "",
            primary_cid,
            normalize_identity_token(carrier_cid),
            normalize_identity_token(vendor_cid),
            normalize_identity_token(lec_cid),
            normalize_identity_token(nid_cid),
            normalize_identity_token(carrier),
            normalize_identity_token(transport),
        ])
        row_key = hashlib.sha256(key_seed.encode("utf-8")).hexdigest()[:32]
        record = {
            "row_key": row_key,
            "site_code": site_code,
            "tier": clean_str(item.get("tier")),
            "carrier": carrier,
            "carrier_circuit_id": carrier_cid,
            "vendor_circuit_id": vendor_cid,
            "lec_circuit_id": lec_cid,
            "nid_circuit_id": nid_cid,
            "status": status,
            "transport": transport,
            "bandwidth_mbps": to_float(item.get("bandwidth_mbps")),
            "cer_ip": cer_ip,
            "business_partner": to_bool(item.get("business_partner")),
            "snapshot_updated_utc": snapshot_updated_utc,
            "synced_utc": synced_utc,
        }
        prev = deduped.get(row_key)
        if prev is None:
            deduped[row_key] = record
            continue
        prev_score = sum(
            1
            for field in (
                "tier", "carrier_circuit_id", "vendor_circuit_id",
                "lec_circuit_id", "nid_circuit_id", "bandwidth_mbps", "cer_ip",
            )
            if prev.get(field) is not None
        )
        cur_score = sum(
            1
            for field in (
                "tier", "carrier_circuit_id", "vendor_circuit_id",
                "lec_circuit_id", "nid_circuit_id", "bandwidth_mbps", "cer_ip",
            )
            if record.get(field) is not None
        )
        if cur_score >= prev_score:
            deduped[row_key] = record
    return list(deduped.values())


MAX_OUTAGES_SNAPSHOT_AGE_HOURS = 24.0


def parse_utc_datetime(raw_value):
    cleaned = clean_str(raw_value)
    if not cleaned:
        return None
    try:
        parsed = datetime.datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed.astimezone(datetime.timezone.utc)



def has_valid_outage_identity(item):
    if not isinstance(item, dict):
        return False
    return any(
        scalar_text(item.get(field))
        for field in ("key", "node", "site_code", "circuit_id")
    )


def parse_sw_collector_outages_snapshot(payload, snapshot_updated_utc, synced_utc):
    if not isinstance(payload, dict):
        return []
    collector_host = clean_str(payload.get("collector"))
    generated = normalize_iso_utc(payload.get("generated")) or snapshot_updated_utc
    records = []
    for item in payload.get("outages") or []:
        if not has_valid_outage_identity(item):
            continue
        outage_key = scalar_text(item.get("key"))
        node = scalar_text(item.get("node"))
        circuit_id = scalar_text(item.get("circuit_id"))
        site_code = scalar_text(item.get("site_code"))
        if site_code:
            site_code = site_code.upper()
        else:
            site_code = extract_site_code(node)
        if not outage_key:
            outage_key = f"{clean_str(item.get('kind')) or 'outage'}|{node or site_code or ''}|{circuit_id or ''}"
        alert_ids = item.get("alert_ids")
        if not isinstance(alert_ids, list):
            alert_ids = []
        records.append({
            "outage_key": outage_key,
            "kind": clean_str(item.get("kind")),
            "node": node,
            "site_code": site_code,
            "label": clean_str(item.get("label")),
            "interface": clean_str(item.get("interface")),
            "vendor": normalize_vendor(item.get("vendor") or item.get("vendor_raw")),
            "link_type": clean_str(item.get("link_type")),
            "circuit_id": circuit_id,
            "state": clean_str(item.get("state")),
            "alert_ids": alert_ids,
            "first_down_utc": normalize_iso_utc(item.get("first_down")),
            "recovered_at_utc": normalize_iso_utc(item.get("recovered_at")),
            "verify_state": clean_str(item.get("verify")),
            "vco_state": clean_str(item.get("vco_state")),
            "collector_host": collector_host,
            "snapshot_updated_utc": generated,
            "synced_utc": synced_utc,
        })
    return records


CLEAR_SW_COLLECTOR_OUTAGES_SQL = """
DELETE FROM NETOPS_DB.TELEMETRY_STG.NETOPS_NMS_COLLECTOR_OUTAGES
"""


OUTAGES_ENVELOPE_META_KEYS = frozenset({
    "collector",
    "generated",
    "source_rows",
    "updated_at",
    "active",
    "vco_edges",
    "version",
})


def is_valid_outages_snapshot_payload(
    payload,
    snapshot_updated_utc=None,
    synced_utc=None,
    max_age_hours=MAX_OUTAGES_SNAPSHOT_AGE_HOURS,
):
    if not isinstance(payload, dict):
        return False
    outages_list = payload.get("outages")
    if not isinstance(outages_list, list):
        return False
    if not any(key in payload and payload.get(key) is not None for key in OUTAGES_ENVELOPE_META_KEYS):
        return False
    if not all(has_valid_outage_identity(item) for item in outages_list):
        return False
    snapshot_dt = (
        parse_utc_datetime(payload.get("generated"))
        or parse_utc_datetime(payload.get("updated_at"))
        or parse_utc_datetime(snapshot_updated_utc)
    )
    if snapshot_dt is None:
        return False
    ref_dt = parse_utc_datetime(synced_utc) or datetime.datetime.now(datetime.timezone.utc)
    age_seconds = (ref_dt - snapshot_dt).total_seconds()
    if age_seconds > max_age_hours * 3600.0 or age_seconds < -3600.0:
        return False
    return True


def fetch_swlist_snapshots(email_api_url, api_key, synced_utc):
    headers = {"X-MC-Key": api_key, "Accept": "application/json"}
    data = http_json(
        email_api_url,
        method="POST",
        headers=headers,
        payload={"action": "swlist"},
        timeout=60,
    )
    raw_rows = data.get("value") if isinstance(data, dict) else data
    if not isinstance(raw_rows, list):
        raise RuntimeError("Unexpected response shape from CTS_EMAIL_API_URL swlist")
    inventory_records = []
    outage_records = []
    inventory_present = False
    outages_present = False
    for row in raw_rows:
        if not isinstance(row, dict):
            continue
        snapshot_key = (clean_str(row.get("ct_snapshot_key")) or "").lower()
        if snapshot_key not in ("inventory", "outages"):
            continue
        snapshot_updated_utc = normalize_iso_utc(row.get("ct_updated_on") or row.get("modifiedon"))
        try:
            payload = decode_swlist_payload(row.get("ct_payload"))
        except Exception as exc:
            sys.stderr.write(f"WARNING: failed to decode swlist snapshot {snapshot_key}: {exc}\n")
            continue
        if snapshot_key == "inventory":
            if is_valid_inventory_snapshot_payload(payload):
                parsed_inventory = parse_circuit_inv_inventory_snapshot(
                    payload, snapshot_updated_utc, synced_utc
                )
                if len(parsed_inventory) > 0:
                    inventory_present = True
                    inventory_records.extend(parsed_inventory)
        elif snapshot_key == "outages":
            if is_valid_outages_snapshot_payload(
                payload,
                snapshot_updated_utc=snapshot_updated_utc,
                synced_utc=synced_utc,
            ):
                parsed_outages = parse_sw_collector_outages_snapshot(
                    payload, snapshot_updated_utc, synced_utc
                )
                raw_outages = payload.get("outages") or []
                if not raw_outages or len(parsed_outages) == len(raw_outages):
                    outages_present = True
                    outage_records.extend(parsed_outages)
    return {
        "available": True,
        "inventory_present": inventory_present,
        "outages_present": outages_present,
        "inventory": inventory_records,
        "outages": outage_records,
    }


PRUNE_STALE_CIRCUIT_INV_INVENTORY_SQL = """
DELETE FROM NETOPS_DB.TELEMETRY_STG.NETOPS_CIRCUIT_INVENTORY
WHERE COALESCE(SYNCED_UTC, '') <> %s
"""

PRUNE_STALE_SW_COLLECTOR_OUTAGES_SQL = """
DELETE FROM NETOPS_DB.TELEMETRY_STG.NETOPS_NMS_COLLECTOR_OUTAGES
WHERE COALESCE(SYNCED_UTC, '') <> %s
"""


def execute_json_batches(cursor, merge_sql, records, batch_size=2000):
    for start_idx in range(0, len(records), batch_size):
        batch_payload = json.dumps(records[start_idx:start_idx + batch_size])
        cursor.execute(merge_sql, (batch_payload,))


def replace_snapshot_table(
    cursor,
    merge_sql,
    prune_sql,
    records,
    synced_utc,
    batch_size=1000,
    allow_empty_clear=False,
    clear_sql=None,
    min_rows=1,
):
    if not records:
        if allow_empty_clear and clear_sql:
            cursor.execute("BEGIN TRANSACTION")
            try:
                cursor.execute(clear_sql)
                cleared = cursor.rowcount or 0
                cursor.execute("COMMIT")
                return cleared
            except Exception:
                cursor.execute("ROLLBACK")
                raise
        return 0
    if len(records) < min_rows:
        return 0
    cursor.execute("BEGIN TRANSACTION")
    try:
        execute_json_batches(cursor, merge_sql, records, batch_size=batch_size)
        cursor.execute(prune_sql, (synced_utc,))
        pruned = cursor.rowcount or 0
        cursor.execute("COMMIT")
        return pruned
    except Exception:
        cursor.execute("ROLLBACK")
        raise


def scrub_email_pii(text, limit=2000):
    cleaned = clean_str(text)
    if not cleaned:
        return None
    cleaned = HTML_TAG_RE.sub(" ", cleaned)
    cleaned = html.unescape(cleaned)
    cleaned = EMAIL_ADDR_RE.sub("[redacted-email]", cleaned)
    cleaned = SSN_SCRUB_RE.sub("[redacted-ssn]", cleaned)
    cleaned = MRN_SCRUB_RE.sub("[redacted-mrn]", cleaned)
    cleaned = DOB_SCRUB_RE.sub("[redacted-dob]", cleaned)
    cleaned = PHONE_SCRUB_RE.sub("[redacted-phone]", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned[:limit] if cleaned else None


def extract_sender_domain(raw_sender):
    cleaned = clean_str(raw_sender)
    if not cleaned:
        return None
    match = re.search(r"@([A-Za-z0-9.-]+\.[A-Za-z]{2,})", cleaned)
    if match:
        return match.group(1).lower()
    return None


def infer_email_vendor(sender_domain, subject, body_scrubbed):
    if sender_domain:
        for domain_suffix, vendor_name in DOMAIN_VENDOR_MAP.items():
            if sender_domain == domain_suffix or sender_domain.endswith("." + domain_suffix):
                return vendor_name
    haystack = f"{subject or ''} {body_scrubbed or ''}".lower()
    # Illustrative carrier keyword mapping — customize to your contracted ISPs.
    for token, vendor_name in (
        ("carrier-a", "CarrierA"),
        ("carrier-b", "CarrierB"),
        ("lumen", "Lumen"),
        ("centurylink", "Lumen"),
        ("frontier", "Frontier"),
        ("at&t", "AT&T"),
        ("charter", "Charter/Spectrum"),
        ("spectrum", "Charter/Spectrum"),
        ("comcast", "Comcast"),
        ("verizon", "Verizon"),
        ("windstream", "Windstream"),
        ("cox", "Cox"),
    ):
        if token in haystack:
            return vendor_name
    return None


def extract_email_vendor_tickets(subject, body_scrubbed):
    haystack = f"{subject or ''}\n{body_scrubbed or ''}"
    found = []
    seen = set()
    for pattern in CARRIER_TICKET_PATTERNS:
        for match in pattern.finditer(haystack):
            token = (match.group(1) if match.lastindex else match.group(0)).strip().upper()
            if not token or token in seen or token.startswith("INC"):
                continue
            if token.isdigit() and len(token) not in (7, 8, 11, 12, 13, 14):
                continue
            seen.add(token)
            found.append(token)
            if len(found) >= 10:
                return found
    return found


def extract_email_circuit_ids(subject, body_scrubbed):
    haystack = f"{subject or ''}\n{body_scrubbed or ''}"
    found = []
    seen = set()
    for match in CIRCUIT_ID_EMAIL_RE.finditer(haystack):
        token = match.group(0).strip().upper()
        if token and token not in seen:
            seen.add(token)
            found.append(token)
            if len(found) >= 10:
                return found
    return found


NEGATED_CLOSED_RE = re.compile(
    r"\b(?:not|never|remains?|still|un)\s*(?:closed|resolved|restored|cleared)\b|\bunresolved\b|\bnot\s+been\s+(?:closed|resolved|restored|cleared)\b",
    re.IGNORECASE,
)
POSITIVE_CLOSED_RE = re.compile(r"\b(?:ticket\s+closed|status\s*[:\-]\s*closed|closed)\b", re.IGNORECASE)
POSITIVE_RESOLVED_RE = re.compile(r"\b(?:resolved|restored|service\s+restored|cleared)\b", re.IGNORECASE)


def suggest_email_recovery_status(subject, body_scrubbed):
    haystack = f"{subject or ''} {body_scrubbed or ''}".lower()
    cleaned_hay = NEGATED_CLOSED_RE.sub(" ", haystack)
    if POSITIVE_CLOSED_RE.search(cleaned_hay):
        return "Closed"
    if POSITIVE_RESOLVED_RE.search(cleaned_hay):
        return "Resolved - Pending Confirmation"
    if any(k in haystack for k in ("monitoring", "soak", "observing")):
        return "Monitoring After Repair"
    if (
        any(k in haystack for k in ("repair in progress", "splicing", "replacing", "working on"))
        or re.search(r"\b(?:etr|eta)\b", haystack)
    ):
        return "Repair In Progress"
    if any(k in haystack for k in ("dispatched", "technician", "field tech", "en route", "on site")):
        return "Technician Dispatched"
    if any(k in haystack for k in ("investigating", "testing", "troubleshoot", "rfo", "updated")):
        return "Vendor Investigating"
    return "Awaiting Vendor Response"


def fetch_vendor_email_queue(email_api_url, api_key, loaded_at_utc):
    headers = {"X-MC-Key": api_key, "Accept": "application/json"}
    data = http_json(
        email_api_url,
        method="POST",
        headers=headers,
        payload={"action": "list"},
        timeout=60,
    )
    raw_rows = data.get("value") if isinstance(data, dict) else data
    if not isinstance(raw_rows, list):
        raise RuntimeError("Unexpected response shape from CTS_EMAIL_API_URL list")
    records = []
    for row in raw_rows:
        if not isinstance(row, dict):
            continue
        row_id = clean_str(row.get("ct_carrier_email_id") or row.get("id"))
        if not row_id:
            continue
        sender_domain = extract_sender_domain(row.get("ct_sender"))
        raw_subject = scrub_email_pii(row.get("ct_subject"), limit=500)
        raw_body = scrub_email_pii(row.get("ct_body"), limit=2000)
        parsed_vendor = infer_email_vendor(sender_domain, raw_subject, raw_body)
        parsed_tickets = extract_email_vendor_tickets(raw_subject, raw_body)
        parsed_circuits = extract_email_circuit_ids(raw_subject, raw_body)
        inc_match = INC_NUMBER_RE.search(f"{raw_subject or ''} {raw_body or ''}")
        parsed_inc = inc_match.group(0).upper() if inc_match else None
        suggested_status = suggest_email_recovery_status(raw_subject, raw_body)
        raw_msg_id = clean_str(row.get("ct_message_id")) or f"row:{row_id}"
        hashed_msg_id = hashlib.sha256(raw_msg_id.encode("utf-8")).hexdigest()
        structured_subject = " | ".join(
            part for part in (
                parsed_vendor or sender_domain or "carrier",
                f"status={suggested_status}",
                f"tkts={','.join(parsed_tickets[:4])}" if parsed_tickets else "",
                f"ckts={','.join(parsed_circuits[:3])}" if parsed_circuits else "",
                f"inc={parsed_inc}" if parsed_inc else "",
            ) if part
        )[:300]
        structured_keywords = [
            kw for kw in (
                "outage", "down", "flap", "fiber", "splice", "dispatched", "technician",
                "repair", "etr", "eta", "monitoring", "restored", "resolved", "closed",
            )
            if kw in f"{raw_subject or ''} {raw_body or ''}".lower()
        ]
        structured_body = f"stage={suggested_status}; signals={','.join(structured_keywords[:8])}"
        records.append({
            "row_id": row_id,
            "message_id": hashed_msg_id,
            "received_utc": normalize_iso_utc(row.get("ct_received_at")),
            "sender_domain": sender_domain,
            "subject": structured_subject,
            "body_scrubbed": structured_body,
            "parsed_vendor": parsed_vendor,
            "parsed_vendor_tickets": parsed_tickets,
            "parsed_circuit_ids": parsed_circuits,
            "parsed_inc_number": parsed_inc,
            "suggested_status": suggested_status,
            "loaded_at_utc": loaded_at_utc,
        })
    return records


def fetch_vendor_email_queue_safe(email_api_url, api_key, loaded_at_utc):
    try:
        return fetch_vendor_email_queue(email_api_url, api_key, loaded_at_utc)
    except Exception as exc:
        sys.stderr.write(f"WARNING: vendor email queue fetch failed: {exc}\n")
        return []


def fetch_swlist_snapshots_safe(email_api_url, api_key, synced_utc):
    try:
        return fetch_swlist_snapshots(email_api_url, api_key, synced_utc)
    except Exception as exc:
        sys.stderr.write(f"WARNING: swlist snapshot sync skipped: {exc}\n")
        return {
            "available": False,
            "inventory_present": False,
            "outages_present": False,
            "inventory": [],
            "outages": [],
        }


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--backfill-days", type=int, default=0)
    parser.add_argument("--lookback-hours", type=float, default=2.0)
    return parser.parse_args()


def main():
    args = parse_args()
    now_dt = datetime.datetime.now(datetime.timezone.utc)
    loaded_at_utc = iso_utc(now_dt)

    sf_connect_kwargs = build_snowflake_connect_kwargs()
    cts_secrets = load_cts_secrets()

    lookups = build_vco_link_lookups(cts_secrets["VCO_API_TOKEN"])
    windows = build_time_windows(now_dt, args.backfill_days, args.lookback_hours)
    vco_records, vco_pages = fetch_vco_transition_events(
        cts_secrets["VCO_API_TOKEN"],
        windows,
        lookups,
        loaded_at_utc,
    )
    ticket_records = fetch_dataverse_tickets(
        cts_secrets["CTS_TICKET_API_URL"],
        cts_secrets["CTS_TICKET_API_KEY"],
        loaded_at_utc,
    )
    dismissal_records = fetch_operator_dismissals(
        cts_secrets["CTS_EMAIL_API_URL"],
        cts_secrets["CTS_TICKET_API_KEY"],
        loaded_at_utc,
    )
    email_queue_records = fetch_vendor_email_queue_safe(
        cts_secrets["CTS_EMAIL_API_URL"],
        cts_secrets["CTS_TICKET_API_KEY"],
        loaded_at_utc,
    )
    swlist_result = fetch_swlist_snapshots_safe(
        cts_secrets["CTS_EMAIL_API_URL"],
        cts_secrets["CTS_TICKET_API_KEY"],
        loaded_at_utc,
    )
    circuit_inv_records = swlist_result["inventory"]
    sw_outage_records = swlist_result["outages"]

    snowflake_connector = importlib.import_module("snowflake.connector")
    conn = snowflake_connector.connect(**sf_connect_kwargs)
    cur = conn.cursor()
    try:
        cur.execute(DROP_VCO_MESSAGE_COL_SQL)
        cur.execute(HAS_DUPLICATE_OR_NULL_VCO_EVENTS_SQL)
        dup_row = cur.fetchone()
        needs_vco_dedup = bool(dup_row and (dup_row[0] or 0) > 0)
        if needs_vco_dedup:
            cur.execute(ENSURE_VCO_EVENTS_DEDUP_TEMP_SQL)
            cur.execute("BEGIN TRANSACTION")
            try:
                cur.execute(BACKFILL_LEGACY_VCO_EVENT_ID_SQL)
                cur.execute(DEDUPE_VCO_EVENTS_SQL)
                cur.execute(REPLACE_VCO_EVENTS_FROM_DEDUP_SQL)
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise
        resolved_vco_records = [
            rec for rec in vco_records
            if (clean_str(rec.get("interface")) or "UNKNOWN").upper() != "UNKNOWN"
            and clean_str(rec.get("logical_id"))
        ]
        if resolved_vco_records:
            execute_json_batches(cur, DELETE_SUPERSEDED_UNKNOWN_VCO_EVENTS_SQL, resolved_vco_records, batch_size=3000)
            execute_json_batches(cur, UPGRADE_UNKNOWN_VCO_EVENTS_SQL, resolved_vco_records, batch_size=3000)
        execute_json_batches(cur, MERGE_VCO_EVENTS_SQL, vco_records, batch_size=3000)
        cur.execute(PRUNE_VCO_EVENTS_SQL)
        pruned_rows = cur.rowcount or 0
        execute_json_batches(cur, MERGE_DATAVERSE_TICKETS_SQL, ticket_records, batch_size=3000)
        execute_json_batches(cur, MERGE_DISMISSALS_SQL, dismissal_records, batch_size=200)
        try:
            cur.execute(ENSURE_VENDOR_EMAIL_QUEUE_SQL)
            if email_queue_records:
                execute_json_batches(cur, MERGE_VENDOR_EMAIL_QUEUE_SQL, email_queue_records, batch_size=200)
            cur.execute(PRUNE_VENDOR_EMAIL_QUEUE_SQL)
        except Exception as exc:
            sys.stderr.write(f"WARNING: vendor email queue write failed: {exc}\n")
        if swlist_result["available"] and swlist_result["inventory_present"]:
            try:
                replace_snapshot_table(
                    cur,
                    MERGE_CIRCUIT_INV_INVENTORY_SQL,
                    PRUNE_STALE_CIRCUIT_INV_INVENTORY_SQL,
                    circuit_inv_records,
                    loaded_at_utc,
                    batch_size=1000,
                    min_rows=MIN_CIRCUIT_INV_INVENTORY_ROWS,
                )
            except Exception as exc:
                sys.stderr.write(f"WARNING: circuit_inv inventory snapshot write failed: {exc}\n")
        try:
            cur.execute(ENRICH_CIRCUIT_INV_INVENTORY_FROM_AERO_SQL, (loaded_at_utc,))
        except Exception as exc:
            sys.stderr.write(f"WARNING: aero circuit inventory enrichment failed: {exc}\n")
        if swlist_result["available"] and swlist_result["outages_present"]:
            try:
                replace_snapshot_table(
                    cur,
                    MERGE_SW_COLLECTOR_OUTAGES_SQL,
                    PRUNE_STALE_SW_COLLECTOR_OUTAGES_SQL,
                    sw_outage_records,
                    loaded_at_utc,
                    batch_size=500,
                    allow_empty_clear=True,
                    clear_sql=CLEAR_SW_COLLECTOR_OUTAGES_SQL,
                )
            except Exception as exc:
                sys.stderr.write(f"WARNING: collector outages snapshot write failed: {exc}\n")

        cur.execute("SELECT COUNT(*) FROM NETOPS_DB.TELEMETRY_STG.VCO_LINK_TRANSITION_EVENTS")
        tbl_vco = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM NETOPS_DB.TELEMETRY_STG.NETOPS_CRM_CARRIER_TICKETS")
        tbl_dv = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM NETOPS_DB.TELEMETRY_STG.MC_OPERATOR_DISMISSALS")
        tbl_dis = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM NETOPS_DB.TELEMETRY_STG.NETOPS_CIRCUIT_INVENTORY")
        tbl_nmt = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM NETOPS_DB.TELEMETRY_STG.NETOPS_NMS_COLLECTOR_OUTAGES")
        tbl_swo = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM NETOPS_DB.TELEMETRY_STG.MC_VENDOR_EMAIL_QUEUE")
        tbl_veq = cur.fetchone()[0]

        cur.execute("SELECT COUNT(*) FROM NETOPS_DB.TELEMETRY_STG.V_NETOPS_LINK_TRANSITIONS_7D")
        vw_vco = cur.fetchone()[0]
        cur.execute(
            "SELECT COUNT(*), COUNT_IF(IS_ACTIVE) "
            "FROM NETOPS_DB.TELEMETRY_STG.V_NETOPS_CRM_CARRIER_TICKETS"
        )
        vw_dv_total, vw_dv_active = cur.fetchone()
        cur.execute("SELECT COUNT(*) FROM NETOPS_DB.TELEMETRY_STG.V_NETOPS_CTS_DISMISSALS")
        vw_dis = cur.fetchone()[0]
    finally:
        cur.close()
        conn.close()

    print(json.dumps({
        "mode": f"backfill_{args.backfill_days}d" if args.backfill_days > 0 else f"lookback_{args.lookback_hours}h",
        "windows": len(windows),
        "vco_pages": vco_pages,
        "fetched_vco_events": len(vco_records),
        "fetched_dataverse_tickets": len(ticket_records),
        "fetched_dismissals": len(dismissal_records),
        "fetched_vendor_emails": len(email_queue_records),
        "fetched_circuit_inv_inventory": len(circuit_inv_records),
        "fetched_sw_collector_outages": len(sw_outage_records),
        "pruned_vco_events": pruned_rows,
        "tables": {
            "VCO_LINK_TRANSITION_EVENTS": tbl_vco,
            "NETOPS_CRM_CARRIER_TICKETS": tbl_dv,
            "MC_OPERATOR_DISMISSALS": tbl_dis,
            "NETOPS_CIRCUIT_INVENTORY": tbl_nmt,
            "NETOPS_NMS_COLLECTOR_OUTAGES": tbl_swo,
            "MC_VENDOR_EMAIL_QUEUE": tbl_veq,
        },
        "views": {
            "V_NETOPS_LINK_TRANSITIONS_7D": vw_vco,
            "V_NETOPS_CRM_CARRIER_TICKETS": vw_dv_total,
            "V_NETOPS_CRM_CARRIER_TICKETS_ACTIVE": vw_dv_active,
            "V_NETOPS_CTS_DISMISSALS": vw_dis,
        },
        "loaded_at_utc": loaded_at_utc,
    }))


if __name__ == "__main__":
    main()
