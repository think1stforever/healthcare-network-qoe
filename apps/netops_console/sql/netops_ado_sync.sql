-- ============================================================================
-- Network Operations ADO Work Item Sync (15-Minute Task)
-- Prerequisites (must be provisioned before running this script):
--   - Roles: PLATFORM_APPS_ADMIN_ROLE (grants secret access) and
--     NETOPS_INFRA_ROLE (target role for table/procedure grants)
--   - Secret: NETOPS_DB.APP_CONFIG.ADO_AUTHENTICATION_SECRET
--   - External Access Integration: NETOPS_ADO_ACCESS_INT
-- Task is created SUSPENDED; resume explicitly after configuring the ADO
-- secret and external access integration (matching db/qoe_live_vnext/04_tasks_dag.sql).
-- ============================================================================

USE ROLE PLATFORM_APPS_ADMIN_ROLE;
GRANT USAGE ON DATABASE NETOPS_DB TO ROLE NETOPS_ADMIN_ROLE;
GRANT USAGE ON SCHEMA NETOPS_DB.APP_CONFIG TO ROLE NETOPS_ADMIN_ROLE;
GRANT READ ON SECRET NETOPS_DB.APP_CONFIG.ADO_AUTHENTICATION_SECRET TO ROLE NETOPS_ADMIN_ROLE;
GRANT USAGE ON SECRET NETOPS_DB.APP_CONFIG.ADO_AUTHENTICATION_SECRET TO ROLE NETOPS_ADMIN_ROLE;

USE ROLE NETOPS_ADMIN_ROLE;
USE WAREHOUSE NETOPS_WH_S;

CREATE TABLE IF NOT EXISTS NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED (
    WORK_ITEM_ID NUMBER PRIMARY KEY,
    WORK_ITEM_TYPE VARCHAR,
    AREA_PATH VARCHAR,
    TEAM_SHORT VARCHAR,
    STATE VARCHAR,
    IS_OPEN BOOLEAN,
    CATEGORY VARCHAR,
    TITLE VARCHAR,
    ASSIGNED_TO VARCHAR,
    ACKNOWLEDGED_BY VARCHAR,
    TAGS VARCHAR,
    DESCRIPTION_TEXT VARCHAR,
    PARSED_SITE_CODE VARCHAR,
    PARSED_CIRCUIT_ID VARCHAR,
    INCIDENT_NUMBER VARCHAR,
    VENDOR VARCHAR,
    VENDOR_TICKET VARCHAR,
    LCON_NAME VARCHAR,
    LCON_PHONE VARCHAR,
    EXECUTION_STATUS VARCHAR,
    DISCONNECT_DATE VARCHAR,
    CIRCUIT_INV_URL VARCHAR,
    LATEST_COMMENT_AUTHOR VARCHAR,
    LATEST_COMMENT_TEXT VARCHAR,
    CHANGED_UTC VARCHAR,
    LOADED_AT_UTC VARCHAR
);

GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED TO ROLE NETOPS_ENG_ROLE;
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED TO ROLE NETOPS_ADMIN_ROLE;
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED TO ROLE NETOPS_INFRA_ROLE;

CREATE OR REPLACE PROCEDURE NETOPS_DB.TELEMETRY_STG.SP_MC_SYNC_ADO_15M()
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.10'
PACKAGES = ('snowflake-snowpark-python', 'requests')
HANDLER = 'sync_ado'
EXTERNAL_ACCESS_INTEGRATIONS = (NETOPS_ADO_ACCESS_INT)
SECRETS = ('cred' = NETOPS_DB.APP_CONFIG.ADO_AUTHENTICATION_SECRET)
EXECUTE AS OWNER
AS
$$
import base64
import datetime
import html
import json
import re
import requests
import _snowflake

TARGET_AREAS = (
    ("YOUR_PROJECT\\Services\\WAN_Engineering", "WAN"),
    ("YOUR_PROJECT\\Services\\NetOps", "MC"),
    ("YOUR_PROJECT\\Services\\Carrier_Management", "CARRIER"),
    ("YOUR_PROJECT\\Services\\Field_Operations", "FIELD"),
)

CLOSED_STATES = {"closed", "done", "removed", "resolved", "canceled", "cancelled", "completed"}
HTML_TAG_RE = re.compile(r"<[^>]+>")
WS_RE = re.compile(r"\s+")
INC_RE = re.compile(r"\bINC\d{7,}\b", re.IGNORECASE)
ENGAGE_VENDOR_RE = re.compile(r"Engage[ \t]+Vendor[ \t]*:[ \t]*([^\r\n|]+)", re.IGNORECASE)
CARRIER_INLINE_RE = re.compile(
    r"(?:^|[\r\n|])[ \t]*(?:Carrier|Vendor|ISP|Provider)[ \t]*:[ \t]*([^\r\n<|]+)",
    re.IGNORECASE,
)
# Illustrative vendor/carrier keyword list — customize for your contracted ISPs.
VENDOR_TICKET_RE = re.compile(
    r"(?:vendor|carrier|provider|isp|lumen|frontier|att|at&t|charter|spectrum|comcast|verizon|cox|windstream)[ \t]*(?:ticket|case|ref)"
    r"(?:[ \t]*(?:number|num|no|id|#))?[ \t]*[:#-][ \t]*"
    r"((?:(?![ \t]+(?:vendor|carrier|provider|isp)[ \t]*(?:ticket|case|ref)"
    r"(?:[ \t]*(?:number|num|no|id|#))?[ \t]*[:#-])[^\r\n|;,<])+)",
    re.IGNORECASE | re.ASCII,
)
# Illustrative generic carrier ticket-number formats — customize to your carriers' ticket formats.
CARRIER_TICKET_FORMAT_PATTERNS = (
    re.compile(r"\b(?:TT|TKT|CASE|SR)-?\d{6,14}\b", re.IGNORECASE | re.ASCII),
    re.compile(r"\b[A-Z]{2,4}-\d{6,12}\b", re.IGNORECASE | re.ASCII),
)
VENDOR_TICKET_PLACEHOLDERS = frozenset({
    "none", "null", "n/a", "na", "pending", "tbd", "not", "unknown", "awaiting", "provided",
})


VENDOR_TICKET_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/#-]{3,29}$", re.ASCII)


def is_valid_vendor_ticket_token(token):
    cleaned = str(token or "").strip()
    if not cleaned or " " in cleaned:
        return False
    if cleaned.lower() in VENDOR_TICKET_PLACEHOLDERS:
        return False
    if not VENDOR_TICKET_TOKEN_RE.fullmatch(cleaned):
        return False
    return any(ch.isdigit() for ch in cleaned)
TARGET_DATE_RE = re.compile(
    r"(?:Disconnect(?:\s+Date)?|Target(?:\s+Disconnect)?\s+Date|Decom(?:\s+Date)?|Cutover\s+Date)"
    r"\s*[:\-]?\s*(\d{4}-\d{2}-\d{2}|\d{1,2}/\d{1,2}/\d{2,4}|(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\s+\d{1,2}(?:,\s*\d{4})?)",
    re.IGNORECASE,
)
SITE_CODE_RE = re.compile(r"\b([A-Z]{2}[A-Z0-9]{5})\b")
SITE_CODE_CANDIDATE_RE = re.compile(r"\b([A-Z]{2}[A-Z0-9]{5})(?:[A-Z0-9]{1,3})?\b")
COMMON_7LETTER_NON_SITE_WORDS = frozenset({
    "ACCOUNT", "ADDRESS", "ALREADY", "ANOTHER", "ANYBODY", "APPROVE", "ARCHIVE",
    "ARRANGE", "ARTICLE", "ASSUMED", "ATTEMPT", "AVERAGE", "BACKLOG", "BALANCE",
    "BANKING", "BATTERY", "BECAUSE", "BEDROOM", "BENEFIT", "BETWEEN", "BILLING",
    "BLANKET", "BLOCKED", "BOOKING", "BROTHER", "BROUGHT", "BROWSER", "BUILDER",
    "CABINET", "CALLING", "CAPABLE", "CAPITAL", "CAPTAIN", "CAPTURE", "CAREFUL",
    "CARRIER", "CATALOG", "CAUTION", "CENTRAL", "CENTURY", "CERTAIN", "CHAMBER",
    "CHANGED", "CHANNEL", "CHAPTER", "CHARGED", "CHARTER", "CHECKED", "CIRCUIT",
    "CLEANUP", "CLEARED", "CLIMATE", "CLOSING", "CLUSTER", "COLLECT", "COLLEGE",
    "COMBINE", "COMFORT", "COMMAND", "COMMENT", "COMPACT", "COMPANY", "COMPARE",
    "COMPETE", "COMPLEX", "CONCEPT", "CONCERN", "CONFIRM", "CONNECT", "CONSENT",
    "CONSIST", "CONTACT", "CONTAIN", "CONTENT", "CONTEXT", "CONTROL", "CONVERT",
    "COOKING", "CORRECT", "COUNCIL", "COUNTER", "COUNTRY", "COVERED", "CREATED",
    "CREATOR", "CURRENT", "CUTOVER", "DEALING", "DECIDED", "DECLARE", "DEFAULT",
    "DEFENSE", "DEFICIT", "DELIVER", "DENSITY", "DEPOSIT", "DESKTOP", "DESPITE",
    "DESTROY", "DETAILS", "DEVELOP", "DEVICES", "DEVOTED", "DIGITAL", "DISABLE",
    "DISCUSS", "DISEASE", "DISPLAY", "DISPUTE", "DISTANT", "DIVERSE", "DIVIDED",
    "DRAWING", "DRIVING", "DROPPED", "DYNAMIC", "EASTERN", "ECONOMY", "EDITION",
    "ELDERLY", "ELEMENT", "ENABLED", "ENDLESS", "ENGAGED", "ENHANCE", "ENQUIRE",
    "ENSURED", "EQUALLY", "EVENING", "EVIDENT", "EXACTLY", "EXAMINE", "EXAMPLE",
    "EXCITED", "EXCLUDE", "EXECUTE", "EXHIBIT", "EXPLAIN", "EXPLORE", "EXPRESS",
    "EXTREME", "FACTORY", "FACULTY", "FAILING", "FAILURE", "FASHION", "FEATURE",
    "FEDERAL", "FEELING", "FICTION", "FIFTEEN", "FILLING", "FINANCE", "FINDING",
    "FISHING", "FITNESS", "FOREIGN", "FOREVER", "FORMULA", "FORTUNE", "FORWARD",
    "FOUNDED", "FREEDOM", "FURTHER", "GALLERY", "GATEWAY", "GENERAL", "GENETIC",
    "GENUINE", "GETTING", "GREATER", "GROWING", "HABITAT", "HANDING", "HANGING",
    "HAPPENS", "HEADING", "HEALTHY", "HEARING", "HEAVILY", "HELPFUL", "HELPING",
    "HERSELF", "HIGHWAY", "HIMSELF", "HISTORY", "HOLDING", "HOLIDAY", "HOSTING",
    "HOUSING", "HOWEVER", "HUNDRED", "HUSBAND", "ILLEGAL", "ILLNESS", "IMAGINE",
    "IMAGING", "IMPROVE", "INBOUND", "INCLUDE", "INDEXED", "INITIAL", "INQUIRY",
    "INSIGHT", "INSTALL", "INSTANT", "INSTEAD", "INTENSE", "INTERIM", "INVOLVE",
    "ISSUING", "JOINING", "JOURNAL", "JOURNEY", "JUSTICE", "KEEPING", "KILLING",
    "KINGDOM", "KITCHEN", "KNOWING", "LANDING", "LARGELY", "LASTING", "LEADING",
    "LEARNED", "LEASING", "LEAVING", "LEISURE", "LIBERAL", "LIBERTY", "LIBRARY",
    "LICENSE", "LIMITED", "LINKING", "LISTING", "LOADING", "LOCATED", "LOGGING",
    "LOGICAL", "LOOKING", "MACHINE", "MAILING", "MANAGED", "MANAGER", "MAPPING",
    "MARRIED", "MASSIVE", "MAXIMUM", "MEANING", "MEASURE", "MEDICAL", "MEETING",
    "MENTION", "MESSAGE", "MILLION", "MINERAL", "MINIMAL", "MINIMUM", "MIRACLE",
    "MISSING", "MISSION", "MISTAKE", "MIXTURE", "MONITOR", "MONTHLY", "MORNING",
    "MUSICAL", "MYSTERY", "NATURAL", "NEITHER", "NERVOUS", "NETWORK", "NEUTRAL",
    "NOTABLE", "NOTHING", "NOWHERE", "NUCLEAR", "NURSING", "OBVIOUS", "OFFENSE",
    "OFFICER", "OFFLINE", "ONGOING", "OPENING", "OPERATE", "OPINION", "OPTICAL",
    "ORDERED", "ORGANIC", "OUTCOME", "OUTDOOR", "OUTLINE", "OUTLOOK", "OUTSIDE",
    "OVERALL", "PACKAGE", "PACKETS", "PAINTED", "PARKING", "PARTIAL", "PARTNER",
    "PASSAGE", "PASSING", "PASSION", "PASSIVE", "PATIENT", "PATTERN", "PAYABLE",
    "PAYMENT", "PENALTY", "PENDING", "PENSION", "PERCENT", "PERFECT", "PERFORM",
    "PERHAPS", "PERMITS", "PHOENIX", "PICKING", "PICTURE", "PIONEER", "PLASTIC",
    "PLAYING", "PLEASED", "POINTED", "POPULAR", "PORTION", "POVERTY", "PRECISE",
    "PREDICT", "PREMIER", "PREMIUM", "PREPARE", "PRESENT", "PREVENT", "PRIMARY",
    "PRINTER", "PRIVACY", "PRIVATE", "PROBLEM", "PROCEED", "PROCESS", "PRODUCE",
    "PRODUCT", "PROFILE", "PROGRAM", "PROJECT", "PROMISE", "PROMOTE", "PROTECT",
    "PROTEIN", "PROTEST", "PROVIDE", "PUBLISH", "PURPOSE", "PUSHING", "PUTTING",
    "QUALIFY", "QUALITY", "QUARTER", "RADICAL", "RAILWAY", "READILY", "READING",
    "REALITY", "REALIZE", "RECEIPT", "RECEIVE", "RECOVER", "REFLECT", "REFRESH",
    "REGULAR", "RELATED", "RELEASE", "REMAINS", "REMOVAL", "REMOVED", "REPLACE",
    "REPLIED", "REPORTS", "REQUEST", "REQUIRE", "RESERVE", "RESOLVE", "RESPECT",
    "RESPOND", "RESTORE", "RETIRED", "RETURNS", "REVENUE", "REVERSE", "REVIEWS",
    "ROUTINE", "RUNNING", "SATISFY", "SCIENCE", "SCRATCH", "SCREENS", "SECTION",
    "SEGMENT", "SELLING", "SENDING", "SERIOUS", "SERVERS", "SERVICE", "SERVING",
    "SESSION", "SETTING", "SEVENTH", "SEVERAL", "SHORTLY", "SHOWING", "SHUTTLE",
    "SIGNALS", "SILENCE", "SIMILAR", "SITTING", "SIXTEEN", "SKILLED", "SMOKING",
    "SOCIETY", "SOMEHOW", "SOMEONE", "SPEAKER", "SPECIAL", "SPECIES", "SPONSOR",
    "STATION", "STORAGE", "STRANGE", "STRETCH", "STUDENT", "STUDIED", "SUBJECT",
    "SUCCEED", "SUCCESS", "SUGGEST", "SUMMARY", "SUPPORT", "SUPPOSE", "SUPREME",
    "SURFACE", "SURGERY", "SURPLUS", "SURVIVE", "SUSPECT", "SUSTAIN", "SYSTEMS",
    "TACKLED", "TALKING", "TEACHER", "TELECOM", "TELLING", "TENSION", "TESTING",
    "THEATRE", "THERAPY", "THEREBY", "THOUGHT", "THROUGH", "TICKETS", "TONIGHT",
    "TOTALLY", "TOUCHED", "TOWARDS", "TRAFFIC", "TRAINED", "TRANSIT", "TREATED",
    "TROUBLE", "TURNING", "TYPICAL", "UNIFORM", "UNKNOWN", "UNUSUAL", "UPDATES",
    "UPGRADE", "UTILITY", "VARIETY", "VARIOUS", "VEHICLE", "VENDORS", "VENTURE",
    "VERSION", "VETERAN", "VICTORY", "VIEWING", "VILLAGE", "VIOLENT", "VIRTUAL",
    "VISIBLE", "WAITING", "WALKING", "WANTING", "WARNING", "WARRANT", "WEATHER",
    "WEBSITE", "WEDDING", "WEEKEND", "WELCOME", "WELFARE", "WESTERN", "WHEREAS",
    "WHEREBY", "WHETHER", "WILLING", "WINNING", "WITHOUT", "WITNESS", "WORKING",
    "WRITING", "WRITTEN",
})

VALID_SITE_CODES_SQL_CORE = """
SELECT DISTINCT UPPER(TRIM(SITE_CODE)) AS SITE_CODE
FROM (
    SELECT PHYSICAL_SITE_CODE AS SITE_CODE
    FROM NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_MAPPING
    WHERE NULLIF(TRIM(PHYSICAL_SITE_CODE), '') IS NOT NULL
    UNION ALL
    SELECT SOURCE_CODE AS SITE_CODE
    FROM NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_MAPPING
    WHERE NULLIF(TRIM(SOURCE_CODE), '') IS NOT NULL
    UNION ALL
    SELECT SPLIT_PART(ENTITY_ID, ':', 2) AS SITE_CODE
    FROM NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_MAPPING
    WHERE ENTITY_ID LIKE '%:%'
    UNION ALL
    SELECT EXTRACTED_SITE_CODE AS SITE_CODE
    FROM NETOPS_DB.TELEMETRY_STG.QOE_DIM_SDWAN_EDGE_CURRENT
    WHERE NULLIF(TRIM(EXTRACTED_SITE_CODE), '') IS NOT NULL
)
WHERE NULLIF(TRIM(SITE_CODE), '') IS NOT NULL
"""

VALID_SITE_CODES_SQL_MASTER = """
SELECT DISTINCT UPPER(TRIM(SITE_CODE)) AS SITE_CODE
FROM (
    SELECT SITE_CODE
    FROM NETOPS_DB.TOPOLOGY.FACILITY_MASTER
    WHERE SITE_STATUS = 'Active'
      AND NOT COALESCE(SITE_IS_DELETED, FALSE)
      AND NULLIF(TRIM(SITE_CODE), '') IS NOT NULL
    UNION ALL
    SELECT a.VALUE::VARCHAR AS SITE_CODE
    FROM NETOPS_DB.TOPOLOGY.FACILITY_MASTER g,
         LATERAL FLATTEN(INPUT => g.SITE_PREVIOUS_CODES_PAYLOAD, OUTER => FALSE) a
    WHERE g.SITE_STATUS = 'Active'
      AND NOT COALESCE(g.SITE_IS_DELETED, FALSE)
      AND NULLIF(TRIM(a.VALUE::VARCHAR), '') IS NOT NULL
)
WHERE NULLIF(TRIM(SITE_CODE), '') IS NOT NULL
"""
CIRCUIT_INV_RE = re.compile(r"https?://[^\s\"'<>]*circuit_inv[^\s\"'<>]*", re.IGNORECASE)
PHONE_RE = re.compile(r"(?:\+?1[-.\s]?)?(?:\(\d{3}\)|\d{3})[-.\s]?\d{3}[-.\s]?\d{4}")
CARRIER_CIRCUIT_RE = re.compile(
    r"\b(?:"
    r"\d{2}\.[A-Z0-9]{4}\.\d{5,8}\.[A-Z0-9.]{2,12}"
    r"|[A-Z]{2}/[A-Z0-9]{4}/\d{5,8}/[A-Z]{2,5}"
    r"|BWAN/[A-Z0-9/_-]{5,30}"
    r"|KIT\d{6,12}"
    r"|8901\d{14,18}"
    r")\b",
    re.IGNORECASE,
)

BATCH_FIELDS = [
    "System.Id",
    "System.Description",
    "Custom.ExternalTicketID",
]

MERGE_BATCH_SQL = """
MERGE INTO NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED T
USING (
    SELECT
        F.VALUE:work_item_id::NUMBER AS WORK_ITEM_ID,
        F.VALUE:work_item_type::VARCHAR AS WORK_ITEM_TYPE,
        F.VALUE:area_path::VARCHAR AS AREA_PATH,
        F.VALUE:team_short::VARCHAR AS TEAM_SHORT,
        F.VALUE:state::VARCHAR AS STATE,
        F.VALUE:is_open::BOOLEAN AS IS_OPEN,
        F.VALUE:category::VARCHAR AS CATEGORY,
        F.VALUE:title::VARCHAR AS TITLE,
        F.VALUE:assigned_to::VARCHAR AS ASSIGNED_TO,
        F.VALUE:acknowledged_by::VARCHAR AS ACKNOWLEDGED_BY,
        F.VALUE:tags::VARCHAR AS TAGS,
        F.VALUE:description_fetched::BOOLEAN AS DESCRIPTION_FETCHED,
        F.VALUE:description_text::VARCHAR AS DESCRIPTION_TEXT,
        F.VALUE:parsed_site_code::VARCHAR AS PARSED_SITE_CODE,
        F.VALUE:parsed_circuit_id::VARCHAR AS PARSED_CIRCUIT_ID,
        F.VALUE:incident_number::VARCHAR AS INCIDENT_NUMBER,
        F.VALUE:vendor::VARCHAR AS VENDOR,
        F.VALUE:vendor_ticket::VARCHAR AS VENDOR_TICKET,
        F.VALUE:lcon_name::VARCHAR AS LCON_NAME,
        F.VALUE:lcon_phone::VARCHAR AS LCON_PHONE,
        F.VALUE:execution_status::VARCHAR AS EXECUTION_STATUS,
        F.VALUE:disconnect_date::VARCHAR AS DISCONNECT_DATE,
        F.VALUE:circuit_inv_url::VARCHAR AS CIRCUIT_INV_URL,
        F.VALUE:latest_comment_text::VARCHAR AS LATEST_COMMENT_TEXT,
        F.VALUE:changed_utc::VARCHAR AS CHANGED_UTC,
        F.VALUE:loaded_at_utc::VARCHAR AS LOADED_AT_UTC
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?))) F
    QUALIFY ROW_NUMBER() OVER (PARTITION BY WORK_ITEM_ID ORDER BY CHANGED_UTC DESC NULLS LAST) = 1
) S
ON T.WORK_ITEM_ID = S.WORK_ITEM_ID
WHEN MATCHED THEN UPDATE SET
    T.WORK_ITEM_TYPE = S.WORK_ITEM_TYPE,
    T.AREA_PATH = S.AREA_PATH,
    T.TEAM_SHORT = S.TEAM_SHORT,
    T.STATE = S.STATE,
    T.IS_OPEN = S.IS_OPEN,
    T.CATEGORY = S.CATEGORY,
    T.TITLE = S.TITLE,
    T.ASSIGNED_TO = COALESCE(NULLIF(S.ASSIGNED_TO, ''), T.ASSIGNED_TO),
    T.ACKNOWLEDGED_BY = COALESCE(NULLIF(S.ACKNOWLEDGED_BY, ''), T.ACKNOWLEDGED_BY),
    T.TAGS = S.TAGS,
    T.DESCRIPTION_TEXT = CASE
        WHEN S.DESCRIPTION_FETCHED THEN COALESCE(S.DESCRIPTION_TEXT, '')
        ELSE T.DESCRIPTION_TEXT
    END,
    T.PARSED_SITE_CODE = NULLIF(S.PARSED_SITE_CODE, ''),
    T.PARSED_CIRCUIT_ID = COALESCE(NULLIF(S.PARSED_CIRCUIT_ID, ''), T.PARSED_CIRCUIT_ID),
    T.INCIDENT_NUMBER = COALESCE(NULLIF(S.INCIDENT_NUMBER, ''), T.INCIDENT_NUMBER),
    T.VENDOR = COALESCE(NULLIF(S.VENDOR, ''), T.VENDOR),
    T.VENDOR_TICKET = COALESCE(NULLIF(S.VENDOR_TICKET, ''), T.VENDOR_TICKET),
    T.LCON_NAME = COALESCE(NULLIF(S.LCON_NAME, ''), T.LCON_NAME),
    T.LCON_PHONE = COALESCE(NULLIF(S.LCON_PHONE, ''), T.LCON_PHONE),
    T.EXECUTION_STATUS = COALESCE(NULLIF(S.EXECUTION_STATUS, ''), T.EXECUTION_STATUS),
    T.DISCONNECT_DATE = COALESCE(NULLIF(S.DISCONNECT_DATE, ''), T.DISCONNECT_DATE),
    T.CIRCUIT_INV_URL = COALESCE(NULLIF(S.CIRCUIT_INV_URL, ''), T.CIRCUIT_INV_URL),
    T.LATEST_COMMENT_AUTHOR = CASE
        WHEN NULLIF(S.LATEST_COMMENT_TEXT, '') IS NOT NULL
            AND (
                NULLIF(T.LATEST_COMMENT_TEXT, '') IS NULL
                OR COALESCE(S.CHANGED_UTC, '') > COALESCE(T.CHANGED_UTC, '')
            ) THEN NULL
        ELSE T.LATEST_COMMENT_AUTHOR
    END,
    T.LATEST_COMMENT_TEXT = CASE
        WHEN NULLIF(S.LATEST_COMMENT_TEXT, '') IS NOT NULL
            AND (
                NULLIF(T.LATEST_COMMENT_TEXT, '') IS NULL
                OR COALESCE(S.CHANGED_UTC, '') > COALESCE(T.CHANGED_UTC, '')
            ) THEN S.LATEST_COMMENT_TEXT
        ELSE T.LATEST_COMMENT_TEXT
    END,
    T.CHANGED_UTC = S.CHANGED_UTC,
    T.LOADED_AT_UTC = S.LOADED_AT_UTC
WHEN NOT MATCHED THEN INSERT (
    WORK_ITEM_ID, WORK_ITEM_TYPE, AREA_PATH, TEAM_SHORT, STATE, IS_OPEN,
    CATEGORY, TITLE, ASSIGNED_TO, ACKNOWLEDGED_BY, TAGS, DESCRIPTION_TEXT,
    PARSED_SITE_CODE, PARSED_CIRCUIT_ID, INCIDENT_NUMBER, VENDOR, VENDOR_TICKET,
    LCON_NAME, LCON_PHONE, EXECUTION_STATUS, DISCONNECT_DATE, CIRCUIT_INV_URL,
    LATEST_COMMENT_TEXT, CHANGED_UTC, LOADED_AT_UTC
) VALUES (
    S.WORK_ITEM_ID, S.WORK_ITEM_TYPE, S.AREA_PATH, S.TEAM_SHORT, S.STATE, S.IS_OPEN,
    S.CATEGORY, S.TITLE, S.ASSIGNED_TO, S.ACKNOWLEDGED_BY, S.TAGS, S.DESCRIPTION_TEXT,
    S.PARSED_SITE_CODE, S.PARSED_CIRCUIT_ID, S.INCIDENT_NUMBER, S.VENDOR, S.VENDOR_TICKET,
    S.LCON_NAME, S.LCON_PHONE, S.EXECUTION_STATUS, S.DISCONNECT_DATE, S.CIRCUIT_INV_URL,
    S.LATEST_COMMENT_TEXT, S.CHANGED_UTC, S.LOADED_AT_UTC
)
"""


def clean_html(raw_html):
    if not raw_html:
        return ""
    text = re.sub(r"(?i)<(?:br|/p|/div|/li|/tr|/h[1-6])[^>]*>", "\n", raw_html)
    text = HTML_TAG_RE.sub(" ", text)
    text = html.unescape(text)
    lines = [WS_RE.sub(" ", line).strip() for line in text.splitlines()]
    return "\n".join(line for line in lines if line)


def team_short_for(area_path):
    ap = area_path or ""
    for prefix, short in TARGET_AREAS:
        if ap == prefix or ap.startswith(prefix + "\\"):
            return short
    return "OTHER"


def classify_category(title, tags, area_short, incident_number=None):
    text = f"{title or ''} {tags or ''}".lower()
    if any(k in text for k in ("decom", "disconnect", "cancellation", "cancel circuit", "terminate circuit", "remove circuit")):
        return "DECOMMISSION"
    if any(k in text for k in ("outage", "down", "degraded", "packet loss", "latency", "inc", "flap", "failover", "isp issue", "carrier ticket", "engage vendor")):
        return "OUTAGE_TICKET"
    if area_short == "MC" and incident_number and INC_RE.search(str(incident_number)):
        return "OUTAGE_TICKET"
    if any(k in text for k in ("new circuit", "order request", "provisioning", "install circuit", "new wan", "circuit order")):
        return "PROVISIONING"
    if any(k in text for k in ("turn-up", "turn up", "turnup", "test & turn", "test and turn", "cutover", "migration", "deploy", "install")):
        return "TEST_AND_TURN_UP"
    if area_short == "CARRIER":
        return "CIRCUIT_ASSET"
    return "SITE_OPS"


def extract_kv(desc_text, labels):
    if not desc_text:
        return None
    for label in labels:
        pattern = re.compile(rf"(?im)^[ \t]*{re.escape(label)}[ \t]*[:\-][ \t]*([^\r\n]+?)[ \t]*$")
        m = pattern.search(desc_text)
        if m:
            val = m.group(1).strip()
            if val and val.lower() not in {"n/a", "na", "none", "tbd", "-"}:
                return val[:250]
    return None


def normalize_valid_site_codes(valid_site_codes):
    if not valid_site_codes:
        return None
    normalized = {
        str(code).strip().upper()
        for code in valid_site_codes
        if code and str(code).strip()
    }
    return normalized or None


def extract_site_code_from_text(text, valid_codes=None):
    if not text:
        return None
    upper_text = str(text).upper()
    if valid_codes:
        for match in SITE_CODE_CANDIDATE_RE.finditer(upper_text):
            cand = match.group(1)
            if cand in valid_codes:
                return cand
        return None
    for cand in SITE_CODE_RE.findall(upper_text):
        if cand not in COMMON_7LETTER_NON_SITE_WORDS:
            return cand
    return None


def resolve_parsed_site_code(kv_value, sources, valid_site_codes=None):
    valid_codes = normalize_valid_site_codes(valid_site_codes)
    if kv_value:
        matched = extract_site_code_from_text(kv_value, valid_codes)
        if matched:
            return matched
    for src in sources:
        matched = extract_site_code_from_text(src, valid_codes)
        if matched:
            return matched
    return None


def load_valid_site_codes(session):
    valid_codes = set()
    errors = []
    for query in (VALID_SITE_CODES_SQL_CORE, VALID_SITE_CODES_SQL_MASTER):
        try:
            for row in session.sql(query).collect():
                if row and row[0]:
                    code = str(row[0]).strip().upper()
                    if code:
                        valid_codes.add(code)
        except Exception as exc:
            errors.append(f"{type(exc).__name__}: {exc}")
            continue
    if not valid_codes:
        detail = "; ".join(errors) if errors else "no rows returned"
        raise RuntimeError(f"Failed to load valid site codes from Snowflake dictionaries: {detail}")
    return valid_codes


def parse_description_fields(title, tags, latest_upd, desc_text, custom_sn, valid_site_codes=None):
    combined = f"{title or ''}\n{tags or ''}\n{latest_upd or ''}\n{desc_text or ''}"

    kv_site = extract_kv(desc_text, ("Site Code", "Site ID", "Site", "Location Code", "Facility Code"))
    parsed_site = resolve_parsed_site_code(
        kv_site,
        (title, tags, latest_upd, desc_text),
        valid_site_codes=valid_site_codes,
    )

    parsed_circuit = extract_kv(
        desc_text,
        (
            "Asset Name/Circuit ID",
            "Circuit ID to be Disconnected",
            "Circuit ID",
            "Carrier Circuit ID",
            "LEC Circuit ID",
            "Circuit",
        ),
    )
    if not parsed_circuit:
        m_cid = CARRIER_CIRCUIT_RE.search(combined)
        parsed_circuit = m_cid.group(0) if m_cid else None

    inc_number = custom_sn
    if not inc_number:
        m_inc = INC_RE.search(combined)
        inc_number = m_inc.group(0).upper() if m_inc else None

    vendor = extract_kv(desc_text, ("Vendor", "Carrier", "ISP", "Service Provider", "Provider"))
    if not vendor and title:
        m_ev = ENGAGE_VENDOR_RE.search(title)
        if m_ev:
            cand = m_ev.group(1).strip()
            if cand and cand.lower() not in {"n/a", "na", "none", "tbd", "-"}:
                vendor = cand[:250]
    if not vendor:
        for src in (latest_upd, desc_text):
            if not src:
                continue
            m_ci = CARRIER_INLINE_RE.search(src)
            if m_ci:
                cand = m_ci.group(1).strip()
                if cand and cand.lower() not in {"n/a", "na", "none", "tbd", "-"}:
                    vendor = cand[:250]
                    break
    vendor_ticket = extract_kv(
        desc_text,
        (
            "Vendor Ticket Number",
            "Carrier Ticket Number",
            "Vendor Ticket",
            "Carrier Ticket",
            "Provider Ticket",
            "ISP Ticket",
            "Carrier Case",
        ),
    )
    if vendor_ticket and not is_valid_vendor_ticket_token(vendor_ticket):
        vendor_ticket = None
    if not vendor_ticket:
        for src in (latest_upd, desc_text, title):
            if not src:
                continue
            for m_vt in VENDOR_TICKET_RE.finditer(src):
                cand = m_vt.group(1).strip().split()[0] if m_vt.group(1).strip() else ""
                if is_valid_vendor_ticket_token(cand) and not cand.upper().startswith(("INC", "CHG", "RITM", "TASK", "PRB")):
                    vendor_ticket = cand[:250]
                    break
            if vendor_ticket:
                break
            for pat in CARRIER_TICKET_FORMAT_PATTERNS:
                m_fmt = pat.search(src)
                if m_fmt:
                    vendor_ticket = m_fmt.group(0).upper()[:250]
                    break
            if vendor_ticket:
                break
    lcon_name = extract_kv(desc_text, ("LCON Name", "Local Contact", "Site Contact", "LCON"))
    lcon_phone = extract_kv(desc_text, ("LCON Phone", "Contact Phone", "Site Phone", "Phone"))
    if not lcon_phone and lcon_name:
        m_ph = PHONE_RE.search(lcon_name)
        if m_ph:
            lcon_phone = m_ph.group(0)
    exec_status = extract_kv(desc_text, ("Execution Status", "Disconnect Status", "Order Status", "Circuit Status"))
    disconnect_date = extract_kv(
        desc_text, ("Disconnect Date", "Target Disconnect Date", "Decom Date", "Cutover Date", "Target Date"),
    )
    if not disconnect_date:
        m_td = TARGET_DATE_RE.search(combined)
        if m_td:
            disconnect_date = m_td.group(1).strip()[:250]
    acked_by = extract_kv(desc_text, ("Acknowledged By", "Acked By", "Owner"))

    m_nm = CIRCUIT_INV_RE.search(combined)
    circuit_inv_url = m_nm.group(0)[:500] if m_nm else None

    return {
        "parsed_site_code": parsed_site,
        "parsed_circuit_id": parsed_circuit,
        "incident_number": inc_number,
        "vendor": vendor,
        "vendor_ticket": vendor_ticket,
        "lcon_name": lcon_name,
        "lcon_phone": lcon_phone,
        "execution_status": exec_status,
        "disconnect_date": disconnect_date,
        "acknowledged_by": acked_by,
        "circuit_inv_url": circuit_inv_url,
    }


def fetch_odata_rows(headers):
    cutoff = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    area_clauses = " or ".join(
        f"contains(Area/AreaPath,'{prefix}')" for prefix, _ in TARGET_AREAS
    )
    closed_clauses = " and ".join(
        f"State ne '{s}'" for s in ("Closed", "Done", "Removed", "Resolved")
    )
    filter_expr = f"({area_clauses}) and (({closed_clauses}) or ChangedDate ge {cutoff})"
    url = (
        "https://analytics.dev.azure.com/YOUR_ORG/YOUR_PROJECT/_odata/v2.0/WorkItems"
        "?$select=WorkItemId,WorkItemType,Title,State,TagNames,ChangedDate,Custom_ORG_ServiceNowID,Custom_LatestUpdate"
        "&$expand=Area($select=AreaPath),AssignedTo($select=UserName)"
        "&$filter=" + requests.utils.quote(filter_expr, safe="()= ,/'\\:")
    )
    rows = []
    next_url = url
    pages = 0
    while next_url and pages < 60:
        resp = requests.get(next_url, headers=headers, timeout=45)
        resp.raise_for_status()
        payload = resp.json()
        rows.extend(payload.get("value", []))
        next_url = payload.get("@odata.nextLink")
        pages += 1
    return rows, pages


def fetch_descriptions_batch(headers, ids):
    desc_map = {}
    if not ids:
        return desc_map, "skipped"
    url = "https://dev.azure.com/YOUR_ORG/YOUR_PROJECT/_apis/wit/workitemsbatch?api-version=7.1"
    chunk_size = 200
    for idx in range(0, len(ids), chunk_size):
        chunk = ids[idx:idx + chunk_size]
        try:
            resp = requests.post(
                url,
                headers=headers,
                json={"ids": chunk, "fields": BATCH_FIELDS},
                timeout=30,
            )
            resp.raise_for_status()
        except Exception as exc:
            return desc_map, f"unavailable:{type(exc).__name__}"
        for wi in resp.json().get("value", []):
            fields = wi.get("fields") or {}
            wid = wi.get("id") or fields.get("System.Id")
            if wid is None:
                continue
            desc_map[int(wid)] = (
                clean_html(fields.get("System.Description") or "")[:8000],
                fields.get("Custom.ExternalTicketID"),
            )
    return desc_map, "ok"


def sync_ado(session):
    cred = _snowflake.get_username_password("cred")
    encoded = base64.b64encode(f"{cred.username}:{cred.password}".encode("utf-8")).decode("utf-8")
    headers = {"Authorization": f"Basic {encoded}", "Accept": "application/json"}
    now_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    odata_rows, pages = fetch_odata_rows(headers)

    existing_rows = session.sql(
        "SELECT WORK_ITEM_ID, CHANGED_UTC, DESCRIPTION_TEXT "
        "FROM NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED"
    ).collect()
    existing_map = {int(r[0]): (r[1] or "", r[2]) for r in existing_rows}

    desc_target_ids = []
    for item in odata_rows:
        wid = item.get("WorkItemId")
        if wid is None:
            continue
        wid_int = int(wid)
        changed_raw = item.get("ChangedDate")
        changed_utc = str(changed_raw) if changed_raw is not None else ""
        prev = existing_map.get(wid_int)
        if prev is None or prev[1] is None or changed_utc > prev[0]:
            desc_target_ids.append(wid_int)

    desc_map, desc_status = fetch_descriptions_batch(headers, desc_target_ids)
    valid_site_codes = load_valid_site_codes(session)

    staged = []
    for item in odata_rows:
        wid = item.get("WorkItemId")
        if wid is None:
            continue
        wid_int = int(wid)
        area_path = (item.get("Area") or {}).get("AreaPath") or ""
        team_short = team_short_for(area_path)
        state = item.get("State") or ""
        is_open = state.strip().lower() not in CLOSED_STATES
        title = item.get("Title") or ""
        tags = item.get("TagNames") or ""
        assigned_to = (item.get("AssignedTo") or {}).get("UserName")
        latest_upd = clean_html(item.get("Custom_LatestUpdate") or "")[:2000] or None
        description_fetched = wid_int in desc_map
        if description_fetched:
            desc_text, batch_sn = desc_map[wid_int]
            parse_desc = desc_text
        else:
            desc_text, batch_sn = None, None
            prev_row = existing_map.get(wid_int)
            parse_desc = (prev_row[1] or "") if prev_row is not None else ""
        custom_sn = item.get("Custom_ORG_ServiceNowID") or batch_sn
        parsed = parse_description_fields(
            title, tags, latest_upd, parse_desc, custom_sn, valid_site_codes=valid_site_codes
        )
        category = classify_category(title, tags, team_short, incident_number=parsed["incident_number"])
        changed_raw = item.get("ChangedDate")
        changed_utc = str(changed_raw) if changed_raw is not None else None
        staged.append({
            "work_item_id": wid_int,
            "work_item_type": item.get("WorkItemType") or "",
            "area_path": area_path,
            "team_short": team_short,
            "state": state,
            "is_open": is_open,
            "category": category,
            "title": title,
            "assigned_to": assigned_to,
            "acknowledged_by": parsed["acknowledged_by"],
            "tags": tags,
            "description_fetched": description_fetched,
            "description_text": desc_text if description_fetched else None,
            "parsed_site_code": parsed["parsed_site_code"],
            "parsed_circuit_id": parsed["parsed_circuit_id"],
            "incident_number": parsed["incident_number"],
            "vendor": parsed["vendor"],
            "vendor_ticket": parsed["vendor_ticket"],
            "lcon_name": parsed["lcon_name"],
            "lcon_phone": parsed["lcon_phone"],
            "execution_status": parsed["execution_status"],
            "disconnect_date": parsed["disconnect_date"],
            "circuit_inv_url": parsed["circuit_inv_url"],
            "latest_comment_text": latest_upd,
            "changed_utc": changed_utc,
            "loaded_at_utc": now_utc,
        })

    batch_size = 500
    for idx in range(0, len(staged), batch_size):
        batch_json = json.dumps(staged[idx:idx + batch_size])
        session.sql(MERGE_BATCH_SQL, params=[batch_json]).collect()

    session.sql("""
        MERGE INTO NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED T
        USING (
            SELECT
                TRY_TO_NUMBER(WORKITEMID) AS WORK_ITEM_ID,
                WORKITEMTYPE AS WORK_ITEM_TYPE,
                AREAPATH AS AREA_PATH,
                CASE
                    WHEN CONTAINS(AREAPATH, 'Network Edge and Authorization') THEN 'WAN'
                    WHEN CONTAINS(AREAPATH, 'NetOps') THEN 'MC'
                    WHEN CONTAINS(AREAPATH, 'Circuit Asset Management') THEN 'CARRIER'
                    WHEN CONTAINS(AREAPATH, 'Site Engineering and Operations') THEN 'FIELD'
                    ELSE 'OTHER'
                END AS TEAM_SHORT,
                STATE,
                NOT (LOWER(COALESCE(STATE, '')) IN ('closed', 'done', 'removed', 'resolved', 'canceled', 'cancelled', 'completed')) AS IS_OPEN,
                TITLE,
                ASSIGNEDTO AS ASSIGNED_TO,
                TAGNAMES AS TAGS,
                LATESTUPDATE AS LATEST_COMMENT_TEXT,
                TO_VARCHAR(CHANGEDDATE, 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS CHANGED_UTC,
                TO_VARCHAR(CURRENT_TIMESTAMP(), 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS LOADED_AT_UTC
            FROM NETOPS_DB.STG_ADO.ADO_WORKITEMS
            WHERE TRY_TO_NUMBER(WORKITEMID) IS NOT NULL
              AND (
                  CONTAINS(AREAPATH, 'Network Edge and Authorization')
                  OR CONTAINS(AREAPATH, 'NetOps')
                  OR CONTAINS(AREAPATH, 'Circuit Asset Management')
                  OR CONTAINS(AREAPATH, 'Site Engineering and Operations')
              )
              AND (
                  NOT (LOWER(COALESCE(STATE, '')) IN ('closed', 'done', 'removed', 'resolved', 'canceled', 'cancelled', 'completed'))
                  OR CHANGEDDATE >= DATEADD('day', -30, CURRENT_TIMESTAMP())
              )
            QUALIFY ROW_NUMBER() OVER (PARTITION BY TRY_TO_NUMBER(WORKITEMID) ORDER BY CHANGEDDATE DESC NULLS LAST) = 1
        ) S
        ON T.WORK_ITEM_ID = S.WORK_ITEM_ID
        WHEN MATCHED AND COALESCE(S.CHANGED_UTC, '') > COALESCE(T.CHANGED_UTC, '') THEN UPDATE SET
            T.WORK_ITEM_TYPE = S.WORK_ITEM_TYPE,
            T.AREA_PATH = S.AREA_PATH,
            T.TEAM_SHORT = S.TEAM_SHORT,
            T.STATE = S.STATE,
            T.IS_OPEN = S.IS_OPEN,
            T.CATEGORY = CASE
                WHEN LOWER(COALESCE(S.TITLE, '') || ' ' || COALESCE(S.TAGS, '')) RLIKE '.*(decom|disconnect|cancellation|cancel circuit|terminate circuit|remove circuit).*' THEN 'DECOMMISSION'
                WHEN LOWER(COALESCE(S.TITLE, '') || ' ' || COALESCE(S.TAGS, '')) RLIKE '.*(outage|down|degraded|packet loss|latency|inc|flap|failover|isp issue|carrier ticket|engage vendor).*' THEN 'OUTAGE_TICKET'
                WHEN S.TEAM_SHORT = 'MC' AND REGEXP_LIKE(UPPER(COALESCE(T.INCIDENT_NUMBER, '') || ' ' || COALESCE(S.LATEST_COMMENT_TEXT, '')), '.*INC[0-9]{6,10}.*', 's') THEN 'OUTAGE_TICKET'
                WHEN LOWER(COALESCE(S.TITLE, '') || ' ' || COALESCE(S.TAGS, '')) RLIKE '.*(new circuit|order request|provisioning|install circuit|new wan|circuit order).*' THEN 'PROVISIONING'
                WHEN LOWER(COALESCE(S.TITLE, '') || ' ' || COALESCE(S.TAGS, '')) RLIKE '.*(turn-up|turn up|turnup|test & turn|test and turn|cutover|migration|deploy|install).*' THEN 'TEST_AND_TURN_UP'
                WHEN S.TEAM_SHORT = 'CARRIER' THEN 'CIRCUIT_ASSET'
                ELSE 'SITE_OPS'
            END,
            T.TITLE = S.TITLE,
            T.ASSIGNED_TO = COALESCE(NULLIF(S.ASSIGNED_TO, ''), T.ASSIGNED_TO),
            T.TAGS = S.TAGS,
            T.LATEST_COMMENT_AUTHOR = CASE
                WHEN NULLIF(S.LATEST_COMMENT_TEXT, '') IS NOT NULL THEN NULL
                ELSE T.LATEST_COMMENT_AUTHOR
            END,
            T.LATEST_COMMENT_TEXT = CASE
                WHEN NULLIF(S.LATEST_COMMENT_TEXT, '') IS NOT NULL THEN S.LATEST_COMMENT_TEXT
                ELSE T.LATEST_COMMENT_TEXT
            END,
            T.CHANGED_UTC = S.CHANGED_UTC,
            T.LOADED_AT_UTC = S.LOADED_AT_UTC
        WHEN NOT MATCHED THEN INSERT (
            WORK_ITEM_ID, WORK_ITEM_TYPE, AREA_PATH, TEAM_SHORT, STATE, IS_OPEN,
            CATEGORY, TITLE, ASSIGNED_TO, TAGS, LATEST_COMMENT_TEXT, CHANGED_UTC, LOADED_AT_UTC
        ) VALUES (
            S.WORK_ITEM_ID, S.WORK_ITEM_TYPE, S.AREA_PATH, S.TEAM_SHORT, S.STATE, S.IS_OPEN,
            CASE
                WHEN LOWER(COALESCE(S.TITLE, '') || ' ' || COALESCE(S.TAGS, '')) RLIKE '.*(decom|disconnect|cancellation|cancel circuit|terminate circuit|remove circuit).*' THEN 'DECOMMISSION'
                WHEN LOWER(COALESCE(S.TITLE, '') || ' ' || COALESCE(S.TAGS, '')) RLIKE '.*(outage|down|degraded|packet loss|latency|inc|flap|failover|isp issue|carrier ticket|engage vendor).*' THEN 'OUTAGE_TICKET'
                WHEN S.TEAM_SHORT = 'MC' AND REGEXP_LIKE(UPPER(COALESCE(S.LATEST_COMMENT_TEXT, '')), '.*INC[0-9]{6,10}.*', 's') THEN 'OUTAGE_TICKET'
                WHEN LOWER(COALESCE(S.TITLE, '') || ' ' || COALESCE(S.TAGS, '')) RLIKE '.*(new circuit|order request|provisioning|install circuit|new wan|circuit order).*' THEN 'PROVISIONING'
                WHEN LOWER(COALESCE(S.TITLE, '') || ' ' || COALESCE(S.TAGS, '')) RLIKE '.*(turn-up|turn up|turnup|test & turn|test and turn|cutover|migration|deploy|install).*' THEN 'TEST_AND_TURN_UP'
                WHEN S.TEAM_SHORT = 'CARRIER' THEN 'CIRCUIT_ASSET'
                ELSE 'SITE_OPS'
            END,
            S.TITLE, S.ASSIGNED_TO, S.TAGS, S.LATEST_COMMENT_TEXT, S.CHANGED_UTC, S.LOADED_AT_UTC
        )
    """).collect()

    session.sql("""
        UPDATE NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED
        SET
            VENDOR = COALESCE(
                NULLIF(VENDOR, ''),
                NULLIF(TRIM(REGEXP_SUBSTR(TITLE, 'Engage[[:space:]]+Vendor[[:space:]]*:[[:space:]]*([^|[:cntrl:]]+)', 1, 1, 'ie', 1)), ''),
                NULLIF(TRIM(REGEXP_SUBSTR(COALESCE(LATEST_COMMENT_TEXT, '') || ' ' || COALESCE(DESCRIPTION_TEXT, ''), '(Carrier|Vendor|ISP|Provider)[[:space:]]*:[[:space:]]*([^|[:cntrl:]<]+)', 1, 1, 'ie', 2)), '')
            ),
            VENDOR_TICKET = COALESCE(
                NULLIF(VENDOR_TICKET, ''),
                -- Illustrative generic carrier ticket formats; customize to your carriers' formats.
                NULLIF(REGEXP_SUBSTR(COALESCE(LATEST_COMMENT_TEXT, '') || ' ' || COALESCE(DESCRIPTION_TEXT, '') || ' ' || COALESCE(TITLE, ''), '((TT|TKT|CASE|SR)-?[0-9]{6,14}|[A-Z]{2,4}-[0-9]{6,12})', 1, 1, 'ie', 1), ''),
                IFF(
                    REGEXP_LIKE(
                        COALESCE(REGEXP_SUBSTR(COALESCE(LATEST_COMMENT_TEXT, '') || ' ' || COALESCE(DESCRIPTION_TEXT, ''), '(vendor|carrier|provider|isp|lumen|frontier|att|at&t|charter|spectrum|comcast|verizon|cox|windstream)[[:space:]]*(ticket|case|ref)[[:space:]]*(number|num|no|id|#)?[[:space:]]*[:#-][[:space:]]*([A-Za-z0-9][A-Za-z0-9._/#-]{3,29})', 1, 1, 'ie', 4), ''),
                        '.*[0-9].*'
                    ),
                    NULLIF(REGEXP_SUBSTR(COALESCE(LATEST_COMMENT_TEXT, '') || ' ' || COALESCE(DESCRIPTION_TEXT, ''), '(vendor|carrier|provider|isp|lumen|frontier|att|at&t|charter|spectrum|comcast|verizon|cox|windstream)[[:space:]]*(ticket|case|ref)[[:space:]]*(number|num|no|id|#)?[[:space:]]*[:#-][[:space:]]*([A-Za-z0-9][A-Za-z0-9._/#-]{3,29})', 1, 1, 'ie', 4), ''),
                    NULL
                )
            ),
            CATEGORY = CASE
                WHEN TEAM_SHORT = 'MC' AND CATEGORY IN ('SITE_OPS', 'NETWORK_STORY') AND (
                    REGEXP_LIKE(LOWER(COALESCE(TITLE, '')), '.*engage[[:space:]]+vendor.*')
                    OR NULLIF(INCIDENT_NUMBER, '') IS NOT NULL
                ) THEN 'OUTAGE_TICKET'
                ELSE CATEGORY
            END
        WHERE IS_OPEN = TRUE
          AND (
              NULLIF(VENDOR, '') IS NULL
              OR NULLIF(VENDOR_TICKET, '') IS NULL
              OR (TEAM_SHORT = 'MC' AND CATEGORY IN ('SITE_OPS', 'NETWORK_STORY') AND (REGEXP_LIKE(LOWER(COALESCE(TITLE, '')), '.*engage[[:space:]]+vendor.*') OR NULLIF(INCIDENT_NUMBER, '') IS NOT NULL))
          )
    """).collect()

    total_rows = session.sql(
        "SELECT COUNT(*) FROM NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED"
    ).collect()[0][0]
    return {
        "eai_host": "analytics.dev.azure.com",
        "odata_rows": len(staged),
        "odata_pages": pages,
        "descriptions_fetched": len(desc_map),
        "descriptions_status": desc_status,
        "table_total_rows": int(total_rows),
        "loaded_at_utc": now_utc,
    }
$$;

GRANT USAGE ON PROCEDURE NETOPS_DB.TELEMETRY_STG.SP_MC_SYNC_ADO_15M() TO ROLE NETOPS_ENG_ROLE;
GRANT USAGE ON PROCEDURE NETOPS_DB.TELEMETRY_STG.SP_MC_SYNC_ADO_15M() TO ROLE NETOPS_INFRA_ROLE;

CREATE OR REPLACE TASK NETOPS_DB.TELEMETRY_STG.TASK_MC_SYNC_ADO_15M
    WAREHOUSE = NETOPS_WH_S
    SCHEDULE = '15 MINUTE'
AS
    CALL NETOPS_DB.TELEMETRY_STG.SP_MC_SYNC_ADO_15M();

-- Task is created SUSPENDED; resume explicitly after configuring
-- NETOPS_DB.APP_CONFIG.ADO_AUTHENTICATION_SECRET and NETOPS_ADO_ACCESS_INT:
-- ALTER TASK NETOPS_DB.TELEMETRY_STG.TASK_MC_SYNC_ADO_15M RESUME;
