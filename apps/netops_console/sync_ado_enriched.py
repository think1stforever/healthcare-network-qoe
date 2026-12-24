import datetime
import html
import importlib
import json
import os
import re
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

ADO_ORG = os.environ.get("ADO_ORG_URL", "https://dev.azure.com/YOUR_ORG")
ADO_PROJECT = os.environ.get("ADO_PROJECT", "YOUR_PROJECT")
PAT_ENV_VAR = "SNOWFLAKE_PAT_FILE"
SF_ACCOUNT = os.environ.get("SNOWFLAKE_ACCOUNT", "<YOUR_SNOWFLAKE_ACCOUNT>")
SF_USER_ENV_VAR = "SNOWFLAKE_USER"
SF_WAREHOUSE = os.environ.get("SNOWFLAKE_WAREHOUSE", "NETOPS_WH_S")
SF_ROLE = os.environ.get("SNOWFLAKE_ROLE", "NETOPS_ADMIN_ROLE")

TARGET_AREAS = (
    ("YOUR_PROJECT\\Services\\WAN_Engineering", "WAN"),
    ("YOUR_PROJECT\\Services\\NetOps", "MC"),
    ("YOUR_PROJECT\\Services\\Carrier_Management", "CARRIER"),
    ("YOUR_PROJECT\\Services\\Field_Operations", "FIELD"),
)

CLOSED_STATES = {"closed", "done", "removed", "resolved", "canceled", "cancelled", "completed"}
BOT_AUTHOR_MARKERS = ("svc_", "automation", "pipeline", "bot", "servicenow", "azure devops", "microsoft.visualstudio")

HTML_TAG_RE = re.compile(r"<[^>]+>")
WS_RE = re.compile(r"\s+")
INC_RE = re.compile(r"\bINC\d{7,}\b", re.IGNORECASE)
ENGAGE_VENDOR_RE = re.compile(r"Engage[ \t]+Vendor[ \t]*:[ \t]*([^\r\n|]+)", re.IGNORECASE)
CARRIER_INLINE_RE = re.compile(
    r"(?:^|[\r\n|])[ \t]*(?:Carrier|Vendor|ISP|Provider)[ \t]*:[ \t]*([^\r\n<|]+)",
    re.IGNORECASE,
)
VENDOR_TICKET_RE = re.compile(
    r"(?:vendor|carrier|provider|isp)[ \t]*(?:ticket|case|ref)"
    r"(?:[ \t]*(?:number|num|no|id|#))?[ \t]*[:#-][ \t]*"
    r"((?:(?![ \t]+(?:vendor|carrier|provider|isp)[ \t]*(?:ticket|case|ref)"
    r"(?:[ \t]*(?:number|num|no|id|#))?[ \t]*[:#-])[^\r\n|;,<])+)",
    re.IGNORECASE | re.ASCII,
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
    "System.WorkItemType",
    "System.AreaPath",
    "System.State",
    "System.Title",
    "System.AssignedTo",
    "System.Tags",
    "System.Description",
    "System.ChangedDate",
    "Custom.ExternalTicketID",
    "Custom.StatusNote",
]

MERGE_ENRICHED_SQL = """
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
        F.VALUE:latest_comment_author::VARCHAR AS LATEST_COMMENT_AUTHOR,
        F.VALUE:latest_comment_text::VARCHAR AS LATEST_COMMENT_TEXT,
        F.VALUE:changed_utc::VARCHAR AS CHANGED_UTC,
        F.VALUE:loaded_at_utc::VARCHAR AS LOADED_AT_UTC
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%s))) F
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
    T.DESCRIPTION_TEXT = COALESCE(S.DESCRIPTION_TEXT, ''),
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
    T.LATEST_COMMENT_AUTHOR = COALESCE(NULLIF(S.LATEST_COMMENT_AUTHOR, ''), T.LATEST_COMMENT_AUTHOR),
    T.LATEST_COMMENT_TEXT = COALESCE(NULLIF(S.LATEST_COMMENT_TEXT, ''), T.LATEST_COMMENT_TEXT),
    T.CHANGED_UTC = S.CHANGED_UTC,
    T.LOADED_AT_UTC = S.LOADED_AT_UTC
WHEN NOT MATCHED THEN INSERT (
    WORK_ITEM_ID, WORK_ITEM_TYPE, AREA_PATH, TEAM_SHORT, STATE, IS_OPEN, CATEGORY,
    TITLE, ASSIGNED_TO, ACKNOWLEDGED_BY, TAGS, DESCRIPTION_TEXT, PARSED_SITE_CODE,
    PARSED_CIRCUIT_ID, INCIDENT_NUMBER, VENDOR, VENDOR_TICKET, LCON_NAME, LCON_PHONE,
    EXECUTION_STATUS, DISCONNECT_DATE, CIRCUIT_INV_URL, LATEST_COMMENT_AUTHOR,
    LATEST_COMMENT_TEXT, CHANGED_UTC, LOADED_AT_UTC
) VALUES (
    S.WORK_ITEM_ID, S.WORK_ITEM_TYPE, S.AREA_PATH, S.TEAM_SHORT, S.STATE, S.IS_OPEN, S.CATEGORY,
    S.TITLE, S.ASSIGNED_TO, S.ACKNOWLEDGED_BY, S.TAGS, S.DESCRIPTION_TEXT, S.PARSED_SITE_CODE,
    S.PARSED_CIRCUIT_ID, S.INCIDENT_NUMBER, S.VENDOR, S.VENDOR_TICKET, S.LCON_NAME, S.LCON_PHONE,
    S.EXECUTION_STATUS, S.DISCONNECT_DATE, S.CIRCUIT_INV_URL, S.LATEST_COMMENT_AUTHOR,
    S.LATEST_COMMENT_TEXT, S.CHANGED_UTC, S.LOADED_AT_UTC
)
"""


def run_az_json(args, timeout=120):
    proc = subprocess.run(
        args,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=timeout,
        check=True,
    )
    return json.loads(proc.stdout) if proc.stdout.strip() else {}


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


def load_snowflake_user():
    user = os.environ.get(SF_USER_ENV_VAR, "").strip()
    if not user:
        raise RuntimeError("Set SNOWFLAKE_USER before running sync_ado_enriched.py")
    return user


def classify_category(title, tags, area_short, incident_number=None):
    text = f"{title or ''} {tags or ''}".lower()
    decom_keys = (
        "decom", "disconnect", "cancellation", "cancel circuit", "terminate circuit", "remove circuit",
    )
    if any(k in text for k in decom_keys):
        return "DECOMMISSION"
    outage_keys = (
        "outage", "down", "degraded", "packet loss", "latency",
        "inc", "flap", "failover", "isp issue", "carrier ticket", "engage vendor",
    )
    if any(k in text for k in outage_keys):
        return "OUTAGE_TICKET"
    if area_short == "MC" and incident_number and INC_RE.search(str(incident_number)):
        return "OUTAGE_TICKET"
    prov_keys = (
        "new circuit", "order request", "provisioning", "install circuit", "new wan", "circuit order",
    )
    if any(k in text for k in prov_keys):
        return "PROVISIONING"
    turnup_keys = (
        "turn-up", "turn up", "turnup", "test & turn", "test and turn",
        "cutover", "migration", "deploy", "install",
    )
    if any(k in text for k in turnup_keys):
        return "TEST_AND_TURN_UP"
    if area_short == "CARRIER":
        return "CIRCUIT_ASSET"
    return "SITE_OPS"


def extract_kv(desc_text, labels):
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


def load_valid_site_codes(cur):
    valid_codes = set()
    errors = []
    for query in (VALID_SITE_CODES_SQL_CORE, VALID_SITE_CODES_SQL_MASTER):
        try:
            cur.execute(query)
            for row in cur.fetchall():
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


def parse_description_fields(title, desc_text, custom_sn, tags=None, latest_upd=None, valid_site_codes=None):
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
        for src in (latest_upd, desc_text):
            if not src:
                continue
            for m_vt in VENDOR_TICKET_RE.finditer(src):
                cand = m_vt.group(1).strip()
                if is_valid_vendor_ticket_token(cand):
                    vendor_ticket = cand[:250]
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


def query_wiql_ids():
    cutoff = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=30)).strftime("%Y-%m-%d")
    all_ids = set()
    for prefix, _ in TARGET_AREAS:
        wiql = (
            "SELECT [System.Id] FROM WorkItems "
            f"WHERE [System.AreaPath] UNDER '{prefix}' "
            "AND ([System.State] NOT IN ('Closed', 'Done', 'Removed', 'Resolved') "
            f"OR [System.ChangedDate] >= '{cutoff}') "
            "ORDER BY [System.ChangedDate] DESC"
        )
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as tf:
            json.dump({"query": wiql}, tf)
            tf_path = tf.name
        try:
            payload = run_az_json([
                "az", "devops", "invoke",
                "--org", ADO_ORG,
                "--area", "wit",
                "--resource", "wiql",
                "--route-parameters", f"project={ADO_PROJECT}",
                "--http-method", "POST",
                "--in-file", tf_path,
                "--api-version", "7.1",
                "-o", "json",
            ])
            for wi in payload.get("workItems", []):
                if "id" in wi:
                    all_ids.add(int(wi["id"]))
        finally:
            Path(tf_path).unlink(missing_ok=True)
    return sorted(all_ids)


def fetch_workitems_batch(ids):
    items = []
    chunk_size = 200
    for idx in range(0, len(ids), chunk_size):
        chunk = ids[idx:idx + chunk_size]
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as tf:
            json.dump({"ids": chunk, "fields": BATCH_FIELDS}, tf)
            tf_path = tf.name
        try:
            payload = run_az_json([
                "az", "devops", "invoke",
                "--org", ADO_ORG,
                "--area", "wit",
                "--resource", "workItemsBatch",
                "--route-parameters", f"project={ADO_PROJECT}",
                "--http-method", "POST",
                "--in-file", tf_path,
                "--api-version", "7.1",
                "-o", "json",
            ])
            items.extend(payload.get("value", []))
        finally:
            Path(tf_path).unlink(missing_ok=True)
    return items


def fetch_latest_human_comment(work_item_id):
    url = (
        f"{ADO_ORG}/{ADO_PROJECT}/_apis/wit/workItems/{work_item_id}/comments"
        "?order=desc&$top=5&api-version=7.1-preview.4"
    )
    try:
        payload = run_az_json([
            "az", "rest",
            "--method", "get",
            "--resource", "499b84ac-1321-427f-aa17-267ca6975798",
            "--url", url,
            "-o", "json",
        ], timeout=30)
    except Exception:
        return work_item_id, None, None
    for c in payload.get("comments", []):
        author = (c.get("createdBy") or {}).get("displayName") or ""
        if any(m in author.lower() for m in BOT_AUTHOR_MARKERS):
            continue
        body = clean_html(c.get("text") or "")
        if body:
            return work_item_id, author[:120], body[:2000]
    return work_item_id, None, None


def extract_assigned_name(val):
    if isinstance(val, dict):
        return val.get("displayName") or val.get("uniqueName")
    if isinstance(val, str):
        return val
    return None


def connect_snowflake():
    pat = os.environ.get("SNOWFLAKE_PAT", "").strip()
    if not pat:
        pat_file = os.environ.get(PAT_ENV_VAR, "").strip()
        if not pat_file:
            raise RuntimeError("Set SNOWFLAKE_PAT or SNOWFLAKE_PAT_FILE before running sync_ado_enriched.py")
        pat = Path(pat_file).read_text(encoding="utf-8").strip()
    snowflake_connector = importlib.import_module("snowflake.connector")
    sf_user = load_snowflake_user()
    return snowflake_connector.connect(
        authenticator="PROGRAMMATIC_ACCESS_TOKEN",
        account=SF_ACCOUNT,
        user=sf_user,
        token=pat,
        client_store_temporary_credential=False,
        warehouse=SF_WAREHOUSE,
        role=SF_ROLE,
    )


def main():
    now_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    cutoff_14d = (
        datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=14)
    ).strftime("%Y-%m-%dT%H:%M:%SZ")

    conn = connect_snowflake()
    cur = conn.cursor()
    try:
        valid_site_codes = load_valid_site_codes(cur)

        ids = query_wiql_ids()
        raw_items = fetch_workitems_batch(ids)

        records = []
        comment_targets = []
        for wi in raw_items:
            fields = wi.get("fields") or {}
            wid = int(wi.get("id") or fields.get("System.Id"))
            area_path = fields.get("System.AreaPath") or ""
            team_short = team_short_for(area_path)
            state = fields.get("System.State") or ""
            is_open = state.strip().lower() not in CLOSED_STATES
            title = fields.get("System.Title") or ""
            tags = fields.get("System.Tags") or ""
            desc_text = clean_html(fields.get("System.Description") or "")[:8000]
            changed_utc = str(fields.get("System.ChangedDate") or "")
            custom_sn = fields.get("Custom.ExternalTicketID")
            latest_upd = clean_html(fields.get("Custom.StatusNote") or "")[:2000] or None
            parsed = parse_description_fields(
                title,
                desc_text,
                custom_sn,
                tags=tags,
                latest_upd=latest_upd,
                valid_site_codes=valid_site_codes,
            )
            category = classify_category(title, tags, team_short, incident_number=parsed["incident_number"])

            rec = {
                "work_item_id": wid,
                "work_item_type": fields.get("System.WorkItemType") or "",
                "area_path": area_path,
                "team_short": team_short,
                "state": state,
                "is_open": is_open,
                "category": category,
                "title": title,
                "assigned_to": extract_assigned_name(fields.get("System.AssignedTo")),
                "acknowledged_by": parsed["acknowledged_by"],
                "tags": tags,
                "description_text": desc_text,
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
                "latest_comment_author": None,
                "latest_comment_text": latest_upd,
                "changed_utc": changed_utc or None,
                "loaded_at_utc": now_utc,
            }
            records.append(rec)

            tracked_cats = {"DECOMMISSION", "TEST_AND_TURN_UP", "OUTAGE_TICKET", "PROVISIONING"}
            if (is_open and category in tracked_cats) or (changed_utc >= cutoff_14d):
                comment_targets.append((changed_utc, wid))

        comment_targets.sort(reverse=True)
        comment_ids = [wid for _, wid in comment_targets[:250]]
        comment_map = {}
        if comment_ids:
            with ThreadPoolExecutor(max_workers=8) as pool:
                futs = [pool.submit(fetch_latest_human_comment, wid) for wid in comment_ids]
                for fut in as_completed(futs):
                    wid, author, body = fut.result()
                    if body:
                        comment_map[wid] = (author, body)

        for rec in records:
            if rec["work_item_id"] in comment_map:
                author, body = comment_map[rec["work_item_id"]]
                rec["latest_comment_author"] = author
                rec["latest_comment_text"] = body

        batch_size = 200
        for idx in range(0, len(records), batch_size):
            payload_json = json.dumps(records[idx:idx + batch_size])
            cur.execute(MERGE_ENRICHED_SQL, (payload_json,))

        cur.execute(
            "SELECT COUNT(*), COUNT_IF(DESCRIPTION_TEXT IS NOT NULL), COUNT_IF(LATEST_COMMENT_TEXT IS NOT NULL) "
            "FROM NETOPS_DB.TELEMETRY_STG.MC_ADO_WORKITEMS_ENRICHED"
        )
        total_cnt, desc_cnt, comment_cnt = cur.fetchone()
    finally:
        cur.close()
        conn.close()

    print(json.dumps({
        "wiql_ids": len(ids),
        "batch_items": len(records),
        "comments_fetched": len(comment_map),
        "valid_site_codes": len(valid_site_codes),
        "table_total": total_cnt,
        "with_description": desc_cnt,
        "with_comment": comment_cnt,
        "loaded_at_utc": now_utc,
    }))


if __name__ == "__main__":
    main()
