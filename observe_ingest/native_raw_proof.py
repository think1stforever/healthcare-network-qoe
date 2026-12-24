import hashlib
import json
from collections.abc import Mapping
from datetime import datetime, timezone

from observe_ingest.live_target import SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA

ALGORITHM = "native_member_digest_v1"
MAX_MEMBERS = 100_000
MAX_EXACT_INTEGER = 10 ** 38 - 1
ROW_FIELDS = (
    "landing_key", "payload_hash", "source_dataset_id", "source_dataset_label", "source_event_time",
    "source_event_time_status", "request_window_start", "request_window_end", "schema_hash",
    "manifest_version", "route_id", "incident_id", "scope_hash", "scope_version", "scope_kind", "context_hash",
)
FIELDS = tuple(sorted((*ROW_FIELDS, "source_event_key")))
TIME_FIELDS = ("source_event_time", "request_window_start", "request_window_end")
MEMBER = f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.QOE_LIVE_RAW_MEMBER"
LANDING = f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.OBSERVE_RAW_LANDING"


def _frame(value):
    if value is None:
        return b"N;"
    if isinstance(value, datetime):
        value = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
        value = value.isoformat(timespec="microseconds")
    if not isinstance(value, str):
        raise ValueError("member metadata must contain strings, datetimes, or None")
    data = value.encode("utf-8")
    return f"S{len(data)}:".encode("ascii") + data + b";"


def digest_expected_members(members: Mapping[str, Mapping]) -> str:
    if len(members) > MAX_MEMBERS:
        raise ValueError("native proof exceeds the 100000-member limit")
    digest = hashlib.sha256()
    if any(not isinstance(key, str) or not key for key in members):
        raise ValueError("member landing keys must be nonempty strings")
    for key in sorted(members):
        row = members[key]
        if row.get("landing_key") != key or any(field not in row for field in FIELDS):
            raise ValueError("member key or required metadata does not match")
        row_digest = hashlib.sha256(b"".join(_frame(row[field]) for field in FIELDS)).hexdigest()
        digest.update(row_digest.encode("ascii"))
    return digest.hexdigest()


def native_safe_payload(line: str):
    def reject_number(token):
        raise ValueError("native proof rejects floating-point and nonfinite JSON tokens")

    def safe_integer(token):
        value = int(token)
        if abs(value) > MAX_EXACT_INTEGER:
            raise ValueError("native proof rejects integers outside the NUMBER(38,0) range")
        return value

    def unique_object(pairs):
        value = dict(pairs)
        if len(value) != len(pairs):
            raise ValueError("native proof rejects duplicate JSON object keys")
        return value

    return json.loads(line, parse_float=reject_number, parse_constant=reject_number,
                      parse_int=safe_integer, object_pairs_hook=unique_object)


def verify_native_summary(members: Mapping[str, Mapping], actual: Mapping) -> None:
    expected_hash = digest_expected_members(members)
    counts = ("row_count", "duplicate_key_count", "bad_payload_count", "source_key_conflict_count")
    if any(type(actual.get(field)) is not int or actual[field] < 0 for field in counts):
        raise ValueError("native proof requires nonnegative integer scalar counts")
    source_hashes = {}
    for row in members.values():
        if row["source_event_key"] is not None:
            source_hashes.setdefault(row["source_event_key"], set()).add(row["payload_hash"])
    expected_conflicts = sum(len(hashes) > 1 for hashes in source_hashes.values())
    if (actual.get("proof_algorithm") != ALGORITHM or actual["row_count"] != len(members)
            or actual.get("proof_hash") != expected_hash or actual["duplicate_key_count"] or actual["bad_payload_count"]
            or actual["source_key_conflict_count"] != expected_conflicts):
        raise ValueError("native stored proof does not match the independent input")


def _sql_frame(field):
    value = "M.source_event_key" if field == "source_event_key" else f"L.{field}"
    text = (f"""TO_CHAR({value}, 'YYYY-MM-DD"T"HH24:MI:SS.FF6') || '+00:00'"""
            if field in TIME_FIELDS else value)
    return (f"CASE WHEN {value} IS NULL THEN 'N' || CHR(59) ELSE 'S' || "
            f"TO_VARCHAR(OCTET_LENGTH({text})) || ':' || {text} || CHR(59) END")


def native_member_proof_sql(context_predicate: str = "TRUE") -> str:
    frames = " || ".join(_sql_frame(field) for field in FIELDS)
    return f"""WITH native_members AS (
    SELECT landing_key, payload_hash, source_event_key, source_payload_json
    FROM {MEMBER} WHERE ingest_run_id = %(ingest_run_id)s
), unsafe_payloads AS (
    SELECT DISTINCT L.landing_key FROM native_members M JOIN {LANDING} L ON L.landing_key = M.landing_key,
        LATERAL FLATTEN(INPUT => L.raw_payload, RECURSIVE => TRUE) F
    WHERE TYPEOF(F.value) IN ('DOUBLE', 'DECIMAL')
), joined AS (
    SELECT M.landing_key AS member_landing_key, LOWER(SHA2({frames}, 256)) AS row_digest,
        IFF(L.landing_key IS NULL OR M.payload_hash IS NULL OR M.source_payload_json IS NULL
            OR M.payload_hash IS DISTINCT FROM L.payload_hash
            OR SHA2(M.source_payload_json, 256) IS DISTINCT FROM M.payload_hash
            OR TRY_PARSE_JSON(M.source_payload_json) IS NULL
            OR TRY_PARSE_JSON(M.source_payload_json) IS DISTINCT FROM L.raw_payload
            OR TYPEOF(L.raw_payload) IN ('DOUBLE', 'DECIMAL')
            OR U.landing_key IS NOT NULL
            OR NOT COALESCE(({context_predicate}), FALSE), 1, 0) AS bad_payload
    FROM native_members M LEFT JOIN {LANDING} L ON L.landing_key = M.landing_key
    LEFT JOIN unsafe_payloads U ON U.landing_key = M.landing_key
), numbered AS (
    SELECT *, ROW_NUMBER() OVER (ORDER BY member_landing_key) AS ordinal FROM joined
), totals AS (
    SELECT COUNT(*) AS row_count, COALESCE(SUM(bad_payload), 0) AS bad_payload_count FROM numbered
), digests AS (
    SELECT LOWER(SHA2(COALESCE(LISTAGG(row_digest, '') WITHIN GROUP
        (ORDER BY member_landing_key), ''), 256)) AS proof_hash
    FROM numbered WHERE ordinal <= {MAX_MEMBERS}
), duplicates AS (
    SELECT COUNT(*) AS duplicate_key_count FROM (
        SELECT member_landing_key FROM joined GROUP BY member_landing_key HAVING COUNT(*) > 1)
), conflicts AS (
    SELECT COUNT(*) AS source_key_conflict_count FROM (
        SELECT source_event_key FROM native_members WHERE source_event_key IS NOT NULL
        GROUP BY source_event_key HAVING COUNT(DISTINCT payload_hash) > 1)
)
SELECT '{ALGORITHM}' AS "proof_algorithm", totals.row_count AS "row_count",
    CASE WHEN totals.row_count <= {MAX_MEMBERS} THEN digests.proof_hash END AS "proof_hash",
    duplicates.duplicate_key_count AS "duplicate_key_count", totals.bad_payload_count AS "bad_payload_count",
    conflicts.source_key_conflict_count AS "source_key_conflict_count"
FROM totals CROSS JOIN digests CROSS JOIN duplicates CROSS JOIN conflicts"""
