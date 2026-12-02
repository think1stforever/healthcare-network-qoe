import hashlib
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone

import pytest

from observe_ingest.native_raw_proof import (
    ALGORITHM,
    MAX_MEMBERS,
    digest_expected_members,
    native_member_proof_sql,
    native_safe_payload,
    verify_native_summary,
)

FIELDS = (
    "context_hash", "incident_id", "landing_key", "manifest_version", "payload_hash",
    "request_window_end", "request_window_start", "route_id", "schema_hash", "scope_hash",
    "scope_kind", "scope_version", "source_dataset_id", "source_dataset_label",
    "source_event_key", "source_event_time", "source_event_time_status",
)
UTC = timezone.utc
STAMP = datetime(2026, 11, 18, 21, 0, 0, 123456, UTC)


def member(key="a", **changes):
    row = {field: None for field in FIELDS}
    row.update(landing_key=key, context_hash="context", payload_hash="a" * 64,
               request_window_start=STAMP, request_window_end=STAMP + timedelta(minutes=5),
               source_event_time=STAMP, source_dataset_label="é🙂", route_id="route")
    row.update(changes)
    return row


def reference_hash(rows):
    hashes = []
    for key in sorted(rows):
        frames = []
        for field in FIELDS:
            value = rows[key][field]
            if value is None:
                frames.append(b"N;")
                continue
            if isinstance(value, datetime):
                value = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
                value = value.isoformat(timespec="microseconds")
            encoded = value.encode("utf-8")
            frames.append(b"S%d:" % len(encoded) + encoded + b";")
        hashes.append(hashlib.sha256(b"".join(frames)).hexdigest())
    return hashlib.sha256("".join(hashes).encode("ascii")).hexdigest()


def summary(rows, **changes):
    value = {"proof_algorithm": ALGORITHM, "row_count": len(rows), "proof_hash": reference_hash(rows),
             "duplicate_key_count": 0, "bad_payload_count": 0, "source_key_conflict_count": 0}
    value.update(changes)
    return value


def test_version_and_empty_hash():
    assert ALGORITHM == "native_member_digest_v1"
    assert MAX_MEMBERS == 100_000
    assert digest_expected_members({}) == hashlib.sha256(b"").hexdigest()


def test_exact_utf8_null_empty_and_delimiter_framing():
    row = {field: None for field in FIELDS}
    row.update(landing_key="a", source_dataset_label="é🙂", incident_id="")
    frames = [b"N;", b"S0:;", b"S1:a;", *([b"N;"] * 10), b"S6:\xc3\xa9\xf0\x9f\x99\x82;",
              b"N;", b"N;", b"N;"]
    expected = hashlib.sha256(hashlib.sha256(b"".join(frames)).hexdigest().encode()).hexdigest()
    assert digest_expected_members({"a": row}) == expected
    assert digest_expected_members({"a": row}) != digest_expected_members({"a": {**row, "incident_id": None}})
    for text in ("N;", "S0:;", "a;S1:b;", "", "é", "🙂"):
        changed = {"a": member(source_dataset_label=text)}
        assert digest_expected_members(changed) == reference_hash(changed)


def test_timestamp_normalization_to_utc_microseconds():
    aware = STAMP.astimezone(timezone(timedelta(hours=-7)))
    row = member(source_event_time=aware, request_window_start=STAMP.replace(tzinfo=None))
    normalized = member(source_event_time=STAMP.isoformat(timespec="microseconds"),
                        request_window_start=STAMP.isoformat(timespec="microseconds"),
                        request_window_end=(STAMP + timedelta(minutes=5)).isoformat(timespec="microseconds"))
    assert digest_expected_members({"a": row}) == reference_hash({"a": row})
    assert digest_expected_members({"a": row}) == digest_expected_members({"a": normalized})
    whole_second = {"a": member(source_event_time=STAMP.replace(microsecond=0))}
    assert digest_expected_members(whole_second) != reference_hash({"a": row})


def test_member_and_field_insertion_order_do_not_change_hash():
    first = {"b": member("b"), "a": member("a")}
    reverse = {key: dict(reversed(list(first[key].items()))) for key in ("a", "b")}
    assert digest_expected_members(first) == digest_expected_members(reverse) == reference_hash(first)
    assert digest_expected_members(first) != digest_expected_members({"a": first["a"]})


@pytest.mark.parametrize("field", [field for field in FIELDS if field != "landing_key"])
def test_every_metadata_field_binds_context_and_source(field):
    row = member()
    replacement = STAMP + timedelta(microseconds=1) if isinstance(row[field], datetime) else "corrupted"
    changed = {"a": {**row, field: replacement}}
    assert digest_expected_members(changed) != digest_expected_members({"a": row})
    with pytest.raises(ValueError):
        verify_native_summary({"a": row}, summary(changed))


def test_mapping_keys_and_required_fields_are_checked():
    with pytest.raises(ValueError):
        digest_expected_members({"b": member("a")})
    incomplete = member()
    del incomplete["source_event_key"]
    with pytest.raises(ValueError):
        digest_expected_members({"a": incomplete})
    with pytest.raises(ValueError):
        digest_expected_members({"a": member(context_hash=1)})


@pytest.mark.parametrize("key", [None, "", 7])
def test_invalid_mapping_landing_keys_are_rejected(key):
    with pytest.raises(ValueError):
        digest_expected_members({key: member(key)})


def test_member_limit_rejects_before_iteration():
    class TooMany(Mapping):
        def __len__(self):
            return MAX_MEMBERS + 1

        def __iter__(self):
            raise AssertionError("overflow must be rejected before iteration")

        def __getitem__(self, key):
            raise AssertionError("overflow must be rejected before reading members")

    with pytest.raises(ValueError):
        digest_expected_members(TooMany())


def test_valid_scalar_summary_and_empty_summary():
    rows = {"a": member()}
    assert verify_native_summary(rows, summary(rows)) is None
    assert verify_native_summary({}, summary({})) is None


@pytest.mark.parametrize("changes", [
    {"proof_algorithm": "old"}, {"row_count": 0}, {"row_count": 2}, {"row_count": MAX_MEMBERS + 1},
    {"row_count": True}, {"row_count": "1"}, {"proof_hash": None}, {"proof_hash": "f" * 64},
    {"duplicate_key_count": 1}, {"bad_payload_count": 1}, {"source_key_conflict_count": 1},
    {"duplicate_key_count": -1}, {"bad_payload_count": False}, {"source_key_conflict_count": "0"},
])
def test_scalar_summary_fails_closed(changes):
    rows = {"a": member()}
    with pytest.raises(ValueError):
        verify_native_summary(rows, summary(rows, **changes))


def test_source_key_conflicts_are_independent_evidence_not_automatic_failure():
    rows = {"a": member("a", source_event_key="source", payload_hash="a" * 64),
            "b": member("b", source_event_key="source", payload_hash="b" * 64),
            "c": member("c", source_event_key="source", payload_hash="b" * 64)}
    assert verify_native_summary(rows, summary(rows, source_key_conflict_count=1)) is None
    for wrong_count in (0, 2):
        with pytest.raises(ValueError):
            verify_native_summary(rows, summary(rows, source_key_conflict_count=wrong_count))


def test_same_source_hash_and_absent_source_keys_are_not_conflicts():
    rows = {"a": member("a", source_event_key="source"), "b": member("b", source_event_key="source"),
            "c": member("c", source_event_key=None, payload_hash="c" * 64),
            "d": member("d", source_event_key=None, payload_hash="d" * 64)}
    assert verify_native_summary(rows, summary(rows)) is None
    with pytest.raises(ValueError):
        verify_native_summary(rows, summary(rows, source_key_conflict_count=1))


def test_missing_scalar_counter_fails_closed():
    rows = {"a": member()}
    actual = summary(rows)
    del actual["bad_payload_count"]
    with pytest.raises(ValueError):
        verify_native_summary(rows, actual)


@pytest.mark.parametrize("line, expected", [
    ('{"a":[true,false,null,"1.0","1e9",{"n":0}]}', {"a": [True, False, None, "1.0", "1e9", {"n": 0}]}),
    ('{"n":9007199254740991,"m":-9007199254740991}', {"n": 9007199254740991, "m": -9007199254740991}),
    ('[0,-0,1,-1]', [0, 0, 1, -1]), ('true', True), ('null', None), ('"é🙂"', 'é🙂'),
])
def test_safe_payload_preserves_json_types(line, expected):
    actual = native_safe_payload(line)
    assert actual == expected
    assert type(actual) is type(expected)
    if isinstance(actual, dict) and "a" in actual:
        assert type(actual["a"][0]) is bool
        assert type(actual["a"][-1]["n"]) is int


@pytest.mark.parametrize("value", [
    9007199254740991, 9007199254740992, 9007199254740993,
    1795046400123456789, 1795046400123456790,
    (1 << 63) - 1, 1 << 63, (1 << 63) + 1,
    10 ** 38 - 2, 10 ** 38 - 1,
])
@pytest.mark.parametrize("sign", [1, -1])
def test_exact_snowflake_integer_tokens_preserve_value_and_type(value, sign):
    expected = value * sign
    actual = native_safe_payload('{"outer":[{"n":%d}]}' % expected)
    assert actual["outer"][0]["n"] == expected
    assert type(actual["outer"][0]["n"]) is int


def test_adjacent_large_integers_remain_distinct_without_float_coercion():
    for first in (2 ** 53, 1795046400123456789, 2 ** 63, 10 ** 38 - 2):
        for sign in (1, -1):
            values = [first * sign, (first + 1) * sign]
            assert native_safe_payload("[%d,%d]" % tuple(values)) == values
            assert values[0] != values[1]
            assert float(values[0]) == float(values[1])


def test_original_source_bytes_bind_payload_hash_and_member_digest():
    first = '{"n":9007199254740991,"enabled":true,"other":null}'
    second = '{ "other":null,"enabled":true,"n":9007199254740991}'
    assert native_safe_payload(first) == native_safe_payload(second)
    first_hash = hashlib.sha256(first.encode("utf-8")).hexdigest()
    second_hash = hashlib.sha256(second.encode("utf-8")).hexdigest()
    assert first_hash != second_hash
    rows = {"a": member(payload_hash=first_hash)}
    assert digest_expected_members(rows) == reference_hash(rows)
    assert digest_expected_members(rows) != digest_expected_members({"a": member(payload_hash=second_hash)})


@pytest.mark.parametrize("token", [
    "1.0", "0.0", "-0.0", "1e0", "1E+0", "-2e-9", "1e10000", "1e-10000", "0.10000000000000001",
    "100000000000000000000000000000000000000", "-100000000000000000000000000000000000000",
    "NaN", "Infinity", "-Infinity",
])
@pytest.mark.parametrize("template", ["{}", '{{"outer":[{{"n":{}}}]}}', '{{"n":{},"n":1}}'])
def test_unsafe_number_tokens_rejected_at_every_depth(token, template):
    with pytest.raises(ValueError):
        native_safe_payload(template.format(token))


@pytest.mark.parametrize("line", ['{"a":1,"a":2}', '{"outer":{"a":1,"a":1}}', r'{"a":1,"\u0061":1}',
                                    '', '{"a":}', '{"a":01}', 'true false', '[1,]'])
def test_invalid_json_and_duplicate_keys_rejected(line):
    with pytest.raises(ValueError):
        native_safe_payload(line)


def test_sql_is_a_bound_scalar_read_with_bounded_listagg():
    sql = native_member_proof_sql()
    upper = sql.upper()
    assert upper.lstrip().startswith("WITH ")
    assert ";" not in sql
    assert "CHR(59)" in upper and "OCTET_LENGTH(" in upper
    assert 'YYYY-MM-DD"T"HH24:MI:SS.FF6' in sql and "'+00:00'" in sql
    assert "%(ingest_run_id)s" in sql
    assert "QOE_LIVE_RAW_MEMBER" in upper and "OBSERVE_RAW_LANDING" in upper
    assert "TRY_PARSE_JSON(M.SOURCE_PAYLOAD_JSON) IS DISTINCT FROM L.RAW_PAYLOAD" in upper
    assert "TRY_PARSE_JSON(M.SOURCE_PAYLOAD_JSON) IS NULL" in upper
    assert "TYPEOF(L.RAW_PAYLOAD) IN ('DOUBLE', 'DECIMAL')" in upper
    assert "FLATTEN(INPUT => L.RAW_PAYLOAD, RECURSIVE => TRUE)" in upper
    assert "TYPEOF(F.VALUE) IN ('DOUBLE', 'DECIMAL')" in upper
    assert "SELECT DISTINCT L.LANDING_KEY" in upper
    assert "LEFT JOIN UNSAFE_PAYLOADS U ON U.LANDING_KEY = M.LANDING_KEY" in upper
    assert "U.LANDING_KEY IS NOT NULL" in upper
    assert "M.PAYLOAD_HASH IS DISTINCT FROM L.PAYLOAD_HASH" in upper
    assert "L.LANDING_KEY IS NULL" in upper
    assert "SHA2(M.SOURCE_PAYLOAD_JSON, 256) IS DISTINCT FROM M.PAYLOAD_HASH" in upper
    assert "LISTAGG(" in upper and "ORDER BY MEMBER_LANDING_KEY" in upper
    assert f"ORDINAL <= {MAX_MEMBERS}" in upper
    assert "CASE WHEN" in upper and "COUNT(DISTINCT PAYLOAD_HASH) > 1" in upper
    projection = sql[sql.rfind("\nSELECT "):]
    assert "raw_payload" not in projection.lower() and "source_payload_json" not in projection.lower()
    for alias in ("proof_algorithm", "row_count", "proof_hash", "duplicate_key_count", "bad_payload_count",
                  "source_key_conflict_count"):
        assert f'AS "{alias}"' in projection
