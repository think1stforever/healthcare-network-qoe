import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
from math import isfinite
from types import MappingProxyType

SCHEMA_VERSION = 1
ORIGIN = "snowflake"
ENVIRONMENT = "dev"


@dataclass(frozen=True, slots=True)
class Field:
    name: str
    kind: str
    nullable: bool = False


@dataclass(frozen=True, slots=True)
class RouteDefinition:
    source_table: str
    key_fields: tuple[Field, ...]
    context_fields: tuple[Field, ...]
    value_fields: tuple[Field, ...]


@dataclass(frozen=True, slots=True)
class PublishedEvent:
    route: str
    logical_key: tuple[tuple[str, str, str | None], ...]
    event_id: str
    payload_hash: str
    payload_bytes: bytes


def _field(name: str, kind: str, nullable: bool = False) -> Field:
    return Field(name, kind, nullable)


_CONTEXT_FIELDS = (
    _field("incident_id", "string"),
    _field("definition_version", "string"),
    _field("parameter_version", "string"),
)
_CONTEXT_FIELDS_WITH_HASH = _CONTEXT_FIELDS + (_field("input_context_hash", "string"),)

ROUTES = MappingProxyType(
    {
        "site_qoe": RouteDefinition(
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_SITE_QOE",
            (
                _field("run_key", "string"),
                _field("tick_end_utc", "utc_timestamp"),
                _field("site_code", "string"),
            ),
            _CONTEXT_FIELDS_WITH_HASH,
            (
                _field("site_score", "number", True),
                _field("site_state", "string", True),
                _field("confidence", "number", True),
                _field("measured_component_count", "integer"),
                _field("expected_component_count", "integer"),
                _field("weight_sum", "number", True),
                _field("gate_cap", "number", True),
                _field("band_key", "string", True),
                _field("reason_code", "string"),
                _field("measured_component_set", "string_array"),
                _field("component_scores", "number_map"),
                _field("component_states", "string_map"),
                _field("component_reasons", "string_map"),
                _field("component_confidences", "number_map"),
                _field("gated_component_scores", "number_map"),
                _field("profile_key", "string"),
                _field("parameter_status", "string"),
                _field("reference_version", "string"),
            ),
        ),
        "component_score": RouteDefinition(
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_COMPONENT_SCORE",
            (
                _field("run_key", "string"),
                _field("tick_end_utc", "utc_timestamp"),
                _field("site_code", "string", True),
                _field("component", "string"),
                _field("record_grain", "string"),
                _field("source_series_id", "string"),
                _field("source_series_sub_type", "string"),
            ),
            _CONTEXT_FIELDS_WITH_HASH,
            (
                _field("score_value", "number", True),
                _field("component_state", "string"),
                _field("provenance", "string"),
                _field("age_s", "integer", True),
                _field("expected_interval_s", "integer", True),
                _field("max_age_s", "integer", True),
                _field("confidence", "number", True),
                _field("reason_code", "string"),
                _field("source_layer", "string"),
                _field("freshness_state", "string"),
                _field("freshness_basis", "string"),
                _field("age_is_upper_bound", "boolean"),
                _field("parameter_status", "string"),
                _field("weight_profile", "string", True),
                _field("join_method", "string", True),
                _field("join_confidence", "number", True),
                _field("attribution_scope", "string"),
            ),
        ),
        "edge_score": RouteDefinition(
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_EDGE_SCORE",
            (
                _field("run_key", "string"),
                _field("tick_end_utc", "utc_timestamp"),
                _field("edge_id", "string"),
                _field("input_context_hash", "string"),
            ),
            _CONTEXT_FIELDS,
            (
                _field("site_code", "string", True),
                _field("ha_group_id", "string", True),
                _field("ha_role", "string", True),
                _field("campus_home_id", "string", True),
                _field("edge_score", "number", True),
                _field("connectivity_score", "number", True),
                _field("connectivity_reason_code", "string"),
                _field("availability_state", "string", True),
                _field("destination_count", "integer"),
                _field("active_path_count", "integer"),
                _field("standby_path_count", "integer"),
                _field("unresolved_path_count", "integer"),
                _field("link_state_match_count", "integer"),
                _field("link_state_unmatched_count", "integer"),
                _field("lowest_destination_id", "string", True),
                _field("lowest_path_id", "string", True),
                _field("lowest_destination_reason", "string", True),
                _field("lowest_path_reason", "string", True),
                _field("lowest_destination_confidence", "number", True),
                _field("lowest_path_confidence", "number", True),
                _field("topology_version", "string", True),
                _field("topology_status", "string"),
                _field("rollup_input_hash", "string"),
                _field("parameter_status", "string"),
                _field("confidence", "number", True),
                _field("reason_code", "string"),
            ),
        ),
        "path_score": RouteDefinition(
            "HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_PATH_SCORE",
            (
                _field("run_key", "string"),
                _field("tick_end_utc", "utc_timestamp"),
                _field("path_id", "string"),
            ),
            _CONTEXT_FIELDS_WITH_HASH,
            (
                _field("edge_id", "string", True),
                _field("path_score", "number", True),
                _field("voice_score", "number", True),
                _field("video_score", "number", True),
                _field("transactional_score", "number", True),
                _field("score_coverage", "string"),
                _field("direction_coverage", "string"),
                _field("confidence", "number", True),
                _field("worst_metric", "string", True),
                _field("worst_direction", "string", True),
                _field("reason_code", "string"),
                _field("legacy_score_value", "number", True),
                _field("legacy_score_status", "string"),
                _field("parameter_status", "string"),
                _field("b9_edge_avg_rx_latency_ms", "number", True),
                _field("b9_baseline_median_ms", "number", True),
                _field("b9_latency_ratio", "number", True),
                _field("b9_consecutive_ticks", "integer", True),
                _field("b9_status", "string"),
                _field("b9_triggered", "boolean", True),
            ),
        ),
    }
)


def _number_token(value: int | float | Decimal) -> str:
    if type(value) is bool:
        raise TypeError("boolean is not a numeric score")
    if type(value) is int:
        number = Decimal(value)
    elif type(value) is float:
        if not isfinite(value):
            raise ValueError("numeric values must be finite")
        number = Decimal(repr(value))
    elif type(value) is Decimal:
        number = value
        if not number.is_finite():
            raise ValueError("numeric values must be finite")
    else:
        raise TypeError("numeric values must be int, float, or Decimal")

    sign, digits, exponent = number.as_tuple()
    if not any(digits):
        return "-0.0" if sign else "0"

    coefficient = "".join(str(digit) for digit in digits)
    while coefficient.endswith("0"):
        coefficient = coefficient[:-1]
        exponent += 1

    adjusted_exponent = exponent + len(coefficient) - 1
    sign_prefix = "-" if sign else ""
    if adjusted_exponent >= 21 or adjusted_exponent <= -7:
        mantissa = coefficient[0]
        if len(coefficient) > 1:
            mantissa += "." + coefficient[1:]
        return f"{sign_prefix}{mantissa}e{adjusted_exponent}"

    if exponent >= 0:
        token = coefficient + "0" * exponent
    else:
        decimal_position = len(coefficient) + exponent
        if decimal_position > 0:
            token = coefficient[:decimal_position] + "." + coefficient[decimal_position:]
        else:
            token = "0." + "0" * -decimal_position + coefficient
    return sign_prefix + token


def _canonical_json(value: object) -> str:
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    if isinstance(value, int) and not isinstance(value, bool):
        return _number_token(value)
    if isinstance(value, (float, Decimal)):
        return _number_token(value)
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise TypeError("canonical JSON object keys must be strings")
        items = (f"{_canonical_json(key)}:{_canonical_json(value[key])}" for key in sorted(value))
        return "{" + ",".join(items) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(_canonical_json(item) for item in value) + "]"
    raise TypeError(f"unsupported canonical JSON value: {type(value).__name__}")


def canonical_json_bytes(value: object) -> bytes:
    return _canonical_json(value).encode("utf-8")


def _is_integral_decimal(value: Decimal) -> bool:
    _number_token(value)
    sign, digits, exponent = value.as_tuple()
    if not any(digits) or exponent >= 0:
        return True
    decimal_places = -exponent
    return len(digits) >= decimal_places and all(digit == 0 for digit in digits[-decimal_places:])


def _normalize_number(value: object) -> int | float | Decimal:
    _number_token(value)
    return value


def _normalize_json_map(value: object, value_kind: str) -> dict[str, object]:
    if not isinstance(value, Mapping):
        raise TypeError("allowlisted VARIANT fields must be JSON objects")
    result: dict[str, object] = {}
    for key, item in value.items():
        if not isinstance(key, str):
            raise TypeError("allowlisted VARIANT object keys must be strings")
        if item is None:
            result[key] = None
        elif value_kind == "number_map":
            result[key] = _normalize_number(item)
        elif value_kind == "string_map" and isinstance(item, str):
            result[key] = item
        else:
            raise TypeError(f"invalid value in allowlisted {value_kind}")
    return result


def _normalize_value(field: Field, value: object) -> object:
    if value is None:
        if field.nullable:
            return None
        raise ValueError(f"{field.name} is not nullable in the source DDL")
    if field.kind == "string":
        if not isinstance(value, str):
            raise TypeError(f"{field.name} must be a string")
        return value
    if field.kind == "utc_timestamp":
        if not isinstance(value, datetime):
            raise TypeError(f"{field.name} must be a timezone-aware datetime")
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{field.name} must be timezone-aware; convert source NTZ explicitly")
        utc_value = value.astimezone(timezone.utc)
        if utc_value.minute % 5 or utc_value.second or utc_value.microsecond:
            raise ValueError(f"{field.name} must be a five-minute UTC tick boundary")
        return utc_value.isoformat(timespec="microseconds").replace("+00:00", "Z")
    if field.kind == "number":
        return _normalize_number(value)
    if field.kind == "integer":
        if type(value) is bool:
            raise TypeError(f"{field.name} must be an integer")
        if type(value) is int:
            return value
        if type(value) is Decimal and _is_integral_decimal(value):
            return value
        raise TypeError(f"{field.name} must be an exact integer")
    if field.kind == "boolean":
        if type(value) is not bool:
            raise TypeError(f"{field.name} must be a boolean")
        return value
    if field.kind in {"number_map", "string_map"}:
        return _normalize_json_map(value, field.kind)
    if field.kind == "string_array":
        if not isinstance(value, (list, tuple)):
            raise TypeError(f"{field.name} must be an array of strings")
        if any(not isinstance(item, str) for item in value):
            raise TypeError(f"{field.name} must contain only strings")
        return list(value)
    raise ValueError(f"unsupported contract field kind: {field.kind}")


def source_ntz_as_utc(value: datetime) -> datetime:
    if not isinstance(value, datetime):
        raise TypeError("source NTZ value must be a datetime")
    if value.tzinfo is not None and value.utcoffset() is not None:
        raise ValueError("source NTZ conversion accepts only a naive datetime")
    return value.replace(tzinfo=timezone.utc)


def build_event(route: str, row: Mapping[str, object]) -> PublishedEvent:
    if not isinstance(route, str):
        raise TypeError("route must be a string")
    try:
        definition = ROUTES[route]
    except KeyError as error:
        raise ValueError(f"unsupported publication route: {route}") from error
    if not isinstance(row, Mapping):
        raise TypeError("row must be a mapping")

    fields = definition.key_fields + definition.context_fields + definition.value_fields
    field_names = tuple(field.name for field in fields)
    if len(set(field_names)) != len(field_names):
        raise RuntimeError(f"duplicate field definition for route: {route}")
    if any(not isinstance(name, str) for name in row):
        raise TypeError("row field names must be strings")
    expected = set(field_names)
    actual = set(row)
    if actual != expected:
        missing = sorted(expected - actual)
        unexpected = sorted(actual - expected)
        raise ValueError(f"row projection mismatch; missing={missing}, unexpected={unexpected}")

    normalized = {field.name: _normalize_value(field, row[field.name]) for field in fields}
    logical_key = tuple(
        (
            field.name,
            "sql_null" if normalized[field.name] is None else field.kind,
            normalized[field.name],
        )
        for field in definition.key_fields
    )
    wire_key = [
        {"field": field_name, "type": value_type, "value": value} for field_name, value_type, value in logical_key
    ]
    base_envelope = {
        "schema_version": SCHEMA_VERSION,
        "origin": ORIGIN,
        "environment": ENVIRONMENT,
        "route": route,
        "tick_end_utc": normalized["tick_end_utc"],
        "logical_key": wire_key,
        "context": {field.name: normalized[field.name] for field in definition.context_fields},
        "values": {field.name: normalized[field.name] for field in definition.value_fields},
    }
    revision_digest = sha256(canonical_json_bytes(base_envelope)).hexdigest()
    identity = ["sf2o-event-id-v1", route, logical_key, revision_digest]
    event_id = sha256(canonical_json_bytes(identity)).hexdigest()
    payload_without_hash = {**base_envelope, "event_id": event_id}
    payload_hash = sha256(canonical_json_bytes(payload_without_hash)).hexdigest()
    payload_bytes = canonical_json_bytes({**payload_without_hash, "payload_hash": payload_hash})
    return PublishedEvent(route, logical_key, event_id, payload_hash, payload_bytes)
