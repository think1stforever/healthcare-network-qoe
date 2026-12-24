from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from observe_ingest.scope import predicate_hash, validate_route_opal
from observe_ingest.types import LandingRow, Manifest, Window

LIVE_MANIFEST_VERSION = "qoe-live-raw-v1"
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_ISO_TIME = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|\+00:00)")
_NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")


@dataclass(frozen=True)
class LiveRoute:
    dataset_id: str
    source_kind: str
    field_types: dict[str, str]
    time_start: str | None
    time_end: str | None
    keyfields: tuple[str, ...]
    scope_field: str | None
    scope_domain: str
    identity_attribute: str | None
    projection: str = ""
    allows_all_reference: bool = False

    @property
    def fields(self) -> tuple[str, ...]:
        return tuple(self.field_types)

    @property
    def scope_kind(self) -> str:
        return "approved_projection" if self.projection else "site_scoped"

    @property
    def payload_policy(self) -> str:
        return "minimal_projection" if self.projection else "native"

    def parse_source_time(self, payload: dict[str, Any]) -> tuple[datetime | None, str]:
        if self.source_kind == "Table":
            return None, "not_applicable"
        value = payload.get(self.time_start)
        if value is None:
            return None, "missing"
        try:
            return _EPOCH + timedelta(microseconds=_timestamp_nanoseconds(value) // 1000), "parsed"
        except (ValueError, OverflowError):
            return None, "unparseable"


LIVE_ROUTES = {
    "41000001": LiveRoute(
        dataset_id="41000001", source_kind="Event",
        field_types={
            'timestamp': 'Timestamp',
            'metric': 'String',
            'value': 'Float64',
            'labels': 'Object',
            'meta': 'Object',
        },
        time_start='timestamp', time_end=None,
        keyfields=('metric', 'labels', 'timestamp'),
        scope_field='labels.logical_id', scope_domain='sdwan',
        identity_attribute='logical_id',
        allows_all_reference=False,
    ),
    "41000016": LiveRoute(
        dataset_id="41000016", source_kind="Event",
        field_types={
            'timestamp': 'Timestamp',
            'metric': 'String',
            'metric_type': 'String',
            'metric_unit': 'String',
            'metric_description': 'String',
            'meta': 'Object',
        },
        time_start='timestamp', time_end=None,
        keyfields=('metric', 'timestamp'),
        scope_field='metric', scope_domain='metadata',
        identity_attribute=None,
        allows_all_reference=False,
    ),
    "41000002": LiveRoute(
        dataset_id="41000002", source_kind="Resource",
        field_types={
            'valid_from': 'Timestamp',
            'valid_to': 'Timestamp',
            'logicalId': 'String',
            'id': 'String',
            'Name': 'String',
            'siteCode': 'String',
            'is_non_production': 'Bool',
            'is_business_partner': 'Bool',
            'edgeState': 'String',
        },
        time_start='valid_from', time_end='valid_to',
        keyfields=('logicalId', 'valid_from'),
        scope_field='logicalId', scope_domain='sdwan',
        identity_attribute='logical_id',
        projection=(
            'pick_col valid_from:row_start_time(), valid_to:row_end_time(), logicalId, id, Name, siteCode, '
            'is_non_production, is_business_partner, edgeState'
        ),
        allows_all_reference=True,
    ),
    "41000008": LiveRoute(
        dataset_id="41000008", source_kind="Table",
        field_types={
            'MetricName': 'String',
            'Metric': 'String',
            'Direction': 'String',
            'Voice_Fair': 'Float64',
            'Voice_Critical': 'Int64',
            'Video_Fair': 'Float64',
            'Video_Critical': 'Float64',
            'Transactional_Fair': 'Int64',
            'Transactional_Critical': 'Int64',
        },
        time_start=None, time_end=None,
        keyfields=('MetricName',),
        scope_field=None, scope_domain='reference',
        identity_attribute=None,
        allows_all_reference=True,
    ),
    "41000009": LiveRoute(
        dataset_id="41000009", source_kind="Event",
        field_types={
            '_c_valid_from': 'Timestamp',
            '_c_valid_to': 'Timestamp',
            'metric': 'String',
            'value': 'Float64',
            'labels': 'Object',
        },
        time_start='_c_valid_from', time_end=None,
        keyfields=('metric', 'labels', '_c_valid_from'),
        scope_field='labels.logical_id', scope_domain='sdwan',
        identity_attribute='logical_id',
        allows_all_reference=False,
    ),
    "41000011": LiveRoute(
        dataset_id="41000011", source_kind="Event",
        field_types={
            'timestamp': 'Timestamp',
            'metric_type': 'String',
            'metric_direction': 'String',
            'value': 'Float64',
            'VoiceScore': 'Int64',
            'VideoScore': 'Int64',
            'TransactionalScore': 'Int64',
            'labels': 'Object',
        },
        time_start='timestamp', time_end=None,
        keyfields=('metric_type', 'metric_direction', 'labels', 'timestamp'),
        scope_field='labels.logical_id', scope_domain='sdwan',
        identity_attribute='logical_id',
        allows_all_reference=False,
    ),
    "41000007": LiveRoute(
        dataset_id="41000007", source_kind="Table",
        field_types={
            'MetricName': 'String',
            'Metric': 'String',
            'Direction': 'String',
            'Voice_Fair': 'Float64',
            'Voice_Critical': 'Int64',
            'Video_Fair': 'Float64',
            'Video_Critical': 'Float64',
            'Transactional_Fair': 'Int64',
            'Transactional_Critical': 'Int64',
        },
        time_start=None, time_end=None,
        keyfields=('MetricName',),
        scope_field=None, scope_domain='reference',
        identity_attribute=None,
        allows_all_reference=True,
    ),
    "41000010": LiveRoute(
        dataset_id="41000010", source_kind="Event",
        field_types={
            'timestamp': 'Timestamp',
            'metric': 'String',
            'value': 'Float64',
            'labels': 'Object',
        },
        time_start='timestamp', time_end=None,
        keyfields=('metric', 'labels', 'timestamp'),
        scope_field='labels.logical_id', scope_domain='sdwan',
        identity_attribute='logical_id',
        allows_all_reference=False,
    ),
    "41000012": LiveRoute(
        dataset_id="41000012", source_kind="Event",
        field_types={
            'timestamp': 'Timestamp',
            'metric': 'String',
            'value': 'Float64',
            'Voice_Fair': 'Float64',
            'Voice_Critical': 'Int64',
            'VoiceScore': 'Int64',
            'Video_Fair': 'Float64',
            'Video_Critical': 'Float64',
            'VideoScore': 'Int64',
            'Transactional_Fair': 'Int64',
            'Transactional_Critical': 'Int64',
            'TransactionalScore': 'Int64',
            'metric_type': 'String',
            'metric_direction': 'String',
            'labels': 'Object',
        },
        time_start='timestamp', time_end=None,
        keyfields=('metric', 'labels', 'timestamp'),
        scope_field='labels.logical_id', scope_domain='sdwan',
        identity_attribute='logical_id',
        allows_all_reference=False,
    ),
    "41000013": LiveRoute(
        dataset_id="41000013", source_kind="Interval",
        field_types={
            '_c_valid_from': 'Timestamp',
            '_c_valid_to': 'Timestamp',
            'MetricName': 'String',
            'path_id': 'String',
            'Metric': 'String',
            'Direction': 'String',
            'Voice_Fair': 'Float64',
            'Voice_Critical': 'Float64',
            'Video_Fair': 'Float64',
            'Video_Critical': 'Float64',
            'Transactional_Fair': 'Float64',
            'Transactional_Critical': 'Float64',
        },
        time_start='_c_valid_from', time_end='_c_valid_to',
        keyfields=('path_id', 'MetricName', '_c_valid_from'),
        scope_field='path_id', scope_domain='reference',
        identity_attribute=None,
        allows_all_reference=True,
    ),
    "41000014": LiveRoute(
        dataset_id="41000014", source_kind="Event",
        field_types={
            'timestamp': 'Timestamp',
            'metric_type': 'String',
            'metric_direction': 'String',
            'value': 'Float64',
            'VoiceScore': 'Int64',
            'VideoScore': 'Int64',
            'TransactionalScore': 'Int64',
            'labels': 'Object',
        },
        time_start='timestamp', time_end=None,
        keyfields=('metric_type', 'metric_direction', 'labels', 'timestamp'),
        scope_field='labels.logical_id', scope_domain='sdwan',
        identity_attribute='logical_id',
        allows_all_reference=False,
    ),
    "41000015": LiveRoute(
        dataset_id="41000015", source_kind="Event",
        field_types={
            'timestamp': 'Timestamp',
            'VoiceScore': 'Int64',
            'VideoScore': 'Int64',
            'TransactionalScore': 'Int64',
            'labels': 'Object',
        },
        time_start='timestamp', time_end=None,
        keyfields=('labels', 'timestamp'),
        scope_field='labels.logical_id', scope_domain='sdwan',
        identity_attribute='logical_id',
        allows_all_reference=False,
    ),
    "41000006": LiveRoute(
        dataset_id="41000006", source_kind="Resource",
        field_types={
            'valid_from': 'Timestamp',
            'valid_to': 'Timestamp',
            'site_code': 'String',
            'campus_code': 'String',
            'tier': 'String',
            'division': 'String',
            'region': 'String',
            'operational_status': 'String',
            'id': 'String',
            'site_type': 'String',
            'status': 'String',
            'previous_site_codes': 'String',
            'site_name': 'String',
        },
        time_start='valid_from', time_end='valid_to',
        keyfields=('site_code', 'valid_from'),
        scope_field='site_code', scope_domain='sites',
        identity_attribute=None,
        projection=(
            'pick_col valid_from:row_start_time(), valid_to:row_end_time(), site_code, campus_code, tier, '
            'division, region, operational_status, id, site_type, status, previous_site_codes, site_name'
        ),
        allows_all_reference=True,
    ),
    "41000003": LiveRoute(
        dataset_id="41000003", source_kind="Event",
        field_types={
            'site_id': 'String',
            'site_hierarchy': 'String',
            'hierarchy_l2_country': 'String',
            'hierarchy_l3_state': 'String',
            'hierarchy_l4_city': 'String',
            'hierarchy_l5_site': 'String',
            'site_code': 'String',
            'site_type': 'String',
            'latitude': 'Float64',
            'longitude': 'Float64',
            'issue_count': 'Int64',
            'p1_issue_count': 'Int64',
            'p2_issue_count': 'Int64',
            'p3_issue_count': 'Int64',
            'p4_issue_count': 'Int64',
            'client_count': 'Int64',
            'client_good_health_count': 'Int64',
            'client_health_pct': 'Float64',
            'wireless_client_count': 'Int64',
            'wireless_client_good_health_count': 'Int64',
            'wireless_client_health_pct': 'Float64',
            'wireless_device_count': 'Int64',
            'wireless_device_good_health_count': 'Int64',
            'wireless_device_health_pct': 'Float64',
            'network_device_count': 'Int64',
            'network_device_good_health_count': 'Int64',
            'network_device_health_pct': 'Float64',
            'ap_device_count': 'Int64',
            'ap_device_good_health_count': 'Int64',
            'ap_device_health_pct': 'Float64',
            'wlc_device_count': 'Int64',
            'wlc_device_good_health_count': 'Int64',
            'wlc_device_health_pct': 'Float64',
            'client_data_usage_bytes': 'Float64',
            'poll_time': 'Timestamp',
        },
        time_start='poll_time', time_end=None,
        keyfields=('site_id', 'poll_time'),
        scope_field='site_id', scope_domain='wireless',
        identity_attribute='wireless_uuid',
        allows_all_reference=False,
    ),
    "41000020": LiveRoute(
        dataset_id="41000020", source_kind="Event",
        field_types={
            'test_time': 'Timestamp',
            'collected_at': 'Timestamp',
            'scout_id': 'String',
            'sub_type': 'String',
            'status': 'String',
            'latency_ms': 'Float64',
        },
        time_start='test_time', time_end=None,
        keyfields=('scout_id', 'sub_type', 'test_time'),
        scope_field='scout_id', scope_domain='controlup',
        identity_attribute=None,
        projection=(
            'pick_col test_time:row_start_time(), collected_at, scout_id, sub_type, status, latency_ms'
        ),
        allows_all_reference=False,
    ),
    "41000021": LiveRoute(
        dataset_id="41000021", source_kind="Event",
        field_types={
            'test_time': 'Timestamp',
            'collected_at': 'Timestamp',
            'scout_id': 'String',
            'sub_type': 'String',
            'status': 'String',
            'latency_ms': 'Float64',
        },
        time_start='test_time', time_end=None,
        keyfields=('scout_id', 'sub_type', 'test_time'),
        scope_field='scout_id', scope_domain='controlup',
        identity_attribute=None,
        projection=(
            'pick_col test_time:row_start_time(), collected_at, scout_id, sub_type, status, latency_ms'
        ),
        allows_all_reference=False,
    ),
}
LIVE_ROUTE_IDS = tuple(LIVE_ROUTES)


def get_live_route(dataset_id: str) -> LiveRoute:
    if not isinstance(dataset_id, str) or dataset_id not in LIVE_ROUTES:
        raise ValueError("unknown live native source route")
    return LIVE_ROUTES[dataset_id]


def build_live_manifest(route: LiveRoute, native_ids: tuple[str, ...], all_reference: bool = False) -> Manifest:
    if (not isinstance(native_ids, tuple) or type(all_reference) is not bool
            or any(not isinstance(value, str) or not value or value != value.strip()
                   or any(ord(char) < 32 for char in value) for value in native_ids)
            or len(set(native_ids)) != len(native_ids)):
        raise ValueError("native scope requires distinct explicit string identities")
    if all_reference:
        if not route.allows_all_reference or native_ids:
            raise ValueError("all-reference scope must be explicit and cannot include native IDs")
        opal = "filter true\n" + route.projection if route.projection else "filter true"
    else:
        if not native_ids or route.scope_field is None:
            raise ValueError("native scope must be nonempty or explicitly all-reference")
        opal = "filter " + " or ".join(
            f"{route.scope_field} = {json.dumps(value, ensure_ascii=True)}" for value in sorted(native_ids)
        )
        if route.projection:
            opal += "\n" + route.projection
    manifest = Manifest(
        version=LIVE_MANIFEST_VERSION, route_id=route.dataset_id, required_fields=list(route.fields),
        scope_kind=route.scope_kind, scope_version=LIVE_MANIFEST_VERSION,
        scope_hash=predicate_hash(opal), approved_filter=opal,
        approved_fields=route.fields if route.projection else (),
        approved_opal_sha256=predicate_hash(opal) if route.projection else None,
    )
    validate_route_opal(opal, scope_kind=manifest.scope_kind, approved_filter=opal,
                        approved_fields=manifest.approved_fields,
                        approved_opal_sha256=manifest.approved_opal_sha256)
    return manifest


def _timestamp_nanoseconds(value: Any) -> int:
    if not isinstance(value, str):
        raise ValueError("native timestamp must be a string")
    if re.fullmatch(r"[0-9]{19}", value):
        return int(value)
    match = _ISO_TIME.fullmatch(value)
    if match is None:
        raise ValueError("native timestamp requires explicit UTC and at most nanosecond precision")
    whole = datetime.fromisoformat(match.group(1)).replace(tzinfo=timezone.utc) - _EPOCH
    return (whole.days * 86400 + whole.seconds) * 1_000_000_000 + int((match.group(2) or "").ljust(9, "0"))


def _validate_number(value: Any, *, integer: bool) -> None:
    if type(value) not in (str, int, float, Decimal) or (
        isinstance(value, str) and _NUMBER.fullmatch(value) is None
    ):
        raise ValueError("native numeric field has invalid wire type or syntax")
    try:
        number = Decimal(str(value))
    except InvalidOperation as error:
        raise ValueError("native numeric field is invalid") from error
    if not number.is_finite() or (integer and number != number.to_integral_value()):
        raise ValueError("native numeric field must be finite and integer fields integral")


def _field_value(payload: Mapping[str, Any], field: str) -> Any:
    value = payload
    for part in field.split("."):
        if not isinstance(value, Mapping) or part not in value:
            raise ValueError("native source identity is missing")
        value = value[part]
    return value


def validate_route_payload(route: LiveRoute, payload: dict[str, Any], window: Window,
                           native_ids: tuple[str, ...] | None = None) -> None:
    if not isinstance(payload, dict) or set(payload) != set(route.fields):
        raise ValueError("native source schema fields changed")
    for field, kind in route.field_types.items():
        value = payload[field]
        if value is None and kind != "Object":
            continue
        if kind in ("Float64", "Int64"):
            _validate_number(value, integer=kind == "Int64")
        elif kind == "Timestamp":
            _timestamp_nanoseconds(value)
        elif kind == "String" and not isinstance(value, str):
            raise ValueError("native text field has invalid wire type")
        elif kind == "Object" and not isinstance(value, dict):
            raise ValueError("native object field has invalid wire type")
        elif kind == "Bool" and not (type(value) is bool or (isinstance(value, str) and value in ("true", "false"))):
            raise ValueError("native boolean field has invalid wire type")
    identities = tuple(field for field in ("metric", "labels", "MetricName", "path_id")
                       if field in route.fields)
    identities += (route.scope_field,) if route.scope_field else ()
    for field in identities:
        value = _field_value(payload, field)
        if value is None or (isinstance(value, str) and not value.strip()):
            raise ValueError("native source identity must be nonnull and nonempty")
    if route.scope_field:
        native_id = _field_value(payload, route.scope_field)
        if not isinstance(native_id, str) or not native_id.strip():
            raise ValueError("native source identity must be a nonempty string")
        if native_ids is not None and native_id not in native_ids:
            raise ValueError("native source identity is outside approved scope")
    if route.source_kind == "Table":
        return
    start = _timestamp_nanoseconds(payload[route.time_start])
    window_start = _timestamp_nanoseconds(window.start.isoformat())
    window_end = _timestamp_nanoseconds(window.end.isoformat())
    if route.source_kind == "Event":
        if not window_start <= start < window_end:
            raise ValueError("source event outside fixed partition")
        return
    end_value = payload[route.time_end]
    end = _timestamp_nanoseconds(end_value) if end_value is not None else None
    if end is not None and end <= start:
        raise ValueError("source validity end must follow start")
    if start >= window_end or (end is not None and end <= window_start):
        raise ValueError("source validity must overlap the query window")


def _row_value(row: LandingRow | Mapping[str, Any], field: str) -> Any:
    return row[field] if isinstance(row, Mapping) else getattr(row, field)


def validate_landed_route_row(row: LandingRow | Mapping[str, Any], window: Window,
                              native_ids: tuple[str, ...] | None = None) -> None:
    route = get_live_route(_row_value(row, "source_dataset_id"))
    if _row_value(row, "route_id") != route.dataset_id:
        raise ValueError("source route mismatch")
    payload = _row_value(row, "raw_payload")
    validate_route_payload(route, payload, window, native_ids)
    expected_time, expected_status = route.parse_source_time(payload)
    actual_time = _row_value(row, "source_event_time")
    if isinstance(actual_time, str):
        try:
            actual_time = datetime.fromisoformat(actual_time.replace("Z", "+00:00"))
        except ValueError as error:
            raise ValueError("landed source timestamp is invalid") from error
    if isinstance(actual_time, datetime) and actual_time.tzinfo is None:
        actual_time = actual_time.replace(tzinfo=timezone.utc)
    if actual_time != expected_time or _row_value(row, "source_event_time_status") != expected_status:
        raise ValueError("landed source timestamp does not match the native payload")


def source_event_key(row: LandingRow | Mapping[str, Any]) -> str:
    route = get_live_route(_row_value(row, "source_dataset_id"))
    payload = _row_value(row, "raw_payload")
    field_types = dict(route.field_types)
    key = [route.dataset_id] + [
        str(_timestamp_nanoseconds(payload[field])) if field_types[field] == "Timestamp" else payload[field]
        for field in route.keyfields
    ]
    encoded = json.dumps(key, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return hashlib.sha256(encoded).hexdigest()
