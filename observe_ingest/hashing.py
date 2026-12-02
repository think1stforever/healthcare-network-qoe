from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

from observe_ingest.types import Window

REFERENCE_AGGREGATE_GRAINS = {
    "41000003": ("site_code",),
    "41000001": ("site_code", "direction", "utc_hour"),
    "41000020": ("scout_id", "sub_type"),
    "41000021": ("scout_id", "sub_type"),
}


def payload_hash(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def build_landing_key(
    *,
    source_dataset_id: str,
    window: Window,
    incident_id: str | None,
    manifest_version: str,
    route_id: str,
    payload_hash: str,
    scope_hash: str | None = None,
) -> str:
    material = (
        source_dataset_id,
        window.start.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"),
        window.end.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"),
        incident_id or "",
        manifest_version,
        route_id,
    )
    if scope_hash is not None:
        material += (scope_hash,)
    material += (payload_hash,)
    return hashlib.sha256("\x1f".join(material).encode("utf-8")).hexdigest()


def build_context_hash(
    *,
    source_dataset_id: str,
    route_id: str,
    manifest_version: str,
    incident_id: str | None,
    window: Window,
    scope_hash: str | None,
) -> str:
    material = (
        source_dataset_id,
        route_id,
        manifest_version,
        incident_id or "",
        window.start.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"),
        window.end.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"),
        scope_hash or "",
    )
    return hashlib.sha256("\x1f".join(material).encode("utf-8")).hexdigest()


def schema_hash(schema: dict[str, Any]) -> str:
    canonical = json.dumps(schema, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def schema_descriptor(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: schema_descriptor(v) for k, v in value.items()}
    if isinstance(value, list):
        distinct: list[Any] = []
        for item in value:
            described = schema_descriptor(item)
            if described not in distinct:
                distinct.append(described)
        distinct.sort(key=lambda d: json.dumps(d, sort_keys=True))
        return {"[]": distinct}
    return type(value).__name__


def aggregate_grain_hash(payload: dict[str, Any], grain: tuple[str, ...]) -> str:
    values = [payload[name] for name in grain]
    canonical = json.dumps(values, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


FEATURE_SOURCE_IDENTITY_FIELDS = (
    "source_dataset_id",
    "route_id",
    "scope_kind",
    "scope_version",
    "scope_hash",
    "context_hash",
)


def _source_identity(identity: Mapping[str, Any]) -> dict[str, str]:
    if not isinstance(identity, Mapping):
        raise TypeError("source identity must be a mapping")
    normalized: dict[str, str] = {}
    for field in FEATURE_SOURCE_IDENTITY_FIELDS:
        raw = identity.get(field)
        if field == "scope_hash" and raw is None:
            raw = ""
        value = str(raw or "").strip()
        if not value and field != "scope_hash":
            raise ValueError(f"source identity field {field} must be non-empty")
        normalized[field] = value.lower() if field.endswith("hash") else value
    if not normalized["source_dataset_id"].isdigit():
        raise ValueError("source identity field source_dataset_id must be numeric")
    for field in ("scope_hash", "context_hash"):
        value = normalized[field]
        if value and (len(value) != 64 or any(character not in "0123456789abcdef" for character in value)):
            raise ValueError(f"source identity field {field} must be a SHA-256 digest")
    return normalized


def _source_identity_rows(
    source_identities: list[Mapping[str, Any]] | tuple[Mapping[str, Any], ...],
) -> list[dict[str, str]]:
    if not isinstance(source_identities, (list, tuple)) or not source_identities:
        raise ValueError("source identities must be a non-empty sequence")
    return [_source_identity(identity) for identity in source_identities]


def build_feature_context_hash(source_identities: list[Mapping[str, Any]] | tuple[Mapping[str, Any], ...]) -> str:
    identities = _source_identity_rows(source_identities)
    identities.sort(key=lambda identity: tuple(identity[field] for field in FEATURE_SOURCE_IDENTITY_FIELDS))
    canonical_identities = [
        tuple(identity[field] for field in FEATURE_SOURCE_IDENTITY_FIELDS)
        for identity in identities
    ]
    if len(canonical_identities) != len(set(canonical_identities)):
        raise ValueError("source identities must be unique")
    canonical = json.dumps(identities, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_feature_scope_hash(source_identities: list[Mapping[str, Any]] | tuple[Mapping[str, Any], ...]) -> str:
    identities = _source_identity_rows(source_identities)
    scope_fields = FEATURE_SOURCE_IDENTITY_FIELDS[:-1]
    scope_identities = [
        {field: identity[field] for field in scope_fields}
        for identity in identities
    ]
    scope_identities.sort(key=lambda identity: tuple(identity[field] for field in scope_fields))
    canonical = json.dumps(scope_identities, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def feature_source_dataset_ids(source_identities: list[Mapping[str, Any]] | tuple[Mapping[str, Any], ...]) -> list[str]:
    identities = _source_identity_rows(source_identities)
    return sorted({identity["source_dataset_id"] for identity in identities}, key=int)


def build_feature_materialization_id(
    *,
    feature_table: str,
    feature_version: str,
    opal_sha256: str,
    feature_context_hash: str,
    replay_mode: str,
    window: Window,
    ingest_run_id: str,
) -> str:
    if (
        not isinstance(feature_table, str)
        or not feature_table.startswith("QOE_FEAT_")
        or not feature_table.endswith("_5M")
    ):
        raise ValueError("feature_table must be a QOE_FEAT table name")
    if not feature_version or not feature_version.strip():
        raise ValueError("feature_version must be non-empty")
    for name, value in (("opal_sha256", opal_sha256), ("feature_context_hash", feature_context_hash)):
        if (
            not isinstance(value, str)
            or len(value) != 64
            or any(character not in "0123456789abcdef" for character in value.lower())
        ):
            raise ValueError(f"{name} must be a SHA-256 digest")
    if replay_mode not in {"as_known", "as_of_event"}:
        raise ValueError("replay_mode must be as_known or as_of_event")
    if not isinstance(ingest_run_id, str) or not ingest_run_id.strip():
        raise ValueError("ingest_run_id must be non-empty")
    if not isinstance(window, Window):
        raise TypeError("window must be a Window")
    start = window.start.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    end = window.end.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    material = [
        feature_table.upper(),
        feature_version,
        opal_sha256.lower(),
        feature_context_hash.lower(),
        replay_mode,
        start,
        end,
        ingest_run_id,
    ]
    canonical = json.dumps(material, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _feature_json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError("feature timestamps must have an explicit timezone")
        return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    if isinstance(value, bytes):
        return value.hex()
    raise TypeError(f"unsupported feature row value type: {type(value).__name__}")


def build_feature_row_set_hash(rows: list[Mapping[str, Any]] | tuple[Mapping[str, Any], ...]) -> str:
    if not isinstance(rows, (list, tuple)):
        raise TypeError("feature rows must be a sequence")
    canonical_rows = []
    for row in rows:
        if not isinstance(row, Mapping):
            raise TypeError("each feature row must be a mapping")
        stable_row = {str(key): value for key, value in row.items() if str(key).upper() != "CREATED_AT_UTC"}
        canonical_rows.append(json.dumps(
            stable_row,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
            default=_feature_json_value,
        ))
    canonical_rows.sort()
    canonical = json.dumps(canonical_rows, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
