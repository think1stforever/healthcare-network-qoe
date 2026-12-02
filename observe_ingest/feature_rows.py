from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from observe_ingest.feature_site_resolution import (
    SiteReferenceSnapshot,
    format_reference_as_of,
    resolve_edge_site,
    state_prefix_for_site,
)


class FeatureIdentityError(RuntimeError):
    pass


RAW_KEY_FIELDS = frozenset({
    "edge_key_material",
    "link_key_material",
    "link_name_material",
    "path_key_material",
    "path_peer_material",
    "scout_key_material",
    "logical_id_material",
    "logical_id",
    "logicalId",
    "labels",
    "edge_name",
    "edge_site_candidate1",
    "edge_site_candidate2",
    "edge_scout_site_match",
    "edge_scout_site_valid_from",
    "edge_registry_name",
    "edge_raw_site_code",
    "edge_valid_from",
    "edge_valid_to",
    "vceLinkName",
    "vcePathPeerName",
})

_FEATURE_ID_PLANS = {
    "sdwan_edge_heartbeat_5m": "edge",
    "sdwan_link_5m": "link",
    "sdwan_path_5m": "path",
    "controlup_test_5m": "scout",
    "wireless_site_5m": None,
    "qoe_collector_guard_5m": None,
    "sdwan_edge_quality_5m": "edge",
}
_PEER_ALIASES: dict[str, str] = {}


def _without_staged_prefix(value: object) -> str:
    result = str(value or "").strip()
    while result.startswith("Staged_"):
        result = result[len("Staged_"):].strip()
    return result


def normalize_peer(peer: object, alias_map: Mapping[str, str] | None = None) -> str:
    value = _without_staged_prefix(peer)
    aliases = _PEER_ALIASES if alias_map is None else alias_map
    alias_index = {
        _without_staged_prefix(alias).casefold(): _without_staged_prefix(canonical)
        for alias, canonical in aliases.items()
    }
    return alias_index.get(value.casefold(), value)


def _material(row: Mapping[str, Any], name: str) -> str:
    value = row.get(name)
    if value is None or not str(value).strip():
        raise FeatureIdentityError("unresolved feature identity")
    return str(value)


def sanitize_feature_row(
    feature_name: str,
    source_row: Mapping[str, Any],
    *,
    alias_map: Mapping[str, str] | None = None,
    approved_fields: Sequence[str],
    site_reference: SiteReferenceSnapshot | None = None,
    registry_history: Sequence[Mapping[str, Any]] = (),
    incident_start_utc: datetime | None = None,
) -> dict[str, Any]:
    if feature_name not in _FEATURE_ID_PLANS:
        raise ValueError("unknown feature name")
    if not isinstance(source_row, Mapping):
        raise TypeError("feature source row must be a mapping")
    if not isinstance(approved_fields, (list, tuple, set, frozenset)) or not approved_fields:
        raise ValueError("feature output allowlist is required")
    if RAW_KEY_FIELDS.intersection(approved_fields):
        raise FeatureIdentityError("raw identity fields are forbidden in feature output")

    row = dict(source_row)
    if feature_name in {
        "sdwan_edge_heartbeat_5m", "sdwan_link_5m", "sdwan_path_5m", "sdwan_edge_quality_5m",
    } and site_reference is not None:
        if incident_start_utc is None:
            raise ValueError("incident_start_utc is required for the D7 site resolver")
        resolution = resolve_edge_site(
            row,
            site_reference=site_reference,
            registry_history=registry_history,
            incident_start_utc=incident_start_utc,
        )
        row["site_code"] = resolution.site_code
        row["reference_as_of_utc"] = format_reference_as_of(resolution.reference_as_of_utc)
        row["reference_policy"] = resolution.reference_policy
        row["state_prefix"] = state_prefix_for_site(resolution.site_code)
    plan = _FEATURE_ID_PLANS[feature_name]
    generated: dict[str, Any] = {}
    row.pop("scout_id", None)

    if plan in {"edge", "link", "path"}:
        edge_id = _material(row, "edge_key_material")
        generated["edge_id"] = edge_id
        if plan == "link":
            link_name = _material(row, "link_name_material")
            generated["link_id"] = f"{edge_id}|{link_name}"
        elif plan == "path":
            peer = normalize_peer(_material(row, "path_peer_material"), alias_map)
            if not peer:
                raise FeatureIdentityError("unresolved feature identity")
            generated["path_id"] = f"{edge_id}|{peer}"
    elif plan == "scout":
        generated["scout_id"] = _material(row, "scout_key_material")

    for field in RAW_KEY_FIELDS:
        row.pop(field, None)
    row.update(generated)
    allowed = set(approved_fields)
    if not set(generated).issubset(allowed):
        raise FeatureIdentityError("feature identity columns are not approved")
    row = {name: value for name, value in row.items() if name in allowed}
    if RAW_KEY_FIELDS.intersection(row):
        raise FeatureIdentityError("raw identity fields are forbidden in feature output")
    return row
