from __future__ import annotations

from typing import Any

from observe_ingest.types import Manifest


def load_manifest(source: Any) -> Manifest:
    if isinstance(source, Manifest):
        return source
    if isinstance(source, dict):
        for field_name in ("version", "route_id", "required_fields"):
            if field_name not in source:
                raise ValueError(f"manifest missing required field: {field_name}")
        return Manifest(
            version=str(source["version"]),
            route_id=str(source["route_id"]),
            required_fields=list(source["required_fields"]),
            baseline_schema_hash=source.get("baseline_schema_hash"),
            scope_version=source.get("scope_version"),
            scope_kind=str(source.get("scope_kind", "unscoped")),
            scope_hash=source.get("scope_hash"),
            approved_filter=source.get("approved_filter"),
            approved_fields=tuple(source.get("approved_fields", ())),
            approved_opal_sha256=source.get("approved_opal_sha256"),
        )
    raise TypeError(f"unsupported manifest source: {type(source).__name__}")
