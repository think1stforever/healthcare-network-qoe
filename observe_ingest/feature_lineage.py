from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from observe_ingest.feature_manifest import FeatureManifest, FeatureRoute
from observe_ingest.feature_site_resolution import SiteReferenceSnapshot, edge_registry_history_window
from observe_ingest.hashing import (
    FEATURE_SOURCE_IDENTITY_FIELDS,
    build_context_hash,
    build_feature_context_hash,
    build_feature_scope_hash,
    feature_source_dataset_ids,
)


def build_feature_source_identities(
    manifest: FeatureManifest,
    route: FeatureRoute,
    *,
    source_dataset_id: str | None = None,
    site_reference_snapshot: SiteReferenceSnapshot | None = None,
    registry_history: Sequence[Mapping[str, Any]] | None = None,
    sidecar_details: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[dict[str, Any], ...]:
    identities: dict[tuple[str, ...], dict[str, Any]] = {}
    source_inputs = list(route.source_inputs)
    if route.source_execution_mode == "per_source" and source_dataset_id is None:
        raise ValueError("per-source route requires one selected source dataset")
    if source_dataset_id is not None:
        source_inputs = [source for source in source_inputs if source.dataset_id == source_dataset_id]
        if len(source_inputs) != 1 or route.source_execution_mode != "per_source":
            raise ValueError("selected source is not a valid per-source feature export")
    source_windows = [
        (source, route.request_window, index if source_dataset_id is None else 0)
        for index, source in enumerate(source_inputs)
    ]
    supporting_offset = len(source_inputs)
    source_windows.extend(
        (source, route.request_window, supporting_offset + index)
        for index, source in enumerate(route.supporting_inputs)
    )
    if route.site_reference is not None:
        if site_reference_snapshot is None:
            raise ValueError("D7 feature lineage requires the resolved Sites reference snapshot")
        reference = route.site_reference
        source_windows.append((
            reference.site_source,
            site_reference_snapshot.query_window,
            supporting_offset + len(route.supporting_inputs),
        ))
        if site_reference_snapshot.reference_policy == "earliest_available_post_incident":
            if registry_history is None:
                raise ValueError("earliest post-incident Sites policy requires registry history")
            history_window = edge_registry_history_window(route.request_window.start, site_reference_snapshot)
            source_windows.append((
                reference.history_source,
                history_window,
                supporting_offset + len(route.supporting_inputs) + 1,
            ))
    for source, source_window, source_ordinal in source_windows:
        context_hash = build_context_hash(
            source_dataset_id=source.dataset_id,
            route_id=source.route_id,
            manifest_version=source.source_manifest_version,
            incident_id=manifest.incident_id,
            window=source_window,
            scope_hash=source.scope_hash or None,
        )
        identity = {
            "source_dataset_id": source.dataset_id,
            "route_id": source.route_id,
            "scope_kind": source.scope_kind,
            "scope_version": source.scope_version,
            "scope_hash": source.scope_hash,
            "context_hash": context_hash,
            "source_ordinal": source_ordinal,
            "source_detail": dict((sidecar_details or {}).get(source.input_name, {})),
        }
        key = tuple(identity[field] for field in FEATURE_SOURCE_IDENTITY_FIELDS)
        previous = identities.get(key)
        if previous is None or source_ordinal < previous["source_ordinal"]:
            identities[key] = identity
    return tuple(sorted(identities.values(), key=lambda item: item["source_ordinal"]))


def build_feature_source_lineage_rows(
    *,
    manifest: FeatureManifest,
    route: FeatureRoute,
    source_identities: Sequence[Mapping[str, Any]],
    feature_context_hash: str,
    feature_materialization_id: str,
    ingest_run_id: str,
) -> list[dict[str, Any]]:
    if build_feature_context_hash(tuple(source_identities)) != feature_context_hash:
        raise ValueError("feature context hash does not match its source identities")
    if len(feature_materialization_id) != 64 or any(ch not in "0123456789abcdef" for ch in feature_materialization_id):
        raise ValueError("feature materialization id must be a lowercase SHA-256 digest")
    if not isinstance(ingest_run_id, str) or not ingest_run_id.strip():
        raise ValueError("ingest_run_id must be non-empty")
    rows = []
    for identity in source_identities:
        scope_hash = str(identity.get("scope_hash") or "").strip().lower()
        row = {
            "feature_table": route.target_table,
            "feature_version": manifest.feature_version,
            "opal_sha256": route.opal_sha256,
            "feature_context_hash": feature_context_hash,
            "feature_materialization_id": feature_materialization_id,
            "source_dataset_id": str(identity["source_dataset_id"]),
            "route": str(identity["route_id"]),
            "source_ordinal": int(identity["source_ordinal"]),
            "scope_kind": str(identity["scope_kind"]),
            "scope_version": str(identity["scope_version"]),
            "scope_hash": scope_hash,
            "context_hash": str(identity["context_hash"]),
            "ingest_run_id": ingest_run_id,
            "source_detail": dict(identity.get("source_detail") or {}),
        }
        rows.append(row)
    return rows


__all__ = (
    "build_feature_source_identities",
    "build_feature_source_lineage_rows",
    "build_feature_context_hash",
    "build_feature_scope_hash",
    "feature_source_dataset_ids",
)
