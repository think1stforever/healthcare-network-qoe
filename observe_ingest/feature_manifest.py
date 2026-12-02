from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from observe_ingest.feature_rows import RAW_KEY_FIELDS
from observe_ingest.types import Window

FEATURE_MANIFEST_VERSION = "qoe-sample-features-v1"
BAU_FEATURE_MANIFEST_VERSION = "qoe-bau-7d-features-v1"
FEATURE_VERSION = "qoe-feat-v1"
INCIDENT_FEATURE_NAMES = (
    "sdwan_edge_heartbeat_5m", "sdwan_link_5m", "sdwan_path_5m",
    "wireless_site_5m", "controlup_test_5m", "qoe_collector_guard_5m", "sdwan_edge_quality_5m",
)
BAU_FEATURE_NAMES = (
    "sdwan_edge_heartbeat_5m", "sdwan_link_5m", "wireless_site_5m", "qoe_collector_guard_5m",
    "sdwan_edge_quality_5m",
)
BAU_DAYS = 7
REPLAY_MODES = ("as_known", "as_of_event")
EXPECTED_FEATURE_NAMES = INCIDENT_FEATURE_NAMES
INCIDENT_TARGET_TABLES = {
    "sdwan_edge_heartbeat_5m": "QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M",
    "sdwan_link_5m": "QOE_FEAT_SDWAN_LINK_5M",
    "sdwan_path_5m": "QOE_FEAT_SDWAN_PATH_5M",
    "wireless_site_5m": "QOE_FEAT_WIRELESS_SITE_5M",
    "controlup_test_5m": "QOE_FEAT_CONTROLUP_TEST_5M",
    "qoe_collector_guard_5m": "QOE_FEAT_COLLECTOR_GUARD_5M",
    "sdwan_edge_quality_5m": "QOE_FEAT_SDWAN_EDGE_QUALITY_5M",
}
BAU_TARGET_TABLES = {
    "sdwan_edge_heartbeat_5m": "QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M",
    "sdwan_link_5m": "QOE_FEAT_SDWAN_LINK_5M",
    "wireless_site_5m": "QOE_FEAT_WIRELESS_SITE_5M",
    "qoe_collector_guard_5m": "QOE_FEAT_COLLECTOR_GUARD_5M",
    "sdwan_edge_quality_5m": "QOE_FEAT_SDWAN_EDGE_QUALITY_5M",
}
FEATURE_PROFILES = {
    FEATURE_MANIFEST_VERSION: (
        INCIDENT_FEATURE_NAMES, INCIDENT_TARGET_TABLES, "qoe_incident_sample_features_v1.json",
    ),
    BAU_FEATURE_MANIFEST_VERSION: (
        BAU_FEATURE_NAMES, BAU_TARGET_TABLES, "qoe_bau_7d_features_v1.json",
    ),
}
_TARGET_TABLES = INCIDENT_TARGET_TABLES
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TARGET = re.compile(r"^QOE_FEAT_[A-Z0-9_]+_5M$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True)
class FeatureSource:
    input_name: str
    dataset_id: str
    route_id: str
    scope_kind: str
    scope_version: str
    scope_hash: str
    scope_filter_opal: str
    source_manifest_version: str


@dataclass(frozen=True)
class FeatureSiteReference:
    site_source: FeatureSource
    site_opal_file: str
    site_opal_sha256: str
    site_opal_text: str
    history_source: FeatureSource
    history_opal_file: str
    history_opal_sha256: str
    history_opal_text: str
    fallback_search_window: Window
    reference_policy: str


@dataclass(frozen=True)
class FeatureRoute:
    route_id: str
    feature_name: str
    target_table: str
    opal_file: str
    opal_sha256: str
    opal_text: str
    source_inputs: tuple[FeatureSource, ...]
    supporting_inputs: tuple[FeatureSource, ...]
    site_reference: FeatureSiteReference | None
    source_execution_mode: str
    grain_fields: tuple[str, ...]
    output_fields: tuple[str, ...]
    replay_modes: tuple[str, ...]
    request_window: Window
    feature_window: Window
    key_spec: dict[str, Any]
    unit_map_version: str | None

    @property
    def source_dataset_ids(self) -> tuple[str, ...]:
        sources = (*self.source_inputs, *self.supporting_inputs)
        if self.site_reference is not None:
            sources = (*sources, self.site_reference.site_source, self.site_reference.history_source)
        return tuple(sorted({source.dataset_id for source in sources}, key=int))

@dataclass(frozen=True)
class FeatureManifest:
    version: str
    feature_version: str
    incident_id: str
    timezone: str
    window_semantics: str
    routes: tuple[FeatureRoute, ...]
    raw: dict[str, Any]
    bau_day: int | None = None

    def route(self, route_id: str) -> FeatureRoute:
        for route in self.routes:
            if route.route_id == route_id or route.feature_name == route_id:
                return route
        raise KeyError(f"unknown feature route: {route_id}")


def _parse_timestamp(value: Any, field: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be an ISO-8601 UTC timestamp")
    parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None or parsed.utcoffset().total_seconds() != 0:
        raise ValueError(f"{field} must be UTC")
    return parsed


def _parse_window(data: Any, field: str) -> Window:
    if not isinstance(data, dict):
        raise ValueError(f"{field} must contain start_utc and end_utc")
    return Window(
        _parse_timestamp(data.get("start_utc"), f"{field}.start_utc"),
        _parse_timestamp(data.get("end_utc"), f"{field}.end_utc"),
    )


def _read_manifest(source: Any, package_root: str | Path | None) -> tuple[dict[str, Any], Path]:
    default_root = Path(__file__).resolve().parent
    package_root_resolved = Path(package_root or default_root).resolve()
    if source is None:
        path = default_root / "routes" / "qoe_incident_sample_features_v1.json"
        return json.loads(path.read_text(encoding="utf-8")), package_root_resolved
    if isinstance(source, dict):
        return source, package_root_resolved
    path = Path(source)
    if not path.is_absolute():
        path = package_root_resolved / path
    path = path.resolve()
    if package_root is not None:
        root = package_root_resolved
    else:
        root = path.parent.parent if path.parent.name == "routes" else path.parent
    return json.loads(path.read_text(encoding="utf-8")), root


def _parse_feature_sources(
    rows: list[Any],
    *,
    route_id: str,
    manifest_version: str,
    source_execution_mode: str,
    input_names: set[str],
    supporting: bool,
) -> tuple[FeatureSource, ...]:
    sources = []
    for source_row in rows:
        if not isinstance(source_row, dict):
            raise ValueError("feature source input must be an object")
        input_name = source_row.get("input_name")
        dataset_id = str(source_row.get("dataset_id") or "")
        source_route_id = source_row.get("route_id", route_id)
        scope_kind = source_row.get("scope_kind")
        scope_version = source_row.get("scope_version")
        scope_hash = source_row.get("scope_hash", "")
        scope_filter = source_row.get("scope_filter_opal", "")
        source_manifest_version = source_row.get("source_manifest_version", manifest_version)
        if not isinstance(input_name, str) or not _IDENT.fullmatch(input_name):
            raise ValueError("feature source input names must be safe identifiers")
        if supporting and input_name in input_names:
            raise ValueError("feature supporting input names must be unique")
        if not supporting and source_execution_mode == "combined" and input_name in input_names:
            raise ValueError("combined feature source input names must be unique")
        if not dataset_id.isdigit():
            raise ValueError("feature source dataset_id must be numeric")
        if not isinstance(source_route_id, str) or not source_route_id.strip():
            raise ValueError("feature source route_id is required")
        if not isinstance(scope_kind, str) or not scope_kind.strip():
            raise ValueError("feature source scope_kind is required")
        if not isinstance(scope_version, str) or not scope_version.strip():
            raise ValueError("feature source scope_version is required")
        if not isinstance(scope_hash, str):
            raise ValueError("feature source scope_hash must be a string")
        if scope_hash and not _SHA256.fullmatch(scope_hash):
            raise ValueError("feature source scope_hash must be a SHA-256 digest")
        if not isinstance(scope_filter, str):
            raise ValueError("feature source scope_filter_opal must be a string")
        if scope_filter and hashlib.sha256(scope_filter.encode("utf-8")).hexdigest() != scope_hash:
            raise ValueError("feature source scope hash does not match its predicate")
        if not isinstance(source_manifest_version, str) or not source_manifest_version.strip():
            raise ValueError("feature source manifest version is required")
        sources.append(FeatureSource(
            input_name=input_name,
            dataset_id=dataset_id,
            route_id=source_route_id,
            scope_kind=scope_kind,
            scope_version=scope_version,
            scope_hash=scope_hash,
            scope_filter_opal=scope_filter,
            source_manifest_version=source_manifest_version,
        ))
        input_names.add(input_name)
    return tuple(sources)


def _load_reference_opal(root: Path, opal_file: Any, expected_sha: Any, label: str) -> tuple[str, str, str]:
    if (
        not isinstance(opal_file, str)
        or not opal_file
        or Path(opal_file).is_absolute()
        or ".." in Path(opal_file).parts
    ):
        raise ValueError(f"{label} OPAL path must be package-relative")
    opal_path = (root / opal_file).resolve()
    if not opal_path.is_relative_to(root):
        raise ValueError(f"{label} OPAL path escapes the package root")
    try:
        opal_bytes = opal_path.read_bytes()
    except OSError as error:
        raise ValueError(f"{label} OPAL file is unavailable") from error
    actual_sha = hashlib.sha256(opal_bytes).hexdigest()
    if not isinstance(expected_sha, str) or not _SHA256.fullmatch(expected_sha) or actual_sha != expected_sha:
        raise ValueError(f"{label} OPAL SHA-256 mismatch")
    return opal_file, actual_sha, opal_bytes.decode("utf-8")


def _bau_day_route(route: FeatureRoute, day: int) -> FeatureRoute:
    """Slice a 7-day BAU route to day ``day``: a 24h feature window, the route's own lead-in kept.

    The registry inputs share the export window, so a BAU route's OPAL must take its registry as-of from that
    window (decision 136); a fixed as-of outside a day's window would drop every edge.
    """
    if route.feature_window.end - route.feature_window.start != timedelta(days=BAU_DAYS):
        raise ValueError(f"BAU feature window for {route.feature_name} must span exactly {BAU_DAYS} days")
    if "d7_asof_ns:int64(parse_isotime(" in route.opal_text:
        raise ValueError(f"BAU route {route.feature_name} pins a fixed registry as-of")
    lead_in = route.feature_window.start - route.request_window.start
    tail = route.request_window.end - route.feature_window.end
    day_start = route.feature_window.start + timedelta(days=day - 1)
    day_end = day_start + timedelta(days=1)
    return replace(
        route,
        request_window=Window(day_start - lead_in, day_end + tail),
        feature_window=Window(day_start, day_end),
    )


def load_feature_manifest(
    profile: str = FEATURE_MANIFEST_VERSION, *, source: Any = None,
    package_root: str | Path | None = None, bau_day: int | None = None,
) -> FeatureManifest:
    if not isinstance(profile, str) or profile not in FEATURE_PROFILES:
        raise ValueError("unsupported feature manifest profile")
    if profile == BAU_FEATURE_MANIFEST_VERSION:
        if type(bau_day) is not int or not 1 <= bau_day <= BAU_DAYS:
            raise ValueError(f"BAU_DAY 1..{BAU_DAYS} is required with the BAU feature manifest")
    elif bau_day is not None:
        raise ValueError("BAU_DAY is only allowed with the BAU feature manifest")
    expected_names, target_tables, manifest_filename = FEATURE_PROFILES[profile]
    selected_source = source if source is not None else Path("routes") / manifest_filename
    data, root = _read_manifest(selected_source, package_root)
    if not isinstance(data, dict):
        raise ValueError("feature manifest must be an object")
    if data.get("version") != profile:
        raise ValueError("feature manifest version does not match selected profile")
    if data.get("feature_version") != FEATURE_VERSION:
        raise ValueError("unsupported feature version")
    if data.get("timezone") != "UTC" or data.get("window_semantics") != "[start_utc,end_utc)":
        raise ValueError("feature manifest must pin UTC half-open windows")
    if not isinstance(data.get("incident_id"), str) or not data["incident_id"].strip():
        raise ValueError("feature manifest incident_id is required")
    raw_routes = data.get("routes")
    if not isinstance(raw_routes, list) or len(raw_routes) != len(expected_names):
        raise ValueError("feature manifest route count does not match selected profile")

    package_root_resolved = root.resolve()
    routes: list[FeatureRoute] = []
    seen_route_ids: set[str] = set()
    seen_names: set[str] = set()
    seen_targets: set[str] = set()
    for raw_route in raw_routes:
        if not isinstance(raw_route, dict):
            raise ValueError("feature route must be an object")
        route_id = raw_route.get("route_id")
        feature_name = raw_route.get("feature_name")
        if not isinstance(route_id, str) or not route_id.strip() or route_id in seen_route_ids:
            raise ValueError("feature route_id must be non-empty and unique")
        if feature_name not in expected_names or feature_name in seen_names:
            raise ValueError("feature_name is not in the selected profile or is duplicated")
        target_table = raw_route.get("target_table")
        if (
            target_table != target_tables[feature_name]
            or not isinstance(target_table, str)
            or not _TARGET.fullmatch(target_table)
        ):
            raise ValueError("feature target table does not match the contract")
        if target_table in seen_targets:
            raise ValueError("feature target tables must be unique")

        opal_file = raw_route.get("opal_file")
        if (
            not isinstance(opal_file, str)
            or not opal_file
            or Path(opal_file).is_absolute()
            or ".." in Path(opal_file).parts
        ):
            raise ValueError("feature OPAL path must be a package-relative path")
        opal_path = (package_root_resolved / opal_file).resolve()
        if not opal_path.is_relative_to(package_root_resolved):
            raise ValueError("feature OPAL path escapes the package root")
        try:
            opal_bytes = opal_path.read_bytes()
        except OSError as error:
            raise ValueError("feature OPAL file is unavailable") from error
        opal_sha256 = raw_route.get("opal_sha256")
        actual_sha256 = hashlib.sha256(opal_bytes).hexdigest()
        if not isinstance(opal_sha256, str) or not _SHA256.fullmatch(opal_sha256) or actual_sha256 != opal_sha256:
            raise ValueError(f"feature OPAL SHA-256 mismatch for {feature_name}")
        opal_text = opal_bytes.decode("utf-8")

        source_rows = raw_route.get("source_inputs")
        if not isinstance(source_rows, list) or not source_rows:
            raise ValueError(f"feature route {feature_name} requires source inputs")
        source_execution_mode = raw_route.get("source_execution_mode", "combined")
        if source_execution_mode not in {"combined", "per_source"}:
            raise ValueError("source_execution_mode must be combined or per_source")
        input_names: set[str] = set()
        sources = _parse_feature_sources(
            source_rows,
            route_id=route_id,
            manifest_version=data["version"],
            source_execution_mode=source_execution_mode,
            input_names=input_names,
            supporting=False,
        )
        supporting_rows = raw_route.get("supporting_inputs", [])
        if not isinstance(supporting_rows, list):
            raise ValueError("feature supporting_inputs must be a list")
        supporting_sources = _parse_feature_sources(
            supporting_rows,
            route_id=route_id,
            manifest_version=data["version"],
            source_execution_mode=source_execution_mode,
            input_names=input_names,
            supporting=True,
        )
        raw_site_reference = raw_route.get("site_reference")
        site_reference = None
        if raw_site_reference is not None:
            if not isinstance(raw_site_reference, dict):
                raise ValueError("feature site_reference must be an object")
            site_sources = _parse_feature_sources(
                [raw_site_reference.get("site_source")],
                route_id=route_id,
                manifest_version=data["version"],
                source_execution_mode=source_execution_mode,
                input_names=input_names,
                supporting=True,
            )
            history_sources = _parse_feature_sources(
                [raw_site_reference.get("history_source")],
                route_id=route_id,
                manifest_version=data["version"],
                source_execution_mode=source_execution_mode,
                input_names=input_names,
                supporting=True,
            )
            site_opal_file, site_opal_sha256, site_opal_text = _load_reference_opal(
                package_root_resolved,
                raw_site_reference.get("site_opal_file"),
                raw_site_reference.get("site_opal_sha256"),
                "Sites reference",
            )
            history_opal_file, history_opal_sha256, history_opal_text = _load_reference_opal(
                package_root_resolved,
                raw_site_reference.get("history_opal_file"),
                raw_site_reference.get("history_opal_sha256"),
                "edge registry history",
            )
            site_source = site_sources[0]
            history_source = history_sources[0]
            if f"@{site_source.input_name} {{" not in site_opal_text:
                raise ValueError("Sites reference binding is not referenced by pinned OPAL")
            if f"@{history_source.input_name} {{" not in history_opal_text:
                raise ValueError("edge history binding is not referenced by pinned OPAL")
            reference_policy = raw_site_reference.get("reference_policy")
            if reference_policy != "earliest_available_post_incident":
                raise ValueError("unsupported Sites reference policy")
            site_reference = FeatureSiteReference(
                site_source=site_source,
                site_opal_file=site_opal_file,
                site_opal_sha256=site_opal_sha256,
                site_opal_text=site_opal_text,
                history_source=history_source,
                history_opal_file=history_opal_file,
                history_opal_sha256=history_opal_sha256,
                history_opal_text=history_opal_text,
                fallback_search_window=_parse_window(
                    raw_site_reference.get("fallback_search_window"),
                    f"{feature_name}.site_reference.fallback_search_window",
                ),
                reference_policy=reference_policy,
            )


        grain_fields = raw_route.get("grain_fields")
        output_fields = raw_route.get("output_fields")
        replay_modes = raw_route.get("replay_modes")
        if (
            not isinstance(grain_fields, list)
            or not grain_fields
            or any(not isinstance(field, str) or not field for field in grain_fields)
        ):
            raise ValueError(f"feature route {feature_name} requires grain fields")
        if (
            not isinstance(output_fields, list)
            or not output_fields
            or any(not isinstance(field, str) or not field for field in output_fields)
        ):
            raise ValueError(f"feature route {feature_name} requires output fields")
        if RAW_KEY_FIELDS.intersection(output_fields):
            raise ValueError(f"feature route {feature_name} contains a raw identity field")
        if not set(grain_fields).issubset(set(output_fields)):
            raise ValueError(f"feature route {feature_name} grain fields must be output fields")
        if (
            not isinstance(replay_modes, list)
            or not replay_modes
            or not set(replay_modes).issubset(REPLAY_MODES)
        ):
            raise ValueError(f"feature route {feature_name} has invalid replay modes")
        key_spec = raw_route.get("key_spec", {})
        if not isinstance(key_spec, dict):
            raise ValueError("feature key_spec must be an object")
        if RAW_KEY_FIELDS.intersection(key_spec.keys()):
            raise ValueError("feature key_spec may not expose raw identity fields")
        unit_map_version = raw_route.get("unit_map_version")
        if unit_map_version is not None and (not isinstance(unit_map_version, str) or not unit_map_version.strip()):
            raise ValueError("unit_map_version must be null or a non-empty string")

        request_window = _parse_window(raw_route.get("request_window"), f"{feature_name}.request_window")
        feature_window = _parse_window(raw_route.get("feature_window"), f"{feature_name}.feature_window")
        if site_reference is not None and site_reference.fallback_search_window.start < feature_window.start:
            raise ValueError("Sites fallback search window must begin within or after the feature window")
        if feature_window.start < request_window.start or feature_window.end > request_window.end:
            raise ValueError(f"feature window for {feature_name} must be inside its request window")
        routes.append(FeatureRoute(
            route_id=route_id,
            feature_name=feature_name,
            target_table=target_table,
            opal_file=opal_file,
            opal_sha256=opal_sha256,
            opal_text=opal_text,
            source_inputs=tuple(sources),
            supporting_inputs=tuple(supporting_sources),
            site_reference=site_reference,
            source_execution_mode=source_execution_mode,
            grain_fields=tuple(grain_fields),
            output_fields=tuple(output_fields),
            replay_modes=tuple(replay_modes),
            request_window=request_window,
            feature_window=feature_window,
            key_spec=key_spec,
            unit_map_version=unit_map_version,
        ))
        seen_route_ids.add(route_id)
        seen_names.add(feature_name)
        seen_targets.add(target_table)
    if seen_names != set(expected_names):
        raise ValueError("feature manifest route set does not match selected profile")
    if bau_day is not None:
        routes = [_bau_day_route(route, bau_day) for route in routes]
    return FeatureManifest(
        version=data["version"],
        feature_version=data["feature_version"],
        incident_id=data["incident_id"],
        timezone=data["timezone"],
        window_semantics=data["window_semantics"],
        routes=tuple(routes),
        raw=data,
        bau_day=bau_day,
    )
