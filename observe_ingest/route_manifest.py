from __future__ import annotations

import json
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from importlib.resources import files
from pathlib import Path
from typing import Any

from observe_ingest.scope import PATH_ID_EXPRESSION, PATH_METRIC_FILTER, validate_filter_only_opal, validate_route_opal

ROUTE_CLASSES = (
    "raw_required",
    "observe_transformed_required",
    "reference_snapshot",
    "optional_validation",
    "excluded",
)
CORE_V1_DATASET_IDS = (
    "41000001",
    "41000016",
    "41000009",
    "41000010",
    "41000008",
    "41000007",
    "41000011",
    "41000012",
    "41000013",
    "41000014",
    "41000015",
    "41000002",
    "41000006",
)
E2E_MANIFEST_VERSION = "qoe-v1-e2e-sample"
E2E_SCOPE_VERSION = "sample-site-scope-v2"
E2E_SECONDARY_SITE_CODES = (
    "MECLIN1",
    "MECLIN2",
    "MECLIN3",
    "MECLIN4",
    "MECLIN8",
    "MECLIN9",
    "MECLN10",
    "MECLN11",
    "MECLN12",
    "MECLN13",
    "MECLN14",
    "MECLN15",
    "MEDIAG1",
    "MEDIAG2",
    "MEHOSP1",
    "MEHOSP2",
    "MEHOSP3",
    "MEOFFC1",
)
E2E_PRIMARY_SITE_CODES = ("MECLIN5", "MECLIN6", "MECLIN7")
E2E_EDGE_PREFIXES = (
    "MEHOSP1",
    "MECLIN1",
    "MEHOSP2",
    "MEHOSP3",
    "MECLIN2",
    "MEOFFC1",
    "MECLIN3",
    "MECLIN4",
    "MECLIN5",
    "MECLIN6",
    "MECLIN7",
)
E2E_ALL_SITE_CODES = (*E2E_SECONDARY_SITE_CODES, *E2E_PRIMARY_SITE_CODES)
E2E_SITE_SCOPE = {
    "version": E2E_SCOPE_VERSION,
    "secondary_list": {
        "source": "sample_region_affected_sites.csv",
        "version": "sample-region-affected-sites-v1",
        "site_codes": list(E2E_SECONDARY_SITE_CODES),
    },
    "primary_list": {
        "version": "sample-primary-sites-v1",
        "site_codes": list(E2E_PRIMARY_SITE_CODES),
    },
    "owned_edge_prefixes": list(E2E_EDGE_PREFIXES),
    "all_site_codes": list(E2E_ALL_SITE_CODES),
    "primary_site_expectations": {
        "owned_edge_count_per_site": 1,
        "sdwan_event_rows": "expected",
        "edge_device_rows": "expected",
        "site_context_rows_per_site": "expected",
        "wireless_rows_per_site": 0,
        "wireless_zero_is_expected": True,
        "other_route_rows": "none_expected",
    },
}
E2E_DATASET_IDS = (
    "41000001",
    "41000009",
    "41000010",
    "41000011",
    "41000012",
    "41000014",
    "41000015",
    "41000016",
    "41000013",
    "41000008",
    "41000007",
    "41000002",
    "41000006",
    "41000003",
)
RAW_V1_DATASET_IDS = frozenset(("41000001", "41000016"))
STATIC_REFERENCE_DATASET_IDS = frozenset(("41000008", "41000007"))
VERIFIED_TIME_FIELDS = {
    "41000001": "timestamp",
    "41000016": "timestamp",
    "41000009": "_c_valid_from",
    "41000010": "timestamp",
    "41000011": "timestamp",
    "41000012": "timestamp",
    "41000013": "_c_valid_from",
    "41000014": "timestamp",
    "41000015": "timestamp",
    "41000002": "Valid From",
    "41000006": "Valid From",
    "41000003": "poll_time",
    "41000017": "_c_valid_from",
}
OBSERVE_METADATA_TIME_FIELDS = {
    "41000001": "timestamp",
    "41000009": "_c_valid_from",
    "41000010": "timestamp",
    "41000003": "poll_time",
    "41000002": "Valid From",
}
V1_ROUTE_CONTRACT = {
    "41000001": "raw_required",
    "41000016": "raw_required",
    "41000009": "observe_transformed_required",
    "41000010": "observe_transformed_required",
    "41000008": "reference_snapshot",
    "41000007": "reference_snapshot",
    "41000011": "observe_transformed_required",
    "41000012": "observe_transformed_required",
    "41000013": "reference_snapshot",
    "41000014": "observe_transformed_required",
    "41000015": "observe_transformed_required",
    "41000002": "reference_snapshot",
    "41000006": "reference_snapshot",
}
E2E_PROJECTION_TABLES = {
    "41000001": "QOE_NORMALIZED_METRIC",
    "41000016": None,
    "41000009": "QOE_FEATURE_5M",
    "41000010": "QOE_FEATURE_5M",
    "41000003": "QOE_FEATURE_5M",
    "41000011": "QOE_COMPONENT_SCORE",
    "41000012": "QOE_COMPONENT_SCORE",
    "41000014": "QOE_COMPONENT_SCORE",
    "41000015": "QOE_COMPONENT_SCORE",
    "41000002": "QOE_ENTITY_SNAPSHOT",
    "41000006": "QOE_ENTITY_SNAPSHOT",
    "41000008": "QOE_REFERENCE_SNAPSHOT",
    "41000007": "QOE_REFERENCE_SNAPSHOT",
    "41000013": "QOE_REFERENCE_SNAPSHOT",
}
_REQUIRED_ROUTE_FIELDS = (
    "dataset_id",
    "canonical_name",
    "purpose",
    "source_type",
    "route_class",
    "included_in_v1",
    "owner_role",
    "cadence",
    "time_field",
    "extraction_window",
    "lookback",
    "retention",
    "privacy",
    "failure",
    "landing_table",
    "projection_table",
    "definition_version",
)
_REQUIRED_NESTED_FIELDS = {
    "cadence": ("basis", "status"),
    "time_field": ("field", "semantics", "status"),
    "extraction_window": ("timezone", "semantics", "bounds"),
    "lookback": ("duration", "status", "basis"),
    "retention": ("duration_days", "status", "basis"),
    "privacy": ("classification", "approval_status", "permitted_content"),
    "failure": ("on_api_failure", "on_row_cap", "promotion"),
    "definition_version": ("value", "status"),
}
_TARGET_MAP_CONTRACT = {
    "raw_payloads": "OBSERVE_RAW_LANDING",
    "run_watermark_errors": "OBSERVE_INGEST_RUN",
    "typed_normalized_metrics": "QOE_NORMALIZED_METRIC",
    "observe_five_minute_features": "QOE_FEATURE_5M",
    "entity_and_site_context": "QOE_ENTITY_SNAPSHOT",
    "component_and_traffic_class_scores": "QOE_COMPONENT_SCORE",
    "versioned_reference_rows": "QOE_REFERENCE_SNAPSHOT",
    "event_time_replay_control_planned": "QOE_REPLAY_RUN",
    "event_time_replay_snapshots_planned": "QOE_REPLAY_SNAPSHOT",
}


@dataclass(frozen=True)
class RouteEntry:
    dataset_id: str
    canonical_name: str
    purpose: str
    source_type: str
    route_class: str
    included_in_v1: bool
    owner_role: str
    cadence: dict[str, Any]
    time_field: dict[str, Any]
    extraction_window: dict[str, Any]
    lookback: dict[str, Any]
    retention: dict[str, Any]
    privacy: dict[str, Any]
    failure: dict[str, Any]
    landing_table: str
    projection_table: str | None
    definition_version: dict[str, Any]
    scope: dict[str, Any] = dataclass_field(default_factory=dict)
    route_id: str | None = None


@dataclass(frozen=True)
class RouteManifest:
    version: str
    status: str
    timezone: str
    window_semantics: str
    incident_id: str
    incident_window_status: str
    route_classes: tuple[str, ...]
    v1_dataset_ids: tuple[str, ...]
    routes: tuple[RouteEntry, ...]
    target_map: dict[str, str]
    scoring_authority: dict[str, str]
    health_check: dict[str, Any]
    reconciliation_contract: dict[str, Any]
    e2e_dataset_ids: tuple[str, ...] = ()
    incident_window: dict[str, str] = dataclass_field(default_factory=dict)
    scope_version: str | None = None
    site_scope: dict[str, Any] = dataclass_field(default_factory=dict)

    @property
    def v1_routes(self) -> tuple[RouteEntry, ...]:
        selected = set(self.v1_dataset_ids)
        return tuple(route for route in self.routes if route.dataset_id in selected)

    @property
    def run_dataset_ids(self) -> tuple[str, ...]:
        return self.e2e_dataset_ids or self.v1_dataset_ids

    @property
    def run_routes(self) -> tuple[RouteEntry, ...]:
        selected = set(self.run_dataset_ids)
        return tuple(route for route in self.routes if route.dataset_id in selected)

    def route_for(self, dataset_id: str, route_id: str | None = None) -> RouteEntry:
        for route in self.routes:
            if route.dataset_id == dataset_id and (route_id is None or route.route_id == route_id):
                return route
        raise KeyError(dataset_id)


def load_route_manifest(source: Any = None, version: str | None = None) -> RouteManifest:
    data = _load_data(source, version)
    _validate_manifest(data)
    routes = tuple(
        RouteEntry(
            **{field: item[field] for field in _REQUIRED_ROUTE_FIELDS},
            scope=dict(item.get("scope", {})),
            route_id=item.get("route_id"),
        )
        for item in data["routes"]
    )
    if version is not None and data["version"] != version:
        raise ValueError("requested route manifest version does not match its content")
    return RouteManifest(
        version=data["version"],
        status=data["status"],
        timezone=data["timezone"],
        window_semantics=data["window_semantics"],
        incident_id=data["incident_id"],
        incident_window_status=data["incident_window_status"],
        route_classes=tuple(data["route_classes"]),
        v1_dataset_ids=tuple(data["v1_dataset_ids"]),
        routes=routes,
        target_map=dict(data["target_map"]),
        scoring_authority=dict(data["scoring_authority"]),
        health_check=dict(data["health_check"]),
        reconciliation_contract=dict(data["reconciliation_contract"]),
        e2e_dataset_ids=tuple(data.get("e2e_dataset_ids", ())),
        incident_window=dict(data.get("incident_window", {})),
        scope_version=data.get("scope_version"),
        site_scope=dict(data.get("site_scope", {})),
    )


def _load_data(source: Any, version: str | None = None) -> dict[str, Any]:
    if source is None:
        if version in (None, "qoe-v1.0.0"):
            filename = "qoe_v1.json"
        elif version == "qoe-sample-controlup-v1":
            filename = "qoe_v1_e2e_sample_controlup.json"
        elif version == "qoe-sample-baselines-v1":
            filename = "qoe_incident_sample_baselines_v1.json"
        elif version == E2E_MANIFEST_VERSION:
            filename = "qoe_v1_e2e_sample.json"
        else:
            raise ValueError(f"unknown route manifest version: {version}")
        text = files("observe_ingest").joinpath("routes").joinpath(filename).read_text(encoding="utf-8")
        return json.loads(text)
    if isinstance(source, dict):
        return source
    if isinstance(source, (str, Path)):
        return json.loads(Path(source).read_text(encoding="utf-8"))
    raise TypeError(f"unsupported route manifest source: {type(source).__name__}")


def _validate_manifest(data: Any) -> None:
    if not isinstance(data, dict):
        raise TypeError("route manifest must be an object")
    if data.get("version") in {"qoe-sample-controlup-v1", "qoe-sample-baselines-v1"}:
        _validate_approved_manifest(data)
        return
    required_top_fields = (
        "version",
        "status",
        "timezone",
        "window_semantics",
        "incident_id",
        "incident_window_status",
        "route_classes",
        "v1_dataset_ids",
        "routes",
        "target_map",
        "scoring_authority",
        "health_check",
        "reconciliation_contract",
    )
    for field in required_top_fields:
        if field not in data:
            raise ValueError(f"route manifest missing required field: {field}")
    for field in ("version", "status", "timezone", "window_semantics", "incident_id", "incident_window_status"):
        if not isinstance(data[field], str) or not data[field].strip():
            raise ValueError(f"route manifest field {field} must be a non-empty string")
    if data["timezone"] != "UTC" or data["window_semantics"] != "[start_utc,end_utc)":
        raise ValueError("route manifest must use UTC half-open windows")
    if not isinstance(data["route_classes"], list) or tuple(data["route_classes"]) != ROUTE_CLASSES:
        raise ValueError("route_classes must list each supported route class exactly once")
    if not isinstance(data["routes"], list) or not data["routes"]:
        raise ValueError("routes must be a non-empty list")
    if not isinstance(data["v1_dataset_ids"], list):
        raise ValueError("v1_dataset_ids must be a list")
    if len(data["v1_dataset_ids"]) != len(set(data["v1_dataset_ids"])):
        raise ValueError("v1_dataset_ids must be unique")
    if tuple(data["v1_dataset_ids"]) != CORE_V1_DATASET_IDS:
        raise ValueError("v1_dataset_ids must match the ordered 13-dataset blueprint core route")
    is_e2e = data["version"] == E2E_MANIFEST_VERSION
    if is_e2e:
        if data.get("scope_version") != E2E_SCOPE_VERSION:
            raise ValueError("e2e manifest scope_version must match its site scope version")
        if data.get("site_scope") != E2E_SITE_SCOPE:
            raise ValueError("e2e site lists and expected coverage must match the versioned contract")
        if tuple(data.get("e2e_dataset_ids", ())) != E2E_DATASET_IDS:
            raise ValueError("e2e_dataset_ids must match the ordered 14-route decision")
        if data.get("incident_window") != {
            "start_utc": "2026-09-15T20:45:00Z",
            "end_utc": "2026-09-16T04:15:00Z",
        }:
            raise ValueError("e2e manifest window must match the council decision")
    elif any(field in data for field in ("e2e_dataset_ids", "incident_window", "scope_version", "site_scope")):
        raise ValueError("e2e scope metadata is valid only in the e2e manifest")

    target_map = data["target_map"]
    if not isinstance(target_map, dict):
        raise ValueError("target_map must be an object")
    if set(target_map) != set(_TARGET_MAP_CONTRACT):
        raise ValueError("target_map keys must match the versioned logical target contract")
    for key, expected_target in _TARGET_MAP_CONTRACT.items():
        if target_map.get(key) != expected_target:
            raise ValueError(f"target_map target mismatch for {key}")
    scoring_authority = data["scoring_authority"]
    if not isinstance(scoring_authority, dict):
        raise ValueError("scoring_authority must be an object")
    for field in ("live_v1_authority", "snowflake_role", "promotion_gate"):
        if not isinstance(scoring_authority.get(field), str) or not scoring_authority[field].strip():
            raise ValueError(f"scoring_authority missing required field: {field}")
    health_check = data["health_check"]
    if not isinstance(health_check, dict):
        raise ValueError("health_check must be an object")
    if health_check.get("read_only") is not True or health_check.get("v1_dataset_ids_only") is not True:
        raise ValueError("health_check must be read-only and limited to the v1 dataset IDs")
    if (
        type(health_check.get("maximum_window_minutes")) is not int
        or not 1 <= health_check["maximum_window_minutes"] <= 5
    ):
        raise ValueError("health_check maximum_window_minutes must be between one and five")
    if (
        type(health_check.get("maximum_rows_per_dataset")) is not int
        or not 1 <= health_check["maximum_rows_per_dataset"] <= 1000
    ):
        raise ValueError("health_check maximum_rows_per_dataset must be between one and 1000")
    if not isinstance(health_check.get("status"), str) or not health_check["status"].strip():
        raise ValueError("health_check status must be a non-empty string")

    reconciliation_contract = data["reconciliation_contract"]
    if not isinstance(reconciliation_contract, dict):
        raise ValueError("reconciliation_contract must be an object")
    heartbeat = reconciliation_contract.get("sdwan_heartbeat")
    if not isinstance(heartbeat, dict):
        raise ValueError("reconciliation_contract must define sdwan_heartbeat")
    if heartbeat.get("dataset_id") != "41000001" or heartbeat.get("grain") != "edge":
        raise ValueError("heartbeat source must be raw dataset 41000001 at edge grain")
    if heartbeat.get("success_condition") != "any_non_null_path_or_link_metric_per_edge":
        raise ValueError("heartbeat source must count successful raw path or link polls")
    if heartbeat.get("failed_poll_placeholder_counts_as_success") is not False:
        raise ValueError("failed-poll placeholders must not count as heartbeat success")
    if heartbeat.get("decision_reference") != "qoe-audit/council/DECISION.md B2":
        raise ValueError("heartbeat contract must reference council decision B2")
    replacement_gate = heartbeat.get("derived_replacement_gate")
    if not isinstance(replacement_gate, dict) or replacement_gate != {
        "dataset_ids": ["41000009", "41000010"],
        "minimum_raw_parity": 0.995,
        "minimum_window_days": 7,
        "includes_first_failed_poll_case": True,
    }:
        raise ValueError("derived heartbeat replacement gate must match council decision B2")
    route_ids: list[str] = []
    included_ids: list[str] = []
    for index, route in enumerate(data["routes"]):
        if not isinstance(route, dict):
            raise ValueError(f"route at index {index} must be an object")
        for field in _REQUIRED_ROUTE_FIELDS:
            if field not in route:
                raise ValueError(f"route at index {index} missing required metadata: {field}")
        dataset_id = route["dataset_id"]
        if not isinstance(dataset_id, str) or not dataset_id.isdigit():
            raise ValueError(f"route at index {index} has invalid dataset_id")
        route_ids.append(dataset_id)
        route_class = route["route_class"]
        if not isinstance(route_class, str) or route_class not in ROUTE_CLASSES:
            raise ValueError(f"route {dataset_id} route_class must be exactly one supported string value")
        if type(route["included_in_v1"]) is not bool:
            raise ValueError(f"route {dataset_id} included_in_v1 must be boolean")
        if route["included_in_v1"]:
            included_ids.append(dataset_id)
            if route_class not in {"raw_required", "observe_transformed_required", "reference_snapshot"}:
                raise ValueError(f"route {dataset_id} cannot be included in v1 with route_class {route_class}")
        elif route_class not in {"optional_validation", "excluded"}:
            raise ValueError(f"route {dataset_id} outside v1 must be optional_validation or excluded")
        if "target_table" in route:
            raise ValueError(f"route {dataset_id} must use separate landing_table and projection_table fields")
        for field in ("canonical_name", "purpose", "source_type", "owner_role", "landing_table"):
            if not isinstance(route[field], str) or not route[field].strip():
                raise ValueError(f"route {dataset_id} missing required metadata: {field}")
        if route["landing_table"] != "OBSERVE_RAW_LANDING":
            raise ValueError(f"route {dataset_id} must land in OBSERVE_RAW_LANDING")
        projection_table = route["projection_table"]
        if projection_table is not None and (
            not isinstance(projection_table, str) or projection_table not in _TARGET_MAP_CONTRACT.values()
        ):
            raise ValueError(f"route {dataset_id} has an invalid projection target")
        for field, nested_fields in _REQUIRED_NESTED_FIELDS.items():
            value = route[field]
            if not isinstance(value, dict):
                raise ValueError(f"route {dataset_id} {field} must be an object")
            missing = [nested for nested in nested_fields if nested not in value]
            if missing:
                raise ValueError(f"route {dataset_id} {field} missing required metadata: {', '.join(missing)}")
            for nested in nested_fields:
                nested_value = value[nested]
                if nested == "field" and nested_value is None:
                    continue
                if nested == "duration" and nested_value is None:
                    continue
                if nested == "duration_days" and nested_value is None:
                    continue
                if nested == "value" and nested_value is None:
                    continue
                if not isinstance(nested_value, str) or not nested_value.strip():
                    raise ValueError(f"route {dataset_id} {field}.{nested} must be a non-empty string or explicit null")
        scope = route.get("scope", {})
        if not isinstance(scope, dict):
            raise ValueError(f"route {dataset_id} scope must be an object")
        filter_opal = scope.get("filter_opal")
        if filter_opal is not None:
            validate_filter_only_opal(filter_opal)
    if len(route_ids) != len(set(route_ids)):
        raise ValueError("duplicate dataset_id in routes")
    if set(included_ids) != set(data["v1_dataset_ids"]):
        raise ValueError("included v1 routes must match v1_dataset_ids exactly")
    by_id = {route["dataset_id"]: route for route in data["routes"]}
    if is_e2e:
        if tuple(route_ids) != E2E_DATASET_IDS:
            raise ValueError("e2e manifest must contain exactly the decision routes in order")
        for dataset_id, expected_projection in E2E_PROJECTION_TABLES.items():
            route = by_id.get(dataset_id)
            if route is None:
                raise ValueError(f"e2e route {dataset_id} is missing")
            if route["landing_table"] != "OBSERVE_RAW_LANDING":
                raise ValueError(f"e2e route {dataset_id} must land in OBSERVE_RAW_LANDING")
            if route.get("projection_table") != expected_projection:
                raise ValueError(f"e2e projection target mismatch for {dataset_id}")
            scope = route.get("scope", {})
            if not isinstance(scope.get("kind"), str) or not scope["kind"]:
                raise ValueError(f"e2e route {dataset_id} requires a scope kind")
        edge_filter = "filter " + " or ".join(
            f'starts_with(string(labels.edge_name), "{code}")' for code in E2E_EDGE_PREFIXES
        )
        edge_devices_filter = "filter " + " or ".join(
            f'starts_with(string(Name), "{code}")' for code in E2E_EDGE_PREFIXES
        )
        site_filter = "filter " + " or ".join(f'site_code = "{code}"' for code in E2E_ALL_SITE_CODES)
        for dataset_id in E2E_DATASET_IDS[:7]:
            if by_id[dataset_id]["scope"].get("filter_opal") != edge_filter:
                raise ValueError(f"e2e edge filter mismatch for {dataset_id}")
        path_scope = by_id["41000013"]["scope"]
        expected_path_scope = {
            "kind": "runtime_path_catalog",
            "filter_source_dataset_id": "41000001",
            "catalog_lookback": "24h",
            "path_metric_filter": PATH_METRIC_FILTER,
            "path_id_expression": PATH_ID_EXPRESSION,
            "expression_source": {
                "dataset_id": "41000013",
                "source": "dataset_definition",
                "retrieved_at": "2026-10-05",
            },
        }
        if any(path_scope.get(key) != value for key, value in expected_path_scope.items()):
            raise ValueError("e2e path catalog must match the verified threshold definition")
        if path_scope.get("filter_opal") not in (None, ""):
            raise ValueError("e2e path catalog filter must be generated at runtime")
        if by_id["41000002"]["scope"].get("filter_opal") != edge_devices_filter:
            raise ValueError("e2e Edge Devices filter must use all owned-edge prefixes")
        if any(by_id[dataset_id]["scope"].get("filter_opal") != site_filter for dataset_id in ("41000006", "41000003")):
            raise ValueError("e2e site_code filter must use all 21 site codes")
        sites_expectation = by_id["41000006"]["scope"].get("expected_primary_site_rows")
        wireless_absence = by_id["41000003"]["scope"].get("expected_absence")
        if sites_expectation != list(E2E_PRIMARY_SITE_CODES):
            raise ValueError("primary site context rows must be expected for Sites")
        if (
            not isinstance(wireless_absence, dict)
            or wireless_absence.get("site_codes") != list(E2E_PRIMARY_SITE_CODES)
            or not isinstance(wireless_absence.get("reason"), str)
            or not wireless_absence["reason"].strip()
        ):
            raise ValueError("primary-site Wireless absence must be explicit")
    else:
        for dataset_id in RAW_V1_DATASET_IDS:
            route = by_id.get(dataset_id)
            if (
                route is None
                or route["route_class"] != "raw_required"
                or route["landing_table"] != "OBSERVE_RAW_LANDING"
            ):
                raise ValueError(f"required raw route {dataset_id} is missing or misrouted")
        for dataset_id in STATIC_REFERENCE_DATASET_IDS:
            route = by_id.get(dataset_id)
            if (
                route is None
                or route["route_class"] != "reference_snapshot"
                or route["landing_table"] != "OBSERVE_RAW_LANDING"
                or route["projection_table"] != "QOE_REFERENCE_SNAPSHOT"
            ):
                raise ValueError(f"required static reference route {dataset_id} is missing or misrouted")
        for dataset_id, expected_class in V1_ROUTE_CONTRACT.items():
            route = by_id.get(dataset_id)
            if (
                route is None
                or not route["included_in_v1"]
                or route["route_class"] != expected_class
                or route["landing_table"] != "OBSERVE_RAW_LANDING"
                or route["projection_table"] != E2E_PROJECTION_TABLES[dataset_id]
            ):
                raise ValueError(f"v1 route mapping mismatch for {dataset_id}")
    verified_dataset_ids = (
        tuple(dataset_id for dataset_id in E2E_DATASET_IDS if dataset_id in VERIFIED_TIME_FIELDS)
        if is_e2e
        else tuple(VERIFIED_TIME_FIELDS)
    )
    for dataset_id in verified_dataset_ids:
        expected_field = VERIFIED_TIME_FIELDS[dataset_id]
        route = by_id.get(dataset_id)
        time_field = None if route is None else route["time_field"]
        if (
            time_field is None
            or time_field.get("field") != expected_field
            or time_field.get("status") != "verified_live_read_only"
        ):
            raise ValueError(f"verified Observe time field mismatch for {dataset_id}")
    for dataset_id, expected_field in OBSERVE_METADATA_TIME_FIELDS.items():
        time_field = by_id[dataset_id]["time_field"]
        metadata = time_field.get("metadata_verification")
        if (
            not isinstance(metadata, dict)
            or metadata.get("tool") != "observe-dataset-search"
            or metadata.get("mode") != "Regex"
            or metadata.get("field_list_contains") != expected_field
            or metadata.get("valid_from_field") != expected_field
        ):
            raise ValueError(f"Observe dataset metadata does not verify the time field for {dataset_id}")
    wireless_time_field = by_id["41000003"]["time_field"]
    wireless_key = wireless_time_field.get("site_key_verification")
    if (
        wireless_time_field.get("site_key") != "site_code"
        or not isinstance(wireless_key, dict)
        or wireless_key.get("tool") != "observe-dataset-search"
        or wireless_key.get("field_list_contains") != "site_code"
    ):
        raise ValueError("Wireless site key field must be verified as site_code")
    path_failure = by_id["41000009"]["failure"]
    if (
        path_failure.get("reconciliation_reference_dataset_id") != "41000001"
        or path_failure.get("observed_raw_row_retention_fraction") != 0.57
        or path_failure.get("availability_use") != "prohibited"
        or path_failure.get("reconciliation_decision_reference") != "qoe-audit/council/DECISION.md B12"
        or "41000001" not in path_failure.get("reconciliation_basis", "")
    ):
        raise ValueError("derived path retention must reconcile against raw dataset 41000001")


def _validate_approved_manifest(data: dict[str, Any]) -> None:
    filenames = {
        "qoe-sample-controlup-v1": "qoe_v1_e2e_sample_controlup.json",
        "qoe-sample-baselines-v1": "qoe_incident_sample_baselines_v1.json",
    }
    pinned = json.loads(files("observe_ingest").joinpath("routes", filenames[data["version"]]).read_text())
    if data != pinned:
        raise ValueError("manifest must match its approved pinned contract")
    for route in data["routes"]:
        scope = route["scope"]
        validate_route_opal(
            scope["filter_opal"],
            scope_kind=scope["kind"],
            approved_filter=scope["filter_opal"],
            approved_fields=tuple(scope["approved_fields"]),
            approved_opal_sha256=scope["approved_opal_sha256"],
        )
