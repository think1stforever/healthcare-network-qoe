from __future__ import annotations

import hashlib
import json
import math
import re
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Protocol

from observe_ingest.feature_rows import sanitize_feature_row
from observe_ingest.feature_site_resolution import parse_utc_datetime
from observe_ingest.hashing import build_context_hash, build_feature_context_hash, build_feature_row_set_hash
from observe_ingest.live_runtime import BucketWork, validate_bucket_start
from observe_ingest.live_target import qualified_live_target
from observe_ingest.site_inventory import PhysicalSite, SiteScope
from observe_ingest.snowflake_sql import FEATURE_CANONICAL_ROW_EXPRESSIONS, FEATURE_ROW_SET_HASH_AGGREGATE
from observe_ingest.types import Window

BUNDLE_SHA256 = "dba98f8888e62fb128047bfacf37b83075c2fedfbc8f9e6558dbbc30f36fffbb"
WIRELESS_IDENTITY_FIELDS = ("site_id", "source_site_code", "source_hierarchy", "source_site_type", "model_series_id")
COUNTER_FIELDS = (
    "counter_source_points", "accepted_counter_intervals", "rejected_nonpositive_intervals",
    "rejected_long_intervals", "missing_previous_timestamp", "null_counter_pairs", "observed_counter_resets",
    "accepted_counter_resets",
)
AUDIT_FIELDS = (
    "source_series_times", "repeated_series_times", "conflicting_series_times",
    "mixed_null_nonnull_series_times", "max_multiplicity",
)
GRAINS = {
    "sdwan_edge_heartbeat_5m": ("edge_id", "tick_end_utc"),
    "sdwan_link_5m": ("edge_id", "link_id", "tick_end_utc"),
    "sdwan_edge_quality_5m": ("edge_id", "direction", "tick_end_utc"),
    "wireless_site_5m": ("site_id", "tick_end_utc"),
    "qoe_collector_guard_5m": ("source_family", "tick_end_utc"),
}


class DerivedExportClient(Protocol):
    def _query_input_datasets(self, inputs: Sequence[tuple[str, str]], window: Window, opal: str): ...


PRESENCE_CATALOG_ONLY = "catalog_only"
PRESENCE_OBSERVED_WIRELESS = "catalog_or_accepted_observed_wireless_v1"


@dataclass(frozen=True)
class ObservedSourceEvidence:
    source_dataset_id: str
    native_id: str
    source_site_code: str
    accepted_ingest_run_id: str
    source_context_hash: str
    accepted_row_set_hash: str
    canonical_site_id: str
    site_reference_hash: str

    def __post_init__(self):
        for value in asdict(self).values():
            if (not isinstance(value, str) or not value or value != value.strip()
                    or any(ord(char) < 32 for char in value)):
                raise ValueError("observed source evidence requires explicit text provenance")
        if self.source_dataset_id != "41000003":
            raise ValueError("observed feature policy is limited to accepted Wireless sources")
        for value in (self.source_context_hash, self.accepted_row_set_hash, self.site_reference_hash):
            if not re.fullmatch("[0-9a-f]{64}", value):
                raise ValueError("observed source evidence requires SHA-256 provenance")


def site_reference_hash(site: PhysicalSite) -> str:
    return _digest(asdict(site))


def _observed_sources(site_scope, presence_policy, evidence):
    if presence_policy not in {PRESENCE_CATALOG_ONLY, PRESENCE_OBSERVED_WIRELESS}:
        raise ValueError("unknown feature presence policy")
    if presence_policy == PRESENCE_CATALOG_ONLY and evidence:
        raise ValueError("observed evidence requires explicit feature presence policy")
    by_id = {site.canonical_id: site for site in site_scope.sites}
    accepted = {}
    for item in evidence:
        if not isinstance(item, ObservedSourceEvidence) or item.native_id in accepted:
            raise ValueError("observed source evidence must be distinct typed records")
        matches = [row for row in site_scope.resolutions
                   if row.source.domain == "wireless" and row.source.native_id == item.native_id]
        if len(matches) != 1:
            raise ValueError("observed source evidence has no unique native source")
        row = matches[0]
        source = row.source
        if (source.wireless_uuid != item.native_id or source.source_site_code != item.source_site_code
                or not source.reporting_present or row.canonical_site_id != item.canonical_site_id
                or row.method not in {"current_site_code", "previous_site_code"}
                or row.entity_id is None or set(row.issues) - {"reporting_without_catalog"}
                or item.site_reference_hash != site_reference_hash(by_id[item.canonical_site_id])):
            raise ValueError("observed source evidence does not prove exact allowed SiteInventory membership")
        accepted[item.native_id] = item
    return accepted


@dataclass(frozen=True)
class CurrentFeatureScope:
    window: Window
    reference_as_of: datetime
    network: dict[str, dict[str, Any]]
    wireless: dict[str, dict[str, Any]]
    quarantined_network: dict[str, str]
    scope_hash: str
    inventory_hash: str
    site_metadata_hash: str
    reconciliation: dict[str, Any]


@dataclass(frozen=True)
class PreparedFeatureBatch:
    feature_name: str
    target_table: str
    rows: tuple[dict[str, Any], ...]
    source_identities: tuple[dict[str, Any], ...]
    context_hash: str
    proof: dict[str, Any]


def _digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                    ensure_ascii=True, allow_nan=False).encode()).hexdigest()


def _stamp(value: Any) -> str:
    parsed = parse_utc_datetime(value)
    if parsed is None:
        raise ValueError("required source timestamp missing")
    return parsed.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _false(value: Any) -> bool:
    return value is False or value == "false"


def _bucket(window: Window) -> None:
    validate_bucket_start(window.start)
    if window.end - window.start != timedelta(minutes=5):
        raise ValueError("feature output must be exactly one UTC five-minute bucket")


def load_live_feature_bundle(root: str | Path | None = None) -> dict[str, Any]:
    folder = Path(root) if root is not None else Path(__file__).parent / "routes" / "live_features"
    manifest_bytes = (folder / "manifest.json").read_bytes()
    if hashlib.sha256(manifest_bytes).hexdigest() != BUNDLE_SHA256:
        raise ValueError("reviewed feature bundle manifest hash mismatch")
    bundle = json.loads(manifest_bytes)
    for filename, query in bundle["queries"].items():
        text = (folder / filename).read_text()
        if hashlib.sha256(text.encode()).hexdigest() != query["template_sha256"]:
            raise ValueError("reviewed feature query hash mismatch")
        query["text"] = text
    bundle["bundle_root"] = str(folder)
    return bundle


def _validate_bundle(bundle):
    manifest = {key: value for key, value in bundle.items() if key != "bundle_root"}
    manifest["queries"] = {name: {key: value for key, value in query.items() if key != "text"}
                           for name, query in bundle["queries"].items()}
    encoded = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    if hashlib.sha256(encoded).hexdigest() != BUNDLE_SHA256:
        raise ValueError("reviewed feature bundle manifest hash mismatch")


def _reconciliation(site_scope, network, wireless, quarantined, presence_policy, observed):
    accepted = {"sdwan": network, "wireless": wireless}
    outcomes = []
    for resolution in site_scope.resolutions:
        source = resolution.source
        reasons = set(resolution.issues) - {"reporting_without_catalog"}
        if not source.catalog_present and not (source.domain == "wireless" and source.native_id in observed):
            reasons.add("catalog_absent")
        if source.domain == "sdwan" and source.native_id in quarantined:
            reasons.add(quarantined[source.native_id])
        outcome = {
            **asdict(source), "site_scope_eligible": resolution.eligible,
            "feature_eligible": (resolution.eligible or source.domain == "wireless" and source.native_id in observed)
            and source.native_id in accepted.get(source.domain, {}),
            "canonical_site_id": resolution.canonical_site_id, "entity_id": resolution.entity_id,
            "method": resolution.method, "classification_reasons": sorted(reasons),
            "issues": sorted(resolution.issues),
        }
        if source.domain == "wireless" and source.native_id in observed:
            outcome["source_presence_evidence"] = asdict(observed[source.native_id])
        outcomes.append(outcome)
    outcomes.sort(key=lambda row: json.dumps(row, sort_keys=True))
    aliases = sorted(({"site_code": row.site_code, "canonical_site_ids": sorted(row.canonical_site_ids)}
                      for row in site_scope.alias_ambiguities), key=lambda row: row["site_code"])
    stable = [{key: value for key, value in row.items() if key not in {"reporting_present", "issues"}}
              for row in outcomes]
    stable.sort(key=lambda row: json.dumps(row, sort_keys=True))
    domains = {}
    for domain in sorted({"sdwan", "wireless"} | {row["domain"] for row in outcomes}):
        rows = [row for row in outcomes if row["domain"] == domain]
        native = {row["native_id"] for row in rows}
        eligible = {row["native_id"] for row in rows if row["feature_eligible"]}
        reason_ids = defaultdict(set)
        for row in rows:
            if not row["feature_eligible"]:
                for reason in row["classification_reasons"]:
                    reason_ids[reason].add(row["native_id"])
        domains[domain] = {
            "native_series_count": len(native), "eligible_series_count": len(eligible),
            "excluded_series_count": len(native - eligible),
            "catalog_series_count": len({row["native_id"] for row in rows if row["catalog_present"]}),
            "reporting_series_count": len({row["native_id"] for row in rows if row["reporting_present"]}),
            "source_outcome_count": len(rows),
            "exclusion_reason_counts": {reason: len(keys) for reason, keys in sorted(reason_ids.items())},
        }
        if presence_policy == PRESENCE_OBSERVED_WIRELESS:
            domains[domain]["observed_series_count"] = len({row["native_id"] for row in rows
                                                           if row["reporting_present"]})
            domains[domain]["unresolved_series_count"] = len({row["native_id"] for row in rows
                                                             if row["canonical_site_id"] is None})
            domains[domain]["catalog_status"] = (
                "INCOMPLETE_INDEPENDENT_CATALOG" if any(not row["catalog_present"] for row in rows)
                else "SUPPLIED_CATALOG_MEMBERSHIP")
    classification = {"source_outcomes": stable, "alias_ambiguities": aliases}
    result = {"source_outcomes": outcomes, "alias_ambiguities": aliases, "domains": domains}
    if presence_policy != PRESENCE_CATALOG_ONLY:
        result["presence_policy"] = classification["presence_policy"] = presence_policy
    result["classification_hash"] = _digest(classification)
    return {**result, "hash": _digest(result)}


def build_current_feature_scope(
    *, site_scope: SiteScope, inventory_rows: Sequence[Mapping[str, Any]],
    wireless_identity_rows: Sequence[Mapping[str, Any]], window: Window, reference_as_of: datetime,
    presence_policy: str = PRESENCE_CATALOG_ONLY,
    observed_source_evidence: Sequence[ObservedSourceEvidence] = (),
) -> CurrentFeatureScope:
    _bucket(window)
    _stamp(reference_as_of)
    observed = _observed_sources(site_scope, presence_policy, observed_source_evidence)
    resolved: dict[str, dict[str, Any]] = {"sdwan": {}, "wireless": {}}
    for resolution in site_scope.resolutions:
        source = resolution.source
        observed_eligible = source.domain == "wireless" and source.native_id in observed
        if source.domain not in resolved or not (resolution.eligible or observed_eligible):
            continue
        native_id = source.logical_id if source.domain == "sdwan" else source.wireless_uuid
        if not native_id or native_id != source.native_id or native_id in resolved[source.domain]:
            raise ValueError("current source identity is missing or ambiguous")
        resolved[source.domain][native_id] = resolution
    inventory: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in inventory_rows:
        key = str(row.get("logical_id") or "")
        if not key:
            raise ValueError("inventory logical ID missing")
        start = parse_utc_datetime(row.get("valid_from_utc"))
        end = parse_utc_datetime(row.get("valid_to_utc"))
        if start is None or (end is not None and end <= start):
            raise ValueError("inventory validity invalid")
        if start < window.end and (end is None or end > window.start):
            inventory[key].append(row)
    network, quarantined = {}, {}
    for key, resolution in resolved["sdwan"].items():
        versions = inventory.get(key, [])
        if not versions:
            quarantined[key] = "NO_OVERLAPPING_INVENTORY_VERSION"
        elif any(not _false(row.get("is_non_production")) or not _false(row.get("is_business_partner"))
                 or str(row.get("edge_name") or "").lower().strip().startswith("staged_") for row in versions):
            quarantined[key] = "FLAGS_UNKNOWN_TRUE_OR_STAGED"
        elif (len({row.get("edge_name") for row in versions}) != 1
              or not versions[0].get("edge_name")
              or any(row.get("site_code") != resolution.source.source_site_code for row in versions)):
            quarantined[key] = "NAME_OR_SITE_HISTORY_REQUIRES_REVIEW"
        else:
            network[key] = {"source_site_code": resolution.source.source_site_code,
                            "edge_name": versions[0]["edge_name"],
                            "canonical_site_id": resolution.canonical_site_id, "entity_id": resolution.entity_id}
    wireless = {}
    for source in wireless_identity_rows:
        key = str(source.get("site_id") or "")
        if not key or key in wireless:
            raise ValueError("wireless identity snapshot UUID missing or duplicated")
        resolution = resolved["wireless"].get(key)
        if resolution is None:
            continue
        if (source.get("source_site_code") != resolution.source.source_site_code
                or not isinstance(source.get("source_hierarchy"), str) or not source["source_hierarchy"]):
            raise ValueError("wireless current code/hierarchy unresolved")
        wireless[key] = {field: source.get(field) for field in WIRELESS_IDENTITY_FIELDS[1:4]}
        wireless[key].update(canonical_site_id=resolution.canonical_site_id, entity_id=resolution.entity_id)
    if set(wireless) != set(resolved["wireless"]):
        raise ValueError("wireless current identity snapshot incomplete")
    inventory_hash = build_feature_row_set_hash(tuple(dict(row) for row in inventory_rows))
    site_metadata_hash = build_feature_row_set_hash(tuple(asdict(row) for row in site_scope.sites))
    reconciliation = _reconciliation(site_scope, network, wireless, quarantined, presence_policy, observed)
    scope_hash = _digest({"network": network, "wireless": wireless, "quarantined_network": quarantined,
                          "site_metadata_hash": site_metadata_hash,
                          "classification_hash": reconciliation["classification_hash"]})
    return CurrentFeatureScope(window, reference_as_of, network, wireless, quarantined, scope_hash,
                               inventory_hash, site_metadata_hash, reconciliation)


def render_scoped_query(query: Mapping[str, Any], native_ids: Sequence[str]) -> str:
    text = query["text"]
    if hashlib.sha256(text.encode()).hexdigest() != query["template_sha256"]:
        raise ValueError("reviewed feature query hash mismatch")
    expression = query["scope_expression"]
    if expression is None:
        if native_ids or "{{SCOPE_FILTER}}" in text:
            raise ValueError("global guard must query all reporters")
        return text
    if (not native_ids or len(set(native_ids)) != len(native_ids)
            or any(not isinstance(key, str) or not key or key != key.strip()
                   or any(ord(char) < 32 for char in key) for key in native_ids)):
        raise ValueError("feature cohort requires distinct immutable IDs")
    if text.count("{{SCOPE_FILTER}}") != 1:
        raise ValueError("feature query requires one reviewed scope placeholder")
    predicate = "filter " + " or ".join(f"{expression} = {json.dumps(key)}" for key in sorted(native_ids))
    return text.replace("{{SCOPE_FILTER}}", predicate)


def _query(client, bindings, window, text, executions):
    rows = []
    for _, cursor, lines in client._query_input_datasets(bindings, window, text):
        if cursor is not None:
            raise ValueError("unconsumed derived export cursor; aggregate time splitting prohibited")
        for line in lines:
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError("derived export row must be an object")
            rows.append(row)
    executions.append({"opal_sha256": hashlib.sha256(text.encode()).hexdigest(),
                       "source_dataset_ids": [dataset for _, dataset in bindings],
                       "window_start_utc": _stamp(window.start), "window_end_utc": _stamp(window.end),
                       "row_count": len(rows), "response_hash": build_feature_row_set_hash(rows)})
    return rows


def _cohort_query(client, bundle, filename, bindings, window, native_ids, executions):
    query = bundle["queries"][filename]
    if query["scope_expression"] is None:
        cohorts = [()]
    else:
        ordered = tuple(sorted(native_ids))
        cohorts = [ordered[offset:offset + 10] for offset in range(0, len(ordered), 10)]
    rows = []
    for cohort in cohorts:
        rows.extend(_query(client, bindings, window, render_scoped_query(query, cohort), executions))
    return rows


def _integer(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("boolean supplied as numeric feature")
    try:
        number = Decimal(str(value))
    except InvalidOperation as error:
        raise ValueError("invalid numeric feature value") from error
    if not number.is_finite() or number != number.to_integral_value():
        raise ValueError("noninteger count feature value")
    return int(number)


def _audit(rows, *, post_reduction, native_ids):
    totals = dict.fromkeys(AUDIT_FIELDS, 0)
    for row in rows:
        if row.get("logical_id") not in native_ids or not set(AUDIT_FIELDS).issubset(row):
            raise ValueError("network multiplicity audit identity/contract invalid")
        values = {field: _integer(row[field]) for field in AUDIT_FIELDS}
        if min(values.values()) < 0 or values["conflicting_series_times"] or values["mixed_null_nonnull_series_times"]:
            raise ValueError("network conflicting metric/all-label/time values require review")
        if post_reduction and values["repeated_series_times"]:
            raise ValueError("exact source-point reduction left repeated series-times")
        for field in AUDIT_FIELDS[:-1]:
            totals[field] += values[field]
        totals["max_multiplicity"] = max(totals["max_multiplicity"], values["max_multiplicity"])
    return totals


def _counter_diagnostics(rows):
    totals = dict.fromkeys(COUNTER_FIELDS, 0)
    for row in rows:
        if not set(COUNTER_FIELDS).issubset(row):
            raise ValueError("packet-counter diagnostic contract incomplete")
        for field in COUNTER_FIELDS:
            value = _integer(row[field] or 0)
            if value < 0:
                raise ValueError("packet-counter diagnostic count negative")
            totals[field] += value
    for field, reducer in (("min_interval_s", min), ("max_interval_s", max)):
        values = [float(row[field]) for row in rows if row.get(field) is not None]
        if not all(math.isfinite(value) for value in values):
            raise ValueError("packet-counter diagnostic interval nonfinite")
        totals[field] = reducer(values, default=None)
    return totals


def _normalize(row, route):
    result = {}
    for field in route["output_fields"]:
        value = row.get(field)
        kind = route["column_types"][field]
        if value is not None:
            if kind.startswith("NUMBER") or kind == "INTEGER":
                value = _integer(value)
            elif kind == "FLOAT":
                if isinstance(value, bool):
                    raise ValueError("boolean supplied as float feature")
                value = float(value)
                if not math.isfinite(value):
                    raise ValueError("nonfinite feature value")
            elif kind == "BOOLEAN":
                if value is True or value == "true":
                    value = True
                elif _false(value):
                    value = False
                else:
                    raise ValueError("invalid boolean feature value")
            elif kind == "TIMESTAMP_NTZ":
                value = _stamp(value)
            elif kind.startswith("VARCHAR") and not isinstance(value, str):
                raise ValueError("feature text field must be a string")
        if value is None and field in route["required_fields"]:
            raise ValueError("required feature output field missing")
        result[field] = value
    return result


def _wireless(rows, scope, window, route):
    polls = defaultdict(list)
    seen = set()
    for row in rows:
        key = row.get("site_id")
        identity = scope.wireless.get(key)
        if identity is None:
            raise ValueError("out-of-scope wireless UUID")
        if (row.get("site_code") != identity["source_site_code"]
                or row.get("site_hierarchy") != identity["source_hierarchy"]
                or row.get("site_type") is not None and row["site_type"] != identity["source_site_type"]):
            raise ValueError("wireless source code/hierarchy/type drift")
        event = parse_utc_datetime(row.get("source_event_time_utc"))
        if event is None or not window.start <= event < window.end:
            raise ValueError("wireless source time outside request")
        if (key, event) in seen:
            raise ValueError("wireless exact poll multiplicity requires adjudication")
        seen.add((key, event))
        polls[key].append((event, row))
    result = []
    for key, identity in sorted(scope.wireless.items()):
        selected = max(polls[key], key=lambda item: item[0])[1] if polls[key] else {}
        row = {field: selected.get("client_good_health_count" if field == "client_health_good_count" else field)
               for field in route["output_fields"]}
        row.update({field: identity[field] for field in WIRELESS_IDENTITY_FIELDS[1:4]})
        row.update(site_id=key, site_code=identity["source_site_code"], model_series_id=f"wireless:41000003:{key}",
                   n_site_samples=len(polls[key]), bucket_start_utc=_stamp(window.start),
                   bucket_end_utc=_stamp(window.end), tick_end_utc=_stamp(window.end),
                   replay_mode="as_of_event", arrival_cutoff_utc=None)
        result.append(row)
    return result


def _validate_rows(name, rows, scope, window, route):
    result, grains = [], set()
    for source in rows:
        start = parse_utc_datetime(source.get("bucket_start_utc"))
        end = parse_utc_datetime(source.get("bucket_end_utc"))
        if start is None or end is None or end - start != timedelta(minutes=5):
            raise ValueError("feature bucket clock invalid")
        validate_bucket_start(start)
        if (parse_utc_datetime(source.get("tick_end_utc")) != end
                or source.get("replay_mode") != "as_of_event" or source.get("arrival_cutoff_utc") is not None):
            raise ValueError("unverified feature replay clock")
        if not window.start <= start < window.end:
            continue
        if name.startswith("sdwan_"):
            identity = scope.network.get(source.get("edge_key_material"))
            if identity is None:
                raise ValueError("out-of-scope feature logical ID")
            row = sanitize_feature_row(name, source, approved_fields=route["output_fields"])
            row.update(site_code=identity["source_site_code"], reference_as_of_utc=_stamp(scope.reference_as_of),
                       reference_policy="current_site_portal_metadata_not_event_topology")
            if "state_prefix" in route["output_fields"]:
                row["state_prefix"] = row.get("state_prefix") or "UNK"
        else:
            row = source
        row = _normalize(row, route)
        grain = tuple(row[field] for field in GRAINS[name])
        if None in grain or grain in grains:
            raise ValueError("feature grain null or duplicated")
        grains.add(grain)
        result.append(row)
    if name == "qoe_collector_guard_5m" and grains != {
        (family, _stamp(window.end)) for family in ("SDWAN_EDGE", "WIRELESS_SITE")
    }:
        raise ValueError("global guard missing source-family/tick coverage")
    return tuple(result)


def prepare_bucket(
    client: DerivedExportClient, work: BucketWork, scope: CurrentFeatureScope, *, bundle: dict[str, Any] | None = None,
) -> PreparedFeatureBatch:
    bundle = load_live_feature_bundle() if bundle is None else bundle
    _validate_bundle(bundle)
    name = work.identity.route_id
    if (name not in bundle["routes"] or work.identity.scope_hash != scope.scope_hash
            or work.identity.manifest_version != bundle["version"] or work.identity.mode != "live"):
        raise ValueError("feature work identity does not match reviewed bundle/current scope")
    route = bundle["routes"][name]
    _bucket(work.output_window)
    if scope.window != work.output_window:
        raise ValueError("current feature scope window mismatch")
    expected_source = Window(work.output_window.start - timedelta(seconds=route["lead_in_seconds"]),
                             work.output_window.end)
    if work.source_window != expected_source:
        raise ValueError("feature source window must preserve reviewed lead-in")
    executions, audits, audit_ids = [], {}, {}
    ids = tuple(scope.network) if name.startswith("sdwan_") else tuple(scope.wireless)
    if name.startswith("sdwan_"):
        for filename, label, post in (("network_multiplicity_audit.opal", "multiplicity", False),
                                      ("network_post_reduction_audit.opal", "post_reduction", True)):
            rows = _cohort_query(client, bundle, filename, (("src", "41000001"),), expected_source, ids, executions)
            audits[label] = _audit(rows, post_reduction=post, native_ids=ids)
            audit_ids[label] = {row["logical_id"] for row in rows}
    bindings = tuple(tuple(binding) for binding in route["bindings"])
    rows = _cohort_query(client, bundle, route["query_file"], bindings, expected_source,
                         () if name == "qoe_collector_guard_5m" else ids, executions)
    if name.startswith("sdwan_"):
        exported_ids = {row.get("edge_key_material") for row in rows}
        if any(not exported_ids.issubset(audited) for audited in audit_ids.values()):
            raise ValueError("network audit coverage missing for exported feature identity")
    counter_diagnostics = None
    if "counter_query_file" in route:
        diagnostic_rows = _cohort_query(client, bundle, route["counter_query_file"], bindings,
                                        expected_source, ids, executions)
        if rows and not diagnostic_rows:
            raise ValueError("packet-counter diagnostics missing for nonempty feature export")
        counter_diagnostics = _counter_diagnostics(diagnostic_rows)
    if name == "wireless_site_5m":
        rows = _wireless(rows, scope, work.output_window, route)
    clean = _validate_rows(name, rows, scope, work.output_window, route)
    present = {row["edge_id"] for row in clean} if name.startswith("sdwan_") else {
        row["site_id"] for row in clean if row["n_site_samples"] > 0
    } if name == "wireless_site_5m" else set()
    missing = sorted(set(ids) - present) if name != "qoe_collector_guard_5m" else []
    coverage = {"expected_series_count": len(ids) if name != "qoe_collector_guard_5m" else None,
                "missing_series_count": len(missing), "missing_series_hash": _digest(missing),
                "reason": "NO_POLL_IN_OUTPUT_BUCKET" if name == "wireless_site_5m" and missing
                else "NO_ENTIRE_SERIES_FILL" if missing else None,
                "quarantined_network_count": len(scope.quarantined_network)}
    domain = "sdwan" if name.startswith("sdwan_") else "wireless" if name == "wireless_site_5m" else None
    if domain is not None:
        coverage.update(scope.reconciliation["domains"][domain])
    source_response_hash = _digest(executions)
    identities = []
    for ordinal, dataset in enumerate(route["source_dataset_ids"]):
        source_window = work.output_window if dataset == "41000002" else expected_source
        context = build_context_hash(source_dataset_id=dataset, route_id=name, manifest_version=bundle["version"],
                                     incident_id="LIVE", window=source_window, scope_hash=scope.scope_hash)
        identities.append({"source_dataset_id": dataset, "route_id": name,
                           "scope_kind": "global_guard_aggregate" if name == "qoe_collector_guard_5m"
                           else "current_source_immutable_ids", "scope_version": bundle["version"],
                           "scope_hash": scope.scope_hash, "source_ordinal": ordinal,
                           "context_hash": _digest({"request_context": context,
                                                    "source_response_hash": source_response_hash,
                                                    "inventory_hash": scope.inventory_hash,
                                                    "reference_as_of": _stamp(scope.reference_as_of),
                                                    "reconciliation_hash": scope.reconciliation["hash"],
                                                    "bundle_hash": BUNDLE_SHA256}),
                           "source_detail": {"inventory_hash": scope.inventory_hash,
                                             "site_metadata_hash": scope.site_metadata_hash,
                                             "reconciliation_hash": scope.reconciliation["hash"]}})
    proof = {"status": "PREPARED_NOT_MATERIALIZED",
             "source_kind": "DIRECT_DERIVED_OBSERVE_EXPORT_NOT_RAW_TELEMETRY_LANDING",
             "bundle_sha256": BUNDLE_SHA256, "feature_version": bundle["feature_version"],
             "source_response_hash": source_response_hash, "executions": executions,
             "audits": audits, "counter_diagnostics": counter_diagnostics,
             "reconciliation": scope.reconciliation, "reference_as_of_utc": _stamp(scope.reference_as_of),
             "packet_counter_policy": bundle["packet_counter_policy"], "coverage": coverage,
             "python_output_rows_hash": build_feature_row_set_hash(clean),
             "wireless_source_code_collisions": sum(count > 1 for count in Counter(
                 identity["source_site_code"] for identity in scope.wireless.values()).values()),
             "required_before_publication": bundle["hash_encoding_contract"]}
    return PreparedFeatureBatch(name, qualified_live_target(route["target_table"]), clean, tuple(identities),
                                build_feature_context_hash(identities), proof)


def build_native_input_query(route: Mapping[str, Any], columns: Sequence[str]) -> str:
    reviewed = load_live_feature_bundle()["routes"]
    if route not in reviewed.values():
        raise ValueError("native input route does not match reviewed bundle")
    types = route["column_types"]
    if not columns or len(set(columns)) != len(columns) or set(columns) != set(types):
        raise ValueError("virtual input columns do not match approved feature DDL")
    projection = FEATURE_CANONICAL_ROW_EXPRESSIONS[route["logical_table"]]
    if route["logical_table"] == "QOE_FEAT_WIRELESS_SITE_5M":
        projection += "," + ",".join("'" + key + "', F." + key.upper() for key in WIRELESS_IDENTITY_FIELDS)
    selections = []
    for column in columns:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", column):
            raise ValueError("invalid feature column")
        kind, path = types[column], f'f.value:"{column}"'
        if kind.startswith("VARCHAR"):
            expression = f"CASE WHEN IS_NULL_VALUE({path}) THEN NULL::VARCHAR ELSE {path}::VARCHAR END"
        elif kind == "VARIANT":
            expression = f"IFF(IS_NULL_VALUE({path}), NULL, {path})"
        else:
            expression = f"{path}::{kind}"
        selections.append(expression + " AS " + column.upper())
    return ("WITH INPUT_ROWS AS (SELECT " + ",".join(selections)
            + " FROM TABLE(FLATTEN(INPUT=>PARSE_JSON(%(payload)s))) f), CANONICAL_ROWS AS "
            + "(SELECT TO_VARCHAR(OBJECT_CONSTRUCT_KEEP_NULL(" + projection
            + ")) AS CANONICAL_ROW_JSON FROM INPUT_ROWS F) SELECT COUNT(F.CANONICAL_ROW_JSON) AS ROW_COUNT, "
            + FEATURE_ROW_SET_HASH_AGGREGATE + " AS ROW_SET_HASH FROM CANONICAL_ROWS F")
