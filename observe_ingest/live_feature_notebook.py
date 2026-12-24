from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass, fields, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from observe_ingest.errors import IngestError
from observe_ingest.live_feature_writer import (
    MATERIALIZATION,
    SOURCE_LINEAGE,
    CompletedFeatureReceipt,
    find_reusable_feature_receipt,
    make_feature_progress_store,
    write_prepared_features,
)
from observe_ingest.live_features import (
    BUNDLE_SHA256,
    PRESENCE_CATALOG_ONLY,
    CurrentFeatureScope,
    ObservedSourceEvidence,
    build_current_feature_scope,
    load_live_feature_bundle,
    prepare_bucket,
)
from observe_ingest.live_landing import ATTEMPT, LANDING, MEMBER, RECEIPT, RUN
from observe_ingest.live_notebook import _unique_json_object, _utc, summarize_cycle
from observe_ingest.live_progress import KEY_PREDICATE, PROGRESS
from observe_ingest.live_runtime import (
    BUCKET_SECONDS,
    COMPLETE_STATUSES,
    BucketWork,
    MaterializationReceipt,
    ProgressIdentity,
    floor_bucket,
    run_cycle,
    validate_bucket_start,
)
from observe_ingest.live_target import OBSERVE_TENANT_ID, validate_snowflake_context
from observe_ingest.site_inventory import (
    ExplicitSourceMapping,
    SiteScope,
    SourceIdentity,
    project_site,
    reconcile_sites,
)
from observe_ingest.types import Window

PROFILE_KIND = "live_feature_v1"
SCOPE_KIND = "current_site_portal_feature_scope"
CONFIG_FIELDS = frozenset({
    "profile_kind", "profile_epoch", "scope_hash", "bootstrap_start", "processing_delay_seconds",
    "repair_horizon_seconds", "max_catchup_buckets", "max_repair_buckets", "scheduler_owner", "export_row_limit",
    "scope_snapshot",
})
SNAPSHOT_FIELDS = frozenset({
    "scope_kind", "snapshot_id", "captured_at_utc", "reference_as_of_utc", "observe_tenant_id", "sites", "sources",
    "explicit_mappings", "inventory_rows", "wireless_identity_rows",
})
SITE_FIELDS = frozenset({
    "id", "site_code", "site_type", "status", "operational_status", "campus_code", "previous_site_codes",
    "site_name", "updated_ts",
})
INVENTORY_FIELDS = frozenset({
    "logical_id", "edge_name", "site_code", "valid_from_utc", "valid_to_utc",
    "is_non_production", "is_business_partner",
})
WIRELESS_FIELDS = frozenset({"site_id", "source_site_code", "source_hierarchy", "source_site_type"})
BUCKET = timedelta(seconds=BUCKET_SECONDS)


class FeatureConfigurationError(ValueError):
    pass


class FeatureScopeDrift(FeatureConfigurationError):
    pass


@dataclass(frozen=True)
class LiveFeatureConfig:
    profile_epoch: str
    scope_hash: str
    bootstrap_start: datetime
    processing_delay: timedelta
    repair_horizon: timedelta
    max_catchup_buckets: int
    max_repair_buckets: int
    scheduler_owner: str
    export_row_limit: int
    required_route_ids: tuple[str, ...]
    site_scope: SiteScope
    inventory_rows: tuple[dict[str, Any], ...]
    wireless_identity_rows: tuple[dict[str, Any], ...]
    snapshot_id: str
    captured_at_utc: datetime
    reference_as_of: datetime
    config_sha256: str
    presence_policy: str = PRESENCE_CATALOG_ONLY
    observed_source_evidence: tuple[ObservedSourceEvidence, ...] = ()


def _text(value: Any, *, nullable: bool = False) -> None:
    if nullable and value is None:
        return
    if (not isinstance(value, str) or not value or value != value.strip()
            or any(ord(char) < 32 for char in value)):
        raise ValueError("explicit reference text must be nonempty and control-free")


def _scope_for(config: LiveFeatureConfig, window: Window) -> CurrentFeatureScope:
    scope = build_current_feature_scope(
        site_scope=config.site_scope, inventory_rows=config.inventory_rows,
        wireless_identity_rows=config.wireless_identity_rows, window=window, reference_as_of=config.reference_as_of,
        presence_policy=config.presence_policy, observed_source_evidence=config.observed_source_evidence,
    )
    if scope.scope_hash != config.scope_hash:
        raise FeatureScopeDrift(
            "scope_drift: review the supplied reference classifications and explicitly choose a new "
            "profile/config/bootstrap cutover; no frontier was inherited or reset"
        )
    return scope


def parse_live_feature_config(value: str) -> LiveFeatureConfig:
    try:
        raw = json.loads(value, object_pairs_hook=_unique_json_object)
        if (not isinstance(raw, dict) or not CONFIG_FIELDS.issubset(raw)
                or set(raw) - CONFIG_FIELDS - {"required_route_ids"} or raw["profile_kind"] != PROFILE_KIND):
            raise ValueError("explicit live feature profile required")
        for field in ("profile_epoch", "scheduler_owner"):
            _text(raw[field])
        if not isinstance(raw["scope_hash"], str) or not re.fullmatch("[0-9a-f]{64}", raw["scope_hash"]):
            raise ValueError("explicit reviewed scope SHA-256 required")
        for field in ("processing_delay_seconds", "repair_horizon_seconds", "max_catchup_buckets",
                      "max_repair_buckets", "export_row_limit"):
            if type(raw[field]) is not int or raw[field] < 0:
                raise ValueError("explicit nonnegative integral feature work bounds required")
        if (raw["export_row_limit"] == 0 or raw["repair_horizon_seconds"] % BUCKET_SECONDS
                or raw["max_repair_buckets"] * BUCKET_SECONDS < raw["repair_horizon_seconds"]):
            raise ValueError("invalid feature export/repair bounds")
        bootstrap = _utc(raw["bootstrap_start"])
        validate_bucket_start(bootstrap)
        routes = tuple(load_live_feature_bundle()["routes"])
        selected = raw.get("required_route_ids", list(routes))
        if (not isinstance(selected, list) or any(not isinstance(name, str) for name in selected)
                or len(set(selected)) != len(selected) or set(selected) - set(routes)
                or len(selected) not in {1, len(routes)}):
            raise ValueError("select all five feature routes or one explicit canary route")
        snapshot = raw["scope_snapshot"]
        if (not isinstance(snapshot, dict) or not SNAPSHOT_FIELDS.issubset(snapshot)
                or set(snapshot) - SNAPSHOT_FIELDS - {"presence_policy", "observed_source_evidence"}
                or snapshot["scope_kind"] != SCOPE_KIND or snapshot["observe_tenant_id"] != OBSERVE_TENANT_ID):
            raise ValueError("explicit current SiteInventory feature snapshot required")
        _text(snapshot["snapshot_id"])
        captured, reference = _utc(snapshot["captured_at_utc"]), _utc(snapshot["reference_as_of_utc"])
        for field in ("sites", "sources", "explicit_mappings", "inventory_rows", "wireless_identity_rows"):
            if not isinstance(snapshot[field], list) or any(not isinstance(row, dict) for row in snapshot[field]):
                raise ValueError("feature reference collections must be lists of objects")
        if any(set(row) - SITE_FIELDS for row in snapshot["sites"]):
            raise ValueError("SiteInventory snapshot contains unapproved fields")
        sites = tuple(project_site(row) for row in snapshot["sites"])
        sources = tuple(SourceIdentity(**row) for row in snapshot["sources"])
        seen = {"sdwan": set(), "wireless": set()}
        for source in sources:
            if source.domain not in seen:
                raise ValueError("feature sources must use SD-WAN or Wireless identity")
            native = source.logical_id if source.domain == "sdwan" else source.wireless_uuid
            other = source.wireless_uuid if source.domain == "sdwan" else source.logical_id
            if (native != source.native_id or other is not None or source.component_id is not None
                    or not re.fullmatch(r"[A-Za-z0-9_-]+", source.native_id)
                    or source.native_id in seen[source.domain]):
                raise ValueError("feature native IDs must be distinct and match their domain")
            _text(source.source_site_code, nullable=True)
            seen[source.domain].add(source.native_id)
        mappings = []
        for row in snapshot["explicit_mappings"]:
            if (set(row) != {"source_key", "canonical_site_id"} or not isinstance(row["source_key"], list)
                    or len(row["source_key"]) != 3):
                raise ValueError("invalid explicit feature source mapping")
            _text(row["canonical_site_id"])
            for index, item in enumerate(row["source_key"]):
                _text(item, nullable=index == 2)
            mappings.append(ExplicitSourceMapping(tuple(row["source_key"]), row["canonical_site_id"]))
        for row in snapshot["inventory_rows"]:
            if set(row) != INVENTORY_FIELDS or row["logical_id"] not in seen["sdwan"]:
                raise ValueError("network inventory must identify supplied native sources with reviewed fields")
            _text(row["edge_name"], nullable=True)
            _text(row["site_code"], nullable=True)
            start = _utc(row["valid_from_utc"])
            end = _utc(row["valid_to_utc"]) if row["valid_to_utc"] is not None else None
            if end is not None and end <= start:
                raise ValueError("network inventory validity is not positive")
            for field in ("is_non_production", "is_business_partner"):
                flag = row[field]
                if flag is not None and type(flag) is not bool and flag not in ("true", "false"):
                    raise ValueError("network inventory flags require explicit booleans or unknown null")
        wireless_ids = set()
        for row in snapshot["wireless_identity_rows"]:
            if set(row) != WIRELESS_FIELDS:
                raise ValueError("Wireless UUID/code/hierarchy/type snapshot required")
            _text(row["site_id"])
            _text(row["source_site_code"], nullable=True)
            _text(row["source_hierarchy"])
            _text(row["source_site_type"], nullable=True)
            if row["site_id"] in wireless_ids:
                raise ValueError("duplicate Wireless snapshot UUID")
            wireless_ids.add(row["site_id"])
        if wireless_ids != seen["wireless"]:
            raise ValueError("Wireless identity snapshot must cover every supplied native UUID")
        presence_policy = snapshot.get("presence_policy", PRESENCE_CATALOG_ONLY)
        evidence_rows = snapshot.get("observed_source_evidence", [])
        if (not isinstance(presence_policy, str) or not isinstance(evidence_rows, list)
                or any(not isinstance(row, dict) for row in evidence_rows)):
            raise ValueError("explicit feature presence policy and evidence records required")
        evidence = tuple(ObservedSourceEvidence(**row) for row in evidence_rows)
        config = LiveFeatureConfig(
            raw["profile_epoch"], raw["scope_hash"], bootstrap, timedelta(seconds=raw["processing_delay_seconds"]),
            timedelta(seconds=raw["repair_horizon_seconds"]), raw["max_catchup_buckets"], raw["max_repair_buckets"],
            raw["scheduler_owner"], raw["export_row_limit"], tuple(name for name in routes if name in selected),
            reconcile_sites(sites, sources, explicit_source_mappings=mappings), tuple(snapshot["inventory_rows"]),
            tuple(snapshot["wireless_identity_rows"]), snapshot["snapshot_id"], captured, reference,
            hashlib.sha256(json.dumps(raw, sort_keys=True, separators=(",", ":"),
                                      allow_nan=False).encode()).hexdigest(),
            presence_policy, evidence,
        )
        anchor = floor_bucket(reference)
        _scope_for(config, Window(anchor, anchor + BUCKET))
        return config
    except FeatureScopeDrift:
        raise
    except (ValueError, TypeError, KeyError, OverflowError):
        raise FeatureConfigurationError("invalid explicit live feature profile or reference snapshot") from None


def _frontier(sql_executor: Any, identity: ProgressIdentity, bootstrap: datetime) -> datetime:
    rows = sql_executor.fetch_all(f"SELECT frontier_utc FROM {PROGRESS} WHERE {KEY_PREDICATE}", asdict(identity))
    if not rows:
        return bootstrap
    if len(rows) != 1:
        raise FeatureConfigurationError("feature progress identity is not unique; review persisted state")
    row = {str(key).lower(): value for key, value in rows[0].items()}
    value = row["frontier_utc"]
    if not isinstance(value, datetime):
        raise FeatureConfigurationError("feature frontier must be a native UTC timestamp")
    frontier = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
    validate_bucket_start(frontier)
    if frontier < bootstrap:
        raise FeatureConfigurationError("feature frontier precedes the explicit bootstrap; review persisted state")
    return frontier


def _verify_observed_membership(sql_executor: Any, config: LiveFeatureConfig) -> None:
    identities = {row["site_id"]: row for row in config.wireless_identity_rows}
    groups: dict[tuple[str, str, str, str], list[str]] = {}
    bindings: dict[tuple[str, str], tuple[str, str]] = {}
    assigned = set()
    for evidence in config.observed_source_evidence:
        key = (evidence.source_dataset_id, evidence.accepted_ingest_run_id,
               evidence.source_context_hash, evidence.accepted_row_set_hash)
        if (evidence.native_id in assigned or evidence.native_id not in identities
                or key[:2] in bindings and bindings[key[:2]] != key[2:]):
            raise FeatureConfigurationError("observed source has conflicting accepted proof bindings")
        bindings[key[:2]] = key[2:]
        assigned.add(evidence.native_id)
        groups.setdefault(key, []).append(evidence.native_id)
    for (dataset, run_id, context, row_set), native_ids in groups.items():
        native_ids.sort()
        params = {"ingest_run_id": run_id, "source_dataset_id": dataset,
                  "context_hash": context, "row_set_hash": row_set}
        rows = sql_executor.fetch_all(
            f"SELECT R.row_count, R.row_set_hash, I.context_hash FROM {RECEIPT} R "
            f"JOIN {RUN} I ON I.run_id = R.ingest_run_id "
            f"JOIN {ATTEMPT} A ON A.ingest_run_id = R.ingest_run_id AND A.attempt_id = R.attempt_id "
            "AND A.cycle_id = R.cycle_id AND A.route_id = R.route_id AND A.scope_hash = R.scope_hash "
            "AND A.manifest_version = R.manifest_version AND A.mode = R.mode "
            "AND A.bucket_start_utc = R.output_start_utc AND A.bucket_end_utc = R.output_end_utc "
            "AND A.source_start_utc = R.source_start_utc AND A.source_end_utc = R.source_end_utc "
            "AND A.row_count = R.row_count AND A.row_set_hash = R.row_set_hash "
            "WHERE R.ingest_run_id = %(ingest_run_id)s AND I.source_dataset_id = %(source_dataset_id)s "
            "AND I.context_hash = %(context_hash)s AND R.row_set_hash = %(row_set_hash)s "
            "AND R.route_id = I.source_dataset_id AND I.route_id = R.route_id "
            "AND I.scope_hash = R.scope_hash AND I.manifest_version = R.manifest_version "
            "AND I.request_window_start = R.source_start_utc AND I.request_window_end = R.source_end_utc "
            "AND R.mode = 'live' AND R.status = 'complete' AND R.row_count > 0 "
            "AND I.status = 'success' AND I.ended_at IS NOT NULL "
            "AND A.status = 'complete' AND A.completed_at_utc IS NOT NULL LIMIT 2", params,
        )
        rows = [{str(key).lower(): value for key, value in row.items()} for row in rows]
        if (len(rows) != 1 or rows[0]["row_count"] <= 0
                or rows[0]["row_set_hash"] != row_set
                or rows[0]["context_hash"] != context):
            raise FeatureConfigurationError("observed source requires one accepted nonempty matching RAW receipt")
        members = sql_executor.fetch_all(
            "WITH source_identity AS (SELECT L.raw_payload:site_id::STRING AS site_id, "
            "L.raw_payload:site_code::STRING AS source_site_code, "
            "L.raw_payload:site_hierarchy::STRING AS source_hierarchy, "
            "L.raw_payload:site_type::STRING AS source_site_type "
            f"FROM {MEMBER} M JOIN {LANDING} L "
            "ON L.landing_key = M.landing_key AND L.payload_hash = M.payload_hash "
            "WHERE M.ingest_run_id = %(ingest_run_id)s AND L.source_dataset_id = %(source_dataset_id)s "
            "AND L.route_id = L.source_dataset_id AND L.context_hash = %(context_hash)s) "
            "SELECT DISTINCT site_id, source_site_code, source_hierarchy, source_site_type "
            "FROM source_identity WHERE site_id IN (SELECT value::STRING FROM "
            "TABLE(FLATTEN(INPUT => PARSE_JSON(%(native_ids_json)s)))) "
            f"LIMIT {len(native_ids) + 1}",
            {"ingest_run_id": run_id, "source_dataset_id": dataset, "context_hash": context,
             "native_ids_json": json.dumps(native_ids)},
        )
        members = [{str(key).lower(): value for key, value in row.items()} for row in members]
        if sorted(members, key=lambda row: row["site_id"]) != [identities[native] for native in native_ids]:
            raise FeatureConfigurationError("observed source UUID/code/hierarchy/type differs from accepted membership")


def _preflight(sql_executor: Any, config: LiveFeatureConfig, identities: tuple[ProgressIdentity, ...],
               now: datetime) -> None:
    rows = sql_executor.fetch_all(
        "SELECT CURRENT_DATABASE() AS DATABASE, CURRENT_SCHEMA() AS SCHEMA, CURRENT_WAREHOUSE() AS WAREHOUSE", {},
    )
    if len(rows) != 1:
        raise FeatureConfigurationError("feature Snowflake context requires one row")
    validate_snowflake_context(**{str(key).lower(): value for key, value in rows[0].items()})
    _verify_observed_membership(sql_executor, config)
    eligible = floor_bucket(now - config.processing_delay)
    windows = set()
    for identity in identities:
        frontier = _frontier(sql_executor, identity, config.bootstrap_start)
        forward_end = min(eligible, frontier + config.max_catchup_buckets * BUCKET)
        repair_start = max(config.bootstrap_start, eligible - config.repair_horizon)
        repair_end = min(frontier, eligible)
        for start, end in ((frontier, forward_end), (repair_start, repair_end)):
            if start < end:
                windows.add((start, end))
    candidates = set()
    for start, end in windows:
        candidates.update((start, end - BUCKET))
        for row in config.inventory_rows:
            begin = floor_bucket(_utc(row["valid_from_utc"]))
            finish = _utc(row["valid_to_utc"]) if row["valid_to_utc"] is not None else None
            finish = (floor_bucket(finish) + (BUCKET if floor_bucket(finish) != finish else timedelta(0))
                      if finish is not None else None)
            for boundary in (begin, finish):
                if boundary is not None and start <= boundary < end:
                    candidates.add(boundary)
    for start in sorted(candidates):
        _scope_for(config, Window(start, start + BUCKET))


def _provenance(config: LiveFeatureConfig, config_id: str | None) -> dict[str, Any]:
    if config_id is not None:
        _text(config_id)
    return {
        "config_id": config_id, "config_sha256": config.config_sha256,
        "profile_kind": PROFILE_KIND, "profile_epoch": config.profile_epoch,
        "scope_snapshot_id": config.snapshot_id, "scope_hash": config.scope_hash,
        "captured_at_utc": config.captured_at_utc.isoformat(),
        "reference_as_of_utc": config.reference_as_of.isoformat(),
    }


def _object(value: Any) -> dict[str, Any]:
    parsed = json.loads(value, object_pairs_hook=_unique_json_object) if isinstance(value, str) else value
    if not isinstance(parsed, dict):
        raise FeatureConfigurationError("completed feature reference proof must be an object")
    return parsed


def _reusable_completed(sql_executor: Any, work: BucketWork, config: LiveFeatureConfig,
                        provenance: dict[str, Any]) -> CompletedFeatureReceipt | None:
    params = {
        **asdict(work.identity), "window_start_utc": work.output_window.start,
        "window_end_utc": work.output_window.end, "source_start_utc": work.source_window.start,
        "source_end_utc": work.source_window.end,
    }
    rows = sql_executor.fetch_all(
        f"SELECT * FROM {MATERIALIZATION} WHERE {KEY_PREDICATE} "
        "AND window_start_utc = %(window_start_utc)s AND window_end_utc = %(window_end_utc)s "
        "AND source_start_utc = %(source_start_utc)s AND source_end_utc = %(source_end_utc)s "
        "AND status = 'COMPLETED' AND proof:work_kind::STRING = 'forward' LIMIT 2", params,
    )
    if not rows:
        return None
    if len(rows) != 1:
        raise FeatureConfigurationError("ambiguous completed forward feature; explicit recovery review required")
    scope = _scope_for(config, work.output_window)
    row = {str(key).lower(): value for key, value in rows[0].items()}
    proof = _object(row["proof"])
    adapter = _object(proof.get("adapter_proof"))
    if (adapter.get("entrypoint_provenance") != provenance
            or adapter.get("reconciliation") != scope.reconciliation
            or _utc(adapter.get("reference_as_of_utc")) != config.reference_as_of):
        raise FeatureConfigurationError("completed forward feature reference/profile changed; explicit review required")
    lineage = sql_executor.fetch_all(
        f"SELECT source_detail FROM {SOURCE_LINEAGE} "
        "WHERE feature_materialization_id = %(feature_materialization_id)s",
        {"feature_materialization_id": row["feature_materialization_id"]},
    )
    if not lineage:
        raise FeatureConfigurationError("completed forward feature has no source lineage")
    for source in lineage:
        detail = _object({str(key).lower(): value for key, value in source.items()}["source_detail"])
        if (detail.get("entrypoint_provenance") != provenance
                or detail.get("inventory_hash") != scope.inventory_hash
                or detail.get("site_metadata_hash") != scope.site_metadata_hash
                or detail.get("reconciliation_hash") != scope.reconciliation["hash"]):
            raise FeatureConfigurationError("completed forward feature source reference changed; review required")
    runtime = find_reusable_feature_receipt(
        sql_executor, work, feature_materialization_id=row["feature_materialization_id"],
    )
    return CompletedFeatureReceipt(
        **{field.name: getattr(runtime, field.name) if field.name in {"status", "row_count", "ingest_run_id",
                                                                    "row_set_hash"}
           else proof if field.name == "proof" else row[field.name] for field in fields(CompletedFeatureReceipt)},
    )


def run_live_feature_routes(*, client_factory: Callable[[], Any], sql_executor: Any, config: LiveFeatureConfig,
                            now: datetime, config_id: str | None = None) -> dict[str, Any]:
    if not isinstance(config, LiveFeatureConfig):
        raise FeatureConfigurationError("parsed live feature profile required")
    provenance = _provenance(config, config_id)
    bundle = load_live_feature_bundle()
    identities = tuple(ProgressIdentity(name, config.scope_hash, bundle["version"])
                       for name in config.required_route_ids)
    _preflight(sql_executor, config, identities, now)
    results = []
    for identity in identities:
        committed: dict[str, CompletedFeatureReceipt] = {}
        attempted = set()
        source_errors = {}
        client = None

        def reusable_materialization_id(work: BucketWork) -> str | None:
            receipt = _reusable_completed(sql_executor, work, config, provenance)
            if receipt is None:
                return None
            committed[work.attempt_id] = receipt
            return receipt.feature_materialization_id

        def materialize(work: BucketWork) -> MaterializationReceipt:
            nonlocal client
            attempted.add(work.attempt_id)
            scope = _scope_for(config, work.output_window)
            if client is None:
                client = client_factory()
            try:
                prepared = prepare_bucket(client, work, scope, bundle=bundle)
            except IngestError as error:
                source_errors[work.attempt_id] = error.error_class.value
                return MaterializationReceipt(
                    {"partial": "partial", "pagination": "cap"}.get(error.error_class.value, "failed"), work.attempt_id,
                )
            prepared = replace(
                prepared, proof={**prepared.proof, "entrypoint_provenance": provenance},
                source_identities=tuple({**source, "source_detail": {
                    **source["source_detail"], "entrypoint_provenance": provenance,
                }} for source in prepared.source_identities),
            )
            receipt = write_prepared_features(sql_executor, work, prepared)
            committed[work.attempt_id] = receipt
            return receipt.as_runtime_receipt()

        cycle, error_class = None, None
        try:
            cycle = run_cycle(
                identity=identity, bootstrap_start=config.bootstrap_start, now=now,
                processing_delay=config.processing_delay, repair_horizon=config.repair_horizon,
                source_lead_in=timedelta(seconds=bundle["routes"][identity.route_id]["lead_in_seconds"]),
                max_catchup_buckets=config.max_catchup_buckets, max_repair_buckets=config.max_repair_buckets,
                state=make_feature_progress_store(
                    sql_executor, scheduler_owner=config.scheduler_owner,
                    reusable_materialization_id=reusable_materialization_id,
                ),
                materialize=materialize,
            )
        except Exception as error:
            error_class = type(error).__name__
        outcomes = cycle.outcomes if cycle is not None else ()
        published = {item.work.attempt_id for item in outcomes if item.status in COMPLETE_STATUSES}
        status = summarize_cycle(identity.route_id, cycle).status if cycle is not None else (
            "publication_unconfirmed" if committed else "failure"
        )
        if any(item.work.attempt_id in committed and item.status not in COMPLETE_STATUSES for item in outcomes):
            status = "publication_failed"
        if error_class == "FeatureScopeDrift" or any(item.error_class == "FeatureScopeDrift" for item in outcomes):
            status = "scope_drift"
        extraction = cycle is not None and all(item.work.attempt_id in committed for item in outcomes)
        coverage = ("NOT_EVALUATED" if cycle is not None and not outcomes else "INCOMPLETE"
                    if not extraction else "SOURCE_GAPS_OR_EXCLUSIONS"
                    if any(receipt.coverage_status == "SOURCE_GAPS_OR_EXCLUSIONS" for receipt in committed.values())
                    else "NO_REPORTED_SOURCE_GAPS")
        results.append({
            "route_id": identity.route_id, "status": status, "error_class": error_class,
            "action": ("review_reference_classifications_and_explicit_profile_cutover"
                       if status == "scope_drift" else None),
            "frontier_before": cycle.frontier_before.isoformat() if cycle is not None else None,
            "frontier_after": cycle.frontier_after.isoformat() if cycle is not None else None,
            "eligible_end": cycle.eligible_end.isoformat() if cycle is not None else None,
            "cycle_id": cycle.cycle_id if cycle is not None else None,
            "all_eligible_complete": cycle is not None and cycle.frontier_after >= cycle.eligible_end,
            "work_performed_count": max(len(attempted), len(outcomes)), "extraction_success": extraction,
            "coverage_status": coverage, "data_coverage_complete": coverage == "NO_REPORTED_SOURCE_GAPS",
            "outcomes": [{"attempt_id": item.work.attempt_id, "kind": item.work.kind,
                          "output_start_utc": item.work.output_window.start.isoformat(),
                          "output_end_utc": item.work.output_window.end.isoformat(),
                          "reused": item.reused,
                          "status": "publication_failed" if item.work.attempt_id in committed
                          and item.status not in COMPLETE_STATUSES else item.status,
                          "error_class": item.error_class,
                          "source_error_class": source_errors.get(item.work.attempt_id)}
                         for item in outcomes],
            "committed_materializations": [{
                "attempt_id": attempt, "feature_materialization_id": receipt.feature_materialization_id,
                "ingest_run_id": receipt.ingest_run_id, "row_count": receipt.row_count,
                "row_set_hash": receipt.row_set_hash, "publication_confirmed": attempt in published,
                "coverage_status": receipt.coverage_status, "coverage": receipt.proof["adapter_proof"]["coverage"],
            } for attempt, receipt in committed.items()],
        })
    statuses = {row["status"] for row in results}
    status = ("failure" if statuses - {"all_eligible_complete", "no_work", "backlog"} else "backlog"
              if "backlog" in statuses else "no_work" if statuses == {"no_work"} else "all_eligible_complete")
    coverage = ("INCOMPLETE" if any(row["coverage_status"] == "INCOMPLETE" for row in results)
                else "SOURCE_GAPS_OR_EXCLUSIONS" if any(row["coverage_status"] == "SOURCE_GAPS_OR_EXCLUSIONS"
                                                      for row in results)
                else "NOT_EVALUATED" if any(row["coverage_status"] == "NOT_EVALUATED" for row in results)
                else "NO_REPORTED_SOURCE_GAPS")
    return {
        "ingest_mode": "live_feature", "profile_kind": PROFILE_KIND, "profile_epoch": config.profile_epoch,
        "scope_hash": config.scope_hash, "scope_snapshot_id": config.snapshot_id,
        "captured_at_utc": config.captured_at_utc.isoformat(),
        "reference_as_of_utc": config.reference_as_of.isoformat(),
        "bundle_sha256": BUNDLE_SHA256, "status": status, "routes": results,
        "required_routes_configured": set(config.required_route_ids) == set(bundle["routes"]),
        "all_routes_caught_up": all(row["all_eligible_complete"] for row in results),
        "work_performed_count": sum(row["work_performed_count"] for row in results),
        "extraction_success": all(row["extraction_success"] for row in results),
        "coverage_status": coverage, "data_coverage_complete": coverage == "NO_REPORTED_SOURCE_GAPS",
        "metric_completeness": "NOT_ATTESTED",
    }
