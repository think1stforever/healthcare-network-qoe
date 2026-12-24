from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Literal

from observe_ingest.live_cursor_pages import PaginatedSourcePolicy, materialize_cursor_pages
from observe_ingest.live_partitions import materialize_partitioned
from observe_ingest.live_progress import SnowflakeProgressStore
from observe_ingest.live_routes import (
    LIVE_ROUTE_IDS,
    build_live_manifest,
    get_live_route,
    source_event_key,
    validate_landed_route_row,
)
from observe_ingest.live_runtime import (
    BucketWork,
    CycleResult,
    MaterializationReceipt,
    ProgressIdentity,
    run_cycle,
    validate_bucket_start,
)
from observe_ingest.live_target import (
    OBSERVE_TENANT_ID,
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_SCHEMA,
    qualified_live_target,
)
from observe_ingest.native_raw_proof import ALGORITHM as NATIVE_PROOF_ALGORITHM
from observe_ingest.pipeline import run
from observe_ingest.site_inventory import (
    ExplicitSourceMapping,
    SiteScope,
    SourceIdentity,
    project_site,
    reconcile_sites,
)
from observe_ingest.types import LandingRow, Manifest

LIVE_MANIFEST_VERSION = "qoe-live-raw-v1"
PROM_FIELDS = get_live_route("41000001").fields
WIRELESS_FIELDS = get_live_route("41000003").fields
CONFIG_FIELDS = frozenset({
    "route_id", "bootstrap_start", "processing_delay_seconds", "repair_horizon_seconds", "max_catchup_buckets",
    "max_repair_buckets", "scheduler_owner", "export_row_limit", "scope_snapshot",
})


@dataclass(frozen=True)
class LiveConfig:
    route_id: str
    bootstrap_start: datetime
    processing_delay: timedelta
    repair_horizon: timedelta
    max_catchup_buckets: int
    max_repair_buckets: int
    scheduler_owner: str
    export_row_limit: int
    native_ids: tuple[str, ...]
    scope: SiteScope
    snapshot_id: str
    captured_at_utc: datetime
    manifest: Manifest
    all_reference: bool = False
    proof_algorithm: Literal["canonical_member_json_v1", "native_member_digest_v1"] = "canonical_member_json_v1"
    pagination: PaginatedSourcePolicy | None = None
    pagination_kind: Literal["cursor_page_v1", "window_raw_export_v1"] | None = None
    compact_event: bool = False

    def __post_init__(self) -> None:
        if type(self.compact_event) is not bool:
            raise ValueError("compact event selection must be explicit boolean")
        if self.compact_event and (
            self.route_id != "41000001" or self.proof_algorithm != NATIVE_PROOF_ALGORITHM
            or self.pagination is not None or self.pagination_kind is not None
        ):
            raise ValueError("compact event requires route 41000001, native proof, and a non-paginated source")
        if self.proof_algorithm not in ("canonical_member_json_v1", NATIVE_PROOF_ALGORITHM):
            raise ValueError("unknown RAW receipt proof algorithm")
        if self.pagination is not None and (
            not isinstance(self.pagination, PaginatedSourcePolicy)
            or self.route_id not in {"41000008", "41000013"}
            or not self.all_reference
            or self.proof_algorithm != NATIVE_PROOF_ALGORITHM
        ):
            raise ValueError("pagination requires an approved ALL reference route and explicit native RAW proof")
        if self.pagination_kind not in (None, "cursor_page_v1", "window_raw_export_v1"):
            raise ValueError("unknown explicit pagination materialization kind")
        if self.pagination_kind == "window_raw_export_v1" and (
            self.pagination is None or self.route_id not in {"41000008", "41000013"}
            or not self.all_reference or self.proof_algorithm != NATIVE_PROOF_ALGORITHM
        ):
            raise ValueError("window RAW export requires its explicit approved native ALL-reference cursor policy")
        if self.pagination is None and self.pagination_kind is not None:
            raise ValueError("pagination kind requires explicit paginated source policy")


@dataclass(frozen=True)
class LiveBatchConfig:
    routes: tuple[LiveConfig, ...]
    required_route_ids: tuple[str, ...]

    def __post_init__(self) -> None:
        ids = [route.route_id for route in self.routes]
        required = self.required_route_ids
        if (not required or set(required) - set(LIVE_ROUTE_IDS) or len(set(required)) != len(required)
                or len(set(ids)) != len(ids) or set(ids) != set(required)):
            raise ValueError("batch routes must exactly cover distinct known required route IDs")


@dataclass(frozen=True)
class RouteCycleSummary:
    route_id: str
    status: str
    cycle: CycleResult | None
    error_class: str | None = None


@dataclass(frozen=True)
class LiveBatchResult:
    routes: tuple[RouteCycleSummary, ...]
    status: str
    required_routes_configured: bool
    all_routes_caught_up: bool
    work_performed_count: int
    extraction_success: bool


def _utc(value: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError("snapshot and bootstrap timestamps require explicit UTC strings")
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None or result.utcoffset() != timedelta(0):
        raise ValueError("timestamp must be explicitly UTC")
    return result


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate live configuration key")
        result[key] = value
    return result


def load_live_config_json(sql_executor: Any, config_id: str) -> str:
    if not isinstance(config_id, str) or not config_id.strip():
        raise ValueError("explicit live configuration ID required")
    rows = sql_executor.fetch_all(
        "SELECT TO_JSON(CONFIG_JSON) AS CONFIG_JSON FROM "
        f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.QOE_LIVE_CONFIG WHERE CONFIG_ID = %(config_id)s",
        {"config_id": config_id},
    )
    if len(rows) != 1 or not isinstance(rows[0].get("config_json"), str):
        raise ValueError("live configuration ID must resolve to exactly one JSON document")
    return rows[0]["config_json"]


def parse_live_config(value: str) -> LiveConfig | LiveBatchConfig:
    try:
        raw = json.loads(value, object_pairs_hook=_unique_json_object)
        if isinstance(raw, dict) and "routes" in raw:
            if set(raw) - {"routes", "required_route_ids"} or not isinstance(raw["routes"], list):
                raise ValueError("batch config requires explicit route configuration objects")
            required = raw.get("required_route_ids", list(LIVE_ROUTE_IDS))
            if (not isinstance(required, list) or not required or any(not isinstance(i, str) for i in required)
                    or len(set(required)) != len(required) or set(required) - set(LIVE_ROUTE_IDS)):
                raise ValueError("batch required route IDs must be explicit, known, and unique")
            configs = tuple(_parse_live_route_config(item) for item in raw["routes"])
            return LiveBatchConfig(configs, tuple(sorted(required)))
        return _parse_live_route_config(raw)
    except (TypeError, KeyError) as error:
        raise ValueError("invalid explicit live configuration") from error


def _parse_live_route_config(raw: dict[str, Any]) -> LiveConfig:
    if (not isinstance(raw, dict) or not CONFIG_FIELDS.issubset(raw)
            or set(raw) - CONFIG_FIELDS - {"proof_algorithm", "pagination", "pagination_kind", "compact_event"}):
        raise ValueError("live config requires exactly the explicit documented fields")
    pagination = None
    if "pagination" in raw:
        policy = raw["pagination"]
        if (not isinstance(policy, dict)
                or set(policy) != {"row_count", "page_size", "deadline_seconds", "max_http_requests"}):
            raise ValueError("pagination requires exactly the four explicit source policy fields")
        pagination = PaginatedSourcePolicy(**policy)
    route_id = raw["route_id"]
    route = get_live_route(route_id)
    for field in ("processing_delay_seconds", "repair_horizon_seconds", "max_catchup_buckets",
                  "max_repair_buckets", "export_row_limit"):
        if type(raw[field]) is not int or raw[field] < 0:
            raise ValueError("live numeric configuration must be explicit nonnegative integers")
    if raw["export_row_limit"] < 1:
        raise ValueError("export row limit must be positive")
    if raw["repair_horizon_seconds"] % 300:
        raise ValueError("repair horizon must align to fixed 300-second partitions")
    if raw["max_repair_buckets"] * 300 < raw["repair_horizon_seconds"]:
        raise ValueError("repair budget must cover the entire repair horizon")
    owner = raw["scheduler_owner"]
    if not isinstance(owner, str) or not owner.strip():
        raise ValueError("scheduler owner must be explicit")
    bootstrap = _utc(raw["bootstrap_start"])
    validate_bucket_start(bootstrap)
    snapshot = raw["scope_snapshot"]
    required_snapshot = {"snapshot_id", "captured_at_utc", "observe_tenant_id", "sites", "sources", "explicit_mappings"}
    if (not isinstance(snapshot, dict) or not required_snapshot.issubset(snapshot)
            or set(snapshot) - required_snapshot - {"scope_kind"}):
        raise ValueError("explicit complete scope snapshot required")
    if snapshot["observe_tenant_id"] != OBSERVE_TENANT_ID:
        raise ValueError("scope snapshot Observe tenant mismatch")
    snapshot_id = snapshot["snapshot_id"]
    if not isinstance(snapshot_id, str) or not snapshot_id.strip():
        raise ValueError("snapshot provenance identifier required")
    captured = _utc(snapshot["captured_at_utc"])
    for field in ("sites", "sources", "explicit_mappings"):
        if not isinstance(snapshot[field], list):
            raise ValueError("scope snapshot collections must be lists")
    scope_kind = snapshot.get("scope_kind", "explicit_ids")
    if scope_kind not in {"explicit_ids", "all_reference"}:
        raise ValueError("unknown explicit scope selection")
    all_reference = scope_kind == "all_reference"
    if route.dataset_id == "41000013" and not all_reference:
        raise ValueError("threshold route config requires explicit ALL reference scope")
    sources = tuple(SourceIdentity(**source) for source in snapshot["sources"])
    if all_reference:
        if not route.allows_all_reference or sources or snapshot["explicit_mappings"]:
            raise ValueError("ALL reference scope is explicit and limited to approved reference/catalog routes")
    elif not sources or len({source.key for source in sources}) != len(sources):
        raise ValueError("native scope must be nonempty and contain unique source identities")
    for source in sources:
        stable_id = getattr(source, route.identity_attribute) if route.identity_attribute else source.native_id
        if (source.domain != route.scope_domain or source.native_id != stable_id
                or not source.native_id.strip() or any(ord(char) < 32 for char in source.native_id)
                or (route.identity_attribute and not re.fullmatch(r"[A-Za-z0-9_-]+", source.native_id))
                or not (source.catalog_present or source.reporting_present) or source.component_id is not None):
            raise ValueError("native source must match the explicitly known stable domain identity")
    if len({source.native_id for source in sources}) != len(sources):
        raise ValueError("duplicate native scope identity is ambiguous")
    sites = tuple(project_site(site) for site in snapshot["sites"])
    mappings = tuple(ExplicitSourceMapping(tuple(item["source_key"]), item["canonical_site_id"])
                     for item in snapshot["explicit_mappings"])
    scope = reconcile_sites(sites, sources, explicit_source_mappings=mappings)
    native_ids = tuple(sorted(source.native_id for source in sources))
    manifest = build_live_manifest(route, native_ids, all_reference=all_reference)
    pagination_kind = raw.get("pagination_kind")
    if pagination_kind is not None and pagination_kind not in ("cursor_page_v1", "window_raw_export_v1"):
        raise ValueError("unknown explicit pagination materialization kind")
    if pagination_kind == "window_raw_export_v1" and (
        pagination is None or raw.get("proof_algorithm", "canonical_member_json_v1") != NATIVE_PROOF_ALGORITHM
        or not all_reference or route_id not in {"41000008", "41000013"}
    ):
        raise ValueError("window RAW export requires its explicit approved native ALL-reference cursor policy")
    if pagination is None and pagination_kind is not None:
        raise ValueError("pagination kind requires explicit paginated source policy")
    return LiveConfig(
        route_id, bootstrap, timedelta(seconds=raw["processing_delay_seconds"]),
        timedelta(seconds=raw["repair_horizon_seconds"]), raw["max_catchup_buckets"], raw["max_repair_buckets"],
        owner, raw["export_row_limit"], native_ids, scope, snapshot_id, captured, manifest, all_reference,
        raw.get("proof_algorithm", "canonical_member_json_v1"), pagination, pagination_kind,
        raw.get("compact_event", False),
    )


class LiveSqlExecutor:
    def __init__(self, executor: Any):
        self.executor = executor

    def _qualified(self, sql: str) -> str:
        return re.sub(r"(?<![A-Za-z0-9_.])TELEMETRY_STG\.([A-Za-z_][A-Za-z0-9_]*)",
                      lambda match: qualified_live_target(match.group(1)), sql)

    def execute(self, sql: str, params: dict[str, Any]) -> int:
        return self.executor.execute(self._qualified(sql), params)

    def fetch_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return self.executor.fetch_all(self._qualified(sql), params)

    def iter_rows(self, sql: str, params: dict[str, Any]):
        return self.executor.iter_rows(self._qualified(sql), params)


def validate_live_row(row: LandingRow, config: LiveConfig, work: BucketWork) -> None:
    if row.source_dataset_id != config.route_id or row.route_id != config.route_id:
        raise ValueError("source route mismatch")
    validate_landed_route_row(row, work.source_window, None if config.all_reference else config.native_ids)



def _materialize_window_raw(client, sql, config, work, materialize_raw, operation):
    from observe_ingest.live_landing import LiveRawReceiptWriter
    from observe_ingest.live_window_export import (
        WINDOW_RAW_HASH_ALGORITHM,
        WINDOW_RAW_KIND,
        WindowCursorClient,
    )

    window_client = WindowCursorClient(client, config, work)
    writer = LiveRawReceiptWriter(
        sql, work, work.attempt_id, source_event_key=source_event_key,
        native_proof=False, operation=operation, window_client=window_client,
    )
    result = run(
        client=window_client, sql_executor=sql, manifest=config.manifest, window=work.source_window,
        incident_id=None, run_id=work.attempt_id, initial_watermark=None,
        dataset_id=config.route_id, started_at=datetime.now(timezone.utc),
        opal=config.manifest.approved_filter, projection_enabled=False, include_error_details=False,
        validate_row=lambda row: validate_landed_route_row(row, work.source_window, None),
        batch_size=5000, merge_after_export=True,
        source_line_observed=writer.observe_source_line,
        parse_source_time=get_live_route(config.route_id).parse_source_time,
        run_metadata={
            "native_ids": list(config.native_ids), "all_reference": config.all_reference,
            "raw_receipt_algorithm": "window_native_member_digest_v1",
            "partition_kind": WINDOW_RAW_KIND,
            "partition_hash_algorithm": WINDOW_RAW_HASH_ALGORITHM,
            "window_source_policy": {
                "row_count": config.pagination.row_count,
                "page_size": config.pagination.page_size,
                "deadline_seconds": config.pagination.deadline_seconds,
                "max_http_requests": config.pagination.max_http_requests,
            },
            "payload_policy": get_live_route(config.route_id).payload_policy,
            "source_kind": get_live_route(config.route_id).source_kind,
            "scope_snapshot_id": config.snapshot_id, "captured_at_utc": config.captured_at_utc.isoformat(),
            "scope": asdict(config.scope), "cycle_id": work.cycle_id, "attempt_id": work.attempt_id,
            "kind": work.kind, "output_start_utc": work.output_window.start.isoformat(),
            "output_end_utc": work.output_window.end.isoformat(),
        },
        batch_landed=writer.batch_landed, verify_complete=writer.verify_complete,
    )
    if result.status == "success":
        return writer.receipt
    status = {"partial": "partial", "pagination": "cap"}.get(result.error_class, "failed")
    return MaterializationReceipt(status=status, ingest_run_id=work.attempt_id)

def run_live_mode(*, client: Any, sql_executor: Any, config: LiveConfig,
                  now: datetime | None = None, acquisition_only: bool = False,
                  exclude_current_window: bool = False,
                  snowflake_session_id: int | str | None = None) -> CycleResult:
    from observe_ingest.live_landing import (
        LiveRawReceiptWriter,
        NativeProofOperation,
        find_reusable_raw_receipt,
        verify_raw_receipt,
    )

    native_proof = config.proof_algorithm == NATIVE_PROOF_ALGORITHM
    route = get_live_route(config.route_id)
    sql = LiveSqlExecutor(sql_executor)
    identity = ProgressIdentity(config.route_id, config.manifest.scope_hash, config.manifest.version)
    operation = NativeProofOperation() if native_proof else None
    state = SnowflakeProgressStore(
        sql, scheduler_owner=config.scheduler_owner,
        verify_receipt=lambda work, receipt: verify_raw_receipt(sql, work, receipt, operation),
        find_reusable=lambda work: find_reusable_raw_receipt(sql, work, operation),
    )

    def materialize_raw(raw_client, config, work: BucketWork, execution_metadata) -> MaterializationReceipt:
        writer_options = {"compact_event": True} if config.compact_event else {}
        writer = LiveRawReceiptWriter(
            sql, work, work.attempt_id, source_event_key=source_event_key, native_proof=native_proof,
            operation=operation, **writer_options,
        )
        compact_pipeline_options = (
            {"compact_event": True, "stage_complete": writer.stage_complete} if config.compact_event else {}
        )
        result = run(
            client=raw_client, sql_executor=sql, manifest=config.manifest, window=work.source_window,
            incident_id=None, run_id=work.attempt_id, initial_watermark=None,
            dataset_id=config.route_id, started_at=datetime.now(timezone.utc),
            opal=config.manifest.approved_filter, projection_enabled=False, include_error_details=False,
            validate_row=lambda row: validate_landed_route_row(
                row, work.source_window, None if config.all_reference else config.native_ids,
            ),
            batch_size=5000, merge_after_export=True,
            source_line_observed=writer.observe_source_line, parse_source_time=route.parse_source_time,
            run_metadata={
                "native_ids": list(config.native_ids), "all_reference": config.all_reference,
                **({"raw_receipt_algorithm": config.proof_algorithm} if native_proof else {}),
                **(execution_metadata or {}),
                **({"snowflake_session_id": snowflake_session_id} if snowflake_session_id is not None else {}),
                "payload_policy": route.payload_policy, "source_kind": route.source_kind,
                "scope_snapshot_id": config.snapshot_id, "captured_at_utc": config.captured_at_utc.isoformat(),
                "scope": asdict(config.scope), "cycle_id": work.cycle_id, "attempt_id": work.attempt_id,
                "kind": work.kind, "output_start_utc": work.output_window.start.isoformat(),
                "output_end_utc": work.output_window.end.isoformat(),
            },
            batch_landed=writer.batch_landed, verify_complete=writer.verify_complete, **compact_pipeline_options,
        )
        if result.status == "success":
            return writer.receipt
        status = {"partial": "partial", "pagination": "cap"}.get(result.error_class, "failed")
        return MaterializationReceipt(status=status, ingest_run_id=work.attempt_id)

    def materialize(work: BucketWork) -> MaterializationReceipt:
        set_request_started = getattr(client, "set_request_started_callback", None)
        if set_request_started is not None:
            request_started = False

            def mark_request_started(started_at):
                nonlocal request_started
                if not request_started:
                    state.source_request_started(work, started_at)
                    request_started = True

            set_request_started(mark_request_started)
        if config.pagination_kind == "window_raw_export_v1":
            return _materialize_window_raw(client, sql, config, work, materialize_raw, operation)
        if config.pagination is not None:
            return materialize_cursor_pages(
                client, sql, config, work, materialize_raw, operation,
                snowflake_session_id=snowflake_session_id,
            )
        return materialize_partitioned(client, sql, config, work, materialize_raw, operation)

    try:
        return run_cycle(
            identity=identity, bootstrap_start=config.bootstrap_start, now=now or datetime.now(timezone.utc),
            processing_delay=config.processing_delay, repair_horizon=config.repair_horizon,
            source_lead_in=timedelta(0), max_catchup_buckets=config.max_catchup_buckets,
            max_repair_buckets=config.max_repair_buckets, state=state, acquisition_only=acquisition_only,
            exclude_current_window=exclude_current_window, materialize=materialize,
        )
    finally:
        if operation is not None:
            operation.close()


def summarize_cycle(route_id: str, cycle: CycleResult) -> RouteCycleSummary:
    if any(item.status in {"failed", "partial", "cap", "capacity"} for item in cycle.outcomes):
        status = "failure"
    elif any(item.status == "in_progress" for item in cycle.outcomes):
        status = "in_progress"
    elif cycle.frontier_after < cycle.eligible_end:
        status = "backlog"
    elif not cycle.outcomes:
        status = "no_work"
    else:
        status = "all_eligible_complete"
    return RouteCycleSummary(route_id, status, cycle)


def run_live_routes(*, client_factory: Callable[[LiveConfig], Any], sql_executor: Any, config: LiveBatchConfig,
                    now: datetime | None = None, exclude_current_window: bool = False) -> LiveBatchResult:
    current = now or datetime.now(timezone.utc)
    results = []
    for route in config.routes:
        try:
            cycle = run_live_mode(
                client=client_factory(route), sql_executor=sql_executor, config=route, now=current,
                exclude_current_window=exclude_current_window,
            )
            results.append(summarize_cycle(route.route_id, cycle))
        except Exception as error:
            results.append(RouteCycleSummary(route.route_id, "failure", None, type(error).__name__))
    statuses = {result.status for result in results}
    if "failure" in statuses:
        status = "failure"
    elif "backlog" in statuses:
        status = "backlog"
    elif "in_progress" in statuses:
        status = "in_progress"
    else:
        status = "no_work" if statuses == {"no_work"} else "all_eligible_complete"
    return LiveBatchResult(
        tuple(results), status, set(config.required_route_ids) == set(LIVE_ROUTE_IDS),
        all(result.cycle is not None and result.cycle.frontier_after >= result.cycle.eligible_end
            for result in results),
        sum(len(result.cycle.outcomes) for result in results if result.cycle is not None),
        "failure" not in statuses,
    )
