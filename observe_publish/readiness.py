from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

REPLAY_INPUT_TABLES = {
    "FEAT_SDWAN_EDGE_HEARTBEAT_5M": "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M",
    "FEAT_SDWAN_LINK_5M": "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_LINK_5M",
    "FEAT_SDWAN_PATH_5M": "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_PATH_5M",
    "FEAT_WIRELESS_SITE_5M": "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_WIRELESS_SITE_5M",
    "FEAT_COLLECTOR_GUARD_5M": "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_COLLECTOR_GUARD_5M",
    "FEAT_SDWAN_EDGE_QUALITY_5M": "HEALTH_OPS_DB.STG_OBSERVE.QOE_FEAT_SDWAN_EDGE_QUALITY_5M",
}
REPLAY_LOGICAL_INPUTS = tuple(REPLAY_INPUT_TABLES)
CURRENT_DERIVED_ROUTES = {
    "FEAT_SDWAN_EDGE_HEARTBEAT_5M": "sdwan_edge_heartbeat_5m",
    "FEAT_SDWAN_LINK_5M": "sdwan_link_5m",
    "FEAT_WIRELESS_SITE_5M": "wireless_site_5m",
    "FEAT_COLLECTOR_GUARD_5M": "qoe_collector_guard_5m",
    "FEAT_SDWAN_EDGE_QUALITY_5M": "sdwan_edge_quality_5m",
}
BUCKET = timedelta(minutes=5)


LOCAL_DECISION_SCOPE = "LOCAL_PREREQUISITE_ONLY"


@dataclass(frozen=True)
class InputBinding:
    logical_input: str
    physical_table: str
    route_id: str | None = None
    scope_hash: str | None = None
    manifest_version: str | None = None
    mode: str | None = None
    run_key: str | None = None
    materialization_id: str | None = None
    input_context_hash: str | None = None
    bridge_proof_status: str | None = None
    bridge_proof_revision: str | None = None


@dataclass(frozen=True)
class DerivedFeatureReceipt:
    logical_input: str
    physical_table: str
    route_id: str
    scope_hash: str
    manifest_version: str
    mode: str
    run_key: str
    materialization_id: str
    input_context_hash: str
    bridge_proof_status: str
    bridge_proof_revision: str
    bucket_start_utc: datetime
    bucket_end_utc: datetime
    status: str
    progress_status: str
    row_count: int
    data_coverage_complete: bool | None
    metric_completeness: str


@dataclass(frozen=True)
class TickMarker:
    run_key: str
    input_context_hash: str
    tick_end_utc: datetime
    status: str


@dataclass(frozen=True)
class StageFailure:
    run_key: str
    input_context_hash: str
    tick_end_utc: datetime
    stage: str
    status: str


@dataclass(frozen=True)
class FeatureReadiness:
    logical_input: str
    extraction_status: str
    row_count: int
    data_coverage_complete: bool | None
    metric_completeness: str


@dataclass(frozen=True)
class ReadinessDecision:
    state: str
    reason: str
    tick_start_utc: datetime
    tick_end_utc: datetime
    feature_frontier_utc: datetime
    blocking_input: str | None = None
    marker_status: str | None = None
    failure_stage: str | None = None
    features: tuple[FeatureReadiness, ...] = ()
    empty_complete_inputs: tuple[str, ...] = ()
    decision_scope: str = LOCAL_DECISION_SCOPE


def _at_utc_bucket_boundary(value: datetime) -> bool:
    return (
        isinstance(value, datetime)
        and value.tzinfo is not None
        and value.utcoffset() == timedelta(0)
        and value.minute % 5 == 0
        and value.second == 0
        and value.microsecond == 0
    )


def _blocked(
    start: datetime,
    end: datetime,
    reason: str,
    *,
    blocking_input: str | None = None,
    marker_status: str | None = None,
    failure_stage: str | None = None,
) -> ReadinessDecision:
    return ReadinessDecision(
        state="BLOCKED",
        reason=reason,
        tick_start_utc=start,
        tick_end_utc=end,
        feature_frontier_utc=start,
        blocking_input=blocking_input,
        marker_status=marker_status,
        failure_stage=failure_stage,
    )


def plan_tick(
    *,
    run_key: str,
    input_context_hash: str,
    window_start_utc: datetime,
    window_end_utc: datetime,
    required_inputs: Sequence[str],
    input_bindings: Sequence[InputBinding],
    feature_receipts: Sequence[DerivedFeatureReceipt],
    tick_markers: Sequence[TickMarker] = (),
    stage_failures: Sequence[StageFailure] = (),
) -> ReadinessDecision:
    start = window_start_utc
    end = window_end_utc
    if not _at_utc_bucket_boundary(start) or not _at_utc_bucket_boundary(end) or end <= start:
        return _blocked(start, end, "WINDOW_NOT_UTC_ALIGNED")
    if end - start != BUCKET:
        return _blocked(start, end, "WINDOW_NOT_ONE_TICK")
    if (
        not isinstance(run_key, str)
        or not run_key.strip()
        or not isinstance(input_context_hash, str)
        or not input_context_hash.strip()
    ):
        return _blocked(start, end, "RUN_IDENTITY_MISSING")
    if not required_inputs:
        return _blocked(start, end, "REQUIRED_PROFILE_MISSING")
    if len(set(required_inputs)) != len(required_inputs):
        return _blocked(start, end, "DUPLICATE_REQUIRED_INPUT")
    unknown_inputs = [name for name in required_inputs if name not in REPLAY_INPUT_TABLES]
    if unknown_inputs:
        return _blocked(start, end, "UNKNOWN_REQUIRED_INPUT", blocking_input=unknown_inputs[0])

    source_markers = [marker for marker in tick_markers if marker.run_key == run_key and marker.tick_end_utc == end]
    if len(source_markers) > 1:
        return _blocked(start, end, "DUPLICATE_TICK_MARKER")
    if source_markers and source_markers[0].input_context_hash != input_context_hash:
        return _blocked(
            start,
            end,
            "TICK_MARKER_CONTEXT_MISMATCH",
            marker_status=source_markers[0].status,
        )

    source_failures = [
        failure for failure in stage_failures if failure.run_key == run_key and failure.tick_end_utc == end
    ]
    if any(failure.input_context_hash != input_context_hash for failure in source_failures):
        failure = next(failure for failure in source_failures if failure.input_context_hash != input_context_hash)
        return _blocked(start, end, "STAGE_FAILURE_CONTEXT_MISMATCH", failure_stage=failure.stage)
    if source_markers and source_failures:
        return _blocked(start, end, "MARKER_AND_FAILURE_CONFLICT")
    if source_markers:
        marker = source_markers[0]
        if marker.status not in {"OK", "NO_DATA", "PARTIAL", "BLOCKED"}:
            return _blocked(start, end, "INVALID_TICK_MARKER_STATUS", marker_status=marker.status)
        return ReadinessDecision(
            state="ALREADY_MARKED",
            reason="TICK_ALREADY_MARKED",
            tick_start_utc=start,
            tick_end_utc=end,
            feature_frontier_utc=start,
            marker_status=marker.status,
        )
    if source_failures:
        failure = source_failures[0]
        if failure.status != "FAILED" or not failure.stage:
            return _blocked(start, end, "INVALID_PRIOR_FAILURE_STATE")
        return _blocked(start, end, "PRIOR_STAGE_FAILURE", failure_stage=failure.stage)

    bindings_by_input: dict[str, InputBinding] = {}
    for binding in input_bindings:
        if binding.logical_input not in REPLAY_INPUT_TABLES:
            return _blocked(start, end, "UNKNOWN_INPUT_BINDING", blocking_input=binding.logical_input)
        if binding.logical_input in bindings_by_input:
            return _blocked(start, end, "DUPLICATE_INPUT_BINDING", blocking_input=binding.logical_input)
        if binding.physical_table != REPLAY_INPUT_TABLES[binding.logical_input]:
            return _blocked(start, end, "INPUT_BINDING_MISMATCH", blocking_input=binding.logical_input)
        bindings_by_input[binding.logical_input] = binding

    for logical_input in REPLAY_LOGICAL_INPUTS:
        if logical_input not in bindings_by_input:
            return _blocked(start, end, "MISSING_INPUT_BINDING", blocking_input=logical_input)

    selected: list[FeatureReadiness] = []
    empty_inputs: list[str] = []
    receipt_ends: list[datetime] = []
    for logical_input in required_inputs:
        binding = bindings_by_input[logical_input]
        expected_route = CURRENT_DERIVED_ROUTES.get(logical_input)
        if expected_route is None:
            return _blocked(start, end, "NO_CURRENT_DERIVED_ROUTE", blocking_input=logical_input)
        identity_values = (binding.route_id, binding.scope_hash, binding.manifest_version, binding.mode)
        if any(not isinstance(value, str) or not value.strip() for value in identity_values):
            return _blocked(start, end, "FEATURE_BINDING_IDENTITY_MISSING", blocking_input=logical_input)
        if binding.route_id != expected_route:
            return _blocked(start, end, "FEATURE_BINDING_ROUTE_MISMATCH", blocking_input=logical_input)
        source_pairing = (binding.run_key, binding.materialization_id, binding.input_context_hash)
        if any(not isinstance(value, str) or not value.strip() for value in source_pairing):
            return _blocked(start, end, "SOURCE_PAIRING_MISSING", blocking_input=logical_input)
        if binding.run_key != run_key or binding.input_context_hash != input_context_hash:
            return _blocked(start, end, "SOURCE_BINDING_CONTEXT_MISMATCH", blocking_input=logical_input)
        if binding.bridge_proof_status != "VERIFIED":
            return _blocked(start, end, "SOURCE_MAPPING_UNVERIFIED", blocking_input=logical_input)
        if not isinstance(binding.bridge_proof_revision, str) or not binding.bridge_proof_revision.strip():
            return _blocked(start, end, "SOURCE_PAIRING_MISSING", blocking_input=logical_input)

        exact_receipts = [
            receipt
            for receipt in feature_receipts
            if receipt.logical_input == logical_input
            and receipt.bucket_start_utc == start
            and receipt.bucket_end_utc == end
        ]
        if not exact_receipts:
            return _blocked(start, end, "MISSING_FEATURE_RECEIPT", blocking_input=logical_input)
        if len(exact_receipts) > 1:
            return _blocked(start, end, "DUPLICATE_FEATURE_RECEIPT", blocking_input=logical_input)

        receipt = exact_receipts[0]
        if (
            receipt.physical_table != binding.physical_table
            or receipt.route_id != binding.route_id
            or receipt.scope_hash != binding.scope_hash
            or receipt.manifest_version != binding.manifest_version
            or receipt.mode != binding.mode
            or receipt.run_key != binding.run_key
            or receipt.materialization_id != binding.materialization_id
            or receipt.input_context_hash != binding.input_context_hash
            or receipt.bridge_proof_status != binding.bridge_proof_status
            or receipt.bridge_proof_revision != binding.bridge_proof_revision
        ):
            return _blocked(start, end, "INCOMPATIBLE_FEATURE_RECEIPT", blocking_input=logical_input)
        if receipt.progress_status != "published":
            return _blocked(start, end, "PROGRESS_NOT_PUBLISHED", blocking_input=logical_input)
        if type(receipt.row_count) is not int or receipt.row_count < 0:
            return _blocked(start, end, "INVALID_RECEIPT_ROW_COUNT", blocking_input=logical_input)
        if receipt.status not in {"complete", "empty_complete"}:
            return _blocked(start, end, "FEATURE_RECEIPT_NOT_COMPLETE", blocking_input=logical_input)
        if (receipt.status == "empty_complete") != (receipt.row_count == 0):
            return _blocked(start, end, "RECEIPT_STATUS_ROW_COUNT_MISMATCH", blocking_input=logical_input)
        if receipt.data_coverage_complete is not None and type(receipt.data_coverage_complete) is not bool:
            return _blocked(start, end, "INVALID_DATA_COVERAGE_STATE", blocking_input=logical_input)
        if not isinstance(receipt.metric_completeness, str) or not receipt.metric_completeness.strip():
            return _blocked(start, end, "INVALID_METRIC_COMPLETENESS_STATE", blocking_input=logical_input)

        selected.append(
            FeatureReadiness(
                logical_input=logical_input,
                extraction_status=receipt.status,
                row_count=receipt.row_count,
                data_coverage_complete=receipt.data_coverage_complete,
                metric_completeness=receipt.metric_completeness,
            )
        )
        receipt_ends.append(receipt.bucket_end_utc)
        if receipt.status == "empty_complete":
            empty_inputs.append(logical_input)

    frontier = min(receipt_ends)
    if end > frontier:
        return _blocked(start, end, "FEATURE_FRONTIER_BEHIND_TICK")
    return ReadinessDecision(
        state="READY",
        reason="ALL_REQUIRED_RECEIPTS_COMMITTED",
        tick_start_utc=start,
        tick_end_utc=end,
        feature_frontier_utc=frontier,
        features=tuple(selected),
        empty_complete_inputs=tuple(empty_inputs),
    )
