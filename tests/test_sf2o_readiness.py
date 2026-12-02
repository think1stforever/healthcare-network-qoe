from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from observe_publish.readiness import (
    CURRENT_DERIVED_ROUTES,
    REPLAY_INPUT_TABLES,
    REPLAY_LOGICAL_INPUTS,
    DerivedFeatureReceipt,
    InputBinding,
    StageFailure,
    TickMarker,
    plan_tick,
)

BASE = datetime(2026, 11, 23, 23, 55, tzinfo=timezone.utc)
END = BASE + timedelta(minutes=5)
HEARTBEAT = "FEAT_SDWAN_EDGE_HEARTBEAT_5M"
PATH = "FEAT_SDWAN_PATH_5M"
SCOPE = "scope-a"
MANIFEST = "qoe-live-derived-v4"
MODE = "live"
RUN_KEY = "fixture-run"
INPUT_CONTEXT_HASH = "fixture-context"
BRIDGE_REVISION = "fixture-bridge-v1"


def binding(logical_input, *, bridge_status="VERIFIED", bridge_revision=BRIDGE_REVISION):
    route_id = CURRENT_DERIVED_ROUTES.get(logical_input)
    return InputBinding(
        logical_input=logical_input,
        physical_table=REPLAY_INPUT_TABLES[logical_input],
        route_id=route_id,
        scope_hash=SCOPE if route_id else None,
        manifest_version=MANIFEST if route_id else None,
        mode=MODE if route_id else None,
        run_key=RUN_KEY if route_id else None,
        materialization_id=f"materialization-{logical_input}" if route_id else None,
        input_context_hash=INPUT_CONTEXT_HASH if route_id else None,
        bridge_proof_status=bridge_status if route_id else None,
        bridge_proof_revision=bridge_revision if route_id else None,
    )


BINDINGS = tuple(binding(name) for name in REPLAY_LOGICAL_INPUTS)


def receipt(
    source_binding,
    *,
    start=BASE,
    end=END,
    status="complete",
    progress_status="published",
    row_count=1,
    data_coverage_complete=True,
    metric_completeness="COMPLETE",
):
    return DerivedFeatureReceipt(
        logical_input=source_binding.logical_input,
        physical_table=source_binding.physical_table,
        route_id=source_binding.route_id,
        scope_hash=source_binding.scope_hash,
        manifest_version=source_binding.manifest_version,
        mode=source_binding.mode,
        run_key=source_binding.run_key,
        materialization_id=source_binding.materialization_id,
        input_context_hash=source_binding.input_context_hash,
        bridge_proof_status=source_binding.bridge_proof_status,
        bridge_proof_revision=source_binding.bridge_proof_revision,
        bucket_start_utc=start,
        bucket_end_utc=end,
        status=status,
        progress_status=progress_status,
        row_count=row_count,
        data_coverage_complete=data_coverage_complete,
        metric_completeness=metric_completeness,
    )


def plan(
    *,
    required=(HEARTBEAT,),
    input_bindings=BINDINGS,
    receipts=(),
    markers=(),
    failures=(),
    start=BASE,
    end=END,
    run_key=RUN_KEY,
    input_context_hash=INPUT_CONTEXT_HASH,
):
    return plan_tick(
        run_key=run_key,
        input_context_hash=input_context_hash,
        window_start_utc=start,
        window_end_utc=end,
        required_inputs=required,
        input_bindings=input_bindings,
        feature_receipts=receipts,
        tick_markers=markers,
        stage_failures=failures,
    )


def test_source_contract_has_six_replay_bindings_but_only_five_current_derived_routes():
    assert len(REPLAY_LOGICAL_INPUTS) == 6
    assert set(REPLAY_LOGICAL_INPUTS) == set(REPLAY_INPUT_TABLES)
    assert len(CURRENT_DERIVED_ROUTES) == 5
    assert PATH in REPLAY_LOGICAL_INPUTS
    assert PATH not in CURRENT_DERIVED_ROUTES


def test_one_exact_derived_receipt_selects_one_tick_without_defaulting_profile_identity():
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    decision = plan(receipts=(receipt(expected),))
    assert decision.state == "READY"
    assert decision.reason == "ALL_REQUIRED_RECEIPTS_COMMITTED"
    assert decision.tick_start_utc == BASE
    assert decision.tick_end_utc == END
    assert decision.feature_frontier_utc == END
    assert decision.features[0].logical_input == HEARTBEAT
    assert decision.features[0].metric_completeness == "COMPLETE"


def test_missing_replay_path_table_binding_blocks_even_for_another_required_input():
    bindings = tuple(item for item in BINDINGS if item.logical_input != PATH)
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    decision = plan(input_bindings=bindings, receipts=(receipt(expected),))
    assert decision.state == "BLOCKED"
    assert decision.reason == "MISSING_INPUT_BINDING"
    assert decision.blocking_input == PATH


def test_required_path_fails_closed_when_current_five_route_map_has_no_path_route():
    decision = plan(required=(PATH,))
    assert decision.state == "BLOCKED"
    assert decision.reason == "NO_CURRENT_DERIVED_ROUTE"
    assert decision.blocking_input == PATH
    assert decision.feature_frontier_utc == BASE


def test_wrong_physical_binding_is_not_a_compatible_source():
    changed = tuple(
        replace(item, physical_table="HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M")
        if item.logical_input == HEARTBEAT
        else item
        for item in BINDINGS
    )
    decision = plan(input_bindings=changed)
    assert decision.state == "BLOCKED"
    assert decision.reason == "INPUT_BINDING_MISMATCH"
    assert decision.blocking_input == HEARTBEAT


@pytest.mark.parametrize(
    "field,value",
    [
        ("physical_table", "HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M"),
        ("route_id", "wrong_route"),
        ("scope_hash", "other_scope"),
        ("manifest_version", "other_manifest"),
        ("mode", "other_mode"),
        ("run_key", "other_run"),
        ("materialization_id", "other_materialization"),
        ("input_context_hash", "other_context"),
        ("bridge_proof_status", "PENDING"),
        ("bridge_proof_revision", "other_bridge"),
    ],
)
def test_mismatched_route_scope_manifest_or_mode_receipt_blocks(field, value):
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    mismatched = replace(receipt(expected), **{field: value})
    decision = plan(receipts=(mismatched,))
    assert decision.state == "BLOCKED"
    assert decision.reason == "INCOMPATIBLE_FEATURE_RECEIPT"
    assert decision.blocking_input == HEARTBEAT


@pytest.mark.parametrize("field", ["route_id", "scope_hash", "manifest_version", "mode"])
def test_required_binding_identity_fields_are_explicit(field):
    original = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    changed = tuple(replace(item, **{field: None}) if item.logical_input == HEARTBEAT else item for item in BINDINGS)
    decision = plan(input_bindings=changed)
    assert decision.state == "BLOCKED"
    assert decision.reason == "FEATURE_BINDING_IDENTITY_MISSING"
    assert decision.blocking_input == original.logical_input


def test_required_route_must_match_the_current_derived_manifest_route():
    changed = tuple(
        replace(item, route_id="unreviewed_route") if item.logical_input == HEARTBEAT else item for item in BINDINGS
    )
    decision = plan(input_bindings=changed)
    assert decision.state == "BLOCKED"
    assert decision.reason == "FEATURE_BINDING_ROUTE_MISMATCH"
    assert decision.blocking_input == HEARTBEAT


def test_one_lagging_required_family_blocks_even_when_another_is_ready():
    heartbeat = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    link = next(item for item in BINDINGS if item.logical_input == "FEAT_SDWAN_LINK_5M")
    decision = plan(required=(HEARTBEAT, link.logical_input), receipts=(receipt(heartbeat),))
    assert decision.state == "BLOCKED"
    assert decision.reason == "MISSING_FEATURE_RECEIPT"
    assert decision.blocking_input == link.logical_input
    assert decision.feature_frontier_utc == BASE


@pytest.mark.parametrize("field", ["run_key", "materialization_id", "input_context_hash"])
def test_source_table_materialization_and_context_pairing_is_required(field):
    changed = tuple(replace(item, **{field: None}) if item.logical_input == HEARTBEAT else item for item in BINDINGS)
    decision = plan(input_bindings=changed)
    assert decision.state == "BLOCKED"
    assert decision.reason == "SOURCE_PAIRING_MISSING"
    assert decision.blocking_input == HEARTBEAT


@pytest.mark.parametrize(
    "status,revision,reason",
    [
        (None, None, "SOURCE_MAPPING_UNVERIFIED"),
        ("PENDING", BRIDGE_REVISION, "SOURCE_MAPPING_UNVERIFIED"),
        ("VERIFIED", None, "SOURCE_PAIRING_MISSING"),
    ],
)
def test_missing_or_unapproved_source_bridge_proof_blocks(status, revision, reason):
    changed = tuple(
        replace(item, bridge_proof_status=status, bridge_proof_revision=revision)
        if item.logical_input == HEARTBEAT
        else item
        for item in BINDINGS
    )
    decision = plan(input_bindings=changed)
    assert decision.state == "BLOCKED"
    assert decision.reason == reason
    assert decision.blocking_input == HEARTBEAT


def test_binding_context_must_match_the_validated_run():
    changed = tuple(
        replace(item, input_context_hash="another_context") if item.logical_input == HEARTBEAT else item
        for item in BINDINGS
    )
    decision = plan(input_bindings=changed)
    assert decision.state == "BLOCKED"
    assert decision.reason == "SOURCE_BINDING_CONTEXT_MISMATCH"
    assert decision.blocking_input == HEARTBEAT


def test_tick_markers_from_another_run_or_context_do_not_suppress_this_tick():
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    foreign = TickMarker("other-run", INPUT_CONTEXT_HASH, END, "NO_DATA")
    decision = plan(receipts=(receipt(expected),), markers=(foreign,))
    assert decision.state == "READY"
    assert decision.marker_status is None


def test_stage_failures_from_another_run_or_context_do_not_block_this_tick():
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    foreign = StageFailure("other-run", INPUT_CONTEXT_HASH, END, "PATH_SCORES", "FAILED")
    decision = plan(receipts=(receipt(expected),), failures=(foreign,))
    assert decision.state == "READY"
    assert decision.failure_stage is None


def test_readiness_result_is_only_a_local_prerequisite_decision():
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    decision = plan(receipts=(receipt(expected),))
    assert decision.decision_scope == "LOCAL_PREREQUISITE_ONLY"


def test_missing_run_identity_blocks():
    decision = plan(run_key="", input_context_hash="")
    assert decision.state == "BLOCKED"
    assert decision.reason == "RUN_IDENTITY_MISSING"


def test_missing_or_lagging_feature_receipt_blocks_without_selecting_a_later_tick():
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    late = receipt(expected, start=END, end=END + timedelta(minutes=5))
    decision = plan(receipts=(late,))
    assert decision.state == "BLOCKED"
    assert decision.reason == "MISSING_FEATURE_RECEIPT"
    assert decision.blocking_input == HEARTBEAT
    assert decision.tick_end_utc == END
    assert decision.feature_frontier_utc == BASE


def test_future_receipt_does_not_extend_a_one_tick_validated_window():
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    future = receipt(expected, start=END, end=END + timedelta(minutes=5))
    decision = plan(receipts=(future,), end=END + timedelta(minutes=5))
    assert decision.state == "BLOCKED"
    assert decision.reason == "WINDOW_NOT_ONE_TICK"
    assert decision.feature_frontier_utc == BASE


def test_failed_progress_publication_blocks_committed_feature_rows():
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    failed = receipt(expected, progress_status="failed")
    decision = plan(receipts=(failed,))
    assert decision.state == "BLOCKED"
    assert decision.reason == "PROGRESS_NOT_PUBLISHED"
    assert decision.blocking_input == HEARTBEAT


def test_empty_complete_is_extraction_ready_without_claiming_data_or_metric_completeness():
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    empty = receipt(
        expected, status="empty_complete", row_count=0, data_coverage_complete=None, metric_completeness="NOT_ATTESTED"
    )
    decision = plan(receipts=(empty,))
    assert decision.state == "READY"
    assert decision.empty_complete_inputs == (HEARTBEAT,)
    assert decision.features[0].row_count == 0
    assert decision.features[0].data_coverage_complete is None
    assert decision.features[0].metric_completeness == "NOT_ATTESTED"
    assert not hasattr(decision, "score")


@pytest.mark.parametrize(
    "status,row_count",
    [
        ("empty_complete", 1),
        ("complete", 0),
    ],
)
def test_empty_receipt_status_must_match_row_count(status, row_count):
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    invalid = receipt(expected, status=status, row_count=row_count)
    decision = plan(receipts=(invalid,))
    assert decision.state == "BLOCKED"
    assert decision.reason == "RECEIPT_STATUS_ROW_COUNT_MISMATCH"


@pytest.mark.parametrize("marker_status", ["NO_DATA", "PARTIAL", "BLOCKED"])
def test_historical_no_data_partial_or_blocked_marker_is_explicit_not_silently_omitted(marker_status):
    marker = TickMarker(run_key=RUN_KEY, input_context_hash=INPUT_CONTEXT_HASH, tick_end_utc=END, status=marker_status)
    decision = plan(markers=(marker,))
    assert decision.state == "ALREADY_MARKED"
    assert decision.marker_status == marker_status
    assert decision.reason == "TICK_ALREADY_MARKED"


def test_same_run_tick_marker_with_wrong_context_blocks_instead_of_appearing_unmarked():
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    marker = TickMarker(RUN_KEY, "different-context", END, "NO_DATA")
    decision = plan(receipts=(receipt(expected),), markers=(marker,))
    assert decision.state == "BLOCKED"
    assert decision.reason == "TICK_MARKER_CONTEXT_MISMATCH"
    assert decision.marker_status == "NO_DATA"


def test_duplicate_source_key_markers_block_even_when_only_one_context_matches():
    markers = (
        TickMarker(RUN_KEY, INPUT_CONTEXT_HASH, END, "OK"),
        TickMarker(RUN_KEY, "different-context", END, "NO_DATA"),
    )
    decision = plan(markers=markers)
    assert decision.state == "BLOCKED"
    assert decision.reason == "DUPLICATE_TICK_MARKER"


def test_same_run_tick_stage_failure_with_wrong_context_blocks():
    failure = StageFailure(RUN_KEY, "different-context", END, "PATH_SCORES", "FAILED")
    decision = plan(failures=(failure,))
    assert decision.state == "BLOCKED"
    assert decision.reason == "STAGE_FAILURE_CONTEXT_MISMATCH"
    assert decision.failure_stage == "PATH_SCORES"


def test_duplicate_markers_block_the_tick():
    markers = (
        TickMarker(RUN_KEY, INPUT_CONTEXT_HASH, END, "OK"),
        TickMarker(RUN_KEY, INPUT_CONTEXT_HASH, END, "NO_DATA"),
    )
    decision = plan(markers=markers)
    assert decision.state == "BLOCKED"
    assert decision.reason == "DUPLICATE_TICK_MARKER"


def test_prior_stage_failure_is_explicit_and_not_treated_as_an_unmarked_tick():
    failure = StageFailure(
        run_key=RUN_KEY, input_context_hash=INPUT_CONTEXT_HASH, tick_end_utc=END, stage="PATH_SCORES", status="FAILED"
    )
    decision = plan(failures=(failure,))
    assert decision.state == "BLOCKED"
    assert decision.reason == "PRIOR_STAGE_FAILURE"
    assert decision.failure_stage == "PATH_SCORES"


def test_utc_midnight_rollover_is_a_valid_five_minute_bucket():
    start = datetime(2026, 11, 23, 23, 55, tzinfo=timezone.utc)
    end = datetime(2026, 11, 24, 0, 0, tzinfo=timezone.utc)
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    decision = plan(start=start, end=end, receipts=(receipt(expected, start=start, end=end),))
    assert decision.state == "READY"
    assert decision.tick_end_utc.date() > decision.tick_start_utc.date()


@pytest.mark.parametrize(
    "start,end",
    [
        (datetime(2026, 11, 23, 23, 55), datetime(2026, 11, 24, 0, 0)),
        (
            datetime(2026, 11, 23, 16, 55, tzinfo=timezone(timedelta(hours=-7))),
            datetime(2026, 11, 23, 17, 0, tzinfo=timezone(timedelta(hours=-7))),
        ),
    ],
)
def test_non_utc_or_naive_window_blocks(start, end):
    decision = plan(start=start, end=end)
    assert decision.state == "BLOCKED"
    assert decision.reason == "WINDOW_NOT_UTC_ALIGNED"


def test_missing_required_profile_is_not_defaulted():
    decision = plan(required=())
    assert decision.state == "BLOCKED"
    assert decision.reason == "REQUIRED_PROFILE_MISSING"


def test_duplicate_required_binding_blocks_before_receipt_selection():
    heartbeat = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    decision = plan(input_bindings=BINDINGS + (heartbeat,))
    assert decision.state == "BLOCKED"
    assert decision.reason == "DUPLICATE_INPUT_BINDING"
    assert decision.blocking_input == HEARTBEAT


def test_duplicate_compatible_receipt_blocks_instead_of_using_an_arbitrary_row():
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    one = receipt(expected)
    decision = plan(receipts=(one, one))
    assert decision.state == "BLOCKED"
    assert decision.reason == "DUPLICATE_FEATURE_RECEIPT"
    assert decision.blocking_input == HEARTBEAT


def test_invalid_coverage_state_is_an_explicit_failure():
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    invalid = receipt(expected, data_coverage_complete=[])
    decision = plan(receipts=(invalid,))
    assert decision.state == "BLOCKED"
    assert decision.reason == "INVALID_DATA_COVERAGE_STATE"
    assert decision.blocking_input == HEARTBEAT


def test_complete_extraction_preserves_known_coverage_gap_and_unattested_metrics():
    expected = next(item for item in BINDINGS if item.logical_input == HEARTBEAT)
    item = receipt(expected, data_coverage_complete=False, metric_completeness="SOURCE_GAPS_OR_EXCLUSIONS")
    decision = plan(receipts=(item,))
    assert decision.state == "READY"
    assert decision.features[0].data_coverage_complete is False
    assert decision.features[0].metric_completeness == "SOURCE_GAPS_OR_EXCLUSIONS"
