from datetime import datetime, timedelta, timezone

import pytest

from observe_ingest.live_runtime import (
    COMPLETE_STATUSES,
    BucketWork,
    MaterializationReceipt,
    ProgressIdentity,
    run_cycle,
)
from observe_ingest.types import Window

BASE = datetime(2026, 11, 18, tzinfo=timezone.utc)
IDENTITY = ProgressIdentity("edge", "scope", "v1")


class MemoryStore:
    def __init__(self):
        self.frontiers = {}
        self.active = {}
        self.completed = []
        self.failures = []
        self.reuse = {}
        self.reusable_receipts = self.reuse
        self.receipts = {}
        self.reused = []
        self.fail_verification = False

    def claim(self, identity, bootstrap_start, cycle_id):
        return self.frontiers.setdefault(identity, bootstrap_start)

    def frontier(self, identity):
        return self.frontiers[identity]

    def _key(self, work):
        return (work.identity, work.output_window.start, work.output_window.end)

    def start_attempt(self, work):
        key = self._key(work)
        if key in self.active:
            return "in_progress"
        active_count = sum(
            kind == "priority" if work.kind == "priority" else kind in {"forward", "repair"}
            for kind in self.active.values()
        )
        limit = 5 if work.kind == "priority" else 1
        if active_count >= limit:
            return "capacity"
        self.active[key] = work.kind
        return "claimed"

    def reusable(self, work):
        return self.reuse.pop(work.output_window.start, None)

    def complete(self, work, receipt):
        if self.fail_verification:
            raise ValueError("bad receipt")
        self.active.pop(self._key(work), None)
        self.completed.append((work, receipt))
        if work.kind in {"forward", "priority"}:
            self.receipts[work.output_window.start] = (work, receipt)
            return self._advance(work.identity)
        return self.frontiers[work.identity]

    def complete_reused(self, work, receipt):
        if self.fail_verification:
            raise ValueError("bad receipt")
        self.reused.append((work, receipt))
        self.completed.append((work, receipt))
        self.receipts.setdefault(work.output_window.start, (work, receipt))
        return self._advance(work.identity)

    def _advance(self, identity):
        frontier = self.frontiers[identity]
        while frontier in self.receipts:
            work, receipt = self.receipts[frontier]
            if work.kind not in {"forward", "priority"} or receipt.status not in COMPLETE_STATUSES:
                break
            if work.output_window.end != frontier + timedelta(minutes=5):
                break
            frontier = work.output_window.end
        self.frontiers[identity] = frontier
        return frontier

    def fail(self, work, status):
        self.active.pop(self._key(work), None)
        self.failures.append((work, status))


def receipt(work, status="complete"):
    return MaterializationReceipt(status, work.attempt_id, 1, "b" * 64)


def cycle(state, materialize=receipt, **overrides):
    args = dict(
        identity=IDENTITY, bootstrap_start=BASE, now=BASE + timedelta(minutes=16),
        processing_delay=timedelta(minutes=1), repair_horizon=timedelta(0),
        source_lead_in=timedelta(minutes=10), max_catchup_buckets=2, max_repair_buckets=0,
        state=state, materialize=materialize,
    )
    args.update(overrides)
    return run_cycle(**args)


def test_fixed_buckets_source_lead_in_and_bounded_restart():
    state = MemoryStore()
    first = cycle(state)
    assert first.frontier_after == BASE + timedelta(minutes=10)
    assert [item.work.output_window.end for item in first.outcomes] == [
        BASE + timedelta(minutes=5), BASE + timedelta(minutes=10),
    ]
    assert first.outcomes[0].work.source_window.start == BASE - timedelta(minutes=10)
    second = cycle(state)
    assert len(second.outcomes) == 1
    assert second.frontier_before == first.frontier_after
    assert second.frontier_after == BASE + timedelta(minutes=15)
    assert not cycle(state).outcomes


@pytest.mark.parametrize("status", ["partial", "cap", "failed"])
def test_incomplete_receipt_stops_at_gap_and_retry_resumes(status):
    state = MemoryStore()
    first = cycle(state, lambda work: MaterializationReceipt(status))
    assert first.frontier_after == BASE
    assert len(first.outcomes) == 1
    assert state.failures[0][1] == status
    assert cycle(state).frontier_after == BASE + timedelta(minutes=10)


def test_empty_complete_advances_but_never_means_missing_data_success():
    state = MemoryStore()
    result = cycle(state, lambda work: MaterializationReceipt(
        "empty_complete", work.attempt_id, 0, "b" * 64,
    ))
    assert result.frontier_after == BASE + timedelta(minutes=10)
    assert len(state.completed) == 2


def test_receipt_verification_failure_never_publishes_or_advances():
    state = MemoryStore()
    state.fail_verification = True
    result = cycle(state)
    assert result.frontier_after == BASE
    assert result.outcomes[0].error_class == "ValueError"
    assert not state.completed
    assert not state.active


def test_callback_failure_is_redaction_safe_and_retryable():
    def fail(work):
        raise RuntimeError("secret detail must not be persisted")
    state = MemoryStore()
    result = cycle(state, fail)
    assert result.outcomes[0].error_class == "RuntimeError"
    assert result.frontier_after == BASE
    assert "secret" not in repr(result)


def test_repairs_are_bounded_old_completed_buckets_and_never_advance():
    state = MemoryStore()
    cycle(state)
    before = state.frontiers[IDENTITY]
    result = cycle(state, max_catchup_buckets=0, max_repair_buckets=3, repair_horizon=timedelta(minutes=15))
    assert result.frontier_after == before
    assert len(result.outcomes) == 2
    assert result.outcomes[0].work.kind == "repair"
    assert result.outcomes[0].work.output_window.end == before
    assert len(state.completed) == 4


def test_repair_horizon_excludes_stale_backlog_and_failed_repair_keeps_frontier():
    state = MemoryStore()
    cycle(state)
    result = cycle(state, lambda work: MaterializationReceipt("cap"), max_catchup_buckets=0,
                   max_repair_buckets=3, repair_horizon=timedelta(minutes=10))
    assert result.frontier_after == BASE + timedelta(minutes=10)
    assert len(result.outcomes) == 1
    assert result.outcomes[0].work.output_window.start == BASE + timedelta(minutes=5)


def test_restart_reuses_verified_immutable_receipt_without_callback():
    state = MemoryStore()
    saved = MaterializationReceipt("complete", "old-attempt", 1, "b" * 64)
    state.reuse[BASE] = saved
    calls = []
    result = cycle(state, lambda work: calls.append(work) or receipt(work))
    assert result.outcomes[0].reused
    assert len(calls) == 1
    assert state.completed[0][1] == saved


def test_duplicate_window_claim_is_rejected_before_materialization():
    state = MemoryStore()
    state.frontiers[IDENTITY] = BASE
    state.active[(IDENTITY, BASE, BASE + timedelta(minutes=5))] = "forward"
    result = cycle(state)
    assert result.outcomes[0].status == "in_progress"
    assert not state.completed


@pytest.mark.parametrize("overrides", [
    {"bootstrap_start": BASE + timedelta(seconds=1)},
    {"now": BASE.replace(tzinfo=None)},
    {"processing_delay": timedelta(seconds=-1)},
    {"repair_horizon": timedelta(seconds=-1)},
    {"source_lead_in": timedelta(seconds=-1)},
    {"max_catchup_buckets": -1},
    {"max_repair_buckets": True},
])
def test_invalid_policy_fails_before_state_claim(overrides):
    state = MemoryStore()
    with pytest.raises(ValueError):
        cycle(state, **overrides)
    assert not state.frontiers


def test_eligible_boundary_never_uses_unfinished_bucket():
    state = MemoryStore()
    result = cycle(state, now=BASE + timedelta(minutes=6, microseconds=-1))
    assert result.eligible_end == BASE
    assert not result.outcomes


def test_repair_budget_must_cover_horizon_instead_of_starving_old_buckets():
    state = MemoryStore()
    with pytest.raises(ValueError, match="repair budget"):
        cycle(state, repair_horizon=timedelta(minutes=15), max_repair_buckets=1)
    assert not state.frontiers


def test_repairs_never_reuse_previously_completed_exports():
    state = MemoryStore()
    cycle(state)
    state.reuse[BASE] = MaterializationReceipt("complete", "old-attempt", 1, "b" * 64)
    calls = []
    result = cycle(state, lambda work: calls.append(work) or receipt(work),
                   max_catchup_buckets=0, max_repair_buckets=3, repair_horizon=timedelta(minutes=15))
    assert len(calls) == 2
    assert all(not item.reused for item in result.outcomes)


@pytest.mark.parametrize("field", ["route_id", "scope_hash", "manifest_version", "mode"])
def test_progress_identity_requires_each_dimension(field):
    values = dict(route_id="source", scope_hash="scope", manifest_version="v1", mode="live")
    values[field] = ""
    with pytest.raises(ValueError):
        ProgressIdentity(**values)



def test_repair_horizon_must_align_to_complete_buckets():
    state = MemoryStore()
    with pytest.raises(ValueError, match="repair horizon"):
        cycle(state, repair_horizon=timedelta(seconds=301), max_repair_buckets=2)
    assert not state.frontiers


class WindowMemoryStore(MemoryStore):
    def __init__(self):
        super().__init__()
        self.frontiers[IDENTITY] = BASE
        self.attempts = []


def test_current_eligible_window_is_materialized_while_frontier_is_historical():
    state = WindowMemoryStore()
    calls = []
    result = run_cycle(
        identity=IDENTITY,
        bootstrap_start=BASE,
        now=BASE + timedelta(minutes=40),
        processing_delay=timedelta(minutes=1),
        repair_horizon=timedelta(0),
        source_lead_in=timedelta(0),
        max_catchup_buckets=1,
        max_repair_buckets=0,
        state=state,
        materialize=lambda work: calls.append(work) or MaterializationReceipt(
            "complete", work.attempt_id, 1, "b" * 64,
        ),
        acquisition_only=True,
    )
    assert len(calls) == 1
    assert calls[0].kind == "priority"
    assert calls[0].output_window.start == BASE + timedelta(minutes=30)
    assert calls[0].output_window.end == BASE + timedelta(minutes=35)
    assert result.frontier_before == BASE
    assert result.frontier_after == BASE


def test_priority_receipts_close_only_the_contiguous_frontier_gap():
    state = WindowMemoryStore()
    for start in (BASE + timedelta(minutes=5), BASE + timedelta(minutes=10)):
        work = BucketWork(
            IDENTITY, "priority-cycle", f"priority-{start.minute}",
            Window(start, start + timedelta(minutes=5)), Window(start, start + timedelta(minutes=5)), "priority",
        )
        receipt = MaterializationReceipt("complete", work.attempt_id, 1, "b" * 64)
        state.receipts[start] = (work, receipt)
    calls = []
    result = run_cycle(
        identity=IDENTITY,
        bootstrap_start=BASE,
        now=BASE + timedelta(minutes=20),
        processing_delay=timedelta(minutes=5),
        repair_horizon=timedelta(0),
        source_lead_in=timedelta(0),
        max_catchup_buckets=1,
        max_repair_buckets=0,
        state=state,
        materialize=lambda work: calls.append(work) or MaterializationReceipt(
            "complete", work.attempt_id, 1, "c" * 64,
        ),
    )
    assert calls[0].kind == "forward"
    assert calls[0].output_window.start == BASE
    assert result.frontier_after == BASE + timedelta(minutes=15)


def test_priority_window_inflight_claim_prevents_duplicate_source_call():
    state = WindowMemoryStore()
    start = BASE + timedelta(minutes=30)
    state.active[(IDENTITY, start, start + timedelta(minutes=5))] = "priority"
    calls = []
    result = run_cycle(
        identity=IDENTITY,
        bootstrap_start=BASE,
        now=BASE + timedelta(minutes=40),
        processing_delay=timedelta(minutes=1),
        repair_horizon=timedelta(0),
        source_lead_in=timedelta(0),
        max_catchup_buckets=1,
        max_repair_buckets=0,
        state=state,
        materialize=lambda work: calls.append(work) or receipt(work),
        acquisition_only=True,
    )
    assert not calls
    assert result.outcomes[0].status == "in_progress"
    assert result.frontier_after == BASE


def test_verified_priority_receipt_is_reused_before_replay():
    state = WindowMemoryStore()
    start = BASE + timedelta(minutes=30)
    saved = MaterializationReceipt("complete", "prior-attempt", 3, "d" * 64)
    state.reusable_receipts[start] = saved
    calls = []
    result = run_cycle(
        identity=IDENTITY,
        bootstrap_start=BASE,
        now=BASE + timedelta(minutes=40),
        processing_delay=timedelta(minutes=1),
        repair_horizon=timedelta(0),
        source_lead_in=timedelta(0),
        max_catchup_buckets=1,
        max_repair_buckets=0,
        state=state,
        materialize=lambda work: calls.append(work) or receipt(work),
        acquisition_only=True,
    )
    assert not calls
    assert result.outcomes[0].reused
    assert state.reused[0][1] == saved
    assert result.frontier_after == BASE




def test_backfill_leaves_latest_eligible_window_for_priority_acquisition():
    state = WindowMemoryStore()
    now = BASE + timedelta(minutes=10)
    backfill = run_cycle(
        identity=IDENTITY,
        bootstrap_start=BASE,
        now=now,
        processing_delay=timedelta(minutes=5),
        repair_horizon=timedelta(0),
        source_lead_in=timedelta(0),
        max_catchup_buckets=1,
        max_repair_buckets=0,
        state=state,
        materialize=lambda work: pytest.fail("backfill must leave the current eligible bucket to acquisition"),
        exclude_current_window=True,
    )
    assert not backfill.outcomes
    assert backfill.frontier_after == BASE
    acquisition = run_cycle(
        identity=IDENTITY,
        bootstrap_start=BASE,
        now=now,
        processing_delay=timedelta(minutes=5),
        repair_horizon=timedelta(0),
        source_lead_in=timedelta(0),
        max_catchup_buckets=1,
        max_repair_buckets=0,
        state=state,
        materialize=lambda work: MaterializationReceipt("complete", work.attempt_id, 1, "a" * 64),
        acquisition_only=True,
    )
    assert acquisition.outcomes[0].work.output_window == Window(BASE, BASE + timedelta(minutes=5))
    assert acquisition.frontier_after == BASE + timedelta(minutes=5)


def test_slow_route_next_window_starts_while_previous_window_is_still_active():
    state = WindowMemoryStore()
    prior_start = BASE + timedelta(minutes=30)
    state.active[(IDENTITY, prior_start, prior_start + timedelta(minutes=5))] = "priority"
    calls = []
    result = run_cycle(
        identity=IDENTITY,
        bootstrap_start=BASE,
        now=BASE + timedelta(minutes=45),
        processing_delay=timedelta(minutes=1),
        repair_horizon=timedelta(0),
        source_lead_in=timedelta(0),
        max_catchup_buckets=1,
        max_repair_buckets=0,
        state=state,
        materialize=lambda work: calls.append(work) or MaterializationReceipt(
            "complete", work.attempt_id, 1, "f" * 64,
        ),
        acquisition_only=True,
    )
    assert len(calls) == 1
    assert calls[0].output_window.start == BASE + timedelta(minutes=35)
    assert calls[0].output_window.end == BASE + timedelta(minutes=40)
    assert calls[0].kind == "priority"
    assert result.frontier_after == BASE
    assert len(state.active) == 1


def test_priority_capacity_miss_is_truthful_and_leaves_the_window_uncompleted():
    state = WindowMemoryStore()
    for index in range(5):
        start = BASE + timedelta(minutes=index * 5)
        state.active[(IDENTITY, start, start + timedelta(minutes=5))] = "priority"
    calls = []
    result = run_cycle(
        identity=IDENTITY,
        bootstrap_start=BASE,
        now=BASE + timedelta(minutes=40),
        processing_delay=timedelta(minutes=1),
        repair_horizon=timedelta(0),
        source_lead_in=timedelta(0),
        max_catchup_buckets=1,
        max_repair_buckets=0,
        state=state,
        materialize=lambda work: calls.append(work) or receipt(work),
        acquisition_only=True,
    )
    assert not calls
    assert result.outcomes[0].status == "capacity"
    assert result.frontier_after == BASE


def test_failed_priority_window_remains_retryable_without_frontier_advance():
    state = WindowMemoryStore()
    failed = run_cycle(
        identity=IDENTITY,
        bootstrap_start=BASE,
        now=BASE + timedelta(minutes=40),
        processing_delay=timedelta(minutes=1),
        repair_horizon=timedelta(0),
        source_lead_in=timedelta(0),
        max_catchup_buckets=1,
        max_repair_buckets=0,
        state=state,
        materialize=lambda work: MaterializationReceipt("partial"),
        acquisition_only=True,
    )
    assert failed.outcomes[0].status == "partial"
    assert failed.frontier_after == BASE
    assert not state.active
    retried = run_cycle(
        identity=IDENTITY,
        bootstrap_start=BASE,
        now=BASE + timedelta(minutes=40),
        processing_delay=timedelta(minutes=1),
        repair_horizon=timedelta(0),
        source_lead_in=timedelta(0),
        max_catchup_buckets=1,
        max_repair_buckets=0,
        state=state,
        materialize=lambda work: MaterializationReceipt("empty_complete", work.attempt_id, 0, "e" * 64),
        acquisition_only=True,
    )
    assert retried.outcomes[0].status == "empty_complete"
    assert retried.frontier_after == BASE
