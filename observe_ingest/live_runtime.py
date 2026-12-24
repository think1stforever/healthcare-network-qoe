from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Callable, Protocol

from observe_ingest.run_id import new_run_id
from observe_ingest.types import Window, _require_utc

BUCKET_SECONDS = 300
COMPLETE_STATUSES = frozenset({"complete", "empty_complete"})


@dataclass(frozen=True)
class ProgressIdentity:
    route_id: str
    scope_hash: str
    manifest_version: str
    mode: str = "live"

    def __post_init__(self) -> None:
        for value in (self.route_id, self.scope_hash, self.manifest_version, self.mode):
            if not isinstance(value, str) or not value.strip():
                raise ValueError("progress identity dimensions must be non-empty strings")


@dataclass(frozen=True)
class BucketWork:
    identity: ProgressIdentity
    cycle_id: str
    attempt_id: str
    output_window: Window
    source_window: Window
    kind: str


@dataclass(frozen=True)
class MaterializationReceipt:
    status: str
    ingest_run_id: str | None = None
    row_count: int | None = None
    row_set_hash: str | None = None


@dataclass(frozen=True)
class BucketOutcome:
    work: BucketWork
    status: str
    reused: bool
    error_class: str | None = None
    frontier_after: datetime | None = None


@dataclass(frozen=True)
class CycleResult:
    cycle_id: str
    frontier_before: datetime
    frontier_after: datetime
    eligible_end: datetime
    outcomes: tuple[BucketOutcome, ...]


class ProgressStore(Protocol):
    def claim(self, identity: ProgressIdentity, bootstrap_start: datetime, cycle_id: str) -> datetime: ...
    def frontier(self, identity: ProgressIdentity) -> datetime: ...
    def start_attempt(self, work: BucketWork) -> str: ...
    def reusable(self, work: BucketWork) -> MaterializationReceipt | None: ...
    def source_request_started(self, work: BucketWork, started_at: datetime) -> None: ...
    def complete(self, work: BucketWork, receipt: MaterializationReceipt) -> datetime: ...
    def complete_reused(self, work: BucketWork, receipt: MaterializationReceipt) -> datetime: ...
    def fail(self, work: BucketWork, status: str) -> None: ...


def run_cycle(
    *, identity: ProgressIdentity, bootstrap_start: datetime, now: datetime,
    processing_delay: timedelta, repair_horizon: timedelta, source_lead_in: timedelta,
    max_catchup_buckets: int, max_repair_buckets: int, state: ProgressStore,
    materialize: Callable[[BucketWork], MaterializationReceipt], acquisition_only: bool = False,
    exclude_current_window: bool = False,
) -> CycleResult:
    validate_bucket_start(bootstrap_start)
    _require_utc("now", now)
    for name, value in (("processing_delay", processing_delay), ("repair_horizon", repair_horizon),
                        ("source_lead_in", source_lead_in)):
        if not isinstance(value, timedelta) or value < timedelta(0):
            raise ValueError(f"{name} must be a nonnegative timedelta")
    for name, value in (("max_catchup_buckets", max_catchup_buckets), ("max_repair_buckets", max_repair_buckets)):
        if type(value) is not int or value < 0:
            raise ValueError(f"{name} must be a nonnegative integer")
    if type(acquisition_only) is not bool or type(exclude_current_window) is not bool:
        raise ValueError("window execution selection must be explicit booleans")
    if acquisition_only and exclude_current_window:
        raise ValueError("current-window acquisition and exclusion are mutually exclusive")
    if repair_horizon % timedelta(seconds=BUCKET_SECONDS):
        raise ValueError("repair horizon must align to 300-second buckets")
    repair_slots = repair_horizon // timedelta(seconds=BUCKET_SECONDS)
    if max_repair_buckets < repair_slots:
        raise ValueError("repair budget must cover every bucket in the configured repair horizon")
    eligible_end = floor_bucket(now - processing_delay)
    cycle_id = new_run_id()
    frontier_before = state.claim(identity, bootstrap_start, cycle_id)
    frontier = frontier_before
    outcomes = []
    bucket = timedelta(seconds=BUCKET_SECONDS)
    validate_bucket_start(frontier)
    if frontier < bootstrap_start:
        raise ValueError("persisted frontier precedes bootstrap")
    if acquisition_only:
        output_start = eligible_end - bucket
        if output_start >= bootstrap_start:
            work = BucketWork(
                identity, cycle_id, new_run_id(), Window(output_start, eligible_end),
                Window(output_start - source_lead_in, eligible_end), "priority",
            )
            outcomes.append(_run_bucket(work, state, materialize))
        return CycleResult(cycle_id, frontier_before, state.frontier(identity), eligible_end, tuple(outcomes))
    for _ in range(max_catchup_buckets):
        frontier = state.frontier(identity)
        if (frontier + bucket > eligible_end
                or (exclude_current_window and frontier + bucket == eligible_end)):
            break
        work = BucketWork(identity, cycle_id, new_run_id(), Window(frontier, frontier + bucket),
                          Window(frontier - source_lead_in, frontier + bucket), "forward")
        outcome = _run_bucket(work, state, materialize)
        outcomes.append(outcome)
        if outcome.status not in COMPLETE_STATUSES:
            break
    repair_end = min(frontier_before, eligible_end - bucket if exclude_current_window else eligible_end)
    repair_floor = max(bootstrap_start, eligible_end - repair_horizon)
    for _ in range(max_repair_buckets):
        if repair_end - bucket < repair_floor:
            break
        work = BucketWork(identity, cycle_id, new_run_id(), Window(repair_end - bucket, repair_end),
                          Window(repair_end - bucket - source_lead_in, repair_end), "repair")
        outcomes.append(_run_bucket(work, state, materialize))
        repair_end -= bucket
    frontier = state.frontier(identity)
    return CycleResult(cycle_id, frontier_before, frontier, eligible_end, tuple(outcomes))


def _run_bucket(
    work: BucketWork, state: ProgressStore, materialize: Callable[[BucketWork], MaterializationReceipt],
) -> BucketOutcome:
    reused = False
    claimed = False
    try:
        receipt = state.reusable(work) if work.kind in {"forward", "priority"} else None
        if receipt is not None:
            reused = True
            frontier = state.complete_reused(work, receipt)
            return BucketOutcome(work, receipt.status, True, frontier_after=frontier)
        claim = state.start_attempt(work)
        if claim == "capacity":
            return BucketOutcome(work, "capacity", False, frontier_after=state.frontier(work.identity))
        if claim == "in_progress":
            receipt = state.reusable(work) if work.kind in {"forward", "priority"} else None
            if receipt is not None:
                reused = True
                frontier = state.complete_reused(work, receipt)
                return BucketOutcome(work, receipt.status, True, frontier_after=frontier)
            return BucketOutcome(work, "in_progress", False, frontier_after=state.frontier(work.identity))
        if claim != "claimed":
            raise ValueError("unrecognized per-window claim result")
        claimed = True
        receipt = materialize(work)
        if receipt.status not in COMPLETE_STATUSES:
            if receipt.status not in {"partial", "cap", "failed"}:
                raise ValueError("unrecognized materialization status")
            state.fail(work, receipt.status)
            claimed = False
            return BucketOutcome(work, receipt.status, reused, frontier_after=state.frontier(work.identity))
        frontier = state.complete(work, receipt)
        claimed = False
        return BucketOutcome(work, receipt.status, reused, frontier_after=frontier)
    except Exception as error:
        if claimed:
            state.fail(work, "failed")
        return BucketOutcome(
            work, "failed", reused, type(error).__name__, state.frontier(work.identity),
        )


def floor_bucket(value: datetime) -> datetime:
    _require_utc("bucket time", value)
    return value.replace(minute=value.minute - value.minute % 5, second=0, microsecond=0)


def validate_bucket_start(value: datetime) -> None:
    if floor_bucket(value) != value:
        raise ValueError("bucket start must align to a 300-second UTC boundary")
