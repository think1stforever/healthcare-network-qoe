from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol

from observe_ingest.live_runtime import (
    COMPLETE_STATUSES,
    BucketWork,
    MaterializationReceipt,
    ProgressIdentity,
    validate_bucket_start,
)
from observe_ingest.live_target import qualified_live_target, validate_snowflake_context

PROGRESS = qualified_live_target("QOE_LIVE_PROGRESS")
ATTEMPT = qualified_live_target("QOE_LIVE_ATTEMPT")
RAW_RECEIPT = qualified_live_target("QOE_LIVE_RAW_RECEIPT")
RUN = qualified_live_target("OBSERVE_INGEST_RUN")
IDENTITY_COLUMNS = ("route_id", "scope_hash", "manifest_version", "mode")
KEY_PREDICATE = " AND ".join(f"{name} = %({name})s" for name in IDENTITY_COLUMNS)
ATTEMPT_IDENTITY_PREDICATE = " AND ".join(f"A.{name} = %({name})s" for name in IDENTITY_COLUMNS)
UTC_NOW = "CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ"
MAX_ACTIVE_PRIORITY_WINDOWS = 5
MAX_ACTIVE_BACKFILL_WINDOWS = 1
MAX_FRONTIER_ADVANCE_PER_TRANSACTION = 5


class ProgressSqlExecutor(Protocol):
    def execute(self, sql: str, params: dict[str, Any]) -> int: ...
    def fetch_all(self, sql: str, params: dict[str, Any]) -> Sequence[Mapping[str, Any]]: ...


class ProgressConflict(RuntimeError):
    pass


class SnowflakeProgressStore:
    def __init__(
        self, sql_executor: ProgressSqlExecutor, *, scheduler_owner: str,
        verify_receipt: Callable[[BucketWork, MaterializationReceipt], None],
        find_reusable: Callable[[BucketWork], MaterializationReceipt | None],
    ):
        if not isinstance(scheduler_owner, str) or not scheduler_owner.strip():
            raise ValueError("scheduler_owner must be explicit")
        self.sql = sql_executor
        self.scheduler_owner = scheduler_owner
        self.verify_receipt = verify_receipt
        self.find_reusable = find_reusable

    @contextmanager
    def _transaction(self):
        self.sql.execute("BEGIN", {})
        try:
            yield
            self.sql.execute("COMMIT", {})
        except BaseException:
            self.sql.execute("ROLLBACK", {})
            raise

    def _rows(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [{str(key).lower(): value for key, value in row.items()} for row in self.sql.fetch_all(sql, params)]

    def _check_context(self) -> None:
        rows = self._rows(
            "SELECT CURRENT_DATABASE() AS DATABASE, CURRENT_SCHEMA() AS SCHEMA, CURRENT_WAREHOUSE() AS WAREHOUSE", {},
        )
        if len(rows) != 1:
            raise ValueError("Snowflake context query must return one row")
        validate_snowflake_context(**rows[0])

    def _params(self, identity: ProgressIdentity, cycle_id: str) -> dict[str, Any]:
        return {**asdict(identity), "scheduler_owner": self.scheduler_owner, "cycle_id": cycle_id}

    def _active_predicate(self) -> str:
        return (
            f"EXISTS (SELECT 1 FROM {PROGRESS} WHERE {KEY_PREDICATE} "
            "AND scheduler_owner = %(scheduler_owner)s AND active_cycle_id = %(cycle_id)s)"
        )

    def _execute_one(self, sql: str, params: dict[str, Any]) -> None:
        if self.sql.execute(sql, params) != 1:
            raise ProgressConflict("expected exactly one state change; duplicate state, overlap, or lost ownership")

    @contextmanager
    def _identity_lock(self, identity: ProgressIdentity, cycle_id: str):
        params = self._params(identity, cycle_id)
        select = f"SELECT * FROM {PROGRESS} WHERE {KEY_PREDICATE}"
        rows = self._rows(select, params)
        if len(rows) != 1:
            raise ProgressConflict("progress identity is missing or not unique")
        row = rows[0]
        if row["scheduler_owner"] != self.scheduler_owner or row["active_cycle_id"] is not None:
            raise ProgressConflict("progress owner changed or another state transaction holds the identity")
        self._execute_one(
            f"UPDATE {PROGRESS} SET active_cycle_id = %(cycle_id)s, updated_at_utc = {UTC_NOW} "
            f"WHERE {KEY_PREDICATE} AND active_cycle_id IS NULL AND scheduler_owner = %(scheduler_owner)s", params,
        )
        locked = self._rows(select, params)
        if len(locked) != 1 or locked[0]["active_cycle_id"] != cycle_id:
            raise ProgressConflict("identity transaction lock was not exclusive")
        try:
            yield locked[0]
        finally:
            self._execute_one(
                f"UPDATE {PROGRESS} SET active_cycle_id = NULL, updated_at_utc = {UTC_NOW} "
                f"WHERE {KEY_PREDICATE} AND active_cycle_id = %(cycle_id)s "
                "AND scheduler_owner = %(scheduler_owner)s", params,
            )

    def claim(self, identity: ProgressIdentity, bootstrap_start: datetime, cycle_id: str) -> datetime:
        validate_bucket_start(bootstrap_start)
        self._check_context()
        params = {**self._params(identity, cycle_id), "bootstrap_start": bootstrap_start}
        select = f"SELECT * FROM {PROGRESS} WHERE {KEY_PREDICATE}"
        with self._transaction():
            rows = self._rows(select, params)
            if not rows:
                self._execute_one(
                    f"INSERT INTO {PROGRESS} ({', '.join(IDENTITY_COLUMNS)}, bootstrap_start_utc, frontier_utc, "
                    "scheduler_owner) SELECT %(route_id)s, %(scope_hash)s, %(manifest_version)s, %(mode)s, "
                    "%(bootstrap_start)s, %(bootstrap_start)s, %(scheduler_owner)s", params,
                )
                rows = self._rows(select, params)
            if len(rows) != 1:
                raise ProgressConflict("progress identity is not unique; standard-table primary keys are not enforced")
            row = rows[0]
            if (_utc(row["bootstrap_start_utc"]) != bootstrap_start
                    or row["scheduler_owner"] != self.scheduler_owner or row["active_cycle_id"] is not None):
                raise ProgressConflict("bootstrap/owner mismatch or a legacy cycle is still active")
            with self._identity_lock(identity, cycle_id):
                return self._advance_frontier_locked(identity, cycle_id)

    def frontier(self, identity: ProgressIdentity) -> datetime:
        rows = self._rows(f"SELECT * FROM {PROGRESS} WHERE {KEY_PREDICATE}", asdict(identity))
        if len(rows) != 1 or rows[0]["scheduler_owner"] != self.scheduler_owner:
            raise ProgressConflict("progress identity is missing, duplicated, or owned by another scheduler")
        return _utc(rows[0]["frontier_utc"])

    def release(self, identity: ProgressIdentity, cycle_id: str) -> None:
        with self._transaction():
            self._execute_one(
                f"UPDATE {PROGRESS} SET active_cycle_id = NULL, updated_at_utc = {UTC_NOW} "
                f"WHERE {KEY_PREDICATE} AND active_cycle_id = %(cycle_id)s AND scheduler_owner = %(scheduler_owner)s",
                self._params(identity, cycle_id),
            )

    def recover_cycle(self, identity: ProgressIdentity, abandoned_cycle_id: str) -> None:
        self._check_context()
        params = self._params(identity, abandoned_cycle_id)
        with self._transaction():
            rows = self._rows(f"SELECT * FROM {PROGRESS} WHERE {KEY_PREDICATE}", params)
            if len(rows) != 1 or rows[0]["scheduler_owner"] != self.scheduler_owner:
                raise ProgressConflict("cannot recover a missing, duplicated, or differently owned identity")
            active = rows[0]["active_cycle_id"]
            if active not in (None, abandoned_cycle_id):
                raise ProgressConflict("a different cycle still owns the identity")
            if active == abandoned_cycle_id:
                self._execute_one(
                    f"UPDATE {PROGRESS} SET active_cycle_id = NULL, updated_at_utc = {UTC_NOW} "
                    f"WHERE {KEY_PREDICATE} AND active_cycle_id = %(cycle_id)s "
                    "AND scheduler_owner = %(scheduler_owner)s", params,
                )
            failed = self.sql.execute(
                f"UPDATE {ATTEMPT} SET status = 'failed', completed_at_utc = {UTC_NOW} "
                f"WHERE {KEY_PREDICATE} AND cycle_id = %(cycle_id)s AND status = 'started'", params,
            )
            if failed < 1 and active is None:
                raise ProgressConflict("abandoned cycle has no active attempt to recover")

    def _work_params(self, work: BucketWork) -> dict[str, Any]:
        return {
            **self._params(work.identity, work.cycle_id), "attempt_id": work.attempt_id, "kind": work.kind,
            "bucket_start": work.output_window.start, "bucket_end": work.output_window.end,
            "source_start": work.source_window.start, "source_end": work.source_window.end,
        }

    def _window_attempts(self, work: BucketWork) -> list[dict[str, Any]]:
        return self._rows(
            f"SELECT * FROM {ATTEMPT} WHERE {KEY_PREDICATE} AND bucket_start_utc = %(bucket_start)s "
            "AND bucket_end_utc = %(bucket_end)s AND source_start_utc = %(source_start)s "
            "AND source_end_utc = %(source_end)s",
            self._work_params(work),
        )

    def _active_window_count(self, work: BucketWork, kinds: tuple[str, ...]) -> int:
        params = self._work_params(work)
        kind_binds = ", ".join(f"%(active_kind_{index})s" for index in range(len(kinds)))
        params.update({f"active_kind_{index}": kind for index, kind in enumerate(kinds)})
        rows = self._rows(
            f"SELECT COUNT(*) AS active_count FROM {ATTEMPT} WHERE {KEY_PREDICATE} "
            f"AND status = 'started' AND kind IN ({kind_binds})", params,
        )
        if len(rows) != 1 or type(rows[0].get("active_count")) is not int or rows[0]["active_count"] < 0:
            raise ProgressConflict("active-window count is invalid")
        return rows[0]["active_count"]

    def start_attempt(self, work: BucketWork) -> str:
        if work.kind not in {"forward", "priority", "repair"}:
            raise ValueError("unknown work kind")
        params = self._work_params(work)
        with self._transaction():
            with self._identity_lock(work.identity, work.cycle_id):
                prior = self._window_attempts(work)
                if work.kind == "repair":
                    blocking = {"started"}
                    allowed_prior = {"started", "complete", "empty_complete", "failed", "partial", "cap"}
                else:
                    blocking = {"started", "complete", "empty_complete"}
                    allowed_prior = {"failed", "partial", "cap"}
                if any(row["status"] in blocking for row in prior):
                    return "in_progress"
                if any(row["status"] not in allowed_prior for row in prior):
                    raise ProgressConflict("window has an unknown prior attempt state")
                if work.kind == "priority":
                    saturated = self._active_window_count(work, ("priority",)) >= MAX_ACTIVE_PRIORITY_WINDOWS
                else:
                    saturated = self._active_window_count(work, ("forward", "repair")) >= MAX_ACTIVE_BACKFILL_WINDOWS
                if saturated:
                    capacity_params = {**params, "kind": "capacity"}
                    self._execute_one(
                        f"INSERT INTO {ATTEMPT} ({', '.join(IDENTITY_COLUMNS)}, cycle_id, attempt_id, kind, "
                        "bucket_start_utc, bucket_end_utc, source_start_utc, source_end_utc, status, "
                        "started_at_utc, completed_at_utc) SELECT %(route_id)s, %(scope_hash)s, "
                        "%(manifest_version)s, %(mode)s, %(cycle_id)s, %(attempt_id)s, %(kind)s, "
                        "%(bucket_start)s, %(bucket_end)s, %(source_start)s, %(source_end)s, 'failed', "
                        f"{UTC_NOW}, {UTC_NOW} WHERE {self._active_predicate()}", capacity_params,
                    )
                    return "capacity"
                self._execute_one(
                    f"INSERT INTO {ATTEMPT} ({', '.join(IDENTITY_COLUMNS)}, cycle_id, attempt_id, kind, "
                    "bucket_start_utc, bucket_end_utc, source_start_utc, source_end_utc, status, started_at_utc) "
                    "SELECT %(route_id)s, %(scope_hash)s, %(manifest_version)s, %(mode)s, %(cycle_id)s, "
                    "%(attempt_id)s, %(kind)s, %(bucket_start)s, %(bucket_end)s, %(source_start)s, "
                    "%(source_end)s, 'started', "
                    f"{UTC_NOW} WHERE {self._active_predicate()}", params,
                )
        return "claimed"

    def source_request_started(self, work: BucketWork, started_at: datetime) -> None:
        if (not isinstance(started_at, datetime) or started_at.tzinfo is None
                or started_at.utcoffset() != timedelta(0)):
            raise ValueError("source request start time must be explicitly UTC")
        params = {
            **self._work_params(work), "source_request_started_at_utc": started_at.astimezone(timezone.utc),
        }
        with self._transaction():
            self._execute_one(
                f"UPDATE {ATTEMPT} SET source_request_started_at_utc = %(source_request_started_at_utc)s "
                f"WHERE attempt_id = %(attempt_id)s AND cycle_id = %(cycle_id)s AND status = 'started' "
                f"AND {KEY_PREDICATE} AND source_request_started_at_utc IS NULL", params,
            )

    def reusable(self, work: BucketWork) -> MaterializationReceipt | None:
        return self.find_reusable(work)

    def _verify_receipt(self, work: BucketWork, receipt: MaterializationReceipt) -> None:
        if receipt.status not in COMPLETE_STATUSES or type(receipt.row_count) is not int or receipt.row_count < 0:
            raise ValueError("publication requires a complete materialization receipt")
        if (receipt.status == "empty_complete") != (receipt.row_count == 0):
            raise ValueError("empty-complete receipt must explicitly match zero rows")
        if not isinstance(receipt.ingest_run_id, str) or not receipt.ingest_run_id.strip():
            raise ValueError("receipt must identify the completed ingest attempt")
        value = receipt.row_set_hash
        if not isinstance(value, str) or len(value) != 64 or any(ch not in "0123456789abcdef" for ch in value):
            raise ValueError("receipt row set hash must be a SHA-256 digest")
        if self.verify_receipt(work, receipt) is not None:
            raise ValueError("receipt verification must return None on success or raise on mismatch")

    def _advance_frontier_locked(self, identity: ProgressIdentity, cycle_id: str) -> datetime:
        params = self._params(identity, cycle_id)
        rows = self._rows(
            f"SELECT frontier_utc FROM {PROGRESS} WHERE {KEY_PREDICATE} "
            "AND scheduler_owner = %(scheduler_owner)s AND active_cycle_id = %(cycle_id)s", params,
        )
        if len(rows) != 1:
            raise ProgressConflict("frontier update lost its identity lock")
        frontier = _utc(rows[0]["frontier_utc"])
        bucket = timedelta(seconds=300)
        for _ in range(MAX_FRONTIER_ADVANCE_PER_TRANSACTION):
            window_params = {**params, "bucket_start": frontier, "bucket_end": frontier + bucket}
            attempts = self._rows(
                f"SELECT A.bucket_end_utc, A.status, A.row_count, A.row_set_hash, "
                "A.source_start_utc, A.source_end_utc, COUNT(*) AS linked_row_count, "
                "COUNT(DISTINCT A.ingest_run_id) AS linked_run_count "
                f"FROM {ATTEMPT} A JOIN {RAW_RECEIPT} R ON R.ingest_run_id = A.ingest_run_id "
                "AND R.attempt_id = A.attempt_id AND R.cycle_id = A.cycle_id "
                "AND R.route_id = A.route_id AND R.scope_hash = A.scope_hash "
                "AND R.manifest_version = A.manifest_version AND R.mode = A.mode "
                "AND R.output_start_utc = A.bucket_start_utc AND R.output_end_utc = A.bucket_end_utc "
                "AND R.source_start_utc = A.source_start_utc AND R.source_end_utc = A.source_end_utc "
                "AND R.status = A.status AND R.row_count = A.row_count AND R.row_set_hash = A.row_set_hash "
                f"JOIN {RUN} I ON I.run_id = A.ingest_run_id AND I.route_id = A.route_id "
                "AND I.scope_hash = A.scope_hash AND I.manifest_version = A.manifest_version "
                "AND I.request_window_start = A.source_start_utc AND I.request_window_end = A.source_end_utc "
                "AND I.status = 'success' AND I.ended_at IS NOT NULL "
                f"WHERE {ATTEMPT_IDENTITY_PREDICATE} AND A.ingest_run_id IS NOT NULL "
                "AND A.bucket_start_utc = %(bucket_start)s AND A.bucket_end_utc = %(bucket_end)s "
                "AND A.source_end_utc = %(bucket_end)s AND A.source_start_utc <= %(bucket_start)s "
                "AND A.kind IN ('forward', 'priority') AND A.status IN ('complete', 'empty_complete') "
                "GROUP BY A.bucket_end_utc, A.status, A.row_count, A.row_set_hash, "
                "A.source_start_utc, A.source_end_utc LIMIT 2", window_params,
            )
            if not attempts:
                break
            proofs = {
                (row["status"], row["row_count"], row["row_set_hash"], row["bucket_end_utc"],
                 row["source_start_utc"], row["source_end_utc"])
                for row in attempts
            }
            if len(proofs) != 1:
                raise ProgressConflict("contiguous window has conflicting completed receipts")
            status, row_count, row_set_hash, bucket_end, source_start, source_end = next(iter(proofs))
            linked_rows = attempts[0]["linked_row_count"]
            linked_runs = attempts[0]["linked_run_count"]
            if (type(linked_rows) is not int or linked_rows < 1 or linked_rows != linked_runs
                    or status not in COMPLETE_STATUSES or type(row_count) is not int or row_count < 0
                    or (status == "empty_complete") != (row_count == 0)
                    or not isinstance(row_set_hash, str) or len(row_set_hash) != 64
                    or any(char not in "0123456789abcdef" for char in row_set_hash)
                    or type(linked_runs) is not int or linked_runs < 1
                    or _utc(bucket_end) != frontier + bucket
                    or _utc(source_start) > frontier or _utc(source_end) != frontier + bucket):
                raise ProgressConflict("contiguous window receipt is invalid")
            next_frontier = frontier + bucket
            self._execute_one(
                f"UPDATE {PROGRESS} SET frontier_utc = %(bucket_end)s, updated_at_utc = {UTC_NOW} "
                f"WHERE {KEY_PREDICATE} AND scheduler_owner = %(scheduler_owner)s "
                "AND active_cycle_id = %(cycle_id)s AND frontier_utc = %(frontier_before)s",
                {**params, "bucket_end": next_frontier, "frontier_before": frontier},
            )
            frontier = next_frontier
        return frontier

    def _frontier_locked(self, identity: ProgressIdentity, cycle_id: str) -> datetime:
        rows = self._rows(
            f"SELECT frontier_utc FROM {PROGRESS} WHERE {KEY_PREDICATE} "
            "AND scheduler_owner = %(scheduler_owner)s AND active_cycle_id = %(cycle_id)s",
            self._params(identity, cycle_id),
        )
        if len(rows) != 1:
            raise ProgressConflict("progress identity is missing from its state transaction")
        return _utc(rows[0]["frontier_utc"])

    def complete(self, work: BucketWork, receipt: MaterializationReceipt) -> datetime:
        self._verify_receipt(work, receipt)
        if receipt.ingest_run_id != work.attempt_id:
            raise ProgressConflict("a fresh window completion must reference its owned ingest attempt")
        params = {**self._work_params(work), **asdict(receipt)}
        with self._transaction():
            with self._identity_lock(work.identity, work.cycle_id):
                rows = self._rows(
                    f"SELECT * FROM {ATTEMPT} WHERE {KEY_PREDICATE} AND attempt_id = %(attempt_id)s "
                    "AND cycle_id = %(cycle_id)s AND bucket_start_utc = %(bucket_start)s "
                    "AND bucket_end_utc = %(bucket_end)s AND source_start_utc = %(source_start)s "
                    "AND source_end_utc = %(source_end)s", params,
                )
                if len(rows) != 1:
                    raise ProgressConflict("window completion has no unique owned attempt")
                row = rows[0]
                if row["status"] in {"started", "failed"}:
                    self._execute_one(
                        f"UPDATE {ATTEMPT} SET status = %(status)s, ingest_run_id = %(ingest_run_id)s, "
                        "row_count = %(row_count)s, row_set_hash = %(row_set_hash)s, "
                        f"completed_at_utc = {UTC_NOW} WHERE attempt_id = %(attempt_id)s "
                        "AND cycle_id = %(cycle_id)s AND status IN ('started', 'failed') "
                        f"AND {KEY_PREDICATE} AND bucket_start_utc = %(bucket_start)s "
                        "AND bucket_end_utc = %(bucket_end)s AND source_start_utc = %(source_start)s "
                        "AND source_end_utc = %(source_end)s AND " + self._active_predicate(), params,
                    )
                elif (row["status"] != receipt.status or row["ingest_run_id"] != receipt.ingest_run_id
                      or row["row_count"] != receipt.row_count or row["row_set_hash"] != receipt.row_set_hash):
                    raise ProgressConflict("completed attempt conflicts with the verified receipt")
                if work.kind in {"forward", "priority"}:
                    return self._advance_frontier_locked(work.identity, work.cycle_id)
                if work.kind != "repair":
                    raise ValueError("unknown work kind")
                return self._frontier_locked(work.identity, work.cycle_id)

    def complete_reused(self, work: BucketWork, receipt: MaterializationReceipt) -> datetime:
        self._verify_receipt(work, receipt)
        params = {
            **self._work_params(work), **asdict(receipt), "reused_attempt_id": receipt.ingest_run_id,
        }
        with self._transaction():
            with self._identity_lock(work.identity, work.cycle_id):
                prior = self._rows(
                    f"SELECT * FROM {ATTEMPT} WHERE {KEY_PREDICATE} "
                    "AND attempt_id = %(reused_attempt_id)s AND bucket_start_utc = %(bucket_start)s "
                    "AND bucket_end_utc = %(bucket_end)s AND source_start_utc = %(source_start)s "
                    "AND source_end_utc = %(source_end)s", params,
                )
                if len(prior) != 1:
                    raise ProgressConflict("verified receipt has no unique durable window attempt")
                row = prior[0]
                if row["status"] in {"started", "failed"}:
                    self._execute_one(
                        f"UPDATE {ATTEMPT} SET status = %(status)s, ingest_run_id = %(ingest_run_id)s, "
                        "row_count = %(row_count)s, row_set_hash = %(row_set_hash)s, "
                        f"completed_at_utc = {UTC_NOW} WHERE {KEY_PREDICATE} "
                        "AND attempt_id = %(reused_attempt_id)s AND status IN ('started', 'failed') "
                        f"AND {self._active_predicate()}", params,
                    )
                elif (row["status"] != receipt.status or row["ingest_run_id"] != receipt.ingest_run_id
                      or row["row_count"] != receipt.row_count or row["row_set_hash"] != receipt.row_set_hash):
                    raise ProgressConflict("verified receipt differs from its completed attempt")
                if work.kind in {"forward", "priority"}:
                    return self._advance_frontier_locked(work.identity, work.cycle_id)
                if work.kind != "repair":
                    raise ValueError("unknown work kind")
                return self._frontier_locked(work.identity, work.cycle_id)

    def fail(self, work: BucketWork, status: str) -> None:
        if status not in {"partial", "cap", "failed"}:
            raise ValueError("failure status must not indicate completion")
        params = {**self._work_params(work), "status": status}
        with self._transaction():
            with self._identity_lock(work.identity, work.cycle_id):
                self._execute_one(
                    f"UPDATE {ATTEMPT} SET status = %(status)s, completed_at_utc = {UTC_NOW} "
                    f"WHERE attempt_id = %(attempt_id)s AND cycle_id = %(cycle_id)s AND status = 'started' "
                    f"AND {KEY_PREDICATE} AND bucket_start_utc = %(bucket_start)s "
                    "AND bucket_end_utc = %(bucket_end)s AND source_start_utc = %(source_start)s "
                    f"AND source_end_utc = %(source_end)s AND {self._active_predicate()}", params,
                )


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
