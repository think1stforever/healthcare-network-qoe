from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from observe_ingest.live_progress import ATTEMPT as ATTEMPT_TABLE
from observe_ingest.live_progress import PROGRESS as PROGRESS_TABLE
from observe_ingest.live_progress import RAW_RECEIPT as RAW_RECEIPT_TABLE
from observe_ingest.live_progress import RUN as RUN_TABLE
from observe_ingest.live_progress import ProgressConflict, SnowflakeProgressStore
from observe_ingest.live_runtime import BucketWork, MaterializationReceipt, ProgressIdentity
from observe_ingest.types import Window

BASE = datetime(2026, 11, 18, tzinfo=timezone.utc)
IDENTITY = ProgressIdentity("route'bind", "scope", "v1")
WORK = BucketWork(IDENTITY, "cycle", "attempt", Window(BASE, BASE + timedelta(minutes=5)),
                  Window(BASE - timedelta(minutes=10), BASE + timedelta(minutes=5)), "forward")
RECEIPT = MaterializationReceipt("complete", WORK.attempt_id, 1, "b" * 64)
CONTEXT = {"DATABASE": "HEALTH_OPS_DB", "SCHEMA": "STG_OBSERVE", "WAREHOUSE": "HEALTH_OPS_WH_S"}
PROGRESS = {"BOOTSTRAP_START_UTC": BASE, "FRONTIER_UTC": BASE, "SCHEDULER_OWNER": "scheduler",
            "ACTIVE_CYCLE_ID": None}


class ScriptedSql:
    def __init__(self, reads=(), counts=()):
        self.reads = list(reads)
        self.counts = list(counts)
        self.calls = []

    def fetch_all(self, sql, params):
        self.calls.append(("read", sql, params))
        assert self.reads, sql
        return self.reads.pop(0)

    def execute(self, sql, params):
        self.calls.append(("write", sql, params))
        if sql in {"BEGIN", "COMMIT", "ROLLBACK"}:
            return 0
        return self.counts.pop(0) if self.counts else 1




class WindowLedgerSql:
    def __init__(self):
        self.progress = {
            **{key.lower(): value for key, value in PROGRESS.items()},
            **{key: value for key, value in IDENTITY.__dict__.items()},
        }
        self.attempts = []
        self.raw_receipts = []
        self.runs = []
        self.calls = []
        self.frontier_cas_fail = False
        self.fail_attempt_updates = False
        self.source_end_offset = timedelta(0)

    def _identity_matches(self, row, params):
        return all(row.get(field) == params.get(field) for field in IDENTITY_COLUMNS_FOR_TEST)

    def fetch_all(self, sql, params):
        self.calls.append(("read", sql, params))
        lowered = sql.lower()
        if "current_database()" in lowered:
            return [{"DATABASE": "HEALTH_OPS_DB", "SCHEMA": "STG_OBSERVE", "WAREHOUSE": "HEALTH_OPS_WH_S"}]
        if "from " + PROGRESS_TABLE.lower() in lowered:
            return [dict(self.progress)] if self._identity_matches(self.progress, params) else []
        if "from " + ATTEMPT_TABLE.lower() in lowered:
            rows = [row for row in self.attempts if self._identity_matches(row, params)]
            if "join " + RAW_RECEIPT_TABLE.lower() in lowered and "join " + RUN_TABLE.lower() in lowered:
                return self._contiguous_receipt_rows(rows, params)
            if "count(*) as active_count" in lowered:
                kinds = {params[key] for key in params if key.startswith("active_kind_")}
                return [{"ACTIVE_COUNT": sum(row["status"] == "started" and row["kind"] in kinds for row in rows)}]
            if "reused_attempt_id" in params:
                rows = [row for row in rows if row["attempt_id"] == params["reused_attempt_id"]]
            elif "attempt_id = %(attempt_id)s" in lowered:
                rows = [row for row in rows if row["attempt_id"] == params["attempt_id"]
                        and row["cycle_id"] == params["cycle_id"]]
            if "bucket_start" in params:
                rows = [row for row in rows if row["bucket_start_utc"] == params["bucket_start"]]
            if "bucket_end" in params:
                rows = [row for row in rows if row["bucket_end_utc"] == params["bucket_end"]]
            if "source_start" in params:
                rows = [row for row in rows if row["source_start_utc"] == params["source_start"]]
            if "source_end" in params:
                rows = [row for row in rows if row["source_end_utc"] == params["source_end"]]
            if "bucket_start" in params and "kind in ('forward', 'priority')" in lowered:
                rows = [row for row in rows if row["kind"] in {"forward", "priority"}
                        and row["status"] in {"complete", "empty_complete"}]
            return [dict(row) for row in rows]
        return []

    def execute(self, sql, params):
        self.calls.append(("write", sql, params))
        if sql in {"BEGIN", "BEGIN TRANSACTION", "COMMIT", "ROLLBACK"}:
            return 0
        lowered = sql.lower()
        if "update " + PROGRESS_TABLE.lower() in lowered and "set active_cycle_id = %(cycle_id)s" in lowered:
            if self.progress["active_cycle_id"] is not None:
                return 0
            self.progress["active_cycle_id"] = params["cycle_id"]
            return 1
        if "update " + PROGRESS_TABLE.lower() in lowered and "set active_cycle_id = null" in lowered:
            if self.progress["active_cycle_id"] != params["cycle_id"]:
                return 0
            self.progress["active_cycle_id"] = None
            return 1
        if "insert into " + PROGRESS_TABLE.lower() in lowered:
            self.progress.update({
                "route_id": params["route_id"], "scope_hash": params["scope_hash"],
                "manifest_version": params["manifest_version"], "mode": params["mode"],
                "bootstrap_start_utc": params["bootstrap_start"], "frontier_utc": params["bootstrap_start"],
                "scheduler_owner": params["scheduler_owner"], "active_cycle_id": None,
            })
            return 1
        if "insert into " + ATTEMPT_TABLE.lower() in lowered:
            row = {field: params[field] for field in (
                "route_id", "scope_hash", "manifest_version", "mode", "cycle_id", "attempt_id", "kind",
                "bucket_start", "bucket_end", "source_start", "source_end",
            )}
            row.update({
                "bucket_start_utc": row.pop("bucket_start"), "bucket_end_utc": row.pop("bucket_end"),
                "source_start_utc": row.pop("source_start"), "source_end_utc": row.pop("source_end"),
                "status": "failed" if "'failed'" in lowered else "started",
                "started_at_utc": BASE, "completed_at_utc": BASE if "'failed'" in lowered else None,
                "ingest_run_id": None, "row_count": None, "row_set_hash": None,
                "source_request_started_at_utc": None,
            })
            self.attempts.append(row)
            return 1
        if "update " + ATTEMPT_TABLE.lower() in lowered and "source_request_started_at_utc =" in lowered:
            row = self._find_attempt(params)
            if row is None or row["source_request_started_at_utc"] is not None or row["status"] != "started":
                return 0
            row["source_request_started_at_utc"] = params["source_request_started_at_utc"]
            return 1
        if "update " + ATTEMPT_TABLE.lower() in lowered and "set status = 'failed'" in lowered:
            rows = [row for row in self.attempts if self._identity_matches(row, params)
                    and row["cycle_id"] == params["cycle_id"] and row["status"] == "started"]
            for row in rows:
                row["status"] = "failed"
                row["completed_at_utc"] = BASE
            return len(rows)
        if "update " + ATTEMPT_TABLE.lower() in lowered and "set status = %(status)s" in lowered:
            if self.fail_attempt_updates:
                return 0
            row = self._find_attempt(params)
            if row is None or row["status"] not in {"started", "failed"}:
                return 0
            row.update({
                "status": params["status"], "ingest_run_id": params.get("ingest_run_id"),
                "row_count": params.get("row_count"), "row_set_hash": params.get("row_set_hash"),
                "completed_at_utc": BASE,
            })
            if params["status"] in {"complete", "empty_complete"}:
                self._record_verified_receipt(row)
            return 1
        if "update " + PROGRESS_TABLE.lower() in lowered and "set frontier_utc =" in lowered:
            if self.frontier_cas_fail:
                return 0
            if (self.progress["active_cycle_id"] != params["cycle_id"]
                    or self.progress["frontier_utc"] != params["frontier_before"]):
                return 0
            self.progress["frontier_utc"] = params["bucket_end"]
            return 1
        return 1

    def _record_verified_receipt(self, attempt):
        receipt = {
            "route_id": attempt["route_id"], "scope_hash": attempt["scope_hash"],
            "manifest_version": attempt["manifest_version"], "mode": attempt["mode"],
            "ingest_run_id": attempt["ingest_run_id"], "attempt_id": attempt["attempt_id"],
            "cycle_id": attempt["cycle_id"], "output_start_utc": attempt["bucket_start_utc"],
            "output_end_utc": attempt["bucket_end_utc"], "source_start_utc": attempt["source_start_utc"],
            "source_end_utc": attempt["source_end_utc"] + self.source_end_offset, "status": attempt["status"],
            "row_count": attempt["row_count"], "row_set_hash": attempt["row_set_hash"],
        }
        self.raw_receipts.append(receipt)
        self.runs.append({
            "run_id": attempt["ingest_run_id"], "route_id": attempt["route_id"],
            "scope_hash": attempt["scope_hash"], "manifest_version": attempt["manifest_version"],
            "request_window_start": attempt["source_start_utc"],
            "request_window_end": attempt["source_end_utc"], "status": "success", "ended_at": BASE,
        })

    def _contiguous_receipt_rows(self, attempts, params):
        grouped = {}
        for attempt in attempts:
            if (attempt["kind"] not in {"forward", "priority"}
                    or attempt["status"] not in {"complete", "empty_complete"}
                    or attempt["bucket_start_utc"] != params["bucket_start"]
                    or attempt["bucket_end_utc"] != params["bucket_end"]
                    or attempt["source_end_utc"] != params["bucket_end"]
                    or attempt["source_start_utc"] > params["bucket_start"]
                    or not attempt.get("ingest_run_id")):
                continue
            for receipt in self.raw_receipts:
                if (receipt["ingest_run_id"] != attempt["ingest_run_id"]
                        or receipt["attempt_id"] != attempt["attempt_id"]
                        or receipt["cycle_id"] != attempt["cycle_id"]
                        or any(receipt[field] != attempt[field] for field in (
                            "route_id", "scope_hash", "manifest_version", "mode", "status", "row_count",
                            "row_set_hash",
                        ))
                        or receipt["output_start_utc"] != attempt["bucket_start_utc"]
                        or receipt["output_end_utc"] != attempt["bucket_end_utc"]
                        or receipt["source_start_utc"] != attempt["source_start_utc"]
                        or receipt["source_end_utc"] != attempt["source_end_utc"]):
                    continue
                run = next((row for row in self.runs if row["run_id"] == attempt["ingest_run_id"]), None)
                if (run is None or run["status"] != "success" or run["ended_at"] is None
                        or any(run[field] != expected for field, expected in (
                            ("route_id", attempt["route_id"]), ("scope_hash", attempt["scope_hash"]),
                            ("manifest_version", attempt["manifest_version"]),
                            ("request_window_start", attempt["source_start_utc"]),
                            ("request_window_end", attempt["source_end_utc"]),
                        ))):
                    continue
                proof = tuple(attempt[field] for field in (
                    "status", "row_count", "row_set_hash", "bucket_end_utc", "source_start_utc", "source_end_utc",
                ))
                grouped.setdefault(proof, set()).add(attempt["ingest_run_id"])
        return [
            {"status": proof[0], "row_count": proof[1], "row_set_hash": proof[2], "bucket_end_utc": proof[3],
             "source_start_utc": proof[4], "source_end_utc": proof[5], "linked_row_count": len(run_ids),
             "linked_run_count": len(run_ids)}
            for proof, run_ids in list(grouped.items())[:2]
        ]

    def _find_attempt(self, params):
        target_id = params.get("reused_attempt_id", params.get("attempt_id"))
        for row in self.attempts:
            if not self._identity_matches(row, params) or row["attempt_id"] != target_id:
                continue
            if "reused_attempt_id" in params or row["cycle_id"] == params.get("cycle_id"):
                return row
        return None


IDENTITY_COLUMNS_FOR_TEST = ("route_id", "scope_hash", "manifest_version", "mode")


def verify_receipt(work, receipt):
    if receipt != RECEIPT:
        raise ValueError("persisted evidence mismatch")


def store(sql, *, verify=verify_receipt, reuse=lambda work: None):
    return SnowflakeProgressStore(sql, scheduler_owner="scheduler", verify_receipt=verify, find_reusable=reuse)


def test_claim_parameterizes_identity_and_checks_context_before_writes():
    sql = ScriptedSql([[CONTEXT], [PROGRESS], [PROGRESS], [{**PROGRESS, "ACTIVE_CYCLE_ID": "cycle"}],
                       [{**PROGRESS, "ACTIVE_CYCLE_ID": "cycle"}], []])
    assert store(sql).claim(IDENTITY, BASE, "cycle") == BASE
    assert sql.calls[0][0] == "read"
    assert any("route_id" in params and params["route_id"] == IDENTITY.route_id for _, _, params in sql.calls)
    assert all(IDENTITY.route_id not in text for _, text, _ in sql.calls)
    assert sql.calls[-1][1] == "COMMIT"


def test_wrong_database_fails_before_any_transaction_or_write():
    sql = ScriptedSql([[{**CONTEXT, "DATABASE": "PROD"}]])
    with pytest.raises(ValueError):
        store(sql).claim(IDENTITY, BASE, "cycle")
    assert all(kind == "read" for kind, _, _ in sql.calls)


@pytest.mark.parametrize("rows", [
    [PROGRESS, PROGRESS], [{**PROGRESS, "ACTIVE_CYCLE_ID": "other"}],
    [{**PROGRESS, "SCHEDULER_OWNER": "other"}],
    [{**PROGRESS, "BOOTSTRAP_START_UTC": BASE - timedelta(minutes=5)}],
])
def test_duplicate_rows_overlap_owner_change_and_bootstrap_change_fail_closed(rows):
    sql = ScriptedSql([[CONTEXT], rows])
    with pytest.raises(ProgressConflict):
        store(sql).claim(IDENTITY, BASE, "cycle")
    assert sql.calls[-1][1] == "ROLLBACK"


def test_racing_claim_loses_conditional_update():
    sql = ScriptedSql([[CONTEXT], [PROGRESS], [PROGRESS]], counts=[0])
    with pytest.raises(ProgressConflict):
        store(sql).claim(IDENTITY, BASE, "cycle")
    assert sql.calls[-1][1] == "ROLLBACK"


def test_bootstrap_initialization_is_explicit_and_duplicate_checked():
    sql = ScriptedSql([[CONTEXT], [], [PROGRESS], [PROGRESS],
                       [{**PROGRESS, "ACTIVE_CYCLE_ID": "cycle"}],
                       [{**PROGRESS, "ACTIVE_CYCLE_ID": "cycle"}], []])
    assert store(sql).claim(IDENTITY, BASE, "cycle") == BASE
    inserts = [params for _, text, params in sql.calls if text.startswith("INSERT")]
    assert inserts[0]["bootstrap_start"] == BASE


def test_complete_verifies_receipt_before_short_atomic_publication():
    sql = WindowLedgerSql()
    verified = []

    def verify(work, receipt):
        assert not any(statement in {"BEGIN", "BEGIN TRANSACTION"} for _, statement, _ in sql.calls)
        verified.append((work, receipt))

    progress = store(sql, verify=verify)
    progress.claim(IDENTITY, BASE, WORK.cycle_id)
    assert progress.start_attempt(WORK) == "claimed"
    sql.calls.clear()
    assert progress.complete(WORK, RECEIPT) == BASE + timedelta(minutes=5)
    assert verified == [(WORK, RECEIPT)]
    assert sql.calls[-1][1] == "COMMIT"
    assert any(params.get("frontier_before") == BASE for _, _, params in sql.calls)


@pytest.mark.parametrize("changes", [
    {"ingest_run_id": "different"}, {"row_set_hash": "c" * 64}, {"row_count": 2},
])
def test_bad_completed_receipt_never_publishes(changes):
    sql = WindowLedgerSql()
    progress = store(sql)
    progress.claim(IDENTITY, BASE, WORK.cycle_id)
    assert progress.start_attempt(WORK) == "claimed"
    sql.calls.clear()
    with pytest.raises(ValueError, match="persisted evidence"):
        progress.complete(WORK, replace(RECEIPT, **changes))
    assert not any(statement in {"BEGIN", "BEGIN TRANSACTION"} for _, statement, _ in sql.calls)
    assert sql.attempts[0]["status"] == "started"


@pytest.mark.parametrize("changes", [
    {"row_count": 0}, {"status": "empty_complete"}, {"row_set_hash": "bad"},
    {"status": "partial"}, {"ingest_run_id": None},
])
def test_invalid_receipt_is_rejected_before_authoritative_verifier(changes):
    sql = WindowLedgerSql()
    calls = []
    progress = store(sql, verify=lambda *args: calls.append(args))
    with pytest.raises(ValueError):
        progress.complete(WORK, replace(RECEIPT, **changes))
    assert not calls
    assert not sql.calls


def test_frontier_compare_and_swap_failure_rolls_back_completion():
    sql = WindowLedgerSql()
    progress = store(sql)
    progress.claim(IDENTITY, BASE, WORK.cycle_id)
    assert progress.start_attempt(WORK) == "claimed"
    sql.frontier_cas_fail = True
    with pytest.raises(ProgressConflict):
        progress.complete(WORK, RECEIPT)
    assert sql.calls[-1][1] == "ROLLBACK"
    assert progress.frontier(IDENTITY) == BASE


def test_repair_completion_does_not_update_frontier():
    sql = WindowLedgerSql()
    progress = store(sql)
    work = replace(WORK, kind="repair")
    progress.claim(IDENTITY, BASE, work.cycle_id)
    assert progress.start_attempt(work) == "claimed"
    sql.calls.clear()
    progress.complete(work, RECEIPT)
    assert not any("set frontier_utc =" in statement.lower() for _, statement, _ in sql.calls)


def test_completed_immutable_attempt_is_recovered_and_still_verified_at_publication():
    sql = WindowLedgerSql()
    verified = []
    progress = store(sql, verify=lambda *args: verified.append(args), reuse=lambda work: RECEIPT)
    progress.claim(IDENTITY, BASE, WORK.cycle_id)
    assert progress.start_attempt(WORK) == "claimed"
    recovered = progress.reusable(WORK)
    assert recovered == RECEIPT
    progress.complete_reused(WORK, recovered)
    assert verified == [(WORK, RECEIPT)]
    assert sql.attempts[0]["status"] == "complete"
    assert store(sql).reusable(WORK) is None


def test_release_and_explicit_recovery_are_conditional_not_lease_steals():
    sql = WindowLedgerSql()
    progress = store(sql)
    sql.progress["active_cycle_id"] = "cycle"
    progress.release(IDENTITY, "cycle")
    abandoned = replace(WORK, cycle_id="abandoned", attempt_id="abandoned-attempt")
    assert progress.start_attempt(abandoned) == "claimed"
    progress.recover_cycle(IDENTITY, "abandoned")
    updates = [params for _, statement, params in sql.calls if statement.startswith("UPDATE")]
    assert updates[0]["cycle_id"] == "cycle"
    assert updates[-1]["cycle_id"] == "abandoned"
    assert sql.attempts[0]["status"] == "failed"


def test_attempt_start_and_failure_are_guarded_by_a_short_identity_lock():
    sql = WindowLedgerSql()
    progress = store(sql)
    progress.claim(IDENTITY, BASE, WORK.cycle_id)
    assert progress.start_attempt(WORK) == "claimed"
    progress.fail(WORK, "cap")
    assert sql.attempts[0]["status"] == "cap"
    assert sql.progress["active_cycle_id"] is None
    assert all(params["cycle_id"] == "cycle" for _, _, params in sql.calls if "cycle_id" in params)


def test_state_conflict_on_failure_is_not_swallowed():
    sql = WindowLedgerSql()
    progress = store(sql)
    progress.claim(IDENTITY, BASE, WORK.cycle_id)
    assert progress.start_attempt(WORK) == "claimed"
    sql.fail_attempt_updates = True
    with pytest.raises(ProgressConflict):
        progress.fail(WORK, "failed")
    assert sql.calls[-1][1] == "ROLLBACK"


def test_receipt_verification_is_required_not_an_optional_status_check():
    with pytest.raises(TypeError):
        SnowflakeProgressStore(ScriptedSql(), scheduler_owner="scheduler")


@pytest.mark.parametrize("result", [False, True])
def test_verifier_rejects_stale_boolean_contract(result):
    sql = WindowLedgerSql()
    with pytest.raises(ValueError, match="verification"):
        store(sql, verify=lambda work, receipt: result).complete(WORK, RECEIPT)
    assert not sql.calls


def ledger_store(sql):
    return SnowflakeProgressStore(
        sql, scheduler_owner="scheduler", verify_receipt=lambda work, receipt: None,
        find_reusable=lambda work: None,
    )


def priority_work(start, cycle_id, attempt_id):
    return BucketWork(
        IDENTITY, cycle_id, attempt_id, Window(start, start + timedelta(minutes=5)),
        Window(start, start + timedelta(minutes=5)), "priority",
    )


def test_per_window_claim_blocks_duplicates_but_allows_a_different_window():
    sql = WindowLedgerSql()
    progress = ledger_store(sql)
    progress.claim(IDENTITY, BASE, "claim-cycle")
    first = priority_work(BASE, "cycle-one", "attempt-one")
    assert progress.start_attempt(first) == "claimed"
    assert sql.progress["active_cycle_id"] is None
    assert progress.start_attempt(replace(first, cycle_id="cycle-two", attempt_id="attempt-two")) == "in_progress"
    next_window = priority_work(BASE + timedelta(minutes=5), "cycle-three", "attempt-three")
    assert progress.start_attempt(next_window) == "claimed"
    assert len(sql.attempts) == 2
    assert {row["route_id"] for row in sql.attempts} == {IDENTITY.route_id}


def test_priority_receipt_completes_out_of_order_without_frontier_skip():
    sql = WindowLedgerSql()
    progress = ledger_store(sql)
    progress.claim(IDENTITY, BASE, "claim-cycle")
    work = priority_work(BASE + timedelta(minutes=5), "cycle-one", "attempt-one")
    assert progress.start_attempt(work) == "claimed"
    result = progress.complete(work, MaterializationReceipt("complete", work.attempt_id, 2, "a" * 64))
    assert result == BASE
    assert progress.frontier(IDENTITY) == BASE
    assert sql.attempts[0]["status"] == "complete"
    assert sql.attempts[0]["row_count"] == 2
    assert sql.attempts[0]["row_set_hash"] == "a" * 64


def test_contiguous_forward_completion_advances_across_complete_priority_receipts():
    sql = WindowLedgerSql()
    progress = ledger_store(sql)
    progress.claim(IDENTITY, BASE, "claim-cycle")
    for index in (1, 2):
        work = priority_work(BASE + timedelta(minutes=index * 5), f"priority-{index}", f"attempt-{index}")
        assert progress.start_attempt(work) == "claimed"
        assert progress.complete(work, MaterializationReceipt("complete", work.attempt_id, 1, str(index) * 64)) == BASE
    forward = BucketWork(
        IDENTITY, "forward-cycle", "forward-attempt", Window(BASE, BASE + timedelta(minutes=5)),
        Window(BASE, BASE + timedelta(minutes=5)), "forward",
    )
    assert progress.start_attempt(forward) == "claimed"
    frontier = progress.complete(forward, MaterializationReceipt("complete", forward.attempt_id, 1, "f" * 64))
    assert frontier == BASE + timedelta(minutes=15)
    assert progress.frontier(IDENTITY) == BASE + timedelta(minutes=15)


def test_frontier_advance_is_bounded_and_resumes_on_the_next_claim():
    sql = WindowLedgerSql()
    progress = ledger_store(sql)
    progress.claim(IDENTITY, BASE, "seed-cycle")
    for index in range(1, 8):
        work = priority_work(BASE + timedelta(minutes=index * 5), f"priority-{index}", f"attempt-{index}")
        assert progress.start_attempt(work) == "claimed"
        progress.complete(work, MaterializationReceipt("complete", work.attempt_id, 1, str(index) * 64))
    first = BucketWork(
        IDENTITY, "gap-cycle", "gap-attempt", Window(BASE, BASE + timedelta(minutes=5)),
        Window(BASE, BASE + timedelta(minutes=5)), "forward",
    )
    assert progress.start_attempt(first) == "claimed"
    assert progress.complete(first, MaterializationReceipt("complete", first.attempt_id, 1, "f" * 64)) == (
        BASE + timedelta(minutes=25)
    )
    assert progress.claim(IDENTITY, BASE, "advance-cycle") == BASE + timedelta(minutes=40)


def test_frontier_does_not_advance_from_an_attempt_without_exact_raw_source_window_link():
    sql = WindowLedgerSql()
    progress = ledger_store(sql)
    progress.claim(IDENTITY, BASE, "claim-cycle")
    sql.source_end_offset = timedelta(seconds=1)
    work = BucketWork(
        IDENTITY, "cycle", "attempt", Window(BASE, BASE + timedelta(minutes=5)),
        Window(BASE, BASE + timedelta(minutes=5)), "forward",
    )
    assert progress.start_attempt(work) == "claimed"
    assert progress.complete(work, MaterializationReceipt("complete", work.attempt_id, 1, "a" * 64)) == BASE
    sql_text = next(statement for _, statement, _ in sql.calls
                    if "JOIN " + RAW_RECEIPT_TABLE in statement and "JOIN " + RUN_TABLE in statement)
    assert "R.source_start_utc = A.source_start_utc" in sql_text
    assert "R.source_end_utc = A.source_end_utc" in sql_text
    assert "I.request_window_start = A.source_start_utc" in sql_text
    assert "A.ingest_run_id IS NOT NULL" in sql_text


def test_recovered_complete_receipt_is_adopted_before_source_replay():
    sql = WindowLedgerSql()
    progress = ledger_store(sql)
    progress.claim(IDENTITY, BASE, "claim-cycle")
    original = priority_work(BASE + timedelta(minutes=5), "prior-cycle", "prior-attempt")
    assert progress.start_attempt(original) == "claimed"
    receipt = MaterializationReceipt("complete", original.attempt_id, 1, "c" * 64)
    forward = BucketWork(
        IDENTITY, "forward-cycle", "unused-attempt", original.output_window, original.source_window, "forward",
    )
    assert progress.complete_reused(forward, receipt) == BASE
    assert len(sql.attempts) == 1
    assert sql.attempts[0]["status"] == "complete"
    assert sql.attempts[0]["attempt_id"] == "prior-attempt"




def test_two_store_completion_race_is_idempotent_for_the_same_verified_receipt():
    sql = WindowLedgerSql()
    progress_a = ledger_store(sql)
    progress_b = ledger_store(sql)
    progress_a.claim(IDENTITY, BASE, "cycle-a")
    original = priority_work(BASE + timedelta(minutes=5), "cycle-a", "attempt-a")
    assert progress_a.start_attempt(original) == "claimed"
    receipt = MaterializationReceipt("complete", original.attempt_id, 2, "a" * 64)
    reused_work = replace(original, cycle_id="cycle-b", attempt_id="attempt-b", kind="forward")
    assert progress_b.complete_reused(reused_work, receipt) == BASE
    assert progress_a.complete(original, receipt) == BASE
    assert len(sql.attempts) == 1
    assert sql.attempts[0]["status"] == "complete"
    with pytest.raises(ProgressConflict, match="conflicts"):
        progress_a.complete(original, replace(receipt, row_set_hash="b" * 64))


def test_first_actual_request_time_is_persisted_only_after_window_claim():
    sql = WindowLedgerSql()
    progress = ledger_store(sql)
    progress.claim(IDENTITY, BASE, "claim-cycle")
    work = priority_work(BASE, "source-cycle", "source-attempt")
    started_at = datetime(2026, 11, 24, 21, 0, tzinfo=timezone.utc)
    with pytest.raises(ProgressConflict):
        progress.source_request_started(work, started_at)
    sql.calls.clear()
    assert progress.start_attempt(work) == "claimed"
    progress.source_request_started(work, started_at)
    row = sql.attempts[0]
    assert row["source_request_started_at_utc"] == started_at
    insert_index = next(
        i for i, (_, statement, _) in enumerate(sql.calls)
        if statement.startswith("INSERT INTO " + ATTEMPT_TABLE)
    )
    source_index = next(i for i, (_, statement, _) in enumerate(sql.calls)
                        if "source_request_started_at_utc =" in statement)
    assert insert_index < source_index


def test_priority_limit_records_a_capacity_miss_without_a_source_start():
    sql = WindowLedgerSql()
    progress = ledger_store(sql)
    progress.claim(IDENTITY, BASE, "claim-cycle")
    for index in range(5):
        work = priority_work(BASE + timedelta(minutes=index * 5), f"cycle-{index}", f"attempt-{index}")
        assert progress.start_attempt(work) == "claimed"
    missed = priority_work(BASE + timedelta(minutes=25), "missed-cycle", "missed-attempt")
    assert progress.start_attempt(missed) == "capacity"
    capacity = sql.attempts[-1]
    assert capacity["kind"] == "capacity"
    assert capacity["status"] == "failed"
    assert capacity["source_request_started_at_utc"] is None


def test_explicit_abandoned_cycle_recovery_releases_only_its_started_window():
    sql = WindowLedgerSql()
    progress = ledger_store(sql)
    progress.claim(IDENTITY, BASE, "claim-cycle")
    work = priority_work(BASE, "abandoned-cycle", "abandoned-attempt")
    assert progress.start_attempt(work) == "claimed"
    progress.recover_cycle(IDENTITY, "abandoned-cycle")
    assert sql.attempts[0]["status"] == "failed"
    assert progress.frontier(IDENTITY) == BASE


def test_source_request_start_column_is_added_idempotently():
    migration = (Path(__file__).parents[2] / "db" / "migrations"
                 / "V1.6.3__qoe_live_source_request_start.sql").read_text()
    assert migration == (
        "ALTER TABLE HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_ATTEMPT\n"
        "ADD COLUMN IF NOT EXISTS SOURCE_REQUEST_STARTED_AT_UTC TIMESTAMP_NTZ;\n"
    )
