"""Contracts for scripts/qoe_v2_real_run/real_replay.py (decisions 137/138)."""

import json
from datetime import datetime
from decimal import Decimal

import pytest

from scripts.qoe_live_run import _valid_qoe_v2_real_run
from scripts.qoe_v2_real_run import real_replay as rr

RUN_KEY = "a" * 64


class FakeCursor:
    """Answers the replay check, CALL QOE_V2_REPLAY and summary queries; records every statement."""

    description = [("name",), ("arguments",)]

    def __init__(self, replay_results, lease_ages=(), procedures=rr.PROCEDURES, readable=rr.REPLAY_READ_TABLES,
                 validated=1):
        self.replay_results, self.lease_ages, self.procedures = list(replay_results), lease_ages, procedures
        self.readable, self.validated, self.sql = readable, validated, []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.sql.append(" ".join(sql.split()))

    def fetchall(self):
        s = self.sql[-1]
        if s.startswith("SHOW PROCEDURES"):
            return [(p, f"{p}(VARCHAR) RETURN VARIANT") for p in self.procedures]
        if s.startswith("DESCRIBE PROCEDURE"):
            return [("execute as", "OWNER")]
        if "INFORMATION_SCHEMA.TABLE_PRIVILEGES" in s:
            return [(t, "SELECT") for t in self.readable]
        if "GET_DDL" in s:
            return [("UUID_STRING() QOE_V2_REPLAY_LEASE QOE_V2_BUILD_COVERAGE QOE_V2_BUILD_SITE_QOE "
                     "INSERT INTO QOE_V2_PATH_DIM",)]
        if "FROM QOE_V2_RUN WHERE INCIDENT_ID" in s:
            return [(RUN_KEY,)] if self.validated else []
        if s.startswith("SELECT MAX(INPUT_CONTEXT_HASH)"):
            return [("c" * 64,)]
        if "FROM QOE_V2_RUN_FEATURE_SOURCE" in s:
            return [("QOE_FEAT_SDWAN_PATH_5M", 1)]
        if "FROM QOE_V2_INPUT_BINDING" in s:
            return [(6,)]
        if "FROM QOE_V2_REPLAY_LEASE" in s:
            live_only = "ACQUIRED_AT_UTC >= DATEADD('minute', -60" in s
            return [(sum(1 for age in self.lease_ages if not live_only or age < 60),)]
        if s.startswith("CALL QOE_V2_REPLAY"):
            return [(json.dumps(self.replay_results.pop(0)),)]
        return [(3, 1)]


def _progress(done, total=84):
    return {"status": "COMPLETE" if done == total else "IN_PROGRESS", "tick_count": total, "ticks_done": done,
            "ticks_pending": total - done, "ticks_processed": 12, "ticks_skipped": 0}


def test_run_calls_replay_until_complete_then_summarizes(tmp_path):
    cur = FakeCursor([_progress(12 * n) for n in range(1, 8)])
    out = tmp_path / "out.json"
    assert rr.main(["run", "--execute", "--output", str(out)], connect=lambda: _Conn(cur)) == 0
    result = json.loads(out.read_text())["result"]
    assert [c["ticks_done"] for c in result["calls"]] == [12, 24, 36, 48, 60, 72, 84]
    assert set(result["summary"]) == set(rr.SUMMARY_QUERIES)
    assert sum(s.startswith("CALL QOE_V2_REPLAY") for s in cur.sql) == 7


def test_run_stops_on_failed_call_and_drops_free_text(tmp_path):
    failed = {"status": "FAILED", "reason": "SQL compilation error: invalid identifier 'X'", "stage": "COVERAGE",
              "sqlstate": "42000", "ticks_processed": 0}
    cur = FakeCursor([_progress(12), failed])
    out = tmp_path / "out.json"
    assert rr.main(["run", "--execute", "--output", str(out)], connect=lambda: _Conn(cur)) == 1
    last = json.loads(out.read_text())["result"]["calls"][-1]
    assert (last["status"], last["reason"], last["stage"], last["sqlstate"]) == ("FAILED", None, "COVERAGE", "42000")


def test_check_blocks_run_while_a_lease_is_live(tmp_path):
    cur = FakeCursor([], lease_ages=(5,))
    out = tmp_path / "out.json"
    assert rr.main(["run", "--execute", "--output", str(out)], connect=lambda: _Conn(cur)) == 1
    assert not any(s.startswith("CALL") for s in cur.sql)


def test_an_abandoned_lease_does_not_block_the_run(tmp_path):
    # QOE_V2_REPLAY deletes leases older than 60 minutes itself, so the preflight must not count them.
    cur = FakeCursor([_progress(12 * n) for n in range(1, 8)], lease_ages=(90,))
    out = tmp_path / "out.json"
    assert rr.main(["run", "--execute", "--output", str(out)], connect=lambda: _Conn(cur)) == 0


def test_summary_of_a_run_that_does_not_exist_fails(tmp_path):
    cur = FakeCursor([], validated=0)
    out = tmp_path / "out.json"
    assert rr.main(["summary", "--inc-run-key", "b" * 64, "--output", str(out)], connect=lambda: _Conn(cur)) == 1
    assert "summary" not in json.loads(out.read_text())["result"]
    assert not any(s.startswith("SELECT PHASE") for s in cur.sql)


def test_summary_refuses_a_validated_run_outside_the_incident_context(tmp_path):
    # e.g. a BAU-day run key from model-run: VALIDATED, but not a primary run of the INC0010001 context
    cur = FakeCursor([])
    out = tmp_path / "out.json"
    assert rr.main(["summary", "--inc-run-key", "b" * 64, "--output", str(out)], connect=lambda: _Conn(cur)) == 1
    assert json.loads(out.read_text())["result"]["check"]["run"]["run_validated"] is False
    assert not any(s.startswith("SELECT PHASE") for s in cur.sql)


def test_check_reports_missing_ci_privileges_before_anything_else(tmp_path):
    cur = FakeCursor([], readable=())
    out = tmp_path / "out.json"
    assert rr.main(["check", "--output", str(out)], connect=lambda: _Conn(cur)) == 1
    result = json.loads(out.read_text())["result"]["check"]
    assert result["reason"] == "CI_ROLE_PRIVILEGES_MISSING"
    assert "SELECT:QOE_V2_REPLAY_TICK" in result["privileges"]["missing"]
    assert not any("QOE_V2_RUN WHERE" in s for s in cur.sql)


def test_run_output_passes_the_real_run_redaction_gate(tmp_path):
    tick, phase = datetime(2026, 9, 15, 21, 20), "IMPACT"
    rows_by_query = {
        "tick_status_by_phase": (phase, "RESOLVED", "OK", 12),
        "ticks_and_sources": (84, tick, tick, 1000, 0, tick),
        "stage_status_counts": ("COVERAGE", "OK", 84, 924, Decimal("1.5"), Decimal("3.2")),
        "failed_sqlstates": ("COVERAGE", None, 1),
        "per_tick_stage_statuses": (tick, "COVERAGE", "OK"),
        "availability_site_state_by_phase": (phase, "SDWAN_EDGE", "MEASURED", 12, 11),
        "component_state_by_phase": (phase, "NETWORK", "HEALTHY", 12, Decimal("0.875")),
        "coverage_status_by_phase": (phase, "NETWORK", "MEASURED", "OK", 12),
        "site_qoe_state_by_phase": (phase, "MEASURED", "FAIR", "PROVISIONAL", 12, 11),
        "site_qoe_score_by_phase": (phase, 12, 11, Decimal("0.1"), Decimal("0.5"), Decimal("0.5"), Decimal("0.9"),
                                    None),
        "snapshots_by_grain": ("SITE_QOE", 84, 84, 924, 84, 0),
    }
    by_sql = {" ".join(rr.SUMMARY_QUERIES[name].split()): [row] for name, row in rows_by_query.items()}

    class RealisticCursor(FakeCursor):
        def fetchall(self):
            return by_sql.get(self.sql[-1]) or super().fetchall()

    cur = RealisticCursor([_progress(12 * n) for n in range(1, 8)])
    out = tmp_path / "out.json"
    assert rr.main(["run", "--execute", "--output", str(out)], connect=lambda: _Conn(cur)) == 0
    output = json.loads(out.read_text())
    assert _valid_qoe_v2_real_run(output)
    output["result"]["summary"]["tick_status_by_phase"].append(["EDGE_SYNTHETIC_01", "LINK_SYNTHETIC_01", "12.5"])
    assert not _valid_qoe_v2_real_run(output)


def test_summary_queries_are_aggregate_only():
    for sql in rr.SUMMARY_QUERIES.values():
        selected = sql.split(" FROM ")[0]
        for identifier in ("SITE_CODE", "EDGE_ID", "LINK_ID", "PATH_ID", "REASON"):
            assert identifier not in selected.replace("COUNT(DISTINCT X.SITE_CODE)", "")


@pytest.mark.parametrize("argv", [
    ["run", "--output", "x"],
    ["check", "--max-ticks", "0", "--output", "x"],
    ["summary", "--inc-run-key", "not-a-key", "--output", "x"],
])
def test_invalid_arguments_fail_before_connecting(argv):
    with pytest.raises(ValueError):
        rr.main(argv, connect=lambda: pytest.fail("connected"))


class _Conn:
    def __init__(self, cur):
        self.cur = cur

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def cursor(self):
        return self.cur
