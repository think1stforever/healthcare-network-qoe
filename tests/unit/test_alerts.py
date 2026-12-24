import hashlib
from datetime import datetime, timedelta, timezone

import pytest

from observe_ingest.alerts import build_slow_run_select, check_slow_runs

NOW = datetime(2026, 10, 7, tzinfo=timezone.utc)
SINCE = NOW - timedelta(days=1)


class FakeExecutor:
    def __init__(self, runs=(), fail=False):
        self.runs = runs
        self.fail = fail
        self.alerts = {}
        self.calls = []

    def execute(self, sql, params):
        self.calls.append((sql, params))
        if self.fail:
            raise RuntimeError("private-token private-telemetry")
        assert sql.startswith("MERGE INTO TELEMETRY_STG.OBSERVE_INGEST_ALERT")
        assert "WHEN MATCHED" not in sql
        assert "SHA2(run_id || alert_type, 256)" in sql
        assert "DATEDIFF('nanosecond'" in sql
        assert "duration_s > %(threshold_s)s" in sql
        inserted = 0
        for run_id, status, age, duration in self.runs:
            if NOW.replace(tzinfo=None) - timedelta(seconds=age) < params["since_utc"]:
                continue
            ended = None if duration is None else NOW - timedelta(seconds=age - duration)
            if ended is not None:
                seconds, kind = duration, "slow_run"
            elif status == "running":
                seconds, kind = age, "stuck_running"
            else:
                continue
            if seconds <= params["threshold_s"]:
                continue
            key = hashlib.sha256((run_id + kind).encode()).hexdigest()
            if key not in self.alerts:
                self.alerts[key] = (run_id, kind, seconds, params["detected_by_run_id"])
                inserted += 1
        return inserted


@pytest.mark.parametrize(("status", "duration", "kind"), [
    ("success", 226, "slow_run"), ("failure", 225.001, "slow_run"),
    ("running", None, "stuck_running"),
])
def test_slow_and_stuck(status, duration, kind):
    executor = FakeExecutor([("r1", status, 300, duration)])
    assert check_slow_runs(executor, NOW, detected_by_run_id="checker", since_utc=SINCE) == 1
    assert list(executor.alerts.values())[0] == ("r1", kind, duration or 300, "checker")


@pytest.mark.parametrize(("status", "age", "duration"), [
    ("success", 300, 225), ("success", 300, 20), ("running", 225, None), ("failure", 300, None),
])
def test_fast_or_incomplete_nonrunning_does_not_alert(status, age, duration):
    assert check_slow_runs(FakeExecutor([("r", status, age, duration)]), NOW, since_utc=SINCE) == 0


def test_rerun_deduplicates():
    executor = FakeExecutor([("r", "success", 400, 300), ("s", "running", 400, None)])
    assert check_slow_runs(executor, NOW, since_utc=SINCE) == 2
    assert check_slow_runs(executor, NOW + timedelta(seconds=1), since_utc=SINCE) == 0
    assert len(executor.alerts) == 2


def test_configured_threshold():
    executor = FakeExecutor([("r", "success", 400, 300)])
    assert check_slow_runs(executor, NOW, threshold_s=350, since_utc=SINCE) == 0


def test_errors_are_safe_and_do_not_escape(caplog):
    assert check_slow_runs(FakeExecutor(fail=True), NOW, since_utc=SINCE) == 0
    assert "ingest_alert_check_failed" in caplog.text
    assert "private" not in caplog.text


@pytest.mark.parametrize("table", ["bad;DROP TABLE X", "db.schema.table.extra", ""])
def test_unsafe_table_does_not_execute(table):
    executor = FakeExecutor()
    assert check_slow_runs(executor, NOW, alert_table=table, since_utc=SINCE) == 0
    assert not executor.calls


@pytest.mark.parametrize("threshold", [0, -1, float("nan"), True, "private"])
def test_invalid_threshold_is_tolerated(threshold):
    executor = FakeExecutor()
    assert check_slow_runs(executor, NOW, threshold_s=threshold, since_utc=SINCE) == 0
    assert not executor.calls


def test_preview_is_read_only_and_only_two_alert_types():
    sql = build_slow_run_select()
    assert sql.startswith("SELECT")
    assert "'slow_run'" in sql and "'stuck_running'" in sql
    assert "ended_at IS NOT NULL" in sql
    assert "status = 'running' AND ended_at IS NULL" in sql
    assert "QUALIFY ROW_NUMBER() OVER (PARTITION BY alert_key" in sql
    assert "SYSTEM$SEND_EMAIL" not in sql



def test_pre_cutoff_runs_never_alert():
    executor = FakeExecutor([("old", "running", 1000, None), ("old-end", "success", 1000, 300),
                             ("boundary", "success", 300, 226)])
    assert check_slow_runs(executor, NOW, since_utc=NOW - timedelta(seconds=300)) == 1
    assert list(executor.alerts.values())[0][0] == "boundary"
    assert "started_at >= %(since_utc)s::TIMESTAMP_NTZ" in executor.calls[0][0]


def test_missing_cutoff_does_not_write_history():
    executor = FakeExecutor([("old", "running", 1000, None)])
    assert check_slow_runs(executor, NOW) == 0
    assert executor.calls == []
