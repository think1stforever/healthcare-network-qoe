import json
from datetime import datetime, timedelta, timezone

import pytest

from observe_ingest.live_notebook import LiveBatchResult, RouteCycleSummary
from observe_ingest.live_runtime import BucketOutcome, BucketWork, CycleResult, ProgressIdentity
from observe_ingest.types import Window
from tests.unit.test_live_notebook import ContextSession, load_notebook, params, route_config


def _batch(status, extraction_success, caught_up, work_count, route_status, error_class=None):
    start = datetime(2026, 11, 24, 0, 0, tzinfo=timezone.utc)
    end = start + timedelta(minutes=5)
    if route_status == "no_work":
        cycle = CycleResult("cycle", end, end, end, ())
    elif route_status == "failure":
        cycle = None
    else:
        identity = ProgressIdentity("41000001", "scope-hash", "qoe-live-raw-v1")
        window = Window(start, end)
        work = BucketWork(identity, "cycle", "attempt", window, window, "forward")
        outcome = BucketOutcome(work, "complete", False)
        frontier = end if caught_up else start
        eligible_end = end if caught_up else end + timedelta(minutes=5)
        cycle = CycleResult("cycle", start, frontier, eligible_end, (outcome,))
    route = RouteCycleSummary("41000001", route_status, cycle, error_class)
    return LiveBatchResult((route,), status, True, caught_up, work_count, extraction_success)


@pytest.mark.parametrize(("batch", "expected_code", "status_marker"), [
    (_batch("backlog", True, False, 1, "backlog"), 0, "live_batch_status=backlog"),
    (
        _batch("all_eligible_complete", True, True, 1, "all_eligible_complete"),
        0,
        "live_batch_status=all_eligible_complete",
    ),
    (_batch("no_work", True, True, 0, "no_work"), 0, "live_batch_status=no_work"),
    (_batch("failure", False, False, 0, "failure", "ValueError"), 1, "live_batch_status=failure"),
])
def test_live_batch_entrypoint_exit_separates_extraction_from_backlog(
    monkeypatch, capsys, batch, expected_code, status_marker
):
    notebook = load_notebook()
    session = ContextSession()
    config = {"routes": [route_config("41000001")], "required_route_ids": ["41000001"]}
    parameters = params()
    parameters["LIVE_CONFIG"] = json.dumps(config)
    monkeypatch.setattr(notebook, "_get_params", lambda: {"session": session, "params": parameters})
    monkeypatch.setattr(notebook, "read_cred", lambda *_: ("local-test-token", None))
    monkeypatch.setattr(notebook, "_SnowparkSqlExecutor", lambda _: object())
    monkeypatch.setattr(notebook, "run_live_routes", lambda **_: batch)
    assert notebook.main() == expected_code
    assert status_marker in capsys.readouterr().out
