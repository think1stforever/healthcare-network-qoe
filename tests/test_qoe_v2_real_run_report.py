"""Contracts for scripts/qoe_v2_real_run/report.py (decision 139)."""

import json
import re

import pytest

pytest.importorskip("plotly")  # the qoe-replay extra

from scripts.qoe_v2_real_run import report  # noqa: E402

TICK = "2026-09-15 21:20:00"
MODEL_SUMMARY = {
    "params_by_model": [["BOCPD", "40", "11"]], "training_runs": [["HMM", "7"]],
    "series_by_metric_status": [["LATENCY", "OBSERVED", None, "924"]],
    "alarms_by_metric_detector": [["LATENCY", "BOCPD", "DEFAULT", "3", "2", TICK]],
    "bocpd_thresholds": [["EDGE", "LATENCY", "BAU_ALARM_RATE", "0.004"], ["EDGE", "LATENCY", "THRESHOLD", "0.64"]],
    "m1_thresholds": [["LATENCY", "CUSUM", "THRESHOLD", "5.324"]],
    "bocpd_state_by_metric": [["LOSS", "84", "1e-05", "11"]],
    "hmm_states": [["HEALTHY", "DEGRADED", "False", "12"]], "hmm_first_flag_ticks": [[TICK, "2"]],
    "hmm_states_by_tick": [[TICK, "HEALTHY", "9"], [TICK, "DOWN", "2"]], "hmm_sites_by_flagged_edges": [["1", "2"]],
}
REPLAY_SUMMARY = {
    "tick_status_by_phase": [["IMPACT", "RESOLVED", "OK", "12"]],
    "ticks_and_sources": [["84", TICK, "2026-09-16 04:15:00", "1000", "0", TICK]],
    "stage_status_counts": [["COVERAGE", "OK", "84", "924", "1.5", "3.2"]],
    "failed_sqlstates": [],
    "per_tick_stage_statuses": [[TICK, "COVERAGE", "OK"], [TICK, "SITE_QOE", "FAILED"]],
    "availability_site_state_by_phase": [["IMPACT", "SDWAN_EDGE", "MEASURED", "12", "11"]],
    "component_state_by_phase": [["IMPACT", "NETWORK", "HEALTHY", "12", "0.875"]],
    "coverage_status_by_phase": [["IMPACT", "NETWORK", "MEASURED", "OK", "12"]],
    "site_qoe_state_by_phase": [["IMPACT", "MEASURED", "FAIR", "PROVISIONAL", "12", "11"]],
    "site_qoe_score_by_phase": [["IMPACT", "12", "11", "0.1", "0.5", "0.5", "0.9", None]],
    "snapshots_by_grain": [["SITE_QOE", "84", "84", "924", "84", "0"]],
}


def _output(result):
    return {"workflow": "qoe_v2_real_run", "result": result}


@pytest.mark.parametrize("result, heading", [
    (MODEL_SUMMARY, "Models (M1, HMM, BOCPD)"),
    ({"run": {"bau_days": {}, "summary": MODEL_SUMMARY}}, "Models (M1, HMM, BOCPD)"),
    ({"summary": REPLAY_SUMMARY}, "v2 replay"),
])
def test_report_renders_the_summaries_offline_without_ids(tmp_path, result, heading):
    result = {"check": _replay_check(), **result} if "summary" in result else result
    if "run" in result:
        result["check"] = {"ok": False, "reason": "CI_ROLE_PRIVILEGES_MISSING",
                           "privileges": {"ok": False, "missing": [], "execute_as": {}}}
    source, out = tmp_path / "in.json", tmp_path / "report" / "qoe-v2-real-run-report.html"
    source.write_text(json.dumps(_output(result)))
    assert report.main(["--input", str(source), "--output", str(out)]) == 0
    page = out.read_text()
    assert heading in page and page.count("Plotly.newPlot") >= 3
    assert not re.search(r"<script[^>]+src=", page)  # plotly.js is inline: the file opens offline
    assert not re.search(r"EDGE_|LINK_|PATH_|SITE_CODE|MHCH", page.split("<style>")[1].split("<script")[0])


def test_report_refuses_output_that_fails_the_redaction_gate():
    leaky = dict(MODEL_SUMMARY, edge_id="EDGE_SYNTHETIC_01")
    with pytest.raises(ValueError):
        report.render(_output(leaky), "x")


def test_report_writes_nothing_without_a_summary(tmp_path):
    source, out = tmp_path / "in.json", tmp_path / "report.html"
    source.write_text(json.dumps(_output({"check": _replay_check()})))
    assert report.main(["--input", str(source), "--output", str(out)]) == 0
    assert not out.exists()


def _replay_check():
    return {"ok": True, "privileges": {"ok": True, "missing": [], "execute_as": {}}, "procedures": {}, "deployed": {},
            "run": {"validated_primary_runs": 1, "run_key": "a" * 64}}
