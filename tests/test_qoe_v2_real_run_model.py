"""Contracts for scripts/qoe_v2_real_run/model_real_run.py and the real-run workflow (decisions 137/138)."""

import json
import os
import re
import subprocess
import textwrap
from pathlib import Path

import pytest

from scripts import qoe_live_run
from scripts.qoe_v2_real_run import common
from scripts.qoe_v2_real_run import model_real_run as mr

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github/workflows/qoe_v2_real_run.yml"


class FakeCursor:
    """Answers every CALL with a canned result and the BOCPD-complete query with `bocpd_complete`; records calls."""

    def __init__(self, results, bocpd_complete=0):
        self.results, self.calls, self.description = results, [], [("name",), ("arguments",)]
        self.bocpd_complete = bocpd_complete

    def execute(self, sql, params=None):
        self.calls.append((sql.split("(")[0].replace("CALL ", "").strip(), params))
        self._last = sql

    def fetchall(self):
        name = self.calls[-1][0]
        if "MODEL='BOCPD' AND STATUS='COMPLETE'" in self._last:
            return [(self.bocpd_complete,)]
        if not name.startswith("QOE_V2"):
            return []
        return [(json.dumps(self.results(name, self.calls)),)]


def _ok(name, calls):
    if name == "QOE_V2_VALIDATE_CONTEXT":
        return {"status": "OK", "run_key": f"{len(calls):064x}"}
    return {"status": "OK", "rows_written": 1}


def test_run_sequence_trains_per_bau_day_and_chunk_then_applies():
    cur = FakeCursor(_ok)
    steps = mr.run(cur, "qoe-v2-models-v1", 2)
    names = [c[0] for c in cur.calls if c[0].startswith("QOE_V2")]
    assert names[:8] == ["QOE_V2_VALIDATE_CONTEXT"] * 8
    assert names[8:10] == ["QOE_V2_TRAIN_MODELS", "QOE_V2_TRAIN_HMM"]
    assert names[10:24] == ["QOE_V2_TRAIN_BOCPD_DAY"] * 14
    assert names[24:] == ["QOE_V2_CALIBRATE_BOCPD", "QOE_V2_CALIBRATE_M1", "QOE_V2_RUN_MODELS", "QOE_V2_RUN_HMM",
                          "QOE_V2_RUN_BOCPD"]
    assert "summary" in steps
    day_calls = [c[1] for c in cur.calls if c[0] == "QOE_V2_TRAIN_BOCPD_DAY"]
    assert [(p[2], p[3]) for p in day_calls[:2]] == [(0, 2), (1, 2)]


def test_run_stops_at_the_first_non_ok_call_and_drops_free_text_reasons():
    def failing(name, calls):
        if name == "QOE_V2_TRAIN_HMM":
            return {"status": "FAILED", "reason": "SQL compilation error: something at line 3", "sqlstate": "42601"}
        return _ok(name, calls)
    cur = FakeCursor(failing)
    steps = mr.run(cur, "qoe-v2-models-v1", 1)
    assert steps["train_hmm"]["status"] == "FAILED" and steps["train_hmm"]["reason"] is None
    assert steps["train_hmm"]["sqlstate"] == "42601"
    assert not any(c[0] == "QOE_V2_TRAIN_BOCPD_DAY" for c in cur.calls)


@pytest.mark.parametrize("argv", [
    ["run", "--output", "x"], ["check", "--model-version", "Bad Version", "--output", "x"],
    ["check", "--bocpd-chunks", "0", "--output", "x"], ["summary", "--output", "x"]])
def test_arguments_are_validated_before_connecting(argv):
    with pytest.raises(ValueError):
        mr.validate_args(mr._parser().parse_args(argv))




def _step(tmp_path, name, **inputs):
    """Run one workflow step's bash script with uv stubbed out (it prints its arguments)."""
    step = WORKFLOW.read_text().split(f"- name: {name}\n", 1)[1].split("\n\n", 1)[0]
    script = textwrap.dedent(step.split("run: |\n", 1)[1])
    (tmp_path / "uv").write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
    (tmp_path / "uv").chmod(0o755)
    env = {"PATH": f"{tmp_path}:{os.environ['PATH']}", "QOE_V2_JOB": "model-check",
           "QOE_V2_MODEL_VERSION": "qoe-v2-models-v1", "QOE_V2_BOCPD_CHUNKS": "1", "QOE_V2_MAX_TICKS": "12",
           "QOE_V2_INC_RUN_KEY": "", "QOE_V2_OUTPUT_PATH": "out.json", **inputs}
    return subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True)


def _dispatch(tmp_path, job, run_key=""):
    """Arguments the workflow's 'Run selected job' step passes to python -m."""
    lines = _step(tmp_path, "Run selected job", QOE_V2_JOB=job, QOE_V2_INC_RUN_KEY=run_key).stdout.split()
    return lines[lines.index("-m") + 1:]






def test_model_summary_refuses_a_run_outside_the_incident_context(tmp_path):
    cur = FakeCursor(_ok)  # the incident-context query finds no validated primary run
    out = tmp_path / "out.json"
    assert mr.main(["summary", "--inc-run-key", "b" * 64, "--output", str(out)], connect=lambda: _Conn(cur)) == 1
    output = json.loads(out.read_text())
    assert output["result"]["reason"] == "INC_RUN_NOT_VALIDATED"
    assert not any("QOE_V2_MODEL_PARAM" in c[0] for c in cur.calls)
    assert qoe_live_run._valid_qoe_v2_real_run(output)


class _Conn:
    def __init__(self, cur):
        self.cur = cur

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def cursor(self):
        return _Cursor(self.cur)


class _Cursor:
    def __init__(self, cur):
        self.cur = cur

    def __enter__(self):
        return self.cur

    def __exit__(self, *exc):
        return False


class _DbError(Exception):
    sqlstate, errno = "42S02", 2003


LEAK = "Object 'EDGE_SYNTHETIC_01' does not exist or not authorized"


class _FailingCursor(FakeCursor):
    def execute(self, sql, params=None):
        raise _DbError(LEAK)


def _raise():
    raise _DbError(LEAK)


@pytest.mark.parametrize("connect", [_raise, lambda: _Conn(_FailingCursor(_ok))])
@pytest.mark.parametrize("module, argv", [
    (mr, ["run", "--execute"]), (mr, ["summary", "--inc-run-key", "a" * 64]), ("replay", ["run", "--execute"])])
def test_database_errors_leave_only_sanitized_metadata(tmp_path, capsys, connect, module, argv):
    from scripts.qoe_v2_real_run import real_replay as rr
    module = rr if module == "replay" else module
    out = tmp_path / "out.json"
    assert module.main([*argv, "--output", str(out)], connect=connect) == 1
    output = json.loads(out.read_text())
    assert output["result"] == {"ok": False, "reason": "EXCEPTION", "error_type": "_DbError", "sqlstate": "42S02",
                                "errno": 2003}
    assert qoe_live_run._valid_qoe_v2_real_run(output)
    printed = capsys.readouterr()
    assert "EDGE_SYNTHETIC" not in printed.out + printed.err + out.read_text()


def test_privileges_need_owner_rights_procedures_or_insert_and_delete_on_write_tables():
    procs, reads, writes = ["QOE_V2_A", "QOE_V2_B"], ["T_READ"], ["T_WRITE"]
    owner = {"QOE_V2_A": "OWNER", "QOE_V2_B": "OWNER"}
    assert common.evaluate_privileges(procs, owner, {"T_READ": {"SELECT"}}, reads, writes)["ok"]
    caller = {"QOE_V2_A": "OWNER", "QOE_V2_B": "CALLER"}
    result = common.evaluate_privileges(procs, caller, {"T_READ": {"SELECT"}, "T_WRITE": {"INSERT"}}, reads, writes)
    assert result["missing"] == ["DELETE:T_WRITE"]
    owned = {"T_READ": {"OWNERSHIP"}, "T_WRITE": {"OWNERSHIP"}}
    assert common.evaluate_privileges(procs, caller, owned, reads, writes)["ok"]
    result = common.evaluate_privileges(procs, {"QOE_V2_A": "OWNER"}, {}, reads, writes)
    assert result["missing"][:2] == ["USAGE:QOE_V2_B", "SELECT:T_READ"]


def test_validation_stops_at_the_first_failed_context():
    def first_fails(name, calls):
        return {"status": "BLOCKED", "reason": "MISSING_OR_AMBIGUOUS_FEATURE_MATERIALIZATION"} if len(calls) == 1 \
            else _ok(name, calls)
    cur = FakeCursor(first_fails)
    steps = mr.run(cur, "qoe-v2-models-v1", 1)
    assert [c[0] for c in cur.calls] == ["QOE_V2_VALIDATE_CONTEXT"] and "inc" not in steps
    assert steps["bau_days"][1]["reason"] == "MISSING_OR_AMBIGUOUS_FEATURE_MATERIALIZATION"


def test_completed_bocpd_version_skips_day_training_but_keeps_calibration():
    cur = FakeCursor(_ok, bocpd_complete=1)
    mr.run(cur, "qoe-v2-models-v1", 2)
    names = [c[0] for c in cur.calls if c[0].startswith("QOE_V2")]
    assert "QOE_V2_TRAIN_BOCPD_DAY" not in names
    assert names[-5:] == ["QOE_V2_CALIBRATE_BOCPD", "QOE_V2_CALIBRATE_M1", "QOE_V2_RUN_MODELS", "QOE_V2_RUN_HMM",
                          "QOE_V2_RUN_BOCPD"]


def test_interrupted_bocpd_training_does_not_block_a_retry():
    assert mr.markers_ok([("M1", "COMPLETE", 1), ("HMM", "COMPLETE", 1), ("BOCPD", "RUNNING", 1)])
    assert not mr.markers_ok([("M1", "RUNNING", 1)])


def test_materialization_preflight_uses_the_validator_covering_predicate():
    cur = FakeCursor(_ok)
    mr.completed_materializations(cur, "2026-09-08 21:10:00", "2026-09-09 21:10:00", ("QOE_FEAT_X",))
    sql = " ".join(cur._last.split())
    assert "WINDOW_END_UTC>=%s AND WINDOW_START_UTC<=%s" in sql  # a materialization may end after the BAU day
    assert cur.calls[-1][1][:2] == ("2026-09-09 21:10:00", "2026-09-08 21:10:00")


def _model_check():
    return {"ok": True, "privileges": {"ok": True, "missing": [], "execute_as": {"QOE_V2_RUN_MODELS": "OWNER"}},
            "procedures": {"QOE_V2_VALIDATE_CONTEXT": True, "QOE_V2_TRAIN_MODELS(ARRAY, VARCHAR)": True},
            "bau_day_materializations": {1: {"QOE_FEAT_SDWAN_LINK_5M": 1}},
            "inc_materializations": {"QOE_FEAT_SDWAN_PATH_5M": 1}, "model_version_markers": [["BOCPD", "RUNNING", 1]],
            "edge_quality_pinned": False}


EDGE_QUALITY = "QOE_FEAT_SDWAN_EDGE_QUALITY_5M"


def _materializations(edge_quality_days, edge_quality_inc):
    days = {d: {t: int(d in edge_quality_days) if t == EDGE_QUALITY else 2 for t in mr.BAU_TABLES} for d in range(1, 8)}
    return days, {t: edge_quality_inc if t == EDGE_QUALITY else 1 for t in mr.INC_TABLES}


@pytest.mark.parametrize("edge_quality_days, edge_quality_inc, ok, pinned", [
    (range(1, 8), 1, True, True), ((), 0, True, False), ((), 1, True, False), (range(1, 8), 0, True, False),
    ((1, 2), 0, False, False)])
def test_edge_quality_is_optional_but_all_or_none_across_bau_days(edge_quality_days, edge_quality_inc, ok, pinned):
    assert mr.materializations_ok(*_materializations(edge_quality_days, edge_quality_inc)) == (ok, pinned)


def test_a_missing_required_materialization_is_not_ok():
    days, inc = _materializations((), 0)
    days[3]["QOE_FEAT_SDWAN_LINK_5M"] = 0
    assert mr.materializations_ok(days, inc) == (False, False)
    days, inc = _materializations((), 0)
    inc["QOE_FEAT_SDWAN_PATH_5M"] = 0
    assert mr.materializations_ok(days, inc) == (False, False)


@pytest.mark.parametrize("pinned, line", [
    (False, "QoE v2 model check: OK (WARNING edge_quality_pinned=false)"), (True, "QoE v2 model check: OK")])
def test_check_without_edge_quality_warns_instead_of_failing(tmp_path, capsys, monkeypatch, pinned, line):
    monkeypatch.setattr(mr, "check", lambda cur, version: {**_model_check(), "edge_quality_pinned": pinned})
    out = tmp_path / "out.json"
    assert mr.main(["check", "--output", str(out)], connect=lambda: _Conn(FakeCursor(_ok))) == 0
    assert capsys.readouterr().out.strip() == line
    assert qoe_live_run._valid_qoe_v2_real_run(json.loads(out.read_text()))


def test_calls_keep_the_edge_quality_diagnostic_code(tmp_path):
    def without_edge_quality(name, calls):
        return {**_ok(name, calls), "diagnostic_code": "EDGE_QUALITY_NOT_PINNED"}
    steps = mr.run(FakeCursor(without_edge_quality), "qoe-v2-models-v1", 1)
    assert {steps[s]["diagnostic_code"] for s in ("inc", "train_m1", "apply_m1", "apply_hmm", "apply_bocpd")} == {
        "EDGE_QUALITY_NOT_PINNED"}
    steps["summary"] = _model_summary()
    assert _gate(tmp_path, {"check": _model_check(), "run": steps})


def _model_summary():
    return {"params_by_model": [["BOCPD", "40", "11"]], "training_runs": [["HMM", "7"]],
            "series_by_metric_status": [["LATENCY", "OBSERVED", None, "924"]],
            "alarms_by_metric_detector": [["LATENCY", "BOCPD", "DEFAULT", "3", "2", "2026-09-15 23:20:00"]],
            "bocpd_thresholds": [["EDGE", "LATENCY", "THRESHOLD", "0.875"]],
            "m1_thresholds": [["LATENCY", "CUSUM", "THRESHOLD", "5.324"]],
            "bocpd_state_by_metric": [["LOSS", "84", "1e-05", "11"]],
            "hmm_states": [["HEALTHY", "DEGRADED", "False", "12"]],
            "hmm_first_flag_ticks": [["2026-09-15 21:20:00", "2"]],
            "hmm_states_by_tick": [["2026-09-15 21:20:00", "HEALTHY", "10"]],
            "hmm_sites_by_flagged_edges": [["1", "2"]]}


def _gate(tmp_path, result):
    common.write_output(tmp_path / "qoe-v2-real-run.json", result)
    return qoe_live_run.artifact_schema_findings(tmp_path) == []


def test_redaction_gate_accepts_the_model_outputs(tmp_path):
    steps = mr.run(FakeCursor(_ok), "qoe-v2-models-v1", 2)
    steps["summary"] = _model_summary()
    assert _gate(tmp_path, {"check": _model_check(), "run": steps})
    assert _gate(tmp_path, _model_check())
    assert _gate(tmp_path, _model_summary())
    assert _gate(tmp_path, {"ok": False, "reason": "CI_ROLE_PRIVILEGES_MISSING",
                            "privileges": {"ok": False, "missing": ["INSERT:QOE_V2_RUN"], "execute_as": {}}})


@pytest.mark.parametrize("change", [
    lambda r: r["run"]["bau_days"]["1"].update(reason="SQL compilation error: invalid identifier 'X'"),
    lambda r: r["run"]["bau_days"]["1"].update(edge_id="EDGE_SYNTHETIC_01"),
    lambda r: r["run"].update(edges={"edge_id": "EDGE_SYNTHETIC_01", "link_id": "LINK_SYNTHETIC_01", "raw_value": 1.5}),
    lambda r: r["run"]["summary"].update(edge_id="EDGE_SYNTHETIC_01", link_id="LINK_SYNTHETIC_01", raw_value=12.5),
    lambda r: r["run"]["summary"]["training_runs"].append(["EDGE_SYNTHETIC_01", "LINK_SYNTHETIC_01", "12.5"]),
    lambda r: r["run"]["summary"]["hmm_first_flag_ticks"].append(["EDGE_SYNTHETIC_01", "2"]),
    lambda r: r["run"]["summary"]["training_runs"].append({"edge_id": "EDGE_SYNTHETIC_01", "raw_value": 12.5}),
    lambda r: r["check"].update(edges=["EDGE_SYNTHETIC_01"]),
])
def test_redaction_gate_rejects_free_text_unexpected_fields_and_identifier_rows(tmp_path, change):
    result = {"check": _model_check(), "run": {"bau_days": {"1": {
        "status": "OK", "run_key": "a" * 64, "reason": None, "stage": None, "sqlstate": None, "rows_written": 1,
        "seconds": 1.5}}, "summary": _model_summary()}}
    assert _gate(tmp_path, result)
    change(result)
    assert not _gate(tmp_path, result)


def _select_columns(sql):
    selected, depth, count = " ".join(sql.split()).split("SELECT ", 1)[1].split(" FROM ")[0], 0, 1
    for char in selected:
        depth += {"(": 1, ")": -1}.get(char, 0)
        count += char == "," and depth == 0
    return count


def test_redaction_gate_summary_shapes_match_the_runner_queries():
    from scripts.qoe_v2_real_run import real_replay as rr
    model = {name: sql for name, _, sql in mr.SUMMARY_QUERIES}
    for queries, columns in ((model, qoe_live_run.QOE_V2_REAL_RUN_MODEL_SUMMARY_COLUMNS),
                             (rr.SUMMARY_QUERIES, qoe_live_run.QOE_V2_REAL_RUN_REPLAY_SUMMARY_COLUMNS)):
        assert set(queries) == set(columns)
        for name, sql in queries.items():
            assert _select_columns(sql) == len(columns[name]), name


def test_grain_wide_bocpd_calibration_passes_the_gate(tmp_path):
    # Versions calibrated before decision 150 store ENTITY_ID='*'; the summary reports them as family ALL.
    assert mr.BOCPD_FAMILY.endswith("'*','ALL')")
    steps = mr.run(FakeCursor(_ok), "qoe-v2-models-v1", 1)
    steps["summary"] = {**_model_summary(), "bocpd_thresholds": [["EDGE", "ALL", "THRESHOLD", "0.64"]]}
    assert _gate(tmp_path, {"check": _model_check(), "run": steps})


def test_model_summary_selects_no_identifiers():
    for name, _, sql in mr.SUMMARY_QUERIES:
        selected = " ".join(sql.split()).split("SELECT ", 1)[1].split(" FROM ")[0]
        for identifier in ("SITE_CODE", "ENTITY_ID", "EDGE_ID", "LINK_ID", "PATH_ID", "REASON"):
            # The BOCPD family maps ENTITY_ID through fixed codes only (anything else becomes NULL).
            allowed = selected.replace(mr.BOCPD_FAMILY, "")
            assert identifier not in re.sub(r"COUNT\(DISTINCT (?:IFF\([^)]*\)|[A-Z_.]+)\)", "", allowed), name
