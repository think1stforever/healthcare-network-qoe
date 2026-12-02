"""Real-data QoE v2 model run: M1, HMM and BOCPD trained on the seven BAU days and
applied to the INC0010001 slice. DEV only; output is aggregate-only (counts, rates, thresholds, tick times; no site,
edge, link or path IDs, no free-text reasons). The v2 replay of the slice is scripts/qoe_v2_real_run/real_replay.py.

Modes:
    check                     read-only preflight (procedures, completed materializations, model-version markers)
    run --execute             VALIDATE_CONTEXT x8, train (M1, HMM, BOCPD per day x chunk, calibrate), apply on the
                              incident run, then the summary
    summary --inc-run-key K   aggregate summary of an earlier run

Called by .github/workflows/qoe_v2_real_run.yml; main() takes another connection factory for a local run.
"""
import argparse
import json
import re
import time
from datetime import datetime, timedelta
from pathlib import Path

from scripts.qoe_v2_real_run.common import code, connect_from_environment, privileges, rows, run_safely, write_output
from scripts.qoe_v2_real_run.real_replay import inc_run_keys
from scripts.qoe_v2_sql_check import SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA

INCIDENT_ID = "INC0010001"
BAU_START = datetime(2026, 9, 8, 21, 10)
INC_WINDOW = (datetime(2026, 9, 15, 21, 15), datetime(2026, 9, 16, 4, 15))
INC_MODE = "as_of_event"
DEFINITION_VERSION = "qoe-v2-model-v1"
PARAMETER_VERSION = "qoe-v2-provisional-v1"
BINDING_SET = "prod"
DEFAULT_MODEL_VERSION = "qoe-v2-models-v1"
EDGE_QUALITY = "QOE_FEAT_SDWAN_EDGE_QUALITY_5M"
BAU_TABLES = ("QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M", "QOE_FEAT_SDWAN_LINK_5M", "QOE_FEAT_WIRELESS_SITE_5M",
              "QOE_FEAT_COLLECTOR_GUARD_5M", EDGE_QUALITY)
INC_TABLES = BAU_TABLES + ("QOE_FEAT_SDWAN_PATH_5M",)
MODEL_READ_TABLES = ("QOE_FEAT_MATERIALIZATION", "QOE_V2_RUN", "QOE_V2_MODEL_TRAINING", "QOE_V2_MODEL_PARAM",
                     "QOE_V2_MODEL_TRAINING_RUN", "QOE_V2_MODEL_SERIES", "QOE_V2_MODEL_CHANGE",
                     "QOE_V2_MODEL_HMM_STATE", "QOE_V2_MODEL_BOCPD_STATE")
MODEL_WRITE_TABLES = ("QOE_V2_RUN", "QOE_V2_RUN_SOURCE", "QOE_V2_RUN_FEATURE_SOURCE", "QOE_V2_MODEL_PARAM",
                      "QOE_V2_MODEL_TRAINING", "QOE_V2_MODEL_TRAINING_RUN", "QOE_V2_MODEL_TRAINING_SAMPLE",
                      "QOE_V2_MODEL_SERIES", "QOE_V2_MODEL_CHANGE", "QOE_V2_MODEL_HMM_STATE", "QOE_V2_MODEL_HMM_WORK",
                      "QOE_V2_MODEL_HMM_EVIDENCE", "QOE_V2_MODEL_HMM_PATH", "QOE_V2_MODEL_BOCPD_OBS",
                      "QOE_V2_MODEL_BOCPD_WORK", "QOE_V2_MODEL_BOCPD_STATE", "QOE_V2_MODEL_BOCPD_PROGRESS")
PROCEDURES = ("QOE_V2_VALIDATE_CONTEXT", "QOE_V2_TRAIN_MODELS(ARRAY, VARCHAR)", "QOE_V2_TRAIN_HMM(ARRAY, VARCHAR)",
              "QOE_V2_TRAIN_BOCPD_DAY(VARCHAR, VARCHAR, NUMBER, NUMBER)", "QOE_V2_CALIBRATE_BOCPD(ARRAY, VARCHAR)",
              "QOE_V2_CALIBRATE_M1(ARRAY, VARCHAR)", "QOE_V2_RUN_MODELS(VARCHAR, VARCHAR)",
              "QOE_V2_RUN_HMM(VARCHAR, VARCHAR)",
              "QOE_V2_RUN_BOCPD(VARCHAR, VARCHAR)")
VERSION = re.compile(r"[a-z0-9][a-z0-9.-]{0,63}")


def bau_days():
    return [(d, BAU_START + timedelta(days=d - 1), BAU_START + timedelta(days=d)) for d in range(1, 8)]


def completed_materializations(cur, start, end, tables):
    """COMPLETED as_of_event materializations covering [start, end) per feature table: the same covering predicate as
    QOE_V2_VALIDATE_CONTEXT (WINDOW_START_UTC <= start AND WINDOW_END_UTC >= end)."""
    found = dict(rows(cur, f"""
        SELECT FEATURE_TABLE, COUNT(*) FROM QOE_FEAT_MATERIALIZATION
        WHERE STATUS='COMPLETED' AND REPLAY_MODE='as_of_event' AND WINDOW_END_UTC>=%s AND WINDOW_START_UTC<=%s
          AND FEATURE_TABLE IN ({",".join(["%s"] * len(tables))})
        GROUP BY FEATURE_TABLE""", (end, start, *tables)))
    return {table: found.get(table, 0) for table in tables}


def check(cur, model_version):
    # The CI identity (SNOWFLAKE_DDL_*) must be able to run every procedure and read/write the DEV model tables.
    grants = privileges(cur, [p.split("(")[0] for p in PROCEDURES], MODEL_READ_TABLES, MODEL_WRITE_TABLES)
    if not grants["ok"]:
        return {"ok": False, "reason": "CI_ROLE_PRIVILEGES_MISSING", "privileges": grants}
    shown = rows(cur, f"SHOW PROCEDURES LIKE 'QOE_V2_%' IN SCHEMA {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}")
    arguments = [c[0].lower() for c in cur.description].index("arguments")
    signatures = {r[arguments].split(" RETURN")[0] for r in shown}
    procedures = {p: any(s.startswith(p) for s in signatures) for p in PROCEDURES}
    days = {d: completed_materializations(cur, s, e, BAU_TABLES) for d, s, e in bau_days()}
    inc = completed_materializations(cur, *INC_WINDOW, INC_TABLES)
    markers = rows(cur, "SELECT MODEL, STATUS, COUNT(*) FROM QOE_V2_MODEL_TRAINING WHERE MODEL_PARAMETER_VERSION=%s "
                   "GROUP BY 1,2", (model_version,))
    materialized, edge_quality_pinned = materializations_ok(days, inc)
    return {"ok": all(procedures.values()) and materialized and markers_ok(markers), "privileges": grants,
            "procedures": procedures, "bau_day_materializations": days, "inc_materializations": inc,
            "model_version_markers": [list(m) for m in markers], "edge_quality_pinned": edge_quality_pinned}


def materializations_ok(days, inc):
    """Decision 140: every required table needs a covering materialization; edge quality is optional, but the BAU-day
    training pins it on all seven days or on none. Returns (ok, edge quality pinned on every day and the incident)."""
    contexts = [*days.values(), inc]
    required = all(n >= 1 for counts in contexts for table, n in counts.items() if table != EDGE_QUALITY)
    bau_edge_quality = [counts[EDGE_QUALITY] >= 1 for counts in days.values()]
    consistent = all(bau_edge_quality) or not any(bau_edge_quality)
    return required and consistent, all(bau_edge_quality) and inc[EDGE_QUALITY] >= 1


def markers_ok(markers):
    """A version may be fresh, complete, or have a BOCPD training in progress (its day calls are resumable)."""
    return all(status == "COMPLETE" or (model == "BOCPD" and status == "RUNNING") for model, status, _ in markers)


def call(cur, sql, params):
    started = time.monotonic()
    result = json.loads(rows(cur, sql, params)[0][0])
    out = {"status": code(result.get("status")), "run_key": result.get("run_key"),
           "reason": code(result.get("reason")), "stage": code(result.get("stage")),
           "sqlstate": code(result.get("sqlstate")), "diagnostic_code": code(result.get("diagnostic_code")),
           "rows_written": result.get("rows_written")}
    out["seconds"] = round(time.monotonic() - started, 1)
    return out


def validate(cur, start, end, mode):
    return call(cur, "CALL QOE_V2_VALIDATE_CONTEXT(%s,%s::TIMESTAMP_NTZ,%s::TIMESTAMP_NTZ,%s,%s,%s,%s)",
                (INCIDENT_ID, start, end, mode, DEFINITION_VERSION, PARAMETER_VERSION, BINDING_SET))


def run(cur, model_version, bocpd_chunks):
    steps = {"bau_days": {}}
    for d, s, e in bau_days():
        steps["bau_days"][d] = validate(cur, s, e, "as_of_event")
        if steps["bau_days"][d]["status"] != "OK":
            return steps
    steps["inc"] = validate(cur, *INC_WINDOW, INC_MODE)
    if steps["inc"]["status"] != "OK":
        return steps
    keys = [steps["bau_days"][d]["run_key"] for d in range(1, 8)]
    inc = steps["inc"]["run_key"]
    array = "ARRAY_CONSTRUCT(" + ",".join(["%s"] * 7) + ")"
    # BOCPD trains in bounded calls: one per BAU day and series chunk, then one calibration over the seven days. A
    # calibrated (COMPLETE) version refuses day calls, so they are skipped; calibration then returns ALREADY_TRAINED.
    bocpd_complete = rows(cur, "SELECT COUNT(*) FROM QOE_V2_MODEL_TRAINING WHERE MODEL_PARAMETER_VERSION=%s "
                          "AND MODEL='BOCPD' AND STATUS='COMPLETE'", (model_version,))[0][0] > 0
    bocpd_days = [] if bocpd_complete else [
        (f"train_bocpd_day{d}_chunk{c}", "CALL QOE_V2_TRAIN_BOCPD_DAY(%s,%s,%s,%s)",
         (keys[d - 1], model_version, c, bocpd_chunks)) for d in range(1, 8) for c in range(bocpd_chunks)]
    for name, sql, params in (
            ("train_m1", f"CALL QOE_V2_TRAIN_MODELS({array},%s)", (*keys, model_version)),
            ("train_hmm", f"CALL QOE_V2_TRAIN_HMM({array},%s)", (*keys, model_version)),
            *bocpd_days,
            ("calibrate_bocpd", f"CALL QOE_V2_CALIBRATE_BOCPD({array},%s)", (*keys, model_version)),
            ("calibrate_m1", f"CALL QOE_V2_CALIBRATE_M1({array},%s)", (*keys, model_version)),
            ("apply_m1", "CALL QOE_V2_RUN_MODELS(%s,%s)", (inc, model_version)),
            ("apply_hmm", "CALL QOE_V2_RUN_HMM(%s,%s)", (inc, model_version)),
            ("apply_bocpd", "CALL QOE_V2_RUN_BOCPD(%s,%s)", (inc, model_version))):
        steps[name] = call(cur, sql, params)
        if steps[name]["status"] != "OK":
            return steps
    steps["summary"] = summary(cur, model_version, inc)
    return steps


RUN_FILTER = "RUN_KEY=%s AND MODEL_PARAMETER_VERSION=%s"
BOCPD_FAMILY = "DECODE(ENTITY_ID,'LATENCY','LATENCY','JITTER','JITTER','WIRELESS_AP_DROP','WIRELESS_AP_DROP','*','ALL')"
# (name, SQL, parameters: "version" -> (version,), "run" -> (incident run, version))
SUMMARY_QUERIES = (
    ("params_by_model", "version", """SELECT MODEL, COUNT(*), COUNT(DISTINCT ENTITY_ID) FROM QOE_V2_MODEL_PARAM
        WHERE MODEL_PARAMETER_VERSION=%s GROUP BY 1 ORDER BY 1"""),
    ("training_runs", "version", """SELECT MODEL, COUNT(DISTINCT BAU_DAY) FROM QOE_V2_MODEL_TRAINING_RUN
        WHERE MODEL_PARAMETER_VERSION=%s GROUP BY 1 ORDER BY 1"""),
    ("series_by_metric_status", "run", f"""SELECT METRIC, OBS_STATUS, REFERENCE_KIND, COUNT(*) FROM QOE_V2_MODEL_SERIES
        WHERE {RUN_FILTER} GROUP BY 1,2,3 ORDER BY 1,2,3"""),
    ("alarms_by_metric_detector", "run", f"""SELECT METRIC, DETECTOR, PRESET, COUNT_IF(ALARM),
        COUNT(DISTINCT IFF(ALARM,ENTITY_ID,NULL)), MIN(IFF(ALARM,TICK_END_UTC,NULL)) FROM QOE_V2_MODEL_CHANGE
        WHERE {RUN_FILTER} GROUP BY 1,2,3 ORDER BY 1,2,3"""),
    ("bocpd_thresholds", "version", f"""SELECT ENTITY_GRAIN, {BOCPD_FAMILY}, PARAMETER_NAME, PARAMETER_VALUE
        FROM QOE_V2_MODEL_PARAM WHERE MODEL_PARAMETER_VERSION=%s AND MODEL='BOCPD' AND METRIC='ALARM'
        ORDER BY 1,2,3"""),
    ("m1_thresholds", "version", """SELECT ENTITY_GRAIN, METRIC, PARAMETER_NAME, PARAMETER_VALUE FROM QOE_V2_MODEL_PARAM
        WHERE MODEL_PARAMETER_VERSION=%s AND MODEL='M1_CALIBRATION' ORDER BY 1,2,3"""),
    ("bocpd_state_by_metric", "run", f"""SELECT METRIC, COUNT(*), MAX(CP_PROB), COUNT(DISTINCT ENTITY_ID)
        FROM QOE_V2_MODEL_BOCPD_STATE WHERE {RUN_FILTER} GROUP BY 1 ORDER BY 1"""),
    ("hmm_states", "run", f"""SELECT FILTERED_STATE, VITERBI_STATE, GUARDED, COUNT(*) FROM QOE_V2_MODEL_HMM_STATE
        WHERE {RUN_FILTER} GROUP BY 1,2,3 ORDER BY 1,2,3"""),
    ("hmm_first_flag_ticks", "run", f"""SELECT FIRST_TICK, COUNT(*) FROM (
        SELECT ENTITY_ID, MIN(TICK_END_UTC) AS FIRST_TICK FROM QOE_V2_MODEL_HMM_STATE
        WHERE {RUN_FILTER} AND FILTERED_STATE<>'HEALTHY' GROUP BY 1) GROUP BY 1 ORDER BY 1"""),
    ("hmm_states_by_tick", "run", f"""SELECT TICK_END_UTC, FILTERED_STATE, COUNT(*) FROM QOE_V2_MODEL_HMM_STATE
        WHERE {RUN_FILTER} GROUP BY 1,2 ORDER BY 1,2"""),
    # A distribution only (sites per flagged-edge count): no SITE_CODE values leave Snowflake (decisions 38, 139).
    ("hmm_sites_by_flagged_edges", "run", f"""SELECT FLAGGED_EDGES, COUNT(*) FROM (
        SELECT SITE_CODE, COUNT(DISTINCT ENTITY_ID) AS FLAGGED_EDGES FROM QOE_V2_MODEL_HMM_STATE
        WHERE {RUN_FILTER} AND FILTERED_STATE<>'HEALTHY' GROUP BY 1) GROUP BY 1 ORDER BY 1"""),
)


def summary(cur, model_version, inc_run_key):
    params = {"version": (model_version,), "run": (inc_run_key, model_version)}
    return {name: [[None if c is None else str(c) for c in r] for r in rows(cur, sql, params[kind])]
            for name, kind, sql in SUMMARY_QUERIES}


def execute(cur, mode, model_version, bocpd_chunks, inc_run_key=None):
    if mode == "check":
        return check(cur, model_version)
    if mode == "summary":
        if inc_run_key not in inc_run_keys(cur):
            return {"ok": False, "reason": "INC_RUN_NOT_VALIDATED", "run_key": inc_run_key}
        return summary(cur, model_version, inc_run_key)
    result = {"check": check(cur, model_version)}
    if result["check"]["ok"]:
        result["run"] = run(cur, model_version, bocpd_chunks)
    return result


def _parser():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("check", "run", "summary"))
    parser.add_argument("--execute", action="store_true", help="required for 'run' (writes DEV QOE_V2 tables)")
    parser.add_argument("--model-version", default=DEFAULT_MODEL_VERSION)
    parser.add_argument("--bocpd-chunks", type=int, default=1)
    parser.add_argument("--inc-run-key")
    parser.add_argument("--output", type=Path, required=True)
    return parser


def validate_args(args):
    if not VERSION.fullmatch(args.model_version):
        raise ValueError("model version must be lower-case letters, digits, '.' or '-'")
    if not 1 <= args.bocpd_chunks <= 64:
        raise ValueError("bocpd chunks must be between 1 and 64")
    if args.mode == "run" and not args.execute:
        raise ValueError("run needs --execute")
    if args.mode == "summary" and not (args.inc_run_key and re.fullmatch(r"[0-9a-f]{64}", args.inc_run_key)):
        raise ValueError("summary needs --inc-run-key (64 hex characters)")


def main(argv=None, connect=None):
    args = _parser().parse_args(argv)
    validate_args(args)
    connect = connect or (lambda: connect_from_environment("qoe_v2_real_run_model"))

    def work():
        with connect() as conn, conn.cursor() as cur:
            return execute(cur, args.mode, args.model_version, args.bocpd_chunks, args.inc_run_key)

    result = run_safely(work)
    write_output(args.output, result)
    if result.get("reason") == "EXCEPTION":
        ok = False
    elif args.mode == "check":
        ok = result["ok"]
    elif args.mode == "run":
        ok = result["check"]["ok"] and "summary" in result.get("run", {})
    else:
        ok = "reason" not in result
    check_result = result.get("check", result)
    warning = " (WARNING edge_quality_pinned=false)" if check_result.get("edge_quality_pinned") is False else ""
    print(f"QoE v2 model {args.mode}: {'OK' if ok else 'NOT OK'}{warning}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
