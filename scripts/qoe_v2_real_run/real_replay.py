"""Real-data v2 replay of the INC0010001 slice.

Run by .github/workflows/qoe_v2_real_run.yml (jobs replay-check, replay-run, replay-summary):
    python -m scripts.qoe_v2_real_run.real_replay check   --output PATH [--inc-run-key K]
    python -m scripts.qoe_v2_real_run.real_replay run     --execute --max-ticks 12 --output PATH [--inc-run-key K]
    python -m scripts.qoe_v2_real_run.real_replay summary --output PATH [--inc-run-key K]

check is read-only (SHOW/SELECT/GET_DDL). run calls QOE_V2_REPLAY(<inc run key>, max_ticks) until COMPLETE and stops on
FAILED, BLOCKED or a call without progress. Output is aggregate-only: counts, status codes and tick times; no SITE_CODE,
EDGE_ID, LINK_ID or PATH_ID values and no reason text (decision 55). Exit 0 only when check is ok, run reaches COMPLETE,
or summary finds the run.
"""
import argparse
import json
import re
import time
from datetime import datetime
from pathlib import Path

from scripts.qoe_v2_real_run.common import code, connect_from_environment, privileges, rows, run_safely, write_output

INCIDENT_ID = "INC0010001"
INC_WINDOW = (datetime(2026, 9, 15, 21, 15), datetime(2026, 9, 16, 4, 15))
INC_TICKS = 84
INC_MODE = "as_of_event"
DEFINITION_VERSION = "qoe-v2-model-v1"
PARAMETER_VERSION = "qoe-v2-provisional-v1"
BINDING_SET = "prod"
RUN_LABEL = "primary"
STAGES = ("AVAILABILITY", "BASELINES_AND_METRICS", "CLASSES", "PATH_SCORES", "NETWORK_ROLLUPS", "QUALITY_STATE",
          "COMPONENTS", "COVERAGE", "SITE_QOE")
PROCEDURES = ("QOE_V2_REPLAY", "QOE_V2_RECORD_STAGE_STATUS", "QOE_V2_BUILD_TOPOLOGY") + tuple(
    f"QOE_V2_BUILD_{s}" for s in STAGES)
INPUTS = ("FEAT_SDWAN_EDGE_HEARTBEAT_5M", "FEAT_SDWAN_LINK_5M", "FEAT_SDWAN_PATH_5M", "FEAT_WIRELESS_SITE_5M",
          "FEAT_COLLECTOR_GUARD_5M", "FEAT_SDWAN_EDGE_QUALITY_5M")
# Tables this runner reads itself, and the tables QOE_V2_REPLAY and its stages write (the CI role needs INSERT/DELETE
# on them only when a procedure does not EXECUTE AS OWNER).
REPLAY_READ_TABLES = ("QOE_V2_RUN", "QOE_V2_RUN_FEATURE_SOURCE", "QOE_V2_INPUT_BINDING", "QOE_V2_EVENT",
                      "QOE_V2_REPLAY_TICK", "QOE_V2_STAGE_STATUS", "QOE_V2_REPLAY_SNAPSHOT", "QOE_V2_REPLAY_LEASE",
                      "QOE_V2_SITE_STATE", "QOE_V2_COMPONENT_SCORE", "QOE_V2_COVERAGE", "QOE_V2_SITE_QOE")
REPLAY_WRITE_TABLES = (
    "QOE_V2_AVAILABILITY",
    "QOE_V2_CLASS_SCORE",
    "QOE_V2_COMPONENT_REGISTRY",
    "QOE_V2_COMPONENT_SCORE",
    "QOE_V2_COVERAGE",
    "QOE_V2_DESTINATION_SCORE",
    "QOE_V2_EDGE_DIM",
    "QOE_V2_EDGE_SCORE",
    "QOE_V2_METRIC_SCORE",
    "QOE_V2_PATH_BASELINE",
    "QOE_V2_PATH_DIM",
    "QOE_V2_PATH_SCORE",
    "QOE_V2_QUALITY_STATE",
    "QOE_V2_REPLAY_LEASE",
    "QOE_V2_REPLAY_SNAPSHOT",
    "QOE_V2_REPLAY_TICK",
    "QOE_V2_SITE_NETWORK_SCORE",
    "QOE_V2_SITE_QOE",
    "QOE_V2_SITE_STATE",
    "QOE_V2_STAGE_STATUS",
    "QOE_V2_TOPOLOGY",
    "QOE_V2_TOPOLOGY_RESOLUTION_QUEUE",
)
PHASE_JOIN = "JOIN QOE_V2_REPLAY_TICK T ON T.RUN_KEY = X.RUN_KEY AND T.TICK_END_UTC = X.TICK_END_UTC"
SUMMARY_QUERIES = {
    "tick_status_by_phase": "SELECT PHASE, EVENT_LOOKUP_STATUS, TICK_STATUS, COUNT(*) FROM QOE_V2_REPLAY_TICK "
                            "WHERE RUN_KEY=%s GROUP BY 1,2,3 ORDER BY 1,2,3",
    "ticks_and_sources": "SELECT COUNT(*), MIN(TICK_END_UTC), MAX(TICK_END_UTC), SUM(SOURCE_ROW_COUNT), "
                         "SUM(LATE_ROW_COUNT), MAX(MAX_SOURCE_EVENT_TIME_UTC) FROM QOE_V2_REPLAY_TICK WHERE RUN_KEY=%s",
    "stage_status_counts": "SELECT STAGE_NAME, STATUS, COUNT(*), SUM(ROWS_WRITTEN), "
                           "ROUND(AVG(DATEDIFF('millisecond', STARTED_AT_UTC, ENDED_AT_UTC)) / 1000, 1), "
                           "ROUND(MAX(DATEDIFF('millisecond', STARTED_AT_UTC, ENDED_AT_UTC)) / 1000, 1) "
                           "FROM QOE_V2_STAGE_STATUS WHERE RUN_KEY=%s GROUP BY 1,2 ORDER BY 1,2",
    "failed_sqlstates": "SELECT STAGE_NAME, SQLSTATE, COUNT(*) FROM QOE_V2_STAGE_STATUS "
                        "WHERE RUN_KEY=%s AND STATUS='FAILED' GROUP BY 1,2 ORDER BY 1,2",
    "per_tick_stage_statuses": "SELECT TICK_END_UTC, STAGE_NAME, STATUS FROM QOE_V2_STAGE_STATUS "
                               "WHERE RUN_KEY=%s AND TICK_END_UTC IS NOT NULL ORDER BY TICK_END_UTC, STARTED_AT_UTC",
    "availability_site_state_by_phase": "SELECT T.PHASE, X.DEVICE_FAMILY, X.SITE_STATE, COUNT(*), "
                                        f"COUNT(DISTINCT X.SITE_CODE) FROM QOE_V2_SITE_STATE X {PHASE_JOIN} "
                                        "WHERE X.RUN_KEY=%s GROUP BY 1,2,3 ORDER BY 1,2,3",
    "component_state_by_phase": "SELECT T.PHASE, X.COMPONENT, X.COMPONENT_STATE, COUNT(*), "
                                f"ROUND(AVG(X.SCORE_VALUE), 3) FROM QOE_V2_COMPONENT_SCORE X {PHASE_JOIN} "
                                "WHERE X.RUN_KEY=%s AND X.RECORD_GRAIN='SITE' GROUP BY 1,2,3 ORDER BY 1,2,3",
    "coverage_status_by_phase": "SELECT T.PHASE, X.COMPONENT, X.COVERAGE_STATUS, X.SOURCE_LINEAGE_STATUS, COUNT(*) "
                                f"FROM QOE_V2_COVERAGE X {PHASE_JOIN} "
                                "WHERE X.RUN_KEY=%s GROUP BY 1,2,3,4 ORDER BY 1,2,3,4",
    "site_qoe_state_by_phase": "SELECT T.PHASE, X.SITE_STATE, X.BAND_KEY, X.PARAMETER_STATUS, COUNT(*), "
                               f"COUNT(DISTINCT X.SITE_CODE) FROM QOE_V2_SITE_QOE X {PHASE_JOIN} WHERE X.RUN_KEY=%s "
                               "GROUP BY 1,2,3,4 ORDER BY 1,2,3,4",
    "site_qoe_score_by_phase": "SELECT T.PHASE, COUNT(*), COUNT(X.SITE_SCORE), ROUND(MIN(X.SITE_SCORE), 3), "
                               "ROUND(MEDIAN(X.SITE_SCORE), 3), ROUND(AVG(X.SITE_SCORE), 3), "
                               "ROUND(MAX(X.SITE_SCORE), 3), ROUND(AVG(X.CONFIDENCE), 3) "
                               f"FROM QOE_V2_SITE_QOE X {PHASE_JOIN} WHERE X.RUN_KEY=%s "
                               "GROUP BY 1 ORDER BY 1",
    "snapshots_by_grain": "SELECT OUTPUT_GRAIN, COUNT(*), COUNT(DISTINCT TICK_END_UTC), SUM(OUTPUT_ROW_COUNT), "
                          "COUNT(DISTINCT OUTPUT_HASH), COUNT_IF(OUTPUT_ROW_COUNT = 0) FROM QOE_V2_REPLAY_SNAPSHOT "
                          "WHERE RUN_KEY=%s GROUP BY 1 ORDER BY 1",
}


def inc_run_keys(cur):
    """VALIDATED primary runs of the incident context (incident, window, mode, versions, binding set)."""
    return [r[0] for r in rows(cur, """
        SELECT RUN_KEY FROM QOE_V2_RUN
        WHERE INCIDENT_ID=%s AND REPLAY_MODE=%s AND WINDOW_START_UTC=%s AND WINDOW_END_UTC=%s AND DEFINITION_VERSION=%s
          AND PARAMETER_VERSION=%s AND BINDING_SET=%s AND RUN_LABEL=%s AND RUN_STATUS='VALIDATED'""",
                                (INCIDENT_ID, INC_MODE, *INC_WINDOW, DEFINITION_VERSION, PARAMETER_VERSION, BINDING_SET,
                                 RUN_LABEL))]


def procedure_ddl(cur, signature):
    return rows(cur, "SELECT GET_DDL('PROCEDURE', %s)", (signature,))[0][0].upper()


def check(cur, run_key=None):
    # The CI identity (SNOWFLAKE_DDL_*) must be able to run the replay and its stages and read/write the replay tables.
    grants = privileges(cur, list(PROCEDURES), REPLAY_READ_TABLES, REPLAY_WRITE_TABLES)
    if not grants["ok"]:
        return {"ok": False, "reason": "CI_ROLE_PRIVILEGES_MISSING", "privileges": grants, "run": {"run_key": run_key}}
    shown = rows(cur, "SHOW PROCEDURES LIKE 'QOE_V2_%' IN SCHEMA HEALTH_OPS_DB.STG_OBSERVE")
    arguments = [c[0].lower() for c in cur.description].index("arguments")
    signatures = [r[arguments].split(" RETURN")[0] for r in shown]
    procedures = {p: any(s.startswith(p + "(") for s in signatures) for p in PROCEDURES}
    deployed = {}
    if all(procedures.values()):
        replay = procedure_ddl(cur, "QOE_V2_REPLAY(VARCHAR, NUMBER)")
        topology = procedure_ddl(cur, "QOE_V2_BUILD_TOPOLOGY(VARCHAR)")
        deployed = {"replay_has_lease": "UUID_STRING()" in replay and "QOE_V2_REPLAY_LEASE" in replay,
                    "replay_calls_coverage_and_site_qoe": "QOE_V2_BUILD_COVERAGE" in replay
                    and "QOE_V2_BUILD_SITE_QOE" in replay,
                    "topology_builds_path_dim": "INSERT INTO QOE_V2_PATH_DIM" in topology}
    candidates = inc_run_keys(cur)
    key = run_key or (candidates[0] if len(candidates) == 1 else None)
    run = {"validated_primary_runs": len(candidates), "run_key": key}
    if key:
        context = rows(cur, "SELECT MAX(INPUT_CONTEXT_HASH) FROM QOE_V2_RUN WHERE RUN_KEY=%s", (key,))[0][0]
        run.update({
            # an explicit key counts only if it is a validated primary run of the incident context (not a BAU day)
            "run_validated": key in candidates,
            "selectors_by_table": dict(rows(cur, "SELECT FEATURE_TABLE, COUNT(*) FROM QOE_V2_RUN_FEATURE_SOURCE "
                                                 "WHERE RUN_KEY=%s GROUP BY 1 ORDER BY 1", (key,))),
            "bound_inputs": rows(cur, f"""
                SELECT COUNT(DISTINCT LOGICAL_INPUT) FROM QOE_V2_INPUT_BINDING
                WHERE BINDING_SET=%s AND LOGICAL_INPUT IN ({",".join(["%s"] * len(INPUTS))})
                  AND EFFECTIVE_FROM_UTC<=%s AND (EFFECTIVE_TO_UTC IS NULL OR %s<EFFECTIVE_TO_UTC)""",
                                 (BINDING_SET, *INPUTS, INC_WINDOW[0], INC_WINDOW[0]))[0][0],
            "event_rows_and_pairs": list(rows(cur, "SELECT COUNT(*), COUNT(DISTINCT EVENT_ID, DEFINITION_VERSION) "
                                                   "FROM QOE_V2_EVENT WHERE INCIDENT_ID=%s", (INCIDENT_ID,))[0]),
            "replay_ticks_done": rows(cur, "SELECT COUNT(*) FROM QOE_V2_REPLAY_TICK WHERE RUN_KEY=%s", (key,))[0][0],
            # QOE_V2_REPLAY treats leases older than 60 minutes as abandoned and deletes them itself.
            "live_leases_on_context": rows(cur, "SELECT COUNT(*) FROM QOE_V2_REPLAY_LEASE WHERE INPUT_CONTEXT_HASH=%s "
                                                "AND ACQUIRED_AT_UTC >= DATEADD('minute', -60, "
                                                "CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)",
                                           (context,))[0][0],
        })
    ok = (all(procedures.values()) and bool(deployed) and all(deployed.values()) and bool(run.get("run_validated"))
          and run.get("bound_inputs") == len(INPUTS)
          and run.get("selectors_by_table", {}).get("QOE_FEAT_SDWAN_PATH_5M", 0) >= 1
          and run.get("live_leases_on_context") == 0)
    return {"ok": ok, "privileges": grants, "procedures": procedures, "deployed": deployed, "run": run}


def replay(cur, run_key, max_ticks):
    calls = []
    for _ in range(INC_TICKS // max_ticks + 3):
        started = time.monotonic()
        result = json.loads(rows(cur, "CALL QOE_V2_REPLAY(%s, %s)", (run_key, max_ticks))[0][0])
        call = {k: code(result.get(k)) for k in ("status", "reason", "stage", "sqlstate")}
        call.update({k: result.get(k) for k in ("tick_count", "ticks_done", "ticks_pending", "ticks_processed",
                                                  "ticks_skipped")})
        call["seconds"] = round(time.monotonic() - started, 1)
        calls.append(call)
        print(json.dumps(call), flush=True)
        if call["status"] != "IN_PROGRESS" or not call["ticks_processed"]:
            break
    return calls


def summary(cur, run_key):
    return {name: [[None if c is None else str(c) for c in r] for r in rows(cur, sql, (run_key,))]
            for name, sql in SUMMARY_QUERIES.items()}


def execute(cur, mode, max_ticks, inc_run_key=None):
    result = {"check": check(cur, inc_run_key)}
    key = result["check"]["run"]["run_key"]
    if mode == "run" and result["check"]["ok"]:
        result["calls"] = replay(cur, key, max_ticks)
        result["summary"] = summary(cur, key)
    elif mode == "summary" and result["check"]["run"].get("run_validated"):
        result["summary"] = summary(cur, key)
    return result


def _parser():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("check", "run", "summary"))
    parser.add_argument("--execute", action="store_true", help="required for 'run' (writes DEV QOE_V2 replay tables)")
    parser.add_argument("--inc-run-key", help="default: the single VALIDATED primary run of the INC context")
    parser.add_argument("--max-ticks", type=int, default=12, help="P_MAX_TICKS per QOE_V2_REPLAY call")
    parser.add_argument("--output", type=Path, required=True)
    return parser


def validate_args(args):
    if not 1 <= args.max_ticks <= INC_TICKS:
        raise ValueError(f"max ticks must be between 1 and {INC_TICKS}")
    if args.mode == "run" and not args.execute:
        raise ValueError("run needs --execute")
    if args.inc_run_key is not None and not re.fullmatch(r"[0-9a-f]{64}", args.inc_run_key):
        raise ValueError("inc run key must be 64 hex characters")


def main(argv=None, connect=None):
    args = _parser().parse_args(argv)
    validate_args(args)
    connect = connect or (lambda: connect_from_environment("qoe_v2_real_run_replay"))

    def work():
        with connect() as conn, conn.cursor() as cur:
            return execute(cur, args.mode, args.max_ticks, args.inc_run_key)

    result = run_safely(work)
    write_output(args.output, result)
    if result.get("reason") == "EXCEPTION":
        ok = False
    elif args.mode == "run":
        ok = result["check"]["ok"] and result.get("calls", [{}])[-1].get("status") == "COMPLETE"
    elif args.mode == "summary":
        ok = "summary" in result
    else:
        ok = result["check"]["ok"]
    print(f"QoE v2 replay {args.mode}: {'OK' if ok else 'NOT OK'}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
