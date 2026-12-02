"""Read-only BAU registry coverage check (decision 127).

For BAU days 1-6 the pinned heartbeat/link OPAL resolves the edge registry as of 2026-09-14T21:15Z while each
export only sees its own day (plus lead-in), so an edge whose registry version changed between the day's end and
that instant is dropped. This check counts distinct EDGE_ID per BAU day against the INC slice (same scope and
registry as-of) and day 7 (its window contains the as-of), and reports counts only, never IDs.
"""
from __future__ import annotations

import os
from datetime import timedelta
from typing import Any

from observe_ingest.feature_manifest import BAU_DAYS, BAU_FEATURE_MANIFEST_VERSION, load_feature_manifest

SCHEMA = os.environ.get("SNOWFLAKE_SCHEMA") or "STG_OBSERVE"
EDGE_TABLES = ("QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M", "QOE_FEAT_SDWAN_LINK_5M")
INC_LABEL = "inc"


def _targets() -> list[tuple[str, str, Any, Any]]:
    incident = load_feature_manifest()
    bau = load_feature_manifest(BAU_FEATURE_MANIFEST_VERSION, bau_day=1)
    targets = []
    for table in EDGE_TABLES:
        inc_window = next(route.feature_window for route in incident.routes if route.target_table == table)
        targets.append((table, INC_LABEL, inc_window.start, inc_window.end))
        day_one = next(route.feature_window for route in bau.routes if route.target_table == table)
        for day in range(1, BAU_DAYS + 1):
            start = day_one.start + timedelta(days=day - 1)
            targets.append((table, f"bau-d{day}", start, start + timedelta(days=1)))
    return targets


def _ntz(value: Any) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S")


def build_bau_registry_coverage_sql() -> str:
    """Distinct EDGE_ID of the latest COMPLETED as_of_event materialization per table and window."""
    values = ",\n        ".join(
        f"('{table}','{label}',TO_TIMESTAMP_NTZ('{_ntz(start)}'),TO_TIMESTAMP_NTZ('{_ntz(end)}'))"
        for table, label, start, end in _targets()
    )
    counts = "\n    UNION ALL\n".join(
        f"    SELECT '{table}' AS FEATURE_TABLE,FEATURE_MATERIALIZATION_ID,COUNT(DISTINCT EDGE_ID) AS EDGE_COUNT "
        f"FROM {SCHEMA}.{table} WHERE FEATURE_MATERIALIZATION_ID IN (SELECT FEATURE_MATERIALIZATION_ID FROM LATEST) "
        "GROUP BY FEATURE_MATERIALIZATION_ID"
        for table in EDGE_TABLES
    )
    return f"""WITH TARGETS(FEATURE_TABLE,LABEL,WINDOW_START_UTC,WINDOW_END_UTC) AS (
    SELECT * FROM VALUES
        {values}
),
LATEST AS (
    SELECT T.FEATURE_TABLE,T.LABEL,M.FEATURE_MATERIALIZATION_ID
    FROM TARGETS T JOIN {SCHEMA}.QOE_FEAT_MATERIALIZATION M
      ON M.FEATURE_TABLE=T.FEATURE_TABLE AND M.WINDOW_START_UTC=T.WINDOW_START_UTC
     AND M.WINDOW_END_UTC=T.WINDOW_END_UTC AND M.STATUS='COMPLETED' AND M.REPLAY_MODE='as_of_event'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY T.FEATURE_TABLE,T.LABEL ORDER BY M.COMPLETED_AT_UTC DESC,M.FEATURE_MATERIALIZATION_ID
    )=1
),
COUNTS AS (
{counts}
)
SELECT L.FEATURE_TABLE,L.LABEL,COALESCE(C.EDGE_COUNT,0) AS EDGE_COUNT
FROM LATEST L LEFT JOIN COUNTS C
  ON C.FEATURE_TABLE=L.FEATURE_TABLE AND C.FEATURE_MATERIALIZATION_ID=L.FEATURE_MATERIALIZATION_ID
ORDER BY L.FEATURE_TABLE,L.LABEL"""


def evaluate_bau_registry_coverage(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Summarize per-day edge counts; a day is REGISTRY_COVERAGE_LOW when below the INC or day-7 count."""
    counts = {(row["FEATURE_TABLE"], row["LABEL"]): int(row["EDGE_COUNT"]) for row in rows}
    tables: dict[str, Any] = {}
    statuses = set()
    for table in EDGE_TABLES:
        expected = counts.get((table, INC_LABEL))
        day7 = counts.get((table, f"bau-d{BAU_DAYS}"))
        days = {}
        for day in range(1, BAU_DAYS + 1):
            count = counts.get((table, f"bau-d{day}"))
            if count is None:
                status = "MISSING"
            elif any(reference is not None and count < reference for reference in (expected, day7)):
                status = "REGISTRY_COVERAGE_LOW"
            else:
                status = "OK"
            statuses.add(status)
            days[str(day)] = {"edge_count": count, "status": status}
        tables[table] = {"expected_edge_count": expected, "day7_edge_count": day7, "days": days}
    if "REGISTRY_COVERAGE_LOW" in statuses:
        overall = "REGISTRY_COVERAGE_LOW"
    elif "MISSING" in statuses or any(table["expected_edge_count"] is None for table in tables.values()):
        overall = "INCOMPLETE"
    else:
        overall = "OK"
    return {"status": overall, "tables": tables}
