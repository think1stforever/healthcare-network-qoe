from __future__ import annotations

import logging
import math
import re
from datetime import datetime

from observe_ingest.pipeline import SqlExecutor
from observe_ingest.types import _require_utc

DEFAULT_THRESHOLD_S = 225
DEFAULT_ALERT_TABLE = "TELEMETRY_STG.OBSERVE_INGEST_ALERT"
_LOG = logging.getLogger(__name__)
_COLUMNS = (
    "alert_key", "run_id", "source_dataset_id", "route_id", "manifest_version", "alert_type",
    "started_at", "ended_at", "duration_s", "threshold_s", "detected_at", "detected_by_run_id",
)


def build_slow_run_select() -> str:
    return """SELECT SHA2(run_id || alert_type, 256) AS alert_key,
    run_id, source_dataset_id, route_id, manifest_version, alert_type,
    started_at, ended_at, duration_s, %(threshold_s)s AS threshold_s,
    %(now)s::TIMESTAMP_NTZ AS detected_at, %(detected_by_run_id)s::VARCHAR AS detected_by_run_id
FROM (
    SELECT run_id, source_dataset_id, route_id, manifest_version, started_at, ended_at,
        'slow_run' AS alert_type,
        DATEDIFF('nanosecond', started_at, ended_at) / 1000000000.0 AS duration_s
    FROM TELEMETRY_STG.OBSERVE_INGEST_RUN
    WHERE ended_at IS NOT NULL
    UNION ALL
    SELECT run_id, source_dataset_id, route_id, manifest_version, started_at, ended_at,
        'stuck_running' AS alert_type,
        DATEDIFF('nanosecond', started_at, %(now)s::TIMESTAMP_NTZ) / 1000000000.0 AS duration_s
    FROM TELEMETRY_STG.OBSERVE_INGEST_RUN
    WHERE status = 'running' AND ended_at IS NULL
)
WHERE duration_s > %(threshold_s)s
    AND started_at >= %(since_utc)s::TIMESTAMP_NTZ
QUALIFY ROW_NUMBER() OVER (PARTITION BY alert_key ORDER BY started_at, ended_at DESC) = 1"""


def check_slow_runs(
    sql_executor: SqlExecutor,
    now: datetime,
    threshold_s: float = DEFAULT_THRESHOLD_S,
    alert_table: str = DEFAULT_ALERT_TABLE,
    *,
    detected_by_run_id: str | None = None,
    since_utc: datetime | None = None,
) -> int:
    try:
        _require_utc("now", now)
        if since_utc is None:
            raise ValueError("alert cutoff required")
        _require_utc("since_utc", since_utc)
        if isinstance(threshold_s, bool) or not isinstance(threshold_s, (int, float)):
            raise ValueError("invalid threshold")
        if not math.isfinite(threshold_s) or threshold_s <= 0:
            raise ValueError("invalid threshold")
        if not isinstance(alert_table, str) or not re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*){0,2}", alert_table
        ):
            raise ValueError("invalid alert table")
        columns = ", ".join(_COLUMNS)
        values = ", ".join(f"src.{column}" for column in _COLUMNS)
        sql = (
            f"MERGE INTO {alert_table} AS tgt USING ({build_slow_run_select()}) AS src "
            "ON tgt.alert_key = src.alert_key "
            f"WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({values})"
        )
        return sql_executor.execute(sql, {
            "now": now.replace(tzinfo=None), "threshold_s": threshold_s,
            "since_utc": since_utc.replace(tzinfo=None),
            "detected_by_run_id": detected_by_run_id,
        })
    except Exception:
        _LOG.warning("ingest_alert_check_failed")
        return 0
