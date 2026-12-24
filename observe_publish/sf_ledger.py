import gzip
import hashlib
import json
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4

from .capture import GZIP_COMPRESSLEVEL
from .contracts import ROUTES, build_event, canonical_json_bytes, source_ntz_as_utc

ROUTE_CONFIG_TABLE = "NETOPS_DB.TELEMETRY_STG.OBS_SYNC_ROUTE_CONFIG"
RUN_ALLOWLIST_TABLE = "NETOPS_DB.TELEMETRY_STG.OBS_SYNC_RUN_ALLOWLIST"
ROUTE_USAGE_TABLE = "NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_ROUTE_USAGE"
CHUNK_LEDGER_TABLE = "NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_CHUNK_LEDGER"
PUBLISH_ALERT_TABLE = "NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_PUBLISH_ALERT"
SEND_CLAIM_ROUTE = "__SEND_CLAIM__"
SEND_CLAIM_WINDOW = "1970-01-01T00:00:00Z"

SqlExecutor = Callable[[str, tuple[object, ...]], Sequence[object]]


def _rows(values: object) -> list[dict[str, object]]:
    if values is None:
        return []
    result = []
    for value in values:
        if isinstance(value, Mapping):
            record = value
        elif callable(getattr(value, "as_dict", None)):
            record = value.as_dict()
        else:
            record = dict(value)
        result.append({str(key).upper(): item for key, item in record.items()})
    return result


def _timestamp(value: object) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Snowflake timestamp must be timezone-aware")
    return value.astimezone(timezone.utc)


def _timestamp_text(value: datetime) -> str:
    return _timestamp(value).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _integer(value: object, name: str, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, Decimal)):
        raise ValueError(f"{name} must be an integer")
    result = int(value)
    if result != value or result < minimum:
        raise ValueError(f"{name} is outside its allowed range")
    return result


def _source_utc(value: object) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError("source timestamp is missing or invalid")
    if value.tzinfo is None or value.utcoffset() is None:
        value = source_ntz_as_utc(value)
    return value.astimezone(timezone.utc)


def _view_name(route: str) -> str:
    source_table = ROUTES[route].source_table
    schema, source = source_table.rsplit(".", 1)
    if not source.startswith("QOE_V2_"):
        raise ValueError("route source table is outside the fixed contract")
    return f"{schema}.V_OBS_EXPORT_{source.removeprefix('QOE_V2_')}"


def _source_rows(
    sql_executor: SqlExecutor, route: str, run_key: str, tick: datetime, as_of: datetime
) -> list[dict[str, object]]:
    definition = ROUTES[route]
    fields = definition.key_fields + definition.context_fields + definition.value_fields
    columns = ", ".join(f'V."{field.name}" AS "{field.name}"' for field in fields)
    sql = (
        f"SELECT {columns} FROM {_view_name(route)} AT(TIMESTAMP => ?) AS V "
        f"WHERE EXISTS (SELECT 1 FROM {RUN_ALLOWLIST_TABLE} AS A "
        'WHERE A.RUN_KEY = V."run_key" AND A.TICK_END_UTC = V."tick_end_utc" '
        "AND A.IS_ACTIVE = TRUE AND A.EFFECTIVE_FROM_UTC <= CURRENT_TIMESTAMP() "
        "AND A.AS_OF_TIMESTAMP = ?) "
        'AND V."run_key" = ? AND V."tick_end_utc" = ?'
    )
    records = _rows(sql_executor(sql, (as_of, as_of, run_key, tick)))
    expected = {field.name for field in fields}
    rows = []
    for record in records:
        row = {str(key).lower(): value for key, value in record.items()}
        if set(row) != expected:
            raise ValueError("export view projection does not match the fixed route contract")
        for field in fields:
            if field.kind in {"number_map", "string_map", "string_array"} and isinstance(row[field.name], str):
                try:
                    row[field.name] = json.loads(row[field.name], parse_float=Decimal)
                except ValueError as error:
                    raise ValueError("export view semi-structured field is invalid JSON") from error
        row["tick_end_utc"] = _source_utc(row["tick_end_utc"])
        rows.append(row)
    return rows


def _gzip(raw: bytes) -> bytes:
    return gzip.compress(raw, compresslevel=GZIP_COMPRESSLEVEL, mtime=0)


def _chunk(
    route: str, run_key: str, tick: datetime, as_of: datetime, rows: list[dict[str, object]]
) -> dict[str, object]:
    raw = b"".join(row["raw"] for row in rows)
    compressed = _gzip(raw)
    return {
        "route": route,
        "run_key": run_key,
        "tick_end_utc": tick,
        "as_of_timestamp": as_of,
        "chunk_no": rows[0]["index"],
        "event_count": len(rows),
        "raw_bytes": len(raw),
        "gzip_bytes": len(compressed),
        "raw_sha256": hashlib.sha256(raw).hexdigest(),
        "gzip_sha256": hashlib.sha256(compressed).hexdigest(),
        "raw_body": raw,
        "gzip_body": compressed,
        "rows": rows,
    }


def _pack(
    route: str,
    run_key: str,
    tick: datetime,
    as_of: datetime,
    rows: list[dict[str, object]],
    max_raw: int,
    max_gzip: int,
) -> list[dict[str, object]]:
    chunk = _chunk(route, run_key, tick, as_of, rows)
    if chunk["raw_bytes"] <= max_raw and chunk["gzip_bytes"] <= max_gzip:
        return [chunk]
    if len(rows) == 1:
        raise ValueError("one row exceeds the chunk transport limit")
    midpoint = len(rows) // 2
    return _pack(route, run_key, tick, as_of, rows[:midpoint], max_raw, max_gzip) + _pack(
        route, run_key, tick, as_of, rows[midpoint:], max_raw, max_gzip
    )


def _route_chunks(
    route: str,
    run_key: str,
    tick: datetime,
    as_of: datetime,
    rows: list[dict[str, object]],
    max_row: int,
    max_raw: int,
    max_gzip: int,
) -> tuple[list[dict[str, object]], list[dict[str, object]], list[dict[str, object]], tuple[object, ...] | None]:
    events = []
    seen = set()
    context = None
    for source in rows:
        event = build_event(route, source)
        if event.logical_key in seen:
            raise ValueError("duplicate route logical key")
        seen.add(event.logical_key)
        signature = tuple(
            source.get(name)
            for name in ("incident_id", "definition_version", "parameter_version", "input_context_hash")
        )
        if context is None:
            context = signature
        elif context != signature:
            raise ValueError("route rows do not share one source context")
        events.append({"event": event, "raw": event.payload_bytes + b"\n"})
    events.sort(key=lambda row: canonical_json_bytes(row["event"].logical_key))
    for index, row in enumerate(events):
        row["index"] = index
    chunks = []
    oversize = []
    current = []
    current_bytes = 0
    for row in events:
        if len(row["raw"]) > max_row:
            if current:
                chunks.extend(_pack(route, run_key, tick, as_of, current, max_raw, max_gzip))
                current = []
                current_bytes = 0
            oversize.append(_chunk(route, run_key, tick, as_of, [row]))
            continue
        if current and (current[-1]["index"] + 1 != row["index"] or current_bytes + len(row["raw"]) > max_raw):
            chunks.extend(_pack(route, run_key, tick, as_of, current, max_raw, max_gzip))
            current = []
            current_bytes = 0
        current.append(row)
        current_bytes += len(row["raw"])
    if current:
        chunks.extend(_pack(route, run_key, tick, as_of, current, max_raw, max_gzip))
    return chunks, oversize, events, context


def source_chunks(
    sql_executor: SqlExecutor,
    route: str,
    run_key: str,
    tick: datetime,
    as_of: datetime,
    max_row: int,
    max_raw: int,
    max_gzip: int,
):
    rows = _source_rows(sql_executor, route, run_key, tick, as_of)
    return _route_chunks(route, run_key, tick, as_of, rows, max_row, max_raw, max_gzip)


def missing_chunks(chunks: list[dict[str, object]], covered_indices: set[int]) -> list[dict[str, object]]:
    result = []
    for chunk in chunks:
        current = []
        for row in chunk["rows"]:
            if row["index"] in covered_indices:
                if current:
                    result.append(
                        _chunk(
                            chunk["route"], chunk["run_key"], chunk["tick_end_utc"], chunk["as_of_timestamp"], current
                        )
                    )
                    current = []
            else:
                current.append(row)
        if current:
            result.append(
                _chunk(chunk["route"], chunk["run_key"], chunk["tick_end_utc"], chunk["as_of_timestamp"], current)
            )
    return result


def pending_chunk(
    route: str,
    record: dict[str, object],
    events: list[dict[str, object]],
    run_key: str,
    tick: datetime,
    as_of: datetime,
    max_row: int,
) -> dict[str, object]:
    start = _integer(record.get("CHUNK_NO"), "CHUNK_NO")
    count = _integer(record.get("EVENT_COUNT"), "EVENT_COUNT", 1)
    selected = events[start : start + count]
    if len(selected) != count or any(
        row["index"] != start + index or len(row["raw"]) > max_row for index, row in enumerate(selected)
    ):
        raise ValueError("stored chunk range no longer matches the pinned source snapshot")
    chunk = _chunk(route, run_key, tick, as_of, selected)
    for column in ("RAW_BYTES", "GZIP_BYTES"):
        expected = record.get(column)
        if expected is not None and _integer(expected, column) != chunk[column.lower()]:
            raise ValueError("stored chunk size does not match the pinned source snapshot")
    for column in ("RAW_SHA256", "GZIP_SHA256"):
        expected = record.get(column)
        if expected is not None and expected != chunk[column.lower()]:
            raise ValueError("stored chunk hash does not match the pinned source snapshot")
    chunk["config_version"] = _integer(record.get("CONFIG_VERSION"), "CONFIG_VERSION", 1)
    chunk["allowlist_version"] = _integer(record.get("ALLOWLIST_VERSION"), "ALLOWLIST_VERSION", 1)
    return chunk


def usage_rows(chunks: list[dict[str, object]]) -> list[dict[str, object]]:
    totals = {}
    for chunk in chunks:
        route = chunk["route"]
        window = _timestamp_text(chunk["window_start_utc"])
        config = chunk["config"]
        key = (route, window)
        entry = totals.setdefault(
            key,
            {
                "gzip_bytes": 0,
                "requests": 0,
                "config_version": config["config_version"],
                "max_bytes_per_window": config["max_bytes"],
                "max_requests_per_window": config["max_requests"],
                "budget_window_seconds": config["window_seconds"],
            },
        )
        if (
            entry["config_version"] != config["config_version"]
            or entry["budget_window_seconds"] != config["window_seconds"]
        ):
            raise ValueError("a route/window cannot mix configuration versions")
        entry["gzip_bytes"] += chunk["gzip_bytes"]
        entry["requests"] += 1
    return [
        {"route": route, "window_start_utc": window, **values} for (route, window), values in sorted(totals.items())
    ]


def initial_usage(
    rows: list[dict[str, object]],
    configs: dict[tuple[str, datetime], dict[str, object]],
    windows: set[tuple[str, datetime]],
) -> dict[tuple[str, datetime], tuple[int, int]]:
    result = {key: (0, 0) for key in windows}
    for row in rows:
        route = row.get("ROUTE")
        key = (route, _timestamp(row.get("WINDOW_START_UTC")))
        if key not in result:
            raise ValueError("usage row does not match the reserved window")
        _integer(row.get("CONFIG_VERSION"), "CONFIG_VERSION", 1)
        if _integer(row.get("BUDGET_WINDOW_SECONDS"), "BUDGET_WINDOW_SECONDS", 1) != configs[key]["window_seconds"]:
            raise ValueError("route budget window changed within a usage window")
        result[key] = (
            _integer(row.get("GZIP_BYTES_RESERVED", 0), "GZIP_BYTES_RESERVED"),
            _integer(row.get("REQUESTS_RESERVED", 0), "REQUESTS_RESERVED"),
        )
    return result


class ObsSyncLedger:
    def __init__(self, sql_executor: SqlExecutor):
        self._execute = sql_executor

    def _query(self, sql: str, params: tuple[object, ...] = ()) -> list[dict[str, object]]:
        return _rows(self._execute(sql, params))

    def now_utc(self) -> datetime:
        rows = self._query("SELECT CURRENT_TIMESTAMP() AS NOW_UTC")
        if len(rows) != 1:
            raise RuntimeError("Snowflake clock query returned an invalid result")
        return _timestamp(rows[0]["NOW_UTC"])

    def route_config(self) -> list[dict[str, object]]:
        return self._query(
            f"SELECT ROUTE, CONFIG_VERSION, EFFECTIVE_FROM_UTC, ENABLED, MAX_BYTES_PER_WINDOW, "
            f"MAX_REQUESTS_PER_WINDOW, BUDGET_WINDOW_SECONDS FROM {ROUTE_CONFIG_TABLE} "
            "ORDER BY ROUTE, EFFECTIVE_FROM_UTC, CONFIG_VERSION"
        )

    def allowlisted_ticks(self) -> list[dict[str, object]]:
        return self._query(
            f"SELECT RUN_KEY, TICK_END_UTC, AS_OF_TIMESTAMP, ALLOWLIST_VERSION, EFFECTIVE_FROM_UTC, IS_ACTIVE "
            f"FROM {RUN_ALLOWLIST_TABLE} WHERE IS_ACTIVE = TRUE AND EFFECTIVE_FROM_UTC <= CURRENT_TIMESTAMP() "
            "AND TICK_END_UTC <= CURRENT_TIMESTAMP() ORDER BY TICK_END_UTC, RUN_KEY"
        )

    def ledger_rows(self) -> list[dict[str, object]]:
        return self._query(
            f"SELECT ROUTE, RUN_KEY, TICK_END_UTC, CHUNK_NO, AS_OF_TIMESTAMP, WINDOW_START_UTC, "
            f"CONFIG_VERSION, ALLOWLIST_VERSION, STATUS, ATTEMPT_COUNT, RETRY_AT_UTC, EVENT_COUNT, "
            f"RAW_BYTES, GZIP_BYTES, RAW_SHA256, GZIP_SHA256 "
            f"FROM {CHUNK_LEDGER_TABLE} L WHERE STATUS IN ('PENDING', 'RETRY_WAIT', 'RESERVED') "
            f"OR EXISTS (SELECT 1 FROM {RUN_ALLOWLIST_TABLE} A WHERE A.IS_ACTIVE = TRUE "
            "AND A.RUN_KEY = L.RUN_KEY AND A.TICK_END_UTC = L.TICK_END_UTC)"
        )

    def last_sent_state(self) -> dict[str, object] | None:
        latest = self._query(
            f"SELECT MAX(TICK_END_UTC) AS LAST_SENT_TICK_UTC FROM {CHUNK_LEDGER_TABLE} WHERE STATUS = 'SENT'"
        )
        if len(latest) != 1 or latest[0].get("LAST_SENT_TICK_UTC") is None:
            return None
        tick = _timestamp(latest[0]["LAST_SENT_TICK_UTC"])
        rows = self._query(
            f"SELECT ROUTE, CONFIG_VERSION, ALLOWLIST_VERSION FROM {CHUNK_LEDGER_TABLE} "
            "WHERE STATUS = 'SENT' AND TICK_END_UTC = ?",
            (tick,),
        )
        config_versions = {}
        allowlist_versions = set()
        for row in rows:
            route = row.get("ROUTE")
            version = _integer(row.get("CONFIG_VERSION"), "CONFIG_VERSION", 1)
            allowlist_version = _integer(row.get("ALLOWLIST_VERSION"), "ALLOWLIST_VERSION", 1)
            if route not in ROUTES:
                raise ValueError("last-sent version metadata is invalid")
            if route in config_versions and config_versions[route] != version:
                raise ValueError("conflicting route versions share the last-sent tick")
            config_versions[route] = version
            allowlist_versions.add(allowlist_version)
        if len(allowlist_versions) != 1:
            raise ValueError("conflicting allowlist versions share the last-sent tick")
        return {
            "tick": tick,
            "config_versions": config_versions,
            "allowlist_version": next(iter(allowlist_versions)),
        }

    def usage(self, windows: list[dict[str, str]]) -> list[dict[str, object]]:
        if not windows:
            return []
        return self._query(
            f"SELECT U.ROUTE, U.WINDOW_START_UTC, U.GZIP_BYTES_RESERVED, U.REQUESTS_RESERVED, U.CONFIG_VERSION, "
            f"U.BUDGET_WINDOW_SECONDS "
            f"FROM {ROUTE_USAGE_TABLE} U WHERE U.ROUTE <> ? AND EXISTS (SELECT 1 FROM "
            "LATERAL FLATTEN(INPUT => PARSE_JSON(?)) F WHERE U.ROUTE = F.VALUE:route::VARCHAR "
            "AND U.WINDOW_START_UTC = TO_TIMESTAMP_TZ(F.VALUE:window_start_utc::VARCHAR))",
            (SEND_CLAIM_ROUTE, _json(windows)),
        )

    def acquire_claim(self, lease_seconds: int) -> tuple[str, int] | None:
        claim_id = uuid4().hex
        update = (
            f"UPDATE {ROUTE_USAGE_TABLE} SET CLAIM_ID = ?, CLAIM_FENCE = COALESCE(CLAIM_FENCE, 0) + 1, "
            "CLAIM_EXPIRES_AT_UTC = DATEADD(second, ?, CURRENT_TIMESTAMP()), UPDATED_AT_UTC = CURRENT_TIMESTAMP() "
            "WHERE ROUTE = ? AND WINDOW_START_UTC = TO_TIMESTAMP_TZ(?) "
            "AND (CLAIM_ID IS NULL OR CLAIM_EXPIRES_AT_UTC <= CURRENT_TIMESTAMP())"
        )
        select = (
            f"SELECT CLAIM_ID, CLAIM_FENCE, CLAIM_EXPIRES_AT_UTC FROM {ROUTE_USAGE_TABLE} "
            "WHERE ROUTE = ? AND WINDOW_START_UTC = TO_TIMESTAMP_TZ(?)"
        )
        self._execute("BEGIN TRANSACTION", ())
        try:
            self._execute(update, (claim_id, lease_seconds, SEND_CLAIM_ROUTE, SEND_CLAIM_WINDOW))
            rows = self._query(select, (SEND_CLAIM_ROUTE, SEND_CLAIM_WINDOW))
            if len(rows) != 1 or rows[0].get("CLAIM_ID") != claim_id:
                self._execute("ROLLBACK", ())
                return None
            try:
                fence = _integer(rows[0].get("CLAIM_FENCE"), "CLAIM_FENCE", 1)
            except ValueError:
                self._execute("ROLLBACK", ())
                return None
            self._execute("COMMIT", ())
            return claim_id, fence
        except Exception:
            self._execute("ROLLBACK", ())
            raise

    def claim_held(self, claim: tuple[str, int]) -> bool:
        rows = self._query(
            f"SELECT CLAIM_ID, CLAIM_FENCE FROM {ROUTE_USAGE_TABLE} WHERE ROUTE = ? "
            "AND WINDOW_START_UTC = TO_TIMESTAMP_TZ(?) AND CLAIM_EXPIRES_AT_UTC > CURRENT_TIMESTAMP()",
            (SEND_CLAIM_ROUTE, SEND_CLAIM_WINDOW),
        )
        return len(rows) == 1 and rows[0].get("CLAIM_ID") == claim[0] and rows[0].get("CLAIM_FENCE") == claim[1]

    def reserve(
        self,
        claim: tuple[str, int],
        lease_seconds: int,
        chunks: list[dict[str, object]],
        usage: list[dict[str, object]],
    ) -> bool:
        if not chunks:
            return True
        usage_json = _json(usage)
        chunks_json = _json(chunks)
        self._execute("BEGIN TRANSACTION", ())
        try:
            self._execute(
                f"UPDATE {ROUTE_USAGE_TABLE} SET CLAIM_EXPIRES_AT_UTC = DATEADD(second, ?, CURRENT_TIMESTAMP()), "
                "UPDATED_AT_UTC = CURRENT_TIMESTAMP() WHERE ROUTE = ? AND WINDOW_START_UTC = TO_TIMESTAMP_TZ(?) "
                "AND CLAIM_ID = ? AND CLAIM_FENCE = ? AND CLAIM_EXPIRES_AT_UTC > CURRENT_TIMESTAMP()",
                (lease_seconds, SEND_CLAIM_ROUTE, SEND_CLAIM_WINDOW, claim[0], claim[1]),
            )
            if not self.claim_held(claim):
                self._execute("ROLLBACK", ())
                return False
            self._execute(
                f"MERGE INTO {ROUTE_USAGE_TABLE} T USING (SELECT F.VALUE:route::VARCHAR ROUTE, "
                "TO_TIMESTAMP_TZ(F.VALUE:window_start_utc::VARCHAR) WINDOW_START_UTC, "
                "F.VALUE:gzip_bytes::NUMBER GZIP_BYTES, F.VALUE:requests::NUMBER REQUESTS, "
                "F.VALUE:config_version::NUMBER CONFIG_VERSION, "
                "F.VALUE:max_bytes_per_window::NUMBER MAX_BYTES_PER_WINDOW, "
                "F.VALUE:max_requests_per_window::NUMBER MAX_REQUESTS_PER_WINDOW, "
                "F.VALUE:budget_window_seconds::NUMBER BUDGET_WINDOW_SECONDS "
                "FROM LATERAL FLATTEN(INPUT => PARSE_JSON(?)) F) S "
                "ON T.ROUTE = S.ROUTE AND T.WINDOW_START_UTC = S.WINDOW_START_UTC "
                "WHEN MATCHED AND T.BUDGET_WINDOW_SECONDS = S.BUDGET_WINDOW_SECONDS THEN UPDATE SET "
                "CONFIG_VERSION = S.CONFIG_VERSION, MAX_BYTES_PER_WINDOW = S.MAX_BYTES_PER_WINDOW, "
                "MAX_REQUESTS_PER_WINDOW = S.MAX_REQUESTS_PER_WINDOW, "
                "GZIP_BYTES_RESERVED = T.GZIP_BYTES_RESERVED + S.GZIP_BYTES, "
                "REQUESTS_RESERVED = T.REQUESTS_RESERVED + S.REQUESTS, UPDATED_AT_UTC = CURRENT_TIMESTAMP() "
                "WHEN NOT MATCHED THEN INSERT (ROUTE, WINDOW_START_UTC, GZIP_BYTES_RESERVED, REQUESTS_RESERVED, "
                "CONFIG_VERSION, MAX_BYTES_PER_WINDOW, MAX_REQUESTS_PER_WINDOW, BUDGET_WINDOW_SECONDS, UPDATED_AT_UTC) "
                "VALUES (S.ROUTE, S.WINDOW_START_UTC, S.GZIP_BYTES, S.REQUESTS, S.CONFIG_VERSION, "
                "S.MAX_BYTES_PER_WINDOW, S.MAX_REQUESTS_PER_WINDOW, S.BUDGET_WINDOW_SECONDS, CURRENT_TIMESTAMP())",
                (usage_json,),
            )
            self._execute(
                f"MERGE INTO {CHUNK_LEDGER_TABLE} T USING (SELECT F.VALUE:route::VARCHAR ROUTE, "
                "F.VALUE:run_key::VARCHAR RUN_KEY, TO_TIMESTAMP_TZ(F.VALUE:tick_end_utc::VARCHAR) TICK_END_UTC, "
                "F.VALUE:chunk_no::NUMBER CHUNK_NO, TO_TIMESTAMP_TZ(F.VALUE:as_of_timestamp::VARCHAR) AS_OF_TIMESTAMP, "
                "TO_TIMESTAMP_TZ(F.VALUE:window_start_utc::VARCHAR) WINDOW_START_UTC, "
                "F.VALUE:config_version::NUMBER CONFIG_VERSION, F.VALUE:allowlist_version::NUMBER ALLOWLIST_VERSION, "
                "F.VALUE:event_count::NUMBER EVENT_COUNT, F.VALUE:raw_bytes::NUMBER RAW_BYTES, "
                "F.VALUE:gzip_bytes::NUMBER GZIP_BYTES, F.VALUE:raw_sha256::VARCHAR RAW_SHA256, "
                "F.VALUE:gzip_sha256::VARCHAR GZIP_SHA256 FROM LATERAL FLATTEN(INPUT => PARSE_JSON(?)) F) S "
                "ON T.ROUTE = S.ROUTE AND T.RUN_KEY = S.RUN_KEY AND T.TICK_END_UTC = S.TICK_END_UTC "
                "AND T.CHUNK_NO = S.CHUNK_NO WHEN MATCHED THEN UPDATE SET AS_OF_TIMESTAMP = S.AS_OF_TIMESTAMP, "
                "WINDOW_START_UTC = S.WINDOW_START_UTC, CONFIG_VERSION = S.CONFIG_VERSION, "
                "ALLOWLIST_VERSION = S.ALLOWLIST_VERSION, STATUS = 'RESERVED', "
                "ATTEMPT_COUNT = COALESCE(T.ATTEMPT_COUNT, 0) + 1, RETRY_AT_UTC = NULL, "
                "EVENT_COUNT = S.EVENT_COUNT, RAW_BYTES = S.RAW_BYTES, GZIP_BYTES = S.GZIP_BYTES, "
                "RAW_SHA256 = S.RAW_SHA256, GZIP_SHA256 = S.GZIP_SHA256, CLAIM_ID = ?, CLAIM_FENCE = ?, "
                "UPDATED_AT_UTC = CURRENT_TIMESTAMP() WHEN NOT MATCHED THEN INSERT (ROUTE, RUN_KEY, TICK_END_UTC, "
                "CHUNK_NO, AS_OF_TIMESTAMP, WINDOW_START_UTC, CONFIG_VERSION, ALLOWLIST_VERSION, "
                "STATUS, ATTEMPT_COUNT, "
                "EVENT_COUNT, RAW_BYTES, GZIP_BYTES, "
                "RAW_SHA256, GZIP_SHA256, CLAIM_ID, CLAIM_FENCE, CREATED_AT_UTC, UPDATED_AT_UTC) VALUES "
                "(S.ROUTE, S.RUN_KEY, S.TICK_END_UTC, S.CHUNK_NO, S.AS_OF_TIMESTAMP, S.WINDOW_START_UTC, "
                "S.CONFIG_VERSION, S.ALLOWLIST_VERSION, 'RESERVED', 1, "
                "S.EVENT_COUNT, S.RAW_BYTES, S.GZIP_BYTES, S.RAW_SHA256, S.GZIP_SHA256, ?, ?, "
                "CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP())",
                (chunks_json, claim[0], claim[1], claim[0], claim[1]),
            )
            self._execute("COMMIT", ())
            return True
        except Exception:
            self._execute("ROLLBACK", ())
            raise

    def finalize(
        self,
        claim: tuple[str, int],
        outcomes: list[dict[str, object]],
        alerts: list[dict[str, object]],
        unused_usage: list[dict[str, object]],
    ) -> bool:
        if not outcomes and not alerts and not unused_usage:
            return True
        self._execute("BEGIN TRANSACTION", ())
        try:
            if not self.claim_held(claim):
                self._execute("ROLLBACK", ())
                return False
            if outcomes:
                self._execute(
                    f"MERGE INTO {CHUNK_LEDGER_TABLE} T USING (SELECT F.VALUE:route::VARCHAR ROUTE, "
                    "F.VALUE:run_key::VARCHAR RUN_KEY, TO_TIMESTAMP_TZ(F.VALUE:tick_end_utc::VARCHAR) TICK_END_UTC, "
                    "F.VALUE:chunk_no::NUMBER CHUNK_NO, "
                    "TO_TIMESTAMP_TZ(F.VALUE:as_of_timestamp::VARCHAR) AS_OF_TIMESTAMP, "
                    "TO_TIMESTAMP_TZ(F.VALUE:window_start_utc::VARCHAR) WINDOW_START_UTC, "
                    "F.VALUE:config_version::NUMBER CONFIG_VERSION, "
                    "F.VALUE:allowlist_version::NUMBER ALLOWLIST_VERSION, "
                    "F.VALUE:status::VARCHAR STATUS, F.VALUE:attempted::BOOLEAN ATTEMPTED, "
                    "F.VALUE:event_count::NUMBER EVENT_COUNT, F.VALUE:raw_bytes::NUMBER RAW_BYTES, "
                    "F.VALUE:gzip_bytes::NUMBER GZIP_BYTES, F.VALUE:raw_sha256::VARCHAR RAW_SHA256, "
                    "F.VALUE:gzip_sha256::VARCHAR GZIP_SHA256, "
                    "TO_TIMESTAMP_TZ(F.VALUE:retry_at_utc::VARCHAR) RETRY_AT_UTC, "
                    "F.VALUE:http_status::NUMBER HTTP_STATUS, F.VALUE:error_code::VARCHAR ERROR_CODE "
                    "FROM LATERAL FLATTEN(INPUT => PARSE_JSON(?)) F) S "
                    "ON T.ROUTE = S.ROUTE AND T.RUN_KEY = S.RUN_KEY AND T.TICK_END_UTC = S.TICK_END_UTC "
                    "AND T.CHUNK_NO = S.CHUNK_NO "
                    "WHEN MATCHED AND T.STATUS IN ('PENDING', 'RETRY_WAIT', 'RESERVED') THEN UPDATE SET "
                    "AS_OF_TIMESTAMP = S.AS_OF_TIMESTAMP, WINDOW_START_UTC = S.WINDOW_START_UTC, "
                    "CONFIG_VERSION = S.CONFIG_VERSION, ALLOWLIST_VERSION = S.ALLOWLIST_VERSION, "
                    "STATUS = S.STATUS, RETRY_AT_UTC = S.RETRY_AT_UTC, CLAIM_ID = ?, CLAIM_FENCE = ?, "
                    "ATTEMPT_COUNT = CASE WHEN S.ATTEMPTED THEN T.ATTEMPT_COUNT "
                    "ELSE GREATEST(T.ATTEMPT_COUNT - 1, 0) END, "
                    "EVENT_COUNT = S.EVENT_COUNT, RAW_BYTES = S.RAW_BYTES, GZIP_BYTES = S.GZIP_BYTES, "
                    "RAW_SHA256 = S.RAW_SHA256, GZIP_SHA256 = S.GZIP_SHA256, LAST_HTTP_STATUS = S.HTTP_STATUS, "
                    "LAST_ERROR_CODE = S.ERROR_CODE, UPDATED_AT_UTC = CURRENT_TIMESTAMP() "
                    "WHEN NOT MATCHED THEN INSERT (ROUTE, RUN_KEY, TICK_END_UTC, CHUNK_NO, AS_OF_TIMESTAMP, "
                    "WINDOW_START_UTC, CONFIG_VERSION, ALLOWLIST_VERSION, STATUS, "
                    "ATTEMPT_COUNT, EVENT_COUNT, RAW_BYTES, GZIP_BYTES, RAW_SHA256, GZIP_SHA256, "
                    "CLAIM_ID, CLAIM_FENCE, "
                    "LAST_HTTP_STATUS, LAST_ERROR_CODE, CREATED_AT_UTC, UPDATED_AT_UTC) VALUES (S.ROUTE, S.RUN_KEY, "
                    "S.TICK_END_UTC, S.CHUNK_NO, S.AS_OF_TIMESTAMP, S.WINDOW_START_UTC, "
                    "S.CONFIG_VERSION, S.ALLOWLIST_VERSION, S.STATUS, "
                    "IFF(S.ATTEMPTED, 1, 0), S.EVENT_COUNT, "
                    "S.RAW_BYTES, S.GZIP_BYTES, S.RAW_SHA256, S.GZIP_SHA256, ?, ?, S.HTTP_STATUS, S.ERROR_CODE, "
                    "CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP())",
                    (_json(outcomes), claim[0], claim[1], claim[0], claim[1]),
                )
            if unused_usage:
                self._execute(
                    f"MERGE INTO {ROUTE_USAGE_TABLE} T USING (SELECT F.VALUE:route::VARCHAR ROUTE, "
                    "TO_TIMESTAMP_TZ(F.VALUE:window_start_utc::VARCHAR) WINDOW_START_UTC, "
                    "F.VALUE:gzip_bytes::NUMBER GZIP_BYTES, F.VALUE:requests::NUMBER REQUESTS "
                    "FROM LATERAL FLATTEN(INPUT => PARSE_JSON(?)) F) S "
                    "ON T.ROUTE = S.ROUTE AND T.WINDOW_START_UTC = S.WINDOW_START_UTC "
                    "WHEN MATCHED THEN UPDATE SET "
                    "GZIP_BYTES_RESERVED = GREATEST(T.GZIP_BYTES_RESERVED - S.GZIP_BYTES, 0), "
                    "REQUESTS_RESERVED = GREATEST(T.REQUESTS_RESERVED - S.REQUESTS, 0), "
                    "UPDATED_AT_UTC = CURRENT_TIMESTAMP()",
                    (_json(unused_usage),),
                )
            if alerts:
                self._execute(
                    f"INSERT INTO {PUBLISH_ALERT_TABLE} (ALERT_ID, ROUTE, RUN_KEY, TICK_END_UTC, CHUNK_NO, "
                    "ALERT_CODE, HTTP_STATUS, EVENT_COUNT, RAW_BYTES, GZIP_BYTES, CREATED_AT_UTC) "
                    "SELECT F.VALUE:alert_id::VARCHAR, F.VALUE:route::VARCHAR, F.VALUE:run_key::VARCHAR, "
                    "TO_TIMESTAMP_TZ(F.VALUE:tick_end_utc::VARCHAR), F.VALUE:chunk_no::NUMBER, "
                    "F.VALUE:alert_code::VARCHAR, F.VALUE:http_status::NUMBER, F.VALUE:event_count::NUMBER, "
                    "F.VALUE:raw_bytes::NUMBER, F.VALUE:gzip_bytes::NUMBER, CURRENT_TIMESTAMP() "
                    "FROM LATERAL FLATTEN(INPUT => PARSE_JSON(?)) F",
                    (_json(alerts),),
                )
            self._execute("COMMIT", ())
            return True
        except Exception:
            self._execute("ROLLBACK", ())
            raise
