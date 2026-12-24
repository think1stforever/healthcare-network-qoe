from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from uuid import uuid4

from .contracts import ROUTES, source_ntz_as_utc
from .http_transport import OBSERVE_HTTP_URL
from .sf_ledger import (
    ObsSyncLedger,
    _chunk,
    _integer,
    initial_usage,
    missing_chunks,
    pending_chunk,
    source_chunks,
    usage_rows,
)

MAX_ROW_RAW_BYTES = 4 * 1000 * 1000
MAX_CHUNK_RAW_BYTES = 45 * 1024 * 1024
MAX_CHUNK_GZIP_BYTES = 9 * 1024 * 1024
LATE_AFTER = timedelta(minutes=50)
WORK_CAP_SECONDS = 45
CLAIM_LEASE_SECONDS = 120
ROUTE_ORDER = tuple(ROUTES)


def _utc(value: object, *, source_ntz: bool = False) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError("timestamp is missing or invalid")
    if value.tzinfo is None or value.utcoffset() is None:
        if not source_ntz:
            raise ValueError("timestamp must be timezone-aware")
        value = source_ntz_as_utc(value)
    return value.astimezone(timezone.utc)


def _timestamp_text(value: datetime) -> str:
    return _utc(value).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _config_versions(rows: list[dict[str, object]]) -> dict[str, list[dict[str, object]]]:
    result = {route: [] for route in ROUTE_ORDER}
    seen_versions = set()
    seen_effective = set()
    for row in rows:
        route = row.get("ROUTE")
        if not isinstance(route, str) or route not in ROUTES:
            raise ValueError("route config names an unsupported route")
        version = _integer(row.get("CONFIG_VERSION"), "CONFIG_VERSION", 1)
        identity = (route, version)
        effective = _utc(row.get("EFFECTIVE_FROM_UTC"), source_ntz=True)
        effective_identity = (route, effective)
        if identity in seen_versions or effective_identity in seen_effective:
            raise ValueError("route config contains duplicate version or effective-time rows")
        seen_versions.add(identity)
        seen_effective.add(effective_identity)
        enabled = row.get("ENABLED")
        if type(enabled) is not bool:
            raise ValueError("route config enabled state is invalid")
        result[route].append(
            {
                "config_version": version,
                "effective_from": effective,
                "enabled": enabled,
                "max_bytes": _integer(row.get("MAX_BYTES_PER_WINDOW"), "MAX_BYTES_PER_WINDOW", 1) if enabled else 0,
                "max_requests": _integer(row.get("MAX_REQUESTS_PER_WINDOW"), "MAX_REQUESTS_PER_WINDOW", 1)
                if enabled
                else 0,
                "window_seconds": _integer(row.get("BUDGET_WINDOW_SECONDS"), "BUDGET_WINDOW_SECONDS", 1)
                if enabled
                else 0,
            }
        )
    for versions in result.values():
        versions.sort(key=lambda config: config["effective_from"])
    return result


def _config_for_tick(versions: dict[str, list[dict[str, object]]], route: str, tick: datetime) -> dict[str, object]:
    eligible = [config for config in versions[route] if config["effective_from"] <= tick]
    if not eligible:
        return {
            "config_version": None,
            "effective_from": None,
            "enabled": False,
            "max_bytes": 0,
            "max_requests": 0,
            "window_seconds": 0,
        }
    latest_effective = max(config["effective_from"] for config in eligible)
    latest = [config for config in eligible if config["effective_from"] == latest_effective]
    if len(latest) != 1:
        raise ValueError("route config effective-time tie blocks publication")
    return latest[0]


def _config_by_version(
    versions: dict[str, list[dict[str, object]]], route: str, version: int, tick: datetime
) -> dict[str, object]:
    matches = [
        config for config in versions[route] if config["config_version"] == version and config["effective_from"] <= tick
    ]
    if len(matches) != 1 or not matches[0]["enabled"]:
        raise ValueError("stored route config version is unavailable for retry")
    return matches[0]


def _ticks(rows: list[dict[str, object]], now: datetime) -> list[dict[str, object]]:
    result = []
    seen = set()
    for row in rows:
        if row.get("IS_ACTIVE") is not True:
            continue
        run_key = row.get("RUN_KEY")
        if not isinstance(run_key, str) or not run_key.strip():
            raise ValueError("allowlist run key is invalid")
        tick = _utc(row.get("TICK_END_UTC"), source_ntz=True)
        as_of = _utc(row.get("AS_OF_TIMESTAMP"), source_ntz=True)
        effective = _utc(row.get("EFFECTIVE_FROM_UTC"), source_ntz=True)
        allowlist_version = _integer(row.get("ALLOWLIST_VERSION"), "ALLOWLIST_VERSION", 1)
        if as_of > now or effective > as_of:
            raise ValueError("allowlist identity or effective time is invalid")
        if tick > now:
            continue
        if tick in seen:
            raise ValueError("multiple active RUN_KEY values exist for one tick")
        seen.add(tick)
        result.append(
            {
                "run_key": run_key,
                "tick": tick,
                "as_of": as_of,
                "allowlist_version": allowlist_version,
                "effective_from": effective,
            }
        )
    return sorted(result, key=lambda row: (row["tick"], row["run_key"]))


def _record(
    chunk: dict[str, object],
    status: str,
    *,
    attempted: bool = False,
    retry_at: datetime | None = None,
    http_status: int | None = None,
    error_code: str | None = None,
) -> dict[str, object]:
    return {
        "route": chunk["route"],
        "run_key": chunk["run_key"],
        "tick_end_utc": _timestamp_text(chunk["tick_end_utc"]),
        "chunk_no": chunk["chunk_no"],
        "as_of_timestamp": _timestamp_text(chunk["as_of_timestamp"]),
        "window_start_utc": _timestamp_text(chunk["window_start_utc"]),
        "config_version": chunk["config_version"],
        "allowlist_version": chunk["allowlist_version"],
        "status": status,
        "attempted": attempted,
        "event_count": chunk["event_count"],
        "raw_bytes": chunk["raw_bytes"],
        "gzip_bytes": chunk["gzip_bytes"],
        "raw_sha256": chunk["raw_sha256"],
        "gzip_sha256": chunk["gzip_sha256"],
        "retry_at_utc": _timestamp_text(retry_at) if retry_at else None,
        "http_status": http_status,
        "error_code": error_code,
    }


def _alert(chunk: dict[str, object], code: str, http_status: int | None = None) -> dict[str, object]:
    return {
        "alert_id": uuid4().hex,
        "route": chunk["route"],
        "run_key": chunk["run_key"],
        "tick_end_utc": _timestamp_text(chunk["tick_end_utc"]),
        "chunk_no": chunk["chunk_no"],
        "alert_code": code,
        "http_status": http_status,
        "event_count": chunk["event_count"],
        "raw_bytes": chunk["raw_bytes"],
        "gzip_bytes": chunk["gzip_bytes"],
    }


def _retry_at(response: object, now: datetime, attempts: int) -> datetime:
    headers = getattr(response, "headers", {})
    value = None
    if isinstance(headers, Mapping):
        value = next((item for key, item in headers.items() if str(key).lower() == "retry-after"), None)
    if value is not None:
        try:
            seconds = float(value)
            if seconds >= 0:
                return now + timedelta(seconds=seconds)
        except (TypeError, ValueError, OverflowError):
            try:
                return max(now, _utc(parsedate_to_datetime(str(value))))
            except (TypeError, ValueError, OverflowError):
                pass
    return now + timedelta(seconds=min(5 * (2 ** min(max(attempts - 1, 0), 6)), 300))


def _response(response: object) -> tuple[int | None, str | None]:
    if isinstance(response, Mapping):
        error = response.get("error")
        return None, error if isinstance(error, str) else "network_error"
    status = getattr(response, "status_code", None)
    return (status if type(status) is int else None), None


def _ordered(chunks: list[dict[str, object]]) -> list[dict[str, object]]:
    route_index = {route: index for index, route in enumerate(ROUTE_ORDER)}
    return sorted(
        chunks,
        key=lambda chunk: (
            0 if chunk.get("pending") else 1,
            chunk["tick_end_utc"],
            route_index[chunk["route"]],
            chunk["chunk_no"],
        ),
    )


def _window_start(now: datetime, seconds: int) -> datetime:
    epoch = int(now.timestamp())
    start = epoch - epoch % seconds
    return datetime.fromtimestamp(start, timezone.utc)


def _decorate_chunk(
    chunk: dict[str, object],
    config: dict[str, object],
    allowlist_version: int,
    window_start: datetime,
    *,
    pending: bool = False,
) -> dict[str, object]:
    chunk["config_version"] = config["config_version"]
    chunk["allowlist_version"] = allowlist_version
    chunk["config"] = config
    chunk["window_start_utc"] = window_start
    if pending:
        chunk["pending"] = True
    return chunk


def _pending_order(record: dict[str, object]) -> tuple[datetime, int, int]:
    route = record.get("ROUTE")
    if route not in ROUTES:
        raise ValueError("ledger row names an unknown route")
    return (
        _utc(record.get("TICK_END_UTC"), source_ntz=True),
        ROUTE_ORDER.index(route),
        _integer(record.get("CHUNK_NO"), "CHUNK_NO"),
    )


def _run_send(sql_executor, transport, monotonic) -> dict[str, object]:
    ledger = ObsSyncLedger(sql_executor)
    started = monotonic()
    now = ledger.now_utc()
    config_versions = _config_versions(ledger.route_config())
    ticks = _ticks(ledger.allowlisted_ticks(), now)
    claim = ledger.acquire_claim(CLAIM_LEASE_SECONDS)
    if claim is None:
        return {"status": "claim_unavailable", "posted": 0, "sent": 0}
    last_sent = ledger.last_sent_state()
    active_ledger = ledger.ledger_rows()
    ledger_keys = set()
    records_by_route_tick = {}
    as_of_by_tick = {}
    allowlist_version_by_tick = {}
    for record in active_ledger:
        route = record.get("ROUTE")
        run_key = record.get("RUN_KEY")
        tick = _utc(record.get("TICK_END_UTC"), source_ntz=True)
        key = (route, run_key, tick, _integer(record.get("CHUNK_NO"), "CHUNK_NO"))
        if key in ledger_keys:
            raise ValueError("duplicate chunk ledger key")
        ledger_keys.add(key)
        records_by_route_tick.setdefault((route, run_key, tick), []).append(record)
        tick_key = (run_key, tick)
        as_of = _utc(record.get("AS_OF_TIMESTAMP"), source_ntz=True)
        allowlist_version = _integer(record.get("ALLOWLIST_VERSION"), "ALLOWLIST_VERSION", 1)
        if tick_key in as_of_by_tick and as_of_by_tick[tick_key] != as_of:
            raise ValueError("routes for one tick do not share AS_OF_TIMESTAMP")
        if tick_key in allowlist_version_by_tick and allowlist_version_by_tick[tick_key] != allowlist_version:
            raise ValueError("routes for one tick do not share ALLOWLIST_VERSION")
        as_of_by_tick[tick_key] = as_of
        allowlist_version_by_tick[tick_key] = allowlist_version
    pending = [row for row in active_ledger if row.get("STATUS") in {"PENDING", "RETRY_WAIT", "RESERVED"}]
    pending.sort(key=_pending_order)
    future_retry = any(
        row.get("STATUS") == "RETRY_WAIT"
        and row.get("RETRY_AT_UTC") is not None
        and _utc(row["RETRY_AT_UTC"], source_ntz=True) > now
        for row in pending
    )
    candidates = []
    outcomes = []
    alerts = []
    pending_budget_versions = {}
    loaded = {}
    context_by_tick = {}
    blocked_new = False

    def load_route(route: str, run_key: str, tick: datetime, as_of: datetime):
        key = (route, run_key, tick, as_of)
        if key not in loaded:
            chunks, oversize, events, signature = source_chunks(
                sql_executor,
                route,
                run_key,
                tick,
                as_of,
                MAX_ROW_RAW_BYTES,
                MAX_CHUNK_RAW_BYTES,
                MAX_CHUNK_GZIP_BYTES,
            )
            if signature is not None:
                tick_key = (run_key, tick)
                if tick_key in context_by_tick and context_by_tick[tick_key] != signature:
                    raise ValueError("routes do not share one source context")
                context_by_tick[tick_key] = signature
            loaded[key] = (chunks, oversize, events)
        return loaded[key]

    def coverage(route: str, run_key: str, tick: datetime) -> set[int]:
        indices = set()
        for record in records_by_route_tick.get((route, run_key, tick), []):
            start = _integer(record.get("CHUNK_NO"), "CHUNK_NO")
            count = _integer(record.get("EVENT_COUNT"), "EVENT_COUNT", 1)
            indices.update(range(start, start + count))
        return indices

    for record in pending:
        route = record["ROUTE"]
        run_key = record["RUN_KEY"]
        tick = _utc(record["TICK_END_UTC"], source_ntz=True)
        as_of = _utc(record["AS_OF_TIMESTAMP"], source_ntz=True)
        allowlist_version = _integer(record.get("ALLOWLIST_VERSION"), "ALLOWLIST_VERSION", 1)
        config = _config_by_version(
            config_versions, route, _integer(record.get("CONFIG_VERSION"), "CONFIG_VERSION", 1), tick
        )
        retry_at = _utc(record["RETRY_AT_UTC"], source_ntz=True) if record.get("RETRY_AT_UTC") is not None else None
        if retry_at and retry_at > now:
            break
        chunks, oversize, events = load_route(route, run_key, tick, as_of)
        window = _window_start(now, config["window_seconds"])
        pending_budget_versions.setdefault((route, window), set()).add(config["config_version"])
        covered = coverage(route, run_key, tick)
        for too_large in oversize:
            if too_large["chunk_no"] not in covered:
                _decorate_chunk(too_large, config, allowlist_version, window, pending=True)
                outcomes.append(_record(too_large, "QUARANTINED_OVERSIZE", error_code="ROW_OVER_4MB"))
                alerts.append(_alert(too_large, "QUARANTINED_OVERSIZE"))
        chunk = pending_chunk(route, record, events, run_key, tick, as_of, MAX_ROW_RAW_BYTES)
        _decorate_chunk(chunk, config, allowlist_version, window, pending=True)
        chunk["attempt_count"] = _integer(record.get("ATTEMPT_COUNT", 0), "ATTEMPT_COUNT")
        if now - tick > LATE_AFTER:
            outcomes.append(_record(chunk, "QUARANTINED_LATE", error_code="TICK_OVER_50M"))
            alerts.append(_alert(chunk, "QUARANTINED_LATE"))
        else:
            candidates.append(chunk)

    if not future_retry:
        for tick_record in ticks:
            run_key, tick = tick_record["run_key"], tick_record["tick"]
            tick_key = (run_key, tick)
            existing_tick_rows = [
                record
                for (route_key, run_key_key, tick_key_row), records in records_by_route_tick.items()
                if run_key_key == run_key and tick_key_row == tick
                for record in records
            ]
            continuation = any(
                record.get("STATUS") in {"SENT", "PENDING", "RETRY_WAIT", "RESERVED"} for record in existing_tick_rows
            )
            if continuation:
                as_of = as_of_by_tick.get(tick_key)
                allowlist_version = allowlist_version_by_tick.get(tick_key)
                if as_of != tick_record["as_of"] or allowlist_version != tick_record["allowlist_version"]:
                    blocked_new = True
                    continue
            else:
                as_of = tick_record["as_of"]
                allowlist_version = tick_record["allowlist_version"]
            if not continuation and last_sent and tick <= last_sent["tick"]:
                blocked_new = True
                continue
            route_configs = {route: _config_for_tick(config_versions, route, tick) for route in ROUTE_ORDER}
            enabled_routes = {route for route, config in route_configs.items() if config["enabled"]}
            if not enabled_routes:
                continue
            if not continuation and last_sent:
                if (
                    allowlist_version != last_sent["allowlist_version"]
                    and tick_record["effective_from"] <= last_sent["tick"]
                ):
                    blocked_new = True
                    continue
                config_revision_blocks = False
                for route, config in route_configs.items():
                    if not config["enabled"]:
                        continue
                    prior_version = last_sent["config_versions"].get(route)
                    applicable_versions = [item for item in config_versions[route] if item["effective_from"] <= tick]
                    changed = (
                        config["config_version"] != prior_version
                        if prior_version is not None
                        else len(applicable_versions) > 1
                    )
                    if changed and config["effective_from"] <= last_sent["tick"]:
                        config_revision_blocks = True
                        break
                if config_revision_blocks:
                    blocked_new = True
                    continue
            version_conflict = any(
                not route_configs[record["ROUTE"]]["enabled"]
                or route_configs[record["ROUTE"]]["config_version"]
                != _integer(record.get("CONFIG_VERSION"), "CONFIG_VERSION", 1)
                for record in existing_tick_rows
            )
            if version_conflict:
                blocked_new = True
                continue
            if not ledger.claim_held(claim):
                return {"status": "claim_lost", "posted": 0, "sent": 0}
            for route in ROUTE_ORDER:
                config = route_configs[route]
                if not config["enabled"]:
                    continue
                window = _window_start(now, config["window_seconds"])
                pending_versions = pending_budget_versions.get((route, window), set())
                if any(version != config["config_version"] for version in pending_versions):
                    blocked_new = True
                    continue
                chunks, oversize, _ = load_route(route, run_key, tick, as_of)
                covered = coverage(route, run_key, tick)
                for too_large in oversize:
                    if too_large["chunk_no"] not in covered:
                        _decorate_chunk(too_large, config, allowlist_version, window)
                        outcomes.append(_record(too_large, "QUARANTINED_OVERSIZE", error_code="ROW_OVER_4MB"))
                        alerts.append(_alert(too_large, "QUARANTINED_OVERSIZE"))
                untracked = missing_chunks(chunks, covered)
                for chunk in untracked:
                    _decorate_chunk(chunk, config, allowlist_version, window)
                if now - tick > LATE_AFTER:
                    for chunk in untracked:
                        outcomes.append(_record(chunk, "QUARANTINED_LATE", error_code="TICK_OVER_50M"))
                        alerts.append(_alert(chunk, "QUARANTINED_LATE"))
                else:
                    candidates.extend(untracked)

    candidates = _ordered(candidates)
    window_keys = {(chunk["route"], chunk["window_start_utc"]) for chunk in candidates}
    configs_by_window = {}
    for chunk in candidates:
        window_key = (chunk["route"], chunk["window_start_utc"])
        config = chunk["config"]
        if window_key in configs_by_window and (
            configs_by_window[window_key]["config_version"] != config["config_version"]
            or configs_by_window[window_key]["window_seconds"] != config["window_seconds"]
        ):
            raise ValueError("one route/window contains multiple config versions")
        configs_by_window[window_key] = config
    windows = [{"route": route, "window_start_utc": _timestamp_text(window)} for route, window in sorted(window_keys)]
    used = initial_usage(ledger.usage(windows), configs_by_window, window_keys)
    selected = []
    budget_exhausted = False
    for chunk in candidates:
        route, window = chunk["route"], chunk["window_start_utc"]
        byte_count, request_count = used[(route, window)]
        config = chunk["config"]
        if byte_count + chunk["gzip_bytes"] > config["max_bytes"] or request_count + 1 > config["max_requests"]:
            budget_exhausted = True
            break
        used[(route, window)] = (byte_count + chunk["gzip_bytes"], request_count + 1)
        selected.append(chunk)
    reservation_rows = [
        {
            "route": chunk["route"],
            "run_key": chunk["run_key"],
            "tick_end_utc": _timestamp_text(chunk["tick_end_utc"]),
            "chunk_no": chunk["chunk_no"],
            "as_of_timestamp": _timestamp_text(chunk["as_of_timestamp"]),
            "window_start_utc": _timestamp_text(chunk["window_start_utc"]),
            "config_version": chunk["config_version"],
            "allowlist_version": chunk["allowlist_version"],
            "event_count": chunk["event_count"],
            "raw_bytes": chunk["raw_bytes"],
            "gzip_bytes": chunk["gzip_bytes"],
            "raw_sha256": chunk["raw_sha256"],
            "gzip_sha256": chunk["gzip_sha256"],
        }
        for chunk in selected
    ]
    if selected and not ledger.reserve(claim, CLAIM_LEASE_SECONDS, reservation_rows, usage_rows(selected)):
        return {"status": "claim_lost", "posted": 0, "sent": 0}

    posted = sent = 0
    retry_at_result = None
    stop_status = "budget_exhausted" if budget_exhausted else "sent"
    attempted = set()
    for chunk in selected:
        if not ledger.claim_held(claim):
            stop_status = "claim_lost"
            break
        elapsed = max(0, monotonic() - started)
        if elapsed >= WORK_CAP_SECONDS:
            stop_status = "yielded"
            break
        current_time = now + timedelta(seconds=elapsed)
        if current_time - chunk["tick_end_utc"] > LATE_AFTER:
            outcomes.append(_record(chunk, "QUARANTINED_LATE", error_code="TICK_OVER_50M"))
            alerts.append(_alert(chunk, "QUARANTINED_LATE"))
            continue
        response = transport.post(
            OBSERVE_HTTP_URL,
            data=chunk["gzip_body"],
            headers={"Content-Encoding": "gzip", "Content-Type": "application/x-ndjson"},
        )
        posted += 1
        key = (chunk["route"], chunk["run_key"], chunk["tick_end_utc"], chunk["chunk_no"])
        attempted.add(key)
        status, error = _response(response)
        if error is None and status is not None and 200 <= status < 300:
            sent += 1
            outcomes.append(_record(chunk, "SENT", attempted=True, http_status=status))
            continue
        if status == 413:
            if chunk["event_count"] > 1:
                rows = chunk["rows"]
                midpoint = len(rows) // 2
                first = _chunk(
                    chunk["route"], chunk["run_key"], chunk["tick_end_utc"], chunk["as_of_timestamp"], rows[:midpoint]
                )
                second = _chunk(
                    chunk["route"], chunk["run_key"], chunk["tick_end_utc"], chunk["as_of_timestamp"], rows[midpoint:]
                )
                for child in (first, second):
                    _decorate_chunk(child, chunk["config"], chunk["allowlist_version"], chunk["window_start_utc"])
                outcomes.extend(
                    [
                        _record(first, "PENDING", attempted=True, http_status=status, error_code="HTTP_413_SPLIT"),
                        _record(second, "PENDING", http_status=status, error_code="HTTP_413_SPLIT"),
                    ]
                )
                alerts.append(_alert(chunk, "HTTP_413_SPLIT", status))
                stop_status = "split_pending"
            else:
                outcomes.append(
                    _record(
                        chunk, "QUARANTINED_413", attempted=True, http_status=status, error_code="HTTP_413_SINGLE_ROW"
                    )
                )
                alerts.append(_alert(chunk, "QUARANTINED_413", status))
                stop_status = "quarantined"
            break
        if status == 429 or error is not None or (status is not None and 500 <= status < 600):
            current = now + timedelta(seconds=max(0, monotonic() - started))
            retry_at_result = _retry_at(response, current, int(chunk.get("attempt_count", 0)) + 1)
            code = error or ("HTTP_429" if status == 429 else "HTTP_5XX")
            outcomes.append(
                _record(
                    chunk, "RETRY_WAIT", attempted=True, retry_at=retry_at_result, http_status=status, error_code=code
                )
            )
            stop_status = "retry_scheduled"
            break
        outcomes.append(
            _record(chunk, "PERMANENT_FAILURE", attempted=True, http_status=status, error_code="HTTP_PERMANENT")
        )
        alerts.append(_alert(chunk, "PERMANENT_HTTP", status))
        stop_status = "permanent_failure"
        break

    for chunk in selected:
        key = (chunk["route"], chunk["run_key"], chunk["tick_end_utc"], chunk["chunk_no"])
        if key not in attempted and not any(
            item.get("route") == chunk["route"]
            and item.get("run_key") == chunk["run_key"]
            and item.get("tick_end_utc") == _timestamp_text(chunk["tick_end_utc"])
            and item.get("chunk_no") == chunk["chunk_no"]
            for item in outcomes
        ):
            outcomes.append(_record(chunk, "PENDING", attempted=False))
    unused = [
        chunk
        for chunk in selected
        if (chunk["route"], chunk["run_key"], chunk["tick_end_utc"], chunk["chunk_no"]) not in attempted
    ]
    if not ledger.claim_held(claim):
        return {"status": "claim_lost", "posted": posted, "sent": sent}
    if not ledger.finalize(claim, outcomes, alerts, usage_rows(unused)):
        return {"status": "state_unknown", "posted": posted, "sent": sent}
    if future_retry and stop_status == "sent":
        stop_status = "retry_wait"
    if posted == 0 and alerts and all(alert["alert_code"] == "QUARANTINED_LATE" for alert in alerts):
        stop_status = "quarantined_late"
    elif posted == 0 and alerts and stop_status == "sent":
        stop_status = "quarantined"
    elif blocked_new and posted == 0 and stop_status in {"sent", "budget_exhausted"}:
        stop_status = "blocked"
    elif posted == 0 and not candidates and not future_retry and not alerts:
        stop_status = "idle"
    return {"status": stop_status, "posted": posted, "sent": sent, "retry_at_utc": retry_at_result}


def run_send(sql_executor, transport, monotonic) -> dict[str, object]:
    try:
        return _run_send(sql_executor, transport, monotonic)
    except Exception:
        return {"status": "blocked", "posted": 0, "sent": 0, "error_code": "SEND_FAILED"}
