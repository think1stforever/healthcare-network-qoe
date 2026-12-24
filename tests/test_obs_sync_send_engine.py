from __future__ import annotations

import ast
import gzip
import hashlib
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
import requests

from observe_publish.contracts import ROUTES, build_event, canonical_json_bytes
from observe_publish.http_transport import HttpTransport
from observe_publish.send_engine import MAX_ROW_RAW_BYTES, run_send

TOKEN = "test-bearer-token-never-log"
URL = "https://000000000000.collect.observeinc.com/v1/http"
NOW = datetime(2026, 11, 24, 12, 0, tzinfo=timezone.utc)
ROUTES_IN_ORDER = tuple(ROUTES)
VIEWS = dict(
    zip(
        ROUTES_IN_ORDER,
        ("V_OBS_EXPORT_SITE_QOE", "V_OBS_EXPORT_COMPONENT_SCORE", "V_OBS_EXPORT_EDGE_SCORE", "V_OBS_EXPORT_PATH_SCORE"),
        strict=True,
    )
)


class Response:
    def __init__(self, status=200, headers=None):
        self.status_code = status
        self.headers = headers or {}


class FakeRequests:
    def __init__(self, responses=()):
        self.responses = list(responses)
        self.calls = []

    def post(self, url, *, data, headers, timeout, allow_redirects):
        self.calls.append(
            dict(url=url, data=data, headers=dict(headers), timeout=timeout, allow_redirects=allow_redirects)
        )
        if not self.responses:
            return Response()
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response


class Monotonic:
    def __init__(self, step=0):
        self.value = 0.0
        self.step = step

    def __call__(self):
        current = self.value
        self.value += self.step
        return current


class CannedSql:
    def __init__(
        self,
        *,
        now=NOW,
        ticks=(),
        source_rows=None,
        ledger_rows=(),
        usage_rows=(),
        claim_mode="acquired",
        caps=None,
        last_sent_tick=None,
        last_sent_rows=(),
        config_rows=None,
        claim_read_callback=None,
    ):
        self.now = now
        self.ticks = list(ticks)
        self.source_rows = source_rows or {}
        self.ledger_rows = list(ledger_rows)
        self.usage_rows = list(usage_rows)
        self.claim_mode = claim_mode
        self.caps = caps or {}
        self.last_sent_tick = last_sent_tick
        self.last_sent_rows = list(last_sent_rows)
        self.config_rows = None if config_rows is None else list(config_rows)
        self.claim_read_callback = claim_read_callback
        self.calls = []
        self.claim_id = "other-live-claim" if claim_mode == "live" else None
        self.claim_fence = 4

    def __call__(self, sql, params=()):
        params = tuple(params)
        self.calls.append((sql, params))
        upper = sql.upper()
        if upper == "SELECT CURRENT_TIMESTAMP() AS NOW_UTC":
            return [{"NOW_UTC": self.now}]
        if upper.startswith(("BEGIN", "COMMIT", "ROLLBACK")):
            return []
        if "UPDATE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_ROUTE_USAGE" in upper and "SET CLAIM_ID = ?" in upper:
            if self.claim_mode in {"acquired", "expired"}:
                self.claim_id = params[0]
                self.claim_fence += 1
            return []
        if "SELECT CLAIM_ID" in upper and "FROM NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_ROUTE_USAGE" in upper:
            if self.claim_read_callback:
                self.claim_read_callback()
            if self.claim_id is None:
                return []
            expires = self.now + timedelta(seconds=90 if self.claim_mode == "live" else 120)
            return [{"CLAIM_ID": self.claim_id, "CLAIM_FENCE": self.claim_fence, "CLAIM_EXPIRES_AT_UTC": expires}]
        if "FROM NETOPS_DB.TELEMETRY_STG.OBS_SYNC_ROUTE_CONFIG" in upper:
            if self.config_rows is not None:
                return self.config_rows
            return [self.config(route) for route in ROUTES_IN_ORDER]
        if "SELECT MAX(TICK_END_UTC) AS LAST_SENT_TICK_UTC" in upper:
            return [{"LAST_SENT_TICK_UTC": self.last_sent_tick}]
        if (
            "SELECT ROUTE, CONFIG_VERSION, ALLOWLIST_VERSION" in upper
            and "FROM NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_CHUNK_LEDGER" in upper
        ):
            return self.last_sent_rows
        if "FROM NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_CHUNK_LEDGER" in upper:
            return self.ledger_rows
        for route, view in VIEWS.items():
            if view in upper and len(params) >= 4:
                return self.source_rows.get((route, params[-2], params[-1]), [])
        if "FROM NETOPS_DB.TELEMETRY_STG.OBS_SYNC_RUN_ALLOWLIST" in upper:
            return self.ticks
        if "FROM NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_ROUTE_USAGE" in upper and "__SEND_CLAIM__" not in upper:
            return self.usage_rows
        return []

    def config(self, route):
        caps = self.caps.get(route, {})
        return {
            "ROUTE": route,
            "CONFIG_VERSION": 1,
            "EFFECTIVE_FROM_UTC": self.now - timedelta(days=1),
            "ENABLED": caps.get("enabled", True),
            "MAX_BYTES_PER_WINDOW": caps.get("bytes", 1_000_000_000),
            "MAX_REQUESTS_PER_WINDOW": caps.get("requests", 1000),
            "BUDGET_WINDOW_SECONDS": 3600,
        }

    @property
    def write_calls(self):
        return [
            (sql, params)
            for sql, params in self.calls
            if sql.lstrip().upper().startswith(("UPDATE", "MERGE", "INSERT", "DELETE"))
        ]

    @property
    def transaction_starts(self):
        return [sql for sql, _ in self.calls if sql.strip().upper().startswith("BEGIN")]


def make_tick(
    tick=NOW - timedelta(minutes=5), *, run_key="run-1", as_of=None, allowlist_version=1, effective_from=None
):
    return {
        "RUN_KEY": run_key,
        "TICK_END_UTC": tick,
        "AS_OF_TIMESTAMP": as_of or tick,
        "ALLOWLIST_VERSION": allowlist_version,
        "EFFECTIVE_FROM_UTC": effective_from or tick - timedelta(minutes=5),
        "IS_ACTIVE": True,
    }


def make_row(route, tick, index=0, *, run_key="run-1", overrides=None):
    row = {}
    fields = ROUTES[route].key_fields + ROUTES[route].context_fields + ROUTES[route].value_fields
    for field in fields:
        name = field.name
        if name == "run_key":
            value = run_key
        elif name == "tick_end_utc":
            value = tick
        elif name in {"incident_id", "definition_version", "parameter_version", "input_context_hash"}:
            value = {
                "incident_id": "incident-1",
                "definition_version": "definition-1",
                "parameter_version": "parameter-1",
                "input_context_hash": "context-1",
            }[name]
        elif field.nullable:
            value = None
        elif field.kind == "string":
            value = f"{name}-{index}"
        elif field.kind == "integer":
            value = index + 1
        elif field.kind == "number":
            value = index + 0.5
        elif field.kind == "boolean":
            value = True
        elif field.kind == "string_array":
            value = [f"item-{index}"]
        elif field.kind == "number_map":
            value = {f"key-{index}": index + 1}
        else:
            value = {f"key-{index}": f"value-{index}"}
        row[name] = value
    if route == "site_qoe":
        row["site_code"] = f"site-{index}"
    elif route == "component_score":
        row.update(site_code=None, component=f"component-{index}", source_series_id=f"series-{index}")
    elif route == "edge_score":
        row["edge_id"] = f"edge-{index}"
    else:
        row["path_id"] = f"path-{index}"
    row.update(overrides or {})
    return row


def make_source(tick, *, counts=None, run_key="run-1", overrides=None):
    counts = counts or {}
    return {
        (route, run_key, tick): [
            make_row(route, tick, index, run_key=run_key, overrides=(overrides or {}).get((route, index)))
            for index in range(counts.get(route, 1))
        ]
        for route in ROUTES_IN_ORDER
    }


def make_ledger_record(route, run_key, tick, row, chunk_no, status, window, *, attempt_count=1, retry_at=None):
    event = build_event(route, row)
    body = event.payload_bytes + b"\n"
    compressed = gzip.compress(body, compresslevel=6, mtime=0)
    record = {
        "ROUTE": route,
        "RUN_KEY": run_key,
        "TICK_END_UTC": tick,
        "CHUNK_NO": chunk_no,
        "AS_OF_TIMESTAMP": tick,
        "WINDOW_START_UTC": window,
        "CONFIG_VERSION": 1,
        "ALLOWLIST_VERSION": 1,
        "STATUS": status,
        "ATTEMPT_COUNT": attempt_count,
        "RETRY_AT_UTC": retry_at,
        "EVENT_COUNT": 1,
        "RAW_BYTES": len(body),
        "GZIP_BYTES": len(compressed),
        "RAW_SHA256": hashlib.sha256(body).hexdigest(),
        "GZIP_SHA256": hashlib.sha256(compressed).hexdigest(),
    }
    return record, body, compressed, event


def make_config(route, version, effective, *, enabled=True, requests=3):
    return {
        "ROUTE": route,
        "CONFIG_VERSION": version,
        "EFFECTIVE_FROM_UTC": effective,
        "ENABLED": enabled,
        "MAX_BYTES_PER_WINDOW": 1_000_000_000 if enabled else None,
        "MAX_REQUESTS_PER_WINDOW": requests if enabled else None,
        "BUDGET_WINDOW_SECONDS": 3600 if enabled else None,
    }


def invoke(sql, responses=(), *, monotonic=None, token=TOKEN):
    clock = monotonic or Monotonic()
    session = FakeRequests(responses)
    result = run_send(sql, HttpTransport(session.post, token), clock)
    return result, session, clock


def test_happy_path_posts_four_routes_tick_major_and_persists_sent():
    tick = NOW - timedelta(minutes=5)
    source = make_source(tick)
    for (route, _, _), rows in source.items():
        for row in rows:
            for field in ROUTES[route].value_fields:
                if field.kind in {"number_map", "string_map", "string_array"}:
                    row[field.name] = json.dumps(row[field.name], separators=(",", ":"))
    source["site_qoe", "run-1", tick][0]["component_scores"] = '{"exact":1.234567890123456789}'
    source["site_qoe", "run-1", tick][0]["site_state"] = '{"ordinary":"text"}'
    expected_row = make_row("site_qoe", tick)
    expected_row["component_scores"] = {"exact": Decimal("1.234567890123456789")}
    expected_row["site_state"] = '{"ordinary":"text"}'
    expected_event = build_event("site_qoe", expected_row)
    sql = CannedSql(ticks=[make_tick(tick)], source_rows=source)
    result, session, _ = invoke(sql)

    assert result["posted"] == result["sent"] == 4, (result, sql.claim_id, sql.calls[:6])
    assert [call["url"] for call in session.calls] == [URL] * 4
    bodies = [gzip.decompress(call["data"]) for call in session.calls]
    assert [body.split(b'"route":"')[1].split(b'"')[0].decode() for body in bodies] == list(ROUTES_IN_ORDER)
    assert bodies[0] == expected_event.payload_bytes + b"\n"
    for call, body in zip(session.calls, bodies, strict=True):
        assert call["headers"] == {
            "Authorization": f"Bearer {TOKEN}",
            "Content-Encoding": "gzip",
            "Content-Type": "application/x-ndjson",
        }
        assert body.endswith(b"\n")
        assert call["allow_redirects"] is False
    usage_sql, usage_params = next(
        (text, params)
        for text, params in sql.write_calls
        if "MERGE INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_ROUTE_USAGE" in text
    )
    usage_bind = json.loads(usage_params[0])
    assert usage_bind[0]["config_version"] == 1
    assert "F.VALUE:config_version::NUMBER CONFIG_VERSION" in usage_sql
    assert "F.VALUE:route::VARCHAR" in usage_sql
    assert "F.VALUE:ROUTE" not in usage_sql
    reserve_sql, reserve_params = next(
        (text, params)
        for text, params in sql.write_calls
        if "MERGE INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_CHUNK_LEDGER" in text and "F.VALUE:status::VARCHAR" not in text
    )
    reserve_bind = json.loads(reserve_params[0])
    assert reserve_bind[0]["run_key"] == "run-1"
    assert reserve_bind[0]["config_version"] == reserve_bind[0]["allowlist_version"] == 1
    assert "F.VALUE:run_key::VARCHAR" in reserve_sql
    final_sql, final_params = next(
        (text, params) for text, params in sql.write_calls if "F.VALUE:status::VARCHAR" in text
    )
    assert json.loads(final_params[0])[0]["status"] == "SENT"
    assert "F.VALUE:status::VARCHAR" in final_sql
    ddl = (
        Path(__file__).parents[1] / "db" / "observe_sync" / "V1.0.0__obs_sync_usage_and_chunk_ledger.sql"
    ).read_text()
    route_usage = ddl.split("CREATE TABLE IF NOT EXISTS NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_ROUTE_USAGE (", 1)[1].split(
        ");", 1
    )[0]
    chunk_ledger = ddl.split("CREATE TABLE IF NOT EXISTS NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_CHUNK_LEDGER (", 1)[1].split(
        ");", 1
    )[0]
    assert "CONFIG_VERSION NUMBER(18, 0)" in route_usage
    assert "CONFIG_VERSION NUMBER(18, 0) NOT NULL" in chunk_ledger
    assert "ALLOWLIST_VERSION NUMBER(18, 0) NOT NULL" in chunk_ledger
    assert len(sql.transaction_starts) == 3
    assert len(sql.write_calls) <= 8
    assert not any("OBS_SYNC_ROUTE_CONFIG" in statement.upper() for statement, _ in sql.write_calls)
    assert any("FROM NETOPS_DB.TELEMETRY_STG.OBS_SYNC_ROUTE_CONFIG" in statement.upper() for statement, _ in sql.calls)


def test_429_preserves_accepted_chunk_and_yields_before_new_ticks(monkeypatch):
    monkeypatch.setattr("observe_publish.send_engine.MAX_CHUNK_RAW_BYTES", 2500)
    old, new = NOW - timedelta(minutes=5), NOW
    source = make_source(
        old,
        counts={"site_qoe": 2},
        overrides={("site_qoe", 0): {"band_key": "a" * 1000}, ("site_qoe", 1): {"band_key": "b" * 1000}},
    )
    source.update(make_source(new, run_key="run-2"))
    sql = CannedSql(ticks=[make_tick(old), make_tick(new, run_key="run-2")], source_rows=source)
    result, session, _ = invoke(sql, [Response(), Response(429, {"Retry-After": "120"})])

    assert result["status"] == "retry_scheduled" and result["posted"] == 2
    assert len(session.calls) == 2
    assert result["retry_at_utc"] == NOW + timedelta(seconds=120)
    assert "RETRY_WAIT" in repr(sql.write_calls)
    assert all(b"run-2" not in gzip.decompress(call["data"]) for call in session.calls)

    site_rows = sorted(
        source[("site_qoe", "run-1", old)],
        key=lambda row: canonical_json_bytes(build_event("site_qoe", row).logical_key),
    )
    sent0, _, gzip0, _ = make_ledger_record("site_qoe", "run-1", old, site_rows[0], 0, "SENT", NOW)
    retry1, _, gzip1, event1 = make_ledger_record(
        "site_qoe", "run-1", old, site_rows[1], 1, "RETRY_WAIT", NOW, retry_at=NOW + timedelta(seconds=120)
    )
    old_usage = {
        "ROUTE": "site_qoe",
        "WINDOW_START_UTC": NOW,
        "GZIP_BYTES_RESERVED": len(gzip0) + len(gzip1),
        "REQUESTS_RESERVED": 2,
        "CONFIG_VERSION": 1,
        "BUDGET_WINDOW_SECONDS": 3600,
    }
    drain_sql = CannedSql(
        now=NOW + timedelta(minutes=3),
        ticks=[make_tick(old), make_tick(new, run_key="run-2")],
        source_rows=source,
        ledger_rows=[sent0, retry1],
        usage_rows=[old_usage],
        last_sent_tick=old,
        last_sent_rows=[sent0],
    )
    drained, drain_session, _ = invoke(drain_sql)
    assert drained["posted"] == len(drain_session.calls) == 8, (
        drained,
        [json.loads(gzip.decompress(call["data"])) for call in drain_session.calls],
    )
    events = [json.loads(gzip.decompress(call["data"])) for call in drain_session.calls]
    event_ids = [event["event_id"] for event in events]
    assert events[0]["event_id"] == event1.event_id
    assert event_ids.count(event1.event_id) == 1
    assert event_ids.count(build_event("site_qoe", site_rows[0]).event_id) == 0
    assert [
        next(item["value"] for item in event["logical_key"] if item["field"] == "run_key") for event in events[:4]
    ] == ["run-1"] * 4
    assert [
        next(item["value"] for item in event["logical_key"] if item["field"] == "run_key") for event in events[4:]
    ] == ["run-2"] * 4


def test_retry_after_is_honored_without_sleeping():
    tick = NOW - timedelta(minutes=5)
    result, session, _ = invoke(
        CannedSql(ticks=[make_tick(tick)], source_rows=make_source(tick)), [Response(429, {"Retry-After": "900"})]
    )
    assert result["retry_at_utc"] == NOW + timedelta(seconds=900)
    assert result["posted"] == 1 and len(session.calls) == 1


@pytest.mark.parametrize("response", [Response(503), requests.Timeout("socket timeout")])
def test_server_error_and_timeout_schedule_retry(response):
    tick = NOW - timedelta(minutes=5)
    sql = CannedSql(ticks=[make_tick(tick)], source_rows=make_source(tick))
    result, session, _ = invoke(sql, [response])
    assert result["status"] == "retry_scheduled" and result["posted"] == len(session.calls) == 1
    assert "RETRY_WAIT" in repr(sql.write_calls)


@pytest.mark.parametrize("status", [400, 401, 403, 302])
def test_permanent_http_responses_stop_without_retry(status):
    tick = NOW - timedelta(minutes=5)
    sql = CannedSql(ticks=[make_tick(tick)], source_rows=make_source(tick))
    result, session, _ = invoke(sql, [Response(status, {"Location": "https://elsewhere.invalid/"})])
    assert result["status"] == "permanent_failure" and result["posted"] == len(session.calls) == 1
    assert "RETRY_WAIT" not in repr([params for _, params in sql.write_calls])


def test_413_splits_a_multirow_chunk_for_the_next_run():
    tick = NOW - timedelta(minutes=5)
    sql = CannedSql(ticks=[make_tick(tick)], source_rows=make_source(tick, counts={"site_qoe": 2}))
    result, session, _ = invoke(sql, [Response(413)])
    assert result["status"] == "split_pending" and result["posted"] == len(session.calls) == 1
    assert "PENDING" in repr(sql.write_calls)
    assert "HTTP_413_SPLIT" in repr(sql.write_calls)


def test_413_single_row_is_quarantined_and_alerted():
    tick = NOW - timedelta(minutes=5)
    sql = CannedSql(ticks=[make_tick(tick)], source_rows=make_source(tick))
    result, session, _ = invoke(sql, [Response(413)])
    assert result["status"] == "quarantined" and result["posted"] == len(session.calls) == 1
    assert "QUARANTINED_413" in repr(sql.write_calls)
    alert_sql, alert_params = next(
        (text, params)
        for text, params in sql.write_calls
        if "INSERT INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_PUBLISH_ALERT" in text
    )
    assert json.loads(alert_params[0])[0]["alert_code"] == "QUARANTINED_413"
    assert "F.VALUE:alert_code::VARCHAR" in alert_sql and "F.VALUE:route::VARCHAR" in alert_sql


def test_row_over_four_megabytes_is_quarantined_without_post():
    tick = NOW - timedelta(minutes=5)
    source = make_source(tick, overrides={("site_qoe", 0): {"band_key": "x" * (MAX_ROW_RAW_BYTES + 1)}})
    sql = CannedSql(ticks=[make_tick(tick)], source_rows=source)
    result, session, _ = invoke(sql)
    assert result["posted"] == 3 and len(session.calls) == 3
    assert "QUARANTINED_OVERSIZE" in repr(sql.write_calls)
    assert any("OBS_SYNC_PUBLISH_ALERT" in text.upper() for text, _ in sql.write_calls)


def test_more_than_fifty_minutes_late_is_quarantined_and_never_posted():
    tick = NOW - timedelta(minutes=50)
    clock = Monotonic()
    claim_reads = iter((0, 0, 0, 2))
    sql = CannedSql(
        ticks=[make_tick(tick)],
        source_rows=make_source(tick),
        claim_read_callback=lambda: setattr(clock, "value", clock.value + next(claim_reads, 0)),
    )
    result, session, _ = invoke(sql, monotonic=clock)
    assert result["status"] == "quarantined_late" and result["posted"] == 0
    assert session.calls == [] and "QUARANTINED_LATE" in repr(sql.write_calls)


def test_retry_reservation_counts_against_route_budget_and_stops_cleanly(monkeypatch):
    monkeypatch.setattr("observe_publish.send_engine.MAX_CHUNK_RAW_BYTES", 2500)
    tick = NOW + timedelta(minutes=50)
    rollover = NOW + timedelta(hours=1)
    next_tick = rollover + timedelta(minutes=5)
    source = make_source(
        tick,
        counts={"site_qoe": 3},
        overrides={("site_qoe", i): {"band_key": chr(97 + i) * 1000} for i in range(3)},
    )
    source.update(make_source(tick, run_key="run-2"))
    source.update(make_source(next_tick, run_key="run-3"))
    site_rows = sorted(
        source[("site_qoe", "run-1", tick)],
        key=lambda row: canonical_json_bytes(build_event("site_qoe", row).logical_key),
    )
    sent0, _, gzip0, _ = make_ledger_record("site_qoe", "run-1", tick, site_rows[0], 0, "SENT", NOW)
    retry1, body1, gzip1, _ = make_ledger_record(
        "site_qoe",
        "run-1",
        tick,
        site_rows[1],
        1,
        "RETRY_WAIT",
        NOW,
        attempt_count=1,
        retry_at=tick - timedelta(seconds=1),
    )
    sent2, body2, gzip2, _ = make_ledger_record("site_qoe", "run-1", tick, site_rows[2], 2, "SENT", rollover)
    retry1_sent = {**retry1, "STATUS": "SENT", "ATTEMPT_COUNT": 2, "WINDOW_START_UTC": NOW}
    old_usage = {
        "ROUTE": "site_qoe",
        "WINDOW_START_UTC": NOW,
        "GZIP_BYTES_RESERVED": sent0["GZIP_BYTES"] + retry1["GZIP_BYTES"],
        "REQUESTS_RESERVED": 2,
        "CONFIG_VERSION": 1,
        "BUDGET_WINDOW_SECONDS": 3600,
    }
    new_usage = {
        "ROUTE": "site_qoe",
        "WINDOW_START_UTC": rollover,
        "GZIP_BYTES_RESERVED": len(gzip2),
        "REQUESTS_RESERVED": 1,
        "CONFIG_VERSION": 1,
        "BUDGET_WINDOW_SECONDS": 3600,
    }
    config_rows = [
        make_config("site_qoe", 1, tick - timedelta(minutes=5), requests=3),
        make_config("site_qoe", 2, rollover, requests=3),
    ]
    first_sql = CannedSql(
        now=tick,
        ticks=[make_tick(tick)],
        source_rows=source,
        ledger_rows=[sent0, retry1],
        usage_rows=[old_usage],
        last_sent_tick=tick,
        last_sent_rows=[sent0],
        config_rows=config_rows,
    )
    first_result, first_session, _ = invoke(first_sql)
    assert first_result["status"] == "budget_exhausted" and first_result["posted"] == 1
    assert gzip.decompress(first_session.calls[0]["data"]) == body1
    first_reservation = next(
        json.loads(params[0])
        for text, params in first_sql.write_calls
        if "MERGE INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_ROUTE_USAGE" in text and params and '"requests":1' in params[0]
    )
    assert old_usage["REQUESTS_RESERVED"] == 2
    assert first_reservation[0]["window_start_utc"].startswith("2026-11-24T12:00:00")

    second_sql = CannedSql(
        now=rollover,
        ticks=[make_tick(tick)],
        source_rows=source,
        ledger_rows=[sent0, retry1_sent],
        usage_rows=[],
        last_sent_tick=tick,
        last_sent_rows=[sent0, retry1_sent],
        config_rows=config_rows,
    )
    second_result, second_session, _ = invoke(second_sql)
    assert second_result["status"] == "sent" and second_result["posted"] == 1
    assert gzip.decompress(second_session.calls[0]["data"]) == body2
    second_reservation = next(
        json.loads(params[0])
        for text, params in second_sql.write_calls
        if "MERGE INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_ROUTE_USAGE" in text and params and '"requests":1' in params[0]
    )
    assert second_reservation[0]["window_start_utc"].startswith("2026-11-24T13:00:00")
    chunk_reserve = next(
        json.loads(params[0])
        for statement, params in second_sql.write_calls
        if "MERGE INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_CHUNK_LEDGER" in statement
        and "F.VALUE:status::VARCHAR" not in statement
    )
    assert {row["chunk_no"] for row in chunk_reserve} == {2}
    assert all(row["as_of_timestamp"].startswith("2026-11-24T12:50:00") for row in chunk_reserve)
    remaining = chunk_reserve[0]
    assert remaining["raw_sha256"] == sent2["RAW_SHA256"]
    assert remaining["gzip_sha256"] == sent2["GZIP_SHA256"]
    assert "2026-11-24T12:00:00" not in repr(second_sql.write_calls)
    assert "GZIP_BYTES_RESERVED = T.GZIP_BYTES_RESERVED + S.GZIP_BYTES" in repr(second_sql.write_calls)

    last_sent_rows = [sent0, retry1_sent, sent2]
    third_sql = CannedSql(
        now=next_tick,
        ticks=[
            make_tick(tick, run_key="run-2"),
            make_tick(next_tick, run_key="run-3", allowlist_version=2, effective_from=rollover),
        ],
        source_rows=source,
        ledger_rows=last_sent_rows,
        usage_rows=[new_usage],
        last_sent_tick=tick,
        last_sent_rows=last_sent_rows,
        config_rows=config_rows,
    )
    third_result, third_session, _ = invoke(third_sql)
    assert third_result["status"] == "sent" and third_result["posted"] == 1
    third_event = json.loads(gzip.decompress(third_session.calls[0]["data"]))
    assert any(item["field"] == "run_key" and item["value"] == "run-3" for item in third_event["logical_key"])
    assert b"run-2" not in gzip.decompress(third_session.calls[0]["data"])
    third_reservation = next(
        json.loads(params[0])
        for text, params in third_sql.write_calls
        if "MERGE INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_ROUTE_USAGE" in text and params and '"requests":1' in params[0]
    )
    assert third_reservation[0]["config_version"] == 2
    assert third_reservation[0]["window_start_utc"].startswith("2026-11-24T13:00:00")

    tied_configs = [*config_rows, make_config("site_qoe", 3, rollover, requests=3)]
    tie_sql = CannedSql(
        now=next_tick,
        ticks=[make_tick(next_tick, run_key="run-4", allowlist_version=2, effective_from=rollover)],
        source_rows=source,
        ledger_rows=last_sent_rows,
        last_sent_tick=tick,
        last_sent_rows=last_sent_rows,
        config_rows=tied_configs,
    )
    tie_result, tie_session, _ = invoke(tie_sql)
    assert tie_result["status"] == "blocked" and tie_session.calls == []

    duplicate_tick_sql = CannedSql(
        now=next_tick,
        ticks=[
            make_tick(next_tick, run_key="run-4", allowlist_version=2, effective_from=rollover),
            make_tick(next_tick, run_key="run-5", allowlist_version=2, effective_from=rollover),
        ],
        source_rows=source,
        ledger_rows=last_sent_rows,
        last_sent_tick=tick,
        last_sent_rows=last_sent_rows,
        config_rows=config_rows,
    )
    duplicate_result, duplicate_session, _ = invoke(duplicate_tick_sql)
    assert duplicate_result["status"] == "blocked" and duplicate_session.calls == []


def test_sender_reads_but_never_mutates_route_config():
    tick = NOW - timedelta(minutes=5)
    sql = CannedSql(ticks=[make_tick(tick)], source_rows=make_source(tick))
    invoke(sql)
    assert not any("OBS_SYNC_ROUTE_CONFIG" in text.upper() for text, _ in sql.write_calls)
    assert any("FROM NETOPS_DB.TELEMETRY_STG.OBS_SYNC_ROUTE_CONFIG" in text.upper() for text, _ in sql.calls)


def test_live_claim_makes_competing_sender_exit_without_post():
    tick = NOW - timedelta(minutes=5)
    sql = CannedSql(ticks=[make_tick(tick)], source_rows=make_source(tick), claim_mode="live")
    result, session, _ = invoke(sql)
    assert result["status"] == "claim_unavailable" and result["posted"] == 0 and session.calls == []


def test_expired_claim_can_be_reclaimed():
    tick = NOW - timedelta(minutes=5)
    sql = CannedSql(ticks=[make_tick(tick)], source_rows=make_source(tick), claim_mode="expired")
    result, session, _ = invoke(sql)
    assert result["posted"] == 4 and len(session.calls) == 4
    claim_sql = next(
        text for text, _ in sql.calls if "UPDATE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_ROUTE_USAGE" in text.upper()
    )
    assert "CLAIM_EXPIRES_AT_UTC <= CURRENT_TIMESTAMP()" in claim_sql.upper()


def test_control_dml_is_batched_not_one_statement_per_post():
    tick = NOW - timedelta(minutes=5)
    sql = CannedSql(ticks=[make_tick(tick)], source_rows=make_source(tick))
    result, session, _ = invoke(sql)
    assert result["posted"] == 4 and len(session.calls) == 4
    assert len(sql.transaction_starts) == 3 and len(sql.write_calls) <= 8


def test_work_cap_yields_before_an_extra_request():
    tick = NOW - timedelta(minutes=5)
    clock = Monotonic()
    claim_reads = iter((0, 0, 0, 46))
    sql = CannedSql(
        ticks=[make_tick(tick)],
        source_rows=make_source(tick, counts={"site_qoe": 2}),
        claim_read_callback=lambda: setattr(clock, "value", clock.value + next(claim_reads, 0)),
    )
    result, session, _ = invoke(sql, monotonic=clock)
    assert result["status"] == "yielded" and result["posted"] == len(session.calls) == 0


def test_secret_is_not_exposed_and_no_inbound_client_import():
    tick = NOW - timedelta(minutes=5)
    sql = CannedSql(ticks=[make_tick(tick)], source_rows=make_source(tick))
    result, session, _ = invoke(sql, [requests.ConnectionError(f"Bearer {TOKEN}")])
    assert TOKEN not in repr(result) + repr(sql.calls)
    assert session.calls[0]["headers"]["Authorization"] == f"Bearer {TOKEN}"
    package = Path(__file__).parents[1] / "observe_publish"
    for module_name in ("send_engine", "sf_ledger", "http_transport", "runner"):
        tree = ast.parse((package / f"{module_name}.py").read_text())
        for node in ast.walk(tree):
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                names = [alias.name for alias in node.names]
                if isinstance(node, ast.ImportFrom):
                    names.append(node.module or "")
                assert "observe_ingest.client" not in names
                assert "ObserveClient" not in names


def test_two_ticks_are_sent_in_tick_major_route_order():
    first, second = NOW - timedelta(minutes=10), NOW - timedelta(minutes=5)
    source = make_source(first, run_key="run-1")
    source.update(make_source(second, run_key="run-2"))
    ticks = [make_tick(first, run_key="run-1"), make_tick(second, run_key="run-2")]
    result, session, _ = invoke(CannedSql(ticks=ticks, source_rows=source))
    assert result["posted"] == 8
    bodies = [gzip.decompress(call["data"]).decode() for call in session.calls]
    routes = [body.split('"route":"')[1].split('"')[0] for body in bodies]
    ticks_in_body = [body.split('"tick_end_utc":"')[1].split('"')[0] for body in bodies]
    assert routes == list(ROUTES_IN_ORDER) * 2
    assert ticks_in_body[:4] == [ticks_in_body[0]] * 4 and ticks_in_body[4:] == [ticks_in_body[4]] * 4
    assert ticks_in_body[0] < ticks_in_body[4]


def test_source_rows_time_travels_view_only_and_checks_current_allowlist():
    tick = NOW - timedelta(minutes=5)
    as_of = tick + timedelta(seconds=5)
    sql = CannedSql(ticks=[make_tick(tick, as_of=as_of)], source_rows=make_source(tick))
    result, _session, _ = invoke(sql)
    assert result["posted"] == 4
    view_queries = [query for query, _params in sql.calls if "AT(TIMESTAMP => ?) AS V" in query]
    assert len(view_queries) == 4
    for query in view_queries:
        assert "WHERE EXISTS (SELECT 1 FROM NETOPS_DB.TELEMETRY_STG.OBS_SYNC_RUN_ALLOWLIST AS A" in query
        assert "A.IS_ACTIVE = TRUE AND A.EFFECTIVE_FROM_UTC <= CURRENT_TIMESTAMP()" in query
        assert "AT(TIMESTAMP => ?) AS V" in query
        assert "OBS_SYNC_RUN_ALLOWLIST AT(" not in query
