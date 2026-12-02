import importlib.util
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest


def load_notebook():
    path = Path(__file__).parents[2] / "notebooks" / "observe_ingest.py"
    spec = importlib.util.spec_from_file_location("live_test_notebook", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ContextSession:
    def __init__(self, database="HEALTH_OPS_DB", schema="STG_OBSERVE", warehouse="HEALTH_OPS_WH_S"):
        self.context = (database, schema, warehouse)
        self.calls = []

    def sql(self, sql):
        self.calls.append(sql)
        values = (*self.context, "test-session") if "CURRENT_SESSION()" in sql else self.context
        return SimpleNamespace(collect=lambda: [values])


def params():
    return {
        "INGEST_MODE": "live", "HEALTH_CHECK_ONLY": "false", "LIVE_CONFIG": "{}",
        "OBSERVE_BASE_URL": "https://000000000000.observeinc.com",
        "OBSERVE_CUSTOMER_ID": "000000000000",
    }


@pytest.mark.parametrize("database,schema,warehouse", [
    ("HEALTH_OPS_DB_PROD", "STG_OBSERVE", "HEALTH_OPS_WH_S"),
    ("HEALTH_OPS_DB", "PUBLIC", "HEALTH_OPS_WH_S"),
    ("HEALTH_OPS_DB", "STG_OBSERVE", "OTHER"),
])
def test_main_live_guards_actual_context_before_credentials(monkeypatch, capsys, database, schema, warehouse):
    nb = load_notebook()
    session = ContextSession(database, schema, warehouse)
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": session, "params": params()})
    monkeypatch.setattr(nb, "read_cred", lambda *_: pytest.fail("must guard before token read"))
    assert nb.main() == 2
    assert len(session.calls) == 1
    assert "CURRENT_DATABASE()" in session.calls[0]
    assert "live configuration rejected" in capsys.readouterr().err


def test_main_live_rejects_tenant_before_context_or_secret(monkeypatch, capsys):
    nb = load_notebook()
    p = params()
    p["OBSERVE_CUSTOMER_ID"] = "wrong"
    session = ContextSession()
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": session, "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda *_: pytest.fail("secret read"))
    assert nb.main() == 2
    assert session.calls == []
    assert "live configuration rejected" in capsys.readouterr().err


def test_main_live_dispatches_injected_live_runner_without_historical_pipeline(monkeypatch):
    nb = load_notebook()
    session = ContextSession()
    config = SimpleNamespace(export_row_limit=12, route_id="41000003")
    calls = []
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": session, "params": params()})
    monkeypatch.setattr(nb, "parse_live_config", lambda value: config)
    monkeypatch.setattr(nb, "read_cred", lambda *_: ("test-token", None))
    monkeypatch.setattr(nb, "ObserveClient", lambda **kw: calls.append(kw) or object())
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda _: object())
    monkeypatch.setattr(nb, "run_live_mode", lambda **kw: calls.append(kw) or SimpleNamespace(
        outcomes=(), frontier_after=datetime(2026, 11, 18, tzinfo=timezone.utc),
        eligible_end=datetime(2026, 11, 18, tzinfo=timezone.utc), cycle_id="cycle",
    ))
    monkeypatch.setattr(nb, "run", lambda **_: pytest.fail("historical pipeline dispatch"))
    assert nb.main() == 0
    assert calls[0]["max_window_split_depth"] == 0
    assert calls[0]["row_count"] == 12
    assert calls[1]["config"] is config
    assert calls[1]["snowflake_session_id"] == "test-session"
    assert len(session.calls) == 1


def test_notebook_param_alias_accepts_live_config():
    nb = load_notebook()
    result = nb._execute_notebook_params(["ingest_mode=live", "live_config={}"])
    assert result == {"INGEST_MODE": "live", "LIVE_CONFIG": "{}"}


def test_sql_fetch_all_uses_existing_bound_query_adapter():
    nb = load_notebook()
    ex = nb._SnowparkSqlExecutor(object())
    ex.query = lambda sql, values: [{"value": values["value"]}]
    assert ex.fetch_all("SELECT %(value)s", {"value": "safe'"}) == [{"value": "safe'"}]


def valid_config():
    return {
        "route_id": "41000003", "bootstrap_start": "2026-11-18T00:00:00Z",
        "processing_delay_seconds": 300, "repair_horizon_seconds": 600,
        "max_catchup_buckets": 2, "max_repair_buckets": 2,
        "scheduler_owner": "manual-approved-owner", "export_row_limit": 1000,
        "scope_snapshot": {
            "snapshot_id": "reviewed-observe-snapshot", "captured_at_utc": "2026-11-18T00:00:00Z",
            "observe_tenant_id": "000000000000", "sites": [], "explicit_mappings": [],
            "sources": [{"domain": "wireless", "native_id": "uuid-1", "wireless_uuid": "uuid-1",
                         "source_site_code": None, "catalog_present": True, "reporting_present": False}],
        },
    }


def test_live_config_requires_explicit_values_and_preserves_unresolved_native_scope():
    from observe_ingest.live_notebook import parse_live_config

    raw = valid_config()
    config = parse_live_config(json.dumps(raw))
    assert config.native_ids == ("uuid-1",)
    assert len(config.scope.resolutions) == 1
    assert config.scope.resolutions[0].canonical_site_id is None
    assert config.scope.resolutions[0].source.catalog_present
    for key in raw:
        missing = dict(raw)
        missing.pop(key)
        with pytest.raises(ValueError):
            parse_live_config(json.dumps(missing))


@pytest.mark.parametrize("mutation", [
    lambda p: p.update(route_id="unknown"),
    lambda p: p.update(processing_delay_seconds=-1),
    lambda p: p.update(repair_horizon_seconds=301),
    lambda p: p.update(max_catchup_buckets=True),
    lambda p: p.update(max_repair_buckets=1),
    lambda p: p.update(bootstrap_start="2026-11-18T00:00:01Z"),
    lambda p: p.update(opal="filter true"),
    lambda p: p["scope_snapshot"].update(sources=[]),
    lambda p: p["scope_snapshot"].update(observe_tenant_id="other"),
    lambda p: p["scope_snapshot"]["sources"][0].update(wireless_uuid="mismatch"),
    lambda p: p["scope_snapshot"]["sources"][0].update(catalog_present=False),
    lambda p: p["scope_snapshot"]["sources"][0].update(native_id='evil" or true'),
])
def test_live_config_rejects_unknown_scope_or_unsafe_defaults(mutation):
    from observe_ingest.live_notebook import parse_live_config

    raw = valid_config()
    mutation(raw)
    with pytest.raises(ValueError):
        parse_live_config(json.dumps(raw))


def test_live_scope_snapshot_refresh_keeps_raw_progress_identity_and_retains_provenance():
    from observe_ingest.live_notebook import parse_live_config

    raw = valid_config()
    first = parse_live_config(json.dumps(raw))
    raw["scope_snapshot"]["snapshot_id"] = "new-reviewed-snapshot"
    second = parse_live_config(json.dumps(raw))
    assert first.manifest.scope_hash == second.manifest.scope_hash
    assert first.manifest.version == second.manifest.version
    assert first.snapshot_id != second.snapshot_id
    assert "uuid-1" in first.manifest.approved_filter
    assert "site_code =" not in first.manifest.approved_filter


def test_live_sql_adapter_qualifies_only_generated_schema_names_and_keeps_binds():
    from observe_ingest.live_notebook import LiveSqlExecutor

    calls = []
    delegate = SimpleNamespace(execute=lambda sql, p: calls.append((sql, p)) or 1,
                               fetch_all=lambda sql, p: calls.append((sql, p)) or [])
    executor = LiveSqlExecutor(delegate)
    values = {"x": "STG_OBSERVE.secret"}
    executor.execute("INSERT INTO STG_OBSERVE.OBSERVE_RAW_LANDING SELECT %(x)s", values)
    executor.fetch_all("SELECT * FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_PROGRESS", {})
    assert calls == [
        ("INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_RAW_LANDING SELECT %(x)s", values),
        ("SELECT * FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_PROGRESS", {}),
    ]


def live_row(config, payload=None):
    from observe_ingest.hashing import (
        build_context_hash,
        build_landing_key,
        payload_hash,
        schema_descriptor,
        schema_hash,
    )
    from observe_ingest.live_notebook import WIRELESS_FIELDS
    from observe_ingest.live_runtime import BucketWork, ProgressIdentity
    from observe_ingest.types import LandingRow, Window

    window = Window(config.bootstrap_start, config.bootstrap_start.replace(minute=5))
    work = BucketWork(ProgressIdentity(config.route_id, config.manifest.scope_hash, config.manifest.version),
                      "cycle", "run", window, window, "forward")
    raw = dict.fromkeys(WIRELESS_FIELDS)
    raw.update(poll_time="2026-11-18T00:01:00Z", site_id="uuid-1", issue_count=1)
    if payload:
        raw.update(payload)
    line = json.dumps(raw)
    digest = payload_hash(line.encode())
    context = build_context_hash(source_dataset_id=config.route_id, route_id=config.route_id,
                                 manifest_version=config.manifest.version, incident_id=None,
                                 window=window, scope_hash=config.manifest.scope_hash)
    row = LandingRow(
        run_id="run", source_dataset_id=config.route_id, source_dataset_label=None,
        landing_key=build_landing_key(source_dataset_id=config.route_id, route_id=config.route_id,
                                     manifest_version=config.manifest.version, incident_id=None,
                                     window=window, scope_hash=config.manifest.scope_hash, payload_hash=digest),
        source_event_time=datetime(2026, 11, 18, 0, 1, tzinfo=timezone.utc), source_event_time_status="parsed",
        retrieval_time=window.end, request_window_start=window.start, request_window_end=window.end,
        page_index=0, cursor=None, payload_hash=digest, schema_hash=schema_hash(schema_descriptor(raw)),
        manifest_version=config.manifest.version, route_id=config.route_id, raw_payload=raw,
        scope_hash=config.manifest.scope_hash, scope_version=config.manifest.scope_version,
        scope_kind=config.manifest.scope_kind, context_hash=context,
    )
    return row, work, line


@pytest.mark.parametrize("payload", [{"site_id": "unknown"}, {"issue_count": True}, {"issue_count": 1.5},
                                    {"client_health_pct": float("nan")}, {"site_code": 123}, {"user": "forbidden"}])
def test_live_row_rejects_bad_native_identity_types_and_unapproved_fields(payload):
    from observe_ingest.live_notebook import parse_live_config, validate_live_row

    config = parse_live_config(json.dumps(valid_config()))
    row, work, _ = live_row(config, payload)
    with pytest.raises(ValueError):
        validate_live_row(row, config, work)


def test_live_row_checks_source_route_and_half_open_time():
    from dataclasses import replace

    from observe_ingest.live_notebook import parse_live_config, validate_live_row

    config = parse_live_config(json.dumps(valid_config()))
    row, work, _ = live_row(config)
    validate_live_row(row, config, work)
    for changed in [replace(row, source_dataset_id="other"), replace(row, source_event_time=work.source_window.end),
                    replace(row, source_event_time_status="missing"), replace(row, source_event_time=None)]:
        with pytest.raises(ValueError):
            validate_live_row(changed, config, work)


def test_native_source_event_key_preserves_nanoseconds_and_not_payload_revision():
    from observe_ingest.live_notebook import parse_live_config, source_event_key

    config = parse_live_config(json.dumps(valid_config()))
    base, _, _ = live_row(config, {"poll_time": "1794960060000000001"})
    same, _, _ = live_row(config, {"poll_time": "2026-11-18T00:01:00.000000001Z", "issue_count": 99})
    different, _, _ = live_row(config, {"poll_time": "1794960060000000002"})
    assert source_event_key(base) == source_event_key(same)
    assert source_event_key(base) != source_event_key(different)


@pytest.mark.parametrize("time", ["bad", "2026-11-18T00:01:00", "2026-11-18T00:01:00.1234567890Z", 123])
def test_native_source_event_key_rejects_invalid_timestamp(time):
    from observe_ingest.live_notebook import parse_live_config, source_event_key

    config = parse_live_config(json.dumps(valid_config()))
    row, _, _ = live_row(config, {"poll_time": time})
    with pytest.raises(ValueError):
        source_event_key(row)


class IngestionSql:
    def __init__(self):
        from tests.unit.test_live_landing import Sql

        self.receipt_sql = Sql()
        self.receipt_sql.runs = []
        self.receipt_sql.raw = []
        self.receipt_sql.attempts = []
        self.stage = []
        self.progress = {}
        self.calls = []

    def _identity(self, params):
        return tuple(params.get(field) for field in ("route_id", "scope_hash", "manifest_version", "mode"))

    def _matches_identity(self, row, params):
        return all(row.get(field) == params.get(field)
                   for field in ("route_id", "scope_hash", "manifest_version", "mode"))

    def _find_attempt(self, params):
        target = params.get("reused_attempt_id", params.get("attempt_id"))
        for attempt in self.receipt_sql.attempts:
            if self._matches_identity(attempt, params) and attempt.get("attempt_id") == target:
                if "reused_attempt_id" in params or attempt.get("cycle_id") == params.get("cycle_id"):
                    return attempt
        return None

    def execute(self, sql, p):
        self.calls.append((sql, p))
        identity = self._identity(p)
        if sql in {"BEGIN", "BEGIN TRANSACTION", "COMMIT", "ROLLBACK"}:
            return 0
        if sql.startswith("INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_PROGRESS"):
            self.progress[identity] = {
                "bootstrap_start_utc": p["bootstrap_start"], "frontier_utc": p["bootstrap_start"],
                "scheduler_owner": p["scheduler_owner"], "active_cycle_id": None,
            }
        elif sql.startswith("UPDATE HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_PROGRESS"):
            if "frontier_before" in p:
                self.progress[identity]["frontier_utc"] = p["bucket_end"]
            elif "active_cycle_id = NULL" in sql:
                self.progress[identity]["active_cycle_id"] = None
            else:
                self.progress[identity]["active_cycle_id"] = p["cycle_id"]
        elif sql.startswith("INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_ATTEMPT"):
            attempt = {field: p[field] for field in (
                "route_id", "scope_hash", "manifest_version", "mode", "cycle_id", "attempt_id", "kind",
            )}
            attempt.update(
                bucket_start_utc=p["bucket_start"], bucket_end_utc=p["bucket_end"],
                source_start_utc=p["source_start"], source_end_utc=p["source_end"],
                status="failed" if "'failed'" in sql else "started", started_at_utc=datetime.now(timezone.utc),
                completed_at_utc=datetime.now(timezone.utc) if "'failed'" in sql else None,
                ingest_run_id=None, row_count=None, row_set_hash=None, source_request_started_at_utc=None,
            )
            self.receipt_sql.attempts.append(attempt)
        elif sql.startswith("UPDATE HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_ATTEMPT"):
            if "source_request_started_at_utc =" in sql:
                attempt = self._find_attempt(p)
                if (attempt is None or attempt["status"] != "started"
                        or attempt["source_request_started_at_utc"] is not None):
                    return 0
                attempt["source_request_started_at_utc"] = p["source_request_started_at_utc"]
            elif "SET status = 'failed'" in sql:
                for attempt in self.receipt_sql.attempts:
                    if (self._matches_identity(attempt, p) and attempt["cycle_id"] == p["cycle_id"]
                            and attempt["status"] == "started"):
                        attempt.update(status="failed", completed_at_utc=datetime.now(timezone.utc))
            elif "SET status = %(status)s" in sql:
                attempt = self._find_attempt(p)
                if attempt is None or attempt["status"] not in {"started", "failed"}:
                    return 0
                attempt.update(
                    status=p["status"], ingest_run_id=p.get("ingest_run_id"), row_count=p.get("row_count"),
                    row_set_hash=p.get("row_set_hash"), completed_at_utc=datetime.now(timezone.utc),
                )
        elif sql.startswith("INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_INGEST_RUN"):
            self.receipt_sql.runs.append(dict(p))
        elif sql.startswith("UPDATE HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_INGEST_RUN"):
            next(row for row in self.receipt_sql.runs if row["run_id"] == p["run_id"]).update(p)
        elif "CREATE TEMPORARY TABLE" in sql:
            self.stage = []
        elif "batch_json" in p:
            incoming = json.loads(p["batch_json"])
            for row in incoming:
                for field in ("source_event_time", "request_window_start", "request_window_end", "retrieval_time"):
                    if row[field] is not None:
                        row[field] = datetime.fromisoformat(row[field])
            self.stage.extend(incoming)
        elif sql.startswith("MERGE INTO HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_RAW_LANDING"):
            new = {row["landing_key"]: row for row in self.stage
                   if not any(old["landing_key"] == row["landing_key"] for old in self.receipt_sql.raw)}
            self.receipt_sql.raw.extend(new.values())
            return len(new)
        elif "INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_" in sql:
            return self.receipt_sql.execute(sql, p)
        return 1

    def iter_rows(self, sql, p):
        return self.receipt_sql.iter_rows(sql, p)

    def fetch_all(self, sql, p):
        self.calls.append((sql, p))
        if "CURRENT_DATABASE()" in sql:
            return [{"database": "HEALTH_OPS_DB", "schema": "STG_OBSERVE", "warehouse": "HEALTH_OPS_WH_S"}]
        if "partition_key" in p:
            from observe_ingest.live_partitions import _metadata

            selected = []
            for run in self.receipt_sql.runs:
                metadata = _metadata(run)
                if (run["status"] == "success" and run["scope_hash"] == p["scope_hash"]
                        and run["route_id"] == p["route_id"]
                        and metadata.get("parent_scope_hash") == p["parent_scope_hash"]
                        and metadata.get("partition_key") == p["partition_key"]
                        and run["request_window_start"] == p["window_start"]
                        and run["request_window_end"] == p["window_end"]):
                    selected.extend(row for row in self.receipt_sql.receipts
                                    if row["ingest_run_id"] == run["run_id"])
            return selected[-1:]
        if "FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_PROGRESS" in sql:
            identity = self._identity(p)
            row = self.progress.get(identity)
            return [dict(row)] if row is not None else []
        if ("JOIN HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_ATTEMPT" in sql
                and "QOE_LIVE_RAW_RECEIPT" in sql):
            return self.receipt_sql.fetch_all(sql, p)
        if ("FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_ATTEMPT" in sql
                and "JOIN HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_RECEIPT" in sql
                and "JOIN HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_INGEST_RUN" in sql):
            grouped = {}
            for attempt in self.receipt_sql.attempts:
                if (not self._matches_identity(attempt, p)
                        or attempt["kind"] not in {"forward", "priority"}
                        or attempt["status"] not in {"complete", "empty_complete"}
                        or attempt["bucket_start_utc"] != p["bucket_start"]
                        or attempt["bucket_end_utc"] != p["bucket_end"]
                        or attempt["source_start_utc"] > p["bucket_start"]
                        or attempt["source_end_utc"] != p["bucket_end"]
                        or not attempt.get("ingest_run_id")):
                    continue
                raw = [receipt for receipt in self.receipt_sql.receipts
                       if receipt["ingest_run_id"] == attempt["ingest_run_id"]
                       and receipt["attempt_id"] == attempt["attempt_id"]
                       and receipt["cycle_id"] == attempt["cycle_id"]
                       and all(receipt[field] == attempt[field] for field in (
                           "route_id", "scope_hash", "manifest_version", "mode", "status", "row_count",
                           "row_set_hash", "source_start_utc", "source_end_utc",
                       ))
                       and receipt["output_start_utc"] == attempt["bucket_start_utc"]
                       and receipt["output_end_utc"] == attempt["bucket_end_utc"]]
                run = next((row for row in self.receipt_sql.runs if row["run_id"] == attempt["ingest_run_id"]), None)
                if (not raw or run is None or run["status"] != "success" or run["ended_at"] is None
                        or run["route_id"] != attempt["route_id"] or run["scope_hash"] != attempt["scope_hash"]
                        or run["manifest_version"] != attempt["manifest_version"]
                        or run["request_window_start"] != attempt["source_start_utc"]
                        or run["request_window_end"] != attempt["source_end_utc"]):
                    continue
                proof = tuple(attempt[field] for field in (
                    "status", "row_count", "row_set_hash", "bucket_end_utc", "source_start_utc", "source_end_utc",
                ))
                grouped.setdefault(proof, set()).add(attempt["ingest_run_id"])
            return [
                {"status": proof[0], "row_count": proof[1], "row_set_hash": proof[2], "bucket_end_utc": proof[3],
                 "source_start_utc": proof[4], "source_end_utc": proof[5], "linked_row_count": len(run_ids),
                 "linked_run_count": len(run_ids)}
                for proof, run_ids in list(grouped.items())[:2]
            ]
        if "FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_ATTEMPT" in sql and "FROM current_attempt A" not in sql:
            rows = [attempt for attempt in self.receipt_sql.attempts if self._matches_identity(attempt, p)]
            if "COUNT(*) AS active_count" in sql:
                kinds = {p[key] for key in p if key.startswith("active_kind_")}
                return [{"active_count": sum(a["status"] == "started" and a["kind"] in kinds for a in rows)}]
            if "reused_attempt_id" in p:
                rows = [a for a in rows if a["attempt_id"] == p["reused_attempt_id"]]
            elif "attempt_id = %(attempt_id)s" in sql:
                rows = [a for a in rows if a["attempt_id"] == p["attempt_id"]
                        and a["cycle_id"] == p["cycle_id"]]
            for key, field in (("bucket_start", "bucket_start_utc"), ("bucket_end", "bucket_end_utc"),
                               ("source_start", "source_start_utc"), ("source_end", "source_end_utc")):
                if key in p:
                    rows = [a for a in rows if a[field] == p[key]]
            if "kind IN ('forward', 'priority')" in sql:
                rows = [a for a in rows if a["kind"] in {"forward", "priority"}
                        and a["status"] in {"complete", "empty_complete"}]
            return [dict(row) for row in rows]
        return self.receipt_sql.fetch_all(sql, p)


@pytest.mark.parametrize("status,lines,limit,expected", [
    (200, 1, 10, "complete"), (200, 0, 10, "empty_complete"),
    (206, 1, 10, "partial"), (200, 1, 1, "cap"),
])
def test_live_runner_real_client_pipeline_receipt_and_progress_no_external_io(status, lines, limit, expected):
    from observe_ingest.client import ObserveClient
    from observe_ingest.live_notebook import parse_live_config, run_live_mode

    raw = valid_config()
    raw.update(max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0)
    config = parse_live_config(json.dumps(raw))
    _, _, line = live_row(config)
    response = SimpleNamespace(status_code=status, headers={}, text=(line + "\n") * lines, close=lambda: None)
    requests = []
    session = SimpleNamespace(post=lambda *args, **kwargs: requests.append((args, kwargs)) or response)
    client = ObserveClient(session=session, sleep=lambda _: None, base_url="https://000000000000.observeinc.com",
                           customer_id="000000000000", token="mock-token", row_count=limit, max_window_split_depth=0)
    sql = IngestionSql()
    result = run_live_mode(client=client, sql_executor=sql, config=config,
                           now=datetime(2026, 11, 18, 0, 10, tzinfo=timezone.utc))
    assert result.outcomes[0].error_class is None
    assert result.outcomes[0].status == expected
    assert len(requests) == 1
    assert result.outcomes[0].work.source_window == result.outcomes[0].work.output_window
    if expected in {"complete", "empty_complete"}:
        assert result.frontier_after == datetime(2026, 11, 18, 0, 5, tzinfo=timezone.utc)
        assert sql.receipt_sql.receipts[0]["row_count"] == lines
    else:
        assert result.frontier_after == config.bootstrap_start
        assert not sql.receipt_sql.receipts
    assert not any("QOE_FEATURE" in text or "QOE_NORMALIZED_METRIC" in text for text, _ in sql.calls)


def test_live_config_rejects_duplicate_json_keys_at_every_level():
    from observe_ingest.live_notebook import parse_live_config

    raw = json.dumps(valid_config())
    for value in [raw.replace('"route_id":', '"route_id":"unknown","route_id":'),
                  raw.replace('"native_id":', '"native_id":"other","native_id":')]:
        with pytest.raises(ValueError, match="duplicate"):
            parse_live_config(value)


def test_main_live_real_config_client_pipeline_state_and_receipt(monkeypatch, capsys):
    nb = load_notebook()
    raw = valid_config()
    raw.update(max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0)
    config = nb.parse_live_config(json.dumps(raw))
    _, _, line = live_row(config)
    response = SimpleNamespace(status_code=200, headers={}, text=line + "\n", close=lambda: None)
    network_calls = []
    session = ContextSession()
    sql = IngestionSql()
    p = params()
    p["LIVE_CONFIG"] = json.dumps(raw)
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": session, "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda _: ("mock", None))
    monkeypatch.setattr(nb.requests, "Session", lambda: SimpleNamespace(
        post=lambda *a, **k: network_calls.append((a, k)) or response))
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda _: sql)
    assert nb.main() == 1
    assert len(network_calls) == 1
    assert sql.receipt_sql.receipts[0]["row_count"] == 1
    assert sql.receipt_sql.runs[0]["status"] == "success"
    metadata = json.loads(sql.receipt_sql.runs[0]["raw_manifest"])["run_metadata"]
    assert metadata["scope"]["resolutions"][0]["canonical_site_id"] is None
    assert "extraction_outcomes" in capsys.readouterr().out


def test_manifest_version_fits_existing_live_described_varchar32():
    from observe_ingest.live_notebook import parse_live_config

    config = parse_live_config(json.dumps(valid_config()))
    assert len(config.manifest.version) <= 32
    assert config.manifest.scope_version == "qoe-live-raw-v1"


@pytest.mark.parametrize("value", ["123", "1.0", "1e2", "0", None])
def test_wireless_native_numeric_strings_are_preserved(value):
    from observe_ingest.live_notebook import parse_live_config, validate_live_row

    config = parse_live_config(json.dumps(valid_config()))
    row, work, _ = live_row(config, {"issue_count": value, "client_health_pct": "98.1234567890123456789"})
    validate_live_row(row, config, work)
    assert row.raw_payload["issue_count"] == value
    assert row.raw_payload["client_health_pct"] == "98.1234567890123456789"


@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity", "not-number", "1.5", "", " 1"])
def test_wireless_invalid_count_strings_fail_without_conversion(value):
    from observe_ingest.live_notebook import parse_live_config, validate_live_row

    config = parse_live_config(json.dumps(valid_config()))
    row, work, _ = live_row(config, {"issue_count": value})
    with pytest.raises(ValueError):
        validate_live_row(row, config, work)


def prom_config():
    raw = valid_config()
    raw["route_id"] = "41000001"
    raw["scope_snapshot"]["sources"] = [{
        "domain": "sdwan", "native_id": "logical-1", "logical_id": "logical-1", "source_site_code": None,
        "catalog_present": True, "reporting_present": False,
    }]
    return raw


def test_prom_native_full_payload_filter_is_exact_and_no_historical_projection():
    from observe_ingest.live_notebook import parse_live_config

    config = parse_live_config(json.dumps(prom_config()))
    assert config.manifest.approved_filter == 'filter labels.logical_id = "logical-1"'
    assert config.manifest.required_fields == ["timestamp", "metric", "value", "labels", "meta"]
    assert config.manifest.scope_kind == "site_scoped"
    assert config.native_ids == ("logical-1",)


def test_prom_series_identity_retains_all_labels_and_payload_revisions():
    from dataclasses import replace

    from observe_ingest.live_notebook import parse_live_config, source_event_key, validate_live_row

    config = parse_live_config(json.dumps(prom_config()))
    base, work, _ = live_row(config)
    payload = {"timestamp": "1794960060000000001", "metric": "native_metric", "value": "0.125", "meta": {},
               "labels": {"logical_id": "logical-1", "interface": "one", "instance": "approved-raw-only"}}
    base = replace(base, raw_payload=payload)
    validate_live_row(base, config, work)
    revised = replace(base, raw_payload={**payload, "value": None})
    other = replace(base, raw_payload={**payload, "labels": {**payload["labels"], "interface": "two"}})
    assert source_event_key(base) == source_event_key(revised)
    assert source_event_key(base) != source_event_key(other)
    for wrong in [replace(base, raw_payload={**payload, "labels": {"logical_id": "unknown"}}),
                  replace(base, raw_payload={**payload, "metric": None}),
                  replace(base, raw_payload={**payload, "extra_user_field": "forbidden"})]:
        with pytest.raises(ValueError):
            validate_live_row(wrong, config, work)


@pytest.mark.parametrize("route", ["41000001", "41000003"])
def test_main_live_both_native_routes_preserve_string_wire_values(monkeypatch, route):
    nb = load_notebook()
    raw = prom_config() if route == "41000001" else valid_config()
    raw.update(max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0)
    config = nb.parse_live_config(json.dumps(raw))
    if route == "41000001":
        payload = {"timestamp": "1794960060000000001", "metric": "native_metric", "value": "0.125", "meta": {},
                   "labels": {"logical_id": "logical-1", "instance": "approved-raw-only", "interface": "one"}}
    else:
        from observe_ingest.live_notebook import WIRELESS_FIELDS

        payload = dict.fromkeys(WIRELESS_FIELDS)
        payload.update(poll_time="1794960060000000001", site_id="uuid-1", issue_count="1",
                       client_data_usage_bytes="12345.625", site_hierarchy="site-level-source")
    line = json.dumps(payload, separators=(",", ":"))
    response = SimpleNamespace(status_code=200, headers={}, text=line + "\n", close=lambda: None)
    sql = IngestionSql()
    p = params()
    p["LIVE_CONFIG"] = json.dumps(raw)
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": ContextSession(), "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda _: ("mock", None))
    monkeypatch.setattr(nb.requests, "Session", lambda: SimpleNamespace(post=lambda *a, **k: response))
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda _: sql)
    assert nb.main() == 1
    assert sql.receipt_sql.raw[0]["raw_payload"] == payload
    assert sql.receipt_sql.members[0]["source_payload_json"] == line
    assert sql.receipt_sql.receipts[0]["row_count"] == 1
    assert sql.receipt_sql.receipts[0]["duplicate_count"] == 0
    assert sql.receipt_sql.runs[0]["scope_kind"] == "site_scoped"
    assert config.manifest.version == "qoe-live-raw-v1"


def test_scope_membership_change_changes_progress_but_order_and_snapshot_refresh_do_not():
    from observe_ingest.live_notebook import parse_live_config

    raw = valid_config()
    one = parse_live_config(json.dumps(raw))
    raw["scope_snapshot"]["sources"].append({
        "domain": "wireless", "native_id": "uuid-2", "wireless_uuid": "uuid-2", "source_site_code": None,
        "catalog_present": False, "reporting_present": True,
    })
    two = parse_live_config(json.dumps(raw))
    raw["scope_snapshot"]["sources"].reverse()
    raw["scope_snapshot"]["captured_at_utc"] = "2026-11-18T00:05:00Z"
    same = parse_live_config(json.dumps(raw))
    assert one.manifest.scope_hash != two.manifest.scope_hash
    assert two.manifest.scope_hash == same.manifest.scope_hash
    assert one.manifest.version == two.manifest.version == same.manifest.version


def route_config(route_id):
    raw = valid_config()
    raw["route_id"] = route_id
    if route_id in {"41000002", "41000006", "41000008", "41000007", "41000013"}:
        raw["scope_snapshot"].update(scope_kind="all_reference", sources=[])
    elif route_id == "41000016":
        raw["scope_snapshot"]["sources"] = [{"domain": "metadata", "native_id": "test",
            "source_site_code": None, "catalog_present": True, "reporting_present": False}]
    elif route_id in {"41000020", "41000021"}:
        raw["scope_snapshot"]["sources"] = [{"domain": "controlup", "native_id": "12345",
            "source_site_code": None, "catalog_present": True, "reporting_present": False}]
    elif route_id != "41000003":
        raw["scope_snapshot"]["sources"] = [{"domain": "sdwan", "native_id": "logical-1", "logical_id": "logical-1",
            "source_site_code": None, "catalog_present": True, "reporting_present": False}]
    return raw


@pytest.mark.parametrize("route_id", ["41000002", "41000006", "41000008", "41000007", "41000013"])
def test_explicit_all_reference_scope_does_not_infer_all_from_empty_ids(route_id):
    from observe_ingest.live_notebook import parse_live_config

    raw = route_config(route_id)
    config = parse_live_config(json.dumps(raw))
    assert config.all_reference
    assert config.native_ids == ()
    assert config.manifest.scope_hash
    assert config.manifest.approved_filter
    raw["scope_snapshot"].pop("scope_kind")
    with pytest.raises(ValueError):
        parse_live_config(json.dumps(raw))


def test_event_route_rejects_all_reference_scope():
    from observe_ingest.live_notebook import parse_live_config

    raw = valid_config()
    raw["scope_snapshot"].update(scope_kind="all_reference", sources=[])
    with pytest.raises(ValueError):
        parse_live_config(json.dumps(raw))


def test_batch_config_defaults_to_all16_and_rejects_partial_or_duplicate_routes():
    from observe_ingest.live_notebook import LiveBatchConfig, parse_live_config
    from observe_ingest.live_routes import LIVE_ROUTE_IDS

    configs = [route_config(route_id) for route_id in LIVE_ROUTE_IDS]
    result = parse_live_config(json.dumps({"routes": configs}))
    assert isinstance(result, LiveBatchConfig)
    assert {route.route_id for route in result.routes} == set(LIVE_ROUTE_IDS)
    assert result.required_route_ids == tuple(sorted(LIVE_ROUTE_IDS))
    for invalid in [configs[:-1], configs + configs[:1]]:
        with pytest.raises(ValueError):
            parse_live_config(json.dumps({"routes": invalid}))
    canary = parse_live_config(json.dumps({"routes": configs[:2], "required_route_ids": list(LIVE_ROUTE_IDS[:2])}))
    assert len(canary.routes) == 2


def test_batch_continues_other_routes_after_failure_and_reports_backlog_no_work(monkeypatch):
    from datetime import timedelta

    import observe_ingest.live_notebook as live
    from observe_ingest.live_runtime import CycleResult

    ids = ["41000001", "41000003", "41000008", "41000007"]
    config = live.parse_live_config(json.dumps({"routes": [route_config(i) for i in ids], "required_route_ids": ids}))
    start = config.routes[0].bootstrap_start
    calls = []

    def cycle(**kwargs):
        route = kwargs["config"].route_id
        calls.append(route)
        if route == "41000001":
            raise RuntimeError("private source data")
        if route == "41000003":
            return CycleResult("c", start, start, start + timedelta(minutes=5), ())
        if route == "41000008":
            return CycleResult("c", start, start, start, ())
        return CycleResult("c", start, start + timedelta(minutes=5), start + timedelta(minutes=5),
                           (SimpleNamespace(status="empty_complete"),))

    monkeypatch.setattr(live, "run_live_mode", cycle)
    result = live.run_live_routes(client_factory=lambda config: object(), sql_executor=object(), config=config,
                                  now=start + timedelta(minutes=10))
    assert calls == ids
    assert [r.status for r in result.routes] == ["failure", "backlog", "no_work", "all_eligible_complete"]
    assert result.status == "failure"
    assert not result.required_routes_configured
    assert result.routes[0].error_class == "RuntimeError"
    assert "private" not in repr(result)


def test_main_batch_validates_all_config_before_secret_and_dispatches_each_route(monkeypatch, capsys):
    nb = load_notebook()
    ids = ["41000001", "41000003"]
    p = params()
    p["LIVE_CONFIG"] = json.dumps({"routes": [route_config(i) for i in ids], "required_route_ids": ids})
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": ContextSession(), "params": p})
    calls = []
    monkeypatch.setattr(nb, "read_cred", lambda _: ("mock", None))
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda _: object())
    monkeypatch.setattr(nb, "ObserveClient", lambda **kw: calls.append(kw["row_count"]) or object())

    def run_batch(**kwargs):
        for config in kwargs["config"].routes:
            kwargs["client_factory"](config)
        return SimpleNamespace(status="all_eligible_complete", required_routes_configured=False,
            all_routes_caught_up=True, work_performed_count=2, extraction_success=True,
            routes=tuple(SimpleNamespace(route_id=i, status="all_eligible_complete") for i in ids))

    monkeypatch.setattr(nb, "run_live_routes", run_batch)
    assert nb.main() == 0
    assert calls == [1000, 1000]
    assert "required_routes_configured=False" in capsys.readouterr().out
    p["LIVE_CONFIG"] = json.dumps({"routes": [route_config(i) for i in ids]})
    monkeypatch.setattr(nb, "read_cred", lambda _: pytest.fail("must reject missing full16 configs before credentials"))
    assert nb.main() == 2


@pytest.mark.parametrize("outcome_statuses,expected", [
    (["no_work"] * 16, "no_work"),
    (["all_eligible_complete"] * 16, "all_eligible_complete"),
    (["no_work"] + ["all_eligible_complete"] * 15, "all_eligible_complete"),
])
def test_batch_caught_up_state_is_distinct_from_new_extraction_work(monkeypatch, outcome_statuses, expected):
    from datetime import timedelta

    import observe_ingest.live_notebook as live
    from observe_ingest.live_routes import LIVE_ROUTE_IDS
    from observe_ingest.live_runtime import CycleResult

    config = live.parse_live_config(json.dumps({"routes": [route_config(i) for i in LIVE_ROUTE_IDS]}))
    statuses = dict(zip(LIVE_ROUTE_IDS, outcome_statuses))

    def cycle(**kwargs):
        start = kwargs["config"].bootstrap_start
        outcomes = () if statuses[kwargs["config"].route_id] == "no_work" else (SimpleNamespace(status="complete"),)
        return CycleResult("c", start, start + timedelta(minutes=5), start + timedelta(minutes=5), outcomes)

    monkeypatch.setattr(live, "run_live_mode", cycle)
    result = live.run_live_routes(client_factory=lambda config: object(), sql_executor=object(), config=config)
    assert result.status == expected
    assert result.required_routes_configured
    assert result.all_routes_caught_up
    assert result.extraction_success
    assert result.work_performed_count == sum(status != "no_work" for status in outcome_statuses)




def test_cycle_summary_does_not_confuse_capacity_or_inflight_with_catchup():
    from datetime import timedelta

    from observe_ingest.live_notebook import summarize_cycle
    from observe_ingest.live_runtime import CycleResult

    start = datetime(2026, 11, 18, tzinfo=timezone.utc)
    eligible = start + timedelta(minutes=5)
    result = CycleResult("cycle", start, start, eligible, (SimpleNamespace(status="in_progress"),))
    assert summarize_cycle("41000013", result).status == "in_progress"
    capacity = CycleResult("cycle", start, start, eligible, (SimpleNamespace(status="capacity"),))
    assert summarize_cycle("41000013", capacity).status == "failure"


def synthetic_native_payload(route, start):
    from datetime import timedelta

    def ns(value):
        delta = value - datetime(1970, 1, 1, tzinfo=timezone.utc)
        return str((delta.days * 86400 + delta.seconds) * 1_000_000_000)

    payload = {}
    for field, kind in route.field_types.items():
        if kind in {"Int64", "Float64", "Number"}:
            payload[field] = "1"
        elif kind in {"Bool", "Boolean"}:
            payload[field] = "false"
        elif kind == "Object":
            payload[field] = {"logical_id": "logical-1", "native_series": "one"} if field == "labels" else {}
        elif kind == "Array":
            payload[field] = []
        elif kind == "Timestamp":
            payload[field] = ns(start + timedelta(minutes=1))
        else:
            payload[field] = "test"
    if route.time_start:
        payload[route.time_start] = ns(start - timedelta(days=1) if route.source_kind in {"Resource", "Interval"}
                                       else start + timedelta(minutes=1))
    if route.time_end:
        payload[route.time_end] = ns(start + timedelta(minutes=10))
    if "site_id" in payload:
        payload["site_id"] = "uuid-1"
    if "scout_id" in payload:
        payload["scout_id"] = "12345"
    if "logicalId" in payload:
        payload["logicalId"] = "logical-1"
    if "site_code" in payload:
        payload["site_code"] = "SITE1"
    return payload


def test_main_all16_batch_uses_actual_shared_pipeline_and_distinguishes_missing_derived_features(monkeypatch, capsys):
    from observe_ingest.live_routes import LIVE_ROUTE_IDS, get_live_route

    nb = load_notebook()
    configs = [route_config(i) for i in LIVE_ROUTE_IDS]
    for config in configs:
        config.update(max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0)
    batch = nb.parse_live_config(json.dumps({"routes": configs}))
    start = batch.routes[0].bootstrap_start
    payloads = {route_id: synthetic_native_payload(get_live_route(route_id), start) for route_id in LIVE_ROUTE_IDS}
    requested = []

    def post(url, **kwargs):
        stage = kwargs["json"]["query"]["stages"][0]
        route_id = stage["input"][0]["datasetId"]
        if "group_by(path_id)" in stage["pipeline"]:
            payload = {"path_id": payloads[route_id]["path_id"], "source_count": "1"}
        elif "group_by()" in stage["pipeline"]:
            payload = {"source_count": "1"}
        else:
            requested.append(route_id)
            payload = payloads[route_id]
        return SimpleNamespace(status_code=200, headers={}, text=json.dumps(payload) + "\n",
                               close=lambda: None)

    p = params()
    p["LIVE_CONFIG"] = json.dumps({"routes": configs})
    sql = IngestionSql()
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": ContextSession(), "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda _: ("mock", None))
    monkeypatch.setattr(nb.requests, "Session", lambda: SimpleNamespace(post=post))
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda _: sql)
    assert nb.main() == 0
    assert requested == list(LIVE_ROUTE_IDS)
    assert len(sql.receipt_sql.receipts) == 21
    assert all(r["status"] == "success" for r in sql.receipt_sql.runs)
    assert "backlog" in capsys.readouterr().out
    assert not any("QOE_FEAT_" in query for query, _ in sql.calls)


def test_actual_batch_partial_route_does_not_cancel_or_advance_other_routes():
    from datetime import timedelta

    from observe_ingest.client import ObserveClient
    from observe_ingest.live_notebook import parse_live_config, run_live_routes
    from observe_ingest.live_routes import get_live_route

    ids = ["41000001", "41000008", "41000003"]
    raws = [route_config(route_id) for route_id in ids]
    for raw in raws:
        raw.update(max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0)
    config = parse_live_config(json.dumps({"routes": raws, "required_route_ids": ids}))
    start = config.routes[0].bootstrap_start
    requests = []

    def client_factory(route_config):
        def post(url, **kwargs):
            route_id = kwargs["json"]["query"]["stages"][0]["input"][0]["datasetId"]
            requests.append(route_id)
            payload = synthetic_native_payload(get_live_route(route_id), start)
            return SimpleNamespace(status_code=206 if route_id == "41000001" else 200,
                                   headers={}, text=json.dumps(payload) + "\n", close=lambda: None)
        return ObserveClient(session=SimpleNamespace(post=post), sleep=lambda _: None,
            base_url="https://000000000000.observeinc.com", customer_id="000000000000", token="mock",
            row_count=100, max_window_split_depth=0)

    sql = IngestionSql()
    result = run_live_routes(client_factory=client_factory, sql_executor=sql, config=config,
                             now=start + timedelta(minutes=10))
    assert requests == ids
    assert [row.status for row in result.routes] == ["failure", "all_eligible_complete", "all_eligible_complete"]
    assert result.status == "failure"
    assert not result.required_routes_configured
    for identity, progress in sql.progress.items():
        expected = start if identity[0] == "41000001" else start + timedelta(minutes=5)
        assert progress["frontier_utc"] == expected
    assert {row["route_id"] for row in sql.receipt_sql.receipts} == {"41000008", "41000003"}


def test_direct_batch_contract_cannot_claim_all16_with_only_two_configs():
    from observe_ingest.live_notebook import LiveBatchConfig, parse_live_config
    from observe_ingest.live_routes import LIVE_ROUTE_IDS

    two = tuple(parse_live_config(json.dumps(route_config(i))) for i in LIVE_ROUTE_IDS[:2])
    with pytest.raises(ValueError):
        LiveBatchConfig(two, tuple(LIVE_ROUTE_IDS))
    with pytest.raises(ValueError):
        LiveBatchConfig((two[0], two[0]), (two[0].route_id,))


def test_live_config_loader_reads_one_bound_dev_record():
    from observe_ingest.live_notebook import load_live_config_json

    calls = []
    value = json.dumps(valid_config())
    sql = SimpleNamespace(fetch_all=lambda statement, values: calls.append((statement, values))
                          or [{"config_json": value}])
    assert load_live_config_json(sql, "raw16-canary") == value
    assert calls == [(
        "SELECT TO_JSON(CONFIG_JSON) AS CONFIG_JSON FROM "
        "HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_CONFIG WHERE CONFIG_ID = %(config_id)s",
        {"config_id": "raw16-canary"},
    )]


@pytest.mark.parametrize("rows", [[], [{"config_json": "{}"}, {"config_json": "{}"}],
                                  [{"config_json": None}]])
def test_live_config_loader_rejects_missing_duplicate_or_null_records(rows):
    from observe_ingest.live_notebook import load_live_config_json

    sql = SimpleNamespace(fetch_all=lambda *_: rows)
    with pytest.raises(ValueError):
        load_live_config_json(sql, "raw16-canary")


@pytest.mark.parametrize("config_id", [None, "", "  "])
def test_live_config_loader_requires_explicit_id_before_query(config_id):
    from observe_ingest.live_notebook import load_live_config_json

    sql = SimpleNamespace(fetch_all=lambda *_: pytest.fail("invalid config ID queried"))
    with pytest.raises(ValueError):
        load_live_config_json(sql, config_id)


def test_main_live_loads_saved_config_after_guard_before_secret(monkeypatch):
    nb = load_notebook()
    session = ContextSession()
    p = params()
    p.pop("LIVE_CONFIG")
    p["LIVE_CONFIG_ID"] = "raw16-canary"
    calls = []
    config = SimpleNamespace(export_row_limit=12, route_id="41000003")
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": session, "params": p})
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda _: "executor")
    monkeypatch.setattr(nb, "load_live_config_json", lambda sql, key:
                        calls.append((sql, key, len(session.calls))) or "saved-json")
    monkeypatch.setattr(nb, "parse_live_config", lambda value: calls.append(value) or config)
    monkeypatch.setattr(nb, "read_cred", lambda *_: calls.append("secret") or ("token", None))
    monkeypatch.setattr(nb, "ObserveClient", lambda **_: object())
    monkeypatch.setattr(nb, "run_live_mode", lambda **_: SimpleNamespace(
        outcomes=(), frontier_after=datetime(2026, 11, 18, tzinfo=timezone.utc),
        eligible_end=datetime(2026, 11, 18, tzinfo=timezone.utc), cycle_id="cycle"))
    assert nb.main() == 0
    assert calls == [("executor", "raw16-canary", 1), "saved-json", "secret"]
    assert nb._execute_notebook_params(["live_config_id=raw16-canary"]) == {
        "LIVE_CONFIG_ID": "raw16-canary"}


def test_main_live_rejects_ambiguous_config_before_secret_or_config_read(monkeypatch):
    nb = load_notebook()
    p = params()
    p["LIVE_CONFIG_ID"] = "raw16-canary"
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": ContextSession(), "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda *_: pytest.fail("secret read"))
    monkeypatch.setattr(nb, "load_live_config_json", lambda *_: pytest.fail("config read"))
    assert nb.main() == 2


def test_threshold_public_config_cannot_silently_expand_explicit_path_scope():
    from observe_ingest.live_notebook import parse_live_config

    raw = route_config("41000013")
    raw["scope_snapshot"]["scope_kind"] = "explicit_ids"
    raw["scope_snapshot"]["sources"] = [{"domain": "reference", "native_id": "Static",
        "source_site_code": None, "catalog_present": True, "reporting_present": False}]
    with pytest.raises(ValueError, match="explicit ALL"):
        parse_live_config(json.dumps(raw))


def test_live_config_proof_algorithm_defaults_to_canonical_and_preserves_query_scope():
    from observe_ingest.live_notebook import parse_live_config

    raw = valid_config()
    default = parse_live_config(json.dumps(raw))
    raw["proof_algorithm"] = "canonical_member_json_v1"
    canonical = parse_live_config(json.dumps(raw))
    raw["proof_algorithm"] = "native_member_digest_v1"
    native = parse_live_config(json.dumps(raw))
    assert default.proof_algorithm == canonical.proof_algorithm == "canonical_member_json_v1"
    assert native.proof_algorithm == "native_member_digest_v1"
    assert default.manifest == canonical.manifest == native.manifest
    assert default.native_ids == canonical.native_ids == native.native_ids


@pytest.mark.parametrize("value", [None, "", "unknown", "NATIVE_MEMBER_DIGEST_V1", "native_member_digest_v1 ",
                                   True, 1, [], {}])
def test_live_config_rejects_noncanonical_proof_algorithm(value):
    from observe_ingest.live_notebook import parse_live_config

    raw = valid_config()
    raw["proof_algorithm"] = value
    with pytest.raises(ValueError, match="proof algorithm"):
        parse_live_config(json.dumps(raw))


@pytest.mark.parametrize("native_flag", [False, True, None, "true"])
def test_live_config_rejects_ambiguous_boolean_proof_flag(native_flag):
    from observe_ingest.live_notebook import parse_live_config

    raw = valid_config()
    raw.update(proof_algorithm="native_member_digest_v1", native_proof=native_flag)
    with pytest.raises(ValueError):
        parse_live_config(json.dumps(raw))


def test_live_config_rejects_duplicate_proof_algorithm_keys():
    from observe_ingest.live_notebook import parse_live_config

    raw = json.dumps(valid_config())
    ambiguous = raw[:-1] + ', "proof_algorithm":"canonical_member_json_v1",' + (
        '"proof_algorithm":"native_member_digest_v1"}')
    with pytest.raises(ValueError, match="duplicate"):
        parse_live_config(ambiguous)


@pytest.mark.parametrize("value", [None, "unknown", False])
@pytest.mark.parametrize("saved", [False, True])
def test_main_batch_rejects_later_invalid_proof_algorithm_before_credentials(monkeypatch, capsys, value, saved):
    nb = load_notebook()
    ids = ["41000001", "41000003"]
    routes = [route_config(route_id) for route_id in ids]
    routes[0]["proof_algorithm"] = "native_member_digest_v1"
    routes[1]["proof_algorithm"] = value
    document = json.dumps({"routes": routes, "required_route_ids": ids})
    p = params()
    if saved:
        p.pop("LIVE_CONFIG")
        p["LIVE_CONFIG_ID"] = "reviewed-native-benchmark"
        monkeypatch.setattr(nb, "load_live_config_json", lambda *_: document)
    else:
        p["LIVE_CONFIG"] = document
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": ContextSession(), "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda *_: pytest.fail("invalid batch reached credentials"))
    monkeypatch.setattr(nb, "ObserveClient", lambda **_: pytest.fail("invalid batch reached HTTP client"))
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda _: object())
    assert nb.main() == 2
    assert "live configuration rejected" in capsys.readouterr().err


class NativeIngestionSql(IngestionSql):
    def fetch_all(self, sql, p):
        if "WITH native_members AS" in sql:
            from tests.test_native_writer import NativeSql

            return NativeSql.fetch_all(self.receipt_sql, sql, p)
        return super().fetch_all(sql, p)


@pytest.mark.parametrize("proof_algorithm", [None, "canonical_member_json_v1", "native_member_digest_v1"])
@pytest.mark.parametrize("batch", [False, True])
def test_main_config_selects_proof_through_actual_single_and_batch_pipeline(monkeypatch, proof_algorithm, batch):
    from observe_ingest.live_partitions import _metadata
    from observe_ingest.live_routes import get_live_route

    nb = load_notebook()
    ids = ["41000001", "41000003"] if batch else ["41000003"]
    routes = [route_config(route_id) for route_id in ids]
    for raw in routes:
        raw.update(max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0)
        if proof_algorithm is not None:
            raw["proof_algorithm"] = proof_algorithm
    start = datetime(2026, 11, 18, tzinfo=timezone.utc)
    payloads = {route_id: synthetic_native_payload(get_live_route(route_id), start) for route_id in ids}
    requested = []

    def post(url, **kwargs):
        stage = kwargs["json"]["query"]["stages"][0]
        route_id = stage["input"][0]["datasetId"]
        requested.append(route_id)
        return SimpleNamespace(status_code=200, headers={}, text=json.dumps(payloads[route_id]) + "\n",
                               close=lambda: None)

    sql = NativeIngestionSql()
    p = params()
    p["LIVE_CONFIG"] = json.dumps({"routes": routes, "required_route_ids": ids} if batch else routes[0])
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": ContextSession(), "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda _: ("mock", None))
    monkeypatch.setattr(nb.requests, "Session", lambda: SimpleNamespace(post=post))
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda _: sql)
    assert nb.main() == (0 if batch else 1)
    assert requested == ids
    assert all(run["status"] == "success" for run in sql.receipt_sql.runs)
    native = proof_algorithm == "native_member_digest_v1"
    for run in sql.receipt_sql.runs:
        metadata = _metadata(run)
        if "partition_kind" in metadata:
            expected_kind = "partitioned_raw_export_v2" if native else "partitioned_raw_export_v1"
            assert metadata["partition_kind"] == expected_kind
            for child in metadata["partition_children"]:
                if native:
                    assert child["raw_receipt_algorithm"] == proof_algorithm
                else:
                    assert "raw_receipt_algorithm" not in child
        else:
            assert metadata.get("raw_receipt_algorithm") == (proof_algorithm if native else None)
    for member in sql.receipt_sql.members:
        raw = next(row for row in sql.receipt_sql.raw if row["landing_key"] == member["landing_key"])
        assert raw["raw_payload"] == payloads[raw["route_id"]]
        assert member["source_payload_json"] == json.dumps(payloads[raw["route_id"]])
    assert bool(any("WITH native_members AS" in query for query, _ in sql.receipt_sql.calls)) == native
    assert all(progress["frontier_utc"] == start.replace(minute=5) for progress in sql.progress.values())


@pytest.mark.parametrize("unsafe_token", ["1.25", "1e1"])
def test_main_native_config_unsafe_source_fails_without_fallback_or_frontier_advance(monkeypatch, capsys, unsafe_token):
    nb = load_notebook()
    raw = valid_config()
    raw.update(proof_algorithm="native_member_digest_v1", max_catchup_buckets=1,
               repair_horizon_seconds=0, max_repair_buckets=0)
    payload = dict.fromkeys(nb.parse_live_config(json.dumps(valid_config())).manifest.required_fields)
    payload.update(poll_time="2026-11-18T00:01:00Z", site_id="uuid-1", issue_count="1", client_health_pct="TOKEN")
    line = json.dumps(payload).replace('"TOKEN"', unsafe_token)
    sql = NativeIngestionSql()
    p = params()
    p["LIVE_CONFIG"] = json.dumps(raw)
    requests = []
    response = SimpleNamespace(status_code=200, headers={}, text=line + "\n", close=lambda: None)
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": ContextSession(), "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda _: ("mock", None))
    monkeypatch.setattr(nb.requests, "Session", lambda: SimpleNamespace(
        post=lambda *args, **kwargs: requests.append((args, kwargs)) or response))
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda _: sql)
    assert nb.main() == 1
    assert len(requests) == 1
    assert not sql.receipt_sql.receipts
    assert not sql.receipt_sql.members
    assert not sql.receipt_sql.raw
    assert all(progress["frontier_utc"] == datetime(2026, 11, 18, tzinfo=timezone.utc)
               for progress in sql.progress.values())
    assert len(sql.receipt_sql.runs) == 1
    run = sql.receipt_sql.runs[0]
    assert run["status"] == "failure"
    assert run["error_class"] == run["error_message_redacted"] == "other"
    assert json.loads(run["raw_manifest"])["run_metadata"]["raw_receipt_algorithm"] == "native_member_digest_v1"
    assert "failed" in capsys.readouterr().out


@pytest.mark.parametrize("algorithm", ["canonical_member_json_v1", "native_member_digest_v1"])
@pytest.mark.parametrize("native_flag", [False, True, None, "true"])
def test_live_runner_has_no_api_flag_that_can_override_config(monkeypatch, algorithm, native_flag):
    import observe_ingest.live_notebook as live

    raw = valid_config()
    raw["proof_algorithm"] = algorithm
    config = live.parse_live_config(json.dumps(raw))
    monkeypatch.setattr(live, "run_cycle", lambda **_: pytest.fail("unsupported API flag reached work"))
    with pytest.raises(TypeError, match="native_proof"):
        live.run_live_mode(client=None, sql_executor=None, config=config, native_proof=native_flag)


def test_live_config_direct_construction_rejects_unknown_algorithm():
    from dataclasses import replace

    from observe_ingest.live_notebook import parse_live_config

    config = parse_live_config(json.dumps(valid_config()))
    with pytest.raises(ValueError, match="proof algorithm"):
        replace(config, proof_algorithm="unknown")


def test_main_batch_native_failure_does_not_change_other_routes_algorithm_or_progress(monkeypatch, capsys):
    from observe_ingest.live_partitions import _metadata
    from observe_ingest.live_routes import get_live_route

    nb = load_notebook()
    ids = ["41000001", "41000003"]
    routes = [route_config(route_id) for route_id in ids]
    for raw in routes:
        raw.update(max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0)
    routes[0]["proof_algorithm"] = "native_member_digest_v1"
    routes[1]["proof_algorithm"] = "canonical_member_json_v1"
    start = datetime(2026, 11, 18, tzinfo=timezone.utc)
    requests = []

    def post(url, **kwargs):
        route_id = kwargs["json"]["query"]["stages"][0]["input"][0]["datasetId"]
        requests.append(route_id)
        payload = synthetic_native_payload(get_live_route(route_id), start)
        payload["value" if route_id == "41000001" else "client_health_pct"] = 0.125
        return SimpleNamespace(status_code=200, headers={}, text=json.dumps(payload) + "\n", close=lambda: None)

    sql = NativeIngestionSql()
    p = params()
    p["LIVE_CONFIG"] = json.dumps({"routes": routes, "required_route_ids": ids})
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": ContextSession(), "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda _: ("mock", None))
    monkeypatch.setattr(nb.requests, "Session", lambda: SimpleNamespace(post=post))
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda _: sql)
    assert nb.main() == 1
    assert requests == ids
    assert {receipt["route_id"] for receipt in sql.receipt_sql.receipts} == {"41000003"}
    for run in sql.receipt_sql.runs:
        native = run["route_id"] == "41000001"
        assert run["status"] == ("failure" if native else "success")
        assert _metadata(run).get("raw_receipt_algorithm") == ("native_member_digest_v1" if native else None)
    for identity, progress in sql.progress.items():
        assert progress["frontier_utc"] == (start if identity[0] == "41000001" else start.replace(minute=5))
    assert "live_batch_status=failure" in capsys.readouterr().out


def test_native_config_cutover_reuses_known_canonical_child_and_seals_mixed_v2_parent(monkeypatch):
    import observe_ingest.live_partitions as partitions
    from observe_ingest.client import ObserveClient
    from observe_ingest.live_notebook import parse_live_config, run_live_mode
    from observe_ingest.live_partitions import _metadata

    monkeypatch.setattr(partitions, "initial_cohorts", lambda ids: tuple((value,) for value in sorted(ids)))
    raw = prom_config()
    raw.update(max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0)
    raw["scope_snapshot"]["sources"] = [
        {"domain": "sdwan", "native_id": value, "logical_id": value, "catalog_present": True,
         "source_site_code": None, "reporting_present": False} for value in ("a", "b")]
    canonical = parse_live_config(json.dumps(raw))
    sql = NativeIngestionSql()
    requests = []
    fail_second = True

    def post(url, **kwargs):
        opal = kwargs["json"]["query"]["stages"][0]["pipeline"]
        native_id = "a" if '= "a"' in opal else "b"
        requests.append(native_id)
        payload = {"timestamp": "2026-11-18T00:01:00Z", "labels": {"logical_id": native_id},
                   "metric": "latency", "value": "0.125", "meta": {}}
        return SimpleNamespace(status_code=206 if fail_second and native_id == "b" else 200,
                               headers={}, text=json.dumps(payload) + "\n", close=lambda: None)

    client = ObserveClient(session=SimpleNamespace(post=post), sleep=lambda _: None,
                           base_url="https://000000000000.observeinc.com", customer_id="000000000000",
                           token="mock", row_count=100, max_window_split_depth=0)
    now = datetime(2026, 11, 18, 0, 10, tzinfo=timezone.utc)
    first = run_live_mode(client=client, sql_executor=sql, config=canonical, now=now)
    assert first.frontier_after == canonical.bootstrap_start
    assert requests == ["a", "b"]
    assert sql.receipt_sql.attempts[0]["source_request_started_at_utc"] is not None
    assert not any("partition_kind" in _metadata(run) for run in sql.receipt_sql.runs)
    raw["proof_algorithm"] = "native_member_digest_v1"
    native = parse_live_config(json.dumps(raw))
    assert canonical.manifest.scope_hash == native.manifest.scope_hash
    fail_second = False
    requests.clear()
    second = run_live_mode(client=client, sql_executor=sql, config=native, now=now)
    assert second.outcomes[0].status == "complete"
    assert second.frontier_after == native.bootstrap_start.replace(minute=5)
    assert requests == ["b"]
    parent = next(run for run in sql.receipt_sql.runs if "partition_kind" in _metadata(run))
    assert _metadata(parent)["partition_kind"] == "partitioned_raw_export_v2"
    children = _metadata(parent)["partition_children"]
    assert [(child["native_ids"], child["raw_receipt_algorithm"]) for child in children] == [
        (["a"], "canonical_member_json_v1"), (["b"], "native_member_digest_v1")]


@pytest.mark.parametrize("algorithm", ["canonical_member_json_v1", "native_member_digest_v1"])
def test_main_live_streams_actual_executor_through_qualified_wrapper(monkeypatch, algorithm):
    from tests.test_native_writer import NativeSql

    nb = load_notebook()
    raw = valid_config()
    raw.update(max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0,
               proof_algorithm=algorithm)
    config = nb.parse_live_config(json.dumps(raw))
    _, _, line = live_row(config)
    response = SimpleNamespace(status_code=200, headers={}, text=line + "\n", close=lambda: None)
    session = ContextSession()

    class Backend(IngestionSql):
        def fetch_all(self, query, values):
            if "WITH native_members AS" in query:
                return NativeSql.fetch_all(self.receipt_sql, query, values)
            return super().fetch_all(query, values)

    sql = Backend()
    proof_cursors = []

    class Cursor:
        def __init__(self, query, values):
            self.is_proof = "FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_MEMBER M" in query
            self.closed = False
            self.fetch_sizes = []
            if query.lstrip().upper().startswith(("SELECT ", "WITH ")):
                records = sql.fetch_all(query, values)
                columns = list(records[0]) if records else []
                self.description = [(column,) for column in columns]
                self.rows = [tuple(record.get(column) for column in columns) for record in records]
                self.rowcount = len(self.rows)
            else:
                self.rowcount = sql.execute(query, values)
                self.rows = []
                self.description = []
            if self.is_proof:
                assert "LIMIT" not in query and "landing_key_cursor" not in query
                proof_cursors.append(self)

        def fetchmany(self, size):
            self.fetch_sizes.append(size)
            result, self.rows = self.rows[:size], self.rows[size:]
            return result

        def fetchall(self):
            assert not self.is_proof, "main must stream proof payloads, not fetchall"
            result, self.rows = self.rows, []
            return result

        def close(self):
            self.closed = True

    p = params()
    p["LIVE_CONFIG"] = json.dumps(raw)
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": session, "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda _: ("mock", None))
    monkeypatch.setattr(nb.requests, "Session", lambda: SimpleNamespace(post=lambda *a, **k: response))
    monkeypatch.setattr(nb._SnowparkSqlExecutor, "_execute", lambda self, query, values: Cursor(query, values))
    assert nb.main() == 1
    assert sql.receipt_sql.receipts[0]["row_count"] == 1
    assert sql.receipt_sql.runs[0]["status"] == "success"
    assert proof_cursors
    assert all(cursor.closed and cursor.fetch_sizes == [1000, 1000] for cursor in proof_cursors)


def test_live_route_task_dispatches_one_configured_priority_window_with_schedule_anchor(monkeypatch, capsys):
    nb = load_notebook()
    ids = ["41000001", "41000003"]
    p = params()
    p.update(
        LIVE_CONFIG=json.dumps({"routes": [route_config(route_id) for route_id in ids],
                                "required_route_ids": ids}),
        LIVE_ROUTE_ID="41000003",
        LIVE_RUN_KIND="acquire",
        LIVE_SCHEDULED_AT_UTC="2026-11-18T00:10:00Z",
    )
    session = ContextSession()
    client_configs = []
    executor_sessions = []
    runner_calls = []
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": session, "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda *_: ("test-token", None))
    monkeypatch.setattr(
        nb, "_SnowparkSqlExecutor",
        lambda active_session: executor_sessions.append(active_session) or object(),
    )
    monkeypatch.setattr(nb, "ObserveClient", lambda **kw: client_configs.append(kw) or object())

    def run_priority(**kwargs):
        from observe_ingest.live_runtime import BucketOutcome, BucketWork, CycleResult, ProgressIdentity
        from observe_ingest.types import Window

        runner_calls.append(kwargs)
        config = kwargs["config"]
        identity = ProgressIdentity(config.route_id, config.manifest.scope_hash, config.manifest.version)
        start = datetime(2026, 11, 18, tzinfo=timezone.utc)
        output = Window(start, start + timedelta(minutes=5))
        work = BucketWork(identity, "cycle", "attempt", output, output, "priority")
        return CycleResult("cycle", start, start, output.end, (BucketOutcome(work, "complete", False),))

    monkeypatch.setattr(nb, "run_live_mode", run_priority)
    assert nb.main() == 0
    assert runner_calls[0]["config"].route_id == "41000003"
    assert runner_calls[0]["acquisition_only"] is True
    assert runner_calls[0]["now"] == datetime(2026, 11, 18, 0, 10, tzinfo=timezone.utc)
    assert len(client_configs) == 1
    assert executor_sessions == [session]
    output = capsys.readouterr().out
    assert "live_route_run_kind=acquire route_id=41000003" in output
    assert "snowflake_session_id=test-session" in output


def test_live_route_task_rejects_route_outside_explicit_config_before_secret(monkeypatch, capsys):
    nb = load_notebook()
    ids = ["41000001", "41000003"]
    p = params()
    p.update(
        LIVE_CONFIG=json.dumps({"routes": [route_config(route_id) for route_id in ids],
                                "required_route_ids": ids}),
        LIVE_ROUTE_ID="41000013",
        LIVE_RUN_KIND="acquire",
    )
    session = ContextSession()
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": session, "params": p})
    monkeypatch.setattr(
        nb, "read_cred", lambda *_: pytest.fail("must reject an unconfigured identity before token read"),
    )
    assert nb.main() == 2
    assert "live configuration rejected" in capsys.readouterr().err


def test_live_route_parameters_keep_run_kind_and_scheduled_time_explicit():
    nb = load_notebook()
    result = nb._execute_notebook_params([
        "mode=live", "live_config_id=raw16-continuous", "live_route_id=41000013",
        "live_run_kind=acquire", "live_scheduled_at_utc=2026-11-18T00:10:00Z",
    ])
    assert result == {
        "INGEST_MODE": "live", "LIVE_CONFIG_ID": "raw16-continuous", "LIVE_ROUTE_ID": "41000013",
        "LIVE_RUN_KIND": "acquire", "LIVE_SCHEDULED_AT_UTC": "2026-11-18T00:10:00Z",
    }


def test_consecutive_route_task_invocations_create_independent_sessions(monkeypatch):
    nb = load_notebook()
    ids = ["41000001", "41000003"]
    p = params()
    p.update(
        LIVE_CONFIG=json.dumps({"routes": [route_config(route_id) for route_id in ids],
                                "required_route_ids": ids}),
        LIVE_ROUTE_ID="41000003",
        LIVE_RUN_KIND="acquire",
        LIVE_SCHEDULED_AT_UTC="2026-11-18T00:10:00Z",
    )
    sessions = [ContextSession(), ContextSession()]
    clients = []
    executor_sessions = []
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": sessions.pop(0), "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda *_: ("test-token", None))
    monkeypatch.setattr(
        nb, "_SnowparkSqlExecutor",
        lambda active_session: executor_sessions.append(active_session) or object(),
    )
    monkeypatch.setattr(nb, "ObserveClient", lambda **kw: clients.append(kw) or object())

    def run_priority(**kwargs):
        from observe_ingest.live_runtime import CycleResult

        start = datetime(2026, 11, 18, tzinfo=timezone.utc)
        return CycleResult("cycle", start, start, start + timedelta(minutes=5), ())

    monkeypatch.setattr(nb, "run_live_mode", run_priority)
    assert nb.main() == 0
    assert nb.main() == 0
    assert len({id(session) for session in executor_sessions}) == 2
    assert len({id(client["session"]) for client in clients}) == 2


def test_live_mode_forwards_current_window_only_execution_flag(monkeypatch):
    import observe_ingest.live_notebook as live
    from observe_ingest.live_runtime import CycleResult

    config = live.parse_live_config(json.dumps(route_config("41000013")))
    calls = []
    start = config.bootstrap_start
    monkeypatch.setattr(live, "run_cycle", lambda **kwargs: calls.append(kwargs) or
                        CycleResult("cycle", start, start, start, ()))
    live.run_live_mode(
        client=object(), sql_executor=object(), config=config, now=start, acquisition_only=True,
    )
    live.run_live_mode(
        client=object(), sql_executor=object(), config=config, now=start, exclude_current_window=True,
    )
    assert calls[0]["acquisition_only"] is True
    assert calls[0]["exclude_current_window"] is False
    assert calls[0]["max_catchup_buckets"] == config.max_catchup_buckets
    assert calls[1]["acquisition_only"] is False
    assert calls[1]["exclude_current_window"] is True


def test_main_backfill_task_dispatches_batch_without_current_eligible_window(monkeypatch):
    nb = load_notebook()
    ids = ["41000001", "41000003"]
    p = params()
    p.update(
        LIVE_CONFIG=json.dumps({"routes": [route_config(route_id) for route_id in ids],
                                "required_route_ids": ids}),
        LIVE_RUN_KIND="backfill",
        LIVE_SCHEDULED_AT_UTC="2026-11-18T00:10:00Z",
    )
    calls = []
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": ContextSession(), "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda *_: ("test-token", None))
    monkeypatch.setattr(nb, "_SnowparkSqlExecutor", lambda _: object())
    monkeypatch.setattr(nb, "ObserveClient", lambda **kw: object())

    def run_backfill(**kwargs):
        calls.append(kwargs)
        return SimpleNamespace(
            status="backlog", required_routes_configured=False, all_routes_caught_up=False,
            work_performed_count=2, extraction_success=True,
            routes=(SimpleNamespace(route_id=ids[0], status="backlog"),
                    SimpleNamespace(route_id=ids[1], status="backlog")),
        )

    monkeypatch.setattr(nb, "run_live_routes", run_backfill)
    assert nb.main() == 0
    assert calls[0]["exclude_current_window"] is True
    assert calls[0]["now"] == datetime(2026, 11, 18, 0, 10, tzinfo=timezone.utc)


def test_threshold_next_window_reaches_source_post_while_previous_window_is_active():
    from observe_ingest.client import ObserveClient
    from observe_ingest.live_notebook import parse_live_config, run_live_mode
    from observe_ingest.live_routes import get_live_route

    raw = route_config("41000013")
    raw.update(processing_delay_seconds=1500, max_catchup_buckets=1,
               repair_horizon_seconds=0, max_repair_buckets=0)
    config = parse_live_config(json.dumps(raw))
    base = config.bootstrap_start
    identity = (config.route_id, config.manifest.scope_hash, config.manifest.version, "live")
    sql = IngestionSql()
    sql.progress[identity] = {
        "bootstrap_start_utc": base, "frontier_utc": base,
        "scheduler_owner": config.scheduler_owner, "active_cycle_id": None,
    }
    previous = {
        "route_id": config.route_id, "scope_hash": config.manifest.scope_hash,
        "manifest_version": config.manifest.version, "mode": "live", "cycle_id": "slow-cycle",
        "attempt_id": "slow-window", "kind": "priority", "bucket_start_utc": base,
        "bucket_end_utc": base + timedelta(minutes=5), "source_start_utc": base,
        "source_end_utc": base + timedelta(minutes=5), "status": "started",
        "started_at_utc": datetime.now(timezone.utc), "completed_at_utc": None,
        "ingest_run_id": None, "row_count": None, "row_set_hash": None,
        "source_request_started_at_utc": datetime.now(timezone.utc),
    }
    sql.receipt_sql.attempts.append(previous)
    source_posts = []
    payload = synthetic_native_payload(get_live_route("41000013"), base + timedelta(minutes=5))
    path_id = payload["path_id"]
    import json as jsonlib

    def post(url, *, params, json, **kwargs):
        pipeline = json["query"]["stages"][0]["pipeline"]
        active = next(
            attempt for attempt in sql.receipt_sql.attempts
            if attempt["kind"] == "priority" and attempt["bucket_start_utc"] == base + timedelta(minutes=5)
        )
        if "group_by(path_id)" in pipeline:
            assert (active["source_request_started_at_utc"] is not None) == bool(source_posts)
            response = {"path_id": path_id, "source_count": "1"}
        elif "group_by()" in pipeline:
            assert (active["source_request_started_at_utc"] is not None) == bool(source_posts)
            response = {"source_count": "1"}
        else:
            assert previous["status"] == "started"
            assert active["source_request_started_at_utc"] is None
            source_posts.append((params["startTime"], params["endTime"]))
            response = payload
        return SimpleNamespace(status_code=200, headers={}, text=jsonlib.dumps(response) + "\n", close=lambda: None)

    client = ObserveClient(
        session=SimpleNamespace(post=post), sleep=lambda _: None,
        base_url="https://000000000000.observeinc.com", customer_id="000000000000", token="mock",
        row_count=config.export_row_limit, max_window_split_depth=0,
    )
    scheduled_at = base + timedelta(minutes=35)
    result = run_live_mode(
        client=client, sql_executor=sql, config=config, now=scheduled_at, acquisition_only=True,
    )
    assert result.outcomes[0].status == "complete"
    output = result.outcomes[0].work.output_window
    current = next(
        attempt for attempt in sql.receipt_sql.attempts
        if attempt["kind"] == "priority" and attempt["bucket_start_utc"] == output.start
        and attempt["status"] == "complete"
    )
    assert output.start == base + timedelta(minutes=5)
    assert output.end == base + timedelta(minutes=10)
    assert source_posts == [(output.start.isoformat().replace("+00:00", "Z"),
                             output.end.isoformat().replace("+00:00", "Z"))]
    assert current["source_request_started_at_utc"] is not None
    assert previous["status"] == "started"
    assert result.frontier_after == base
