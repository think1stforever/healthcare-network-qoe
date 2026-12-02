import copy
import importlib.util
import json
import re
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from observe_ingest.live_feature_notebook import parse_live_feature_config, run_live_feature_routes
from observe_ingest.live_feature_writer import MATERIALIZATION, SOURCE_LINEAGE
from observe_ingest.live_features import build_current_feature_scope, load_live_feature_bundle, render_scoped_query
from observe_ingest.live_progress import ATTEMPT, PROGRESS
from observe_ingest.site_inventory import ExplicitSourceMapping, SourceIdentity, project_site, reconcile_sites
from tests.test_live_feature_writer import FakeSql
from tests.test_live_features import START, WINDOW, audit_row, clock_row, counter_row, wireless_poll

BUNDLE = load_live_feature_bundle()
NOW = WINDOW.end + timedelta(minutes=5)


def snapshot_scope(raw, window=WINDOW):
    snapshot = raw["scope_snapshot"]
    return build_current_feature_scope(
        site_scope=reconcile_sites(
            tuple(project_site(row) for row in snapshot["sites"]),
            tuple(SourceIdentity(**row) for row in snapshot["sources"]),
            explicit_source_mappings=tuple(ExplicitSourceMapping(tuple(row["source_key"]), row["canonical_site_id"])
                                           for row in snapshot["explicit_mappings"]),
        ),
        inventory_rows=snapshot["inventory_rows"], wireless_identity_rows=snapshot["wireless_identity_rows"],
        window=window, reference_as_of=datetime.fromisoformat(snapshot["reference_as_of_utc"].replace("Z", "+00:00")),
    )


def feature_config(route=None):
    raw = {
        "profile_kind": "live_feature_v1", "profile_epoch": "reviewed-test-epoch", "scope_hash": "",
        "bootstrap_start": START.isoformat(), "processing_delay_seconds": 300, "repair_horizon_seconds": 0,
        "max_catchup_buckets": 1, "max_repair_buckets": 0, "scheduler_owner": "manual-feature-test",
        "export_row_limit": 100,
        "scope_snapshot": {
            "scope_kind": "current_sitesite_feature_scope", "snapshot_id": "reviewed-test-snapshot",
            "captured_at_utc": START.isoformat(), "reference_as_of_utc": START.isoformat(),
            "observe_tenant_id": "000000000000",
            "sites": [{"id": "canonical-a", "site_code": "TSTAA", "site_type": "Standalone",
                       "status": "Active", "operational_status": "Operational", "campus_code": None}],
            "sources": [
                {"domain": "sdwan", "native_id": "edge-a", "source_site_code": "TSTAA",
                 "catalog_present": True, "reporting_present": True, "logical_id": "edge-a"},
                {"domain": "wireless", "native_id": "uuid-a", "source_site_code": "TSTAA",
                 "catalog_present": True, "reporting_present": True, "wireless_uuid": "uuid-a"},
            ],
            "explicit_mappings": [],
            "inventory_rows": [{"logical_id": "edge-a", "edge_name": "TSTAA-edge", "site_code": "TSTAA",
                                "valid_from_utc": "2026-11-18T00:00:00Z", "valid_to_utc": None,
                                "is_non_production": False, "is_business_partner": False}],
            "wireless_identity_rows": [{"site_id": "uuid-a", "source_site_code": "TSTAA",
                                        "source_hierarchy": "test/region/site", "source_site_type": "Standalone"}],
        },
    }
    if route is not None:
        raw["required_route_ids"] = [route]
    raw["scope_hash"] = snapshot_scope(raw).scope_hash
    return raw


def notebook():
    path = Path(__file__).parents[1] / "notebooks/observe_ingest.py"
    spec = importlib.util.spec_from_file_location("feature_entry_notebook_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class NativeSql(FakeSql):
    def __init__(self, raw):
        super().__init__()
        self.configs = {"feature-test": json.dumps(raw)}
        self.calls = []
        self.publication_failure = set()
        self.failure_recording_failure = set()

    def _progress(self, params):
        return [row for row in self.tables.get(PROGRESS, [])
                if all(row[key] == params[key] for key in ("route_id", "scope_hash", "manifest_version", "mode"))]

    def execute(self, sql, params):
        self.calls.append((sql, copy.deepcopy(params)))
        if sql.startswith("INSERT INTO " + PROGRESS):
            self.tables.setdefault(PROGRESS, []).append({
                **{key: params[key] for key in ("route_id", "scope_hash", "manifest_version", "mode")},
                "bootstrap_start_utc": params["bootstrap_start"], "frontier_utc": params["bootstrap_start"],
                "scheduler_owner": params["scheduler_owner"], "active_cycle_id": None,
            })
            return 1
        if sql.startswith("UPDATE " + PROGRESS):
            (row,) = self._progress(params)
            assert row["scheduler_owner"] == params["scheduler_owner"]
            if "frontier_before" in params:
                assert row["active_cycle_id"] == params["cycle_id"]
                if params["route_id"] in self.publication_failure:
                    raise RuntimeError("private SQL/token detail must not appear")
                if row["frontier_utc"] != params["frontier_before"]:
                    return 0
                row["frontier_utc"] = params["bucket_end"]
            elif "active_cycle_id = NULL" in sql:
                assert row["active_cycle_id"] == params["cycle_id"]
                row["active_cycle_id"] = None
            else:
                if row["active_cycle_id"] is not None:
                    return 0
                row["active_cycle_id"] = params["cycle_id"]
            return 1
        if sql.startswith("INSERT INTO " + ATTEMPT):
            row = {
                **params,
                "status": "failed" if "'failed'" in sql else "started",
                "bucket_start_utc": params["bucket_start"],
                "bucket_end_utc": params["bucket_end"],
                "source_start_utc": params["source_start"],
                "source_end_utc": params["source_end"],
                "ingest_run_id": params.get("ingest_run_id"),
                "row_count": params.get("row_count"),
                "row_set_hash": params.get("row_set_hash"),
                "source_request_started_at_utc": None,
            }
            self.tables.setdefault(ATTEMPT, []).append(row)
            return 1
        if sql.startswith("UPDATE " + ATTEMPT):
            if "source_request_started_at_utc =" in sql:
                rows = [
                    row for row in self.tables.get(ATTEMPT, [])
                    if row["attempt_id"] == params["attempt_id"]
                    and row["cycle_id"] == params["cycle_id"]
                    and row["status"] == "started"
                    and row["source_request_started_at_utc"] is None
                ]
                for row in rows:
                    row["source_request_started_at_utc"] = params["source_request_started_at_utc"]
                return len(rows)
            if "SET status = 'failed'" in sql:
                rows = [
                    row for row in self.tables.get(ATTEMPT, [])
                    if all(row[key] == params[key] for key in ("route_id", "scope_hash", "manifest_version", "mode"))
                    and row["cycle_id"] == params["cycle_id"]
                    and row["status"] == "started"
                ]
                for row in rows:
                    row["status"] = "failed"
                return len(rows)
            if params.get("status") == "failed" and params["route_id"] in self.failure_recording_failure:
                raise RuntimeError("private failure detail")
            target_id = params.get("reused_attempt_id", params.get("attempt_id"))
            rows = [
                row for row in self.tables.get(ATTEMPT, [])
                if row["attempt_id"] == target_id and row["status"] in {"started", "failed"}
            ]
            for row in rows:
                updates = {
                    k: v for k, v in params.items()
                    if not (k == "attempt_id" and "reused_attempt_id" in params)
                }
                row.update(updates)
            return len(rows)
        return super().execute(sql, params)

    def fetch_all(self, sql, params):
        self.calls.append((sql, copy.deepcopy(params)))
        if "FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_CONFIG " in sql:
            return [{"config_json": self.configs[params["config_id"]]}] if params["config_id"] in self.configs else []
        if "FROM " + PROGRESS in sql:
            return copy.deepcopy(self._progress(params))
        if "FROM " + ATTEMPT in sql and "JOIN " in sql:
            grouped = {}
            for row in self.tables.get(ATTEMPT, []):
                if (not all(row[key] == params[key] for key in ("route_id", "scope_hash", "manifest_version", "mode"))
                        or row["kind"] not in {"forward", "priority"}
                        or row["status"] not in {"complete", "empty_complete"}
                        or row["bucket_start_utc"] != params["bucket_start"]
                        or row["bucket_end_utc"] != params["bucket_end"]
                        or row["source_end_utc"] != params["bucket_end"]
                        or row["source_start_utc"] > params["bucket_start"]
                        or not row.get("ingest_run_id")):
                    continue
                if not any(
                    mat.get("ingest_run_id") == row["ingest_run_id"] and mat.get("status") == "COMPLETED"
                    for mat in self.tables.get(MATERIALIZATION, [])
                ):
                    continue
                proof = (
                    row["status"], row["row_count"], row["row_set_hash"],
                    row["bucket_end_utc"], row["source_start_utc"], row["source_end_utc"],
                )
                grouped.setdefault(proof, set()).add(row["ingest_run_id"])
            return [
                {
                    "status": proof[0], "row_count": proof[1], "row_set_hash": proof[2],
                    "bucket_end_utc": proof[3], "source_start_utc": proof[4], "source_end_utc": proof[5],
                    "linked_row_count": len(run_ids), "linked_run_count": len(run_ids),
                }
                for proof, run_ids in list(grouped.items())[:2]
            ]
        if "FROM " + ATTEMPT in sql and "JOIN " not in sql:
            rows = [
                row for row in self.tables.get(ATTEMPT, [])
                if all(row[key] == params[key] for key in ("route_id", "scope_hash", "manifest_version", "mode"))
            ]
            if "COUNT(*) AS active_count" in sql:
                kinds = {value for key, value in params.items() if key.startswith("active_kind_")}
                return [{"ACTIVE_COUNT": sum(row["status"] == "started" and row["kind"] in kinds for row in rows)}]
            if "reused_attempt_id" in params:
                rows = [row for row in rows if row["attempt_id"] == params["reused_attempt_id"]]
            elif "attempt_id" in params:
                rows = [
                    row for row in rows
                    if row["attempt_id"] == params["attempt_id"]
                    and ("cycle_id" not in params or row["cycle_id"] == params["cycle_id"])
                ]
            for key, field in (("bucket_start", "bucket_start_utc"), ("bucket_end", "bucket_end_utc"),
                               ("source_start", "source_start_utc"), ("source_end", "source_end_utc")):
                if key in params:
                    rows = [row for row in rows if row[field] == params[key]]
            return copy.deepcopy(rows)
        if "FROM " + MATERIALIZATION in sql and "LIMIT 2" in sql:
            fields = ("route_id", "scope_hash", "manifest_version", "mode", "window_start_utc", "window_end_utc",
                      "source_start_utc", "source_end_utc")
            aliases = {"source_start_utc": "source_start", "source_end_utc": "source_end"}
            bound = {field: params[field] if field in params else params[aliases[field]] for field in fields}
            selected = [row for row in self.tables.get(MATERIALIZATION, [])
                        if all(row[field] == (bound[field].replace(tzinfo=None)
                                             if isinstance(bound[field], datetime) else bound[field])
                               for field in fields)
                        and row["status"] == "COMPLETED" and row["proof"]["work_kind"] == "forward"][:2]
            return copy.deepcopy(selected)
        if sql.startswith("WITH INPUT_KEYS"):
            name = next(name for name, route in BUNDLE["routes"].items() if route["target_table"] in sql)
            params = {**params, "feature_name": name}
        return super().fetch_all(sql, params)


class Cursor:
    def __init__(self, sql):
        self.sql = sql
        self.description = None
        self.rowcount = 0
        self.rows = []
        self.closed = False

    def execute(self, statement, values):
        aliases = {"bootstrap_start_utc": "bootstrap_start", "active_cycle_id": "cycle_id",
                   "bucket_start_utc": "bucket_start", "bucket_end_utc": "bucket_end",
                   "source_start_utc": "source_start", "source_end_utc": "source_end"}
        parameters = {}
        insert = re.match(r"INSERT INTO [A-Z0-9_.]+ \(([^)]+)\) SELECT ", statement)
        inserted_columns = [column.strip() for column in insert[1].split(",")] if insert else []
        for index, (marker, value) in enumerate(zip(re.finditer(r"\?", statement), values, strict=True)):
            prefix = statement[:marker.start()]
            equality = re.search(r"([a-z_]+) (?:=|<=) $", prefix, re.IGNORECASE)
            in_clause = re.search(r"([a-z_]+)\s+IN\s*\(([^()]*)$", prefix, re.IGNORECASE)
            if equality:
                field = equality[1].lower()
                if field == "frontier_utc":
                    name = "frontier_before" if "WHERE" in prefix else "bucket_end"
                else:
                    name = aliases.get(field, field)
            elif in_clause:
                field = in_clause[1].lower()
                ordinal = in_clause[2].count(",")
                name = f"active_kind_{ordinal}" if field == "kind" else f"{field}_{ordinal}"
            elif prefix.endswith("PARSE_JSON("):
                name = "keys_payload" if statement.startswith("WITH INPUT_KEYS") else "payload"
            elif insert:
                field = inserted_columns[index]
                name = "bootstrap_start" if field == "frontier_utc" else aliases.get(field, field)
            else:
                raise AssertionError(statement)
            parameters[name] = value
        if statement.startswith(("SELECT", "WITH")):
            result = self.sql.fetch_all(statement, parameters)
            names = list(result[0]) if result else []
            self.description = [(name,) for name in names]
            self.rows = [tuple(row[name] for name in names) for row in result]
        else:
            self.rowcount = self.sql.execute(statement, parameters)
        return self

    def fetchall(self):
        return self.rows

    def close(self):
        self.closed = True


class SnowparkSession:
    def __init__(self, sql):
        self.backend = sql
        self.connection = self
        self.cursors = []
        self.context_calls = []

    def cursor(self):
        cursor = Cursor(self.backend)
        self.cursors.append(cursor)
        return cursor

    def sql(self, statement):
        self.context_calls.append(statement)
        return SimpleNamespace(collect=lambda: [tuple(self.backend.context.values())])


class Http:
    def __init__(self, *, empty=False, status=200):
        self.empty = empty
        self.status = status
        self.calls = []
        self.closed = 0
        self.fail_route = None
        self.malformed_route = None
        self.response_cap = False

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        stage = kwargs["json"]["query"]["stages"][0]
        opal = stage["pipeline"]
        templates = {render_scoped_query(query, () if query["scope_expression"] is None else
                                        ("uuid-a",) if filename == "wireless_raw.opal" else ("edge-a",)): filename
                     for filename, query in BUNDLE["queries"].items()}
        filename = templates[opal]
        values = {
            "sdwan_edge_heartbeat_5m.opal": [{**clock_row(), "edge_key_material": "edge-a", "n_success_polls": "2",
                                             "n_null_placeholder_rows": "0", "latest_poll_outcome": "SUCCESS"}],
            "sdwan_link_5m.opal": [{**clock_row(), "edge_key_material": "edge-a", "link_name_material": "uplink",
                                   "link_up": "true", "link_silent": "false", "n_link_success_polls": "2",
                                   "n_loss_samples": "0", "n_latency_samples": "1", "n_jitter_samples": "0"}],
            "sdwan_edge_quality_5m.opal": [{**clock_row(), "edge_key_material": "edge-a", "direction": "RX",
                                           "n_loss_samples": "0", "n_latency_samples": "1", "n_jitter_samples": "0"}],
            "wireless_raw.opal": [wireless_poll("2026-11-18T12:01:00.123456Z", client_count="9")],
            "qoe_collector_guard_5m.opal": [{**clock_row(), "source_family": family, "reporters_24h": "50",
                                            "stale_count": "2", "stale_share": "0.04"}
                                           for family in ("SDWAN_EDGE", "WIRELESS_SITE")],
        }
        if "audit" in filename:
            rows = [] if self.empty else [audit_row()]
        elif "counter" in filename:
            rows = [counter_row()]
        else:
            rows = values[filename] if not self.empty or filename == "qoe_collector_guard_5m.opal" else []
        if self.response_cap:
            rows *= int(kwargs["json"]["rowCount"])
        text = "not-json private data" if filename == self.malformed_route else "\n".join(map(json.dumps, rows))
        status = 206 if filename == self.fail_route else self.status
        return SimpleNamespace(status_code=status, headers={}, text=text, close=self.close)

    def close(self):
        self.closed += 1


def invoke_main(monkeypatch, raw=None, *, http=None, sql=None, changes=None):
    raw = feature_config() if raw is None else raw
    nb = notebook()
    sql = NativeSql(raw) if sql is None else sql
    session = SnowparkSession(sql)
    http = Http() if http is None else http
    params = {"INGEST_MODE": "live_feature", "HEALTH_CHECK_ONLY": "false", "LIVE_CONFIG_ID": "feature-test",
              "OBSERVE_BASE_URL": "https://000000000000.observeinc.com", "OBSERVE_CUSTOMER_ID": "000000000000"}
    params.update(changes or {})
    secret_calls = []
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": session, "params": params})
    monkeypatch.setattr(nb, "read_cred", lambda alias: secret_calls.append(alias) or ("test-token", None))
    monkeypatch.setattr(nb.requests, "Session", lambda: http)
    runner = nb.run_live_feature_routes
    monkeypatch.setattr(nb, "run_live_feature_routes", lambda **kwargs: runner(**{**kwargs, "now": NOW}))
    return nb.main(), sql, http, session, secret_calls


def test_profile_defaults_to_five_and_explicit_canary_uses_same_scope_pin():
    raw = feature_config()
    config = parse_live_feature_config(json.dumps(raw))
    assert set(config.required_route_ids) == set(BUNDLE["routes"])
    assert config.scope_hash == snapshot_scope(raw).scope_hash
    assert config.bootstrap_start == START
    assert config.reference_as_of == START
    canary = parse_live_feature_config(json.dumps(feature_config("wireless_site_5m")))
    assert canary.required_route_ids == ("wireless_site_5m",)
    assert canary.scope_hash == config.scope_hash


@pytest.mark.parametrize("mutation", [
    lambda raw: raw.update(profile_kind="raw"),
    lambda raw: raw.update(profile_kind=[]),
    lambda raw: raw.update(scope_hash="wrong"),
    lambda raw: raw.update(profile_epoch=""),
    lambda raw: raw.update(processing_delay_seconds=True),
    lambda raw: raw.update(export_row_limit=0),
    lambda raw: raw.update(max_catchup_buckets=1.5),
    lambda raw: raw.update(repair_horizon_seconds=301),
    lambda raw: raw.update(repair_horizon_seconds=600, max_repair_buckets=1),
    lambda raw: raw.update(bootstrap_start="2026-11-18T12:00:01Z"),
    lambda raw: raw.update(required_route_ids=["wireless_site_5m", "wireless_site_5m"]),
    lambda raw: raw.update(required_route_ids=["wireless_site_5m", "sdwan_link_5m"]),
    lambda raw: raw.update(required_route_ids=["41000003"]),
    lambda raw: raw.update(target_table="HEALTH_OPS_DB_PROD.STG_OBSERVE.BAD"),
    lambda raw: raw["scope_snapshot"].update(scope_kind="all_reference"),
    lambda raw: raw["scope_snapshot"].update(observe_tenant_id="wrong"),
    lambda raw: raw["scope_snapshot"].update(reference_as_of_utc="2026-11-18T12:00:00"),
    lambda raw: raw["scope_snapshot"].update(sites={}),
    lambda raw: raw["scope_snapshot"]["sites"][0].update(contacts=["not-approved"]),
    lambda raw: raw["scope_snapshot"]["sources"][0].update(catalog_present="false"),
    lambda raw: raw["scope_snapshot"]["sources"][0].update(logical_id="other"),
    lambda raw: raw["scope_snapshot"]["sources"][0].update(component_id="link"),
    lambda raw: raw["scope_snapshot"]["sources"][0].update(domain="reference"),
    lambda raw: raw["scope_snapshot"]["inventory_rows"][0].update(is_non_production=0),
    lambda raw: raw["scope_snapshot"]["inventory_rows"][0].update(valid_from_utc="invalid"),
    lambda raw: raw["scope_snapshot"]["inventory_rows"][0].update(valid_to_utc="2026-11-17T00:00:00Z"),
    lambda raw: raw["scope_snapshot"]["wireless_identity_rows"][0].update(source_site_type=7),
    lambda raw: raw["scope_snapshot"]["wireless_identity_rows"][0].update(source_hierarchy=None),
    lambda raw: raw["scope_snapshot"].update(wireless_identity_rows=[]),
    lambda raw: raw["scope_snapshot"].update(explicit_mappings=[{"source_key": "wrong", "canonical_site_id": "c"}]),
])
def test_invalid_profile_rejected_before_credentials_http_or_progress(monkeypatch, capsys, mutation):
    raw = feature_config()
    mutation(raw)
    code, sql, http, _, secret = invoke_main(monkeypatch, raw)
    assert code == 2
    assert not secret and not http.calls and not sql.tables
    assert not any("QOE_LIVE_PROGRESS" in text or "QOE_LIVE_ATTEMPT" in text for text, _ in sql.calls)
    assert "configuration rejected" in capsys.readouterr().err


def test_profile_requires_each_field_and_rejects_duplicate_json_keys():
    raw = feature_config()
    for key in raw:
        missing = copy.deepcopy(raw)
        missing.pop(key)
        with pytest.raises(ValueError):
            parse_live_feature_config(json.dumps(missing))
    for text in [json.dumps(raw).replace('"profile_kind":', '"profile_kind":"bad","profile_kind":'),
                 json.dumps(raw).replace('"scope_kind":', '"scope_kind":"bad","scope_kind":')]:
        with pytest.raises(ValueError):
            parse_live_feature_config(text)


@pytest.mark.parametrize("context", [
    {"database": "HEALTH_OPS_DB_PROD"}, {"schema": "PUBLIC"}, {"warehouse": "OTHER"},
])
def test_namespace_guard_precedes_saved_config_and_secret(monkeypatch, context):
    sql = NativeSql(feature_config())
    sql.context.update(context)
    code, sql, http, session, secret = invoke_main(monkeypatch, sql=sql)
    assert code == 2
    assert len(session.context_calls) == 1
    assert not sql.calls and not secret and not http.calls


@pytest.mark.parametrize("changes", [
    {"OBSERVE_CUSTOMER_ID": "other"}, {"OBSERVE_BASE_URL": "https://other.observeinc.com"},
    {"LIVE_CONFIG_ID": None}, {"LIVE_CONFIG": "{}"}, {"INCIDENT_ID": "historical"},
    {"OPAL_PIPELINE": "filter true"}, {"FEATURE_ROUTE_ID": "wireless_site_5m"},
    {"WINDOW_START_UTC": START.isoformat()}, {"REPLAY_MODE": "as_of_event"},
    {"HEALTH_CHECK_ONLY": "true"},
])
def test_explicit_mode_rejects_ambiguous_or_historical_parameters(monkeypatch, changes):
    code, sql, http, _, secret = invoke_main(monkeypatch, changes=changes)
    assert code == 2
    assert not secret and not http.calls and not sql.tables


def test_main_named_config_real_adapters_all_five_and_one_publication_per_route(monkeypatch, capsys):
    code, sql, http, session, secret = invoke_main(monkeypatch)
    assert code == 0
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "all_eligible_complete"
    assert result["required_routes_configured"] and result["all_routes_caught_up"]
    assert result["work_performed_count"] == 5 and result["extraction_success"]
    assert result["metric_completeness"] == "NOT_ATTESTED"
    assert result["profile_epoch"] == "reviewed-test-epoch"
    assert result["scope_hash"] == feature_config()["scope_hash"]
    assert result["reference_as_of_utc"] == START.isoformat()
    assert secret == ["cred"]
    assert len(sql.tables[MATERIALIZATION]) == 5
    assert len(sql.tables[ATTEMPT]) == 5
    assert all(row["status"] == "complete" for row in sql.tables[ATTEMPT])
    assert len(sql.tables[SOURCE_LINEAGE]) == sum(
        len(route["source_dataset_ids"]) for route in BUNDLE["routes"].values()
    )
    assert all(row["frontier_utc"] == WINDOW.end.replace(tzinfo=None) for row in sql.tables[PROGRESS])
    assert all(row["active_cycle_id"] is None for row in sql.tables[PROGRESS])
    assert all(cursor.closed for cursor in session.cursors)
    config_reads = [(statement, params) for statement, params in sql.calls if "QOE_LIVE_CONFIG " in statement]
    assert len(config_reads) == 1 and config_reads[0][1] == {"config_id": "feature-test"}
    assert "CONFIG_ID = ?" in config_reads[0][0]
    publishes = [params for statement, params in sql.calls if "frontier_utc = ?" in statement]
    assert len(publishes) == 5
    for row in sql.tables[MATERIALIZATION]:
        proof = row["proof"]
        route = BUNDLE["routes"][row["route_id"]]
        assert row["source_start_utc"] == (START - timedelta(seconds=route["lead_in_seconds"])).replace(tzinfo=None)
        assert row["source_end_utc"] == WINDOW.end.replace(tzinfo=None)
        assert proof["adapter_proof"]["status"] == "PREPARED_NOT_MATERIALIZED"
        assert proof["execution_lineage"]
        assert row["scope_hash"] == result["scope_hash"]
    assert http.closed == len(http.calls) == 13
    assert all(call[1]["timeout"][1] == 180 for call in http.calls)
    assert not any("QRC2_" in statement or "OBSERVE_RAW_LANDING" in statement for statement, _ in sql.calls)


def test_main_empty_exports_keep_coverage_and_null_metrics_not_healthy(monkeypatch, capsys):
    code, sql, http, _, _ = invoke_main(monkeypatch, http=Http(empty=True))
    assert code == 0
    result = json.loads(capsys.readouterr().out)
    assert result["extraction_success"] and result["all_routes_caught_up"]
    assert not result["data_coverage_complete"]
    assert result["coverage_status"] == "SOURCE_GAPS_OR_EXCLUSIONS"
    assert result["metric_completeness"] == "NOT_ATTESTED"
    wireless = sql.tables["HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_FEAT_WIRELESS_SITE_5M"][0]
    assert wireless["n_site_samples"] == 0
    assert wireless["client_count"] is None and wireless["issue_count"] is None
    assert len(http.calls) == 13
    network = [row for row in sql.tables[MATERIALIZATION] if row["route_id"].startswith("sdwan_")]
    assert len(network) == 3 and all(row["row_count"] == 0 for row in network)
    assert all(row["proof"]["adapter_proof"]["coverage"]["missing_series_count"] == 1 for row in network)


def test_main_publication_failure_preserves_receipt_and_continues_other_routes(monkeypatch, capsys):
    sql = NativeSql(feature_config())
    sql.publication_failure.add("sdwan_link_5m")
    code, sql, _, _, _ = invoke_main(monkeypatch, sql=sql)
    assert code == 1
    result = json.loads(capsys.readouterr().out)
    link = next(route for route in result["routes"] if route["route_id"] == "sdwan_link_5m")
    assert link["status"] == "publication_failed"
    assert link["committed_materializations"][0]["feature_materialization_id"]
    assert link["extraction_success"]
    assert not result["all_routes_caught_up"]
    assert "private" not in json.dumps(result)
    assert len(sql.tables[MATERIALIZATION]) == 5
    assert all(row["status"] == "COMPLETED" for row in sql.tables[MATERIALIZATION])
    for row in sql.tables[PROGRESS]:
        assert row["frontier_utc"] == (START if row["route_id"] == "sdwan_link_5m" else WINDOW.end).replace(tzinfo=None)
        assert row["active_cycle_id"] is None


def test_main_raw_live_does_not_silently_dispatch_feature_profile(monkeypatch, capsys):
    code, sql, http, _, secret = invoke_main(monkeypatch, changes={"INGEST_MODE": "live"})
    assert code == 2
    assert not secret and not http.calls and not sql.tables
    assert "live configuration rejected" in capsys.readouterr().err


@pytest.mark.parametrize("setting,expected", [
    ({"status": 401}, "failed"), ({"status": 206}, "partial"), ({"response_cap": True}, "cap"),
    ({"malformed_route": "wireless_raw.opal"}, "failed"),
])
def test_source_failures_are_not_empty_success_or_frontier_advance(monkeypatch, capsys, setting, expected):
    http = Http()
    for key, value in setting.items():
        setattr(http, key, value)
    code, sql, http, _, _ = invoke_main(monkeypatch, feature_config("wireless_site_5m"), http=http)
    assert code == 1
    result = json.loads(capsys.readouterr().out)
    assert result["routes"][0]["outcomes"][0]["status"] == expected
    assert not result["extraction_success"] and not result["data_coverage_complete"]
    assert sql.tables[PROGRESS][0]["frontier_utc"] == START.replace(tzinfo=None)
    assert not sql.tables.get(MATERIALIZATION)
    assert len(http.calls) == 1
    assert "private" not in json.dumps(result)


def test_one_route_failure_does_not_cancel_later_route(monkeypatch, capsys):
    http = Http()
    http.fail_route = "sdwan_link_5m.opal"
    code, sql, _, _, _ = invoke_main(monkeypatch, http=http)
    assert code == 1
    result = json.loads(capsys.readouterr().out)
    assert len(result["routes"]) == 5
    assert result["routes"][-1]["status"] == "all_eligible_complete"
    assert len(sql.tables[MATERIALIZATION]) == 4
    assert next(row for row in sql.tables[PROGRESS] if row["route_id"] == "sdwan_link_5m")["frontier_utc"] == (
        START.replace(tzinfo=None)
    )


def test_explicit_one_route_canary_and_caught_up_retry_do_not_read_secret_twice(monkeypatch, capsys):
    raw = feature_config("wireless_site_5m")
    first, sql, _, _, _ = invoke_main(monkeypatch, raw)
    assert first == 0
    result = json.loads(capsys.readouterr().out)
    assert not result["required_routes_configured"]
    assert result["work_performed_count"] == 1
    second, sql, http, _, secret = invoke_main(monkeypatch, raw, sql=sql)
    assert second == 0
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "no_work" and result["all_routes_caught_up"]
    assert result["work_performed_count"] == 0
    assert result["coverage_status"] == "NOT_EVALUATED" and not result["data_coverage_complete"]
    assert not secret and not http.calls
    assert len(sql.tables[MATERIALIZATION]) == 1


def test_publication_and_failure_recording_failure_preserves_commits_and_later_routes(monkeypatch, capsys):
    sql = NativeSql(feature_config())
    sql.publication_failure.add("sdwan_link_5m")
    sql.failure_recording_failure.add("sdwan_link_5m")
    code, sql, _, _, _ = invoke_main(monkeypatch, sql=sql)
    assert code == 1
    result = json.loads(capsys.readouterr().out)
    link = next(route for route in result["routes"] if route["route_id"] == "sdwan_link_5m")
    assert link["status"] == "publication_unconfirmed"
    assert link["work_performed_count"] == 1
    assert len(link["committed_materializations"]) == 1
    assert link["committed_materializations"][0]["publication_confirmed"] is False
    assert len(sql.tables[MATERIALIZATION]) == 5
    assert result["routes"][-1]["status"] == "all_eligible_complete"
    assert "private" not in json.dumps(result)


def seed_progress(sql, raw, frontiers):
    sql.tables[PROGRESS] = [{
        "route_id": name, "scope_hash": raw["scope_hash"], "manifest_version": BUNDLE["version"], "mode": "live",
        "bootstrap_start_utc": datetime.fromisoformat(raw["bootstrap_start"]), "frontier_utc": frontier,
        "scheduler_owner": raw["scheduler_owner"], "active_cycle_id": None,
    } for name, frontier in frontiers.items()]


def test_last_selected_route_scope_drift_blocks_all_route_claims_and_credentials(monkeypatch, capsys):
    raw = feature_config()
    raw["scope_snapshot"]["inventory_rows"][0]["valid_to_utc"] = WINDOW.end.isoformat()
    raw["scope_hash"] = snapshot_scope(raw).scope_hash
    sql = NativeSql(raw)
    seed_progress(sql, raw, {name: WINDOW.end if name == "wireless_site_5m" else START for name in BUNDLE["routes"]})
    before = copy.deepcopy(sql.tables)
    nb = notebook()
    session, http, secret = SnowparkSession(sql), Http(), []
    p = {"INGEST_MODE": "live_feature", "LIVE_CONFIG_ID": "feature-test",
         "OBSERVE_BASE_URL": nb.APPROVED_OBSERVE_BASE_URL, "OBSERVE_CUSTOMER_ID": nb.APPROVED_OBSERVE_CUSTOMER_ID}
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": session, "params": p})
    monkeypatch.setattr(nb, "read_cred", lambda *_: secret.append(True))
    monkeypatch.setattr(nb.requests, "Session", lambda: http)
    runner = nb.run_live_feature_routes
    monkeypatch.setattr(nb, "run_live_feature_routes", lambda **kw: runner(**{**kw, "now": NOW + timedelta(minutes=5)}))
    assert nb.main() == 2
    assert sql.tables == before and not secret and not http.calls
    assert all(not text.startswith(("BEGIN", "INSERT", "UPDATE")) for text, _ in sql.calls)
    error = capsys.readouterr().err
    assert "scope_drift" in error and "explicit_profile_cutover" in error


def test_preflight_only_scans_supplied_transition_points_in_bounded_work_not_historical_bootstrap(monkeypatch):
    import observe_ingest.live_feature_notebook as entry

    raw = feature_config("wireless_site_5m")
    raw["bootstrap_start"] = "2000-01-01T00:00:00+00:00"
    sql = NativeSql(raw)
    seed_progress(sql, raw, {"wireless_site_5m": START})
    config = parse_live_feature_config(json.dumps(raw))
    calls = []
    build = entry.build_current_feature_scope
    monkeypatch.setattr(entry, "build_current_feature_scope", lambda **kw: calls.append(kw["window"]) or build(**kw))
    from observe_ingest.client import ObserveClient

    http = Http(empty=True)
    result = run_live_feature_routes(
        config=config, sql_executor=sql, now=NOW,
        client_factory=lambda: ObserveClient(session=http, sleep=lambda _: None,
            base_url="https://000000000000.observeinc.com", customer_id="000000000000", token="test", row_count=100,
            max_window_split_depth=0),
    )
    assert result["status"] == "all_eligible_complete"
    assert calls == [WINDOW, WINDOW]


def test_repair_window_classification_drift_rejected_before_any_route_write():
    from observe_ingest.live_feature_notebook import FeatureScopeDrift

    raw = feature_config("wireless_site_5m")
    raw.update(bootstrap_start=(START - timedelta(minutes=5)).isoformat(), max_catchup_buckets=0,
               repair_horizon_seconds=600, max_repair_buckets=2)
    raw["scope_snapshot"]["inventory_rows"][0]["valid_from_utc"] = START.isoformat()
    sql = NativeSql(raw)
    seed_progress(sql, raw, {"wireless_site_5m": WINDOW.end})
    with pytest.raises(FeatureScopeDrift):
        run_live_feature_routes(config=parse_live_feature_config(json.dumps(raw)), sql_executor=sql, now=NOW,
                                client_factory=lambda: pytest.fail("no feature source on drift"))
    assert all(not text.startswith(("BEGIN", "INSERT", "UPDATE")) for text, _ in sql.calls)


def test_finite_midrange_inventory_transition_cannot_hide_behind_matching_endpoints():
    from observe_ingest.live_feature_notebook import FeatureScopeDrift

    raw = feature_config("wireless_site_5m")
    raw["max_catchup_buckets"] = 4
    conflict = {**raw["scope_snapshot"]["inventory_rows"][0], "is_non_production": True,
                "valid_from_utc": "2026-11-18T12:05:01Z", "valid_to_utc": "2026-11-18T12:09:59Z"}
    raw["scope_snapshot"]["inventory_rows"].append(conflict)
    sql = NativeSql(raw)
    with pytest.raises(FeatureScopeDrift):
        run_live_feature_routes(config=parse_live_feature_config(json.dumps(raw)), sql_executor=sql,
                                now=NOW + timedelta(minutes=15), client_factory=lambda: pytest.fail("source read"))
    assert not sql.tables


def test_actual_callback_rebuild_rejects_drift_even_if_frontier_changed_after_preflight(monkeypatch):
    import observe_ingest.live_feature_notebook as entry

    raw = feature_config("wireless_site_5m")
    config = parse_live_feature_config(json.dumps(raw))
    sql = NativeSql(raw)
    builder = entry.build_current_feature_scope
    count = 0

    def drift(**kwargs):
        nonlocal count
        count += 1
        if count == 2:
            kwargs["inventory_rows"] = [{**config.inventory_rows[0], "is_non_production": True}]
        return builder(**kwargs)

    monkeypatch.setattr(entry, "build_current_feature_scope", drift)
    result = run_live_feature_routes(config=config, sql_executor=sql, now=NOW,
                                    client_factory=lambda: pytest.fail("source read after drift"))
    assert result["routes"][0]["status"] == "scope_drift"
    assert result["routes"][0]["action"] == "review_reference_classifications_and_explicit_profile_cutover"
    assert not sql.tables.get(MATERIALIZATION)
    assert sql.tables[PROGRESS][0]["frontier_utc"] == START


def test_reporting_or_reference_refresh_retains_progress_scope_but_changes_context():
    raw = feature_config()
    before = parse_live_feature_config(json.dumps(raw))
    raw["profile_epoch"] = "new-review-label"
    raw["scope_snapshot"]["reference_as_of_utc"] = WINDOW.end.isoformat()
    raw["scope_snapshot"]["captured_at_utc"] = WINDOW.end.isoformat()
    raw["scope_snapshot"]["sources"][0]["reporting_present"] = False
    after = parse_live_feature_config(json.dumps(raw))
    assert before.scope_hash == after.scope_hash
    assert before.reference_as_of != after.reference_as_of
    assert before.site_scope != after.site_scope

def test_forward_publication_retry_reuses_verified_commit_without_secret_or_new_facts(monkeypatch, capsys):
    raw = feature_config("wireless_site_5m")
    sql = NativeSql(raw)
    sql.publication_failure.add("wireless_site_5m")
    assert invoke_main(monkeypatch, raw, sql=sql)[0] == 1
    first = json.loads(capsys.readouterr().out)
    original_id = first["routes"][0]["committed_materializations"][0]["feature_materialization_id"]
    sql.publication_failure.clear()
    second, sql, http, _, secret = invoke_main(monkeypatch, raw, sql=sql)
    result = json.loads(capsys.readouterr().out)
    assert second == 0, json.dumps(result, indent=2)
    assert not secret and not http.calls
    assert len(sql.tables[MATERIALIZATION]) == 1
    assert len(sql.tables["HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_FEAT_WIRELESS_SITE_5M"]) == 1
    route = result["routes"][0]
    assert route["outcomes"][0]["reused"] is True
    assert route["extraction_success"] and route["data_coverage_complete"]
    saved = route["committed_materializations"][0]
    assert saved["feature_materialization_id"] == original_id and saved["publication_confirmed"]
    assert sql.tables[PROGRESS][0]["frontier_utc"] == WINDOW.end.replace(tzinfo=None)


def test_profile_provenance_is_durable_in_native_materialization_and_source_lineage(monkeypatch, capsys):
    raw = feature_config()
    code, sql, _, _, _ = invoke_main(monkeypatch, raw)
    assert code == 0
    capsys.readouterr()
    for row in sql.tables[MATERIALIZATION]:
        provenance = row["proof"]["adapter_proof"]["entrypoint_provenance"]
        assert provenance["config_id"] == "feature-test"
        assert len(provenance["config_sha256"]) == 64
        assert provenance["profile_epoch"] == raw["profile_epoch"]
        assert provenance["scope_snapshot_id"] == raw["scope_snapshot"]["snapshot_id"]
        assert provenance["captured_at_utc"] == START.isoformat()
        assert provenance["reference_as_of_utc"] == START.isoformat()
        sources = [source for source in sql.tables[SOURCE_LINEAGE]
                   if source["feature_materialization_id"] == row["feature_materialization_id"]]
        assert sources and all(source["source_detail"]["entrypoint_provenance"] == provenance for source in sources)


@pytest.mark.parametrize("change", ["ambiguous", "reference", "epoch", "config_id", "tampered_facts"])
def test_forward_retry_fails_closed_for_ambiguous_mismatched_or_invalid_completed_input(monkeypatch, capsys, change):
    raw = feature_config("wireless_site_5m")
    sql = NativeSql(raw)
    sql.publication_failure.add("wireless_site_5m")
    assert invoke_main(monkeypatch, raw, sql=sql)[0] == 1
    capsys.readouterr()
    changes = {}
    if change == "ambiguous":
        sql.tables[MATERIALIZATION].append(copy.deepcopy(sql.tables[MATERIALIZATION][0]))
    elif change == "reference":
        raw["scope_snapshot"]["reference_as_of_utc"] = WINDOW.end.isoformat()
    elif change == "epoch":
        raw["profile_epoch"] = "different-review"
    elif change == "config_id":
        changes["LIVE_CONFIG_ID"] = "other-reviewed-config"
        sql.configs["other-reviewed-config"] = json.dumps(raw)
    else:
        sql.tables["HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_FEAT_WIRELESS_SITE_5M"][0]["n_site_samples"] = 999
    sql.configs["feature-test"] = json.dumps(raw)
    before = len(sql.tables[MATERIALIZATION])
    sql.publication_failure.clear()
    code, sql, http, _, secret = invoke_main(monkeypatch, raw, sql=sql, changes=changes)
    result = json.loads(capsys.readouterr().out)
    assert code == 1
    assert not secret and not http.calls
    assert len(sql.tables[MATERIALIZATION]) == before
    assert sql.tables[PROGRESS][0]["frontier_utc"] == START.replace(tzinfo=None)
    assert not result["extraction_success"] and not result["all_routes_caught_up"]


def test_repair_keeps_new_revision_instead_of_reusing_completed_forward(monkeypatch, capsys):
    raw = feature_config("wireless_site_5m")
    raw.update(repair_horizon_seconds=300, max_repair_buckets=1)
    code, sql, _, _, _ = invoke_main(monkeypatch, raw)
    assert code == 0
    capsys.readouterr()
    code, sql, http, _, secret = invoke_main(monkeypatch, raw, sql=sql)
    result = json.loads(capsys.readouterr().out)
    assert code == 0 and http.calls and secret
    assert len(sql.tables[MATERIALIZATION]) == 2
    assert {row["proof"]["work_kind"] for row in sql.tables[MATERIALIZATION]} == {"forward", "repair"}
    assert result["routes"][0]["outcomes"][0]["kind"] == "repair"
    assert not result["routes"][0]["outcomes"][0]["reused"]


def observed_feature_config():
    from dataclasses import asdict

    from observe_ingest.live_features import build_current_feature_scope
    from tests.test_live_features import observed_evidence
    raw = feature_config("wireless_site_5m")
    snap = raw["scope_snapshot"]
    snap["sources"] = [snap["sources"][1] | {"catalog_present": False}]
    snap["inventory_rows"] = []
    evidence = observed_evidence(project_site(snap["sites"][0]), native_id="uuid-a")
    snap["presence_policy"] = "catalog_or_accepted_observed_wireless_v1"
    snap["observed_source_evidence"] = [asdict(evidence)]
    scope = build_current_feature_scope(
        site_scope=reconcile_sites(tuple(project_site(row) for row in snap["sites"]),
                                   tuple(SourceIdentity(**row) for row in snap["sources"])),
        inventory_rows=[], wireless_identity_rows=snap["wireless_identity_rows"], window=WINDOW,
        reference_as_of=START, presence_policy=snap["presence_policy"], observed_source_evidence=(evidence,))
    raw["scope_hash"] = scope.scope_hash
    return raw


class ObservedSql(NativeSql):
    def __init__(self, raw):
        super().__init__(raw)
        self.bad_receipt = False
        self.bad_member = False

    def fetch_all(self, sql, params):
        if "QOE_LIVE_RAW_RECEIPT R" in sql and "FROM " + ATTEMPT not in sql:
            self.calls.append((sql, copy.deepcopy(params)))
            if self.bad_receipt:
                return []
            return [{"row_count": 1, "row_set_hash": "b" * 64, "context_hash": "a" * 64}]
        if "QOE_LIVE_RAW_MEMBER M" in sql:
            self.calls.append((sql, copy.deepcopy(params)))
            if self.bad_member:
                return []
            return [{"site_id": "uuid-a", "source_site_code": "TSTAA", "source_hierarchy": "test/region/site",
                     "source_site_type": "Standalone"}]
        return super().fetch_all(sql, params)


def test_observed_profile_requires_evidence_new_hash_and_verified_landed_membership(monkeypatch, capsys):
    raw = observed_feature_config()
    parsed = parse_live_feature_config(json.dumps(raw))
    assert not parsed.site_scope.resolutions[0].source.catalog_present
    old = copy.deepcopy(raw)
    old["scope_hash"] = feature_config("wireless_site_5m")["scope_hash"]
    with pytest.raises(ValueError):
        parse_live_feature_config(json.dumps(old))
    sql = ObservedSql(raw)
    code, sql, http, _, _ = invoke_main(monkeypatch, raw, sql=sql)
    assert code == 0 and len(http.calls) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["work_performed_count"] == 1
    receipt = sql.tables[MATERIALIZATION][0]
    assert receipt["row_count"] == 1
    reconciliation = receipt["proof"]["adapter_proof"]["reconciliation"]
    assert not reconciliation["source_outcomes"][0]["catalog_present"]
    assert reconciliation["domains"]["wireless"]["catalog_status"] == "INCOMPLETE_INDEPENDENT_CATALOG"
    statements = [statement for statement, _ in sql.calls]
    assert next(i for i,s in enumerate(statements) if "QOE_LIVE_RAW_MEMBER M" in s) < next(
        i for i,s in enumerate(statements) if s.startswith("INSERT INTO " + PROGRESS))


@pytest.mark.parametrize("failure", ["bad_receipt", "bad_member"])
def test_unverified_observed_snapshot_fails_before_client_or_progress(monkeypatch, failure):
    raw = observed_feature_config()
    sql = ObservedSql(raw)
    setattr(sql, failure, True)
    code, sql, http, _, _ = invoke_main(monkeypatch, raw, sql=sql)
    assert code == 2 and not http.calls and not sql.tables


def test_observed_snapshot_capture_changes_context_not_identity_hash():
    raw = observed_feature_config()
    changed = copy.deepcopy(raw)
    changed["scope_snapshot"]["captured_at_utc"] = (START + timedelta(minutes=1)).isoformat()
    before, after = [parse_live_feature_config(json.dumps(value)) for value in (raw, changed)]
    assert before.scope_hash == after.scope_hash
    assert before.config_sha256 != after.config_sha256


@pytest.mark.parametrize("mutation", [
    lambda snap: snap.update(presence_policy=True),
    lambda snap: snap.update(presence_policy="unknown"),
    lambda snap: snap.update(observed_source_evidence=True),
    lambda snap: snap.update(observed_source_evidence=[True]),
    lambda snap: snap["observed_source_evidence"][0].update(source_dataset_id="41000001"),
    lambda snap: snap["observed_source_evidence"][0].update(accepted_ingest_run_id=True),
    lambda snap: snap["observed_source_evidence"].append(snap["observed_source_evidence"][0].copy()),
    lambda snap: snap["observed_source_evidence"][0].update(authoritative=True),
])
def test_observed_config_rejects_unbound_or_boolean_evidence(mutation):
    raw = observed_feature_config()
    mutation(raw["scope_snapshot"])
    with pytest.raises(ValueError):
        parse_live_feature_config(json.dumps(raw))


@pytest.mark.parametrize("failure", ["context", "hash", "empty", "duplicate", "hierarchy"])
def test_observed_runtime_evidence_mismatch_cannot_claim_progress(monkeypatch, failure):
    raw = observed_feature_config()
    sql = ObservedSql(raw)
    original = sql.fetch_all
    def changed(statement, params):
        rows = original(statement, params)
        if "QOE_LIVE_RAW_RECEIPT R" in statement:
            if failure == "context":
                rows[0]["context_hash"] = "c" * 64
            elif failure == "hash":
                rows[0]["row_set_hash"] = "c" * 64
            elif failure == "empty":
                rows[0]["row_count"] = 0
        if "QOE_LIVE_RAW_MEMBER M" in statement:
            if failure == "duplicate":
                rows *= 2
            elif failure == "hierarchy":
                rows[0]["source_hierarchy"] = "unproved/site"
        return rows
    sql.fetch_all = changed
    code, sql, http, _, secret = invoke_main(monkeypatch, raw, sql=sql)
    assert code == 2 and not http.calls and not secret and not sql.tables


def test_observed_snapshot_failed_or_empty_export_is_not_healthy(monkeypatch, capsys):
    raw = observed_feature_config()
    sql = ObservedSql(raw)
    code, sql, _, _, _ = invoke_main(monkeypatch, raw, sql=sql, http=Http(empty=True))
    result = json.loads(capsys.readouterr().out)
    assert code == 0 and not result["data_coverage_complete"]
    batch = sql.tables[MATERIALIZATION][0]
    assert batch["proof"]["adapter_proof"]["coverage"]["missing_series_count"] == 1
    code, sql, _, _, _ = invoke_main(monkeypatch, raw, sql=ObservedSql(raw), http=Http(status=503))
    result = json.loads(capsys.readouterr().out)
    assert code == 1 and not result["extraction_success"] and not result["data_coverage_complete"]
    assert not sql.tables.get(MATERIALIZATION)


class GroupedEvidenceSql:
    def __init__(self, config, mutation=None):
        self.identities = {row["site_id"]: row for row in config.wireless_identity_rows}
        self.evidence = {row.native_id: row for row in config.observed_source_evidence}
        self.calls = []
        self.mutation = mutation

    def fetch_all(self, statement, params):
        self.calls.append((statement, copy.deepcopy(params)))
        if "QOE_LIVE_RAW_RECEIPT R" in statement:
            evidence = next(row for row in self.evidence.values()
                            if row.accepted_ingest_run_id == params["ingest_run_id"])
            result = [{"row_count": len(self.identities), "row_set_hash": evidence.accepted_row_set_hash,
                       "context_hash": evidence.source_context_hash}]
            if self.mutation == "ambiguous_receipt":
                result *= 2
            return result
        assert "QOE_LIVE_RAW_MEMBER M" in statement
        assert "L.landing_key = M.landing_key AND L.payload_hash = M.payload_hash" in statement
        assert "FLATTEN(INPUT => PARSE_JSON(%(native_ids_json)s))" in statement
        assert "SELECT DISTINCT site_id, source_site_code, source_hierarchy, source_site_type" in statement
        native_ids = json.loads(params["native_ids_json"])
        assert len(set(native_ids)) == len(native_ids)
        assert "LIMIT " + str(len(native_ids) + 1) == statement[statement.rindex("LIMIT "):]
        assert all(self.evidence[native].accepted_ingest_run_id == params["ingest_run_id"]
                   and self.evidence[native].source_dataset_id == params["source_dataset_id"]
                   and self.evidence[native].source_context_hash == params["context_hash"] for native in native_ids)
        result = [copy.deepcopy(self.identities[native]) for native in reversed(native_ids)]
        if self.mutation == "missing":
            result.pop()
        elif self.mutation == "extra":
            result.append({**result[0], "site_id": "unexpected"})
        elif self.mutation == "conflict":
            result.append({**result[0], "source_hierarchy": "changed"})
        elif self.mutation == "duplicate":
            result.append(copy.deepcopy(result[0]))
        elif self.mutation in {"source_site_code", "source_hierarchy", "source_site_type"}:
            result[0][self.mutation] = "changed"
        elif self.mutation == "lost_null":
            result[0]["source_site_type"] = "invented"
        elif self.mutation == "null_code":
            result[0]["source_site_code"] = None
        return result


def grouped_evidence_config(count=1, groups=1, *, null_type=False):
    from dataclasses import replace

    config = parse_live_feature_config(json.dumps(observed_feature_config()))
    evidence = config.observed_source_evidence[0]
    identity = config.wireless_identity_rows[0]
    return replace(config,
                   observed_source_evidence=tuple(replace(evidence, native_id=f"uuid-{index:03}",
                                                         accepted_ingest_run_id=f"accepted-{index % groups}")
                                                  for index in range(count)),
                   wireless_identity_rows=tuple({**identity, "site_id": f"uuid-{index:03}",
                                                  "source_site_type": None if null_type
                                                  else identity["source_site_type"]}
                                                 for index in range(count)))


@pytest.mark.parametrize("count,groups", [(1, 1), (387, 1), (4, 2)])
def test_grouped_observed_evidence_reads_once_per_exact_group(count, groups):
    from observe_ingest.live_feature_notebook import _verify_observed_membership

    config = grouped_evidence_config(count, groups)
    sql = GroupedEvidenceSql(config)
    _verify_observed_membership(sql, config)
    assert len(sql.calls) == 2 * groups
    assert sum("QOE_LIVE_RAW_RECEIPT R" in statement for statement, _ in sql.calls) == groups
    assert sum(len(json.loads(params["native_ids_json"])) for statement, params in sql.calls
               if "QOE_LIVE_RAW_MEMBER M" in statement) == count


@pytest.mark.parametrize("mutation", ["ambiguous_receipt", "missing", "extra", "conflict", "duplicate",
                                     "source_site_code", "source_hierarchy", "source_site_type", "null_code"])
def test_grouped_observed_evidence_rejects_bad_native_projection(mutation):
    from observe_ingest.live_feature_notebook import FeatureConfigurationError, _verify_observed_membership

    config = grouped_evidence_config(3)
    with pytest.raises(FeatureConfigurationError):
        _verify_observed_membership(GroupedEvidenceSql(config, mutation), config)


def test_grouped_observed_evidence_preserves_null_type_exactly():
    from observe_ingest.live_feature_notebook import FeatureConfigurationError, _verify_observed_membership

    config = grouped_evidence_config(3, null_type=True)
    _verify_observed_membership(GroupedEvidenceSql(config), config)
    with pytest.raises(FeatureConfigurationError):
        _verify_observed_membership(GroupedEvidenceSql(config, "lost_null"), config)


@pytest.mark.parametrize("field,value", [("source_context_hash", "c" * 64), ("accepted_row_set_hash", "d" * 64)])
def test_grouped_observed_evidence_rejects_conflicting_binding_before_sql(field, value):
    from dataclasses import replace

    from observe_ingest.live_feature_notebook import FeatureConfigurationError, _verify_observed_membership

    config = grouped_evidence_config(2)
    evidence = config.observed_source_evidence
    config = replace(config, observed_source_evidence=(evidence[0], replace(evidence[1], **{field: value})))
    sql = GroupedEvidenceSql(config)
    with pytest.raises(FeatureConfigurationError):
        _verify_observed_membership(sql, config)
    assert not sql.calls


def test_grouped_observed_evidence_rejects_duplicate_assignment_before_sql():
    from dataclasses import replace

    from observe_ingest.live_feature_notebook import FeatureConfigurationError, _verify_observed_membership

    config = grouped_evidence_config(2, 2)
    evidence = config.observed_source_evidence
    config = replace(config, observed_source_evidence=(
        evidence[0], replace(evidence[1], native_id=evidence[0].native_id)))
    sql = GroupedEvidenceSql(config)
    with pytest.raises(FeatureConfigurationError):
        _verify_observed_membership(sql, config)
    assert not sql.calls


def test_grouped_catalog_only_profile_adds_no_membership_reads():
    from observe_ingest.live_feature_notebook import _verify_observed_membership

    config = parse_live_feature_config(json.dumps(feature_config()))
    sql = GroupedEvidenceSql(config)
    _verify_observed_membership(sql, config)
    assert not sql.calls


def test_grouped_observed_single_uuid_keeps_prepared_proof_and_source_bytes(monkeypatch):
    from dataclasses import replace

    import observe_ingest.live_feature_notebook as entry
    import observe_ingest.live_runtime as runtime
    from observe_ingest.live_feature_writer import write_prepared_features
    from observe_ingest.live_features import prepare_bucket
    from tests.test_live_features import ExportClient, wireless_poll, work_for

    raw = observed_feature_config()
    config = parse_live_feature_config(json.dumps(raw))
    scope = entry._scope_for(config, WINDOW)
    expected_client = ExportClient([wireless_poll("2026-11-18T12:01:00.123456Z", client_count="9")])
    expected = prepare_bucket(expected_client, work_for("wireless_site_5m", scope, BUNDLE), scope, bundle=BUNDLE)
    provenance = entry._provenance(config, "feature-test")
    expected = replace(expected, proof={**expected.proof, "entrypoint_provenance": provenance},
                       source_identities=tuple({**source, "source_detail": {
                           **source["source_detail"], "entrypoint_provenance": provenance,
                       }} for source in expected.source_identities))
    prepared = []

    def capture(sql, work, batch):
        prepared.append(batch)
        return write_prepared_features(sql, work, batch)

    monkeypatch.setattr(entry, "write_prepared_features", capture)
    ids = iter(["cycle", "attempt"])
    monkeypatch.setattr(runtime, "new_run_id", lambda: next(ids))
    client = ExportClient([wireless_poll("2026-11-18T12:01:00.123456Z", client_count="9")])
    result = entry.run_live_feature_routes(config=config, config_id="feature-test", sql_executor=ObservedSql(raw),
                                           now=NOW, client_factory=lambda: client)
    assert result["extraction_success"]
    assert prepared == [expected]
    assert client.calls == expected_client.calls
    assert config.config_sha256 == parse_live_feature_config(json.dumps(raw)).config_sha256


def test_grouped_observed_evidence_keeps_distinct_group_contexts_and_rereads_each_call():
    from dataclasses import replace

    from observe_ingest.live_feature_notebook import _verify_observed_membership

    config = grouped_evidence_config(2, 2)
    config = replace(config, observed_source_evidence=(config.observed_source_evidence[0], replace(
        config.observed_source_evidence[1], source_context_hash="e" * 64, accepted_row_set_hash="f" * 64)))
    sql = GroupedEvidenceSql(config)
    _verify_observed_membership(sql, config)
    _verify_observed_membership(sql, config)
    assert len(sql.calls) == 8
    receipts = [params for statement, params in sql.calls if "QOE_LIVE_RAW_RECEIPT R" in statement]
    assert {(params["ingest_run_id"], params["context_hash"], params["row_set_hash"]) for params in receipts} == {
        ("accepted-0", "a" * 64, "b" * 64), ("accepted-1", "e" * 64, "f" * 64)}
