import importlib.util
from datetime import datetime, timezone
from pathlib import Path

import pytest

from observe_ingest.route_manifest import load_route_manifest

_NB = Path(__file__).parent.parent.parent / "notebooks" / "observe_ingest.py"


def _load_notebook():
    spec = importlib.util.spec_from_file_location("observe_ingest_notebook", _NB)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Cur:
    def __init__(self):
        self.params = None
        self.rowcount = 1
        self.description = None
        self.sql = None

    def execute(self, sql, params):
        if not isinstance(params, list):
            raise TypeError("Binding parameters must be a list")
        assert "%(" not in sql
        if any(value is None for value in params):
            raise ValueError("notebook proxy would stringify NULL as None")
        self.sql = sql
        self.params = params

    def close(self):
        pass


class _Conn:
    def __init__(self, cur):
        self._cur = cur

    def cursor(self):
        return self._cur


class _Sess:
    def __init__(self, cur):
        self.connection = _Conn(cur)


def test_executor_binds_datetimes_as_naive_utc():
    nb = _load_notebook()
    cur = _Cur()
    ex = nb._SnowparkSqlExecutor(_Sess(cur))
    aware = datetime(2026, 4, 30, 12, tzinfo=timezone.utc)
    ex.execute("INSERT SELECT %(source_event_time)s, %(run_id)s, %(source_event_time)s",
               {"source_event_time": aware, "run_id": "R1"})
    bound = cur.params[0]
    assert bound == datetime(2026, 4, 30, 12)
    assert bound.tzinfo is None
    assert cur.params == [bound, "R1", bound]
    assert cur.sql == "INSERT SELECT ?, ?, ?"


def test_parse_utc_requires_an_explicit_utc_offset():
    import pytest

    nb = _load_notebook()
    with pytest.raises(ValueError, match="explicit UTC"):
        nb._parse_utc("2026-04-30T12:00:00")
    assert nb._parse_utc("2026-04-30T12:00:00Z") == datetime(2026, 4, 30, 12, tzinfo=timezone.utc)


def test_health_check_summary_names_manifest_routes_without_error_details():
    from observe_ingest.health_check import DatasetHealth, HealthCheckReport
    from observe_ingest.types import Window

    nb = _load_notebook()
    manifest = load_route_manifest()
    window = Window(
        datetime(2026, 4, 30, 12, tzinfo=timezone.utc),
        datetime(2026, 4, 30, 12, 5, tzinfo=timezone.utc),
    )
    report = HealthCheckReport(
        manifest_version="qoe-v1.0.0",
        window=window,
        status="partial",
        datasets=(
            DatasetHealth(
                dataset_id="41000001",
                status="failure",
                discovered=False,
                rows_observed=0,
                row_cap_reached=False,
                error_class="auth",
                error_message="auth_failure",
            ),
        ),
    )
    summary = nb._health_check_summary(report, manifest)
    assert "manifest_version=qoe-v1.0.0" in summary
    assert "route_class=raw_required" in summary
    assert "route_index=1" in summary
    assert "window_start_utc=2026-04-30T12:00:00Z" in summary
    assert "window_end_utc=2026-04-30T12:05:00Z" in summary
    assert "41000001" in summary
    assert "error_class=auth" in summary
    assert "raw-payload" not in summary


def test_notebook_requires_approved_observe_endpoint_before_reading_secret(monkeypatch, capsys):
    nb = _load_notebook()
    params = {
        "DATASET_ID": "41000001",
        "WINDOW_START_UTC": "2026-04-30T12:00:00Z",
        "WINDOW_END_UTC": "2026-04-30T12:05:00Z",
        "INCIDENT_ID": None,
        "OPAL_PIPELINE": "",
        "HEALTH_CHECK_ONLY": "true",
        "HEALTH_CHECK_ROW_COUNT": "1000",
        "ROW_COUNT": "100000",
        "MANIFEST_VERSION": "qoe-v1.0.0",
        "OBSERVE_BASE_URL": None,
        "OBSERVE_CUSTOMER_ID": None,
    }
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": object(), "params": params})
    monkeypatch.setattr(nb, "read_cred", lambda _alias: pytest.fail("secret read before endpoint validation"))
    assert nb.main() == 2
    captured = capsys.readouterr()
    assert "approved Observe endpoint configuration is required" in captured.err


def test_notebook_rejects_unapproved_endpoint_before_reading_secret(monkeypatch, capsys):
    nb = _load_notebook()
    params = {
        "DATASET_ID": "41000001",
        "WINDOW_START_UTC": "2026-04-30T12:00:00Z",
        "WINDOW_END_UTC": "2026-04-30T12:05:00Z",
        "INCIDENT_ID": None,
        "OPAL_PIPELINE": "",
        "HEALTH_CHECK_ONLY": "true",
        "HEALTH_CHECK_ROW_COUNT": "1000",
        "ROW_COUNT": "100000",
        "MANIFEST_VERSION": "qoe-v1.0.0",
        "OBSERVE_BASE_URL": "https://not-observe.invalid",
        "OBSERVE_CUSTOMER_ID": "test-customer",
    }
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": object(), "params": params})
    monkeypatch.setattr(nb, "read_cred", lambda _alias: pytest.fail("secret read before endpoint validation"))
    assert nb.main() == 2
    captured = capsys.readouterr()
    assert "invalid approved Observe endpoint configuration" in captured.err
    assert "not-observe.invalid" not in captured.err


def test_notebook_rejects_unapproved_filter_before_reading_secret(monkeypatch, capsys):
    nb = _load_notebook()
    params = {
        "DATASET_ID": "41000001",
        "WINDOW_START_UTC": "2026-04-30T12:00:00Z",
        "WINDOW_END_UTC": "2026-04-30T12:05:00Z",
        "INCIDENT_ID": None,
        "OPAL_PIPELINE": "filter true",
        "HEALTH_CHECK_ONLY": "false",
        "HEALTH_CHECK_ROW_COUNT": "1000",
        "ROW_COUNT": "100000",
        "MANIFEST_VERSION": "qoe-v1.0.0",
        "OBSERVE_BASE_URL": "https://000000000000.observeinc.com",
        "OBSERVE_CUSTOMER_ID": "000000000000",
    }
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": object(), "params": params})
    monkeypatch.setattr(nb, "read_cred", lambda _alias: pytest.fail("secret read before input validation"))
    assert nb.main() == 2
    captured = capsys.readouterr()
    output = captured.out + captured.err
    assert "manifest-approved filter-only" in output
    assert "filter true" not in output


def test_notebook_refuses_local_environment_token_without_snowpark_bound_secret(monkeypatch, capsys):
    nb = _load_notebook()
    monkeypatch.setenv("WINDOW_START_UTC", "2026-04-30T12:00:00Z")
    monkeypatch.setenv("WINDOW_END_UTC", "2026-04-30T12:05:00Z")
    monkeypatch.setenv("HEALTH_CHECK_ONLY", "true")
    monkeypatch.setenv("OBSERVE_TOKEN", "secret-value-for-test")
    assert nb.main() == 2
    captured = capsys.readouterr()
    output = captured.out + captured.err
    assert "secret-value-for-test" not in output
    assert "bound Snowflake secret" in output



def test_sites_route_uses_the_current_five_minute_window():
    nb = _load_notebook()
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    route = manifest.route_for("41000006")
    requested = manifest.incident_window
    requested_window = nb.Window(
        nb._parse_utc(requested["start_utc"]),
        nb._parse_utc(requested["end_utc"]),
    )
    now = datetime(2026, 10, 6, 12, 34, 56, tzinfo=timezone.utc)
    actual = nb._route_window(route, requested_window, now=now, incident_window=manifest.incident_window)
    assert actual.start == datetime(2026, 10, 6, 12, 29, 56, tzinfo=timezone.utc)
    assert actual.end == now


def test_incident_route_rejects_window_outside_manifest_pin():
    nb = _load_notebook()
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    route = manifest.route_for("41000012")
    pinned = nb.Window(
        nb._parse_utc(manifest.incident_window["start_utc"]),
        nb._parse_utc(manifest.incident_window["end_utc"]),
    )
    assert nb._route_window(route, pinned, incident_window=manifest.incident_window) == pinned
    wrong = nb.Window(nb._parse_utc("2026-09-15T23:15:00Z"), nb._parse_utc("2026-09-15T23:20:00Z"))
    with pytest.raises(ValueError, match="incident window"):
        nb._route_window(route, wrong, incident_window=manifest.incident_window)


def test_route_scope_uses_manifest_filter_and_dynamic_metric_catalog():
    nb = _load_notebook()
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    route = manifest.route_for("41000016")
    window = nb.Window(
        datetime(2026, 9, 15, 20, 45, tzinfo=timezone.utc),
        datetime(2026, 9, 16, 4, 15, tzinfo=timezone.utc),
    )

    class _CatalogClient:
        def __init__(self):
            self.calls = []

        def query_metric_names(self, dataset_id, requested_window, scope_filter):
            self.calls.append((dataset_id, requested_window, scope_filter))
            return ["metric-z", "metric-a", "metric-z"]

    client = _CatalogClient()
    opal, scope_kind, scope_hash = nb._route_scope(client, route, manifest, window)
    assert opal == 'filter metric = "metric-a" or metric = "metric-z"'
    assert scope_kind == "runtime_metric_catalog"
    assert scope_hash == nb.predicate_hash(opal)
    assert client.calls == [("41000001", window, manifest.route_for("41000001").scope["filter_opal"])]


def test_route_scope_rejects_runtime_opal_that_is_not_manifest_filter():
    nb = _load_notebook()
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    route = manifest.route_for("41000001")
    window = nb.Window(
        datetime(2026, 9, 15, 20, 45, tzinfo=timezone.utc),
        datetime(2026, 9, 16, 4, 15, tzinfo=timezone.utc),
    )
    with pytest.raises(ValueError, match="approved"):
        nb._route_scope(object(), route, manifest, window, requested_opal="filter true")



def test_notebook_main_passes_manifest_scope_through_fake_adapters(monkeypatch, capsys):
    from types import SimpleNamespace

    nb = _load_notebook()
    params = {
        "DATASET_ID": "41000009",
        "WINDOW_START_UTC": "2026-09-15T20:45:00Z",
        "WINDOW_END_UTC": "2026-09-16T04:15:00Z",
        "INCIDENT_ID": "INC0010001",
        "OPAL_PIPELINE": "",
        "HEALTH_CHECK_ONLY": "false",
        "HEALTH_CHECK_ROW_COUNT": "1000",
        "ROW_COUNT": "100000",
        "MANIFEST_VERSION": "qoe-v1-e2e-sample",
        "OBSERVE_BASE_URL": "https://000000000000.observeinc.com",
        "OBSERVE_CUSTOMER_ID": "000000000000",
    }

    class _FakeClient:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

    params["ALERT_SINCE_UTC"] = "2026-10-12T00:00:00Z"
    captured = {}
    alert_calls = []
    monkeypatch.setattr(nb, "check_slow_runs", lambda *args, **kwargs: alert_calls.append((args, kwargs)))
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": object(), "params": params})
    monkeypatch.setattr(nb, "read_cred", lambda alias: ("fake-secret", None) if alias == "cred" else pytest.fail(alias))
    monkeypatch.setattr(nb, "new_run_id", lambda: "R1")
    monkeypatch.setattr(nb, "_load_watermark", lambda *args: None)
    monkeypatch.setattr(nb, "ObserveClient", _FakeClient)
    monkeypatch.setattr(nb.requests, "Session", lambda: object())

    def _run(**kwargs):
        assert len(alert_calls) == 1
        captured.update(kwargs)
        return SimpleNamespace(
            run_id="R1",
            status="success",
            pages_fetched=1,
            rows_landed=1,
            rows_skipped_duplicate=0,
        )

    monkeypatch.setattr(nb, "run", _run)
    assert nb.main() == 0
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    assert len(alert_calls) == 2
    assert all(call[1]["detected_by_run_id"] == "R1" for call in alert_calls)
    assert all(call[1]["threshold_s"] == 225 for call in alert_calls)
    assert captured["manifest"].version == manifest.version
    assert captured["manifest"].scope_version == manifest.scope_version
    assert captured["manifest"].scope_kind == "site_scoped"
    assert captured["manifest"].scope_hash == nb.predicate_hash(manifest.route_for("41000009").scope["filter_opal"])
    assert captured["opal"] == manifest.route_for("41000009").scope["filter_opal"]
    assert captured["window"].start == datetime(2026, 9, 15, 20, 45, tzinfo=timezone.utc)
    assert captured["window"].end == datetime(2026, 9, 16, 4, 15, tzinfo=timezone.utc)
    output = capsys.readouterr().out
    assert "rows_landed=1" in output
    assert "fake-secret" not in output



def _load_notebook_deployer():
    deploy_path = _NB.parent / "deploy_notebook.py"
    spec = importlib.util.spec_from_file_location("observe_ingest_notebook_deployer", deploy_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_notebook_packager_uses_python_source_and_invokes_main_once():
    deployer = _load_notebook_deployer()
    source = "def main():\n    return 0\n\nif __name__ == \"__main__\":\n    raise SystemExit(main())\n"
    document = deployer.build_notebook(source)
    cells = document["cells"]
    assert len(cells) == 2
    assert "def main():" in "".join(cells[0]["source"])
    assert "if __name__" not in "".join(cells[0]["source"])
    assert "".join(cells[1]["source"]) == (
        "_exit_code = main()\n"
        "if _exit_code:\n"
        "    raise RuntimeError(\"notebook execution failed\")\n"
    )
    assert document["metadata"]["kernelspec"]["name"] == "python3.10"
    assert document["nbformat"] == 4


def test_notebook_entrypoint_raises_on_nonzero_main_return():
    deployer = _load_notebook_deployer()
    document = deployer.build_notebook("def main():\n    return 1\n")
    entrypoint = "".join(document["cells"][1]["source"])

    with pytest.raises(RuntimeError, match="notebook execution failed"):
        exec(entrypoint, {"main": lambda: 1})


def test_notebook_package_files_keep_importable_package_paths():
    deployer = _load_notebook_deployer()
    paths = deployer.package_files(_NB.parent.parent)
    relative = {path.relative_to(_NB.parent.parent).as_posix() for path in paths}
    assert "observe_ingest/__init__.py" in relative
    assert "observe_ingest/pipeline.py" in relative
    assert "observe_ingest/routes/qoe_v1.json" in relative
    assert "observe_ingest/routes/qoe_v1_e2e_sample.json" in relative
    assert all(path.suffix in {".py", ".json", ".opal"} for path in paths)



def test_notebook_deployer_requires_protected_runtime_identity(monkeypatch, capsys):
    deployer = _load_notebook_deployer()
    monkeypatch.delenv("SNOWFLAKE_DEPLOY_USER", raising=False)
    monkeypatch.delenv("SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN", raising=False)

    assert deployer.main() == 1
    error = capsys.readouterr().err
    assert "SNOWFLAKE_DEPLOY_USER" in error
    assert "SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN" in error


def test_notebook_deployer_uses_protected_identity_and_token(monkeypatch, capsys):
    import sys
    from types import ModuleType

    deployer = _load_notebook_deployer()
    monkeypatch.setenv("SNOWFLAKE_DEPLOY_USER", "approved-service-user")
    monkeypatch.setenv("SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN", "test-token")
    captured = {}

    class _Connection:
        def close(self):
            pass

    def connect(**kwargs):
        captured.update(kwargs)
        return _Connection()

    connector = ModuleType("snowflake.connector")
    connector.connect = connect
    snowflake = ModuleType("snowflake")
    snowflake.connector = connector
    monkeypatch.setitem(sys.modules, "snowflake", snowflake)
    monkeypatch.setitem(sys.modules, "snowflake.connector", connector)
    monkeypatch.setattr(deployer, "deploy", lambda connection: None)

    assert deployer.main() == 0
    assert captured["user"] == "approved-service-user"
    assert captured["token"] == "test-token"
    output = capsys.readouterr().out
    assert "test-token" not in output


def test_notebook_deploy_extra_pins_snowflake_connector():
    pyproject = (_NB.parent.parent / "pyproject.toml").read_text()
    assert 'deploy = ["snowflake-connector-python==4.8.0"]' in pyproject


def test_notebook_deployer_registers_files_and_secret_without_execution(monkeypatch):
    deployer = _load_notebook_deployer()
    monkeypatch.setattr(deployer, "_build_sha", lambda repo: "a" * 40)
    monkeypatch.setattr(
        deployer, "_put_verified",
        lambda cursor, source, destination, temporary: deployer._put(cursor, source, destination),
    )

    class _Cursor:
        def __init__(self):
            self.calls = []
            self.description = None

        def execute(self, sql):
            self.calls.append(sql)
            if sql.startswith("DESCRIBE NOTEBOOK"):
                self.description = [
                    ("name",),
                    ("main_file",),
                    ("query_warehouse",),
                    ("code_warehouse",),
                    ("runtime_name",),
                    ("external_access_integrations",),
                    ("external_access_secrets",),
                ]

        def fetchall(self):
            return []

        def fetchone(self):
            return (
                "OBSERVE_INGEST_QOE",
                "OBSERVE_INGEST_QOE.ipynb",
                "HEALTH_OPS_WH_S",
                "HEALTH_OPS_WH_S",
                "SYSTEM$WAREHOUSE_RUNTIME",
                "QOE_OBSERVE_EAI",
                "cred",
            )

        def close(self):
            pass

    class _Connection:
        def __init__(self):
            self.cur = _Cursor()

        def cursor(self):
            return self.cur

    connection = _Connection()
    deployer.deploy(connection)
    calls = connection.cur.calls
    assert any(call.startswith("CREATE NOTEBOOK HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_INGEST_QOE") for call in calls)
    assert any("MAIN_FILE='OBSERVE_INGEST_QOE.ipynb'" in call for call in calls)
    assert any("QUERY_WAREHOUSE=HEALTH_OPS_WH_S WAREHOUSE=HEALTH_OPS_WH_S" in call for call in calls)
    assert any("RUNTIME_NAME='SYSTEM$WAREHOUSE_RUNTIME'" in call for call in calls)
    assert any("ADD LIVE VERSION FROM LAST" in call for call in calls)
    assert any(".ipynb" in call and call.startswith("PUT ") for call in calls)
    assert any("observe_ingest/routes" in call for call in calls if call.startswith("PUT "))
    assert any("SECRETS=('cred'=HEALTH_OPS_DB.STG_OBSERVE.QOE_OBSERVE_API_SECRET)" in call for call in calls)
    assert any(call.startswith("DESCRIBE NOTEBOOK") for call in calls)
    assert not any("EXECUTE NOTEBOOK" in call for call in calls)



def test_get_params_reads_execute_notebook_string_arguments(monkeypatch):
    nb = _load_notebook()
    monkeypatch.setattr(
        nb.sys,
        "argv",
        [
            "OBSERVE_INGEST_QOE.ipynb",
            "route=41000001",
            "start=2026-09-15T20:45:00Z",
            "end=2026-09-16T04:15:00Z",
            "manifest=qoe-v1-e2e-sample",
            "RUN_ID=" + "a" * 32,
        ],
    )
    for name in ("DATASET_ID", "WINDOW_START_UTC", "WINDOW_END_UTC", "MANIFEST_VERSION"):
        monkeypatch.delenv(name, raising=False)
    params = nb._get_params()["params"]
    assert params["DATASET_ID"] == "41000001"
    assert params["WINDOW_START_UTC"] == "2026-09-15T20:45:00Z"
    assert params["WINDOW_END_UTC"] == "2026-09-16T04:15:00Z"
    assert params["MANIFEST_VERSION"] == "qoe-v1-e2e-sample"
    assert params["RUN_ID"] == "a" * 32



@pytest.mark.parametrize(
    ("integrations", "secrets"),
    [
        ("", "cred"),
        ("QOE_OBSERVE_EAI", ""),
    ],
)
def test_notebook_description_requires_bound_integration_and_cred_alias(integrations, secrets):
    deployer = _load_notebook_deployer()

    class _Cursor:
        description = [
            ("query_warehouse",),
            ("code_warehouse",),
            ("runtime_name",),
            ("main_file",),
            ("external_access_integrations",),
            ("external_access_secrets",),
        ]

        def execute(self, _sql):
            pass

        def fetchone(self):
            return (
                "HEALTH_OPS_WH_S",
                "HEALTH_OPS_WH_S",
                "SYSTEM$WAREHOUSE_RUNTIME",
                "OBSERVE_INGEST_QOE.ipynb",
                integrations,
                secrets,
            )

    with pytest.raises(RuntimeError):
        deployer._describe_notebook(_Cursor())


@pytest.mark.parametrize(
    ("incident", "start", "end", "message"),
    [
        (None, "2026-09-15T20:45:00Z", "2026-09-16T04:15:00Z", "INCIDENT_ID"),
        ("INC9999999", "2026-09-15T20:45:00Z", "2026-09-16T04:15:00Z", "INCIDENT_ID"),
        ("INC0010001", "2026-09-15T23:15:00Z", "2026-09-15T23:20:00Z", "incident window"),
    ],
)
def test_main_rejects_incident_scope_mismatch_before_secret(monkeypatch, capsys, incident, start, end, message):
    import sys
    from types import ModuleType, SimpleNamespace

    nb = _load_notebook()
    session = SimpleNamespace(sql=lambda *args, **kwargs: SimpleNamespace(collect=lambda: [[None]]))
    context = ModuleType("snowflake.snowpark.context")
    context.get_active_session = lambda: session
    monkeypatch.setitem(sys.modules, "snowflake.snowpark.context", context)
    arguments = ["manifest=qoe-v1-e2e-sample", "route=41000012", f"start={start}", f"end={end}"]
    if incident is not None:
        arguments.append(f"incident={incident}")
    monkeypatch.setattr(sys, "argv", arguments)
    monkeypatch.setattr(nb, "read_cred", lambda alias: pytest.fail("must not read secret"))

    assert nb.main() == 2
    assert message in capsys.readouterr().err


@pytest.mark.parametrize("script_name", [[], ["OBSERVE_INGEST_QOE.ipynb"]])
def test_main_execute_notebook_argv_selects_e2e_scope(monkeypatch, script_name):
    import sys
    from types import ModuleType, SimpleNamespace

    nb = _load_notebook()
    session = SimpleNamespace(sql=lambda *args, **kwargs: SimpleNamespace(collect=lambda: [[None]]))
    context = ModuleType("snowflake.snowpark.context")
    context.get_active_session = lambda: session
    monkeypatch.setitem(sys.modules, "snowflake.snowpark.context", context)
    monkeypatch.setattr(sys, "argv", script_name + [
        "manifest=qoe-v1-e2e-sample", "incident=INC0010001", "route=41000012",
        "start=2026-09-15T20:45:00Z", "end=2026-09-16T04:15:00Z",
    ])
    monkeypatch.setattr(nb, "read_cred", lambda alias: ("test-secret", None))
    monkeypatch.setattr(nb, "ObserveClient", lambda **kwargs: object())
    captured = {}

    def fake_run(**kwargs):
        captured.update(kwargs)
        return SimpleNamespace(run_id="R1", status="success", pages_fetched=1,
                               rows_landed=1, rows_skipped_duplicate=0)

    monkeypatch.setattr(nb, "run", fake_run)
    assert nb.main() == 0
    manifest = captured["manifest"]
    assert manifest.version == "qoe-v1-e2e-sample"
    assert manifest.scope_kind == "site_scoped"
    assert manifest.scope_hash is not None
    assert captured["opal"] == load_route_manifest(version=manifest.version).route_for("41000012").scope["filter_opal"]


def test_unknown_manifest_from_first_argv_fails_closed(monkeypatch, capsys):
    import sys
    from types import ModuleType

    nb = _load_notebook()
    context = ModuleType("snowflake.snowpark.context")
    context.get_active_session = lambda: object()
    monkeypatch.setitem(sys.modules, "snowflake.snowpark.context", context)
    monkeypatch.setattr(sys, "argv", ["manifest=unknown", "route=41000012",
                                     "start=2026-09-15T23:15:00Z", "end=2026-09-15T23:20:00Z"])
    monkeypatch.setattr(nb, "read_cred", lambda alias: pytest.fail("must not read secret"))
    assert nb.main() == 2
    assert "MANIFEST_VERSION" in capsys.readouterr().err


def test_route_with_declared_scope_cannot_export_unscoped():
    from dataclasses import replace

    nb = _load_notebook()
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    route = replace(manifest.route_for("41000012"), scope={"kind": "site_scoped"})
    window = nb.Window(nb._parse_utc("2026-09-15T23:15:00Z"), nb._parse_utc("2026-09-15T23:20:00Z"))
    with pytest.raises(ValueError, match="scope"):
        nb._route_scope(object(), route, manifest, window)


def test_watermark_is_for_exact_extraction_context():
    from types import SimpleNamespace

    nb = _load_notebook()
    manifest = nb.load_manifest({"version": "qoe-v1-e2e-sample", "route_id": "41000012",
                                 "required_fields": [], "scope_hash": "scope-hash"})
    window = nb.Window(nb._parse_utc("2026-09-15T23:15:00Z"), nb._parse_utc("2026-09-15T23:20:00Z"))
    calls = []

    def sql(query, params):
        calls.append((query, params))
        return SimpleNamespace(collect=lambda: [[datetime(2026, 9, 15, 23, 20)]])

    watermark = nb._load_watermark(SimpleNamespace(sql=sql), "41000012", manifest, "INC0010001", window)
    query, params = calls[0]
    assert "context_hash = ?" in query
    assert "status = 'success'" in query
    assert params == [nb.build_context_hash(source_dataset_id="41000012", route_id=manifest.route_id,
                                           manifest_version=manifest.version, incident_id="INC0010001",
                                           window=window, scope_hash="scope-hash")]
    assert watermark == window.end


def test_executor_merge_uses_inserted_result_not_cursor_rowcount():
    nb = _load_notebook()
    cur = _Cur()
    cur.rowcount = -1
    cur.description = [("number of rows inserted",), ("number of rows updated",), ("number of rows deleted",)]
    cur.fetchone = lambda: (7, 0, 0)
    assert nb._SnowparkSqlExecutor(_Sess(cur)).execute("MERGE INTO T USING S ON T.ID=S.ID", {}) == 7


def test_pipeline_all_statements_use_qmark_lists_and_json_binds():
    import json

    nb = _load_notebook()
    cur = _Cur()
    calls = []
    original_execute = cur.execute

    def execute(sql, params):
        original_execute(sql, params)
        calls.append((sql, params))

    cur.execute = execute
    window = nb.Window(nb._parse_utc("2026-09-15T23:15:00Z"), nb._parse_utc("2026-09-15T23:20:00Z"))
    route_manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    opal, kind, scope_hash = nb._route_scope(object(), route_manifest.route_for("41000012"), route_manifest, window)
    manifest = nb.load_manifest({"version": route_manifest.version, "route_id": "41000012", "required_fields": [],
                                 "approved_filter": opal, "scope_hash": scope_hash, "scope_kind": kind})

    class Client:
        def query_dataset(self, *args):
            yield 0, None, [json.dumps({"timestamp": "2026-09-15T23:15:00Z", "score": 1})]

    result = nb.run(client=Client(), sql_executor=nb._SnowparkSqlExecutor(_Sess(cur)), manifest=manifest,
                    window=window, incident_id="INC0010001", run_id="R1", initial_watermark=None,
                    dataset_id="41000012", started_at=window.start, opal=opal)
    assert result.status == "success"
    assert result.rows_landed == 1
    assert len(calls) == 9
    assert calls[-4][0] == "BEGIN TRANSACTION"
    assert calls[-1][0] == "COMMIT"
    assert calls[-3][0].startswith("MERGE INTO STG_OBSERVE.QOE_COMPONENT_SCORE")
    assert "UPDATE STG_OBSERVE.OBSERVE_INGEST_RUN" in calls[-2][0]
    assert all(isinstance(params, list) and "%(" not in sql for sql, params in calls)
    json_calls = [(sql, params) for sql, params in calls if "PARSE_JSON(?)" in sql]
    assert len(json_calls) == 2
    assert any(isinstance(json.loads(value), list) for _, params in json_calls for value in params
               if isinstance(value, str) and value.startswith("["))


@pytest.mark.parametrize("arguments", [
    ["manifest=qoe-v1-e2e-sample"],
    ["route=41000012", "manifest=qoe-v1-e2e-sample"],
    ["manifest=qoe-v1-e2e-sample", "route=41000012"],
])
def test_get_params_manifest_first_last_or_alone(monkeypatch, arguments):
    nb = _load_notebook()
    monkeypatch.setattr(nb.sys, "argv", arguments)
    assert nb._get_params()["params"]["MANIFEST_VERSION"] == "qoe-v1-e2e-sample"


@pytest.mark.parametrize("dataset_id", ["41000008", "41000007"])
def test_manifest_explicit_unfiltered_references_remain_allowed(dataset_id):
    nb = _load_notebook()
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    window = nb.Window(nb._parse_utc("2026-09-15T23:15:00Z"), nb._parse_utc("2026-09-15T23:20:00Z"))
    opal, kind, scope_hash = nb._route_scope(object(), manifest.route_for(dataset_id), manifest, window)
    assert opal == ""
    assert scope_hash is None
    assert kind in {"static_reference", "unscoped_reference"}


@pytest.mark.parametrize("count", [0, 2])
def test_executor_merge_preserves_zero_and_multiple_insert_counts(count):
    nb = _load_notebook()
    cur = _Cur()
    cur.rowcount = -1
    cur.description = [("number of rows inserted",)]
    cur.fetchone = lambda: (count,)
    assert nb._SnowparkSqlExecutor(_Sess(cur)).execute("MERGE INTO T USING S", {}) == count


def test_executor_missing_rowcount_is_not_silently_zero():
    nb = _load_notebook()
    cur = _Cur()
    cur.rowcount = None
    assert nb._SnowparkSqlExecutor(_Sess(cur)).execute("MERGE INTO T USING S", {}) == -1


@pytest.mark.parametrize("live_uri", [None, "snow://notebook/QOE/versions/live/"])
def test_notebook_redeploy_checks_live_version_before_adding(live_uri, monkeypatch):
    deployer = _load_notebook_deployer()
    monkeypatch.setattr(deployer, "_build_sha", lambda repo: "a" * 40)
    monkeypatch.setattr(
        deployer, "_put_verified",
        lambda cursor, source, destination, temporary: deployer._put(cursor, source, destination),
    )
    calls = []

    class Cursor:
        description = [("live_version_location_uri",)]

        def execute(self, sql):
            calls.append(sql)
            assert not sql.startswith("CREATE NOTEBOOK")

        def fetchall(self):
            return [("existing notebook",)]

        def fetchone(self):
            return (live_uri,)

        def close(self):
            pass

    from types import SimpleNamespace

    deployer._describe_notebook = lambda cursor: {}
    deployer.deploy(SimpleNamespace(cursor=lambda: Cursor()))
    assert any(call.startswith("PUT ") for call in calls)
    assert any("ADD LIVE VERSION" in call for call in calls) == (live_uri is None)


def test_executor_nulls_are_sql_null_not_proxy_string_none():
    nb = _load_notebook()
    cur = _Cur()
    nb._SnowparkSqlExecutor(_Sess(cur)).execute(
        "INSERT SELECT %(nullable_timestamp)s, %(nullable_string)s, %(literal_string)s, %(nullable_string)s",
        {"nullable_timestamp": None, "nullable_string": None, "literal_string": "None"},
    )
    assert cur.sql == "INSERT SELECT NULL, NULL, ?, NULL"
    assert cur.params == ["None"]


def test_notebook_proxy_fake_rejects_none_text_for_null_timestamp():
    nb = _load_notebook()

    class NullTimestampCursor(_Cur):
        def execute(self, sql, params):
            if any(str(value) == "None" for value in params):
                raise ValueError("Timestamp 'None' is not recognized")
            super().execute(sql, params)

    cur = NullTimestampCursor()
    nb._SnowparkSqlExecutor(_Sess(cur)).execute("INSERT SELECT %(last_watermark_before)s",
                                               {"last_watermark_before": None})
    assert cur.sql == "INSERT SELECT NULL"
    assert cur.params == []


def test_execute_notebook_main_refuses_declared_scope_without_filter(monkeypatch, capsys):
    import sys
    from dataclasses import replace
    from types import ModuleType

    nb = _load_notebook()
    manifest = load_route_manifest(version="qoe-v1-e2e-sample")
    malformed = replace(manifest, routes=tuple(
        replace(route, scope={"kind": "site_scoped"}) if route.dataset_id == "41000012" else route
        for route in manifest.routes
    ))
    context = ModuleType("snowflake.snowpark.context")
    context.get_active_session = lambda: object()
    monkeypatch.setitem(sys.modules, "snowflake.snowpark.context", context)
    monkeypatch.setattr(sys, "argv", ["manifest=qoe-v1-e2e-sample", "incident=INC0010001",
                                     "route=41000012", "start=2026-09-15T20:45:00Z",
                                     "end=2026-09-16T04:15:00Z"])
    monkeypatch.setattr(nb, "load_route_manifest", lambda **kwargs: malformed)
    monkeypatch.setattr(nb, "read_cred", lambda alias: ("test-secret", None))
    monkeypatch.setattr(nb, "ObserveClient", lambda **kwargs: object())
    monkeypatch.setattr(nb, "run", lambda **kwargs: pytest.fail("must not export or land an unscoped route"))
    assert nb.main() == 1
    assert "scope preparation failed" in capsys.readouterr().err


@pytest.mark.parametrize("position", range(7))
@pytest.mark.parametrize("key", ["reference_end", "REFERENCE_WINDOW_END_UTC"])
def test_main_reference_end_real_argv(monkeypatch, position, key):
    import sys
    from types import ModuleType, SimpleNamespace

    nb = _load_notebook()
    session = SimpleNamespace(sql=lambda *args, **kwargs: SimpleNamespace(collect=lambda: [[None]]))
    context = ModuleType("snowflake.snowpark.context")
    context.get_active_session = lambda: session
    monkeypatch.setitem(sys.modules, "snowflake.snowpark.context", context)
    arguments = ["OBSERVE_INGEST_QOE.ipynb", "manifest=qoe-v1-e2e-sample", "incident=INC0010001",
                 "route=41000006", "start=2026-09-15T23:15:00Z", "end=2026-09-15T23:20:00Z"]
    arguments.insert(position, f"{key}=2026-09-16T04:15:00Z")
    monkeypatch.setattr(sys, "argv", arguments)
    monkeypatch.setattr(nb, "read_cred", lambda alias: ("test-secret", None))
    monkeypatch.setattr(nb, "ObserveClient", lambda **kwargs: object())
    captured = {}

    def fake_run(**kwargs):
        captured.update(kwargs)
        return SimpleNamespace(run_id="R1", status="success", pages_fetched=1,
                               rows_landed=1, rows_skipped_duplicate=0)

    monkeypatch.setattr(nb, "run", fake_run)
    assert nb.main() == 0
    assert captured["window"].start == nb._parse_utc("2026-09-16T04:10:00Z")
    assert captured["window"].end == nb._parse_utc("2026-09-16T04:15:00Z")


@pytest.mark.parametrize(("route", "reference_end"), [
    ("41000006", "2026-09-16T04:15:00"),
    ("41000006", "2026-09-16T04:15:00-07:00"),
    ("41000006", "invalid"),
    ("41000006", "2999-01-01T00:00:00Z"),
    ("41000006", ""),
    ("41000012", "2026-09-16T04:15:00Z"),
])
def test_main_invalid_reference_end_rejected_before_secret(monkeypatch, route, reference_end):
    import sys
    from types import ModuleType

    nb = _load_notebook()
    context = ModuleType("snowflake.snowpark.context")
    context.get_active_session = lambda: object()
    monkeypatch.setitem(sys.modules, "snowflake.snowpark.context", context)
    monkeypatch.setattr(sys, "argv", [f"reference_end={reference_end}", "manifest=qoe-v1-e2e-sample",
                                     "incident=INC0010001", f"route={route}",
                                     "start=2026-09-15T20:45:00Z", "end=2026-09-16T04:15:00Z"])
    monkeypatch.setattr(nb, "read_cred", lambda alias: pytest.fail("must not read secret"))
    assert nb.main() == 2


@pytest.mark.parametrize("run_id", ["a" * 32, None])
def test_notebook_honors_invocation_run_id_or_generates_for_manual_run(monkeypatch, run_id):
    from types import SimpleNamespace

    nb = _load_notebook()
    params = {
        "DATASET_ID": "41000009", "WINDOW_START_UTC": "2026-09-15T20:45:00Z",
        "WINDOW_END_UTC": "2026-09-16T04:15:00Z", "INCIDENT_ID": "INC0010001",
        "OPAL_PIPELINE": "", "HEALTH_CHECK_ONLY": "false", "HEALTH_CHECK_ROW_COUNT": "1000",
        "ROW_COUNT": "100000", "MANIFEST_VERSION": "qoe-v1-e2e-sample",
        "OBSERVE_BASE_URL": nb.APPROVED_OBSERVE_BASE_URL,
        "OBSERVE_CUSTOMER_ID": nb.APPROVED_OBSERVE_CUSTOMER_ID, "RUN_ID": run_id,
    }
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": object(), "params": params})
    monkeypatch.setattr(nb, "read_cred", lambda alias: ("fake-secret", None))
    monkeypatch.setattr(nb, "new_run_id", lambda: "b" * 32)
    monkeypatch.setattr(nb, "_load_watermark", lambda *args: None)
    monkeypatch.setattr(nb, "ObserveClient", lambda **kwargs: object())
    monkeypatch.setattr(nb.requests, "Session", lambda: object())
    captured = {}

    def run(**kwargs):
        captured.update(kwargs)
        return SimpleNamespace(run_id=kwargs["run_id"], status="success", pages_fetched=1,
                               rows_landed=1, rows_skipped_duplicate=0)

    monkeypatch.setattr(nb, "run", run)
    assert nb.main() == 0
    assert captured["run_id"] == (run_id or "b" * 32)


@pytest.mark.parametrize("run_id", ["", "not-an-id", "A" * 32, "a" * 31, "a" * 33])
def test_notebook_rejects_invalid_invocation_id_before_secret(monkeypatch, run_id):
    nb = _load_notebook()
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": object(), "params": {
        "DATASET_ID": "41000001", "WINDOW_START_UTC": "2026-09-15T21:15:00Z",
        "WINDOW_END_UTC": "2026-09-16T04:15:00Z", "HEALTH_CHECK_ONLY": "false", "RUN_ID": run_id,
    }})
    monkeypatch.setattr(nb, "read_cred", lambda alias: pytest.fail("must not read secret"))
    assert nb.main() == 2


def test_execute_notebook_parameter_parser_recognizes_invocation_id():
    nb = _load_notebook()
    assert nb._execute_notebook_params(["RUN_ID=" + "a" * 32]) == {"RUN_ID": "a" * 32}


def test_manual_notebook_does_not_reuse_run_id_from_environment(monkeypatch):
    nb = _load_notebook()
    monkeypatch.setattr(nb.sys, "argv", ["OBSERVE_INGEST_QOE.ipynb"])
    monkeypatch.setenv("RUN_ID", "a" * 32)
    assert nb._get_params()["params"]["RUN_ID"] is None



def test_alert_config_defaults_and_execute_arguments(monkeypatch):
    nb = _load_notebook()
    monkeypatch.setattr(nb.sys, "argv", [])
    for key in ("ALERT_THRESHOLD_S", "ALERT_EMAIL_ENABLED", "ALERT_EMAIL_INTEGRATION", "ALERT_EMAIL_RECIPIENT"):
        monkeypatch.delenv(key, raising=False)
    params = nb._get_params()["params"]
    assert params["ALERT_THRESHOLD_S"] == "225"
    assert params["ALERT_EMAIL_ENABLED"] == "false"
    assert params["ALERT_EMAIL_INTEGRATION"] == "CDW_EMAIL_INT"
    assert params["ALERT_EMAIL_RECIPIENT"] == ""
    assert params["ALERT_SINCE_UTC"] == ""
    monkeypatch.setattr(nb.sys, "argv", [
        "ALERT_THRESHOLD_S=300", "ALERT_EMAIL_ENABLED=false", "ALERT_SINCE_UTC=2026-10-12T00:00:00Z",
    ])
    assert nb._get_params()["params"]["ALERT_THRESHOLD_S"] == "300"
    assert nb._get_params()["params"]["ALERT_SINCE_UTC"] == "2026-10-12T00:00:00Z"


@pytest.mark.parametrize("threshold", ["private-token", "0", "NaN"])
def test_bad_alert_config_is_nonfatal_and_safe(threshold, capsys):
    nb = _load_notebook()
    nb._check_run_alerts(object(), {"ALERT_THRESHOLD_S": threshold}, "r", datetime.now(timezone.utc))
    assert "private-token" not in capsys.readouterr().err


def test_notebook_alert_failure_is_nonfatal_and_safe(monkeypatch, capsys):
    nb = _load_notebook()

    def broken(*args, **kwargs):
        raise RuntimeError("private-token")

    monkeypatch.setattr(nb, "check_slow_runs", broken)
    nb._check_run_alerts(object(), {"ALERT_SINCE_UTC": "2026-10-12T00:00:00Z"}, "r", datetime.now(timezone.utc))
    assert "ingest_alert_check_failed" in capsys.readouterr().err


def test_email_is_configuration_only():
    assert "SYSTEM$SEND_EMAIL" not in _NB.read_text().upper()



@pytest.mark.parametrize("failure", ["scope", "watermark", "token", "http", "client", "row_count"])
def test_end_alert_check_runs_on_setup_failure(monkeypatch, failure):
    nb = _load_notebook()
    params = {
        "DATASET_ID": "41000009", "WINDOW_START_UTC": "2026-09-15T20:45:00Z",
        "WINDOW_END_UTC": "2026-09-16T04:15:00Z", "INCIDENT_ID": "INC0010001",
        "OPAL_PIPELINE": "", "HEALTH_CHECK_ONLY": "false", "ROW_COUNT": "100000",
        "MANIFEST_VERSION": "qoe-v1-e2e-sample",
        "OBSERVE_BASE_URL": nb.APPROVED_OBSERVE_BASE_URL,
        "OBSERVE_CUSTOMER_ID": nb.APPROVED_OBSERVE_CUSTOMER_ID,
    }
    monkeypatch.setattr(nb, "_get_params", lambda: {"session": object(), "params": params})
    monkeypatch.setattr(nb, "read_cred", lambda alias: ("test-secret", None))
    monkeypatch.setattr(nb, "ObserveClient", lambda **kwargs: object())
    monkeypatch.setattr(nb.requests, "Session", lambda: object())
    calls = []
    monkeypatch.setattr(nb, "_check_run_alerts", lambda *args: calls.append(args))

    def broken(*args, **kwargs):
        raise RuntimeError("private-error")

    if failure == "scope":
        monkeypatch.setattr(nb, "_route_scope", broken)
        assert nb.main() == 1
    else:
        targets = {"watermark": "_load_watermark", "token": "read_cred", "client": "ObserveClient"}
        if failure in targets:
            monkeypatch.setattr(nb, targets[failure], broken)
        elif failure == "http":
            monkeypatch.setattr(nb.requests, "Session", broken)
        else:
            params["ROW_COUNT"] = "invalid"
        with pytest.raises((RuntimeError, ValueError)):
            nb.main()
    assert len(calls) == 2
    assert calls[0][2] == calls[1][2]


class _StreamingCursor(_Cur):
    def __init__(self, count=2003, *, execute_error=False, fetch_error=False):
        super().__init__()
        self.description = [("VALUE",)]
        self.position = 0
        self.count = count
        self.execute_error = execute_error
        self.fetch_error = fetch_error
        self.fetch_sizes = []
        self.max_batch = 0
        self.close_calls = 0
        self.execute_calls = 0

    def execute(self, sql, params):
        self.execute_calls += 1
        super().execute(sql, params)
        if self.execute_error:
            raise RuntimeError("execute failed")

    def fetchmany(self, size):
        self.fetch_sizes.append(size)
        if self.fetch_error:
            raise RuntimeError("fetch failed")
        end = min(self.position + size, self.count)
        batch = [(value,) for value in range(self.position, end)]
        self.position = end
        self.max_batch = max(self.max_batch, len(batch))
        return batch

    def fetchall(self):
        pytest.fail("streaming executor must not fetchall")

    def close(self):
        self.close_calls += 1


def test_streaming_executor_uses_one_owned_cursor_and_bounded_fetchmany():
    nb = _load_notebook()
    cur = _StreamingCursor(36732)
    executor = nb._SnowparkSqlExecutor(_Sess(cur))
    with executor.iter_rows("SELECT %(value)s", {"value": 7}) as rows:
        assert cur.position == 0
        for expected, row in enumerate(rows):
            assert row == {"value": expected}
    assert expected == 36731
    assert cur.execute_calls == 1
    assert cur.fetch_sizes == [1000] * 38  # 37 data batches plus end-of-result fetch.
    assert cur.max_batch == 1000
    assert cur.params == [7]
    assert cur.close_calls == 1


@pytest.mark.parametrize("count", [0, 1000, 1001])
def test_streaming_executor_empty_and_batch_boundaries(count):
    nb = _load_notebook()
    cur = _StreamingCursor(count)
    with nb._SnowparkSqlExecutor(_Sess(cur)).iter_rows("SELECT 1", {}) as rows:
        assert sum(1 for _ in rows) == count
    assert cur.close_calls == 1
    assert cur.max_batch <= 1000


@pytest.mark.parametrize("failure", ["execute", "fetch", "consumer", "break", "generator_exit"])
def test_streaming_executor_closes_owned_cursor_on_every_exit(failure):
    nb = _load_notebook()
    cur = _StreamingCursor(execute_error=failure == "execute", fetch_error=failure == "fetch")
    executor = nb._SnowparkSqlExecutor(_Sess(cur))

    def read():
        with executor.iter_rows("SELECT 1", {}) as rows:
            for row in rows:
                if failure == "consumer":
                    raise ValueError("parse failed")
                yield row
                if failure == "break":
                    break

    reader = read()
    if failure in {"execute", "fetch", "consumer"}:
        with pytest.raises((ValueError, RuntimeError)):
            next(reader)
    elif failure == "generator_exit":
        assert next(reader) == {"value": 0}
        reader.close()
    else:
        assert list(reader) == [{"value": 0}]
    assert cur.close_calls == 1


def test_streaming_executor_releases_each_batch_before_fetching_next():
    nb = _load_notebook()
    live_batches = 0
    peak_batches = 0

    class Batch(list):
        def __init__(self, values):
            nonlocal live_batches, peak_batches
            super().__init__(values)
            live_batches += 1
            peak_batches = max(peak_batches, live_batches)

        def __del__(self):
            nonlocal live_batches
            live_batches -= 1

    class Cursor(_StreamingCursor):
        def fetchmany(self, size):
            assert live_batches == 0
            return Batch(super().fetchmany(size))

    cursor = Cursor(36732)
    with nb._SnowparkSqlExecutor(_Sess(cursor)).iter_rows("SELECT 1", {}) as rows:
        assert sum(1 for _ in rows) == 36732
    assert peak_batches == 1
    assert live_batches == 0
    assert cursor.close_calls == 1
