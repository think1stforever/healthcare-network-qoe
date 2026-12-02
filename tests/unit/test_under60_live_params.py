import importlib.util
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

NOTEBOOK = Path(__file__).parents[2] / "notebooks" / "observe_ingest.py"
ALL_PARAMETER_KEYS = (
    "DATASET_ID", "ROUTE_ID", "WINDOW_START_UTC", "WINDOW_END_UTC", "REFERENCE_WINDOW_END_UTC",
    "INCIDENT_ID", "OPAL_PIPELINE", "HEALTH_CHECK_ONLY", "HEALTH_CHECK_ROW_COUNT", "ROW_COUNT",
    "MANIFEST_VERSION", "OBSERVE_BASE_URL", "OBSERVE_CUSTOMER_ID", "ALERT_THRESHOLD_S", "ALERT_SINCE_UTC",
    "ALERT_EMAIL_ENABLED", "ALERT_EMAIL_INTEGRATION", "ALERT_EMAIL_RECIPIENT", "INGEST_MODE",
    "FEATURE_ROUTE_ID", "REPLAY_MODE", "FEATURE_SOURCE_DATASET_ID", "FEATURE_MANIFEST", "BAU_DAY",
    "LIVE_CONFIG", "LIVE_CONFIG_ID",
)
LIVE_PARAMETER_KEYS = (
    "HEALTH_CHECK_ONLY", "OBSERVE_BASE_URL", "OBSERVE_CUSTOMER_ID", "OPAL_PIPELINE", "INCIDENT_ID",
    "FEATURE_ROUTE_ID", "LIVE_CONFIG", "LIVE_CONFIG_ID",
)
ENVIRONMENT_KEYS = (*ALL_PARAMETER_KEYS, "RUN_ID", "RUNTIME_METRICS", "RUNTIME_METRICS_ID")


def load_notebook():
    spec = importlib.util.spec_from_file_location("observe_ingest_under60_test", NOTEBOOK)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ParameterSession:
    def __init__(self, values=None, errors=()):
        self.values = values or {}
        self.errors = set(errors)
        self.queries = []
        self.other_queries = []

    def sql(self, statement, params=None):
        if statement == "SELECT getvariable(?)":
            key = params[0]
            self.queries.append(key)
            if key in self.errors:
                raise RuntimeError("variable lookup failed")
            return SimpleNamespace(collect=lambda: [[self.values.get(key)]])
        if statement in (
            "SELECT CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_WAREHOUSE()",
            "SELECT CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_WAREHOUSE(), CURRENT_SESSION()",
        ):
            self.other_queries.append(statement)
            row = ["HEALTH_OPS_DB", "STG_OBSERVE", "HEALTH_OPS_WH_S"]
            if "CURRENT_SESSION()" in statement:
                row.append("test-session")
            return SimpleNamespace(collect=lambda: [row])
        raise AssertionError(statement)


def install_session(monkeypatch, session):
    context = ModuleType("snowflake.snowpark.context")
    context.get_active_session = lambda: session
    monkeypatch.setitem(sys.modules, "snowflake.snowpark.context", context)


def clear_parameter_environment(monkeypatch):
    for key in ENVIRONMENT_KEYS:
        monkeypatch.delenv(key, raising=False)


def default_live_values(module):
    return {
        "HEALTH_CHECK_ONLY": "false",
        "OBSERVE_BASE_URL": module.APPROVED_OBSERVE_BASE_URL,
        "OBSERVE_CUSTOMER_ID": module.APPROVED_OBSERVE_CUSTOMER_ID,
        "OPAL_PIPELINE": "",
        "INCIDENT_ID": None,
        "FEATURE_ROUTE_ID": None,
        "LIVE_CONFIG": None,
        "LIVE_CONFIG_ID": None,
    }


def test_explicit_live_resolves_only_live_keys_with_unchanged_fallbacks(monkeypatch):
    module = load_notebook()
    clear_parameter_environment(monkeypatch)
    session = ParameterSession(
        {
            **default_live_values(module),
            "HEALTH_CHECK_ONLY": None,
            "OBSERVE_BASE_URL": module.APPROVED_OBSERVE_BASE_URL,
            "OBSERVE_CUSTOMER_ID": None,
            "OPAL_PIPELINE": "",
            "INCIDENT_ID": None,
            "FEATURE_ROUTE_ID": None,
        },
        errors={"FEATURE_ROUTE_ID"},
    )
    install_session(monkeypatch, session)
    for key, value in {
        "HEALTH_CHECK_ONLY": "true",
        "OBSERVE_BASE_URL": "https://unapproved.invalid",
        "OBSERVE_CUSTOMER_ID": module.APPROVED_OBSERVE_CUSTOMER_ID,
        "OPAL_PIPELINE": "environment-opal",
        "INCIDENT_ID": "INC0010001",
        "FEATURE_ROUTE_ID": "environment-route",
        "RUNTIME_METRICS": "false",
        "RUNTIME_METRICS_ID": "b" * 32,
        "RUN_ID": "d" * 32,
    }.items():
        monkeypatch.setenv(key, value)
    argv = [
        "OBSERVE_INGEST_QOE.ipynb", "mode= LiVe ", "LIVE_CONFIG_ID=saved-profile", "RUN_ID=" + "c" * 32,
        "RUNTIME_METRICS=true", "RUNTIME_METRICS_ID=" + "a" * 32,
    ]
    monkeypatch.setattr(module.sys, "argv", argv)

    params = module._get_params()["params"]

    assert params["INGEST_MODE"] == " LiVe "
    assert params["HEALTH_CHECK_ONLY"] == "true"
    assert params["OBSERVE_BASE_URL"] == module.APPROVED_OBSERVE_BASE_URL
    assert params["OBSERVE_CUSTOMER_ID"] == module.APPROVED_OBSERVE_CUSTOMER_ID
    assert params["OPAL_PIPELINE"] == ""
    assert params["INCIDENT_ID"] == "INC0010001"
    assert params["FEATURE_ROUTE_ID"] == "environment-route"
    assert params["LIVE_CONFIG"] is None
    assert params["LIVE_CONFIG_ID"] == "saved-profile"
    assert params["RUN_ID"] == "c" * 32
    assert params["RUNTIME_METRICS"] == "true"
    assert params["RUNTIME_METRICS_ID"] == "a" * 32
    assert set(session.queries) == set(LIVE_PARAMETER_KEYS) - {"LIVE_CONFIG_ID"}
    assert len(session.queries) == 7
    assert not set(session.queries) - set(LIVE_PARAMETER_KEYS)


def test_explicit_argv_empty_forbidden_override_wins_without_session_read(monkeypatch):
    module = load_notebook()
    clear_parameter_environment(monkeypatch)
    session = ParameterSession({**default_live_values(module), "OPAL_PIPELINE": "inherited"})
    install_session(monkeypatch, session)
    monkeypatch.setenv("OPAL_PIPELINE", "environment")
    monkeypatch.setattr(module.sys, "argv", ["mode=LIVE", "LIVE_CONFIG_ID=saved-profile", "OPAL_PIPELINE="])

    params = module._get_params()["params"]

    assert params["OPAL_PIPELINE"] == ""
    assert "OPAL_PIPELINE" not in session.queries


@pytest.mark.parametrize(
    ("argv", "session_mode", "expected_mode", "queried"),
    [([], "feature", "feature", ALL_PARAMETER_KEYS),
     (["mode=raw"], "feature", "raw", tuple(key for key in ALL_PARAMETER_KEYS if key != "INGEST_MODE")),
     (["mode=live_feature"], "raw", "live_feature", tuple(key for key in ALL_PARAMETER_KEYS if key != "INGEST_MODE"))],
)
def test_non_live_and_unspecified_modes_keep_original_parameter_resolution(
    monkeypatch, argv, session_mode, expected_mode, queried,
):
    module = load_notebook()
    clear_parameter_environment(monkeypatch)
    values = {"INGEST_MODE": session_mode}
    session = ParameterSession(values)
    install_session(monkeypatch, session)
    monkeypatch.setattr(module.sys, "argv", argv)

    params = module._get_params()["params"]

    assert params["INGEST_MODE"] == expected_mode
    assert params["ROW_COUNT"] == "100000"
    assert session.queries == list(queried)


@pytest.mark.parametrize("source", ["argv", "session", "environment"])
@pytest.mark.parametrize("key", ["OPAL_PIPELINE", "INCIDENT_ID", "FEATURE_ROUTE_ID"])
def test_live_forbidden_overrides_still_resolve_and_reject(monkeypatch, capsys, source, key):
    module = load_notebook()
    clear_parameter_environment(monkeypatch)
    values = default_live_values(module)
    values[key] = "forbidden" if source == "session" else None
    session = ParameterSession(values)
    install_session(monkeypatch, session)
    argv = ["mode=live", "LIVE_CONFIG_ID=saved-profile"]
    if source == "argv":
        argv.append(f"{key}=forbidden")
    elif source == "environment":
        monkeypatch.setenv(key, "forbidden")
    monkeypatch.setattr(module.sys, "argv", argv)
    monkeypatch.setattr(module, "validate_snowflake_context", lambda **kwargs: None)
    monkeypatch.setattr(module, "read_cred", lambda *_: pytest.fail("forbidden override reached credential access"))

    params = module._get_params()["params"]

    assert params[key] == "forbidden"
    assert (key in session.queries) is (source != "argv")
    assert module._run_main_live(session, params, False, None) == 2
    assert "live configuration rejected" in capsys.readouterr().err


def test_live_saved_id_does_not_hide_inherited_inline_config(monkeypatch, capsys):
    module = load_notebook()
    clear_parameter_environment(monkeypatch)
    values = {**default_live_values(module), "LIVE_CONFIG": "{\"profile\":\"inherited\"}"}
    session = ParameterSession(values)
    install_session(monkeypatch, session)
    monkeypatch.setattr(module.sys, "argv", ["mode=live", "LIVE_CONFIG_ID=saved-profile"])
    monkeypatch.setattr(module, "validate_snowflake_context", lambda **kwargs: None)
    monkeypatch.setattr(module, "read_cred", lambda *_: pytest.fail("config conflict reached credential access"))

    params = module._get_params()["params"]

    assert params["LIVE_CONFIG"] == "{\"profile\":\"inherited\"}"
    assert "LIVE_CONFIG" in session.queries
    assert module._run_main_live(session, params, False, None) == 2
    assert "live configuration rejected" in capsys.readouterr().err


@pytest.mark.parametrize(("key", "value"), [
    ("OBSERVE_BASE_URL", "https://unapproved.invalid"),
    ("OBSERVE_CUSTOMER_ID", "other-tenant"),
])
def test_live_tenant_parameters_remain_validated(monkeypatch, capsys, key, value):
    module = load_notebook()
    clear_parameter_environment(monkeypatch)
    session = ParameterSession({**default_live_values(module), key: value})
    install_session(monkeypatch, session)
    monkeypatch.setattr(module.sys, "argv", ["mode=live", "LIVE_CONFIG_ID=saved-profile"])
    monkeypatch.setattr(module, "read_cred", lambda *_: pytest.fail("tenant rejection reached credential access"))

    params = module._get_params()["params"]

    assert params[key] == value
    assert module._run_main_live(session, params, False, None) == 2
    assert "live configuration rejected" in capsys.readouterr().err
