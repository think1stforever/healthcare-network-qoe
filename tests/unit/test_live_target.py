import pytest

from observe_ingest.live_target import (
    OBSERVE_TENANT_ID,
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_SCHEMA,
    SNOWFLAKE_WAREHOUSE,
    qualified_live_target,
    validate_observe_mutation,
    validate_snowflake_context,
)


def test_current_snowflake_contract_is_allowed():
    validate_snowflake_context(
        database="HEALTH_OPS_DB", schema="STG_OBSERVE", warehouse="HEALTH_OPS_WH_S"
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("database", "HEALTH_OPS_DB_PROD"),
        ("database", "health_ops_db"),
        ("database", None),
        ("schema", "STG_GEOHUB"),
        ("schema", "STG_OBSERVE "),
        ("schema", '"STG_OBSERVE"'),
        ("schema", "HEALTH_OPS_WH_S"),
        ("schema", None),
        ("warehouse", "OTHER_WH"),
        ("warehouse", "STG_OBSERVE"),
        ("warehouse", None),
    ],
)
def test_wrong_or_missing_runtime_context_fails(field, value):
    context = {
        "database": SNOWFLAKE_DATABASE,
        "schema": SNOWFLAKE_SCHEMA,
        "warehouse": SNOWFLAKE_WAREHOUSE,
    }
    context[field] = value
    with pytest.raises(ValueError, match=field):
        validate_snowflake_context(**context)


@pytest.mark.parametrize("name", ["OBSERVE_INGEST_RUN", "qoe_app_stage", "QOE_EXEC_DASHBOARD"])
def test_data_stage_and_streamlit_names_are_fully_qualified(name):
    assert qualified_live_target(name) == f"HEALTH_OPS_DB.STG_OBSERVE.{name.upper()}"


@pytest.mark.parametrize(
    "name",
    [
        "",
        "STG_GEOHUB.QOE_DATA",
        "HEALTH_OPS_DB_PROD.STG_OBSERVE.QOE_DATA",
        "HEALTH_OPS_DB.STG_OBSERVE.QOE_DATA",
        '"QOE_DATA"',
        "@QOE_STAGE/path",
        "QOE_DATA; DROP TABLE QOE_DATA",
        "QOE_DATA--",
        "QOE_DATA\n",
        "1QOE_DATA",
        "QOE DATA",
        "x" * 256,
        None,
    ],
)
def test_target_name_cannot_override_scope_or_inject_sql(name):
    with pytest.raises(ValueError, match="name"):
        qualified_live_target(name)


@pytest.mark.parametrize(
    "scope",
    [
        {"database": "HEALTH_OPS_DB_PROD"},
        {"database": None},
        {"schema": "STG_GEOHUB"},
        {"schema": "HEALTH_OPS_WH_S"},
        {"schema": None},
    ],
)
def test_target_scope_is_not_configurable_outside_approved_namespace(scope):
    with pytest.raises(ValueError):
        qualified_live_target("QOE_DATA", **scope)


@pytest.mark.parametrize("environment", ["dev", ["dev"]])
def test_mutable_observe_object_must_be_dev_in_shared_prod_tenant(environment):
    validate_observe_mutation(
        tenant_id="000000000000", tags={"environment": environment, "team": "sdwan", "product": "qoe"}
    )


@pytest.mark.parametrize("tenant_id", ["123456789012", "000000000000 ", "https://000000000000.observeinc.com", None])
def test_other_or_missing_observe_tenant_fails_even_for_dev_tags(tenant_id):
    with pytest.raises(ValueError, match="tenant"):
        validate_observe_mutation(tenant_id=tenant_id, tags={"environment": "dev"})


@pytest.mark.parametrize(
    "tags",
    [
        None,
        {},
        {"Environment": "dev"},
        {"environment": None},
        {"environment": "prod"},
        {"environment": "stage"},
        {"environment": "DEV"},
        {"environment": "dev "},
        {"environment": "dev,prod"},
        {"environment": []},
        {"environment": ["dev", "prod"]},
        {"environment": ["prod", "dev"]},
        {"environment": ["dev", "dev"]},
        {"environment": ["dev", None]},
        {"environment": {"dev": True}},
        {"environment": ("dev",)},
        [{"key": "environment", "values": ["dev"]}],
    ],
)
def test_missing_non_dev_mixed_or_invalid_environment_fails(tags):
    with pytest.raises(ValueError, match="environment"):
        validate_observe_mutation(tenant_id=OBSERVE_TENANT_ID, tags=tags)
