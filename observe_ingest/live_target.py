import os
import re
from collections.abc import Mapping

OBSERVE_TENANT_ID = (
    os.environ.get("OBSERVE_CUSTOMER_ID")
    or os.environ.get("OBSERVE_TENANT_ID")
    or "000000000000"
)
SNOWFLAKE_DATABASE = os.environ.get("SNOWFLAKE_DATABASE") or "HEALTH_OPS_DB"
SNOWFLAKE_SCHEMA = os.environ.get("SNOWFLAKE_SCHEMA") or "STG_OBSERVE"
SNOWFLAKE_WAREHOUSE = os.environ.get("SNOWFLAKE_WAREHOUSE") or "HEALTH_OPS_WH_S"


def _validate_snowflake_scope(database: str | None, schema: str | None) -> None:
    if database != SNOWFLAKE_DATABASE:
        raise ValueError(f"live database must be {SNOWFLAKE_DATABASE}")
    if schema != SNOWFLAKE_SCHEMA:
        raise ValueError(f"live schema must be {SNOWFLAKE_SCHEMA}")


def validate_snowflake_context(*, database: str | None, schema: str | None, warehouse: str | None) -> None:
    _validate_snowflake_scope(database, schema)
    if warehouse != SNOWFLAKE_WAREHOUSE:
        raise ValueError(f"live warehouse must be {SNOWFLAKE_WAREHOUSE}")


def qualified_live_target(
    name: str, *, database: str = SNOWFLAKE_DATABASE, schema: str = SNOWFLAKE_SCHEMA
) -> str:
    _validate_snowflake_scope(database, schema)
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,254}", name):
        raise ValueError("live target name must be a simple unquoted identifier")
    return f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{name.upper()}"


def validate_observe_mutation(*, tenant_id: str | None, tags: Mapping[str, str | list[str]] | None) -> None:
    if tenant_id != OBSERVE_TENANT_ID:
        raise ValueError(f"mutable Observe object tenant must be {OBSERVE_TENANT_ID}")
    environment = tags.get("environment") if isinstance(tags, Mapping) else None
    if environment != "dev" and environment != ["dev"]:
        raise ValueError("mutable Observe object environment must be exactly dev")
