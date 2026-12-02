"""Print the read-only BAU registry coverage summary (decision 127) for DEV.

Usage: SNOWFLAKE_DEPLOY_USER=... SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN=... \
    uv run --extra deploy python -m scripts.qoe_bau_registry_coverage
Exit code 0 = OK, 1 = REGISTRY_COVERAGE_LOW or INCOMPLETE, 2 = configuration or query error.
"""
from __future__ import annotations

import json
import os
import sys

from observe_ingest.bau_coverage import build_bau_registry_coverage_sql, evaluate_bau_registry_coverage


def main() -> int:
    user = os.environ.get("SNOWFLAKE_DEPLOY_USER")
    token = os.environ.get("SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN")
    if not user or not token:
        print("Set SNOWFLAKE_DEPLOY_USER and SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN", file=sys.stderr)
        return 2
    try:
        import snowflake.connector  # noqa: TID251

        with snowflake.connector.connect(  # noqa: TID251
            account=os.environ.get("SNOWFLAKE_ACCOUNT", "orgname-accountname"),
            user=user,
            authenticator="PROGRAMMATIC_ACCESS_TOKEN",
            token=token,
            role=os.environ.get("SNOWFLAKE_ROLE", "HEALTH_OPS_ENG_ROLE"),
            warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "HEALTH_OPS_WH_S"),
            database=os.environ.get("SNOWFLAKE_DATABASE", "HEALTH_OPS_DB"),
            schema=os.environ.get("SNOWFLAKE_SCHEMA", "STG_OBSERVE"),
        ) as connection:
            cursor = connection.cursor(snowflake.connector.DictCursor)  # noqa: TID251
            rows = cursor.execute(build_bau_registry_coverage_sql()).fetchall()
    except Exception as error:
        print(f"BAU registry coverage query failed error_class={type(error).__name__}", file=sys.stderr)
        return 2
    summary = evaluate_bau_registry_coverage(rows)
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0 if summary["status"] == "OK" else 1


if __name__ == "__main__":
    raise SystemExit(main())
