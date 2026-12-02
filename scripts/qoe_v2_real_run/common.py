"""Shared pieces of the real-data runners: CI key-pair connection, query helper, code sanitizer, output writer."""
import json
import os
import re
from pathlib import Path

from scripts.qoe_v2_sql_check import (
    SNOWFLAKE_ACCOUNT,
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_ROLE,
    SNOWFLAKE_SCHEMA,
    SNOWFLAKE_WAREHOUSE,
)

# One CALL (a BAU-day BOCPD chunk, M1/HMM training over seven days, a 12-tick replay batch) may run long.
STATEMENT_TIMEOUT_SECONDS = 3600
CODE = re.compile(r"[A-Z0-9_]{1,64}")  # reason codes such as MISSING_OR_AMBIGUOUS_FEATURE_MATERIALIZATION
ERROR_TYPE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")  # exception class names such as ProgrammingError


def connect_from_environment(application):
    """DEV key-pair connection from the same secrets and constants as qoe_v2_sql_check."""
    connector = __import__("snowflake.connector", fromlist=["connect"])
    username = os.environ.get("SNOWFLAKE_DDL_USERNAME_NONPROD", "")
    private_key = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH", "")
    if not username or not private_key or not Path(private_key).is_file():
        raise RuntimeError("Snowflake non-production credentials are missing")
    return connector.connect(
        account=SNOWFLAKE_ACCOUNT, user=username, private_key_file=private_key, role=SNOWFLAKE_ROLE,
        database=SNOWFLAKE_DATABASE, schema=SNOWFLAKE_SCHEMA, warehouse=SNOWFLAKE_WAREHOUSE, application=application,
        session_parameters={"STATEMENT_TIMEOUT_IN_SECONDS": STATEMENT_TIMEOUT_SECONDS})


def rows(cur, sql, params=None):
    cur.execute(sql, params)
    return cur.fetchall()


def code(value):
    """Keep fixed identifiers (statuses, reason/stage codes, SQLSTATEs); drop free text such as error messages."""
    return value if isinstance(value, str) and CODE.fullmatch(value) else None


def run_safely(work):
    """work() or, if it raises, sanitized failure metadata. A database or driver error message may carry data, so
    neither the message nor the traceback is printed or written (only the exception type, SQLSTATE and error number)."""
    try:
        return work()
    except Exception as error:  # noqa: BLE001 - the CLI boundary for every connector and query failure
        errno = getattr(error, "errno", None)
        return {"ok": False, "reason": "EXCEPTION",
                "error_type": type(error).__name__ if ERROR_TYPE.fullmatch(type(error).__name__) else None,
                "sqlstate": code(getattr(error, "sqlstate", None)),
                "errno": errno if isinstance(errno, int) and not isinstance(errno, bool) else None}


def write_output(path, result):
    """Write the aggregate result in the shape the redaction gate validates (qoe_live_run._valid_qoe_v2_real_run)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"workflow": "qoe_v2_real_run", "result": result}, indent=2, default=str))


def privileges(cur, procedure_names, read_tables, write_tables):
    """Read-only check that the session role can run the given procedures and read/write the given DEV tables.

    Procedures that EXECUTE AS OWNER write with the owner's privileges, so the session role then needs only USAGE on
    them (SHOW PROCEDURES lists a procedure only if the role can use it). Otherwise the role itself needs INSERT and
    DELETE on every write table. OWNERSHIP counts as every privilege.
    """
    shown = rows(cur, f"SHOW PROCEDURES LIKE 'QOE_V2_%' IN SCHEMA {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}")
    columns = [c[0].lower() for c in cur.description]
    signatures = {r[columns.index("name")]: r[columns.index("arguments")].split(" RETURN")[0] for r in shown}
    execute_as = {}
    for name in procedure_names:
        if name in signatures:
            signature = re.sub(r"\s+", " ", re.sub(r"[\[\]]", "", signatures[name]))
            described = dict((str(k).lower(), v) for k, v, *_ in rows(cur, f"DESCRIBE PROCEDURE {signature}"))
            execute_as[name] = str(described.get("execute as", "")).upper()
    tables = sorted(set(read_tables) | set(write_tables))
    granted = {}
    for table, privilege in rows(cur, f"""
            SELECT TABLE_NAME, PRIVILEGE_TYPE FROM {SNOWFLAKE_DATABASE}.INFORMATION_SCHEMA.TABLE_PRIVILEGES
            WHERE TABLE_SCHEMA=%s AND IS_ROLE_IN_SESSION(GRANTEE)
              AND TABLE_NAME IN ({",".join(["%s"] * len(tables))})""",
            (SNOWFLAKE_SCHEMA, *tables)):
        granted.setdefault(table, set()).add(privilege)
    return evaluate_privileges(procedure_names, execute_as, granted, read_tables, write_tables)


def evaluate_privileges(procedure_names, execute_as, granted, read_tables, write_tables):
    def has(table, privilege):
        return bool(granted.get(table, set()) & {privilege, "OWNERSHIP"})
    missing = [f"USAGE:{name}" for name in procedure_names if name not in execute_as]
    missing += [f"SELECT:{table}" for table in read_tables if not has(table, "SELECT")]
    if not all(execute_as.get(name) == "OWNER" for name in procedure_names):
        missing += [f"{privilege}:{table}" for table in write_tables for privilege in ("INSERT", "DELETE")
                    if not has(table, privilege)]
    return {"ok": not missing, "missing": missing, "execute_as": execute_as}
