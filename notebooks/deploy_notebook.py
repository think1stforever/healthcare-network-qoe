from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
SNOWFLAKE_ACCOUNT = os.environ.get("SNOWFLAKE_ACCOUNT", "orgname-accountname")
SNOWFLAKE_ROLE = os.environ.get("SNOWFLAKE_ROLE", "HEALTH_OPS_ENG_ROLE")
SNOWFLAKE_DATABASE = os.environ.get("SNOWFLAKE_DATABASE", "HEALTH_OPS_DB")
SNOWFLAKE_SCHEMA = os.environ.get("SNOWFLAKE_SCHEMA", "STG_OBSERVE")
NOTEBOOK_NAME = os.environ.get("SNOWFLAKE_NOTEBOOK_NAME", "OBSERVE_INGEST_QOE")
NOTEBOOK_FQN = f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{NOTEBOOK_NAME}"
NOTEBOOK_REMOTE = f"snow://notebook/{NOTEBOOK_FQN}/versions/live/"
WAREHOUSE = os.environ.get("SNOWFLAKE_WAREHOUSE", "HEALTH_OPS_WH_S")
EXTERNAL_ACCESS_INTEGRATION = os.environ.get("OBSERVE_EAI", "QOE_OBSERVE_EAI")
SNOWFLAKE_SECRET = f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.QOE_OBSERVE_API_SECRET"


def build_notebook(source_text: str) -> dict[str, Any]:
    marker = '\nif __name__ == "__main__":'
    cell_source = source_text.split(marker, 1)[0].rstrip() + "\n"
    return {
        "cells": [
            {
                "cell_type": "code",
                "execution_count": None,
                "metadata": {},
                "outputs": [],
                "source": cell_source.splitlines(keepends=True),
            },
            {
                "cell_type": "code",
                "execution_count": None,
                "metadata": {},
                "outputs": [],
                "source": [
                    "_exit_code = main()\n",
                    "if _exit_code:\n",
                    "    raise RuntimeError(\"notebook execution failed\")\n",
                ],
            },
        ],
        "metadata": {
            "kernelspec": {"display_name": "Python 3.10", "language": "python", "name": "python3.10"},
            "language_info": {"name": "python", "version": "3.10.0"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


def package_files(repo_root: Path) -> list[Path]:
    return sorted(
        path
        for path in (repo_root / "observe_ingest").rglob("*")
        if path.is_file() and path.suffix in {".py", ".json", ".opal"}
    )


def _put(cursor: Any, source: Path, destination: str) -> None:
    source_uri = source.as_uri().replace("'", "''")
    cursor.execute(f"PUT '{source_uri}' '{destination}' AUTO_COMPRESS=FALSE OVERWRITE=TRUE")


def _build_sha(repo_root: Path) -> str:
    command = ["git", "-C", str(repo_root)]
    status = subprocess.check_output(
        command + ["status", "--porcelain", "--untracked-files=all", "--", "notebooks", "observe_ingest"],
        text=True,
    )
    if status.strip():
        raise RuntimeError("notebook and packaged source must be clean before deployment")
    source_paths = ["notebooks/observe_ingest.py"] + [
        path.relative_to(repo_root).as_posix() for path in package_files(repo_root)
    ]
    subprocess.check_output(command + ["ls-files", "--error-unmatch", "--"] + source_paths, text=True)
    sha = subprocess.check_output(command + ["rev-parse", "HEAD"], text=True).strip()
    if re.fullmatch(r"[0-9a-f]{40}", sha) is None:
        raise RuntimeError("Git build SHA is invalid")
    return sha


def _put_verified(cursor: Any, source: Path, destination: str, temporary_root: Path) -> None:
    expected_sha256 = hashlib.sha256(source.read_bytes()).digest()
    _put(cursor, source, destination)
    with tempfile.TemporaryDirectory(dir=temporary_root, prefix="readback-") as directory:
        readback_root = Path(directory)
        remote = (destination + source.name).replace("'", "''")
        target = readback_root.as_uri().replace("'", "''")
        cursor.execute(f"GET '{remote}' '{target}/'")
        readback = readback_root / source.name
        if not readback.is_file() or hashlib.sha256(readback.read_bytes()).digest() != expected_sha256:
            raise RuntimeError(f"notebook upload SHA256 verification failed: {source.name}")


def _package_notebook(cursor: Any, repo_root: Path, temporary_root: Path) -> None:
    source_path = repo_root / "notebooks" / "observe_ingest.py"
    document = build_notebook(source_path.read_text(encoding="utf-8"))
    notebook_path = temporary_root / f"{NOTEBOOK_NAME}.ipynb"
    notebook_path.write_text(json.dumps(document, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    _put_verified(cursor, notebook_path, NOTEBOOK_REMOTE, temporary_root)
    for source in package_files(repo_root):
        relative = source.relative_to(repo_root / "observe_ingest")
        remote_dir = NOTEBOOK_REMOTE + "observe_ingest/"
        if relative.parent != Path("."):
            remote_dir += relative.parent.as_posix() + "/"
        _put_verified(cursor, source, remote_dir, temporary_root)


def _notebook_properties(cursor: Any) -> dict[str, Any]:
    cursor.execute(f"DESCRIBE NOTEBOOK {NOTEBOOK_FQN}")
    columns = [column[0].lower() for column in (cursor.description or ())]
    row = cursor.fetchone()
    if row is None:
        raise RuntimeError("notebook description is empty")
    return dict(zip(columns, row))


def _describe_notebook(cursor: Any) -> dict[str, Any]:
    values = _notebook_properties(cursor)
    for key in ("query_warehouse", "code_warehouse"):
        if str(values.get(key, "")).upper() != WAREHOUSE:
            raise RuntimeError("notebook warehouse configuration is not HEALTH_OPS_WH_S")
    if values.get("runtime_name") != "SYSTEM$WAREHOUSE_RUNTIME":
        raise RuntimeError("notebook runtime is not the pinned warehouse runtime")
    if values.get("main_file") != f"{NOTEBOOK_NAME}.ipynb":
        raise RuntimeError("notebook main file is not the generated entrypoint")
    if EXTERNAL_ACCESS_INTEGRATION not in str(values.get("external_access_integrations", "")):
        raise RuntimeError("notebook external access integration is not attached")
    if "cred" not in str(values.get("external_access_secrets", "")).lower():
        raise RuntimeError("notebook secret alias cred is not attached")
    return values


def deploy(connection: Any, repo_root: Path = REPO_ROOT) -> None:
    repo_root = repo_root.resolve()
    build_sha = _build_sha(repo_root)
    cursor = connection.cursor()
    try:
        cursor.execute("SHOW NOTEBOOKS LIKE 'OBSERVE_INGEST_QOE' IN SCHEMA HEALTH_OPS_DB.STG_OBSERVE")
        if not cursor.fetchall():
            cursor.execute(
                f"CREATE NOTEBOOK {NOTEBOOK_FQN} MAIN_FILE='{NOTEBOOK_NAME}.ipynb' "
                f"QUERY_WAREHOUSE={WAREHOUSE} WAREHOUSE={WAREHOUSE} RUNTIME_NAME='SYSTEM$WAREHOUSE_RUNTIME'"
            )
            cursor.execute(f"ALTER NOTEBOOK {NOTEBOOK_FQN} SET COMMENT=''")
            needs_live_version = True
        else:
            cursor.execute(f"ALTER NOTEBOOK {NOTEBOOK_FQN} SET COMMENT=''")
            needs_live_version = not _notebook_properties(cursor).get("live_version_location_uri")
        if needs_live_version:
            cursor.execute(f"ALTER NOTEBOOK {NOTEBOOK_FQN} ADD LIVE VERSION FROM LAST")
        with tempfile.TemporaryDirectory(prefix="observe-ingest-notebook-") as directory:
            _package_notebook(cursor, repo_root, Path(directory))
        cursor.execute(
            f"ALTER NOTEBOOK {NOTEBOOK_FQN} SET "
            f"EXTERNAL_ACCESS_INTEGRATIONS=({EXTERNAL_ACCESS_INTEGRATION}) "
            f"SECRETS=('cred'={SNOWFLAKE_SECRET})"
        )
        _describe_notebook(cursor)
        if _build_sha(repo_root) != build_sha:
            raise RuntimeError("Git build SHA changed during deployment")
        marker = json.dumps({"build_sha": build_sha, "run_id_param": True}, separators=(",", ":"))
        cursor.execute(f"ALTER NOTEBOOK {NOTEBOOK_FQN} SET COMMENT='{marker}'")
    finally:
        cursor.close()


def main() -> int:
    user = os.environ.get("SNOWFLAKE_DEPLOY_USER")
    token = os.environ.get("SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN")
    if not user or not token:
        message = (
            "Set SNOWFLAKE_DEPLOY_USER and SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN "
            "through approved protected runtime configuration."
        )
        print(message, file=sys.stderr)
        return 1
    connection = None
    try:
        import snowflake.connector  # noqa: TID251

        connection = snowflake.connector.connect(  # noqa: TID251
            account=SNOWFLAKE_ACCOUNT,
            user=user,
            authenticator="PROGRAMMATIC_ACCESS_TOKEN",
            token=token,
            role=SNOWFLAKE_ROLE,
            warehouse=WAREHOUSE,
            database=SNOWFLAKE_DATABASE,
            schema=SNOWFLAKE_SCHEMA,
        )
        deploy(connection)
    except Exception:
        print("Notebook deployment failed; details redacted", file=sys.stderr)
        return 1
    finally:
        if connection is not None:
            connection.close()
    print("Notebook OBSERVE_INGEST_QOE packaged and registered; notebook execution was not run")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
