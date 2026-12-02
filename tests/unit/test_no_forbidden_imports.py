import ast
import pathlib

BANNED_TOP_LEVEL = {"requests", "snowflake"}


def _iter_package_files():
    root = pathlib.Path(__file__).parent.parent.parent / "observe_ingest"
    return sorted(root.rglob("*.py"))


def test_no_forbidden_imports_in_observe_ingest():
    offenders = []
    for path in _iter_package_files():
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".")[0]
                    if top in BANNED_TOP_LEVEL:
                        offenders.append(f"{path}: import {alias.name}")
            elif isinstance(node, ast.ImportFrom):
                mod = (node.module or "").split(".")[0]
                if mod in BANNED_TOP_LEVEL:
                    offenders.append(f"{path}: from {node.module} import ...")
    assert offenders == [], f"forbidden imports found: {offenders}"


def test_package_has_expected_modules():
    root = pathlib.Path(__file__).parent.parent.parent / "observe_ingest"
    names = {p.stem for p in root.glob("*.py")}
    expected = {"errors", "types", "run_id", "hashing", "windowing", "redact",
                "client", "snowflake_sql", "manifest", "pipeline"}
    missing = expected - names
    assert missing == set(), f"missing modules: {missing}"
