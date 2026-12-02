import ast
from pathlib import Path

REPO = Path(__file__).parents[2]


def test_ingest_and_notebook_sources_parse_with_python_310_grammar():
    sources = list((REPO / "observe_ingest").rglob("*.py")) + [
        REPO / "notebooks" / "observe_ingest.py",
        REPO / "notebooks" / "deploy_notebook.py",
    ]
    for source in sources:
        ast.parse(source.read_text(encoding="utf-8"), filename=str(source), feature_version=(3, 10))


def test_toolchain_floor_is_python_311_and_ruff_keeps_notebook_grammar():
    project = (REPO / "pyproject.toml").read_text()
    assert 'requires-python = ">=3.11"' in project
    assert 'target-version = "py310"' in project
