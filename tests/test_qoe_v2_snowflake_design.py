from pathlib import Path


def test_edge_fallback_baseline_uses_the_approved_site_code_grain():
    design_path = Path(__file__).resolve().parents[1] / "docs/QOE_V2_SNOWFLAKE_DESIGN.md"
    baseline_row = next(
        line for line in design_path.read_text().splitlines() if line.startswith("| `QOE_V2_PATH_BASELINE` |")
    )
    assert "`SITE_CODE VARCHAR(32)`" in baseline_row
    assert "edge-site prefix" in baseline_row
    assert "source `site_code` is the edge prefix" in baseline_row
    assert "`EDGE_KEY_HASH VARCHAR(64)`" not in baseline_row


def test_run_contract_pins_feature_table_version_and_row_set():
    design_path = Path(__file__).resolve().parents[1] / "docs/QOE_V2_SNOWFLAKE_DESIGN.md"
    design = design_path.read_text()
    selector_row = next(
        line for line in design.splitlines() if line.startswith("| `QOE_V2_RUN_FEATURE_SOURCE` |")
    )
    for column in (
        "FEATURE_TABLE",
        "REPLAY_MODE",
        "FEATURE_VERSION",
        "OPAL_SHA256",
        "FEATURE_WINDOW_START_UTC",
        "FEATURE_WINDOW_END_UTC",
        "FEATURE_CONTEXT_HASH",
        "SCOPE_HASH",
        "SOURCE_LINEAGE_ROW_COUNT",
        "SOURCE_LINEAGE_HASH",
        "SOURCE_ATTEMPT_SET_HASH",
        "FEATURE_ROW_COUNT",
        "FEATURE_SET_HASH",
    ):
        assert column in selector_row
    assert (
        "INPUT_CONTEXT_HASH` includes sorted `QOE_V2_RUN_SOURCE` attempts and the "
        "pinned materialization, feature selector, lineage, attempt-set, and feature-row hashes"
    ) in design
    assert "Join each feature row to one selector" in design


def test_feature_source_lineage_preserves_each_source_identity():
    design_path = Path(__file__).resolve().parents[1] / "docs/QOE_V2_SNOWFLAKE_DESIGN.md"
    design = design_path.read_text()
    lineage_row = next(
        line for line in design.splitlines() if line.startswith("| `QOE_FEAT_SOURCE_LINEAGE` |")
    )
    for column in (
        "FEATURE_TABLE",
        "FEATURE_VERSION",
        "OPAL_SHA256",
        "FEATURE_CONTEXT_HASH",
        "SOURCE_DATASET_ID",
        "ROUTE",
        "SCOPE_KIND",
        "SCOPE_VERSION",
        "SCOPE_HASH",
        "CONTEXT_HASH",
        "INGEST_RUN_ID",
    ):
        assert column in lineage_row
    assert "one row per source identity per feature materialization" in design


def test_feature_run_selector_maps_lineage_to_exact_source_attempts():
    design_path = Path(__file__).resolve().parents[1] / "docs/QOE_V2_SNOWFLAKE_DESIGN.md"
    design = design_path.read_text()
    selector_row = next(
        line for line in design.splitlines() if line.startswith("| `QOE_V2_RUN_FEATURE_SOURCE` |")
    )
    for column in (
        "FEATURE_CONTEXT_HASH",
        "SOURCE_LINEAGE_ROW_COUNT",
        "SOURCE_LINEAGE_HASH",
        "SOURCE_ATTEMPT_SET_HASH",
    ):
        assert column in selector_row
    assert "SOURCE_DATASET_IDS" not in selector_row
    assert "Map each lineage identity to exact `QOE_V2_RUN_SOURCE` attempts" in design
    assert "lineage `ROUTE` maps to `QOE_V2_RUN_SOURCE.ROUTE_ID`" in design
    assert "`SOURCE_RUN_ID` = `INGEST_RUN_ID`" in design
    assert "Do not pair the `SOURCE_DATASET_IDS` array with one source `CONTEXT_HASH`" in design


def test_materialization_id_distinguishes_otherwise_identical_attempts():
    design_path = Path(__file__).resolve().parents[1] / "docs/QOE_V2_SNOWFLAKE_DESIGN.md"
    design = design_path.read_text()
    materialization_spec = next(line for line in design.splitlines() if "build_feature_materialization_id" in line)
    for field in (
        "FEATURE_TABLE",
        "FEATURE_VERSION",
        "OPAL_SHA256",
        "FEATURE_CONTEXT_HASH",
        "REPLAY_MODE",
        "WINDOW_START_UTC",
        "WINDOW_END_UTC",
        "INGEST_RUN_ID",
    ):
        assert field in materialization_spec
    feature_rows = [
        line
        for line in design.splitlines()
        if line.startswith("| `QOE_FEAT_") and "_5M` |" in line
    ]
    assert len(feature_rows) == 6
    assert all("FEATURE_MATERIALIZATION_ID" in line for line in feature_rows)
    lineage_row = next(
        line for line in design.splitlines() if line.startswith("| `QOE_FEAT_SOURCE_LINEAGE` |")
    )
    selector_row = next(
        line for line in design.splitlines() if line.startswith("| `QOE_V2_RUN_FEATURE_SOURCE` |")
    )
    assert "FEATURE_MATERIALIZATION_ID" in lineage_row
    assert "FEATURE_MATERIALIZATION_ID" in selector_row
    shared = ("QOE_FEAT_SDWAN_PATH_5M", "qoe-feat-v1", "opal", "feature-context", "as_known", "start", "end")
    attempt_a = (*shared, "ingest-a")
    attempt_b = (*shared, "ingest-b")
    assert attempt_a[:-1] == attempt_b[:-1]
    assert attempt_a[-1] != attempt_b[-1]
    assert attempt_a != attempt_b


def test_materialization_registry_pins_only_completed_attempts():
    design_path = Path(__file__).resolve().parents[1] / "docs/QOE_V2_SNOWFLAKE_DESIGN.md"
    design = design_path.read_text()
    registry_row = next(
        line for line in design.splitlines() if line.startswith("| `QOE_FEAT_MATERIALIZATION` |")
    )
    for field in (
        "FEATURE_MATERIALIZATION_ID",
        "STATUS",
        "ROW_COUNT",
        "ROW_SET_HASH",
        "STARTED_AT_UTC",
        "COMPLETED_AT_UTC",
    ):
        assert field in registry_row
    assert "exactly one `COMPLETED` materialization per required `FEATURE_TABLE`" in design
    assert "A caller may provide an explicit `FEATURE_MATERIALIZATION_ID`" in design
    assert "only after all feature and lineage rows are written" in design
