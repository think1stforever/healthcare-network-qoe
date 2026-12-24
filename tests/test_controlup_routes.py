import copy
from datetime import datetime, timezone

import pytest

from notebooks.observe_ingest import _route_scope, _route_window
from observe_ingest.route_manifest import load_route_manifest
from observe_ingest.types import Window

VERSION = "qoe-sample-controlup-v1"


def test_controlup_routes_are_separate_and_pinned():
    manifest = load_route_manifest(version=VERSION)
    assert len(manifest.run_routes) == 4
    assert len(load_route_manifest(version="qoe-v1-e2e-sample").run_routes) == 14
    route = manifest.route_for("41000020", route_id="baseline_7d")
    assert route.scope["kind"] == "approved_reference_aggregate"
    assert route.projection_table == "QOE_REFERENCE_SNAPSHOT"
    assert (
        _route_scope(
            None,
            route,
            manifest,
            Window(
                datetime(2026, 9, 8, 21, 10, tzinfo=timezone.utc), datetime(2026, 9, 15, 21, 10, tzinfo=timezone.utc)
            ),
        )[0]
        == route.scope["filter_opal"]
    )


def test_controlup_window_cannot_change():
    manifest = load_route_manifest(version=VERSION)
    route = manifest.route_for("41000020", route_id="baseline_7d")
    with pytest.raises(ValueError):
        _route_window(
            route,
            Window(
                datetime(2026, 9, 15, 20, 45, tzinfo=timezone.utc), datetime(2026, 9, 16, 4, 15, tzinfo=timezone.utc)
            ),
            incident_window=manifest.incident_window,
        )


def test_controlup_manifest_rejects_unapproved_columns():
    import json
    from importlib.resources import files

    data = json.loads(files("observe_ingest").joinpath("routes/qoe_v1_e2e_sample_controlup.json").read_text())
    bad = copy.deepcopy(data)
    bad["routes"][0]["scope"]["approved_fields"].append("hostname")
    with pytest.raises(ValueError):
        load_route_manifest(bad)


def test_packaged_manifest_versions_fit_landing_columns():
    import json
    from importlib.resources import files
    for path in files("observe_ingest").joinpath("routes").iterdir():
        if path.name.endswith(".json"):
            assert len(json.loads(path.read_text())["version"]) <= 32


def test_controlup_health_check_fails_before_any_probe():
    from unittest.mock import Mock

    from observe_ingest.health_check import health_check
    manifest = load_route_manifest(version=VERSION)
    client = Mock()
    window = Window(datetime(2026, 9, 15, 21, tzinfo=timezone.utc), datetime(2026, 9, 15, 21, 1, tzinfo=timezone.utc))
    with pytest.raises(ValueError, match="disabled"):
        health_check(client=client, manifest=manifest, window=window)
    client.probe_dataset.assert_not_called()


def test_baseline_reference_key_uses_the_approved_pooled_grain():
    from observe_ingest.hashing import REFERENCE_AGGREGATE_GRAINS
    from observe_ingest.projections import build_projection_merge

    sql = build_projection_merge(dataset_id="41000020", scope_kind="approved_reference_aggregate")
    assert REFERENCE_AGGREGATE_GRAINS["41000020"] == ("scout_id", "sub_type")
    assert REFERENCE_AGGREGATE_GRAINS["41000021"] == ("scout_id", "sub_type")
    assert "CONCAT_WS(CHR(31), COALESCE(" in sql
    assert 'l.RAW_PAYLOAD:"scout_id"::VARCHAR' in sql
    assert 'l.RAW_PAYLOAD:"sub_type"::VARCHAR' in sql
    assert 'l.RAW_PAYLOAD:"site_code"::VARCHAR' not in sql
    assert sql.count("::VARCHAR, '')") == 2


@pytest.mark.parametrize("dataset_id", ["41000020", "41000021"])
def test_approved_controlup_baseline_lands_without_site_dimension(dataset_id):
    from observe_ingest.manifest import load_manifest
    from observe_ingest.pipeline import run
    from tests.unit.test_approved_route_opal import ApprovedClient
    from tests.unit.test_pipeline import FakeExecutor

    route_manifest = load_route_manifest(version=VERSION)
    route = route_manifest.route_for(dataset_id, route_id="baseline_7d")
    manifest = load_manifest({
        "version": route_manifest.version,
        "route_id": route.route_id,
        "required_fields": route.scope["approved_fields"],
        "approved_fields": route.scope["approved_fields"],
        "scope_kind": route.scope["kind"],
        "approved_filter": route.scope["filter_opal"],
        "approved_opal_sha256": route.scope["approved_opal_sha256"],
    })
    row = {
        "scout_id": "synthetic-scout",
        "sub_type": "net_http" if dataset_id == "41000021" else "entra_id",
        "tests": 7,
        "first_test": "2026-09-08T21:10:00Z",
        "last_test": "2026-09-15T21:10:00Z",
        "gap_p50_s": 60.0,
        "gap_p95_s": 80.0,
        "success_rate": 0.8,
    }
    executor = FakeExecutor()

    result = run(
        client=ApprovedClient(row),
        sql_executor=executor,
        manifest=manifest,
        window=Window(
            datetime(2026, 9, 8, 21, 10, tzinfo=timezone.utc),
            datetime(2026, 9, 15, 21, 10, tzinfo=timezone.utc),
        ),
        incident_id="INC0010001",
        run_id="R-controlup-baseline",
        initial_watermark=None,
        dataset_id=dataset_id,
        started_at=datetime(2026, 9, 15, 21, 10, tzinfo=timezone.utc),
        opal=manifest.approved_filter,
    )

    assert result.status == "success", result
    assert result.rows_landed == 1
    assert result.error_class is None


def test_controlup_approval_metadata_is_not_pending():
    manifest = load_route_manifest(version=VERSION)
    assert "PENDING" not in manifest.status
    assert "PENDING" not in manifest.incident_window_status
    assert "disabled" in manifest.health_check["status"]
    assert all("UNCONFIRMED" not in route.extraction_window["bounds"] for route in manifest.run_routes)
