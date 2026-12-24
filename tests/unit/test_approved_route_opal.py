import hashlib
import json
from dataclasses import replace
from datetime import datetime, timezone

import pytest

import observe_ingest.pipeline as pipeline
from observe_ingest.manifest import load_manifest
from observe_ingest.pipeline import _parse_event_time, run
from observe_ingest.scope import validate_filter_only_opal, validate_route_opal
from observe_ingest.types import Manifest, Window
from tests.unit.test_pipeline import FakeClient, FakeExecutor

FIELDS = ("test_time", "value")
PROJECTION = "filter value > 0\npick_col test_time, value"
AGGREGATE = "filter value > 0\nstats count=count()"


def test_raw_validation_unchanged():
    for kind in ("unscoped", "approved_filter", "metric_catalog"):
        assert validate_route_opal("filter value > 0", scope_kind=kind) == validate_filter_only_opal(
            "filter value > 0"
        )
        with pytest.raises(ValueError):
            validate_route_opal(PROJECTION, scope_kind=kind)


@pytest.mark.parametrize("opal", [PROJECTION, "pick_col test_time, value"])
def test_projection_accepts_only_approved_fields(opal):
    assert validate_route_opal(opal, scope_kind="approved_projection", approved_fields=FIELDS) == opal


@pytest.mark.parametrize("opal", [
    "pick_col value, test_time",
    "pick_col test_time, value, secret",
    "pick_col test_time, value=value+1",
    "pick_col test_time, value\nstats count=count()",
    "filter value > 0 | pick_col test_time, value",
    "filter value > 0; pick_col test_time, value",
    "make_col secret=1\npick_col test_time, value",
    "filter value > 0\nfilter true\npick_col test_time, value",
    "pick_col test_time, value # hidden",
    "pick_col test_time, value\npick_col test_time, value",
])
def test_projection_rejects_unapproved_operations(opal):
    with pytest.raises(ValueError):
        validate_route_opal(opal, scope_kind="approved_projection", approved_fields=FIELDS)


@pytest.mark.parametrize("fields", [(), ("value", "value"), ("value=secret",), ("value\nsecret",)])
def test_projection_rejects_invalid_approved_fields(fields):
    with pytest.raises(ValueError):
        validate_route_opal("pick_col value", scope_kind="approved_projection", approved_fields=fields)


def test_projection_exact_manifest_text_when_supplied():
    with pytest.raises(ValueError):
        validate_route_opal(PROJECTION + " ", scope_kind="approved_projection",
                           approved_fields=FIELDS, approved_filter=PROJECTION)


def test_aggregate_requires_exact_text_and_sha256():
    digest = hashlib.sha256(AGGREGATE.encode()).hexdigest()
    assert validate_route_opal(AGGREGATE, scope_kind="approved_reference_aggregate",
                              approved_filter=AGGREGATE, approved_opal_sha256=digest) == AGGREGATE
    for opal, approved, sha in (
        (AGGREGATE + " ", AGGREGATE, digest),
        (AGGREGATE, AGGREGATE, "0" * 64),
        (AGGREGATE, None, digest),
        (AGGREGATE, AGGREGATE, None),
        ("", "", hashlib.sha256(b"").hexdigest()),
    ):
        with pytest.raises(ValueError):
            validate_route_opal(opal, scope_kind="approved_reference_aggregate",
                               approved_filter=approved, approved_opal_sha256=sha)


def test_manifest_load_propagates_approvals():
    manifest = load_manifest({"version": "v1", "route_id": "r", "required_fields": list(FIELDS),
                              "approved_fields": list(FIELDS), "approved_opal_sha256": "digest"})
    assert manifest.approved_fields == FIELDS
    assert manifest.approved_opal_sha256 == "digest"


class ApprovedClient:
    def __init__(self, row):
        self.row = row
        self.manifest = None

    def query_dataset(self, dataset_id, window, opal="", *, manifest=None):
        self.manifest = manifest
        yield 0, None, [json.dumps(self.row)]


def execute(manifest, client, executor, *, opal=PROJECTION, dataset_id="1"):
    return run(client=client, sql_executor=executor, manifest=manifest,
               window=Window(datetime(2026, 5, 1, tzinfo=timezone.utc),
                             datetime(2026, 5, 2, tzinfo=timezone.utc)),
               incident_id="INC", run_id="R", initial_watermark=None, dataset_id=dataset_id,
               started_at=datetime(2026, 5, 2, tzinfo=timezone.utc), opal=opal)


def projection_manifest():
    return Manifest(version="v1", route_id="r", required_fields=list(FIELDS),
                    scope_kind="approved_projection", approved_fields=FIELDS, approved_filter=PROJECTION)


@pytest.mark.parametrize("row", [
    {"test_time": "2026-05-01T00:00:00Z", "value": 1, "secret": 1},
    {"test_time": "2026-05-01T00:00:00Z"},
])
def test_projection_exact_row_fields_fail_before_landing(row):
    executor = FakeExecutor()
    client = ApprovedClient(row)
    result = execute(projection_manifest(), client, executor)
    assert result.status == "failure"
    assert result.error_class == "schema_drift"
    assert result.rows_landed == 0
    assert not any("batch_json" in params for _, params in executor.calls)
    assert client.manifest == projection_manifest()


def test_projection_required_fields_must_match_approval_before_run():
    executor = FakeExecutor()
    with pytest.raises(ValueError):
        execute(replace(projection_manifest(), required_fields=["test_time"]), FakeClient(), executor)
    assert executor.calls == []


def test_projection_success_passes_manifest():
    client = ApprovedClient({"value": 1, "test_time": "2026-05-01T00:00:00Z"})
    result = execute(projection_manifest(), client, FakeExecutor())
    assert result.status == "success"
    assert result.rows_landed == 1
    assert client.manifest == projection_manifest()


@pytest.mark.parametrize("key", ["test_time", "first_test"])
def test_synthetic_event_time_keys(key):
    assert _parse_event_time({key: "2026-05-01T00:00:00Z"}) == (
        datetime(2026, 5, 1, tzinfo=timezone.utc), "parsed"
    )


def test_aggregate_pipeline_passes_manifest():
    manifest = Manifest(version="v1", route_id="r", required_fields=["count"],
                        scope_kind="approved_reference_aggregate", approved_fields=("count",),
                        approved_filter=AGGREGATE,
                        approved_opal_sha256=hashlib.sha256(AGGREGATE.encode()).hexdigest())
    client = ApprovedClient({"count": 4})
    result = execute(manifest, client, FakeExecutor(), opal=AGGREGATE)
    assert result.status == "success"
    assert result.rows_landed == 1
    assert client.manifest == manifest


@pytest.mark.parametrize("scope_kind", ["approved_projection", "approved_reference_aggregate"])
@pytest.mark.parametrize("dataset_id", ["41000020", "41000021", "41000003", "41000001"])
def test_synthetic_pipeline_passes_projection_scope(monkeypatch, scope_kind, dataset_id):
    calls = []

    def build_merge(**kwargs):
        calls.append(kwargs)
        return "SELECT 1"

    monkeypatch.setitem(pipeline.PROJECTION_TABLE_BY_DATASET_ID, dataset_id, "QOE_SYNTHETIC_TEST")
    monkeypatch.setattr("observe_ingest.pipeline.build_projection_merge", build_merge)
    manifest = projection_manifest()
    row = {"test_time": "2026-05-01T00:00:00Z", "value": 1}
    opal = PROJECTION
    if scope_kind == "approved_reference_aggregate":
        row = {"count": 4, "scout_id": "s", "sub_type": "t", "site_code": "MEHOSP1",
               "direction": "RX", "utc_hour": 1}
        manifest = replace(manifest, scope_kind=scope_kind, required_fields=list(row), approved_fields=tuple(row),
                           approved_filter=AGGREGATE,
                           approved_opal_sha256=hashlib.sha256(AGGREGATE.encode()).hexdigest())
        opal = AGGREGATE
    result = execute(manifest, ApprovedClient(row), FakeExecutor(), opal=opal, dataset_id=dataset_id)
    assert result.status == "success"
    assert calls[0]["scope_kind"] == scope_kind


def test_aggregate_extra_fields_fail_before_landing():
    manifest = Manifest(version="v1", route_id="r", required_fields=["count"], approved_fields=("count",),
                        scope_kind="approved_reference_aggregate", approved_filter=AGGREGATE,
                        approved_opal_sha256=hashlib.sha256(AGGREGATE.encode()).hexdigest())
    executor = FakeExecutor()
    result = execute(manifest, ApprovedClient({"count": 4, "unapproved": 1}), executor, opal=AGGREGATE)
    assert result.status == "failure"
    assert result.error_class == "schema_drift"
    assert result.rows_landed == 0
    assert not any("batch_json" in params for _, params in executor.calls)


def aggregate_manifest():
    row = {"count": 4, "site_code": "MEHOSP1", "direction": "RX", "utc_hour": 1}
    return row, Manifest(version="v1", route_id="r", required_fields=list(row), approved_fields=tuple(row),
                         scope_kind="approved_reference_aggregate", approved_filter=AGGREGATE,
                         approved_opal_sha256=hashlib.sha256(AGGREGATE.encode()).hexdigest())



class RowsClient:
    def __init__(self, rows):
        self.rows = rows

    def query_dataset(self, dataset_id, window, opal="", *, manifest=None):
        yield 0, None, [json.dumps(row) for row in self.rows]


class LandingExecutor(FakeExecutor):
    def __init__(self, landed):
        super().__init__()
        self.landed = landed

    def execute(self, sql, params):
        affected = super().execute(sql, params)
        return self.landed if sql.upper().startswith("MERGE INTO TELEMETRY_STG.OBSERVE_RAW_LANDING") else affected


@pytest.mark.parametrize(("row_count", "landed"), [(0, 0), (1, 0), (2, 1)])
def test_reference_aggregate_without_a_complete_landing_fails(monkeypatch, row_count, landed):
    projections = []
    monkeypatch.setattr("observe_ingest.pipeline.build_projection_merge",
                        lambda **kwargs: projections.append(kwargs) or "SELECT 1")
    row, manifest = aggregate_manifest()
    rows = [{**row, "utc_hour": hour} for hour in range(row_count)]
    executor = LandingExecutor(landed)
    watermark = datetime(2026, 4, 30, tzinfo=timezone.utc)
    result = run(client=RowsClient(rows), sql_executor=executor, manifest=manifest,
                 window=Window(datetime(2026, 5, 1, tzinfo=timezone.utc), datetime(2026, 5, 2, tzinfo=timezone.utc)),
                 incident_id="INC", run_id="R", initial_watermark=watermark, dataset_id="41000001",
                 started_at=datetime(2026, 5, 2, tzinfo=timezone.utc), opal=AGGREGATE)
    assert result.status == "failure"
    assert result.error_class == "partial"
    assert (result.rows_landed, result.rows_skipped_duplicate) == (landed, row_count - landed)
    assert result.last_watermark_after == watermark
    assert projections == []
    final = [params for _sql, params in executor.calls if "status" in params][-1]
    assert final["status"] == "failure"
    assert final["last_watermark_after"] == watermark
