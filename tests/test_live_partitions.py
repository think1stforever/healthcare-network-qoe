import json
from datetime import datetime, timedelta, timezone

import pytest

from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.live_partitions import (
    FixedCohortClient,
    cohort_key,
    initial_cohorts,
    partition_cover,
    threshold_catalog,
)
from observe_ingest.live_routes import build_live_manifest, get_live_route
from observe_ingest.types import Window

START = datetime(2026, 11, 18, 21, tzinfo=timezone.utc)
WINDOW = Window(START, START + timedelta(minutes=5))


def test_exact_sorted_disjoint_cover_and_recursive_bisection():
    ids = tuple(f"id-{i:03}" for i in range(71))
    groups = initial_cohorts(ids)
    assert tuple(map(len, groups)) == (32, 32, 7)
    assert partition_cover(ids, groups) is None
    assert cohort_key(ids) == cohort_key(tuple(reversed(ids)))
    for wrong in (groups[:-1], (*groups, groups[0]), (("outside",), *groups)):
        with pytest.raises(ValueError):
            partition_cover(ids, wrong)
    with pytest.raises(ValueError):
        initial_cohorts(("same", "same"))


class Export:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def query_live_cohort(self, dataset_id, window, manifest):
        self.calls.append((dataset_id, window, manifest.approved_filter))
        if len(self.rows) >= 3:
            raise IngestError(ErrorClass.pagination, "cap")
        yield 0, None, self.rows


def test_cohort_preserves_bucket_and_restricts_exact_ids_without_aggregation():
    route = get_live_route("41000009")
    native = Export(["{}"])
    cohort_manifest = build_live_manifest(route, ("a", "c"))
    client = FixedCohortClient(native, cohort_manifest)
    assert list(client.query_dataset(route.dataset_id, WINDOW, client.manifest.approved_filter)) == [(0, None, ["{}"])]
    assert native.calls == [(route.dataset_id, WINDOW, 'filter labels.logical_id = "a" or labels.logical_id = "c"')]
    with pytest.raises(ValueError):
        list(client.query_dataset(route.dataset_id, WINDOW, 'filter true'))
    with pytest.raises(IngestError):
        list(FixedCohortClient(Export(["{}"] * 3), cohort_manifest).query_dataset(
            route.dataset_id, WINDOW, cohort_manifest.approved_filter))


class CatalogClient:
    def __init__(self, rows, total):
        self.rows, self.total = rows, total

    def query_live_threshold_catalog(self, window):
        assert window == WINDOW
        return self.rows, self.total


def test_complete_threshold_catalog_preserves_static_and_all_metric_names():
    rows = [{"path_id": "Static", "source_count": "6"}, {"path_id": "p1", "source_count": "12"}]
    assert threshold_catalog(CatalogClient(rows, 18), WINDOW) == ((("Static", 6), ("p1", 12)), 18)
    for invalid in (rows + rows[:1], rows[:1], [{"path_id": None, "source_count": "18"}]):
        with pytest.raises(ValueError):
            threshold_catalog(CatalogClient(invalid, 18), WINDOW)
    assert threshold_catalog(CatalogClient([], 0), WINDOW) == ((), 0)


def test_threshold_cohort_filter_does_not_add_static_to_every_partition():
    route = get_live_route("41000013")
    native = Export([])
    client = FixedCohortClient(native, build_live_manifest(route, ("p1",)))
    assert list(client.query_dataset(route.dataset_id, WINDOW, client.manifest.approved_filter)) == [(0, None, [])]
    assert native.calls[0][2] == 'filter path_id = "p1"'


def test_native_client_refuses_same_instant_cap_without_time_splitting(monkeypatch):
    from observe_ingest.client import ObserveClient

    client = ObserveClient(object(), lambda _: None, "https://test.observeinc.com", "1", "unused", row_count=3)
    calls = []
    monkeypatch.setattr(client, "_export_lines", lambda *args: calls.append(args) or ["{}"] * 3)
    manifest = build_live_manifest(get_live_route("41000009"), ("one",))
    with pytest.raises(IngestError) as error:
        list(client.query_live_cohort("41000009", WINDOW, manifest))
    assert error.value.error_class is ErrorClass.pagination
    assert len(calls) == 1 and calls[0][1] == WINDOW


def test_native_threshold_catalog_count_and_cap(monkeypatch):
    from observe_ingest.client import ObserveClient

    client = ObserveClient(object(), lambda _: None, "https://test.observeinc.com", "1", "unused")
    calls = []
    def export(*args, **kwargs):
        calls.append(args)
        return (['{"path_id":"Static","source_count":"6"}'] if "group_by(path_id)" in args[2]
                else ['{"source_count":"6"}'])
    monkeypatch.setattr(client, "_export_lines", export)
    assert threshold_catalog(client, WINDOW) == ((("Static", 6),), 6)
    assert len(calls) == 2
    monkeypatch.setattr(client, "_export_lines", lambda *args, **kwargs: ["{}"] * 100000)
    with pytest.raises(IngestError):
        threshold_catalog(client, WINDOW)


def test_cohort_cap_bisection_and_reuse_never_requeries_successful_leaf():
    from observe_ingest.live_partitions import complete_cohorts
    from observe_ingest.live_runtime import MaterializationReceipt

    ids = ("a", "b", "c", "d")
    saved = {}
    calls = []
    fail = [True]
    def run(group):
        calls.append(group)
        if len(group) > 2:
            return MaterializationReceipt("cap")
        if group == ("c", "d") and fail[0]:
            return MaterializationReceipt("failed")
        receipt = MaterializationReceipt("complete", "run-" + "".join(group), 2, "a" * 64)
        saved[group] = receipt
        return receipt
    with pytest.raises(IngestError):
        complete_cohorts(ids, saved.get, run)
    fail[0] = False
    children = complete_cohorts(ids, saved.get, run)
    assert tuple(group for group, receipt in children) == (("a", "b"), ("c", "d"))
    assert calls.count(("a", "b")) == 1
    assert calls.count(("c", "d")) == 2
    assert partition_cover(ids, tuple(group for group, receipt in children)) is None


def test_empty_partition_and_singleton_cap_fail_closed():
    from observe_ingest.live_partitions import complete_cohorts
    from observe_ingest.live_runtime import MaterializationReceipt

    assert complete_cohorts((), lambda _: None, lambda _: pytest.fail("empty source query")) == ()
    with pytest.raises(IngestError) as error:
        complete_cohorts(("one",), lambda _: None, lambda _: MaterializationReceipt("cap"))
    assert error.value.error_class is ErrorClass.pagination


def test_parent_metadata_requires_exact_child_cover_and_receipt_counts():
    from observe_ingest.live_partitions import validate_partition_plan
    plan = {"partition_kind": "partitioned_raw_export_v1",
            "partition_hash_algorithm": "ordered_child_receipts_sha256_v1",
            "partition_catalog_hash": cohort_key(("a", "b")),
            "partition_ids": ["a", "b"], "partition_source_count": None,
            "partition_children": [
                {"native_ids": ["a"], "scope_hash": "a" * 64, "status": "complete",
                 "ingest_run_id": "one", "row_count": 1,
                 "row_set_hash": "a" * 64},
                {"native_ids": ["b"], "scope_hash": "b" * 64, "status": "empty_complete",
                 "ingest_run_id": "two", "row_count": 0,
                 "row_set_hash": "b" * 64}]}
    assert validate_partition_plan(plan, ("a", "b")) == 1
    bad = json.loads(json.dumps(plan))
    bad["partition_children"][1]["native_ids"] = ["a"]
    with pytest.raises(ValueError):
        validate_partition_plan(bad, ("a", "b"))
    for key, value in (("status", "failed"), ("row_count", -1), ("ingest_run_id", "one")):
        bad = json.loads(json.dumps(plan))
        bad["partition_children"][1][key] = value
        with pytest.raises(ValueError):
            validate_partition_plan(bad, ("a", "b"))
    with pytest.raises(ValueError):
        validate_partition_plan(plan, ("a", "b", "c"))


def test_threshold_planning_packs_exact_counted_ids():
    from observe_ingest.live_partitions import threshold_cohorts
    counts = (("Static", 6), ("a", 10000), ("b", 10000), ("c", 25000))
    groups = threshold_cohorts(counts)
    assert groups == (("Static", "a"), ("b",), ("c",))
    partition_cover(tuple(key for key, count in counts), groups)
    with pytest.raises(ValueError):
        initial_cohorts(("a",), 0)


def test_threshold_payload_must_belong_to_exact_cohort():
    from observe_ingest.live_routes import validate_route_payload
    route = get_live_route("41000013")
    payload = dict.fromkeys(route.fields)
    payload.update(_c_valid_from=START.isoformat(), _c_valid_to=WINDOW.end.isoformat(),
                   MetricName="Voice", path_id="Static", Metric="latency", Direction="Rx")
    validate_route_payload(route, payload, WINDOW, ("Static",))
    with pytest.raises(ValueError):
        validate_route_payload(route, payload, WINDOW, ("different",))


def test_threshold_parent_cannot_omit_independent_count_even_with_recomputed_hash():
    from observe_ingest.live_partitions import partition_receipt_hash, verify_partition_parent
    from observe_ingest.live_runtime import BucketWork, MaterializationReceipt, ProgressIdentity

    route = get_live_route("41000013")
    manifest = build_live_manifest(route, (), all_reference=True)
    metadata = {"native_ids": [], "partition_kind": "partitioned_raw_export_v1",
                "partition_hash_algorithm": "ordered_child_receipts_sha256_v1",
                "partition_ids": ["Static"], "partition_catalog_hash": cohort_key(("Static",)),
                "partition_source_count": None, "partition_catalog_counts": [],
                "partition_children": [{"native_ids": ["Static"], "status": "complete", "ingest_run_id": "child",
                                         "scope_hash": "a" * 64, "row_count": 1, "row_set_hash": "b" * 64}]}
    work = BucketWork(ProgressIdentity(route.dataset_id, manifest.scope_hash, manifest.version),
                      "cycle", "parent", WINDOW, WINDOW, "forward")
    receipt = MaterializationReceipt("complete", "parent", 1, partition_receipt_hash(metadata))
    with pytest.raises(ValueError, match="independent exact source count"):
        verify_partition_parent(None, work, {"raw_manifest": {"run_metadata": metadata}}, receipt)


def test_threshold_planning_bounds_large_low_row_catalog_without_dropping_ids():
    from observe_ingest.live_partitions import threshold_cohorts

    counts = tuple((f"path-{index:05}", 2) for index in range(10027))
    groups = threshold_cohorts(counts)
    assert tuple(map(len, groups)) == (1024,) * 9 + (811,)
    partition_cover(tuple(key for key, count in counts), groups)
    assert groups == threshold_cohorts(tuple(reversed(counts)))


def test_threshold_planning_applies_row_and_identity_bounds_together():
    from observe_ingest.live_partitions import threshold_cohorts

    counts = (("Static", 6),) + tuple((f"path-{index:05}", 30) for index in range(2100))
    groups = threshold_cohorts(counts)
    by_id = dict(counts)
    assert tuple(map(len, groups)) == (667, 666, 666, 102)
    assert all(sum(by_id[key] for key in group) <= 20000 for group in groups)
    assert sum(key == "Static" for group in groups for key in group) == 1
    partition_cover(tuple(by_id), groups)


def test_threshold_planning_empty_catalog_and_exact_identity_boundary():
    from observe_ingest.live_partitions import threshold_cohorts

    assert threshold_cohorts(()) == ()
    counts = tuple((f"path-{index:05}", 1) for index in range(1025))
    groups = threshold_cohorts(counts)
    assert tuple(map(len, groups)) == (1024, 1)
    assert threshold_cohorts(counts[:1024]) == (tuple(key for key, count in counts[:1024]),)
    assert all(group for group in groups)
