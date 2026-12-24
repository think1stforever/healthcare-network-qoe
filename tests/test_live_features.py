import hashlib
import json
import re
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from observe_ingest.live_features import (
    build_current_feature_scope,
    build_native_input_query,
    load_live_feature_bundle,
    prepare_bucket,
    render_scoped_query,
)
from observe_ingest.live_runtime import BucketWork, ProgressIdentity
from observe_ingest.site_inventory import PhysicalSite, SourceIdentity, reconcile_sites
from observe_ingest.types import Window

START = datetime(2026, 11, 18, 12, 0, tzinfo=timezone.utc)
WINDOW = Window(START, START + timedelta(minutes=5))


def current_scope(*, reporting=True, wireless=True, inventory_changes=None, wireless_changes=None,
                  extra_sources=(), extra_sites=(), extra_wireless=(), reference_as_of=START):
    sites = [PhysicalSite("canonical-a", "TSTAA", "Standalone", "Active", "Operational", None)]
    sources = [SourceIdentity("sdwan", "edge-a", "TSTAA", True, reporting, logical_id="edge-a")]
    if wireless:
        sources.append(SourceIdentity("wireless", "uuid-a", "TSTAA", True, reporting, wireless_uuid="uuid-a"))
    inventory = {"logical_id": "edge-a", "edge_name": "TSTAA-edge", "site_code": "TSTAA",
                 "valid_from_utc": "2026-11-18T00:00:00Z", "valid_to_utc": None,
                 "is_non_production": "false", "is_business_partner": False, "edge_state": "OFFLINE"}
    inventory.update(inventory_changes or {})
    identity = {"site_id": "uuid-a", "source_site_code": "TSTAA", "source_hierarchy": "test/region/site",
                "source_site_type": "Standalone"}
    identity.update(wireless_changes or {})
    return build_current_feature_scope(
        site_scope=reconcile_sites([*sites, *extra_sites], [*sources, *extra_sources]), inventory_rows=[inventory],
        wireless_identity_rows=([identity] if wireless else []) + list(extra_wireless),
        window=WINDOW, reference_as_of=reference_as_of,
    )


def work_for(name, scope, bundle):
    route = bundle["routes"][name]
    return BucketWork(ProgressIdentity(name, scope.scope_hash, bundle["version"]), "cycle", "attempt", WINDOW,
                      Window(START - timedelta(seconds=route["lead_in_seconds"]), WINDOW.end), "forward")


def clock_row():
    return {"bucket_start_utc": START.isoformat(), "bucket_end_utc": WINDOW.end.isoformat(),
            "tick_end_utc": WINDOW.end.isoformat(), "replay_mode": "as_of_event", "arrival_cutoff_utc": None}


def audit_row(**changes):
    row = {"logical_id": "edge-a", "source_series_times": "3", "repeated_series_times": "0",
           "conflicting_series_times": "0", "mixed_null_nonnull_series_times": "0", "max_multiplicity": "1"}
    row.update(changes)
    return row


def counter_row():
    return dict.fromkeys(("counter_source_points", "accepted_counter_intervals", "rejected_nonpositive_intervals",
                          "rejected_long_intervals", "missing_previous_timestamp", "null_counter_pairs",
                          "observed_counter_resets", "accepted_counter_resets"), "0") | {
        "min_interval_s": None, "max_interval_s": None,
    }


class ExportClient:
    def __init__(self, feature_rows, *, pre=None, post=None, cursor=None):
        self.feature_rows = feature_rows
        self.pre = [audit_row()] if pre is None else pre
        self.post = [audit_row()] if post is None else post
        self.cursor = cursor
        self.calls = []

    def _query_input_datasets(self, bindings, window, opal):
        self.calls.append((bindings, window, opal))
        if "distinct_values:count_distinct_exact" in opal:
            rows = self.post if "exact_sample_event_time_utc" in opal else self.pre
        elif "counter_source_points:count()" in opal:
            rows = [counter_row()]
        else:
            rows = self.feature_rows
        yield 0, self.cursor, [json.dumps(row) for row in rows]


def test_bundle_pins_current_v4_math_without_real_scope_ids():
    bundle = load_live_feature_bundle()
    assert bundle["historical_rows_not_live_acceptance"] == 805284
    assert bundle["packet_counter_policy"]["maximum_interval_s"] == 900
    assert len(bundle["routes"]) == 5
    assert bundle["queries"]["sdwan_link_5m.opal"]["original_sha256"] == (
        "46a95540032b754014dae363a4a5c6139e9a20c75fc6aeaefacff3a182fa0d8c"
    )
    assert {route["lead_in_seconds"] for route in bundle["routes"].values()} == {0, 900, 86400}
    for query in bundle["queries"].values():
        assert hashlib.sha256(query["text"].encode()).hexdigest() == query["template_sha256"]
        assert not re.search(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", query["text"])


def test_bundle_rejects_tampering(tmp_path):
    bundle = load_live_feature_bundle()
    source = Path(bundle["bundle_root"])
    for file in source.iterdir():
        (tmp_path / file.name).write_bytes(file.read_bytes())
    target = tmp_path / "sdwan_link_5m.opal"
    target.write_text(target.read_text().replace("interval_s>900", "interval_s>901"))
    with pytest.raises(ValueError, match="query hash"):
        load_live_feature_bundle(tmp_path)


def test_scope_uses_catalog_and_current_validity_not_connected_or_reporting():
    scope = current_scope(reporting=False)
    assert set(scope.network) == {"edge-a"}
    assert scope.network["edge-a"]["canonical_site_id"] == "canonical-a"
    assert set(scope.wireless) == {"uuid-a"}
    excluded = current_scope(inventory_changes={"is_non_production": None})
    assert not excluded.network
    assert excluded.quarantined_network["edge-a"] == "FLAGS_UNKNOWN_TRUE_OR_STAGED"
    expired = current_scope(inventory_changes={"valid_to_utc": START.isoformat()})
    assert not expired.network


def test_scope_hash_is_order_independent_and_metadata_bound():
    scope = current_scope()
    assert scope.scope_hash == current_scope().scope_hash
    assert scope.scope_hash != current_scope(wireless_changes={"source_hierarchy": "other"}).scope_hash


def test_only_scope_predicate_changes_and_global_guard_cannot_be_scoped():
    bundle = load_live_feature_bundle()
    query = bundle["queries"]["sdwan_link_5m.opal"]
    rendered = render_scoped_query(query, ("edge-b", "edge-a"))
    assert rendered.replace('filter string(labels.logical_id) = "edge-a" or string(labels.logical_id) = "edge-b"',
                            "{{SCOPE_FILTER}}") == query["text"]
    guard = bundle["queries"]["qoe_collector_guard_5m.opal"]
    assert render_scoped_query(guard, ()) == guard["text"]
    with pytest.raises(ValueError, match="global"):
        render_scoped_query(guard, ("edge-a",))


def test_heartbeat_preserves_export_values_and_leadin_not_recomputed():
    bundle, scope = load_live_feature_bundle(), current_scope()
    row = clock_row() | {"edge_key_material": "edge-a", "state_prefix": "UNK",
                         "last_success_ts_utc": "2026-11-18T11:58:00Z", "age_s": "420",
                         "n_success_polls": "0", "n_null_placeholder_rows": "1",
                         "latest_poll_outcome": "FAILED_WITH_PLACEHOLDER"}
    client = ExportClient([row])
    prepared = prepare_bucket(client, work_for("sdwan_edge_heartbeat_5m", scope, bundle), scope, bundle=bundle)
    assert prepared.rows[0]["age_s"] == 420
    assert prepared.rows[0]["edge_id"] == "edge-a"
    assert "edge_key_material" not in prepared.rows[0]
    assert prepared.target_table == "NETOPS_DB.TELEMETRY_STG.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M"
    assert all(call[1].start == START - timedelta(days=1) for call in client.calls)
    assert prepared.proof["status"] == "PREPARED_NOT_MATERIALIZED"
    assert prepared.proof["source_kind"] == "DIRECT_DERIVED_OBSERVE_EXPORT_NOT_RAW_TELEMETRY_LANDING"


@pytest.mark.parametrize("name,values", [
    ("sdwan_link_5m", {"link_name_material": "uplink", "link_up": "false", "link_silent": "true",
                       "n_link_success_polls": "0", "loss_pkts_p95": "2.5", "latency_p95_ms": "17.25",
                       "n_loss_samples": "2", "n_latency_samples": "4", "n_jitter_samples": "0"}),
    ("sdwan_edge_quality_5m", {"direction": "RX", "state_prefix": "UNK", "avg_latency_ms": "11.5",
                               "lost_pkts_sum": "0", "n_loss_samples": "1", "n_latency_samples": "2",
                               "n_jitter_samples": "0"}),
])
def test_network_numeric_exports_are_typed_without_approximating(name, values):
    bundle, scope = load_live_feature_bundle(), current_scope()
    client = ExportClient([clock_row() | {"edge_key_material": "edge-a"} | values])
    result = prepare_bucket(client, work_for(name, scope, bundle), scope, bundle=bundle)
    assert result.rows[0]["n_loss_samples"] == int(values["n_loss_samples"])
    field = "loss_pkts_p95" if name == "sdwan_link_5m" else "avg_latency_ms"
    assert result.rows[0][field] == float(values[field])
    assert result.proof["counter_diagnostics"]["accepted_counter_intervals"] == 0
    assert len(client.calls) == 4


@pytest.mark.parametrize("kwargs", [
    {"pre": [audit_row(conflicting_series_times="1")]},
    {"post": [audit_row(repeated_series_times="1")]},
    {"cursor": "unexpected"},
])
def test_conflicts_post_reduction_duplicates_and_cursor_fail_closed(kwargs):
    bundle, scope = load_live_feature_bundle(), current_scope()
    with pytest.raises(ValueError):
        prepare_bucket(ExportClient([], **kwargs), work_for("sdwan_edge_heartbeat_5m", scope, bundle),
                       scope, bundle=bundle)


def wireless_poll(at, **values):
    return {"site_id": "uuid-a", "site_code": "TSTAA", "site_hierarchy": "test/region/site",
            "site_type": "Standalone", "source_event_time_utc": at, **values}


def test_wireless_latest_poll_uuid_identity_nulls_and_sample_count():
    bundle, scope = load_live_feature_bundle(), current_scope()
    client = ExportClient([wireless_poll("2026-11-18T12:01:00Z", client_count="8"),
                           wireless_poll("2026-11-18T12:04:00Z", client_count="9",
                                         client_good_health_count="7", client_health_pct=None)])
    result = prepare_bucket(client, work_for("wireless_site_5m", scope, bundle), scope, bundle=bundle)
    row = result.rows[0]
    assert (row["site_id"], row["model_series_id"]) == ("uuid-a", "wireless:41000003:uuid-a")
    assert (row["client_count"], row["client_health_good_count"], row["n_site_samples"]) == (9, 7, 2)
    assert row["client_health_pct"] is None


def test_missing_wireless_is_known_catalog_series_with_null_measures_not_failed_export():
    bundle, scope = load_live_feature_bundle(), current_scope(reporting=False)
    result = prepare_bucket(ExportClient([]), work_for("wireless_site_5m", scope, bundle), scope, bundle=bundle)
    assert result.rows[0]["n_site_samples"] == 0
    assert result.rows[0]["client_count"] is None
    assert result.proof["coverage"]["missing_series_count"] == 1
    assert result.proof["coverage"]["reason"] == "NO_POLL_IN_OUTPUT_BUCKET"
    assert result.proof["status"] == "PREPARED_NOT_MATERIALIZED"


@pytest.mark.parametrize("rows", [
    [wireless_poll("2026-11-18T12:01:00Z"), wireless_poll("2026-11-18T12:01:00Z")],
    [wireless_poll("2026-11-18T12:01:00Z", site_hierarchy="drift")],
    [wireless_poll("2026-11-18T12:05:00Z")],
])
def test_wireless_duplicate_identity_drift_and_exclusive_end_rejected(rows):
    bundle, scope = load_live_feature_bundle(), current_scope()
    with pytest.raises(ValueError):
        prepare_bucket(ExportClient(rows), work_for("wireless_site_5m", scope, bundle), scope, bundle=bundle)


def test_global_guard_queries_all_reporters_and_requires_both_families():
    bundle, scope = load_live_feature_bundle(), current_scope()
    rows = [clock_row() | {"source_family": family, "reporters_24h": "50", "stale_count": "2",
                           "stale_share": "0.04"} for family in ("SDWAN_EDGE", "WIRELESS_SITE")]
    client = ExportClient(rows)
    result = prepare_bucket(client, work_for("qoe_collector_guard_5m", scope, bundle), scope, bundle=bundle)
    assert len(result.rows) == 2
    assert len(client.calls) == 1
    assert client.calls[0][0] == (("raw", "41000001"), ("wireless", "41000003"))
    assert '"edge-a"' not in client.calls[0][2]
    with pytest.raises(ValueError, match="guard"):
        prepare_bucket(ExportClient(rows[:1]), work_for("qoe_collector_guard_5m", scope, bundle), scope, bundle=bundle)


def test_work_identity_and_window_must_match_scope_and_leadin():
    bundle, scope = load_live_feature_bundle(), current_scope()
    work = work_for("wireless_site_5m", scope, bundle)
    with pytest.raises(ValueError, match="identity"):
        prepare_bucket(ExportClient([]), replace(work, identity=replace(work.identity, scope_hash="a" * 64)),
                       scope, bundle=bundle)
    with pytest.raises(ValueError, match="source window"):
        prepare_bucket(ExportClient([]), replace(work, source_window=Window(START - timedelta(days=1), WINDOW.end)),
                       scope, bundle=bundle)


def test_native_input_query_uses_original_canonical_math_and_full_uuid_projection():
    bundle = load_live_feature_bundle()
    route = bundle["routes"]["wireless_site_5m"]
    sql = build_native_input_query(route, tuple(route["column_types"]))
    assert 'PARSE_JSON(%(payload)s)' in sql
    assert "'site_id', F.SITE_ID" in sql
    assert "::NUMBER(20,0)" in sql
    assert "QCALIB_V1" not in sql
    assert "INSERT" not in sql



def test_supplied_bundle_cannot_redirect_target_or_change_900s_policy():
    bundle, scope = load_live_feature_bundle(), current_scope()
    work = work_for("wireless_site_5m", scope, bundle)
    bundle["routes"]["wireless_site_5m"]["target_table"] = "QCALIB_V1_WIRELESS_SITE_5M"
    with pytest.raises(ValueError, match="manifest hash"):
        prepare_bucket(ExportClient([]), work, scope, bundle=bundle)


def test_missing_audit_cannot_attest_nonempty_feature_export():
    bundle, scope = load_live_feature_bundle(), current_scope()
    row = clock_row() | {"edge_key_material": "edge-a", "n_success_polls": "1",
                         "n_null_placeholder_rows": "0", "latest_poll_outcome": "SUCCESS"}
    with pytest.raises(ValueError, match="audit coverage"):
        prepare_bucket(ExportClient([row], pre=[], post=[]),
                       work_for("sdwan_edge_heartbeat_5m", scope, bundle), scope, bundle=bundle)


def test_source_failure_is_not_missing_wireless_coverage():
    class FailingExport:
        def _query_input_datasets(self, *args):
            raise RuntimeError("source unavailable")
    bundle, scope = load_live_feature_bundle(), current_scope()
    with pytest.raises(RuntimeError, match="source unavailable"):
        prepare_bucket(FailingExport(), work_for("wireless_site_5m", scope, bundle), scope, bundle=bundle)


def test_native_input_projection_requires_complete_columns_and_pinned_types():
    bundle = load_live_feature_bundle()
    route = bundle["routes"]["wireless_site_5m"]
    with pytest.raises(ValueError):
        build_native_input_query(route, ("site_id",))
    route["column_types"]["site_id"] = "VARCHAR); DROP TABLE X;--"
    with pytest.raises(ValueError):
        build_native_input_query(route, tuple(route["column_types"]))


def test_network_cohorts_bound_at_ten_without_time_splitting():
    bundle, scope = load_live_feature_bundle(), current_scope(wireless=False)
    network = {f"edge-{index:02}": next(iter(scope.network.values())) for index in range(23)}
    scope = replace(scope, network=network)
    client = ExportClient([], pre=[], post=[])
    result = prepare_bucket(client, work_for("sdwan_edge_heartbeat_5m", scope, bundle), scope, bundle=bundle)
    assert len(client.calls) == 9
    assert {call[1] for call in client.calls} == {Window(START - timedelta(days=1), WINDOW.end)}
    for _, _, text in client.calls:
        predicate = next(line for line in text.splitlines() if line.startswith("filter string(labels.logical_id)"))
        assert 1 <= predicate.count("string(labels.logical_id)") <= 10
    assert result.proof["coverage"]["missing_series_count"] == 23
    assert result.rows == ()


def test_duplicate_feature_grains_rejected():
    bundle, scope = load_live_feature_bundle(), current_scope()
    row = clock_row() | {"edge_key_material": "edge-a", "n_success_polls": "1",
                         "n_null_placeholder_rows": "0", "latest_poll_outcome": "SUCCESS"}
    with pytest.raises(ValueError, match="grain"):
        prepare_bucket(ExportClient([row, row]), work_for("sdwan_edge_heartbeat_5m", scope, bundle),
                       scope, bundle=bundle)


@pytest.mark.parametrize("value", ["NaN", "Infinity", True, "1.25"])
def test_nonfinite_boolean_and_fractional_count_features_rejected(value):
    bundle, scope = load_live_feature_bundle(), current_scope()
    rows = [wireless_poll("2026-11-18T12:01:00Z", client_count=value)]
    with pytest.raises(ValueError):
        prepare_bucket(ExportClient(rows), work_for("wireless_site_5m", scope, bundle), scope, bundle=bundle)



def test_unknown_wireless_remains_visible_without_becoming_eligible():
    bundle, base = load_live_feature_bundle(), current_scope()
    unknown = SourceIdentity("wireless", "uuid-unknown", "ZZZZZ", True, True, wireless_uuid="uuid-unknown")
    scope = current_scope(extra_sources=[unknown], extra_wireless=[{
        "site_id": "uuid-unknown", "source_site_code": "ZZZZZ", "source_hierarchy": "unknown/site",
        "source_site_type": "Standalone",
    }])
    before = prepare_bucket(ExportClient([]), work_for("wireless_site_5m", base, bundle), base, bundle=bundle)
    after = prepare_bucket(ExportClient([]), work_for("wireless_site_5m", scope, bundle), scope, bundle=bundle)
    assert scope.wireless == base.wireless
    assert scope.scope_hash != base.scope_hash
    assert after.context_hash != before.context_hash
    assert after.proof != before.proof
    coverage = after.proof["coverage"]
    assert coverage["native_series_count"] == 2
    assert coverage["eligible_series_count"] == 1
    assert coverage["excluded_series_count"] == 1
    assert len(after.rows) == 1
    reconciliation = after.proof["reconciliation"]
    assert reconciliation["domains"]["wireless"]["catalog_series_count"] == 2
    assert reconciliation["domains"]["wireless"]["reporting_series_count"] == 2
    omitted = next(row for row in reconciliation["source_outcomes"] if row["native_id"] == "uuid-unknown")
    assert not omitted["feature_eligible"]
    assert omitted["classification_reasons"] == ["unresolved_site_code"]


@pytest.mark.parametrize("site_type,reason", [("Business Partner", "excluded_site_type"),
                                             ("Unknown", "unknown_site_type")])
def test_excluded_network_sources_remain_in_native_denominator(site_type, reason):
    bundle, base = load_live_feature_bundle(), current_scope()
    site = PhysicalSite("canonical-excluded", "TSTBB", site_type, "Active", "Operational", None)
    source = SourceIdentity("sdwan", "edge-excluded", "TSTBB", True, True, logical_id="edge-excluded")
    scope = current_scope(extra_sources=[source], extra_sites=[site])
    before = prepare_bucket(ExportClient([], pre=[], post=[]),
                            work_for("sdwan_edge_heartbeat_5m", base, bundle), base, bundle=bundle)
    after = prepare_bucket(ExportClient([], pre=[], post=[]),
                           work_for("sdwan_edge_heartbeat_5m", scope, bundle), scope, bundle=bundle)
    assert scope.network == base.network
    assert after.context_hash != before.context_hash
    assert after.proof["coverage"]["native_series_count"] == 2
    assert after.proof["coverage"]["eligible_series_count"] == 1
    assert after.proof["reconciliation"]["domains"]["sdwan"]["exclusion_reason_counts"] == {reason: 1}
    assert after.rows == ()


def test_unknown_network_source_changes_classification_not_eligible_features():
    bundle, base = load_live_feature_bundle(), current_scope()
    unknown = SourceIdentity("sdwan", "edge-unknown", "ZZZZZ", True, True, logical_id="edge-unknown")
    scope = current_scope(extra_sources=[unknown])
    assert scope.network == base.network
    assert scope.scope_hash != base.scope_hash
    after = prepare_bucket(ExportClient([], pre=[], post=[]),
                           work_for("sdwan_edge_heartbeat_5m", scope, bundle), scope, bundle=bundle)
    assert after.proof["coverage"]["native_series_count"] == 2
    assert after.proof["coverage"]["eligible_series_count"] == 1
    assert after.proof["reconciliation"]["domains"]["sdwan"]["exclusion_reason_counts"] == {
        "unresolved_site_code": 1,
    }


@pytest.mark.parametrize("reporting,reference_as_of", [(True, START), (False, START + timedelta(minutes=5))])
def test_reporting_presence_and_reference_time_change_context_not_frontier_scope(reporting, reference_as_of):
    bundle, base = load_live_feature_bundle(), current_scope(reporting=False)
    scope = current_scope(reporting=reporting, reference_as_of=reference_as_of)
    before = prepare_bucket(ExportClient([]), work_for("wireless_site_5m", base, bundle), base, bundle=bundle)
    after = prepare_bucket(ExportClient([]), work_for("wireless_site_5m", scope, bundle), scope, bundle=bundle)
    assert scope.scope_hash == base.scope_hash
    assert after.context_hash != before.context_hash
    assert before.proof["reconciliation"]["domains"]["wireless"]["reporting_series_count"] == 0
    assert after.proof["reconciliation"]["domains"]["wireless"]["reporting_series_count"] == int(reporting)


def test_catalog_absent_reporting_change_keeps_stable_classification_and_retains_issues():
    absent = SourceIdentity("wireless", "uuid-absent", "TSTAA", False, False, wireless_uuid="uuid-absent")
    base = current_scope(extra_sources=[absent])
    scope = current_scope(extra_sources=[replace(absent, reporting_present=True)])
    assert scope.scope_hash == base.scope_hash
    assert scope.reconciliation["hash"] != base.reconciliation["hash"]
    row = next(row for row in scope.reconciliation["source_outcomes"] if row["native_id"] == "uuid-absent")
    assert row["classification_reasons"] == ["catalog_absent"]
    assert row["issues"] == ["reporting_without_catalog"]
    assert not row["feature_eligible"]


def test_alias_ambiguity_retained_and_resolution_order_does_not_change_hashes():
    alias = PhysicalSite("canonical-alias", "TSTCC", "Standalone", "Active", "Operational", None,
                         previous_site_codes=("TSTAA",))
    first = SourceIdentity("wireless", "unknown-1", "UNK1", True, False, wireless_uuid="unknown-1")
    second = SourceIdentity("wireless", "unknown-2", "UNK2", True, True, wireless_uuid="unknown-2")
    base = current_scope(extra_sources=[first, second], extra_sites=[alias])
    reordered = current_scope(extra_sources=[second, first], extra_sites=[alias])
    assert base.scope_hash == reordered.scope_hash
    assert base.reconciliation["hash"] == reordered.reconciliation["hash"]
    assert base.reconciliation["alias_ambiguities"] == [
        {"site_code": "TSTAA", "canonical_site_ids": ["canonical-a", "canonical-alias"]},
    ]
    assert base.reconciliation["domains"]["wireless"]["native_series_count"] == 3
    assert not base.wireless



def test_inventory_quarantine_keeps_native_denominator_and_reason():
    bundle = load_live_feature_bundle()
    scope = current_scope(inventory_changes={"is_non_production": None})
    result = prepare_bucket(ExportClient([], pre=[], post=[]),
                            work_for("sdwan_edge_heartbeat_5m", scope, bundle), scope, bundle=bundle)
    coverage = result.proof["coverage"]
    assert coverage["native_series_count"] == 1
    assert coverage["eligible_series_count"] == 0
    assert coverage["excluded_series_count"] == 1
    assert coverage["exclusion_reason_counts"] == {"FLAGS_UNKNOWN_TRUE_OR_STAGED": 1}
    assert result.rows == ()


def observed_evidence(site=None, **changes):
    from observe_ingest.live_features import ObservedSourceEvidence, site_reference_hash
    site = site or PhysicalSite("canonical-a", "TSTAA", "Standalone", "Active", "Operational", None)
    values = {"source_dataset_id": "41000003", "native_id": "uuid-observed", "source_site_code": "TSTAA",
              "accepted_ingest_run_id": "accepted-run", "source_context_hash": "a" * 64,
              "accepted_row_set_hash": "b" * 64, "canonical_site_id": site.canonical_id,
              "site_reference_hash": site_reference_hash(site)}
    return ObservedSourceEvidence(**(values | changes))


def observed_scope(*, policy="catalog_or_accepted_observed_wireless_v1", evidence=None, code="TSTAA",
                   site_type="Standalone", reporting=True):
    site = PhysicalSite("canonical-a", "TSTAA", site_type, "Active", "Operational", None,
                        previous_site_codes=("OLD",))
    source = SourceIdentity("wireless", "uuid-observed", code, False, reporting, wireless_uuid="uuid-observed")
    evidence = observed_evidence(site, source_site_code=code) if evidence is None else evidence
    raw = reconcile_sites((site,), (source,))
    result = build_current_feature_scope(
        site_scope=raw, inventory_rows=[], wireless_identity_rows=[{
            "site_id": "uuid-observed", "source_site_code": code, "source_hierarchy": "test/observed/site",
            "source_site_type": "building"}], window=WINDOW, reference_as_of=START,
        presence_policy=policy, observed_source_evidence=(evidence,))
    return raw, result


def test_explicit_observed_wireless_policy_preserves_catalog_truth_and_default_scope():
    raw, scope = observed_scope()
    assert not raw.resolutions[0].eligible
    assert not raw.resolutions[0].source.catalog_present
    assert set(scope.wireless) == {"uuid-observed"}
    outcome = scope.reconciliation["source_outcomes"][0]
    assert outcome["feature_eligible"] and not outcome["site_scope_eligible"]
    assert not outcome["catalog_present"] and outcome["reporting_present"]
    assert outcome["issues"] == ["reporting_without_catalog"]
    domain = scope.reconciliation["domains"]["wireless"]
    assert domain["native_series_count"] == domain["eligible_series_count"] == domain["reporting_series_count"] == 1
    assert domain["catalog_series_count"] == domain["excluded_series_count"] == domain["unresolved_series_count"] == 0
    assert domain["catalog_status"] == "INCOMPLETE_INDEPENDENT_CATALOG"
    assert observed_scope(code="OLD")[1].wireless
    with pytest.raises(ValueError):
        observed_scope(policy="catalog_only")


@pytest.mark.parametrize("changes", [
    {"source_dataset_id": "41000001"}, {"native_id": "other"}, {"source_site_code": "WRONG"},
    {"accepted_ingest_run_id": ""}, {"source_context_hash": "bad"},
    {"accepted_row_set_hash": "bad"}, {"canonical_site_id": "wrong"}, {"site_reference_hash": "c" * 64},
])
def test_observed_wireless_evidence_rejects_mismatched_or_unproved_identity(changes):
    with pytest.raises(ValueError):
        observed_scope(evidence=observed_evidence(**changes))


def test_observed_policy_cannot_promote_unknown_partner_or_boolean_only_sources():
    for options in ({"code": "UNKNOWN"}, {"site_type": "Business Partner"}, {"reporting": False}, {"evidence": True}):
        with pytest.raises(ValueError):
            observed_scope(**options)
    raw, scope = observed_scope()
    without = build_current_feature_scope(site_scope=raw, inventory_rows=[], wireless_identity_rows=[],
                                         window=WINDOW, reference_as_of=START)
    assert not without.wireless
    assert scope.scope_hash != without.scope_hash
    _, changed = observed_scope(evidence=replace(observed_evidence(
        PhysicalSite("canonical-a", "TSTAA", "Standalone", "Active", "Operational", None,
                     previous_site_codes=("OLD",))), source_context_hash="d" * 64))
    assert changed.scope_hash != scope.scope_hash


def test_observed_policy_keeps_unknown_native_denominator_and_does_not_make_empty_healthy():
    from observe_ingest.live_features import PRESENCE_OBSERVED_WIRELESS
    raw, eligible = observed_scope()
    unknown = SourceIdentity("wireless", "uuid-unknown", "UNKNOWN", False, True, wireless_uuid="uuid-unknown")
    source_scope = reconcile_sites(raw.sites, (raw.resolutions[0].source, unknown))
    identities = [{"site_id": "uuid-observed", "source_site_code": "TSTAA", "source_hierarchy": "test/observed/site",
                   "source_site_type": "building"},
                  {"site_id": "uuid-unknown", "source_site_code": "UNKNOWN", "source_hierarchy": "test/unknown/site",
                   "source_site_type": "building"}]
    scope = build_current_feature_scope(site_scope=source_scope, inventory_rows=[], wireless_identity_rows=identities,
                                        window=WINDOW, reference_as_of=START,
                                        presence_policy=PRESENCE_OBSERVED_WIRELESS,
                                        observed_source_evidence=(observed_evidence(raw.sites[0]),))
    domain = scope.reconciliation["domains"]["wireless"]
    assert (domain["native_series_count"], domain["eligible_series_count"], domain["excluded_series_count"],
            domain["unresolved_series_count"], domain["reporting_series_count"]) == (2, 1, 1, 1, 2)
    assert scope.scope_hash != eligible.scope_hash
    bundle = load_live_feature_bundle()
    batch = prepare_bucket(ExportClient([]), work_for("wireless_site_5m", scope, bundle), scope, bundle=bundle)
    assert batch.rows[0]["n_site_samples"] == 0 and batch.rows[0]["client_count"] is None
    assert batch.proof["coverage"]["missing_series_count"] == 1
    class Unavailable:
        def _query_input_datasets(self, *args):
            raise RuntimeError("source unavailable")
    with pytest.raises(RuntimeError, match="unavailable"):
        prepare_bucket(Unavailable(), work_for("wireless_site_5m", scope, bundle), scope, bundle=bundle)
