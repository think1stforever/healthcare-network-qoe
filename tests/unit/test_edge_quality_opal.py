import hashlib
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from observe_ingest.feature_manifest import BAU_FEATURE_MANIFEST_VERSION, load_feature_manifest
from observe_ingest.feature_rows import sanitize_feature_row

REPO = Path(__file__).parents[2]
OPAL_DIR = REPO / "observe_ingest" / "routes" / "opal"
DDL = REPO / "db" / "migrations" / "V1.5.3__qoe_sdwan_edge_quality.sql"
FIXED_AS_OF = 'd7_asof_ns:int64(parse_isotime("2026-09-15T20:45:00Z"))'
KINDS = (("latency", "latency_sum_ms"), ("jitter", "jitter_sum_ms"), ("loss", "lost_pkts_total"))


def _notebook():
    import importlib.util

    spec = importlib.util.spec_from_file_location("edge_quality_notebook", REPO / "notebooks" / "observe_ingest.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _sources(route):
    return [
        (s.input_name, s.dataset_id, s.scope_kind, s.scope_version, s.scope_hash, s.scope_filter_opal)
        for s in route.source_inputs
    ]


def test_edge_quality_routes_are_pinned_in_both_profiles_and_the_loader():
    nb = _notebook()
    incident = load_feature_manifest().route("sdwan_edge_quality_5m")
    bau = load_feature_manifest(BAU_FEATURE_MANIFEST_VERSION, bau_day=1).route("sdwan_edge_quality_5m")
    for route, name, pins in (
        (incident, "sdwan_edge_quality_5m_v2.opal", nb.FEATURE_OPAL_SHA256),
        (bau, "sdwan_edge_quality_5m_bau_v2.opal", nb.BAU_FEATURE_OPAL_SHA256),
    ):
        assert route.opal_file == f"routes/opal/{name}"
        assert route.opal_sha256 == hashlib.sha256((OPAL_DIR / name).read_bytes()).hexdigest() == pins[route.route_id]
        assert route.target_table == "QOE_FEAT_SDWAN_EDGE_QUALITY_5M"
        assert route.grain_fields == ("edge_id", "direction")
    assert incident.replay_modes == ("as_known", "as_of_event")
    assert bau.replay_modes == ("as_of_event",)
    # Each BAU day requests a 15-minute lead-in so the day's first bucket has a previous loss-counter sample.
    assert bau.request_window.end == bau.feature_window.end
    assert bau.feature_window.start - bau.request_window.start == timedelta(minutes=15)


def test_edge_quality_uses_the_path_inputs_scope_and_windows():
    manifest = load_feature_manifest()
    route, path = manifest.route("sdwan_edge_quality_5m"), manifest.route("sdwan_path_5m")
    assert _sources(route) == _sources(path)
    assert route.site_reference == path.site_reference
    assert (route.request_window, route.feature_window) == (path.request_window, path.feature_window)
    bau = load_feature_manifest(BAU_FEATURE_MANIFEST_VERSION, bau_day=3)
    heartbeat = bau.route("sdwan_edge_heartbeat_5m")
    assert _sources(bau.route("sdwan_edge_quality_5m")) == _sources(heartbeat)
    assert bau.route("sdwan_edge_quality_5m").site_reference == heartbeat.site_reference


def test_edge_quality_opal_reads_the_path_samples_unchanged():
    path = (OPAL_DIR / "sdwan_path_5m_v3.opal").read_text()
    edge = (OPAL_DIR / "sdwan_edge_quality_5m_v2.opal").read_text()
    shared = path[:path.index("@as_of_event <- @raw_paths {")]
    assert edge.startswith(shared + "@samples <- @raw_paths {")
    assert edge.count(FIXED_AS_OF) == 2


def test_bau_edge_quality_opal_takes_the_registry_as_of_from_the_query_window():
    incident = (OPAL_DIR / "sdwan_edge_quality_5m_v2.opal").read_text()
    bau = (OPAL_DIR / "sdwan_edge_quality_5m_bau_v2.opal").read_text()
    assert bau == incident.replace(FIXED_AS_OF, "d7_asof_ns:int64(query_end_time())-1")


def test_edge_quality_aggregates_samples_per_edge_and_direction_in_each_mode():
    edge = (OPAL_DIR / "sdwan_edge_quality_5m_v2.opal").read_text()
    timecharts = [line for line in edge.splitlines() if line.startswith("timechart ")]
    assert len(timecharts) == 2
    for line, arrival_guard in zip(timecharts, (False, True), strict=True):
        guard = " and arrival_ts <= bin_end_time()" if arrival_guard else ""
        for kind, total in KINDS:
            # Loss packets: the per-sample increase of the cumulative counter (decision 145).
            value = "loss_increase" if kind == "loss" else "value"
            sample = (
                f'metric_kind = "{kind}" and source_event_time_utc < bin_end_time(){guard} and not is_null({value})'
            )
            if kind == "loss" and arrival_guard:
                sample += " and loss_known_ts <= bin_end_time()"
            assert f"n_{kind}_samples:sum(if({sample},1,0))" in line
            amount = "loss_increase" if kind == "loss" else "float64(value)"
            assert f"{total}:sum(if({sample},{amount},0.0))" in line
        assert line.endswith("group_by(edge_key_material,direction,site_code,edge_site_candidate1,edge_site_candidate2,"
                             "edge_scout_site_match,edge_scout_site_valid_from,edge_raw_site_code,edge_registry_name,"
                             "edge_valid_from,edge_valid_to)")
    # Sample-weighted averages over the edge's paths; a value only where its bucket has samples; no loss %.
    assert edge.count(
        "make_col avg_latency_ms:if(n_latency_samples > 0, latency_sum_ms/float64(n_latency_samples), float64_null()), "
        "avg_jitter_ms:if(n_jitter_samples > 0, jitter_sum_ms/float64(n_jitter_samples), float64_null()), "
        "lost_pkts_sum:if(n_loss_samples > 0, lost_pkts_total, float64_null())"
    ) == 2
    assert "_pct" not in edge


def test_edge_quality_output_and_keys_match_the_d18_table():
    route = load_feature_manifest().route("sdwan_edge_quality_5m")
    nb = _notebook()
    ddl = DDL.read_text().upper()
    columns = set(re.findall(r"^\s{4}([A-Z_0-9]+)\s", ddl, re.M)) - {"CONSTRAINT"}
    assert {column.upper() for column in nb._feature_row_columns(route)} == columns
    pk = re.search(r"PRIMARY KEY\s*\((.*?)\)", ddl, re.S).group(1)
    assert tuple(part.strip().lower() for part in pk.split(",")) == nb.FEATURE_KEYS["sdwan_edge_quality_5m"]


def test_edge_quality_rows_get_the_edge_identity_and_keep_the_direction():
    route = load_feature_manifest().route("sdwan_edge_quality_5m")
    row = sanitize_feature_row(
        route.feature_name,
        {
            "edge_key_material": "edge-logical-id", "edge_registry_name": "METEST-EDGE", "direction": "RX",
            "edge_site_candidate1": "METEST", "bucket_start_utc": "2026-09-15T21:15:00Z",
            "avg_latency_ms": 21.5, "n_latency_samples": 4, "lost_pkts_sum": None, "n_loss_samples": 0,
        },
        approved_fields=route.output_fields,
    )
    assert row["edge_id"] == "edge-logical-id"
    assert row["direction"] == "RX"
    assert set(row) <= set(route.output_fields)


def test_edge_quality_rows_resolve_the_d7_site_like_the_other_edge_routes():
    from observe_ingest.feature_site_resolution import build_site_reference_snapshot

    route = load_feature_manifest().route("sdwan_edge_quality_5m")
    snapshot = build_site_reference_snapshot(
        [{"site_code_norm": "MECLIN5", "valid_from": "2026-09-01T00:00:00Z", "valid_to": None}],
        reference_policy="as_of", incident_start_utc=route.request_window.start, query_window=route.request_window,
    )
    row = sanitize_feature_row(
        route.feature_name,
        {
            "edge_key_material": "edge-logical-id", "edge_registry_name": "MECLIN5-EDGE", "direction": "TX",
            "edge_site_candidate1": "MECLIN5", "site_code": None, "state_prefix": "UNK",
            "bucket_start_utc": "2026-09-15T21:15:00Z", "avg_jitter_ms": 1.5, "n_jitter_samples": 2,
        },
        approved_fields=route.output_fields,
        site_reference=snapshot,
        incident_start_utc=route.request_window.start,
    )
    assert (row["site_code"], row["state_prefix"], row["reference_policy"]) == ("MECLIN5", "ME", "as_of")
    assert row["reference_as_of_utc"].startswith("2026-09-01T00:00:00")


def test_edge_quality_materialization_stages_one_row_per_direction():
    from observe_ingest.feature_site_resolution import build_site_reference_snapshot
    from tests.unit.test_feature_loader import FakeClient, FakeSql

    nb = _notebook()
    manifest = load_feature_manifest()
    route = manifest.route("sdwan_edge_quality_5m")
    base = {field: None for field in route.output_fields}
    base.update({
        "edge_id": "edge-test", "state_prefix": "ME", "bucket_start_utc": "2026-09-15T21:15:00Z",
        "bucket_end_utc": "2026-09-15T21:20:00Z", "tick_end_utc": "2026-09-15T21:20:00Z", "replay_mode": "as_of_event",
        "n_latency_samples": 0, "n_jitter_samples": 0, "n_loss_samples": 0,
    })
    rx = {**base, "direction": "RX", "avg_latency_ms": 20.5, "n_latency_samples": 3}
    tx = {**base, "direction": "TX"}
    snapshot = build_site_reference_snapshot(
        [{"site_code_norm": "MECLIN8", "valid_from": "2026-09-01T00:00:00Z", "valid_to": None}],
        reference_policy="as_of", incident_start_utc=route.request_window.start, query_window=route.request_window,
    )
    client = FakeClient(route, rx, site_snapshot=snapshot)
    client.export_rows = [rx, tx, {**rx, "replay_mode": "as_known", "arrival_cutoff_utc": rx["bucket_end_utc"]}]
    sql = FakeSql([])
    result = nb.run_feature_materialization(
        client=client, sql_executor=sql, route_manifest=SimpleNamespace(version="qoe-v1-e2e-sample"),
        feature_manifest=manifest, route=route, replay_mode="as_of_event", run_id_factory=lambda: "e" * 32,
        now=lambda: datetime(2026, 10, 16, tzinfo=timezone.utc),
    )
    assert (result["status"], result["row_count"], result["other_mode_rows_trimmed"]) == ("COMPLETED", 2, 1)
    staged = [
        row for sql_text, params in sql.calls if "INSERT INTO STG_OBSERVE.QOE_FEATURE_STAGE_" in sql_text
        for row in json.loads(params["batch_json"])
    ]
    assert sorted((row["direction"], row["avg_latency_ms"], row["n_latency_samples"]) for row in staged) == [
        ("RX", 20.5, 3), ("TX", None, 0),
    ]
    assert {row["opal_sha256"] for row in staged} == {route.opal_sha256}
