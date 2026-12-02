import re
from pathlib import Path

from observe_ingest.feature_manifest import load_feature_manifest

REPO = Path(__file__).parents[2]
OPAL_DIR = REPO / "observe_ingest" / "routes" / "opal"
BAU_PROFILE = "qoe-bau-7d-features-v1"
METRICS = (("latency", "_ms", "n_latency_samples"), ("jitter", "_ms", "n_jitter_samples"),
           ("loss_pkts", "", "n_loss_samples"))
LOSS_PCT = ("loss_p50_pct", "loss_p95_pct", "loss_max_pct")
LOSS_PKTS = ("loss_pkts_p50", "loss_pkts_p95", "loss_pkts_max")
V1_NULLS = (
    "make_col loss_p50_pct:float64_null(), loss_p95_pct:float64_null(), loss_max_pct:float64_null(), "
    "latency_p50_ms:float64_null(), latency_p95_ms:float64_null(), latency_max_ms:float64_null(), "
    "jitter_p50_ms:float64_null(), jitter_p95_ms:float64_null(), jitter_max_ms:float64_null()"
)


def _notebook():
    import importlib.util

    spec = importlib.util.spec_from_file_location("link_v2_notebook", REPO / "notebooks" / "observe_ingest.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _value_aggregates(timechart: str) -> list[str]:
    """Each value is computed over exactly the samples its N_*_SAMPLES column counts."""
    aggregates = []
    for metric, unit, count in METRICS:
        condition = re.search(rf"{count}:sum\(if\((.*?),1,0\)\)", timechart).group(1)
        value = f"if({condition},float64(value),float64_null())"
        aggregates += [
            f"{metric}_p50{unit}:percentile({value},0.5)",
            f"{metric}_p95{unit}:percentile({value},0.95)",
            f"{metric}_max{unit}:max({value})",
        ]
    return aggregates


def _timecharts(opal: str) -> list[str]:
    return [line for line in opal.splitlines() if line.startswith("timechart ")]


def test_link_v2_computes_values_from_the_counted_samples_in_each_replay_mode():
    for file_name in ("sdwan_link_5m_v2.opal", "sdwan_link_5m_bau_v2.opal"):
        opal = (OPAL_DIR / file_name).read_text()
        timecharts = _timecharts(opal)
        assert len(timecharts) == 2
        assert "arrival_ts <= bin_end_time()" in _value_aggregates(timecharts[1])[0]
        for timechart in timecharts:
            for aggregate in _value_aggregates(timechart):
                assert aggregate in timechart
        # Loss % has no source (decision 121): the only remaining NULL value columns (the as_known poll and
        # roster-seed rows carry a NULL raw `value` that no aggregate counts).
        nulls = re.findall(r"(\w+):float64_null\(\)(?:,|$)", opal, re.M)
        assert sorted(nulls) == sorted(LOSS_PCT * 2 + ("value",) * 2)


def test_link_v2_changes_only_the_value_columns_and_bau_only_the_registry_as_of():
    v1 = (OPAL_DIR / "sdwan_link_5m_v1.opal").read_text()
    v2 = (OPAL_DIR / "sdwan_link_5m_v2.opal").read_text()
    restored = v2
    for timechart in _timecharts(v2):
        restored = restored.replace(", " + ", ".join(_value_aggregates(timechart)), "", 1)
    restored = restored.replace(f"make_col {', '.join(f'{c}:float64_null()' for c in LOSS_PCT)}\n", V1_NULLS + "\n")
    assert restored == v1
    fixed = 'd7_asof_ns:int64(parse_isotime("2026-09-14T21:15:00Z"))'
    bau = (OPAL_DIR / "sdwan_link_5m_bau_v2.opal").read_text()
    assert bau == v2.replace(fixed, "d7_asof_ns:int64(query_end_time())-1")


def test_link_loss_packet_values_are_loaded_into_the_existing_feature_columns():
    nb = _notebook()
    for manifest in (load_feature_manifest(), load_feature_manifest(BAU_PROFILE, bau_day=1)):
        route = manifest.route("sdwan_link_5m")
        assert set(LOSS_PKTS) <= set(route.output_fields)
        assert set(LOSS_PKTS + LOSS_PCT) <= set(nb._feature_row_columns(route))
