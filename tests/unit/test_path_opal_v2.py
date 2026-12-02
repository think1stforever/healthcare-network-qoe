import re
from pathlib import Path

from observe_ingest.feature_manifest import load_feature_manifest

REPO = Path(__file__).parents[2]
OPAL_DIR = REPO / "observe_ingest" / "routes" / "opal"
METRICS = {
    ("rx", "latency", "_ms"): "vcePathRxAveLatency",
    ("tx", "latency", "_ms"): "vcePathTxAveLatency",
    ("rx", "loss_pkts", ""): "vcePathRxLostPktGauge",
    ("tx", "loss_pkts", ""): "vcePathTxLostPktGauge",
    ("rx", "jitter", "_ms"): "vcePathRxJitterGauge",
    ("tx", "jitter", "_ms"): "vcePathTxJitterGauge",
}
LOSS_PCT = tuple(f"{d}_loss_{p}_pct" for d in ("rx", "tx") for p in ("p50", "p95", "max"))
LOSS_PKTS = tuple(f"{d}_loss_pkts_{p}" for d in ("rx", "tx") for p in ("p50", "p95", "max"))


def _notebook():
    import importlib.util

    spec = importlib.util.spec_from_file_location("path_v2_notebook", REPO / "notebooks" / "observe_ingest.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _value_aggregates(arrival_guard: bool) -> list[str]:
    guard = " and arrival_ts <= bin_end_time()" if arrival_guard else ""
    aggregates = []
    for (direction, metric, unit), source_metric in METRICS.items():
        value = (
            f'if(metric = "{source_metric}" and source_event_time_utc < bin_end_time(){guard} '
            "and not is_null(value),float64(value),float64_null())"
        )
        name = f"{direction}_{metric}"
        aggregates += [
            f"{name}_p50{unit}:percentile({value},0.5)",
            f"{name}_p95{unit}:percentile({value},0.95)",
            f"{name}_max{unit}:max({value})",
        ]
    return aggregates


def test_path_v2_computes_per_bin_values_from_the_samples_in_each_replay_mode():
    v2 = (OPAL_DIR / "sdwan_path_5m_v2.opal").read_text()
    timecharts = [line for line in v2.splitlines() if line.startswith("timechart ")]
    assert len(timecharts) == 2
    for line, arrival_guard in zip(timecharts, (False, True), strict=True):
        assert ("arrival_ts <= bin_end_time()" in line) == arrival_guard
        for aggregate in _value_aggregates(arrival_guard):
            assert aggregate in line
    # Loss % has no source (decision 121): the only remaining NULL value columns.
    nulls = re.findall(r"(\w+):float64_null\(\)(?:,|$)", v2, re.M)
    assert sorted(nulls) == sorted(LOSS_PCT * 2)


def test_path_v2_changes_only_the_value_columns_of_v1():
    v1 = (OPAL_DIR / "sdwan_path_5m_v1.opal").read_text()
    v2 = (OPAL_DIR / "sdwan_path_5m_v2.opal").read_text()
    restored = v2
    for arrival_guard in (False, True):
        restored = restored.replace(", " + ", ".join(_value_aggregates(arrival_guard)), "", 1)
    all_nulls = ", ".join(
        f"{d}_{m}_{p}_{u}:float64_null()"
        for d, m, u in (
            ("rx", "latency", "ms"), ("tx", "latency", "ms"), ("rx", "loss", "pct"), ("tx", "loss", "pct"),
            ("rx", "jitter", "ms"), ("tx", "jitter", "ms"),
        )
        for p in ("p50", "p95", "max")
    )
    loss_pct_nulls = ", ".join(f"{column}:float64_null()" for column in LOSS_PCT)
    restored = restored.replace(f"make_col {loss_pct_nulls}\n", f"make_col {all_nulls}\n")
    assert restored == v1


def test_path_loss_packet_values_are_loaded_into_the_existing_feature_columns():
    route = load_feature_manifest().route("sdwan_path_5m")
    columns = _notebook()._feature_row_columns(route)
    assert set(LOSS_PKTS) <= set(route.output_fields)
    assert set(LOSS_PKTS + LOSS_PCT) <= set(columns)
