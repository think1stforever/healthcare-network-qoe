"""Decision 145: the vcePath*/vceLink* LostPktGauge metrics are cumulative counters.

Every loss-packet value is now the per-sample increase of its counter series (reset → 0); everything else in each
OPAL is unchanged from the version it replaces.
"""
import hashlib
import re
from pathlib import Path

import pytest

from observe_ingest.feature_manifest import BAU_FEATURE_MANIFEST_VERSION, load_feature_manifest

REPO = Path(__file__).parents[2]
OPAL_DIR = REPO / "observe_ingest" / "routes" / "opal"
ARRIVAL = "make_col sample_arrival_ns:int64(meta.ingestion_timestamp)\n"
INCREASE = (
    "make_col loss_increase:if(is_null(value) or is_null(previous_value),float64_null(),"
    "if(float64(value)>=float64(previous_value),float64(value)-float64(previous_value),0.0))\n"
    # as_known: an increase is known once both of its counter samples have arrived.
    "make_col loss_known_ts:if(is_null(loss_increase) or is_null(sample_arrival_ns) or is_null(previous_arrival_ns),"
    "timestamp_null(),from_nanoseconds(if(sample_arrival_ns>=previous_arrival_ns,sample_arrival_ns,previous_arrival_ns)))\n"
)


def _previous(group: str) -> str:
    return (
        f"make_col previous_value:window(lag(value,1),group_by({group}),order_by(source_event_time_utc)), "
        f"previous_arrival_ns:window(lag(sample_arrival_ns,1),group_by({group}),order_by(source_event_time_utc))\n"
    )


PATH_SERIES = (
    "make_col series_if_id:string(labels.vcePathIfIntId), series_ip:string(labels.vcePathIp), "
    "series_gw:string(labels.vcePathGwAddr)\n"
    + ARRIVAL + _previous("metric,logical_id,path_peer,series_if_id,series_ip,series_gw")
)
LINK_SERIES = ARRIVAL + _previous("metric,logical_id,link_name")
KNOWN_GUARD = "not is_null(loss_increase) and loss_known_ts <= bin_end_time()"
# (new OPAL, replaced OPAL, series lines, loss-metric predicate)
VERSIONS = (
    ("sdwan_path_5m_v3.opal", "sdwan_path_5m_v2.opal", PATH_SERIES, r'metric = "vcePath(?:Rx|Tx)LostPktGauge"'),
    ("sdwan_link_5m_v3.opal", "sdwan_link_5m_v2.opal", LINK_SERIES,
     r'\(metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge"\)'),
    ("sdwan_link_5m_bau_v3.opal", "sdwan_link_5m_bau_v2.opal", LINK_SERIES,
     r'\(metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge"\)'),
    ("sdwan_edge_quality_5m_v2.opal", "sdwan_edge_quality_5m_v1.opal", PATH_SERIES, r'metric_kind = "loss"'),
    ("sdwan_edge_quality_5m_bau_v2.opal", "sdwan_edge_quality_5m_bau_v1.opal", PATH_SERIES, r'metric_kind = "loss"'),
)
PINS = (
    (None, "sdwan_path_5m", "sdwan_path_5m_v3.opal"),
    (None, "sdwan_link_5m", "sdwan_link_5m_v3.opal"),
    (None, "sdwan_edge_quality_5m", "sdwan_edge_quality_5m_v2.opal"),
    (BAU_FEATURE_MANIFEST_VERSION, "sdwan_link_5m", "sdwan_link_5m_bau_v3.opal"),
    (BAU_FEATURE_MANIFEST_VERSION, "sdwan_edge_quality_5m", "sdwan_edge_quality_5m_bau_v2.opal"),
)


def _notebook():
    import importlib.util

    spec = importlib.util.spec_from_file_location("loss_increase_notebook", REPO / "notebooks" / "observe_ingest.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _loss_aggregates(opal: str, predicate: str) -> list[str]:
    return re.findall(
        r"if\(" + predicate + r"[^,]*?not is_null\(\w+\)(?: and loss_known_ts <= bin_end_time\(\))?,"
        r"(?:1,0\)|[\w()]+,)",
        opal,
    )


@pytest.mark.parametrize("profile,route_id,file_name", PINS)
def test_loss_increase_opals_are_pinned_in_the_manifests_and_the_loader(profile, route_id, file_name):
    manifest = load_feature_manifest(profile, bau_day=1) if profile else load_feature_manifest()
    route = manifest.route(route_id)
    pins = _notebook().BAU_FEATURE_OPAL_SHA256 if profile else _notebook().FEATURE_OPAL_SHA256
    assert route.opal_file == f"routes/opal/{file_name}"
    assert route.opal_sha256 == hashlib.sha256((OPAL_DIR / file_name).read_bytes()).hexdigest() == pins[route_id]


@pytest.mark.parametrize("new,old,series,predicate", VERSIONS)
def test_every_loss_aggregate_reads_the_per_sample_counter_increase(new, old, series, predicate):
    opal = (OPAL_DIR / new).read_text()
    assert opal.count(series + INCREASE) == 1
    aggregates = _loss_aggregates(opal, predicate)
    counts_and_values = [a for a in aggregates if a.endswith(",1,0)") or a.endswith("loss_increase,")]
    assert counts_and_values and all("not is_null(loss_increase)" in a for a in counts_and_values)
    # Only freshness timestamps (path *_loss_latest_ts) may still look at the raw counter sample.
    assert all(a.endswith("source_event_time_utc,") for a in aggregates if a not in counts_and_values)


@pytest.mark.parametrize("new,old,series,predicate", VERSIONS)
def test_the_increase_is_the_only_change_from_the_replaced_opal(new, old, series, predicate):
    restored = (OPAL_DIR / new).read_text().replace(series + INCREASE, "")
    restored = restored.replace(KNOWN_GUARD, "not is_null(loss_increase)")
    restored = restored.replace("not is_null(loss_increase),1,0)", "not is_null(value),1,0)")
    restored = restored.replace("not is_null(loss_increase),loss_increase,", "not is_null(value),float64(value),")
    restored = restored.replace(", loss_increase:float64_null(), loss_known_ts:timestamp_null()", "")
    assert restored == (OPAL_DIR / old).read_text()


@pytest.mark.parametrize("new,old,series,predicate", VERSIONS)
def test_as_known_increase_needs_both_counter_samples_to_have_arrived(new, old, series, predicate):
    """Out-of-order arrival: a predecessor that arrives after the tick must not complete an as_known increase."""
    as_of_event, as_known = (
        line for line in (OPAL_DIR / new).read_text().splitlines() if line.startswith("timechart ")
    )
    known = [a for a in _loss_aggregates(as_known, predicate) if "loss_increase" in a]
    assert known and all(KNOWN_GUARD in a and "arrival_ts <= bin_end_time()" in a for a in known)
    assert "loss_known_ts" not in as_of_event
