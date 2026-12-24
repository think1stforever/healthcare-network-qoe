import json
import re
from pathlib import Path

from observe_ingest.route_manifest import CORE_V1_DATASET_IDS, E2E_DATASET_IDS

ROOT = Path(__file__).resolve().parents[1]
ROUTES = ROOT / "observe_ingest" / "routes"
ROUTE_MANIFESTS = tuple(sorted(ROUTES.glob("*.json")))
LIVE_MANIFEST = ROUTES / "live_features" / "manifest.json"
PUBLISHER_STREAMS = {"Snowflake_QoE_Publish", "Snowflake_QoE_Publish_Prod"}
PUBLISHER_DATASET = re.compile(r"SDWAN/QoE/V2_[^/\s]+_Score/[^\s]+")
INBOUND_DATASET_IDS = frozenset(
    (*CORE_V1_DATASET_IDS, *E2E_DATASET_IDS, "41000017", "41000018", "41000019", "41000020", "41000021")
)
DATASET_ID_FIELDS = {"dataset_id", "source_dataset_id", "filter_source_dataset_id"}
DATASET_ID_LIST_FIELDS = {"dataset_ids", "source_dataset_ids", "v1_dataset_ids", "e2e_dataset_ids"}
CONFIG_NAME_FIELDS = {"canonical_name", "dataset_name", "datastream_name", "stream_name", "target_table"}
OPAL_FIELDS = {"opal_file", "site_opal_file", "history_opal_file"}


def _field_values(value, fields):
    if isinstance(value, dict):
        for key, child in value.items():
            if key == "column_types":
                continue
            if key in fields:
                yield from child if isinstance(child, list) else (child,)
            yield from _field_values(child, fields)
    elif isinstance(value, list):
        for child in value:
            yield from _field_values(child, fields)


def _assert_inbound_config(value):
    source_ids = tuple(_field_values(value, DATASET_ID_FIELDS | DATASET_ID_LIST_FIELDS))
    assert all(isinstance(value, str) and value.isdigit() for value in source_ids)
    assert set(source_ids) <= INBOUND_DATASET_IDS
    names = _field_values(value, CONFIG_NAME_FIELDS)
    assert all(name not in PUBLISHER_STREAMS and not PUBLISHER_DATASET.fullmatch(name) for name in names)


def test_inbound_route_manifests_use_only_existing_source_dataset_ids():
    assert ROUTE_MANIFESTS
    for path in ROUTE_MANIFESTS:
        _assert_inbound_config(json.loads(path.read_text()))


def test_live_feature_bindings_target_ingest_tables_and_existing_sources():
    if not LIVE_MANIFEST.exists():
        return
    manifest = json.loads(LIVE_MANIFEST.read_text())
    _assert_inbound_config(manifest["routes"])
    assert all(route["target_table"].startswith("QOE_LIVE_FEAT_") for route in manifest["routes"].values())


def test_manifest_referenced_opal_queries_do_not_name_publisher_streams_or_outputs():
    referenced = {
        ROOT / "observe_ingest" / name
        for manifest_path in ROUTE_MANIFESTS
        for name in _field_values(json.loads(manifest_path.read_text()), OPAL_FIELDS)
    }
    if LIVE_MANIFEST.exists():
        live = json.loads(LIVE_MANIFEST.read_text())
        referenced.update(ROUTES / "live_features" / name for name in live["queries"])
        referenced.update(
            ROUTES / "live_features" / name
            for name in _field_values(live["routes"], {"query_file", "counter_query_file"})
        )
    assert referenced
    for path in referenced:
        opal = path.read_text()
        assert not any(stream in opal for stream in PUBLISHER_STREAMS)
        assert not PUBLISHER_DATASET.search(opal)
