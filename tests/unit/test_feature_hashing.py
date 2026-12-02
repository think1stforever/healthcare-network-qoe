from datetime import datetime, timezone

import pytest

from observe_ingest.hashing import (
    build_feature_context_hash,
    build_feature_materialization_id,
    build_feature_row_set_hash,
)
from observe_ingest.types import Window

SOURCE_A = {
    "source_dataset_id": "41000001",
    "route_id": "sdwan_edge_heartbeat_5m",
    "scope_kind": "approved_feature",
    "scope_version": "sample-features-v1",
    "scope_hash": "a" * 64,
    "context_hash": "b" * 64,
}
SOURCE_B = {
    "source_dataset_id": "41000003",
    "route_id": "wireless_site_5m",
    "scope_kind": "approved_feature",
    "scope_version": "sample-features-v1",
    "scope_hash": "c" * 64,
    "context_hash": "d" * 64,
}
WINDOW = Window(
    datetime(2026, 9, 15, 21, 15, tzinfo=timezone.utc),
    datetime(2026, 9, 16, 4, 15, tzinfo=timezone.utc),
)


def test_feature_context_hash_is_stable_under_source_reordering():
    assert build_feature_context_hash([SOURCE_A, SOURCE_B]) == build_feature_context_hash([SOURCE_B, SOURCE_A])


def test_feature_context_hash_changes_when_any_source_identity_changes():
    original = build_feature_context_hash([SOURCE_A, SOURCE_B])
    changed = {**SOURCE_B, "scope_hash": "e" * 64}

    assert build_feature_context_hash([SOURCE_A, changed]) != original


def test_feature_context_hash_rejects_empty_or_incomplete_sources():
    with pytest.raises(ValueError, match="source identities"):
        build_feature_context_hash([])
    with pytest.raises(ValueError, match="identity field"):
        build_feature_context_hash([{**SOURCE_A, "route_id": ""}])


def test_feature_materialization_id_is_stable_for_same_attempt_and_changes_for_new_attempt():
    context = build_feature_context_hash([SOURCE_A, SOURCE_B])
    args = {
        "feature_table": "QOE_FEAT_COLLECTOR_GUARD_5M",
        "feature_version": "qoe-feat-v1",
        "opal_sha256": "f" * 64,
        "feature_context_hash": context,
        "replay_mode": "as_known",
        "window": WINDOW,
        "ingest_run_id": "a" * 32,
    }

    first = build_feature_materialization_id(**args)
    assert first == build_feature_materialization_id(**args)
    assert first != build_feature_materialization_id(**{**args, "ingest_run_id": "b" * 32})


def test_feature_row_set_hash_is_order_independent_and_value_sensitive():
    rows = [{"site_code": "MECLIN8", "reporters_24h": 3}, {"site_code": "MECLIN9", "reporters_24h": 4}]

    assert build_feature_row_set_hash(rows) == build_feature_row_set_hash(list(reversed(rows)))
    assert build_feature_row_set_hash(rows) != build_feature_row_set_hash([{**rows[0], "reporters_24h": 5}, rows[1]])
    assert build_feature_row_set_hash([]) == build_feature_row_set_hash([])
