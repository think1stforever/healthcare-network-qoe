import pytest

from observe_ingest.feature_rows import RAW_KEY_FIELDS, FeatureIdentityError, sanitize_feature_row


@pytest.mark.parametrize(
    "feature_name,row,expected",
    [
        (
            "sdwan_edge_heartbeat_5m",
            {"edge_key_material": "logical-1", "site_code": "MECLIN8", "n_success_polls": 1},
            {"edge_id": "logical-1", "site_code": "MECLIN8"},
        ),
        (
            "sdwan_link_5m",
            {"edge_key_material": "logical-1", "link_name_material": "link-1", "link_up": True},
            {"edge_id": "logical-1", "link_id": "logical-1|link-1"},
        ),
        (
            "sdwan_path_5m",
            {"edge_key_material": "logical-1", "path_peer_material": "Staged_old-peer", "site_code": "MECLIN8"},
            {"edge_id": "logical-1", "path_id": "logical-1|old-peer", "site_code": "MECLIN8"},
        ),
        (
            "controlup_test_5m",
            {"scout_key_material": "scout-1", "sub_type": "entra_id", "n_success": 1},
            {"scout_id": "scout-1", "sub_type": "entra_id"},
        ),
    ],
)
def test_feature_identity_columns_are_clear_canonical_ids(feature_name, row, expected):
    result = sanitize_feature_row(feature_name, row, approved_fields=tuple(expected))

    for name, value in expected.items():
        assert result[name] == value
    assert not RAW_KEY_FIELDS.intersection(result)


def test_path_identity_uses_approved_peer_normalization_before_joining():
    row = {"edge_key_material": "logical-1", "path_peer_material": " Staged_old-peer "}
    aliases = {"old-peer": "canonical-peer"}

    result = sanitize_feature_row("sdwan_path_5m", row, alias_map=aliases, approved_fields=("edge_id", "path_id"))

    assert result["path_id"] == "logical-1|canonical-peer"


def test_clear_identity_requires_resolved_material_and_never_falls_back_to_raw_display_name():
    with pytest.raises(FeatureIdentityError, match="unresolved feature identity") as error:
        sanitize_feature_row(
            "sdwan_edge_heartbeat_5m",
            {"edge_key_material": None, "edge_name": "fixture-edge"},
            approved_fields=("edge_id",),
        )
    assert "fixture-edge" not in str(error.value)


def test_feature_identity_requires_allowlist_and_drops_alternate_nested_ids():
    row = {
        "edge_key_material": "logical-1",
        "logicalId": "unapproved-id",
        "path_peer": "unapproved-peer",
        "labels": {"logical_id": "nested-id"},
        "n_success_polls": 1,
    }

    with pytest.raises(TypeError):
        sanitize_feature_row("sdwan_edge_heartbeat_5m", row)
    with pytest.raises(ValueError, match="output allowlist is required"):
        sanitize_feature_row("sdwan_edge_heartbeat_5m", row, approved_fields=None)

    result = sanitize_feature_row(
        "sdwan_edge_heartbeat_5m",
        row,
        approved_fields=("edge_id", "n_success_polls"),
    )
    assert result == {"edge_id": "logical-1", "n_success_polls": 1}


def test_feature_identity_does_not_require_or_read_a_salt():
    row = {"edge_key_material": "logical-1"}

    assert sanitize_feature_row("sdwan_edge_heartbeat_5m", row, approved_fields=("edge_id",))["edge_id"] == "logical-1"


def test_aggregate_features_have_no_entity_identity_columns():
    row = {"source_family": "SDWAN_EDGE", "reporters_24h": 7, "stale_count": 1}

    assert sanitize_feature_row("qoe_collector_guard_5m", row, approved_fields=tuple(row)) == row
