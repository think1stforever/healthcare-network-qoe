from observe_ingest.feature_rows import normalize_peer


def test_peer_normalization_for_staged_prefix_and_alias_rules():
    aliases = {"Staged_legacy-peer": "canonical-peer", "old-peer": "current-peer"}

    assert normalize_peer("  Staged_legacy-peer ", aliases) == "canonical-peer"
    assert normalize_peer("Staged_Staged_legacy-peer", aliases) == "canonical-peer"
    assert normalize_peer("old-peer", aliases) == "current-peer"
    assert normalize_peer("unknown-peer", aliases) == "unknown-peer"
    assert normalize_peer(None, aliases) == ""
