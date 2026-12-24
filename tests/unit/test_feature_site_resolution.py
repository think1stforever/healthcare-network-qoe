from datetime import datetime, timezone

from observe_ingest.feature_rows import sanitize_feature_row
from observe_ingest.feature_site_resolution import (
    REFERENCE_POLICY_EARLIEST_POST_INCIDENT,
    UNRESOLVED_UNSTABLE_PREFIX,
    build_site_reference_snapshot,
    resolve_edge_site,
)
from observe_ingest.types import Window

INCIDENT_START = datetime(2026, 9, 14, 21, 15, tzinfo=timezone.utc)
SITE_HISTORY_WINDOW = Window(
    datetime(2026, 9, 20, 20, 0, tzinfo=timezone.utc),
    datetime(2026, 10, 14, 19, 0, tzinfo=timezone.utc),
)


def _snapshot():
    return build_site_reference_snapshot(
        [
            {"site_code_norm": "MEHOSP1", "valid_from": "2026-09-22T00:00:00Z", "valid_to": None},
            {"site_code_norm": "MEHOSP1", "valid_from": "2026-09-20T15:00:06Z", "valid_to": "2026-09-22T00:00:00Z"},
            {"site_code_norm": "MECLIN1", "valid_from": "2026-09-21T15:00:00Z", "valid_to": None},
        ],
        reference_policy=REFERENCE_POLICY_EARLIEST_POST_INCIDENT,
        incident_start_utc=INCIDENT_START,
        query_window=SITE_HISTORY_WINDOW,
    )


def _edge(*, valid_to=None):
    return {
        "edge_key_material": "logical-1",
        "edge_name": "MEHOSP1-east",
        "edge_site_candidate1": "MEHOSP1",
        "edge_site_candidate2": "",
        "edge_scout_site_match": None,
        "edge_scout_site_valid_from": None,
        "edge_raw_site_code": "EXAMPLE_ORG",
        "edge_valid_from": "2026-09-14T20:00:00Z",
        "edge_valid_to": valid_to,
        "site_code": None,
        "state_prefix": "UNK",
        "bucket_start_utc": "2026-09-15T21:15:00Z",
    }


def test_sites_history_uses_earliest_valid_row_per_site_code():
    snapshot = _snapshot()

    assert snapshot.reference_policy == REFERENCE_POLICY_EARLIEST_POST_INCIDENT
    assert snapshot.rows_by_site_code["MEHOSP1"].valid_from_utc == datetime(
        2026, 9, 20, 15, 0, 6, tzinfo=timezone.utc
    )
    assert snapshot.rows_by_site_code["MECLIN1"].valid_from_utc == datetime(
        2026, 9, 21, 15, 0, tzinfo=timezone.utc
    )
    assert len(snapshot.rows_by_site_code) == 2


def test_stable_prefix_backfill_sets_per_site_reference_metadata():
    snapshot = _snapshot()
    history = [{
        "logical_id": "logical-1",
        "edge_name": "MEHOSP1-east",
        "valid_from": "2026-09-10T00:00:00Z",
        "valid_to": None,
    }]
    resolution = resolve_edge_site(
        _edge(),
        site_reference=snapshot,
        registry_history=history,
        incident_start_utc=INCIDENT_START,
    )

    assert resolution.site_code == "MEHOSP1"
    assert resolution.reference_as_of_utc == snapshot.rows_by_site_code["MEHOSP1"].valid_from_utc
    assert resolution.reference_policy == REFERENCE_POLICY_EARLIEST_POST_INCIDENT
    assert resolution.unresolved_reason is None

    row = sanitize_feature_row(
        "sdwan_edge_heartbeat_5m",
        _edge(),
        approved_fields=("edge_id", "site_code", "state_prefix", "reference_as_of_utc", "reference_policy"),
        site_reference=snapshot,
        registry_history=history,
        incident_start_utc=INCIDENT_START,
    )
    assert row["edge_id"] == "logical-1"
    assert row["site_code"] == "MEHOSP1"
    assert row["state_prefix"] == "ME"
    assert row["reference_as_of_utc"] == "2026-09-20T15:00:06.000000Z"
    assert row["reference_policy"] == REFERENCE_POLICY_EARLIEST_POST_INCIDENT




def test_registry_site_code_cannot_bypass_unstable_future_name_prefix():
    snapshot = _snapshot()
    edge = _edge(valid_to="2026-09-19T00:00:00Z")
    edge["edge_raw_site_code"] = "MEHOSP1"
    history = [
        {
            "logical_id": "logical-1",
            "edge_name": "MEHOSP1-east",
            "valid_from": "2026-09-14T20:00:00Z",
            "valid_to": "2026-09-19T00:00:00Z",
        },
        {
            "logical_id": "logical-1",
            "edge_name": "MECLIN1-east",
            "valid_from": "2026-09-19T00:00:00Z",
            "valid_to": None,
        },
    ]

    resolution = resolve_edge_site(
        edge,
        site_reference=snapshot,
        registry_history=history,
        incident_start_utc=INCIDENT_START,
    )

    assert resolution.site_code is None
    assert resolution.unresolved_reason == UNRESOLVED_UNSTABLE_PREFIX



def test_missing_middle_history_interval_stays_unresolved():
    snapshot = _snapshot()
    reference_time = snapshot.rows_by_site_code["MEHOSP1"].valid_from_utc
    edge = _edge(valid_to="2026-09-16T00:00:00Z")
    history = [
        {
            "logical_id": "logical-1",
            "edge_name": "MEHOSP1-east",
            "valid_from": "2026-09-14T21:15:00Z",
            "valid_to": "2026-09-16T00:00:00Z",
        },
        {
            "logical_id": "logical-1",
            "edge_name": "MEHOSP1-east",
            "valid_from": "2026-09-17T00:00:00Z",
            "valid_to": reference_time.replace(day=22).isoformat(),
        },
    ]

    resolution = resolve_edge_site(
        edge,
        site_reference=snapshot,
        registry_history=history,
        incident_start_utc=INCIDENT_START,
    )

    assert resolution.site_code is None
    assert resolution.unresolved_reason == UNRESOLVED_UNSTABLE_PREFIX


def test_history_coverage_ending_before_site_reference_stays_unresolved():
    snapshot = _snapshot()
    reference_time = snapshot.rows_by_site_code["MEHOSP1"].valid_from_utc
    edge = _edge(valid_to=reference_time.isoformat())
    history = [{
        "logical_id": "logical-1",
        "edge_name": "MEHOSP1-east",
        "valid_from": INCIDENT_START.isoformat(),
        "valid_to": reference_time.isoformat(),
    }]

    resolution = resolve_edge_site(
        edge,
        site_reference=snapshot,
        registry_history=history,
        incident_start_utc=INCIDENT_START,
    )

    assert resolution.site_code is None
    assert resolution.unresolved_reason == UNRESOLVED_UNSTABLE_PREFIX


def test_prefix_change_at_site_reference_instant_stays_unresolved():
    snapshot = _snapshot()
    reference_time = snapshot.rows_by_site_code["MEHOSP1"].valid_from_utc
    edge = _edge(valid_to=reference_time.isoformat())
    history = [
        {
            "logical_id": "logical-1",
            "edge_name": "MEHOSP1-east",
            "valid_from": INCIDENT_START.isoformat(),
            "valid_to": reference_time.isoformat(),
        },
        {
            "logical_id": "logical-1",
            "edge_name": "MECLIN1-east",
            "valid_from": reference_time.isoformat(),
            "valid_to": None,
        },
    ]

    resolution = resolve_edge_site(
        edge,
        site_reference=snapshot,
        registry_history=history,
        incident_start_utc=INCIDENT_START,
    )

    assert resolution.site_code is None
    assert resolution.unresolved_reason == UNRESOLVED_UNSTABLE_PREFIX

def test_unstable_prefix_stays_unresolved_instead_of_using_future_site_row():
    snapshot = _snapshot()
    edge = _edge(valid_to="2026-09-19T00:00:00Z")
    history = [
        {
            "logical_id": "logical-1",
            "edge_name": "MEHOSP1-east",
            "valid_from": "2026-09-14T20:00:00Z",
            "valid_to": "2026-09-19T00:00:00Z",
        },
        {
            "logical_id": "logical-1",
            "edge_name": "MECLIN1-east",
            "valid_from": "2026-09-19T00:00:00Z",
            "valid_to": None,
        },
    ]
    resolution = resolve_edge_site(
        edge,
        site_reference=snapshot,
        registry_history=history,
        incident_start_utc=INCIDENT_START,
    )

    assert resolution.site_code is None
    assert resolution.reference_as_of_utc is None
    assert resolution.reference_policy == REFERENCE_POLICY_EARLIEST_POST_INCIDENT
    assert resolution.unresolved_reason == UNRESOLVED_UNSTABLE_PREFIX
