import json

import pytest

from observe_ingest.live_notebook import parse_live_config
from tests.unit.test_live_notebook import route_config


def test_cursor_policy_opt_in_is_explicit_and_native_only():
    for route_id in ("41000008", "41000013"):
        raw = route_config(route_id)
        raw["proof_algorithm"] = "native_member_digest_v1"
        raw["pagination"] = {"row_count": 7, "page_size": 2, "deadline_seconds": 120, "max_http_requests": 10}
        parsed = parse_live_config(json.dumps(raw))
        assert parsed.pagination.page_size == 2
        for key in raw["pagination"]:
            broken = json.loads(json.dumps(raw))
            broken["pagination"].pop(key)
            with pytest.raises(ValueError):
                parse_live_config(json.dumps(broken))
        raw["proof_algorithm"] = "canonical_member_json_v1"
        with pytest.raises(ValueError):
            parse_live_config(json.dumps(raw))


def test_cursor_policy_other_routes_fail_closed():
    raw = route_config("41000007")
    raw["proof_algorithm"] = "native_member_digest_v1"
    raw["pagination"] = {"row_count": 7, "page_size": 2, "deadline_seconds": 120, "max_http_requests": 10}
    with pytest.raises(ValueError):
        parse_live_config(json.dumps(raw))


@pytest.mark.parametrize("field,value", [("row_count", 1000001), ("row_count", True), ("page_size",100001),
    ("max_http_requests",0), ("deadline_seconds",float("inf")), ("deadline_seconds",601)])
def test_cursor_policy_bounds(field,value):
    from observe_ingest.live_cursor_pages import PaginatedSourcePolicy

    values = {"row_count":7,"page_size":2,"deadline_seconds":120,"max_http_requests":10}
    values[field] = value
    with pytest.raises(ValueError):
        PaginatedSourcePolicy(**values)
