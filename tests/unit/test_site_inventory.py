from dataclasses import asdict, replace

import pytest

from observe_ingest.site_inventory import (
    SITES_ENDPOINT,
    ExplicitSourceMapping,
    SiteInventoryClient,
    SourceIdentity,
    project_site,
    reconcile_sites,
)


def site(code, *, identity=None, kind="Standalone", campus=None, aliases=(), status="Active", **extra):
    return project_site({
        "id": identity or code, "site_code": code, "site_type": kind, "campus_code": campus,
        "previous_site_codes": list(aliases), "status": status, "operational_status": "Closed", **extra,
    })


def source(code, native="n1", domain="wireless", *, catalog=True, reporting=False, **extra):
    return SourceIdentity(domain, native, code, catalog, reporting, **extra)


class Response:
    def __init__(self, body, status=200):
        self.body = body
        self.status_code = status
        self.closed = False

    def json(self):
        if isinstance(self.body, Exception):
            raise self.body
        return self.body

    def close(self):
        self.closed = True


class Session:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def envelope(*codes, page=1, limit=2, total=None, more=False):
    return {
        "items": [dict(id=code, site_code=code, site_type="Standalone", status="Active") for code in codes],
        "page": page, "limit": limit, "total": len(codes) if total is None else total, "has_more": more,
    }


def test_projection_retains_unknown_status_and_only_safe_fields():
    projected = site(" new ", aliases=("old",), status="Pending", updated_by="person@example.invalid",
                     notes="personal", floors=[{"person": "private"}], site_name="Public facility")
    assert projected.site_code == "NEW"
    assert projected.previous_site_codes == ("OLD",)
    assert projected.status == "Pending"
    assert projected.operational_status == "Closed"
    assert set(asdict(projected)) == {
        "canonical_id", "site_code", "site_type", "campus_code", "previous_site_codes", "status",
        "operational_status", "site_name", "updated_ts",
    }
    assert "private" not in repr(projected)
    assert site("x", kind=None, status=None).site_type is None


@pytest.mark.parametrize("patch", [{"id": None}, {"site_code": " "}, {"previous_site_codes": [5]},
                                   {"previous_site_codes": "OLD"}, {"status": {"notes": "personal"}}])
def test_projection_rejects_bad_shapes_without_echoing_values(patch):
    with pytest.raises(ValueError) as error:
        project_site({"id": "x", "site_code": "X", **patch})
    assert "personal" not in str(error.value)


def test_paginated_fetch_projects_immediately_and_uses_bounded_read_only_contract():
    first = envelope("A", "B", total=3, more=True)
    first["items"][0]["notes"] = "private"
    responses = (Response(first), Response(envelope("C", page=2, total=3)))
    session = Session(*responses)
    sites = SiteInventoryClient(session, max_pages=2, page_size=2).fetch_sites()
    assert [row.site_code for row in sites] == ["A", "B", "C"]
    assert all(response.closed for response in responses)
    assert "private" not in repr(sites)
    for number, (url, kwargs) in enumerate(session.calls, start=1):
        assert url == SITES_ENDPOINT
        assert kwargs["params"] == {"page": number, "limit": 2, "status": "all", "get_network": "false",
                                    "get_floors": "false", "get_rooms": "false"}
        assert kwargs["allow_redirects"] is False
        assert kwargs["timeout"] == 30


@pytest.mark.parametrize("endpoint", ["http://api.meridian-health.example/sites/v2/sites",
                                      SITES_ENDPOINT + "?status=Active", SITES_ENDPOINT + "/",
                                      "https://api.meridian-health.example.evil.invalid/sites/v2/sites"])
def test_only_exact_https_endpoint_is_accepted(endpoint):
    session = Session()
    with pytest.raises(ValueError):
        SiteInventoryClient(session, max_pages=2, endpoint=endpoint)
    assert session.calls == []


@pytest.mark.parametrize("options", [{"max_pages": 0}, {"max_pages": True}, {"max_pages": float("inf")},
                                     {"max_pages": 2, "page_size": "all"},
                                     {"max_pages": 2, "request_timeout": float("nan")}])
def test_request_bounds_are_caller_supplied_finite_positive_values(options):
    with pytest.raises(ValueError):
        SiteInventoryClient(Session(), **options)


@pytest.mark.parametrize("second_patch", [{"total": 4}, {"page": 1}, {"limit": 3}, {"has_more": True},
                                          {"items": []}, {"has_more": "false"}])
def test_pagination_refuses_drift_and_incomplete_pages(second_patch):
    second = envelope("C", page=2, total=3)
    second.update(second_patch)
    session = Session(Response(envelope("A", "B", total=3, more=True)), Response(second))
    with pytest.raises(ValueError):
        SiteInventoryClient(session, max_pages=2, page_size=2).fetch_sites()


def test_page_limit_fails_closed_before_requesting_more_or_returning_partial_inventory():
    session = Session(Response(envelope("A", "B", total=3, more=True)))
    with pytest.raises(ValueError):
        SiteInventoryClient(session, max_pages=1, page_size=2).fetch_sites()
    assert len(session.calls) == 1
    assert SiteInventoryClient(Session(Response(envelope(limit=2))), max_pages=1, page_size=2).fetch_sites() == ()


@pytest.mark.parametrize("duplicate", [{"id": "A", "site_code": "C"}, {"id": "C", "site_code": " a "}])
def test_pagination_rejects_duplicate_ids_and_normalized_codes(duplicate):
    second = envelope("C", page=2, total=3)
    second["items"] = [duplicate]
    with pytest.raises(ValueError):
        SiteInventoryClient(Session(Response(envelope("A", "B", total=3, more=True)), Response(second)),
                       max_pages=2, page_size=2).fetch_sites()


@pytest.mark.parametrize("response", [Response({"notes": "private"}, 302), Response(ValueError("private")),
                                      RuntimeError("private"), Response(["private"])])
def test_failures_do_not_expose_raw_response_or_transport_error(response):
    with pytest.raises(ValueError) as error:
        SiteInventoryClient(Session(response), max_pages=1).fetch_sites()
    assert "private" not in str(error.value)
    assert error.value.__suppress_context__
    if isinstance(response, Response):
        assert response.closed


def test_reconciliation_preserves_catalog_silent_pending_and_renamed_sites():
    inventory = (site("NEW", aliases=("OLD",), status="Pending"), site("OFFLINE"), site("ABSENT"))
    sources = (source("old"), source("OFFLINE", "n2", reporting=True), source("ABSENT", "n3", catalog=False))
    scope = reconcile_sites(inventory, sources)
    assert {entity.entity_id for entity in scope.entities} == {"site:NEW", "site:OFFLINE"}
    assert scope.resolutions[0].method == "previous_site_code"
    assert scope.resolutions[0].canonical_site_id == "NEW"
    assert scope.resolutions[0].eligible
    assert scope.coverage.eligible_sites == 2
    assert scope.coverage.observed_sites == 1
    assert scope.coverage.eligible_sources == 2
    assert scope.coverage.observed_sources == 1
    assert any(issue.canonical_site_id == "NEW" and issue.reason == "unknown_status"
               for issue in scope.inventory_issues)


def test_campus_is_type_first_and_keeps_all_members_as_context_without_inherited_reporting():
    inventory = (
        site("H1", kind="Campus Home", campus="C"), site("H2", kind="Campus Home", campus="C"),
        site("S", kind="Campus Satellite", campus="C"), site("M", kind="Campus Mobile", campus="C"),
        site("ST", campus="C"), site("BP", kind="Business Partner", campus="C"),
    )
    scope = reconcile_sites(inventory, (source("S", reporting=True), source("ST", "n2"), source("BP", "n3")))
    assert {entity.entity_id for entity in scope.entities} == {"campus:C", "site:ST"}
    campus = next(entity for entity in scope.entities if entity.entity_type == "campus")
    assert {member.site.site_code for member in campus.members} == {"H1", "H2", "S", "M"}
    assert campus.home_site_ids == ("H1", "H2")
    assert campus.issues == ("multiple_campus_homes",)
    assert campus.coverage.eligible_sites == campus.coverage.observed_sites == 1
    for member in campus.members:
        assert member.eligible == member.catalog_present == member.reporting_present == (member.site.site_code == "S")
    assert scope.resolutions[2].issues == ("excluded_site_type",)


def test_missing_home_unknown_type_and_missing_campus_stay_visible():
    inventory = (site("S", kind="Campus Satellite", campus="C"), site("U", kind="New Type"),
                 site("M", kind="Campus Home"))
    scope = reconcile_sites(inventory, tuple(source(row.site_code, row.canonical_id) for row in inventory))
    assert scope.entities[0].issues == ("missing_campus_home",)
    assert scope.entities[0].home_site_ids == ()
    assert scope.resolutions[1].issues == ("unknown_site_type",)
    assert scope.resolutions[2].issues == ("missing_campus_code",)
    assert scope.sites == inventory


def test_ambiguous_aliases_including_current_code_conflicts_are_quarantined():
    inventory = (site("A", aliases=("OLD",)), site("B", aliases=("OLD", "A")))
    sources = (source("OLD"), source("A", "n2"), source("MISSING", "n3"), source(None, "n4"))
    scope = reconcile_sites(inventory, sources)
    assert scope.entities == ()
    assert [row.issues for row in scope.resolutions] == [
        ("ambiguous_site_code",), ("ambiguous_site_code",), ("unresolved_site_code",), ("missing_site_code",),
    ]
    assert {(item.site_code, item.canonical_site_ids) for item in scope.alias_ambiguities} == {
        ("A", ("A", "B")), ("OLD", ("A", "B")),
    }


def test_source_identity_is_not_collapsed_by_native_or_stable_component_identifiers():
    inventory = (site("A"), site("B"))
    sources = (source("A", logical_id="same", wireless_uuid="uuid", component_id="component"),
               source("B", logical_id="same", wireless_uuid="uuid", component_id="component"),
               source("A", domain="sdwan", logical_id="same"))
    scope = reconcile_sites(inventory, sources)
    assert len(scope.resolutions) == 3
    assert scope.coverage.eligible_sources == 3
    assert scope.resolutions[0].source.key != scope.resolutions[1].source.key
    assert scope.resolutions[0].source.component_id == "component"
    duplicate_scope = reconcile_sites(inventory, (sources[0], replace(sources[0], reporting_present=True)))
    assert len(duplicate_scope.resolutions) == 2
    assert all(row.issues == ("duplicate_source_identity",) for row in duplicate_scope.resolutions)
    assert duplicate_scope.entities == ()


def test_edges_require_explicit_code_or_mapping_and_conflicts_are_quarantined():
    inventory = (site("A"), site("B"))
    inferred_looking = source(None, "A-edge-001", domain="sdwan", logical_id="stable")
    assert reconcile_sites(inventory, (inferred_looking,)).entities == ()
    mapping = ExplicitSourceMapping(inferred_looking.key, "B")
    mapped = reconcile_sites(inventory, (inferred_looking,), explicit_source_mappings=(mapping,))
    assert mapped.resolutions[0].canonical_site_id == "B"
    assert mapped.resolutions[0].method == "explicit_mapping"
    conflicting_source = source("A", domain="sdwan")
    conflicts = reconcile_sites(inventory, (conflicting_source,), explicit_source_mappings=(
        ExplicitSourceMapping(conflicting_source.key, "B"),))
    assert conflicts.resolutions[0].issues == ("conflicting_explicit_mapping",)
    unknown = reconcile_sites(inventory, (inferred_looking,), explicit_source_mappings=(
        ExplicitSourceMapping(inferred_looking.key, "unknown"),))
    assert unknown.resolutions[0].issues == ("unknown_explicit_mapping_target",)


def test_pure_reconciliation_rejects_duplicate_inventory_and_preserves_orphan_mapping():
    with pytest.raises(ValueError):
        reconcile_sites((site("A"), site("B", identity="A")), ())
    scope = reconcile_sites((site("A"),), (), explicit_source_mappings=(
        ExplicitSourceMapping(("sdwan", "missing", None), "A"),))
    assert scope.orphan_mappings[0].source_key == ("sdwan", "missing", None)
    assert scope.coverage.eligible_sites == 0


def test_response_close_failure_is_sanitized():
    class UnclosableResponse(Response):
        def close(self):
            raise RuntimeError("private cleanup details")

    with pytest.raises(ValueError) as error:
        SiteInventoryClient(Session(UnclosableResponse(envelope("A", limit=50))), max_pages=1).fetch_sites()
    assert "private" not in str(error.value)
    assert error.value.__suppress_context__


@pytest.mark.parametrize("patch", [{"native_id": ""}, {"logical_id": {}}, {"catalog_present": 1}])
def test_source_identity_requires_native_key_and_explicit_boolean_flags(patch):
    with pytest.raises(ValueError):
        SourceIdentity(**{
            "domain": "wireless", "native_id": "n", "source_site_code": "A", "catalog_present": True,
            "reporting_present": False, **patch,
        })


def test_reporting_without_catalog_is_visible_but_cannot_fabricate_eligible_membership():
    scope = reconcile_sites((site("A"),), (source("A", catalog=False, reporting=True),))
    assert scope.resolutions[0].source.reporting_present
    assert scope.resolutions[0].issues == ("reporting_without_catalog",)
    assert scope.coverage.observed_sites == scope.coverage.eligible_sites == 0
    assert scope.entities == ()


def test_conflicting_explicit_mapping_targets_are_quarantined():
    edge = source(None, domain="sdwan")
    scope = reconcile_sites((site("A"), site("B")), (edge,), explicit_source_mappings=(
        ExplicitSourceMapping(edge.key, "A"), ExplicitSourceMapping(edge.key, "B"),))
    assert scope.resolutions[0].issues == ("conflicting_explicit_mapping",)
