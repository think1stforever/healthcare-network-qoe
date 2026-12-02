from __future__ import annotations

import math
import os
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

SITES_ENDPOINT = os.environ.get(
    "SITES_API_ENDPOINT",
    "https://api.meridian-health.example/sites/v2/sites",
)
CAMPUS_SITE_TYPES = frozenset({"Campus Home", "Campus Satellite", "Campus Mobile"})


@dataclass(frozen=True)
class PhysicalSite:
    canonical_id: str
    site_code: str
    site_type: str | None
    status: str | None
    operational_status: str | None
    campus_code: str | None
    previous_site_codes: tuple[str, ...] = ()
    site_name: str | None = None
    updated_ts: str | None = None


@dataclass(frozen=True)
class SourceIdentity:
    domain: str
    native_id: str
    source_site_code: str | None
    catalog_present: bool
    reporting_present: bool
    logical_id: str | None = None
    wireless_uuid: str | None = None
    component_id: str | None = None

    def __post_init__(self) -> None:
        for value in (self.domain, self.native_id):
            if not isinstance(value, str) or not value.strip():
                raise ValueError("source domain and native ID must be nonempty strings")
        for value in (self.source_site_code, self.logical_id, self.wireless_uuid, self.component_id):
            if value is not None and not isinstance(value, str):
                raise ValueError("optional source identifiers must be strings or null")
        if type(self.catalog_present) is not bool or type(self.reporting_present) is not bool:
            raise ValueError("source presence flags must be booleans")

    @property
    def key(self) -> tuple[str, str, str | None]:
        return self.domain, self.native_id, self.source_site_code


@dataclass(frozen=True)
class ExplicitSourceMapping:
    source_key: tuple[str, str, str | None]
    canonical_site_id: str


@dataclass(frozen=True)
class InventoryIssue:
    canonical_site_id: str
    reason: str


@dataclass(frozen=True)
class AliasAmbiguity:
    site_code: str
    canonical_site_ids: tuple[str, ...]


@dataclass(frozen=True)
class SourceResolution:
    source: SourceIdentity
    canonical_site_id: str | None
    entity_id: str | None
    method: str
    eligible: bool
    issues: tuple[str, ...] = ()


@dataclass(frozen=True)
class ScopeCoverage:
    eligible_sites: int
    observed_sites: int
    eligible_sources: int
    observed_sources: int


@dataclass(frozen=True)
class EntityMember:
    site: PhysicalSite
    catalog_present: bool
    reporting_present: bool
    eligible: bool


@dataclass(frozen=True)
class SiteEntity:
    entity_id: str
    entity_type: str
    campus_code: str | None
    members: tuple[EntityMember, ...]
    home_site_ids: tuple[str, ...]
    issues: tuple[str, ...]
    coverage: ScopeCoverage


@dataclass(frozen=True)
class SiteScope:
    sites: tuple[PhysicalSite, ...]
    resolutions: tuple[SourceResolution, ...]
    entities: tuple[SiteEntity, ...]
    alias_ambiguities: tuple[AliasAmbiguity, ...]
    inventory_issues: tuple[InventoryIssue, ...]
    orphan_mappings: tuple[ExplicitSourceMapping, ...]
    coverage: ScopeCoverage


def _text(row: Mapping[str, Any], field: str, *, required: bool = False) -> str | None:
    value = row.get(field)
    if value is None and not required:
        return None
    if not isinstance(value, str) or (required and not value.strip()):
        raise ValueError("invalid SiteInventory text field")
    return value.strip() or None


def project_site(row: Mapping[str, Any]) -> PhysicalSite:
    if not isinstance(row, Mapping):
        raise ValueError("SiteInventory record must be an object")
    canonical_id = _text(row, "id", required=True)
    site_code = _text(row, "site_code", required=True)
    aliases = row.get("previous_site_codes", [])
    if not isinstance(aliases, list) or any(not isinstance(alias, str) or not alias.strip() for alias in aliases):
        raise ValueError("invalid SiteInventory previous codes")
    campus_code = _text(row, "campus_code")
    return PhysicalSite(
        canonical_id=canonical_id,
        site_code=site_code.upper(),
        site_type=_text(row, "site_type"),
        status=_text(row, "status"),
        operational_status=_text(row, "operational_status"),
        campus_code=campus_code.upper() if campus_code else None,
        previous_site_codes=tuple(sorted({alias.strip().upper() for alias in aliases})),
        site_name=_text(row, "site_name"),
        updated_ts=_text(row, "updated_ts"),
    )


class _SessionLike(Protocol):
    def get(
        self, url: str, *, params: dict[str, Any], timeout: float, allow_redirects: bool,
    ) -> Any: ...


class SiteInventoryClient:
    def __init__(
        self, session: _SessionLike, *, max_pages: int, page_size: int = 50,
        endpoint: str = SITES_ENDPOINT, request_timeout: float = 30,
    ) -> None:
        if endpoint != SITES_ENDPOINT:
            raise ValueError("SiteInventory requires the exact allowlisted HTTPS endpoint")
        if type(max_pages) is not int or max_pages < 1:
            raise ValueError("max_pages must be a positive integer request cap")
        if type(page_size) is not int or page_size < 1:
            raise ValueError("page_size must be a positive integer")
        if (type(request_timeout) not in {int, float}
                or not math.isfinite(request_timeout) or request_timeout <= 0):
            raise ValueError("request_timeout must be positive and finite")
        self._session = session
        self._max_pages = max_pages
        self._page_size = page_size
        self._request_timeout = request_timeout

    def _fetch_page(self, page: int) -> tuple[tuple[PhysicalSite, ...], int, bool]:
        try:
            response = self._session.get(
                SITES_ENDPOINT,
                params={"page": page, "limit": self._page_size, "status": "all", "get_network": "false",
                        "get_floors": "false", "get_rooms": "false"},
                timeout=self._request_timeout,
                allow_redirects=False,
            )
        except Exception:
            raise ValueError("SiteInventory transport failed") from None
        try:
            if response.status_code != 200:
                raise ValueError("SiteInventory did not return HTTP 200")
            body = response.json()
            if not isinstance(body, Mapping) or not isinstance(body.get("items"), list):
                raise ValueError("invalid SiteInventory envelope")
            sites = tuple(project_site(row) for row in body["items"])
            actual_page, limit, total, has_more = (body.get(key) for key in ("page", "limit", "total", "has_more"))
            del body
            if (type(actual_page) is not int or actual_page != page
                    or type(limit) is not int or limit != self._page_size
                    or type(total) is not int or total < 0 or type(has_more) is not bool):
                raise ValueError("invalid SiteInventory pagination metadata")
            expected_rows = min(self._page_size, max(0, total - (page - 1) * self._page_size))
            if len(sites) != expected_rows or has_more != (page * self._page_size < total):
                raise ValueError("incomplete SiteInventory page")
            return sites, total, has_more
        except Exception:
            raise ValueError("SiteInventory response or pagination is invalid") from None
        finally:
            try:
                response.close()
            except Exception:
                raise ValueError("SiteInventory response cleanup failed") from None

    def fetch_sites(self) -> tuple[PhysicalSite, ...]:
        sites: list[PhysicalSite] = []
        expected_total: int | None = None
        seen_ids: set[str] = set()
        seen_codes: set[str] = set()
        for page in range(1, self._max_pages + 1):
            page_sites, total, has_more = self._fetch_page(page)
            if expected_total is not None and total != expected_total:
                raise ValueError("SiteInventory total changed during pagination")
            expected_total = total
            for site in page_sites:
                if site.canonical_id in seen_ids or site.site_code in seen_codes:
                    raise ValueError("SiteInventory contains duplicate canonical IDs or site codes")
                seen_ids.add(site.canonical_id)
                seen_codes.add(site.site_code)
                sites.append(site)
            if not has_more:
                if len(sites) != total:
                    raise ValueError("SiteInventory inventory is incomplete")
                return tuple(sites)
        raise ValueError("SiteInventory inventory exceeds the caller request cap")


def _entity_key(site: PhysicalSite) -> tuple[str | None, str | None]:
    if site.site_type == "Standalone":
        return f"site:{site.canonical_id}", None
    if site.site_type in CAMPUS_SITE_TYPES:
        if site.campus_code:
            return f"campus:{site.campus_code}", None
        return None, "missing_campus_code"
    return None, "excluded_site_type" if site.site_type == "Business Partner" else "unknown_site_type"


def _coverage(resolutions: Sequence[SourceResolution]) -> ScopeCoverage:
    eligible = [row for row in resolutions if row.eligible]
    observed = [row for row in eligible if row.source.reporting_present]
    return ScopeCoverage(len({row.canonical_site_id for row in eligible}),
                         len({row.canonical_site_id for row in observed}), len(eligible), len(observed))


def _resolve_source(
    source: SourceIdentity,
    by_id: dict[str, PhysicalSite],
    codes: dict[str, set[str]],
    explicit_targets: set[str],
    duplicate: bool,
) -> SourceResolution:
    def unresolved(reason: str) -> SourceResolution:
        return SourceResolution(source, None, None, "unresolved", False, (reason,))

    if duplicate:
        return unresolved("duplicate_source_identity")
    code = (source.source_site_code or "").strip().upper()
    candidates = codes.get(code, set())
    if len(candidates) > 1:
        return unresolved("ambiguous_site_code")
    if len(explicit_targets) > 1:
        return unresolved("conflicting_explicit_mapping")
    if explicit_targets:
        target = next(iter(explicit_targets))
        if target not in by_id:
            return unresolved("unknown_explicit_mapping_target")
        if candidates and candidates != explicit_targets:
            return unresolved("conflicting_explicit_mapping")
        canonical_id, method = target, "explicit_mapping"
    elif candidates:
        canonical_id = next(iter(candidates))
        method = "current_site_code" if code == by_id[canonical_id].site_code else "previous_site_code"
    else:
        return unresolved("unresolved_site_code" if code else "missing_site_code")
    entity_id, issue = _entity_key(by_id[canonical_id])
    issues = (issue,) if issue else ()
    if source.reporting_present and not source.catalog_present:
        issues += ("reporting_without_catalog",)
    return SourceResolution(source, canonical_id, entity_id, method,
                            source.catalog_present and entity_id is not None, issues)


def reconcile_sites(
    sites: Sequence[PhysicalSite],
    sources: Sequence[SourceIdentity],
    *,
    explicit_source_mappings: Sequence[ExplicitSourceMapping] = (),
) -> SiteScope:
    by_id: dict[str, PhysicalSite] = {}
    current_codes: set[str] = set()
    codes: dict[str, set[str]] = defaultdict(set)
    inventory_issues: list[InventoryIssue] = []
    members_by_entity: dict[str, list[PhysicalSite]] = defaultdict(list)
    for site in sites:
        if site.canonical_id in by_id or site.site_code in current_codes:
            raise ValueError("SiteInventory contains duplicate canonical IDs or site codes")
        by_id[site.canonical_id] = site
        current_codes.add(site.site_code)
        for code in (site.site_code, *site.previous_site_codes):
            codes[code].add(site.canonical_id)
        entity_id, issue = _entity_key(site)
        if entity_id is not None:
            members_by_entity[entity_id].append(site)
        if issue:
            inventory_issues.append(InventoryIssue(site.canonical_id, issue))
        if site.status not in {"Active", "Inactive"}:
            inventory_issues.append(InventoryIssue(site.canonical_id, "unknown_status"))
    source_counts = Counter(source.key for source in sources)
    mapping_targets: dict[tuple[str, str, str | None], set[str]] = defaultdict(set)
    for mapping in explicit_source_mappings:
        mapping_targets[mapping.source_key].add(mapping.canonical_site_id)
    resolutions = tuple(
        _resolve_source(source, by_id, codes, mapping_targets[source.key], source_counts[source.key] > 1)
        for source in sources
    )
    by_entity: dict[str, list[SourceResolution]] = defaultdict(list)
    by_site: dict[str, list[SourceResolution]] = defaultdict(list)
    for row in resolutions:
        if row.eligible:
            by_entity[row.entity_id].append(row)
        if row.canonical_site_id is not None:
            by_site[row.canonical_site_id].append(row)
    entities = []
    for entity_id, entity_sources in sorted(by_entity.items()):
        sites_in_entity = sorted(members_by_entity[entity_id], key=lambda site: site.canonical_id)
        campus = sites_in_entity[0].site_type in CAMPUS_SITE_TYPES
        homes = tuple(site.canonical_id for site in sites_in_entity if site.site_type == "Campus Home")
        issues = ()
        if campus and len(homes) != 1:
            issues = ("multiple_campus_homes" if homes else "missing_campus_home",)
        members = tuple(
            EntityMember(
                site,
                catalog_present=any(row.source.catalog_present for row in by_site[site.canonical_id]),
                reporting_present=any(row.eligible and row.source.reporting_present
                                      for row in by_site[site.canonical_id]),
                eligible=any(row.eligible for row in by_site[site.canonical_id]),
            )
            for site in sites_in_entity
        )
        entities.append(SiteEntity(entity_id, "campus" if campus else "standalone",
                                   sites_in_entity[0].campus_code if campus else None,
                                   members, homes, issues, _coverage(entity_sources)))
    return SiteScope(
        sites=tuple(sites), resolutions=resolutions, entities=tuple(entities),
        alias_ambiguities=tuple(AliasAmbiguity(code, tuple(sorted(ids)))
                                for code, ids in sorted(codes.items()) if len(ids) > 1),
        inventory_issues=tuple(inventory_issues),
        orphan_mappings=tuple(
            mapping for mapping in explicit_source_mappings if mapping.source_key not in source_counts
        ),
        coverage=_coverage(resolutions),
    )
