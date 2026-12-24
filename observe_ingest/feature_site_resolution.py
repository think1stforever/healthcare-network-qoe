from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from observe_ingest.hashing import build_feature_row_set_hash
from observe_ingest.types import Window

REFERENCE_POLICY_AS_OF = "as_of"
REFERENCE_POLICY_EARLIEST_POST_INCIDENT = "earliest_available_post_incident"
UNRESOLVED_NO_SITE_ROW = "no_site_row"
UNRESOLVED_UNSTABLE_PREFIX = "unstable_prefix"
_STATE_PREFIXES = frozenset(
    "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY "
    "NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY DC".split()
)


@dataclass(frozen=True)
class SiteReferenceRow:
    site_code: str
    valid_from_utc: datetime
    valid_to_utc: datetime | None


@dataclass(frozen=True)
class SiteReferenceSnapshot:
    rows_by_site_code: dict[str, SiteReferenceRow]
    reference_policy: str
    query_window: Window
    pinned_probe_partial: bool = False
    response_row_set_hash: str | None = None

    @property
    def reference_as_of_utc(self) -> tuple[datetime, ...]:
        """Return the per-site valid-from instants in stable site-code order."""
        return tuple(
            self.rows_by_site_code[code].valid_from_utc
            for code in sorted(self.rows_by_site_code)
        )


def edge_registry_history_window(incident_start_utc: datetime, snapshot: SiteReferenceSnapshot) -> Window:
    reference_instants = snapshot.reference_as_of_utc
    if not reference_instants:
        raise ValueError("Sites reference snapshot is empty")
    return Window(incident_start_utc, max(reference_instants) + timedelta(seconds=1))


@dataclass(frozen=True)
class SiteResolution:
    site_code: str | None
    reference_as_of_utc: datetime | None
    reference_policy: str
    resolution_method: str
    unresolved_reason: str | None


def normalize_site_code(value: object) -> str:
    return str(value or "").strip().upper()


def parse_utc_datetime(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        selected = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return selected.astimezone(timezone.utc)
    if isinstance(value, (int, float)):
        number = int(value)
        seconds = number / 1_000_000_000 if abs(number) >= 10**14 else number
        return datetime.fromtimestamp(seconds, timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    if text.lstrip("-").isdigit():
        return parse_utc_datetime(int(text))
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def format_reference_as_of(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def build_site_reference_snapshot(
    rows: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    *,
    reference_policy: str,
    incident_start_utc: datetime,
    query_window: Window,
    pinned_probe_partial: bool = False,
    response_row_set_hash: str | None = None,
) -> SiteReferenceSnapshot:
    """Select the active pinned rows or the earliest later row independently per site."""
    if reference_policy not in {REFERENCE_POLICY_AS_OF, REFERENCE_POLICY_EARLIEST_POST_INCIDENT}:
        raise ValueError("unsupported Sites reference policy")
    incident_start = incident_start_utc.astimezone(timezone.utc)
    as_of = query_window.start.astimezone(timezone.utc)
    selected: dict[str, SiteReferenceRow] = {}
    for row in rows:
        if not isinstance(row, dict):
            raise TypeError("Sites reference rows must be objects")
        site_code = normalize_site_code(row.get("site_code_norm") or row.get("site_code"))
        valid_from = parse_utc_datetime(row.get("valid_from"))
        valid_to = parse_utc_datetime(row.get("valid_to"))
        if not site_code or valid_from is None:
            continue
        if valid_to is not None and valid_to <= valid_from:
            continue
        if reference_policy == REFERENCE_POLICY_AS_OF:
            if valid_from > as_of or (valid_to is not None and valid_to <= as_of):
                continue
        elif valid_from < incident_start:
            continue
        candidate = SiteReferenceRow(site_code, valid_from, valid_to)
        previous = selected.get(site_code)
        replace = previous is None
        if previous is not None:
            replace = (
                valid_from < previous.valid_from_utc
                if reference_policy == REFERENCE_POLICY_EARLIEST_POST_INCIDENT
                else valid_from > previous.valid_from_utc
            )
        if replace:
            selected[site_code] = candidate
    if response_row_set_hash is None:
        response_row_set_hash = build_feature_row_set_hash(rows)
    return SiteReferenceSnapshot(
        selected, reference_policy, query_window, pinned_probe_partial, response_row_set_hash
    )


def facility_candidates(name: object) -> tuple[str, ...]:
    if name is None or not str(name).strip():
        return ()
    segments = [segment.strip().upper() for segment in str(name).split("-")]
    first = segments[0]
    second = segments[1] if len(segments) > 1 else ""
    if "_" in first:
        candidates = (first.rsplit("_", 1)[-1], first)
    elif len(first) <= 4 and second:
        candidates = (second, first)
    else:
        candidates = (first,)
    return tuple(dict.fromkeys(candidate for candidate in candidates if candidate))


def _field(row: dict[str, Any], *names: str) -> Any:
    for name in names:
        if row.get(name) is not None:
            return row[name]
    return None


def _prefix_is_stable_through(
    edge_row: dict[str, Any],
    registry_history: tuple[dict[str, Any], ...] | list[dict[str, Any]],
    site_code: str,
    incident_start_utc: datetime,
    reference_as_of_utc: datetime,
) -> bool:
    incident_ns = int(incident_start_utc.timestamp() * 1_000_000_000)
    reference_ns = int(reference_as_of_utc.timestamp() * 1_000_000_000)
    logical_id = str(_field(edge_row, "logical_id", "logicalId", "edge_key_material") or "").strip()
    versions = [
        row for row in registry_history
        if str(_field(row, "logical_id", "logicalId") or "").strip() == logical_id
    ]
    versions.append(edge_row)
    coverage_end = reference_ns + 1
    intervals = []
    for row in versions:
        valid_from = parse_utc_datetime(_field(row, "valid_from", "edge_valid_from"))
        valid_to = parse_utc_datetime(_field(row, "valid_to", "edge_valid_to"))
        edge_name = _field(row, "edge_name", "edge_registry_name", "Name", "name")
        if valid_from is None:
            continue
        start = max(int(valid_from.timestamp() * 1_000_000_000), incident_ns)
        end = min(
            int(valid_to.timestamp() * 1_000_000_000) if valid_to is not None else coverage_end,
            coverage_end,
        )
        if start < end:
            if not facility_candidates(edge_name) or facility_candidates(edge_name)[0] != site_code:
                return False
            intervals.append((start, end))
    cursor = incident_ns
    for start, end in sorted(intervals):
        if start > cursor:
            return False
        cursor = max(cursor, end)
        if cursor >= coverage_end:
            return True
    return False


def resolve_edge_site(
    source_row: dict[str, Any],
    *,
    site_reference: SiteReferenceSnapshot,
    registry_history: tuple[dict[str, Any], ...] | list[dict[str, Any]],
    incident_start_utc: datetime,
) -> SiteResolution:
    """Resolve D7 in priority order; future Sites candidates need a stable edge-name prefix."""
    candidates = [
        normalize_site_code(_field(source_row, "edge_site_candidate1", "candidate1")),
        normalize_site_code(_field(source_row, "edge_site_candidate2", "candidate2")),
    ]
    if not any(candidates):
        candidates = list(facility_candidates(_field(source_row, "edge_name", "edge_registry_name", "Name", "name")))
    candidates = list(dict.fromkeys(code for code in candidates if code))
    unstable_prefix = False
    for code in candidates:
        reference = site_reference.rows_by_site_code.get(code)
        if reference is None:
            continue
        if (
            site_reference.reference_policy == REFERENCE_POLICY_EARLIEST_POST_INCIDENT
            and not _prefix_is_stable_through(
                source_row,
                registry_history,
                code,
                incident_start_utc,
                reference.valid_from_utc,
            )
        ):
            unstable_prefix = True
            continue
        return SiteResolution(
            code,
            reference.valid_from_utc,
            site_reference.reference_policy,
            "sites_site_code",
            None,
        )

    scout_match = normalize_site_code(_field(source_row, "edge_scout_site_match", "scout_name_match"))
    if scout_match:
        return SiteResolution(
            scout_match,
            parse_utc_datetime(_field(source_row, "edge_scout_site_valid_from", "scout_site_valid_from")),
            REFERENCE_POLICY_AS_OF,
            "scout_site_code",
            None,
        )

    raw_site_code = normalize_site_code(_field(source_row, "edge_raw_site_code", "raw_site_code"))
    if raw_site_code and raw_site_code not in {"EXAMPLE_ORG", "ENTERPRISE"}:
        reference = site_reference.rows_by_site_code.get(raw_site_code)
        if reference is not None:
            if (
                site_reference.reference_policy == REFERENCE_POLICY_EARLIEST_POST_INCIDENT
                and not _prefix_is_stable_through(
                    source_row,
                    registry_history,
                    raw_site_code,
                    incident_start_utc,
                    reference.valid_from_utc,
                )
            ):
                unstable_prefix = True
            else:
                return SiteResolution(
                    raw_site_code,
                    reference.valid_from_utc,
                    site_reference.reference_policy,
                    "guarded_site_code",
                    None,
                )

    reason = UNRESOLVED_UNSTABLE_PREFIX if unstable_prefix else UNRESOLVED_NO_SITE_ROW
    return SiteResolution(None, None, site_reference.reference_policy, "unresolved", reason)


def state_prefix_for_site(site_code: object) -> str:
    prefix = normalize_site_code(site_code)[:2]
    return prefix if prefix in _STATE_PREFIXES else "UNK"


__all__ = (
    "REFERENCE_POLICY_AS_OF",
    "REFERENCE_POLICY_EARLIEST_POST_INCIDENT",
    "UNRESOLVED_NO_SITE_ROW",
    "UNRESOLVED_UNSTABLE_PREFIX",
    "SiteReferenceRow",
    "SiteReferenceSnapshot",
    "SiteResolution",
    "build_site_reference_snapshot",
    "edge_registry_history_window",
    "facility_candidates",
    "format_reference_as_of",
    "normalize_site_code",
    "parse_utc_datetime",
    "resolve_edge_site",
    "state_prefix_for_site",
)
