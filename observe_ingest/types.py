from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.tzinfo.utcoffset(value) != timezone.utc.utcoffset(value):
        raise ValueError(f"{name} must be timezone-aware UTC")


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        _require_utc("start", self.start)
        _require_utc("end", self.end)
        if not self.start < self.end:
            raise ValueError("start must be strictly before end")


@dataclass(frozen=True)
class Manifest:
    version: str
    route_id: str
    required_fields: list[str] = field(default_factory=list)
    baseline_schema_hash: str | None = None
    scope_version: str | None = None
    scope_kind: str = "unscoped"
    scope_hash: str | None = None
    approved_filter: str | None = None
    approved_fields: tuple[str, ...] = ()
    approved_opal_sha256: str | None = None


@dataclass
class RunRow:
    run_id: str
    manifest_version: str
    source_dataset_id: str
    incident_id: str | None
    request_window_start: datetime
    request_window_end: datetime
    started_at: datetime
    status: str
    last_watermark_before: datetime | None
    raw_manifest: dict[str, Any] | None = None
    ended_at: datetime | None = None
    pages_fetched: int = 0
    rows_landed: int = 0
    rows_skipped_duplicate: int = 0
    last_watermark_after: datetime | None = None
    error_class: str | None = None
    error_message_redacted: str | None = None
    notebook_git_sha: str | None = None
    route_id: str | None = None
    scope_hash: str | None = None
    scope_version: str | None = None
    scope_kind: str | None = None
    context_hash: str | None = None


@dataclass(frozen=True)
class LandingRow:
    run_id: str
    source_dataset_id: str
    source_dataset_label: str | None
    landing_key: str
    source_event_time: datetime | None
    source_event_time_status: str
    retrieval_time: datetime
    request_window_start: datetime
    request_window_end: datetime
    page_index: int
    cursor: str | None
    payload_hash: str
    schema_hash: str
    manifest_version: str
    route_id: str
    raw_payload: dict[str, Any]
    incident_id: str | None = None
    scope_hash: str | None = None
    scope_version: str | None = None
    scope_kind: str = "unscoped"
    context_hash: str | None = None


@dataclass(frozen=True)
class RunResult:
    run_id: str
    status: str
    pages_fetched: int
    rows_landed: int
    rows_skipped_duplicate: int
    last_watermark_before: datetime | None
    last_watermark_after: datetime | None
    error_class: str | None
    error_message_redacted: str | None
