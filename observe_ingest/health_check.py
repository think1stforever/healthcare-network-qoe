from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import timedelta
from typing import Protocol

from observe_ingest.client import DatasetProbe
from observe_ingest.errors import IngestError
from observe_ingest.route_manifest import RouteManifest
from observe_ingest.types import Window

MAX_HEALTH_CHECK_WINDOW = timedelta(minutes=5)
MAX_HEALTH_CHECK_ROWS = 1000
LOGGER = logging.getLogger(__name__)
_SAFE_ERROR_MESSAGES = {
    "auth": "auth_failure",
    "timeout": "timeout_failure",
    "rate_limit": "rate_limit_failure",
    "pagination": "row_cap_or_pagination_failure",
    "schema_drift": "schema_validation_failure",
    "partial": "partial_response_failure",
    "other": "request_failure",
}


class DatasetProbeClient(Protocol):
    def probe_dataset(self, dataset_id: str, window: Window, max_rows: int) -> DatasetProbe: ...


@dataclass(frozen=True)
class DatasetHealth:
    dataset_id: str
    status: str
    discovered: bool
    rows_observed: int
    row_cap_reached: bool
    error_class: str | None
    error_message: str | None


@dataclass(frozen=True)
class HealthCheckReport:
    manifest_version: str
    window: Window
    status: str
    datasets: tuple[DatasetHealth, ...]


def health_check(
    *,
    client: DatasetProbeClient,
    manifest: RouteManifest,
    window: Window,
    max_rows_per_dataset: int = MAX_HEALTH_CHECK_ROWS,
) -> HealthCheckReport:
    if not isinstance(manifest, RouteManifest):
        raise TypeError("manifest must be a validated RouteManifest")
    if any(route.scope.get("kind") in {"approved_projection", "approved_reference_aggregate"}
           for route in manifest.run_routes):
        raise ValueError("health-check is disabled for approved projection and aggregate routes")
    configured_window = manifest.health_check.get("maximum_window_minutes")
    configured_rows = manifest.health_check.get("maximum_rows_per_dataset")
    if type(configured_window) is not int or not 1 <= configured_window <= 5:
        raise ValueError("manifest health-check window limit must be between one and five minutes")
    if window.end - window.start > min(MAX_HEALTH_CHECK_WINDOW, timedelta(minutes=configured_window)):
        raise ValueError("health-check window exceeds the manifest bounded-window limit")
    if type(configured_rows) is not int or not 1 <= configured_rows <= MAX_HEALTH_CHECK_ROWS:
        raise ValueError("manifest health-check row limit must be between one and 1000")
    maximum_rows = min(MAX_HEALTH_CHECK_ROWS, configured_rows)
    if type(max_rows_per_dataset) is not int or not 0 < max_rows_per_dataset <= maximum_rows:
        raise ValueError(f"max_rows_per_dataset must be between 1 and {maximum_rows}")
    results: list[DatasetHealth] = []
    for index, route in enumerate(manifest.v1_routes, start=1):
        try:
            probe = client.probe_dataset(route.dataset_id, window, max_rows_per_dataset)
        except IngestError as error:
            error_class = error.error_class.value
            result = DatasetHealth(
                dataset_id=route.dataset_id,
                status="failure",
                discovered=False,
                rows_observed=0,
                row_cap_reached=False,
                error_class=error_class,
                error_message=_SAFE_ERROR_MESSAGES[error_class],
            )
        except Exception:
            result = DatasetHealth(
                dataset_id=route.dataset_id,
                status="failure",
                discovered=False,
                rows_observed=0,
                row_cap_reached=False,
                error_class="other",
                error_message=_SAFE_ERROR_MESSAGES["other"],
            )
        else:
            if not isinstance(probe, DatasetProbe):
                raise TypeError("probe_dataset must return DatasetProbe")
            result = DatasetHealth(
                dataset_id=route.dataset_id,
                status="row_cap" if probe.row_cap_reached else "success",
                discovered=True,
                rows_observed=probe.rows_observed,
                row_cap_reached=probe.row_cap_reached,
                error_class="pagination" if probe.row_cap_reached else None,
                error_message="row_cap_reached" if probe.row_cap_reached else None,
            )
        results.append(result)
        LOGGER.info(
            "Observe health check dataset_id=%s route_index=%d route_class=%s status=%s rows=%d error_class=%s",
            route.dataset_id,
            index,
            route.route_class,
            result.status,
            result.rows_observed,
            result.error_class or "none",
        )
    if all(result.status == "success" for result in results):
        status = "success"
    elif any(result.discovered for result in results):
        status = "partial"
    else:
        status = "failure"
    return HealthCheckReport(
        manifest_version=manifest.version,
        window=window,
        status=status,
        datasets=tuple(results),
    )
