from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Iterator, Protocol, Sequence
from urllib.parse import urlparse

from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.feature_manifest import FEATURE_MANIFEST_VERSION, REPLAY_MODES
from observe_ingest.feature_site_resolution import parse_utc_datetime
from observe_ingest.hashing import build_feature_row_set_hash
from observe_ingest.scope import PATH_ID_EXPRESSION, PATH_METRIC_FILTER, validate_filter_only_opal, validate_route_opal
from observe_ingest.types import Manifest, Window

_ALLOWED_HOST_SUFFIX = ".observeinc.com"
READ_ONLY_EXPORT_PATH = "/v1/meta/export/query"
MAX_WINDOW_SPLIT_DEPTH = 8
MAX_RETRIES = 5
MAX_REQUEST_TIMEOUT_SECONDS = 180.0
MAX_RETRY_AFTER_SECONDS = 60.0


def _load_feature_manifest(profile: str, bau_day: int | None):
    from observe_ingest.feature_manifest import load_feature_manifest

    if profile == FEATURE_MANIFEST_VERSION and bau_day is None:
        return load_feature_manifest()
    return load_feature_manifest(profile, bau_day=bau_day)


def validate_tenant_url(url: str) -> str:
    parsed = urlparse(url)
    if parsed.scheme != "https":
        raise ValueError(f"Observe base_url must use https, got scheme={parsed.scheme!r}")
    host = parsed.hostname or ""
    if not host.endswith(_ALLOWED_HOST_SUFFIX):
        raise ValueError(f"Observe base_url host must end with {_ALLOWED_HOST_SUFFIX!r}, got {host!r}")
    if parsed.path.strip("/") or parsed.query or parsed.fragment:
        raise ValueError("Observe base_url must be the tenant base URL, no path/query/fragment")
    return f"https://{host}"


@dataclass(frozen=True)
class DatasetProbe:
    rows_observed: int
    row_cap_reached: bool


class _SessionLike(Protocol):
    def post(
        self,
        url: str,
        *,
        params: dict[str, Any],
        json: dict[str, Any],
        headers: dict[str, str],
        timeout: tuple[float, float],
        allow_redirects: bool = True,
        stream: bool = False,
    ) -> Any: ...

    def get(
        self,
        url: str,
        *,
        params: dict[str, Any],
        headers: dict[str, str],
        timeout: tuple[float, float],
        allow_redirects: bool = True,
        stream: bool = False,
    ) -> Any: ...


class ObserveClient:
    def __init__(
        self,
        session: _SessionLike,
        sleep: Callable[[float], None],
        base_url: str,
        customer_id: str,
        token: str,
        max_retries: int = 5,
        default_backoff_seconds: float = 1.0,
        connect_timeout: float = 5.0,
        read_timeout: float = 30.0,
        row_count: int = 100000,
        path: str = READ_ONLY_EXPORT_PATH,
        max_window_split_depth: int = 8,
        minimum_split_window_seconds: float = 1.0,
    ) -> None:
        if type(row_count) is not int or row_count < 1:
            raise ValueError("row_count must be a positive integer")
        if type(max_retries) is not int or not 0 <= max_retries <= MAX_RETRIES:
            raise ValueError(f"max_retries must be between zero and {MAX_RETRIES}")
        for timeout in (connect_timeout, read_timeout):
            if (
                type(timeout) not in {int, float}
                or timeout <= 0
                or not math.isfinite(timeout)
                or timeout > MAX_REQUEST_TIMEOUT_SECONDS
            ):
                raise ValueError(f"request timeouts must be positive finite values up to {MAX_REQUEST_TIMEOUT_SECONDS}")
        if (
            type(default_backoff_seconds) not in {int, float}
            or default_backoff_seconds < 0
            or not math.isfinite(default_backoff_seconds)
            or default_backoff_seconds > MAX_RETRY_AFTER_SECONDS
        ):
            raise ValueError(f"default_backoff_seconds must be finite and at most {MAX_RETRY_AFTER_SECONDS}")
        if path != READ_ONLY_EXPORT_PATH:
            raise ValueError("ObserveClient supports only the read-only export endpoint")
        if type(max_window_split_depth) is not int or not 0 <= max_window_split_depth <= MAX_WINDOW_SPLIT_DEPTH:
            raise ValueError(f"max_window_split_depth must be between zero and {MAX_WINDOW_SPLIT_DEPTH}")
        if (
            type(minimum_split_window_seconds) not in {int, float}
            or minimum_split_window_seconds <= 0
            or not math.isfinite(minimum_split_window_seconds)
        ):
            raise ValueError("minimum_split_window_seconds must be a finite positive number")
        self._session = session
        self._sleep = sleep
        self._base_url = validate_tenant_url(base_url)
        self._configured_base_url = base_url
        self._customer_id = customer_id
        self._token = token
        self._max_retries = max_retries
        self._default_backoff = default_backoff_seconds
        self._connect_timeout = connect_timeout
        self._read_timeout = read_timeout
        self._row_count = row_count
        self._path = path
        self._max_window_split_depth = max_window_split_depth
        self._minimum_split_window_seconds = minimum_split_window_seconds
        self._request_started: Callable[[], None] | None = None

    def _headers(self) -> dict[str, str]:
        token = self._token.strip()
        credential = token if " " in token else f"{self._customer_id} {token}"
        return {
            "Authorization": f"Bearer {credential}",
            "Content-Type": "application/json",
            "Accept": "application/x-ndjson",
        }

    def query_dataset(
        self,
        dataset_id: str,
        window: Window,
        opal: str = "",
        *,
        manifest: Manifest | None = None,
        paginated: bool = False,
        row_count: int | None = None,
        page_size: int | None = None,
        expected_source_count: int | None = None,
        deadline_seconds: float = 120.0,
        max_http_requests: int = 100,
    ) -> Iterator[tuple[int, str | None, list[str]]]:
        if type(paginated) is not bool:
            raise ValueError("paginated must be a boolean")
        if manifest is None:
            opal = validate_filter_only_opal(opal)
        else:
            opal = validate_route_opal(
                opal,
                scope_kind=manifest.scope_kind,
                approved_filter=manifest.approved_filter,
                approved_fields=manifest.approved_fields,
                approved_opal_sha256=manifest.approved_opal_sha256,
            )
        if paginated:
            from observe_ingest.paginated_export import query_paginated

            yield from query_paginated(
                self, dataset_id, window, opal,
                row_count=row_count, page_size=page_size,
                expected_source_count=expected_source_count,
                deadline_seconds=deadline_seconds, max_http_requests=max_http_requests,
            )
            return
        if row_count is not None or page_size is not None or expected_source_count is not None:
            raise ValueError("pagination options require paginated=True")
        aggregate = manifest is not None and manifest.scope_kind == "approved_reference_aggregate"
        pending: list[tuple[Window, int]] = [(window, 0)]
        page_index = 0
        while pending:
            request_window, split_depth = pending.pop(0)
            lines = self._export_lines(dataset_id, request_window, opal, self._row_count)
            if len(lines) >= self._row_count:
                if aggregate:
                    raise IngestError(
                        ErrorClass.pagination, "aggregate row cap reached; window splitting is prohibited"
                    )
                split = self._split_window(request_window)
                if split is None or split_depth >= self._max_window_split_depth:
                    raise IngestError(
                        ErrorClass.pagination,
                        "export row cap reached after bounded UTC window splitting; choose a narrower request window",
                    )
                left, right = split
                pending[0:0] = [(left, split_depth + 1), (right, split_depth + 1)]
                continue
            yield page_index, None, lines
            page_index += 1

    def query_live_cohort(
        self, dataset_id: str, window: Window, manifest: Manifest,
    ) -> Iterator[tuple[int, str | None, list[str]]]:
        from observe_ingest.live_routes import get_live_route

        get_live_route(dataset_id)
        opal = validate_route_opal(
            manifest.approved_filter, scope_kind=manifest.scope_kind,
            approved_filter=manifest.approved_filter, approved_fields=manifest.approved_fields,
            approved_opal_sha256=manifest.approved_opal_sha256,
        )
        lines = self._export_lines(dataset_id, window, opal, self._row_count)
        if len(lines) >= self._row_count:
            raise IngestError(ErrorClass.pagination, "native cohort reached its bounded row limit")
        yield 0, None, lines

    def query_live_threshold_catalog(self, window: Window) -> tuple[list[dict[str, Any]], int]:
        catalog = self._export_lines(
            "41000013", window, "filter true\nstatsby source_count:count(), group_by(path_id)", 100000,
            acquisition_start=False,
        )
        if len(catalog) >= 100000:
            raise IngestError(ErrorClass.pagination, "threshold path catalog reached its bounded row limit")
        total = self._export_lines(
            "41000013", window, "filter true\nstatsby source_count:count(), group_by()", 2,
            acquisition_start=False,
        )
        if len(total) != 1:
            raise IngestError(ErrorClass.partial, "threshold catalog requires exactly one total count")
        try:
            count = json.loads(total[0])["source_count"]
            if isinstance(count, bool) or str(count) != str(int(count)) or int(count) < 0:
                raise ValueError("invalid total")
            return [json.loads(line) for line in catalog], int(count)
        except (ValueError, KeyError, TypeError) as error:
            raise IngestError(ErrorClass.partial, "threshold catalog returned invalid counts") from error

    def query_feature_route(
        self,
        route_id: str,
        window: Window,
        *,
        source_dataset_id: str | None = None,
        replay_mode: str | None = None,
        feature_manifest_version: str = FEATURE_MANIFEST_VERSION, bau_day: int | None = None,
    ) -> Iterator[tuple[int, str | None, list[str]]]:
        manifest = _load_feature_manifest(feature_manifest_version, bau_day)
        try:
            route = manifest.route(route_id)
        except KeyError:
            raise ValueError("unknown pinned feature route") from None
        if window != route.request_window:
            raise ValueError("requested window does not match the pinned request window")
        if replay_mode is not None and replay_mode not in route.replay_modes:
            raise ValueError("replay mode is not enabled for the pinned feature route")
        actual_digest = hashlib.sha256(route.opal_text.encode("utf-8")).hexdigest()
        if actual_digest != route.opal_sha256:
            raise ValueError("pinned OPAL SHA-256 mismatch")
        if route.source_execution_mode == "per_source":
            if source_dataset_id is None:
                raise ValueError("per-source route requires one pinned source dataset")
            selected = [source for source in route.source_inputs if source.dataset_id == source_dataset_id]
            if len(selected) != 1:
                raise ValueError("source dataset is not part of the pinned route")
            sources = [*selected, *route.supporting_inputs]
        else:
            if source_dataset_id is not None:
                raise ValueError("combined route must use its pinned inputs")
            sources = [*route.source_inputs, *route.supporting_inputs]
        input_names = [source.input_name for source in sources]
        if len(input_names) != len(set(input_names)):
            raise ValueError("pinned feature route has duplicate input names")
        for input_name in input_names:
            if f"@{input_name} {{" not in route.opal_text:
                raise ValueError("feature input binding is not referenced by pinned OPAL")
        bindings = [(source.input_name, source.dataset_id) for source in sources]
        if replay_mode is not None and route.feature_name == "wireless_site_5m" and replay_mode != "as_of_event":
            raise ValueError("wireless features are only available in as_of_event mode")
        if route.source_execution_mode == "per_source" and source_dataset_id is None:
            raise ValueError("per-source route requires one pinned source dataset")
        selected_opal = route.opal_text
        yield from self._query_input_datasets(bindings, window, selected_opal)

    def query_feature_site_reference_snapshot(
        self, route_id: str, window: Window,
        *, feature_manifest_version: str = FEATURE_MANIFEST_VERSION, bau_day: int | None = None,
    ):
        from observe_ingest.feature_site_resolution import (
            REFERENCE_POLICY_AS_OF,
            build_site_reference_snapshot,
        )

        manifest = _load_feature_manifest(feature_manifest_version, bau_day)
        try:
            route = manifest.route(route_id)
        except KeyError:
            raise ValueError("unknown pinned feature route") from None
        if window != route.request_window:
            raise ValueError("requested window does not match the pinned request window")
        reference = route.site_reference
        if reference is None:
            raise ValueError("feature route has no pinned Sites reference")
        if hashlib.sha256(reference.site_opal_text.encode("utf-8")).hexdigest() != reference.site_opal_sha256:
            raise ValueError("pinned Sites reference OPAL SHA-256 mismatch")

        def fetch(query_window: Window) -> tuple[list[dict[str, Any]], bool, str]:
            partial = False
            try:
                lines = self._query_input_datasets(
                    [(reference.site_source.input_name, reference.site_source.dataset_id)],
                    query_window,
                    reference.site_opal_text,
                )
                raw_lines = [line for _, _, page in lines for line in page]
            except IngestError as error:
                if error.error_class is ErrorClass.partial and "HTTP 206" in error.message:
                    partial = True
                    raw_lines = []
                else:
                    raise
            rows = []
            for line in raw_lines:
                try:
                    row = json.loads(line)
                except json.JSONDecodeError as error:
                    raise IngestError(ErrorClass.partial, "Sites reference contains invalid JSON") from error
                if not isinstance(row, dict):
                    raise IngestError(ErrorClass.partial, "Sites reference contains a non-object row")
                rows.append(row)
            row_hash = build_feature_row_set_hash(rows)
            return rows, partial, row_hash

        pinned_rows, pinned_partial, pinned_hash = fetch(window)
        if pinned_rows:
            pinned_snapshot = build_site_reference_snapshot(
                pinned_rows,
                reference_policy=REFERENCE_POLICY_AS_OF,
                incident_start_utc=route.request_window.start,
                query_window=window,
                pinned_probe_partial=pinned_partial,
                response_row_set_hash=pinned_hash,
            )
            if pinned_snapshot.rows_by_site_code:
                return pinned_snapshot
        later_rows, _, later_hash = fetch(reference.fallback_search_window)
        if not later_rows:
            raise IngestError(ErrorClass.partial, "no complete post-incident Sites history was available")
        snapshot = build_site_reference_snapshot(
            later_rows,
            reference_policy=reference.reference_policy,
            incident_start_utc=route.request_window.start,
            query_window=reference.fallback_search_window,
            pinned_probe_partial=pinned_partial,
            response_row_set_hash=later_hash,
        )
        if not snapshot.rows_by_site_code:
            raise IngestError(ErrorClass.partial, "post-incident Sites history has no eligible per-site rows")
        return snapshot

    def query_feature_edge_registry_history(
        self,
        route_id: str,
        window: Window,
        site_reference_snapshot: Any,
        *, feature_manifest_version: str = FEATURE_MANIFEST_VERSION, bau_day: int | None = None,
    ) -> list[dict[str, Any]]:
        from observe_ingest.feature_site_resolution import edge_registry_history_window

        manifest = _load_feature_manifest(feature_manifest_version, bau_day)
        try:
            route = manifest.route(route_id)
        except KeyError:
            raise ValueError("unknown pinned feature route") from None
        if window != route.request_window:
            raise ValueError("requested window does not match the pinned request window")
        reference = route.site_reference
        if reference is None:
            raise ValueError("feature route has no pinned Sites reference")
        if hashlib.sha256(reference.history_opal_text.encode("utf-8")).hexdigest() != reference.history_opal_sha256:
            raise ValueError("pinned edge history OPAL SHA-256 mismatch")
        try:
            history_window = edge_registry_history_window(route.request_window.start, site_reference_snapshot)
        except ValueError as error:
            raise IngestError(ErrorClass.partial, "Sites reference snapshot is empty") from error
        lines = self._query_input_datasets(
            [(reference.history_source.input_name, reference.history_source.dataset_id)],
            history_window,
            reference.history_opal_text,
        )
        rows = []
        for _, _, page in lines:
            for line in page:
                try:
                    row = json.loads(line)
                except json.JSONDecodeError as error:
                    raise IngestError(ErrorClass.partial, "edge registry history contains invalid JSON") from error
                if not isinstance(row, dict):
                    raise IngestError(ErrorClass.partial, "edge registry history contains a non-object row")
                rows.append(row)
        return rows

    def query_feature_route_rows(
        self,
        route_id: str,
        window: Window,
        *,
        source_dataset_id: str | None = None,
        replay_mode: str | None = None,
        site_reference_snapshot: Any = None,
        registry_history: list[dict[str, Any]] | None = None,
        feature_manifest_version: str = FEATURE_MANIFEST_VERSION, bau_day: int | None = None,
    ) -> Iterator[tuple[int, str | None, list[str]]]:
        from observe_ingest.feature_rows import sanitize_feature_row

        manifest = _load_feature_manifest(feature_manifest_version, bau_day)
        try:
            route = manifest.route(route_id)
        except KeyError:
            raise ValueError("unknown pinned feature route") from None
        if window != route.request_window:
            raise ValueError("requested window does not match the pinned request window")
        if replay_mode is not None and replay_mode not in route.replay_modes:
            raise ValueError("replay mode is not enabled for the pinned feature route")
        site_reference = site_reference_snapshot
        selected_registry_history = registry_history
        if (
            site_reference is not None
            and site_reference.reference_policy == "earliest_available_post_incident"
            and selected_registry_history is None
        ):
            raise ValueError("earliest post-incident Sites policy requires registry history")
        if route.site_reference is not None and site_reference is None:
            site_reference = self.query_feature_site_reference_snapshot(
                route_id, window, feature_manifest_version=feature_manifest_version, bau_day=bau_day,
            )
        if (
            route.site_reference is not None
            and site_reference is not None
            and site_reference.reference_policy == "earliest_available_post_incident"
            and selected_registry_history is None
        ):
            selected_registry_history = self.query_feature_edge_registry_history(
                route_id, window, site_reference,
                feature_manifest_version=feature_manifest_version, bau_day=bau_day,
            )

        if selected_registry_history is None:
            selected_registry_history = []

        for page_index, cursor, lines in self.query_feature_route(
            route_id,
            window,
            source_dataset_id=source_dataset_id,
            replay_mode=replay_mode,
            feature_manifest_version=feature_manifest_version, bau_day=bau_day,
        ):
            clean_lines = []
            for line in lines:
                try:
                    row = json.loads(line)
                except json.JSONDecodeError as error:
                    raise IngestError(ErrorClass.partial, "feature route response contains invalid JSON") from error
                if not isinstance(row, dict):
                    raise IngestError(ErrorClass.partial, "feature route response contains a non-object row")
                if row.get("replay_mode") not in REPLAY_MODES:
                    raise IngestError(ErrorClass.partial, "feature export contains an unknown replay mode")
                try:
                    bucket_start = parse_utc_datetime(row.get("bucket_start_utc"))
                    bucket_end = parse_utc_datetime(row.get("bucket_end_utc"))
                except (TypeError, ValueError, OverflowError) as error:
                    raise IngestError(
                        ErrorClass.partial, "feature export contains an invalid bucket timestamp"
                    ) from error
                if bucket_start is None or bucket_end is None:
                    raise IngestError(ErrorClass.partial, "feature row has missing bucket timestamps")
                if bucket_start >= bucket_end or (bucket_end - bucket_start).total_seconds() != 300:
                    raise IngestError(ErrorClass.partial, "feature bucket interval must be five minutes")
                if bucket_start.timestamp() % 300 != 0 or bucket_end.timestamp() % 300 != 0:
                    raise IngestError(ErrorClass.partial, "feature bucket interval is not aligned to the UTC grid")
                if bucket_start < route.request_window.start or bucket_end > route.request_window.end:
                    raise IngestError(ErrorClass.partial, "feature export row is outside its pinned request window")
                clean_row = sanitize_feature_row(
                    route.feature_name,
                    row,
                    approved_fields=route.output_fields,
                    site_reference=site_reference,
                    registry_history=selected_registry_history,
                    incident_start_utc=route.request_window.start if site_reference is not None else None,
                )
                clean_lines.append(json.dumps(clean_row, separators=(",", ":")))
            yield page_index, cursor, clean_lines

    def _query_input_datasets(
        self,
        inputs: Sequence[tuple[str, str]],
        window: Window,
        opal: str,
    ) -> Iterator[tuple[int, str | None, list[str]]]:
        if not isinstance(inputs, (list, tuple)) or not inputs:
            raise ValueError("multi-input query requires at least one input")
        if not isinstance(opal, str) or not opal.strip():
            raise ValueError("multi-input query requires a pinned OPAL pipeline")
        normalized: list[tuple[str, str]] = []
        names: set[str] = set()
        for binding in inputs:
            if not isinstance(binding, (list, tuple)) or len(binding) != 2:
                raise ValueError("multi-input query bindings must be (input_name, dataset_id) pairs")
            input_name, dataset_id = binding
            if not isinstance(input_name, str) or not input_name.isidentifier():
                raise ValueError("multi-input query input names must be safe identifiers")
            if input_name in names:
                raise ValueError("multi-input query requires unique input names")
            if not isinstance(dataset_id, str) or not dataset_id.isdigit():
                raise ValueError("multi-input query dataset ids must be numeric strings")
            names.add(input_name)
            normalized.append((input_name, dataset_id))
        lines = self._export_lines_for_inputs(normalized, window, opal, self._row_count)
        if len(lines) >= self._row_count:
            raise IngestError(
                ErrorClass.pagination,
                "multi-source export row cap reached; pinned-window splitting is prohibited",
            )
        yield 0, None, lines

    def probe_dataset(self, dataset_id: str, window: Window, max_rows: int = 1000) -> DatasetProbe:
        if type(max_rows) is not int or max_rows < 1:
            raise ValueError("max_rows must be a positive integer")
        lines = self._export_lines(dataset_id, window, "", max_rows)
        for line in lines:
            try:
                row = json.loads(line)
            except (ValueError, TypeError) as error:
                raise IngestError(ErrorClass.partial, "health-check response contains invalid JSON") from error
            if not isinstance(row, dict):
                raise IngestError(ErrorClass.partial, "health-check response contains a non-object row")
        capped = len(lines) >= max_rows
        return DatasetProbe(rows_observed=min(len(lines), max_rows), row_cap_reached=capped)

    def query_metric_names(
        self,
        dataset_id: str,
        window: Window,
        scope_filter: str,
        max_metric_names: int = 100000,
    ) -> list[str]:
        filter_text = validate_filter_only_opal(scope_filter)
        if not filter_text:
            raise ValueError("metric catalog requires a site-scoped filter")
        if type(max_metric_names) is not int or max_metric_names < 1:
            raise ValueError("max_metric_names must be a positive integer")
        aggregate_pipeline = f"{filter_text}\nstatsby group_by(metric)"
        lines = self._export_lines(dataset_id, window, aggregate_pipeline, max_metric_names, acquisition_start=False)
        if len(lines) >= max_metric_names:
            raise IngestError(ErrorClass.pagination, "metric catalog reached its bounded row limit")
        metrics: set[str] = set()
        for line in lines:
            try:
                row = json.loads(line)
            except (ValueError, TypeError) as error:
                raise IngestError(ErrorClass.partial, "metric catalog response contains invalid JSON") from error
            if not isinstance(row, dict) or not isinstance(row.get("metric"), str) or not row["metric"]:
                raise IngestError(ErrorClass.partial, "metric catalog response has an invalid metric field")
            metrics.add(row["metric"])
        return sorted(metrics)

    def query_path_ids(
        self,
        dataset_id: str,
        window: Window,
        scope_filter: str,
        max_path_ids: int = 100000,
    ) -> list[str]:
        filter_text = validate_filter_only_opal(scope_filter)
        if not filter_text:
            raise ValueError("path catalog requires a site-scoped filter")
        if type(max_path_ids) is not int or max_path_ids < 1:
            raise ValueError("max_path_ids must be a positive integer")
        aggregate_pipeline = (
            f"{filter_text}\n{PATH_METRIC_FILTER}\nmake_col path_id: {PATH_ID_EXPRESSION}\nstatsby group_by(path_id)"
        )
        lines = self._export_lines(dataset_id, window, aggregate_pipeline, max_path_ids, acquisition_start=False)
        if len(lines) >= max_path_ids:
            raise IngestError(ErrorClass.pagination, "path catalog reached its bounded row limit")
        path_ids: set[str] = set()
        for line in lines:
            try:
                row = json.loads(line)
            except (ValueError, TypeError) as error:
                raise IngestError(ErrorClass.partial, "path catalog response contains invalid JSON") from error
            if not isinstance(row, dict) or not isinstance(row.get("path_id"), str) or not row["path_id"]:
                raise IngestError(ErrorClass.partial, "path catalog response has an invalid path_id field")
            path_ids.add(row["path_id"])
        if not path_ids:
            raise IngestError(ErrorClass.partial, "path catalog is empty")
        return sorted(path_ids)

    def _export_lines(
        self, dataset_id: str, window: Window, opal: str, row_count: int, *, acquisition_start: bool = True,
    ) -> list[str]:
        return self._export_lines_for_inputs(
            [("src", dataset_id)], window, opal, row_count, acquisition_start=acquisition_start,
        )

    def _export_lines_for_inputs(
        self,
        inputs: Sequence[tuple[str, str]],
        window: Window,
        opal: str,
        row_count: int,
        *,
        acquisition_start: bool = True,
    ) -> list[str]:
        params = {
            "startTime": window.start.isoformat().replace("+00:00", "Z"),
            "endTime": window.end.isoformat().replace("+00:00", "Z"),
        }
        body = {
            "query": {
                "outputStage": "main",
                "stages": [
                    {
                        "stageID": "main",
                        "input": [
                            {"inputName": input_name, "datasetId": dataset_id}
                            for input_name, dataset_id in inputs
                        ],
                        "pipeline": opal,
                    },
                ],
            },
            "rowCount": str(row_count),
        }
        resp = self._request_with_retries(params, body, acquisition_start=acquisition_start)
        try:
            text = resp.text
        except TimeoutError as e:
            raise IngestError(ErrorClass.timeout, f"read timed out: {e}") from e
        except Exception as e:
            raise IngestError(ErrorClass.pagination, f"failed to read response: {e}") from e
        finally:
            try:
                resp.close()
            except Exception:
                pass
        return [line for line in text.splitlines() if line.strip()]

    def _split_window(self, window: Window) -> tuple[Window, Window] | None:
        duration = window.end - window.start
        minimum = timedelta(seconds=self._minimum_split_window_seconds)
        midpoint = window.start + duration / 2
        if midpoint - window.start < minimum or window.end - midpoint < minimum:
            return None
        return Window(window.start, midpoint), Window(midpoint, window.end)

    def set_request_started_callback(self, callback: Callable[[datetime], None] | None) -> None:
        if callback is not None and not callable(callback):
            raise TypeError("request start callback must be callable or None")
        self._request_started = callback

    def _request_with_retries(
        self, params: dict[str, Any], body: dict[str, Any], *, acquisition_start: bool = True,
    ) -> Any:
        attempts = 0
        while True:
            request_started_at = datetime.now(timezone.utc) if acquisition_start and self._request_started else None
            try:
                resp = self._session.post(
                    self._base_url + self._path,
                    params=params,
                    json=body,
                    headers=self._headers(),
                    timeout=(self._connect_timeout, self._read_timeout),
                )
            except TimeoutError as e:
                if request_started_at is not None:
                    try:
                        self._request_started(request_started_at)
                    except Exception:
                        pass
                raise IngestError(ErrorClass.timeout, f"request timeout: {e}") from e
            except Exception as e:
                if request_started_at is not None:
                    try:
                        self._request_started(request_started_at)
                    except Exception:
                        pass
                raise IngestError(ErrorClass.other, f"transport error: {e}") from e
            if request_started_at is not None:
                try:
                    self._request_started(request_started_at)
                except BaseException:
                    try:
                        resp.close()
                    except Exception:
                        pass
                    raise

            status = resp.status_code
            if status == 200:
                return resp
            retry_after = resp.headers.get("Retry-After")
            try:
                resp.close()
            except Exception:
                pass
            self._sleep(self._retry_delay(status, retry_after, attempts))
            attempts += 1

    def _retry_delay(self, status: int, retry_after: str | None, attempts: int) -> float:
        if status == 206:
            raise IngestError(ErrorClass.partial, "Observe returned HTTP 206 partial results")
        if status in {401, 403}:
            raise IngestError(ErrorClass.auth, "unauthorized")
        if status == 429:
            if attempts >= self._max_retries:
                raise IngestError(ErrorClass.rate_limit, f"rate limited after {attempts} retries")
            try:
                return _parse_retry_after(retry_after, self._default_backoff)
            except ValueError as error:
                raise IngestError(ErrorClass.rate_limit, "Retry-After exceeds the bounded wait policy") from error
        if 500 <= status <= 599:
            if attempts >= self._max_retries:
                raise IngestError(ErrorClass.other, f"upstream {status} after {attempts} retries")
            return self._default_backoff * (2**attempts)
        raise IngestError(ErrorClass.other, f"non-transient HTTP {status}")


def _parse_retry_after(value: str | None, default: float) -> float:
    fallback = min(max(default, 0.0), MAX_RETRY_AFTER_SECONDS)
    if value is None:
        return fallback
    v = value.strip()
    try:
        seconds = float(v)
    except ValueError:
        seconds = None
    if seconds is not None:
        if not math.isfinite(seconds):
            return fallback
        if seconds > MAX_RETRY_AFTER_SECONDS:
            raise ValueError("Retry-After exceeds the bounded wait policy")
        return max(0.0, seconds)
    try:
        dt = parsedate_to_datetime(v)
    except (TypeError, ValueError):
        return fallback
    if dt is None:
        return fallback
    delta = (dt - datetime.now(tz=dt.tzinfo)).total_seconds()
    if not math.isfinite(delta):
        return fallback
    if delta > MAX_RETRY_AFTER_SECONDS:
        raise ValueError("Retry-After exceeds the bounded wait policy")
    return max(0.0, delta)
