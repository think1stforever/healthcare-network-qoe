from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import requests  # noqa: TID251
from urllib3.exceptions import ReadTimeoutError

from observe_ingest.alerts import DEFAULT_THRESHOLD_S, check_slow_runs
from observe_ingest.client import ObserveClient, validate_tenant_url
from observe_ingest.errors import IngestError
from observe_ingest.feature_lineage import build_feature_source_identities, build_feature_source_lineage_rows
from observe_ingest.feature_manifest import (
    BAU_FEATURE_MANIFEST_VERSION,
    FEATURE_MANIFEST_VERSION,
    REPLAY_MODES,
    FeatureRoute,
    load_feature_manifest,
)
from observe_ingest.feature_site_resolution import parse_utc_datetime
from observe_ingest.hashing import (
    build_context_hash,
    build_feature_context_hash,
    build_feature_materialization_id,
    build_feature_row_set_hash,
    build_feature_scope_hash,
    feature_source_dataset_ids,
)
from observe_ingest.health_check import HealthCheckReport, health_check
from observe_ingest.live_feature_notebook import (
    FeatureScopeDrift,
    parse_live_feature_config,
    run_live_feature_routes,
)
from observe_ingest.live_notebook import (
    LiveBatchConfig,
    load_live_config_json,
    parse_live_config,
    run_live_mode,
    run_live_routes,
    summarize_cycle,
)
from observe_ingest.live_target import OBSERVE_TENANT_ID, validate_snowflake_context
from observe_ingest.manifest import load_manifest
from observe_ingest.pipeline import LANDING_SCHEMA, RUN_TABLE, run
from observe_ingest.route_manifest import E2E_EDGE_PREFIXES, RouteEntry, RouteManifest, load_route_manifest
from observe_ingest.run_id import new_run_id
from observe_ingest.runtime_metrics import (
    MAX_METRICS_BYTES,
    RuntimeMetrics,
    TimedCursor,
    TimedResponse,
    TimedSqlExecutor,
)
from observe_ingest.scope import (
    build_metric_filter,
    build_path_filter,
    predicate_hash,
    validate_route_opal,
)
from observe_ingest.snowflake_sql import (
    FEATURE_COMMON_COLUMNS,
    FEATURE_LINEAGE_COLUMNS,
    build_feature_batch_merge,
    build_feature_lineage_merge,
    build_feature_materialization_merge,
    build_feature_row_set_verification_query,
    build_feature_stage_create,
    build_feature_stage_drop,
    build_feature_stage_insert,
    build_ingest_run_insert,
    build_ingest_run_update,
)
from observe_ingest.types import Window

APPROVED_OBSERVE_BASE_URL = f"https://{OBSERVE_TENANT_ID}.observeinc.com"
APPROVED_OBSERVE_CUSTOMER_ID = OBSERVE_TENANT_ID
# Full-fleet and multi-day feature exports can take longer than the client's 30 s default to answer (decision 132).
FEATURE_READ_TIMEOUT_SECONDS = 180.0


def _execute_notebook_params(argv: list[str]) -> dict[str, str]:
    aliases = {
        "route": "DATASET_ID",
        "route_id": "ROUTE_ID",
        "start": "WINDOW_START_UTC",
        "end": "WINDOW_END_UTC",
        "reference_end": "REFERENCE_WINDOW_END_UTC",
        "incident": "INCIDENT_ID",
        "manifest": "MANIFEST_VERSION",
        "opal": "OPAL_PIPELINE",
        "health_check_only": "HEALTH_CHECK_ONLY",
        "health_check_row_count": "HEALTH_CHECK_ROW_COUNT",
        "row_count": "ROW_COUNT",
        "mode": "INGEST_MODE",
        "feature_route": "FEATURE_ROUTE_ID",
        "replay_mode": "REPLAY_MODE",
        "source_dataset_id": "FEATURE_SOURCE_DATASET_ID",
        "runtime_metrics": "RUNTIME_METRICS",
        "runtime_metrics_id": "RUNTIME_METRICS_ID",
        "live_route_id": "LIVE_ROUTE_ID",
        "live_run_kind": "LIVE_RUN_KIND",
        "live_scheduled_at_utc": "LIVE_SCHEDULED_AT_UTC",
    }
    parameters = {}
    for argument in argv:
        key, separator, value = argument.partition("=")
        if not separator:
            continue
        target = aliases.get(key.lower(), key.upper())
        if target in {
            "DATASET_ID",
            "WINDOW_START_UTC",
            "WINDOW_END_UTC",
            "INCIDENT_ID",
            "OPAL_PIPELINE",
            "HEALTH_CHECK_ONLY",
            "HEALTH_CHECK_ROW_COUNT",
            "ROW_COUNT",
            "MANIFEST_VERSION",
            "REFERENCE_WINDOW_END_UTC",
            "RUN_ID",
            "ROUTE_ID",
            "ALERT_THRESHOLD_S",
            "ALERT_SINCE_UTC",
            "ALERT_EMAIL_ENABLED",
            "ALERT_EMAIL_INTEGRATION",
            "ALERT_EMAIL_RECIPIENT",
            "INGEST_MODE",
            "FEATURE_ROUTE_ID",
            "REPLAY_MODE",
            "FEATURE_SOURCE_DATASET_ID",
            "FEATURE_MANIFEST",
            "BAU_DAY",
            "LIVE_CONFIG",
            "LIVE_CONFIG_ID",
            "LIVE_ROUTE_ID",
            "LIVE_RUN_KIND",
            "LIVE_SCHEDULED_AT_UTC",
            "RUNTIME_METRICS",
            "RUNTIME_METRICS_ID",
        }:
            parameters[target] = value
    return parameters


def _get_params() -> dict[str, Any]:
    session = None
    try:
        from snowflake.snowpark.context import get_active_session  # noqa: TID251

        session = get_active_session()
    except Exception:
        session = None
    argument_params = _execute_notebook_params(sys.argv)

    def _p(key: str, default: str | None = None) -> str | None:
        value: str | None = argument_params.get(key)
        if value is None and session is not None:
            try:
                row = session.sql("SELECT getvariable(?)", params=[key]).collect()
                if row and row[0][0] is not None:
                    value = str(row[0][0])
            except Exception:
                value = None
        if value is None:
            value = os.environ.get(key, default)
        return value

    if str(argument_params.get("INGEST_MODE") or "").strip().lower() == "live":
        return {
            "session": session,
            "params": {
                "INGEST_MODE": argument_params["INGEST_MODE"],
                "RUN_ID": argument_params.get("RUN_ID"),
                "RUNTIME_METRICS": argument_params.get("RUNTIME_METRICS", "false"),
                "RUNTIME_METRICS_ID": argument_params.get("RUNTIME_METRICS_ID"),
                "HEALTH_CHECK_ONLY": _p("HEALTH_CHECK_ONLY", "false"),
                "OBSERVE_BASE_URL": _p("OBSERVE_BASE_URL", APPROVED_OBSERVE_BASE_URL),
                "OBSERVE_CUSTOMER_ID": _p("OBSERVE_CUSTOMER_ID", APPROVED_OBSERVE_CUSTOMER_ID),
                "OPAL_PIPELINE": _p("OPAL_PIPELINE", ""),
                "INCIDENT_ID": _p("INCIDENT_ID"),
                "FEATURE_ROUTE_ID": _p("FEATURE_ROUTE_ID"),
                "LIVE_CONFIG": _p("LIVE_CONFIG"),
                "LIVE_CONFIG_ID": _p("LIVE_CONFIG_ID"),
                "LIVE_ROUTE_ID": argument_params.get("LIVE_ROUTE_ID"),
                "LIVE_RUN_KIND": argument_params.get("LIVE_RUN_KIND"),
                "LIVE_SCHEDULED_AT_UTC": argument_params.get("LIVE_SCHEDULED_AT_UTC"),
            },
        }

    resolved = {
        "DATASET_ID": _p("DATASET_ID"),
        "ROUTE_ID": _p("ROUTE_ID"),
        "RUN_ID": argument_params.get("RUN_ID"),
        "WINDOW_START_UTC": _p("WINDOW_START_UTC"),
        "WINDOW_END_UTC": _p("WINDOW_END_UTC"),
        "REFERENCE_WINDOW_END_UTC": _p("REFERENCE_WINDOW_END_UTC"),
        "INCIDENT_ID": _p("INCIDENT_ID"),
        "OPAL_PIPELINE": _p("OPAL_PIPELINE", ""),
        "HEALTH_CHECK_ONLY": _p("HEALTH_CHECK_ONLY", "false"),
        "HEALTH_CHECK_ROW_COUNT": _p("HEALTH_CHECK_ROW_COUNT", "1000"),
        "ROW_COUNT": _p("ROW_COUNT", "100000"),
        "MANIFEST_VERSION": _p("MANIFEST_VERSION", "qoe-v1.0.0"),
        "OBSERVE_BASE_URL": _p("OBSERVE_BASE_URL", APPROVED_OBSERVE_BASE_URL),
        "OBSERVE_CUSTOMER_ID": _p("OBSERVE_CUSTOMER_ID", APPROVED_OBSERVE_CUSTOMER_ID),
        "ALERT_THRESHOLD_S": _p("ALERT_THRESHOLD_S", str(DEFAULT_THRESHOLD_S)),
        "ALERT_SINCE_UTC": _p("ALERT_SINCE_UTC", ""),
        "ALERT_EMAIL_ENABLED": _p("ALERT_EMAIL_ENABLED", "false"),
        "ALERT_EMAIL_INTEGRATION": _p("ALERT_EMAIL_INTEGRATION", "OPS_EMAIL_INT"),
        "ALERT_EMAIL_RECIPIENT": _p("ALERT_EMAIL_RECIPIENT", ""),
        "INGEST_MODE": _p("INGEST_MODE", "raw"),
        "FEATURE_ROUTE_ID": _p("FEATURE_ROUTE_ID"),
        "REPLAY_MODE": _p("REPLAY_MODE"),
        "FEATURE_SOURCE_DATASET_ID": _p("FEATURE_SOURCE_DATASET_ID"),
        "FEATURE_MANIFEST": _p("FEATURE_MANIFEST"),
        "BAU_DAY": _p("BAU_DAY"),
        "LIVE_CONFIG": _p("LIVE_CONFIG"),
        "LIVE_CONFIG_ID": _p("LIVE_CONFIG_ID"),
        "RUNTIME_METRICS": argument_params.get("RUNTIME_METRICS", "false"),
        "RUNTIME_METRICS_ID": argument_params.get("RUNTIME_METRICS_ID"),
    }
    return {"session": session, "params": resolved}


def _parse_utc(s: str) -> datetime:
    dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    if dt.tzinfo is None or dt.utcoffset() != timezone.utc.utcoffset(dt):
        raise ValueError("window parameters require an explicit UTC offset")
    return dt.astimezone(timezone.utc)


def _route_window(
    route: RouteEntry,
    requested_window: Window,
    now: datetime | None = None,
    reference_end: str | None = None,
    incident_window: dict[str, str] | None = None,
) -> Window:
    if route.scope.get("window_policy") != "current_5m":
        if reference_end is not None:
            raise ValueError("reference_end requires a current_5m route")
        incident_window = route.scope.get("window", incident_window)
        if incident_window:
            pinned_window = Window(
                _parse_utc(incident_window["start_utc"]),
                _parse_utc(incident_window["end_utc"]),
            )
            if requested_window != pinned_window:
                raise ValueError("requested window does not match the incident window pinned by the manifest")
        return requested_window
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None or current.utcoffset() != timezone.utc.utcoffset(current):
        raise ValueError("current window end must be timezone-aware UTC")
    end = _parse_utc(reference_end) if reference_end is not None else current.astimezone(timezone.utc)
    if end > current:
        raise ValueError("reference_end must not be in the future")
    return Window(start=end - timedelta(minutes=5), end=end)


def _validate_requested_opal(route: RouteEntry, requested_opal: str) -> None:
    if not requested_opal:
        return
    validated = validate_route_opal(
        requested_opal,
        scope_kind=str(route.scope.get("kind", "unscoped")),
        approved_filter=route.scope.get("filter_opal"),
        approved_fields=tuple(route.scope.get("approved_fields", ())),
        approved_opal_sha256=route.scope.get("approved_opal_sha256"),
    )
    approved = route.scope.get("filter_opal")
    if not approved or validated != approved:
        raise ValueError("OPAL does not match the manifest approved filter")


def _route_scope(
    client: Any,
    route: RouteEntry,
    route_manifest: RouteManifest,
    window: Window,
    requested_opal: str = "",
) -> tuple[str, str, str | None]:
    _validate_requested_opal(route, requested_opal)
    scope = route.scope
    kind = str(scope.get("kind", "unscoped"))
    if kind == "runtime_metric_catalog":
        source_dataset_id = scope.get("filter_source_dataset_id")
        try:
            source_route = route_manifest.route_for(source_dataset_id)
            source_filter = source_route.scope["filter_opal"]
            metric_names = client.query_metric_names(source_dataset_id, window, source_filter)
        except (AttributeError, KeyError, TypeError, ValueError) as error:
            raise ValueError("runtime metric catalog could not be prepared") from error
        opal = build_metric_filter(metric_names)
    elif kind == "runtime_path_catalog":
        source_dataset_id = scope.get("filter_source_dataset_id")
        try:
            source_route = route_manifest.route_for(source_dataset_id)
            source_filter = source_route.scope["filter_opal"]
            catalog_window = Window(start=window.start - timedelta(hours=24), end=window.end)
            path_ids = client.query_path_ids(source_dataset_id, catalog_window, source_filter)
        except (AttributeError, KeyError, TypeError, ValueError) as error:
            raise ValueError("runtime path catalog could not be prepared") from error
        opal = build_path_filter(path_ids)
    else:
        opal = scope.get("filter_opal") or ""
        if opal:
            validate_route_opal(
                opal,
                scope_kind=kind,
                approved_filter=opal,
                approved_fields=tuple(scope.get("approved_fields", ())),
                approved_opal_sha256=scope.get("approved_opal_sha256"),
            )
    if kind not in {"unscoped", "unscoped_reference", "static_reference"} and not opal:
        raise ValueError("declared route scope requires an approved filter")
    return opal, kind, predicate_hash(opal)


class _NormalizedResponse:
    def __init__(self, resp: Any) -> None:
        self._resp = resp

    @property
    def status_code(self) -> int:
        return self._resp.status_code

    @property
    def headers(self) -> Any:
        return self._resp.headers

    @property
    def text(self) -> str:
        try:
            return self._resp.text
        except requests.exceptions.Timeout as e:  # noqa: TID251
            raise TimeoutError(str(e)) from e

    @property
    def content(self) -> bytes:
        try:
            return self._resp.content
        except requests.exceptions.Timeout as error:  # noqa: TID251
            raise TimeoutError(str(error)) from error

    def iter_content(self, chunk_size: int = 1):
        try:
            yield from self._resp.iter_content(chunk_size=chunk_size)
        except requests.exceptions.Timeout as error:  # noqa: TID251
            raise TimeoutError("Observe response stream timed out") from error
        except requests.exceptions.ConnectionError as error:  # noqa: TID251
            pending = [error]
            visited = set()
            while pending:
                current = pending.pop()
                if id(current) in visited:
                    continue
                visited.add(id(current))
                if isinstance(current, ReadTimeoutError):
                    raise TimeoutError("Observe response stream timed out") from error
                pending.extend(value for value in (current.__cause__, current.__context__, *current.args)
                               if isinstance(value, BaseException))
            raise

    def close(self) -> None:
        self._resp.close()


class _TimeoutNormalizingSession:
    def __init__(self, session: Any, metrics: RuntimeMetrics | None = None) -> None:
        self._session = session
        self._metrics = metrics

    def post(self, url: str, **kwargs: Any) -> Any:
        wall = time.monotonic() if self._metrics is not None else 0.0
        cpu = time.process_time() if self._metrics is not None else 0.0
        try:
            response = _NormalizedResponse(self._session.post(url, **kwargs))
        except requests.exceptions.Timeout as error:  # noqa: TID251
            if self._metrics is not None:
                self._metrics.record("http.post", wall, cpu, failed=True)
            raise TimeoutError("Observe request timed out") from error
        except BaseException:
            if self._metrics is not None:
                self._metrics.record("http.post", wall, cpu, failed=True)
            raise
        if self._metrics is None:
            return response
        self._metrics.record("http.post", wall, cpu)
        return TimedResponse(response, self._metrics)

    def get(self, url: str, **kwargs: Any) -> Any:
        wall = time.monotonic() if self._metrics is not None else 0.0
        cpu = time.process_time() if self._metrics is not None else 0.0
        try:
            response = _NormalizedResponse(self._session.get(url, **kwargs))
        except requests.exceptions.Timeout as error:  # noqa: TID251
            if self._metrics is not None:
                self._metrics.record("http.get", wall, cpu, failed=True)
            raise TimeoutError("Observe request timed out") from error
        except BaseException:
            if self._metrics is not None:
                self._metrics.record("http.get", wall, cpu, failed=True)
            raise
        if self._metrics is None:
            return response
        self._metrics.record("http.get", wall, cpu)
        return TimedResponse(response, self._metrics)


class _SnowparkSqlExecutor:
    def __init__(self, session: Any, metrics: RuntimeMetrics | None = None) -> None:
        self._session = session
        self._metrics = metrics

    def _execute(self, sql: str, params: dict[str, Any]) -> Any:
        cur = self._session.connection.cursor()
        try:
            ordered_params = []

            def bind(match: re.Match[str]) -> str:
                value = params[match.group(1)]
                if value is None:
                    return "NULL"
                if isinstance(value, datetime) and value.tzinfo is not None:
                    value = value.astimezone(timezone.utc).replace(tzinfo=None)
                ordered_params.append(value)
                return "?"

            statement = re.sub(r"%\(([A-Za-z_][A-Za-z0-9_]*)\)s", bind, sql)
            if self._metrics is not None:
                cur = TimedCursor(cur, self._metrics)
            cur.execute(statement, ordered_params)
            return cur
        except Exception:
            cur.close()
            raise

    def execute(self, sql: str, params: dict[str, Any]) -> int:
        cursor = self._execute(sql, params)
        try:
            if sql.lstrip().upper().startswith("MERGE "):
                columns = [str(column[0]).lower() for column in (cursor.description or ())]
                if "number of rows inserted" in columns:
                    result = cursor.fetchone()
                    return int(result[columns.index("number of rows inserted")])
            return cursor.rowcount if cursor.rowcount is not None else -1
        finally:
            cursor.close()

    def query(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        cursor = self._execute(sql, params)
        try:
            columns = [str(column[0]).lower() for column in (cursor.description or ())]
            return [dict(zip(columns, row)) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def fetch_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return self.query(sql, params)

    @contextmanager
    def iter_rows(self, sql: str, params: dict[str, Any]) -> Iterator[Iterator[dict[str, Any]]]:
        """Own one cursor for the read; callers must exit the context before other SQL."""
        cursor = self._execute(sql, params)

        def read_rows() -> Iterator[dict[str, Any]]:
            columns = [str(column[0]).lower() for column in (cursor.description or ())]
            while True:
                batch = cursor.fetchmany(1000)
                if not batch:
                    return
                for row in batch:
                    yield dict(zip(columns, row))
                del batch

        rows = read_rows()
        try:
            yield rows
        finally:
            rows.close()
            cursor.close()


_SECRET_ALIAS = "cred"


def parse_cred_value(value: str) -> tuple[str, str | None]:
    if not isinstance(value, str):
        raise TypeError("credential value must be a string")
    try:
        parsed = json.loads(value)
    except (TypeError, ValueError):
        return value, None
    if isinstance(parsed, dict):
        if "token" in parsed:
            token = parsed["token"]
            if not isinstance(token, str) or not token.strip():
                raise RuntimeError("invalid Observe credential JSON")
            salt = parsed.get("salt")
            selected_salt = salt if isinstance(salt, str) and salt.strip() else None
            return token, selected_salt
        if "salt" in parsed:
            raise RuntimeError("invalid Observe credential JSON")
    return value, None


def salt_fingerprint(salt: str | bytes) -> str:
    key = salt if isinstance(salt, bytes) else salt.encode("utf-8")
    if not key:
        raise ValueError("salt fingerprint requires a non-empty salt")
    return hmac.new(key, b"qoe-salt-fingerprint-v1", hashlib.sha256).hexdigest()[:12]


def require_feature_salt(salt: str | bytes | None) -> str | bytes:
    if not isinstance(salt, (str, bytes)) or not (salt.strip() if isinstance(salt, str) else salt):
        raise RuntimeError("feature key secret unavailable")
    return salt


def read_cred(secret_alias: str = _SECRET_ALIAS) -> tuple[str, str | None]:
    import _snowflake  # noqa: TID251

    secret_value = _snowflake.get_generic_secret_string(secret_alias)
    token, salt = parse_cred_value(secret_value)
    if not token.strip():
        raise RuntimeError("Observe credential is empty")
    if salt is not None:
        print(f"salt_fingerprint={salt_fingerprint(salt)}")
    return token, salt


def _load_watermark(
    session: Any,
    dataset_id: str,
    manifest: Any,
    incident_id: str | None,
    window: Window,
) -> datetime | None:
    context_hash = build_context_hash(
        source_dataset_id=dataset_id,
        route_id=manifest.route_id,
        manifest_version=manifest.version,
        incident_id=incident_id,
        window=window,
        scope_hash=manifest.scope_hash,
    )
    row = session.sql(
        f"SELECT MAX(last_watermark_after) FROM {LANDING_SCHEMA}.{RUN_TABLE} "
        "WHERE context_hash = ? AND status = 'success'",
        params=[context_hash],
    ).collect()
    if row and isinstance(row[0][0], datetime):
        dt = row[0][0]
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    return None


def _health_check_summary(report: HealthCheckReport, manifest: RouteManifest) -> str:
    discovered = sum(result.discovered for result in report.datasets)
    capped = sum(result.row_cap_reached for result in report.datasets)
    rows = sum(result.rows_observed for result in report.datasets)
    window_start = report.window.start.isoformat().replace("+00:00", "Z")
    window_end = report.window.end.isoformat().replace("+00:00", "Z")
    route_by_id = {route.dataset_id: route for route in manifest.v1_routes}
    route_results = ",".join(
        f"{result.dataset_id}:route_index={index}:route_class={route_by_id[result.dataset_id].route_class}:"
        f"{result.status}:discovered={str(result.discovered).lower()}:rows={result.rows_observed}:"
        f"error_class={result.error_class or 'none'}"
        for index, result in enumerate(report.datasets, start=1)
    )
    return (
        f"health_check_status={report.status} manifest_version={report.manifest_version} "
        f"window_start_utc={window_start} window_end_utc={window_end} "
        f"routes_checked={len(report.datasets)} routes_discovered={discovered} "
        f"routes_at_row_cap={capped} rows_observed={rows} route_results={route_results}"
    )


def _check_run_alerts(executor: Any, params: dict[str, Any], run_id: str, now: datetime) -> None:
    try:
        check_slow_runs(
            executor, now, threshold_s=float(params.get("ALERT_THRESHOLD_S", DEFAULT_THRESHOLD_S)),
            detected_by_run_id=run_id, since_utc=_parse_utc(str(params.get("ALERT_SINCE_UTC", ""))),
        )
    except Exception:
        print("ingest_alert_check_failed", file=sys.stderr)


FEATURE_OPAL_SHA256 = {
    "sdwan_edge_heartbeat_5m": "53b7343b003ce7e5ba90f7d89218c6f0a0a4444cefa7dbfc92280831be626d5f",
    "sdwan_link_5m": "32830fd1f15469869e3a741e0a849ff20e4c408e36c12f2abfa860a27540e233",
    "sdwan_path_5m": "13a00228ec1254b52b5a01cba9535451914a976ac643ded971ad45f8acff0904",
    "wireless_site_5m": "f6fe81b78091a7587255c2057dc0b255c369a9e6315848e5e82d5d0534064656",
    "controlup_test_5m": "baed3cb3d89ec6c7797bcceed03763d6c4d9c87b61aa86b2782ea135b505cfda",
    "qoe_collector_guard_5m": "69b1cd9731f91fb04e367c5f00140cc25944148f0a08caa845f45e1dacfe97a9",
    "sdwan_edge_quality_5m": "53bc15fb79b0f909fbaea51bdf76277d3d25371b48ad005e9ad10f08ce7a5312",
}
BAU_FEATURE_OPAL_SHA256 = {
    **FEATURE_OPAL_SHA256,
    "sdwan_edge_heartbeat_5m": "5cf9b23ba67dc825c04b77493757b7ef7594a0c0ce942cfdd093f97423ab9560",
    "sdwan_link_5m": "f92f7a7fa5def33906b52509294c35613eaa9f8c31f9171c813076b2e42b2af4",
    "sdwan_edge_quality_5m": "b7346405d7a4f87ee2320c508a3b7e3be8302059f823cf3f3d4d1ca93111c555",
}
FEATURE_KEYS = {
    "sdwan_edge_heartbeat_5m": (
        "incident_id", "edge_id", "bucket_end_utc", "replay_mode", "feature_version",
        "scope_hash", "context_hash", "feature_materialization_id",
    ),
    "sdwan_link_5m": (
        "incident_id", "edge_id", "link_id", "bucket_end_utc", "replay_mode", "feature_version",
        "scope_hash", "context_hash", "feature_materialization_id",
    ),
    "sdwan_path_5m": (
        "incident_id", "edge_id", "path_id", "bucket_end_utc", "replay_mode", "feature_version",
        "scope_hash", "context_hash", "feature_materialization_id",
    ),
    "wireless_site_5m": (
        "incident_id", "site_code", "bucket_end_utc", "replay_mode", "feature_version",
        "scope_hash", "context_hash", "feature_materialization_id",
    ),
    "controlup_test_5m": (
        "incident_id", "scout_id", "sub_type", "site_code", "bucket_end_utc", "replay_mode",
        "feature_version", "scope_hash", "context_hash", "feature_materialization_id",
    ),
    "qoe_collector_guard_5m": (
        "incident_id", "source_family", "bucket_end_utc", "replay_mode", "feature_version",
        "scope_hash", "context_hash", "feature_materialization_id",
    ),
    "sdwan_edge_quality_5m": (
        "incident_id", "edge_id", "direction", "bucket_end_utc", "replay_mode", "feature_version",
        "scope_hash", "context_hash", "feature_materialization_id",
    ),
}

def _feature_datetime(value: Any) -> datetime:
    parsed = parse_utc_datetime(value)
    if parsed is None:
        raise ValueError("feature row timestamp is invalid")
    return parsed


def _feature_row_columns(route: FeatureRoute) -> tuple[str, ...]:
    return tuple(dict.fromkeys((*FEATURE_COMMON_COLUMNS, *(field.lower() for field in route.output_fields))))


def _normalize_feature_row(
    row: dict[str, Any],
    *,
    manifest: Any,
    route: FeatureRoute,
    replay_mode: str,
    scope_hash: str,
    feature_context_hash: str,
    source_dataset_ids: list[str],
    materialization_id: str,
    created_at_utc: datetime,
) -> dict[str, Any]:
    if route.feature_name == "controlup_test_5m" and row.get("site_code") is None:
        row["site_code"] = "*"
    for name, value in tuple(row.items()):
        if name.endswith("_utc") and value is not None:
            row[name] = _feature_datetime(value)
    row.update({
        "incident_id": manifest.incident_id,
        "bucket_start_utc": _feature_datetime(row["bucket_start_utc"]),
        "bucket_end_utc": _feature_datetime(row["bucket_end_utc"]),
        "tick_end_utc": _feature_datetime(row["tick_end_utc"]),
        "replay_mode": replay_mode,
        "arrival_cutoff_utc": _feature_datetime(row["arrival_cutoff_utc"]) if row.get("arrival_cutoff_utc") else None,
        "feature_version": manifest.feature_version,
        "opal_sha256": route.opal_sha256,
        "feature_materialization_id": materialization_id,
        "source_dataset_ids": source_dataset_ids,
        "scope_hash": scope_hash,
        "context_hash": feature_context_hash,
        "created_at_utc": created_at_utc,
    })
    if row["tick_end_utc"] != row["bucket_end_utc"]:
        raise ValueError("feature tick must equal bucket end")
    return row


def _feature_json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    return value


def _row_hash_key(row: dict[str, Any], keys: tuple[str, ...]) -> tuple[Any, ...]:
    return tuple(row[key] for key in keys)


def _to_row_record(row: Any, columns: tuple[str, ...]) -> dict[str, Any]:
    if isinstance(row, dict):
        values = {str(key).lower(): value for key, value in row.items()}
    elif hasattr(row, "as_dict"):
        values = {str(key).lower(): value for key, value in row.as_dict().items()}
    else:
        values = dict(zip(columns, row))
    result = {}
    for key, value in values.items():
        if isinstance(value, datetime):
            value = _feature_datetime(value)
        elif hasattr(value, "as_dict"):
            value = value.as_dict()
        elif isinstance(value, list):
            value = [_to_row_record(item, ()) if hasattr(item, "as_dict") else item for item in value]
        elif hasattr(value, "as_tuple") and value.__class__.__name__ == "Decimal":
            value = int(value) if value == int(value) else float(value)
        result[key] = value
    return result


def _feature_source_row(source: Any, identity: dict[str, Any], source_ordinal: int) -> dict[str, Any]:
    return {
        "source_dataset_id": source.dataset_id,
        "route_id": source.route_id,
        "scope_kind": source.scope_kind,
        "scope_version": source.scope_version,
        "scope_hash": source.scope_hash,
        "context_hash": identity["context_hash"],
        "source_ordinal": source_ordinal,
    }


def _run_insert_params(
    *, route_manifest: Any, route: FeatureRoute, primary: dict[str, Any], incident_id: str,
    window: Window, run_id: str, started_at: datetime, replay_mode: str,
    feature_context_hash: str, feature_version: str,
) -> dict[str, Any]:
    raw_manifest = json.dumps({
        "version": feature_version,
        "route_id": primary["route_id"],
        "feature_route_id": route.route_id,
        "feature_table": route.target_table,
        "feature_version": feature_version,
        "opal_sha256": route.opal_sha256,
        "replay_mode": replay_mode,
        "feature_context_hash": feature_context_hash,
    }, sort_keys=True, separators=(",", ":"))
    return {
        "run_id": run_id,
        "manifest_version": feature_version,
        "raw_manifest": raw_manifest,
        "source_dataset_id": primary["source_dataset_id"],
        "route_id": primary["route_id"],
        "incident_id": incident_id,
        "request_window_start": window.start,
        "request_window_end": window.end,
        "scope_hash": primary["scope_hash"] or None,
        "scope_version": primary["scope_version"],
        "scope_kind": primary["scope_kind"],
        "context_hash": primary["context_hash"],
        "started_at": started_at,
        "status": "running",
        "last_watermark_before": None,
        "notebook_git_sha": None,
    }


def _run_feature_context_update(
    sql_executor: Any, *, run_id: str, raw_manifest: str, context_hash: str,
) -> None:
    sql_executor.execute(
        "UPDATE TELEMETRY_STG.OBSERVE_INGEST_RUN "
        "SET RAW_MANIFEST = PARSE_JSON(%(raw_manifest)s), CONTEXT_HASH = %(context_hash)s "
        "WHERE RUN_ID = %(run_id)s",
        {"raw_manifest": raw_manifest, "context_hash": context_hash, "run_id": run_id},
    )


def _run_update_params(
    *, run_id: str, status: str, ended_at: datetime, rows_landed: int,
    error_class: str | None = None, redacted_error: str | None = None,
) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "status": status,
        "ended_at": ended_at,
        "pages_fetched": 1 if status == "success" else 0,
        "rows_landed": rows_landed,
        "rows_skipped_duplicate": 0,
        "last_watermark_after": None,
        "error_class": error_class,
        "error_message_redacted": redacted_error,
    }


def _feature_primary_identity(feature_manifest: Any, source: Any, window: Window) -> dict[str, Any]:
    context_hash = build_context_hash(
        source_dataset_id=source.dataset_id,
        route_id=source.route_id,
        manifest_version=source.source_manifest_version,
        incident_id=feature_manifest.incident_id,
        window=window,
        scope_hash=source.scope_hash or None,
    )
    return {
        "source_dataset_id": source.dataset_id,
        "route_id": source.route_id,
        "scope_kind": source.scope_kind,
        "scope_version": source.scope_version,
        "scope_hash": source.scope_hash,
        "context_hash": context_hash,
        "source_ordinal": 0,
    }


def _feature_failure_detail(error: BaseException) -> str:
    if isinstance(error, IngestError):
        status = re.search(r"\b(?:HTTP|upstream) ([1-5][0-9]{2})\b", error.message)
        return error.error_class.value + (f" HTTP {status.group(1)}" if status else "")
    return type(error).__name__


def _record_feature_run_failure(
    sql_executor: Any, *, run_id: str, error_class: str, ended_at: datetime, error: BaseException | None = None,
) -> None:
    detail = f": {_feature_failure_detail(error)}" if error is not None else ""
    sql_executor.execute(
        build_ingest_run_update(LANDING_SCHEMA, RUN_TABLE),
        _run_update_params(
            run_id=run_id,
            status="failure",
            ended_at=ended_at,
            rows_landed=0,
            error_class=error_class,
            redacted_error=f"feature source export failed ({error_class}{detail})",
        ),
    )


def run_feature_materialization(
    *, client: Any, sql_executor: Any, route_manifest: Any, feature_manifest: Any,
    route: FeatureRoute, replay_mode: str, source_dataset_id: str | None = None,
    run_id_factory: Any = new_run_id, now: Any = lambda: datetime.now(timezone.utc),
) -> dict[str, Any]:
    if replay_mode not in route.replay_modes:
        raise ValueError("replay mode is not enabled for this feature route")
    if route.feature_name == "wireless_site_5m" and replay_mode != "as_of_event":
        raise ValueError("wireless features are only loaded in as_of_event mode")
    if route.source_execution_mode == "per_source":
        if source_dataset_id is None:
            raise ValueError("per-source route requires one selected primary input")
        primary_source = next(
            (source for source in route.source_inputs if source.dataset_id == source_dataset_id), None
        )
        if primary_source is None:
            raise ValueError("selected source is not part of the pinned route")
        selected_sources = [primary_source]
    else:
        if source_dataset_id is not None:
            raise ValueError("combined route cannot select an individual source")
        selected_sources = list(route.source_inputs)
    primary_source = selected_sources[0]
    pins = BAU_FEATURE_OPAL_SHA256 if feature_manifest.version == BAU_FEATURE_MANIFEST_VERSION else FEATURE_OPAL_SHA256
    if route.opal_sha256 != pins[route.feature_name]:
        raise ValueError("feature route OPAL SHA does not match the merged D94 pin")
    run_id = run_id_factory()
    if not isinstance(run_id, str) or not re.fullmatch(r"[0-9a-f]{32}", run_id):
        raise ValueError("feature run id is invalid")
    started_at = now()
    primary_identity = _feature_primary_identity(
        feature_manifest, primary_source, route.request_window
    )
    run_params = _run_insert_params(
        route_manifest=route_manifest, route=route, primary=primary_identity,
        incident_id=feature_manifest.incident_id, window=route.request_window,
        run_id=run_id, started_at=started_at, replay_mode=replay_mode,
        feature_context_hash="", feature_version=primary_source.source_manifest_version,
    )
    sql_executor.execute(build_ingest_run_insert(LANDING_SCHEMA, RUN_TABLE), run_params)

    site_snapshot = None
    registry_history: list[dict[str, Any]] = []
    if route.site_reference is not None:
        try:
            site_snapshot = client.query_feature_site_reference_snapshot(
                route.route_id, route.request_window,
                feature_manifest_version=feature_manifest.version, bau_day=feature_manifest.bau_day,
            )
        except Exception as error:
            _record_feature_run_failure(
                sql_executor, run_id=run_id, error_class="SITES_FALLBACK_UNAVAILABLE", ended_at=now(), error=error
            )
            return {"status": "FAILED", "row_count": 0, "reason": "SITES_FALLBACK_UNAVAILABLE"}

    sidecar_details: dict[str, dict[str, Any]] = {}
    if site_snapshot is not None:
        detail = {
            "reference_as_of_utc": [
                value.isoformat(timespec="microseconds").replace("+00:00", "Z")
                for value in site_snapshot.reference_as_of_utc
            ],
            "reference_policy": site_snapshot.reference_policy,
            "pinned_probe_http_206": site_snapshot.pinned_probe_partial,
            "fallback_used": site_snapshot.reference_policy == "earliest_available_post_incident",
            "response_row_set_hash": site_snapshot.response_row_set_hash,
        }
        site_source = route.site_reference.site_source
        sidecar_details[site_source.input_name] = detail

    identities = list(build_feature_source_identities(
        feature_manifest, route, source_dataset_id=source_dataset_id,
        site_reference_snapshot=site_snapshot,
        registry_history=[] if site_snapshot is not None else None,
        sidecar_details=sidecar_details,
    ))
    feature_context_hash = build_feature_context_hash(identities)
    feature_scope_hash = build_feature_scope_hash(identities)
    dataset_ids = feature_source_dataset_ids(identities)
    materialization_id = build_feature_materialization_id(
        feature_table=route.target_table,
        feature_version=feature_manifest.feature_version,
        opal_sha256=route.opal_sha256,
        feature_context_hash=feature_context_hash,
        replay_mode=replay_mode,
        window=route.feature_window,
        ingest_run_id=run_id,
    )
    created_at = now()
    run_params["raw_manifest"] = json.dumps({
        "version": primary_source.source_manifest_version,
        "route_id": primary_source.route_id,
        "feature_route_id": route.route_id,
        "feature_table": route.target_table,
        "feature_version": feature_manifest.feature_version,
        "opal_sha256": route.opal_sha256,
        "replay_mode": replay_mode,
        "feature_context_hash": feature_context_hash,
    }, sort_keys=True, separators=(",", ":"))
    try:
        _run_feature_context_update(
            sql_executor,
            run_id=run_id,
            raw_manifest=run_params["raw_manifest"],
            context_hash=primary_identity["context_hash"],
        )
        sql_executor.execute(build_feature_materialization_merge(), {
            "feature_materialization_id": materialization_id,
            "feature_table": route.target_table,
            "feature_version": feature_manifest.feature_version,
            "opal_sha256": route.opal_sha256,
            "feature_context_hash": feature_context_hash,
            "replay_mode": replay_mode,
            "window_start_utc": route.feature_window.start,
            "window_end_utc": route.feature_window.end,
            "ingest_run_id": run_id,
            "status": "STARTED",
            "started_at_utc": started_at,
            "completed_at_utc": None,
            "row_count": None,
            "row_set_hash": None,
        })
    except Exception:
        _record_feature_run_failure(
            sql_executor, run_id=run_id, error_class="MATERIALIZATION_START_FAILED", ended_at=now()
        )
        raise

    rows: list[dict[str, Any]] = []
    stage_table = "QOE_FEATURE_STAGE_" + materialization_id[:16].upper()
    stage_created = False
    transaction_started = False
    trim_counts = {"lead_in_rows": 0, "other_mode_rows": 0}
    try:
        if route.site_reference is not None and site_snapshot.reference_policy == "earliest_available_post_incident":
            registry_history = client.query_feature_edge_registry_history(
                route.route_id, route.request_window, site_snapshot,
                feature_manifest_version=feature_manifest.version, bau_day=feature_manifest.bau_day,
            )
            if not registry_history:
                raise ValueError("required edge registry history response contained no rows")
            history_source = route.site_reference.history_source
            sidecar_details[history_source.input_name] = {
                "reference_policy": site_snapshot.reference_policy,
                "reference_as_of_utc": [
                    value.isoformat(timespec="microseconds").replace("+00:00", "Z")
                    for value in site_snapshot.reference_as_of_utc
                ],
                "response_row_set_hash": build_feature_row_set_hash(registry_history),
            }
            identities = list(build_feature_source_identities(
                feature_manifest,
                route,
                source_dataset_id=source_dataset_id,
                site_reference_snapshot=site_snapshot,
                registry_history=registry_history,
                sidecar_details=sidecar_details,
            ))
            if build_feature_context_hash(identities) != feature_context_hash:
                raise RuntimeError("sidecar detail changed the feature context hash")

        for _, _, page in client.query_feature_route_rows(
            route.route_id,
            route.request_window,
            source_dataset_id=source_dataset_id,
            site_reference_snapshot=site_snapshot,
            registry_history=registry_history,
            feature_manifest_version=feature_manifest.version, bau_day=feature_manifest.bau_day,
        ):
            for line in page:
                raw_row = json.loads(line)
                row_mode = raw_row.get("replay_mode")
                if row_mode not in REPLAY_MODES:
                    raise ValueError("feature export contains an unknown replay mode")
                bucket_start = _feature_datetime(raw_row.get("bucket_start_utc"))
                bucket_end = _feature_datetime(raw_row.get("bucket_end_utc"))
                if bucket_start < route.request_window.start or bucket_end > route.request_window.end:
                    raise ValueError("feature row is outside its pinned request window")
                if row_mode != replay_mode:
                    trim_counts["other_mode_rows"] += 1
                    continue
                if not (route.feature_window.start <= bucket_start < route.feature_window.end):
                    trim_counts["lead_in_rows"] += 1
                    continue
                row = _normalize_feature_row(
                    raw_row,
                    manifest=feature_manifest,
                    route=route,
                    replay_mode=replay_mode,
                    scope_hash=feature_scope_hash,
                    feature_context_hash=feature_context_hash,
                    source_dataset_ids=dataset_ids,
                    materialization_id=materialization_id,
                    created_at_utc=created_at,
                )
                rows.append(row)
        columns = _feature_row_columns(route)
        rows = [{column: row.get(column) for column in columns} for row in rows]
        keys = FEATURE_KEYS[route.feature_name]
        row_keys = [_row_hash_key(row, keys) for row in rows]
        if len(row_keys) != len(set(row_keys)):
            raise ValueError("feature export contains duplicate primary keys")
        sql_executor.execute(build_feature_stage_create(route.target_table, stage_table), {})
        stage_created = True
        sql_executor.execute("BEGIN TRANSACTION", {})
        transaction_started = True
        for batch_number, offset in enumerate(range(0, len(rows), 250)):
            batch = rows[offset:offset + 250]
            sql_executor.execute(build_feature_stage_insert(columns, stage_table), {
                "batch_json": json.dumps(
                    batch,
                    separators=(",", ":"),
                    ensure_ascii=True,
                    allow_nan=False,
                    default=_feature_json_value,
                ),
                "batch_sequence": batch_number,
            })
            sql_executor.execute(
                build_feature_batch_merge(route.target_table, columns, keys, stage_table),
                {"batch_sequence": batch_number},
            )
        staged_verification = sql_executor.query(
            build_feature_row_set_verification_query(route.target_table, stage_table),
            {"feature_materialization_id": materialization_id},
        )
        if len(staged_verification) != 1:
            raise RuntimeError("feature staging verification returned an unexpected result")
        staged = _to_row_record(staged_verification[0], ("row_count", "row_set_hash"))
        staged_count = int(staged.get("row_count", staged.get("ROW_COUNT", 0)))
        staged_hash = str(staged.get("row_set_hash", staged.get("ROW_SET_HASH", "")))
        if staged_count != len(rows) or len(staged_hash) != 64:
            raise RuntimeError("feature staged row count/hash verification failed")
        identities[0]["source_detail"] = {
            **dict(identities[0].get("source_detail") or {}),
            "trim_counts": trim_counts,
        }
        lineage_rows = build_feature_source_lineage_rows(
            manifest=feature_manifest,
            route=route,
            source_identities=identities,
            feature_context_hash=feature_context_hash,
            feature_materialization_id=materialization_id,
            ingest_run_id=run_id,
        )
        for identity, lineage in zip(identities, lineage_rows, strict=True):
            lineage.update({
                "route": identity["route_id"],
                "source_ordinal": identity["source_ordinal"],
                "context_hash": identity["context_hash"],
                "source_detail": json.dumps(
                    identity.get("source_detail") or {}, sort_keys=True, separators=(",", ":")
                ),
                "created_at_utc": created_at,
            })
            params = {column: lineage[column] for column in FEATURE_LINEAGE_COLUMNS}
            sql_executor.execute(build_feature_lineage_merge(), params)
        verification_rows = sql_executor.query(
            build_feature_row_set_verification_query(route.target_table),
            {"feature_materialization_id": materialization_id},
        )
        if len(verification_rows) != 1:
            raise RuntimeError("feature row verification returned an unexpected result")
        verified = _to_row_record(verification_rows[0], ("row_count", "row_set_hash"))
        actual_count = int(verified.get("row_count", verified.get("ROW_COUNT", 0)))
        actual_hash = str(verified.get("row_set_hash", verified.get("ROW_SET_HASH", "")))
        if actual_count != len(rows) or len(actual_hash) != 64 or actual_hash != staged_hash:
            raise RuntimeError("feature row count/hash verification failed")
        completed_at = now()
        sql_executor.execute(build_feature_materialization_merge(), {
            "feature_materialization_id": materialization_id,
            "feature_table": route.target_table,
            "feature_version": feature_manifest.feature_version,
            "opal_sha256": route.opal_sha256,
            "feature_context_hash": feature_context_hash,
            "replay_mode": replay_mode,
            "window_start_utc": route.feature_window.start,
            "window_end_utc": route.feature_window.end,
            "ingest_run_id": run_id,
            "status": "COMPLETED",
            "started_at_utc": started_at,
            "completed_at_utc": completed_at,
            "row_count": actual_count,
            "row_set_hash": actual_hash,
        })
        sql_executor.execute(build_ingest_run_update(LANDING_SCHEMA, RUN_TABLE), _run_update_params(
            run_id=run_id, status="success", ended_at=completed_at, rows_landed=actual_count,
        ))
        sql_executor.execute("COMMIT", {})
        transaction_started = False
        return {
            "feature_materialization_id": materialization_id,
            "status": "COMPLETED",
            "row_count": actual_count,
            "row_set_hash": actual_hash,
            "lead_in_rows_trimmed": trim_counts["lead_in_rows"],
            "other_mode_rows_trimmed": trim_counts["other_mode_rows"],
        }
    except Exception as error:
        if transaction_started:
            try:
                sql_executor.execute("ROLLBACK", {})
            except Exception:
                pass
        sql_executor.execute(build_feature_materialization_merge(), {
            "feature_materialization_id": materialization_id,
            "feature_table": route.target_table,
            "feature_version": feature_manifest.feature_version,
            "opal_sha256": route.opal_sha256,
            "feature_context_hash": feature_context_hash,
            "replay_mode": replay_mode,
            "window_start_utc": route.feature_window.start,
            "window_end_utc": route.feature_window.end,
            "ingest_run_id": run_id,
            "status": "FAILED",
            "started_at_utc": started_at,
            "completed_at_utc": now(),
            "row_count": None,
            "row_set_hash": None,
        })
        _record_feature_run_failure(
            sql_executor, run_id=run_id, error_class="FEATURE_EXPORT_FAILED", ended_at=now(), error=error
        )
        raise
    finally:
        if stage_created:
            try:
                sql_executor.execute(build_feature_stage_drop(stage_table), {})
            except Exception:
                pass


def run_feature_mode(
    *, client: Any, sql_executor: Any, route_manifest: Any, feature_manifest: Any,
    route_id: str | None = None, replay_mode: str | None = None,
    source_dataset_id: str | None = None, run_id_factory: Any = new_run_id,
    now: Any = lambda: datetime.now(timezone.utc),
) -> dict[str, Any]:
    selected_routes = [feature_manifest.route(route_id)] if route_id else list(feature_manifest.routes)
    summaries = []
    if replay_mode is not None:
        unsupported_routes = [
            item.feature_name for item in selected_routes if replay_mode not in item.replay_modes
        ]
        if unsupported_routes:
            raise ValueError("selected replay mode is unsupported for one or more feature routes")
    for route in selected_routes:
        source_ids = (
            [source.dataset_id for source in route.source_inputs]
            if route.source_execution_mode == "per_source" else [None]
        )
        if source_dataset_id is not None:
            source_ids = [source_dataset_id]
        route_modes = [replay_mode] if replay_mode else list(route.replay_modes)
        for selected_source in source_ids:
            for selected_mode in route_modes:
                result = run_feature_materialization(
                    client=client, sql_executor=sql_executor, route_manifest=route_manifest,
                    feature_manifest=feature_manifest, route=route, replay_mode=selected_mode,
                    source_dataset_id=selected_source, run_id_factory=run_id_factory, now=now,
                )
                summaries.append({
                    "feature_table": route.target_table,
                    "replay_mode": selected_mode,
                    **result,
                })
    row_count = sum(item["row_count"] for item in summaries)
    completed = [item for item in summaries if item["status"] == "COMPLETED"]
    row_set_hash = build_feature_row_set_hash([
        {"feature_materialization_id": item["feature_materialization_id"], "row_set_hash": item["row_set_hash"]}
        for item in completed
    ])
    overall_status = "COMPLETED" if len(completed) == len(summaries) else "FAILED"
    return {
        "status": overall_status,
        "materializations": summaries,
        "row_count": row_count,
        "row_set_hash": row_set_hash,
    }


def _bau_day_param(value: str | None) -> int | None:
    if value is None or value == "":
        return None
    if not re.fullmatch(r"[1-9][0-9]*", value):
        raise ValueError("BAU_DAY must be a whole day number")
    return int(value)


def _emit_runtime_metrics(session: Any, metrics: RuntimeMetrics) -> None:
    try:
        value = metrics.snapshot()
        encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        if len(encoded.encode("utf-8")) > MAX_METRICS_BYTES:
            return
        marker = f"qoe_runtime_metrics_v1:{metrics.metrics_id}"
        cursor = session.connection.cursor()
        try:
            cursor.execute(
                "SELECT '" + marker + "' AS METRICS_MARKER, PARSE_JSON(?) AS METRICS_JSON "
                "WHERE CURRENT_TRANSACTION() IS NULL",
                [encoded],
            )
        finally:
            cursor.close()
    except Exception as error:
        print(f"runtime_metrics_emit_failed error_class={type(error).__name__}", file=sys.stderr)


def _main_live(
    session: Any,
    params: dict[str, Any],
    health_check_only: bool,
    runtime_metrics: RuntimeMetrics | None = None,
) -> int:
    try:
        return _run_main_live(session, params, health_check_only, runtime_metrics)
    finally:
        if runtime_metrics is not None:
            _emit_runtime_metrics(session, runtime_metrics)


def _run_main_live(
    session: Any,
    params: dict[str, Any],
    health_check_only: bool,
    runtime_metrics: RuntimeMetrics | None,
) -> int:
    sql_executor = None
    if runtime_metrics is not None:
        sql_executor = TimedSqlExecutor(_SnowparkSqlExecutor(session, runtime_metrics), runtime_metrics)
    try:
        if health_check_only:
            raise ValueError("live mode does not dispatch historical health checks")
        if session is None:
            raise ValueError("live mode requires a Snowpark session")
        if (params.get("OBSERVE_BASE_URL") != APPROVED_OBSERVE_BASE_URL
                or params.get("OBSERVE_CUSTOMER_ID") != APPROVED_OBSERVE_CUSTOMER_ID):
            raise ValueError("live mode requires the approved Observe tenant endpoint")
        (context,) = session.sql(
            "SELECT CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_WAREHOUSE(), CURRENT_SESSION()",
        ).collect()
        database, schema, warehouse, session_id = context
        validate_snowflake_context(database=database, schema=schema, warehouse=warehouse)
        if params.get("OPAL_PIPELINE") or params.get("INCIDENT_ID") or params.get("FEATURE_ROUTE_ID"):
            raise ValueError("live mode does not accept historical or arbitrary OPAL overrides")
        inline_config = params.get("LIVE_CONFIG")
        config_id = params.get("LIVE_CONFIG_ID")
        if inline_config is not None and config_id is not None:
            raise ValueError("select exactly one inline or saved live configuration")
        config_json = (load_live_config_json(sql_executor or _SnowparkSqlExecutor(session), config_id)
                       if config_id is not None else inline_config)
        config = parse_live_config(config_json)
        live_run_kind = str(params.get("LIVE_RUN_KIND") or "cycle").strip().lower()
        if live_run_kind not in {"cycle", "acquire", "backfill"}:
            raise ValueError("live run kind must be cycle, acquire, or backfill")
        live_route_id = params.get("LIVE_ROUTE_ID")
        if live_route_id is not None:
            if not isinstance(live_route_id, str) or not live_route_id.strip():
                raise ValueError("live route ID must be an explicit configured route")
            route_configs = config.routes if isinstance(config, LiveBatchConfig) else (config,)
            matches = [route for route in route_configs if route.route_id == live_route_id]
            if len(matches) != 1:
                raise ValueError("live route ID must match exactly one configured identity")
            selected_live_route = matches[0]
        else:
            selected_live_route = None
        if live_run_kind == "acquire" and selected_live_route is None:
            raise ValueError("priority acquisition requires one route from the explicit live configuration")
        scheduled_time = (_parse_utc(params["LIVE_SCHEDULED_AT_UTC"])
                          if params.get("LIVE_SCHEDULED_AT_UTC") is not None else None)
        if live_run_kind in {"acquire", "backfill"} and scheduled_time is None:
            raise ValueError("scheduled live workers require an explicit UTC schedule-time anchor")
    except (ValueError, TypeError, KeyError) as error:
        print(f"live configuration rejected error_class={type(error).__name__}", file=sys.stderr)
        return 2
    try:
        token, _ = read_cred(_SECRET_ALIAS)
        def client_factory(route_config: Any) -> ObserveClient:
            return ObserveClient(
                session=_TimeoutNormalizingSession(requests.Session(), runtime_metrics),
                sleep=__import__("time").sleep,
                base_url=APPROVED_OBSERVE_BASE_URL, customer_id=APPROVED_OBSERVE_CUSTOMER_ID,
                token=token, row_count=route_config.export_row_limit, max_window_split_depth=0,
                read_timeout=35.0 if getattr(route_config, "pagination", None) is not None else 30.0,
            )

        if sql_executor is None:
            sql_executor = _SnowparkSqlExecutor(session)
        sql = sql_executor
        if selected_live_route is not None:
            result = run_live_mode(
                client=client_factory(selected_live_route), sql_executor=sql, config=selected_live_route,
                now=scheduled_time, acquisition_only=live_run_kind == "acquire",
                exclude_current_window=live_run_kind == "backfill", snowflake_session_id=session_id,
            )
            summary = summarize_cycle(selected_live_route.route_id, result)
            window_statuses = [item.status for item in result.outcomes]
            window = result.outcomes[0].work.output_window if result.outcomes else None
            print(f"live_route_run_kind={live_run_kind} route_id={selected_live_route.route_id} "
                  f"snowflake_session_id={session_id} status={summary.status} scheduled_at_utc="
                  f"{scheduled_time.isoformat() if scheduled_time else 'unspecified'} "
                  f"window_start_utc={window.start.isoformat() if window else 'none'} "
                  f"window_end_utc={window.end.isoformat() if window else 'none'} "
                  f"frontier={result.frontier_after.isoformat()} window_statuses={window_statuses}")
            failed = any(item.status in {"failed", "partial", "cap", "capacity"} for item in result.outcomes)
            return 1 if failed else 0
        if isinstance(config, LiveBatchConfig):
            batch = run_live_routes(
                client_factory=client_factory, sql_executor=sql, config=config, now=scheduled_time,
                exclude_current_window=live_run_kind == "backfill",
            )
            statuses = {route.route_id: route.status for route in batch.routes}
            print(f"live_batch_status={batch.status} run_kind={live_run_kind} "
                  f"required_routes_configured={batch.required_routes_configured} "
                  f"all_routes_caught_up={batch.all_routes_caught_up} "
                  f"work_performed_count={batch.work_performed_count} "
                  f"extraction_success={batch.extraction_success} routes={statuses}")
            return 0 if batch.extraction_success else 1
        result = run_live_mode(
            client=client_factory(config), sql_executor=sql, config=config, now=scheduled_time,
            snowflake_session_id=session_id,
        )
        summary = summarize_cycle(config.route_id, result)
        counts = {status: sum(item.status == status for item in result.outcomes)
                  for status in ("complete", "empty_complete", "failed", "partial", "cap", "capacity", "in_progress")}
        print(f"live_cycle={result.cycle_id} status={summary.status} required_routes_configured=False "
              f"frontier={result.frontier_after.isoformat()} extraction_outcomes={counts}")
        return 0 if summary.status in {"all_eligible_complete", "no_work"} else 1
    except Exception as error:
        print(f"live ingest failed error_class={type(error).__name__}", file=sys.stderr)
        return 1


def _main_live_feature(session: Any, params: dict[str, Any], health_check_only: bool) -> int:
    try:
        if health_check_only or session is None:
            raise ValueError("live feature mode requires Snowpark and does not dispatch historical health checks")
        if (params.get("OBSERVE_BASE_URL") != APPROVED_OBSERVE_BASE_URL
                or params.get("OBSERVE_CUSTOMER_ID") != APPROVED_OBSERVE_CUSTOMER_ID):
            raise ValueError("live feature mode requires the approved Observe tenant endpoint")
        (context,) = session.sql("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_WAREHOUSE()").collect()
        database, schema, warehouse = context
        validate_snowflake_context(database=database, schema=schema, warehouse=warehouse)
        if params.get("LIVE_CONFIG") is not None or any(params.get(key) for key in (
            "OPAL_PIPELINE", "INCIDENT_ID", "FEATURE_ROUTE_ID", "FEATURE_MANIFEST", "FEATURE_SOURCE_DATASET_ID",
            "REPLAY_MODE", "BAU_DAY", "WINDOW_START_UTC", "WINDOW_END_UTC", "REFERENCE_WINDOW_END_UTC",
            "DATASET_ID", "ROUTE_ID", "RUN_ID",
        )):
            raise ValueError("live feature mode requires one named feature profile without historical overrides")
        sql = _SnowparkSqlExecutor(session)
        config = parse_live_feature_config(load_live_config_json(sql, params.get("LIVE_CONFIG_ID")))
        current = datetime.now(timezone.utc)
        token = None

        def client_factory() -> ObserveClient:
            nonlocal token
            if token is None:
                token, _ = read_cred(_SECRET_ALIAS)
            return ObserveClient(
                session=_TimeoutNormalizingSession(requests.Session()), sleep=__import__("time").sleep,
                base_url=APPROVED_OBSERVE_BASE_URL, customer_id=APPROVED_OBSERVE_CUSTOMER_ID,
                token=token, row_count=config.export_row_limit, max_window_split_depth=0,
                read_timeout=FEATURE_READ_TIMEOUT_SECONDS,
            )

        result = run_live_feature_routes(
            client_factory=client_factory, sql_executor=sql, config=config, now=current,
            config_id=params["LIVE_CONFIG_ID"],
        )
        result["config_id"] = params["LIVE_CONFIG_ID"]
        print(json.dumps(result, sort_keys=True))
        return 0 if result["status"] in {"all_eligible_complete", "no_work"} else 1
    except (ValueError, TypeError, KeyError) as error:
        action = (" status=scope_drift action=review_reference_classifications_and_explicit_profile_cutover"
                  if isinstance(error, FeatureScopeDrift) else "")
        print(f"live feature configuration rejected error_class={type(error).__name__}{action}", file=sys.stderr)
        return 2
    except Exception as error:
        print(f"live feature ingest failed error_class={type(error).__name__}", file=sys.stderr)
        return 1


def main() -> int:
    ctx = _get_params()
    session = ctx["session"]
    p = ctx["params"]
    ingest_mode = str(p.get("INGEST_MODE") or "raw").strip().lower()
    if ingest_mode not in {"raw", "feature", "live", "live_feature"}:
        print("INGEST_MODE must be raw, feature, live, or live_feature", file=sys.stderr)
        return 2
    health_mode = str(p.get("HEALTH_CHECK_ONLY", "false")).strip().lower()
    if health_mode not in {"true", "false"}:
        print("HEALTH_CHECK_ONLY must be true or false", file=sys.stderr)
        return 2
    health_check_only = health_mode == "true"
    metrics_mode = str(p.get("RUNTIME_METRICS", "false")).strip().lower()
    if metrics_mode not in {"true", "false"}:
        print("RUNTIME_METRICS must be true or false", file=sys.stderr)
        return 2
    if metrics_mode == "false" and p.get("RUNTIME_METRICS_ID") is not None:
        print("RUNTIME_METRICS_ID requires RUNTIME_METRICS=true", file=sys.stderr)
        return 2
    if metrics_mode == "true" and p.get("RUNTIME_METRICS_ID") is None:
        print("RUNTIME_METRICS requires an explicit RUNTIME_METRICS_ID", file=sys.stderr)
        return 2
    if metrics_mode == "true" and ingest_mode == "live":
        config_parameters = [p.get("LIVE_CONFIG"), p.get("LIVE_CONFIG_ID")]
        if sum(value is not None for value in config_parameters) != 1:
            print("RUNTIME_METRICS requires exactly one explicit live config", file=sys.stderr)
            return 2
    if metrics_mode == "true" and (ingest_mode not in {"raw", "live"} or health_check_only):
        print("RUNTIME_METRICS is available only for raw and live ingestion", file=sys.stderr)
        return 2
    if metrics_mode == "true" and (
        session is None
        or not isinstance(p.get("RUNTIME_METRICS_ID"), str)
        or not re.fullmatch(r"[0-9a-f]{32}", p["RUNTIME_METRICS_ID"])
    ):
        print(
            "RUNTIME_METRICS requires a Snowpark session and 32 lowercase hexadecimal RUNTIME_METRICS_ID",
            file=sys.stderr,
        )
        return 2
    if ingest_mode == "live":
        metrics_id = p.get("RUNTIME_METRICS_ID")
        runtime_metrics = RuntimeMetrics(metrics_id) if metrics_mode == "true" else None
        return _main_live(session, p, health_check_only, runtime_metrics)
    if ingest_mode == "live_feature":
        return _main_live_feature(session, p, health_check_only)
    if ingest_mode == "feature" and health_check_only:
        ingest_mode = "raw"
    if ingest_mode == "feature":
        if session is None:
            print("Snowpark session required for feature mode", file=sys.stderr)
            return 2
        try:
            feature_manifest = load_feature_manifest(
                str(p.get("FEATURE_MANIFEST") or FEATURE_MANIFEST_VERSION),
                bau_day=_bau_day_param(p.get("BAU_DAY")),
            )
        except ValueError as error:
            print(f"invalid feature manifest selection: {error}", file=sys.stderr)
            return 2
        try:
            route = feature_manifest.route(str(p.get("FEATURE_ROUTE_ID") or "")) if p.get("FEATURE_ROUTE_ID") else None
            if route is None and p.get("FEATURE_ROUTE_ID"):
                raise ValueError("unknown pinned feature route")
            replay_mode = p.get("REPLAY_MODE")
            source_dataset_id = p.get("FEATURE_SOURCE_DATASET_ID")
            if p.get("INCIDENT_ID") and p["INCIDENT_ID"] != feature_manifest.incident_id:
                raise ValueError("incident id does not match the feature manifest")
            if (
                str(p.get("OBSERVE_BASE_URL") or "").rstrip("/") != APPROVED_OBSERVE_BASE_URL
                or str(p.get("OBSERVE_CUSTOMER_ID") or "") != APPROVED_OBSERVE_CUSTOMER_ID
            ):
                print("invalid approved endpoint configuration", file=sys.stderr)
                return 2
            if route is not None and replay_mode is not None and replay_mode not in route.replay_modes:
                raise ValueError("replay mode is not enabled for the pinned feature route")
            route_manifest = load_route_manifest(version="qoe-v1-e2e-sample")
            token, _ = read_cred(_SECRET_ALIAS)
            client = ObserveClient(
                session=_TimeoutNormalizingSession(requests.Session()),
                sleep=__import__("time").sleep,
                base_url=str(p["OBSERVE_BASE_URL"]),
                customer_id=str(p["OBSERVE_CUSTOMER_ID"]),
                token=token,
                row_count=int(p["ROW_COUNT"]),
                read_timeout=FEATURE_READ_TIMEOUT_SECONDS,
            )
            result = run_feature_mode(
                client=client,
                sql_executor=_SnowparkSqlExecutor(session),
                route_manifest=route_manifest,
                feature_manifest=feature_manifest,
                route_id=route.route_id if route else None,
                replay_mode=replay_mode,
                source_dataset_id=source_dataset_id,
            )
            print(
                f"feature_status={result['status']} materializations={len(result['materializations'])} "
                f"row_count={result['row_count']} row_set_hash={result['row_set_hash']}"
            )
            return 0 if result["status"] == "COMPLETED" else 1
        except Exception as error:
            print(f"feature ingest failed error_class={type(error).__name__}", file=sys.stderr)
            return 1
    requested_run_id = p.get("RUN_ID")
    if requested_run_id is not None and (
        not isinstance(requested_run_id, str) or not re.fullmatch(r"[0-9a-f]{32}", requested_run_id)
    ):
        print("RUN_ID must be a 32-character lowercase hexadecimal invocation identifier", file=sys.stderr)
        return 2
    metrics_id = p.get("RUNTIME_METRICS_ID")
    runtime_metrics = RuntimeMetrics(metrics_id) if metrics_mode == "true" else None
    required = ("WINDOW_START_UTC", "WINDOW_END_UTC")
    if not health_check_only:
        required = ("DATASET_ID", *required)
    missing = [key for key in required if not p[key]]
    if missing:
        print(f"missing required parameters: {missing}", file=sys.stderr)
        return 2
    if session is None:
        print(
            "Snowpark session required; API credentials are available only through the approved bound Snowflake secret",
            file=sys.stderr,
        )
        return 2
    try:
        window = Window(start=_parse_utc(p["WINDOW_START_UTC"]), end=_parse_utc(p["WINDOW_END_UTC"]))
    except (TypeError, ValueError):
        print("invalid UTC window parameters", file=sys.stderr)
        return 2

    try:
        route_manifest = load_route_manifest(version=str(p["MANIFEST_VERSION"]))
    except (TypeError, ValueError):
        print("MANIFEST_VERSION does not match a packaged route manifest", file=sys.stderr)
        return 2
    if not health_check_only and route_manifest.incident_window and p.get("INCIDENT_ID") != route_manifest.incident_id:
        print("INCIDENT_ID must match the incident-scoped manifest", file=sys.stderr)
        return 2
    if not p["OBSERVE_BASE_URL"] or not p["OBSERVE_CUSTOMER_ID"]:
        print("approved Observe endpoint configuration is required", file=sys.stderr)
        return 2
    if (
        str(p["OBSERVE_BASE_URL"]).rstrip("/") != APPROVED_OBSERVE_BASE_URL
        or str(p["OBSERVE_CUSTOMER_ID"]) != APPROVED_OBSERVE_CUSTOMER_ID
    ):
        print("invalid approved Observe endpoint configuration", file=sys.stderr)
        return 2
    try:
        base_url = validate_tenant_url(str(p["OBSERVE_BASE_URL"]))
    except (TypeError, ValueError):
        print("invalid approved Observe endpoint configuration", file=sys.stderr)
        return 2

    route: RouteEntry | None = None
    dataset_id: str | None = None
    requested_opal = str(p.get("OPAL_PIPELINE") or "")
    if not health_check_only:
        dataset_id = str(p["DATASET_ID"])
        try:
            route = route_manifest.route_for(dataset_id, route_id=p.get("ROUTE_ID"))
        except KeyError:
            print("dataset is not present in the packaged route manifest", file=sys.stderr)
            return 2
        if dataset_id not in route_manifest.run_dataset_ids:
            print("dataset is not enabled for this manifest version", file=sys.stderr)
            return 2
        try:
            _validate_requested_opal(route, requested_opal)
        except ValueError:
            print("OPAL must match the manifest-approved filter-only predicate", file=sys.stderr)
            return 2

    try:
        if health_check_only:
            if p.get("REFERENCE_WINDOW_END_UTC") is not None:
                raise ValueError("reference_end requires a current_5m route")
        elif route is not None:
            window = _route_window(
                route,
                window,
                reference_end=p.get("REFERENCE_WINDOW_END_UTC"),
                incident_window=route_manifest.incident_window,
            )
    except (TypeError, ValueError) as error:
        if "incident window" in str(error):
            print("requested window does not match the manifest incident window", file=sys.stderr)
        else:
            print("invalid REFERENCE_WINDOW_END_UTC for route", file=sys.stderr)
        return 2

    sql_executor = None if health_check_only else _SnowparkSqlExecutor(session, runtime_metrics)
    if runtime_metrics is not None and sql_executor is not None:
        sql_executor = TimedSqlExecutor(sql_executor, runtime_metrics)
    run_id = requested_run_id or new_run_id()
    if sql_executor is not None:
        _check_run_alerts(sql_executor, p, run_id, datetime.now(timezone.utc))
    try:
        token, _ = read_cred(_SECRET_ALIAS)
        http = requests.Session()
        observe_session = _TimeoutNormalizingSession(http, runtime_metrics)
        client = ObserveClient(
            session=observe_session,
            sleep=__import__("time").sleep,
            base_url=base_url,
            customer_id=p["OBSERVE_CUSTOMER_ID"],
            token=token,
            row_count=int(p["ROW_COUNT"]),
        )

        if health_check_only:
            try:
                report = health_check(
                    client=client,
                    manifest=route_manifest,
                    window=window,
                    max_rows_per_dataset=int(p["HEALTH_CHECK_ROW_COUNT"]),
                )
            except (TypeError, ValueError):
                print("invalid health-check row limit or window", file=sys.stderr)
                return 2
            print(_health_check_summary(report, route_manifest))
            return 0 if report.status == "success" else 1

        if route is None or dataset_id is None:
            print("dataset route resolution failed", file=sys.stderr)
            return 2
        route_window = window
        try:
            opal, scope_kind, scope_hash = _route_scope(
                client,
                route,
                route_manifest,
                route_window,
                requested_opal=requested_opal,
            )
        except Exception as error:
            error_class = error.error_class.value if isinstance(error, IngestError) else "other"
            print(f"scope preparation failed error_class={error_class}", file=sys.stderr)
            return 1
        manifest = load_manifest(
            {
                "version": route_manifest.version,
                "route_id": route.route_id or dataset_id,
                "required_fields": list(route.scope.get("approved_fields", ())),
                "approved_fields": tuple(route.scope.get("approved_fields", ())),
                "approved_opal_sha256": route.scope.get("approved_opal_sha256"),
                "scope_version": route_manifest.scope_version or route_manifest.version,
                "scope_kind": scope_kind,
                "scope_hash": scope_hash,
                "approved_filter": opal or None,
            }
        )
        print(f"manifest_version={manifest.version} scope_kind={scope_kind} scope_hash={scope_hash}")
        started_at = datetime.now(timezone.utc)
        initial_watermark = _load_watermark(session, dataset_id, manifest, p.get("INCIDENT_ID"), route_window)
        result = run(
            client=client,
            sql_executor=sql_executor,
            manifest=manifest,
            window=route_window,
            incident_id=p.get("INCIDENT_ID"),
            run_id=run_id,
            initial_watermark=initial_watermark,
            dataset_id=dataset_id,
            started_at=started_at,
            opal=opal,
            edge_site_prefixes=tuple(route_manifest.site_scope.get("owned_edge_prefixes", E2E_EDGE_PREFIXES)),
        )
        print(
            f"run_id={result.run_id} status={result.status} "
            f"pages={result.pages_fetched} rows_landed={result.rows_landed} "
            f"rows_skipped_duplicate={result.rows_skipped_duplicate}"
        )
        return 0 if result.status == "success" else 1
    finally:
        if sql_executor is not None:
            _check_run_alerts(sql_executor, p, run_id, datetime.now(timezone.utc))
        if runtime_metrics is not None:
            _emit_runtime_metrics(session, runtime_metrics)


if __name__ == "__main__":
    raise SystemExit(main())
