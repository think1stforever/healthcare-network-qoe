from __future__ import annotations

import json
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Protocol

from observe_ingest.feature_site_resolution import parse_utc_datetime
from observe_ingest.hashing import (
    build_context_hash,
    build_feature_context_hash,
    build_feature_materialization_id,
    build_feature_row_set_hash,
    build_feature_scope_hash,
    feature_source_dataset_ids,
    payload_hash,
)
from observe_ingest.live_features import (
    AUDIT_FIELDS,
    BUNDLE_SHA256,
    COUNTER_FIELDS,
    GRAINS,
    WIRELESS_IDENTITY_FIELDS,
    PreparedFeatureBatch,
    build_native_input_query,
    load_live_feature_bundle,
    render_scoped_query,
)
from observe_ingest.live_progress import SnowflakeProgressStore
from observe_ingest.live_runtime import (
    COMPLETE_STATUSES,
    BucketWork,
    MaterializationReceipt,
    ProgressStore,
    validate_bucket_start,
)
from observe_ingest.live_target import qualified_live_target, validate_snowflake_context
from observe_ingest.snowflake_sql import FEATURE_CANONICAL_ROW_EXPRESSIONS, FEATURE_ROW_SET_HASH_AGGREGATE
from observe_ingest.types import Window

MATERIALIZATION = qualified_live_target("QOE_LIVE_FEAT_MATERIALIZATION")
SOURCE_LINEAGE = qualified_live_target("QOE_LIVE_FEAT_SOURCE_LINEAGE")
SOURCE_KIND = "DIRECT_DERIVED_OBSERVE_EXPORT_NOT_RAW_TELEMETRY_LANDING"
PROOF_VERSION = "qoe-live-derived-native-input-full-identity-v4.1"
BATCH_ROW_LIMIT = 500
BATCH_BYTE_LIMIT = 1_048_576
WHOLE_INPUT_BYTE_LIMIT = 8_388_608

MATERIALIZATION_COLUMN_TYPES = {
    "feature_materialization_id": "VARCHAR(64)",
    "feature_name": "VARCHAR(64)",
    "feature_table": "VARCHAR(128)",
    "feature_version": "VARCHAR(64)",
    "query_version": "VARCHAR(64)",
    "opal_sha256": "VARCHAR(64)",
    "feature_context_hash": "VARCHAR(64)",
    "feature_scope_hash": "VARCHAR(64)",
    "source_dataset_ids": "ARRAY",
    "route_id": "VARCHAR(64)",
    "scope_hash": "VARCHAR(64)",
    "manifest_version": "VARCHAR(64)",
    "mode": "VARCHAR(16)",
    "cycle_id": "VARCHAR(64)",
    "attempt_id": "VARCHAR(64)",
    "ingest_run_id": "VARCHAR(64)",
    "replay_mode": "VARCHAR(16)",
    "window_start_utc": "TIMESTAMP_NTZ",
    "window_end_utc": "TIMESTAMP_NTZ",
    "source_start_utc": "TIMESTAMP_NTZ",
    "source_end_utc": "TIMESTAMP_NTZ",
    "source_kind": "VARCHAR(128)",
    "proof_version": "VARCHAR(128)",
    "status": "VARCHAR(24)",
    "row_count": "NUMBER(38,0)",
    "row_set_hash": "VARCHAR(64)",
    "python_input_rows_hash": "VARCHAR(64)",
    "coverage_status": "VARCHAR(32)",
    "proof": "VARIANT",
    "started_at_utc": "TIMESTAMP_NTZ",
    "completed_at_utc": "TIMESTAMP_NTZ"
}

LINEAGE_COLUMN_TYPES = {
    "feature_materialization_id": "VARCHAR(64)",
    "feature_table": "VARCHAR(128)",
    "feature_version": "VARCHAR(64)",
    "opal_sha256": "VARCHAR(64)",
    "feature_context_hash": "VARCHAR(64)",
    "source_dataset_id": "VARCHAR(32)",
    "route": "VARCHAR(64)",
    "source_ordinal": "NUMBER(10,0)",
    "scope_kind": "VARCHAR(64)",
    "scope_version": "VARCHAR(64)",
    "scope_hash": "VARCHAR(64)",
    "context_hash": "VARCHAR(64)",
    "ingest_run_id": "VARCHAR(64)",
    "source_detail": "VARIANT",
    "created_at_utc": "TIMESTAMP_NTZ"
}


class FeatureSqlExecutor(Protocol):
    def execute(self, sql: str, params: dict[str, Any]) -> int: ...
    def fetch_all(self, sql: str, params: dict[str, Any]) -> Sequence[Mapping[str, Any]]: ...


class FeatureProofError(ValueError):
    pass


class FeaturePublicationError(RuntimeError):
    def __init__(self, receipt: CompletedFeatureReceipt, error_class: str):
        super().__init__("feature materialization committed; progress publication failed: " + error_class)
        self.receipt = receipt
        self.error_class = error_class


@dataclass(frozen=True)
class CompletedFeatureReceipt:
    status: str
    ingest_run_id: str
    row_count: int
    row_set_hash: str
    feature_materialization_id: str
    feature_name: str
    feature_table: str
    feature_version: str
    feature_context_hash: str
    feature_scope_hash: str
    source_kind: str
    proof_version: str
    coverage_status: str
    proof: dict[str, Any]

    def as_runtime_receipt(self) -> MaterializationReceipt:
        return MaterializationReceipt(self.status, self.ingest_run_id, self.row_count, self.row_set_hash)


@dataclass(frozen=True)
class FeatureWriteOutcome:
    feature_name: str
    status: str
    receipt: CompletedFeatureReceipt | None
    error_class: str | None = None
    failure_recording_error_class: str | None = None


@dataclass(frozen=True)
class FeatureBucketResult:
    status: str
    outcomes: tuple[FeatureWriteOutcome, ...]
    coverage_status: str
    data_coverage_complete: bool
    metric_completeness: str = "NOT_ATTESTED"


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def _digest(value: Any) -> str:
    return payload_hash(_json(value).encode())


def _stamp(value: Any) -> str:
    parsed = parse_utc_datetime(value)
    if parsed is None:
        raise FeatureProofError("required feature timestamp is missing")
    return parsed.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _sha(value: Any) -> str:
    if not isinstance(value, str) or re.fullmatch("[0-9a-f]{64}", value) is None:
        raise FeatureProofError("feature proof requires a lowercase SHA-256 digest")
    return value


def _integer(value: Any) -> int:
    if type(value) not in (int, Decimal) or not Decimal(value).is_finite() or value != int(value):
        raise FeatureProofError("feature count must be an exact integer")
    return int(value)


def _structured(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _structured(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_structured(item) for item in value]
    if isinstance(value, Decimal):
        return int(value) if value == int(value) else float(value)
    return value


def _typed_row(row: Mapping[str, Any], types: Mapping[str, str], required: Sequence[str], *,
               from_sql: bool = False) -> dict[str, Any]:
    if set(row) != set(types):
        raise FeatureProofError("feature row columns do not match the reviewed typed contract")
    result = {}
    for name, kind in types.items():
        value = row[name]
        if value is None:
            if name in required:
                raise FeatureProofError("required feature column is null: " + name)
        elif kind.startswith("VARCHAR"):
            if not isinstance(value, str):
                raise FeatureProofError("feature string column changed type")
            size = re.search(r"\((\d+)\)", kind)
            if size is not None and len(value) > int(size.group(1)):
                raise FeatureProofError("feature string exceeds the reviewed column size")
        elif kind == "TIMESTAMP_NTZ":
            value = _stamp(value)
        elif kind.startswith("NUMBER") or kind == "INTEGER":
            value = _integer(value)
            precision = int(kind.split("(")[1].split(",")[0]) if "(" in kind else 38
            if abs(value) >= 10 ** precision:
                raise FeatureProofError("feature integer exceeds the reviewed column precision")
        elif kind == "FLOAT":
            if type(value) not in (int, float, Decimal) or not math.isfinite(float(value)):
                raise FeatureProofError("feature FLOAT must be finite and numeric, not boolean")
            value = float(value)
        elif kind == "BOOLEAN":
            if type(value) is not bool:
                raise FeatureProofError("feature boolean changed type")
        elif kind in {"ARRAY", "VARIANT"}:
            value = json.loads(value) if from_sql and isinstance(value, str) else value
            value = _structured(value)
            if kind == "ARRAY" and not isinstance(value, list):
                raise FeatureProofError("feature array changed type")
            _json(value)
        else:
            raise FeatureProofError("unsupported reviewed column type")
        result[name] = value
    return result


def _rows(sql_executor: FeatureSqlExecutor, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    return [{str(key).lower(): value for key, value in row.items()} for row in sql_executor.fetch_all(sql, params)]


def _check_context(sql_executor: FeatureSqlExecutor) -> None:
    rows = _rows(sql_executor, "SELECT CURRENT_DATABASE() AS DATABASE, CURRENT_SCHEMA() AS SCHEMA, "
                 "CURRENT_WAREHOUSE() AS WAREHOUSE", {})
    if len(rows) != 1:
        raise FeatureProofError("feature writer requires one native session context")
    validate_snowflake_context(**rows[0])


def _route_for_work(work: BucketWork, bundle: Mapping[str, Any]) -> dict[str, Any]:
    name = work.identity.route_id
    if name not in bundle["routes"] or work.identity.manifest_version != bundle["version"]:
        raise FeatureProofError("feature work requires the reviewed derived route and manifest identity")
    if work.identity.mode != "live" or work.kind not in {"forward", "repair"}:
        raise FeatureProofError("feature work must be an explicit live forward or repair attempt")
    _sha(work.identity.scope_hash)
    validate_bucket_start(work.output_window.start)
    route = bundle["routes"][name]
    if (work.output_window.end - work.output_window.start != timedelta(seconds=bundle["bucket_seconds"])
            or work.source_window != Window(
                work.output_window.start - timedelta(seconds=route["lead_in_seconds"]), work.output_window.end)):
        raise FeatureProofError("feature output/source windows must retain the reviewed five-minute clock and lead-in")
    for value in (work.cycle_id, work.attempt_id):
        if not isinstance(value, str) or not value.strip() or len(value) > 64:
            raise FeatureProofError("feature attempt and cycle IDs must be explicit")
    return route


def _validate_source_proof(work: BucketWork, prepared: PreparedFeatureBatch,
                           bundle: Mapping[str, Any], route: Mapping[str, Any]) -> None:
    proof = prepared.proof
    if (proof.get("status") != "PREPARED_NOT_MATERIALIZED" or proof.get("source_kind") != SOURCE_KIND
            or proof.get("bundle_sha256") != BUNDLE_SHA256
            or proof.get("feature_version") != bundle["feature_version"]
            or proof.get("required_before_publication") != bundle["hash_encoding_contract"]
            or proof.get("packet_counter_policy") != bundle["packet_counter_policy"]):
        raise FeatureProofError("prepared feature proof is not the reviewed current-v4 adapter input")
    if not isinstance(proof.get("coverage"), dict) or not isinstance(proof.get("reconciliation"), dict):
        raise FeatureProofError("prepared feature proof is missing scope reconciliation and coverage")
    reconciliation = proof["reconciliation"]
    if (not {"hash", "classification_hash", "domains", "source_outcomes", "alias_ambiguities"}.issubset(reconciliation)
            or reconciliation["hash"] != _digest({key: value for key, value in reconciliation.items() if key != "hash"})
            or proof.get("source_response_hash") != _digest(proof.get("executions"))):
        raise FeatureProofError("prepared source response/reconciliation evidence changed")
    if not isinstance(proof.get("executions"), list):
        raise FeatureProofError("prepared source execution evidence is missing")
    audits = proof.get("audits")
    if prepared.feature_name.startswith("sdwan_"):
        if not isinstance(audits, dict) or set(audits) != {"multiplicity", "post_reduction"}:
            raise FeatureProofError("prepared network multiplicity/post-reduction audits are missing")
        for name, values in audits.items():
            if (set(values) != set(AUDIT_FIELDS) or any(_integer(value) < 0 for value in values.values())
                    or values["conflicting_series_times"] or values["mixed_null_nonnull_series_times"]
                    or name == "post_reduction" and values["repeated_series_times"]):
                raise FeatureProofError("prepared network audit is incomplete or not conflict-free")
    elif audits != {}:
        raise FeatureProofError("non-network prepared proof contains unexpected network audits")
    diagnostics = proof.get("counter_diagnostics")
    if "counter_query_file" in route:
        if (not isinstance(diagnostics, dict)
                or set(diagnostics) != set(COUNTER_FIELDS) | {"min_interval_s", "max_interval_s"}
                or any(_integer(diagnostics[field]) < 0 for field in COUNTER_FIELDS)
                or any(value is not None and (type(value) not in (int, float) or not math.isfinite(value))
                       for value in (diagnostics["min_interval_s"], diagnostics["max_interval_s"]))):
            raise FeatureProofError("prepared packet-counter diagnostic contract is incomplete")
    elif diagnostics is not None:
        raise FeatureProofError("prepared proof has unexpected packet-counter diagnostics")
    identities = prepared.source_identities
    if (feature_source_dataset_ids(identities) != sorted(route["source_dataset_ids"], key=int)
            or len(identities) != len(route["source_dataset_ids"])
            or build_feature_context_hash(identities) != prepared.context_hash):
        raise FeatureProofError("prepared source identities/context do not match the reviewed route")
    expected_kind = ("global_guard_aggregate" if prepared.feature_name == "qoe_collector_guard_5m"
                     else "current_source_immutable_ids")
    for ordinal, identity in enumerate(identities):
        if (identity.get("source_ordinal") != ordinal
                or identity["source_dataset_id"] != route["source_dataset_ids"][ordinal]
                or identity["route_id"] != work.identity.route_id or identity["scope_kind"] != expected_kind
                or identity["scope_version"] != bundle["version"]
                or identity["scope_hash"] != work.identity.scope_hash):
            raise FeatureProofError("prepared source identity does not match work")
        detail = identity.get("source_detail")
        if not isinstance(detail, dict) or detail.get("reconciliation_hash") != reconciliation["hash"]:
            raise FeatureProofError("source lineage is missing the original reconciliation reference")
        _sha(detail.get("site_metadata_hash"))
        _sha(detail.get("inventory_hash"))
        context = build_context_hash(
            source_dataset_id=identity["source_dataset_id"], route_id=work.identity.route_id,
            manifest_version=bundle["version"], incident_id=bundle["incident_id"],
            window=work.output_window if identity["source_dataset_id"] == "41000002" else work.source_window,
            scope_hash=work.identity.scope_hash,
        )
        expected = _digest({"request_context": context, "source_response_hash": proof["source_response_hash"],
                            "inventory_hash": detail["inventory_hash"],
                            "reference_as_of": _stamp(proof.get("reference_as_of_utc")),
                            "reconciliation_hash": reconciliation["hash"], "bundle_hash": BUNDLE_SHA256})
        if identity["context_hash"] != expected:
            raise FeatureProofError("prepared source context no longer binds the original adapter proof")


def _validate_prepared(work: BucketWork, prepared: PreparedFeatureBatch,
                       bundle: Mapping[str, Any]) -> dict[str, Any]:
    route = _route_for_work(work, bundle)
    if (not isinstance(prepared, PreparedFeatureBatch) or prepared.feature_name != work.identity.route_id
            or prepared.target_table != qualified_live_target(route["target_table"])):
        raise FeatureProofError("prepared feature identity or target does not match reviewed derived work")
    _validate_source_proof(work, prepared, bundle, route)
    if build_feature_row_set_hash(prepared.rows) != prepared.proof.get("python_output_rows_hash"):
        raise FeatureProofError("prepared output rows changed after the original adapter input proof")
    types = {field: route["column_types"][field] for field in route["output_fields"]}
    for row in prepared.rows:
        clean = _typed_row(row, types, route["required_fields"])
        if (clean["bucket_start_utc"] != _stamp(work.output_window.start)
                or clean["bucket_end_utc"] != _stamp(work.output_window.end)
                or clean["tick_end_utc"] != _stamp(work.output_window.end)
                or clean["replay_mode"] != bundle["replay_mode"] or clean["arrival_cutoff_utc"] is not None):
            raise FeatureProofError("prepared feature replay/window metadata changed")
    _grains(prepared.feature_name, prepared.rows)
    _validate_coverage(prepared, route)
    _execution_lineage(work, prepared, bundle, route)
    return route


def _grains(name: str, rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    fields = GRAINS[name]
    keys = [{field: row[field] for field in fields} for row in rows]
    if (any(any(value is None for value in key.values()) for key in keys)
            or len({_json(key) for key in keys}) != len(keys)):
        raise FeatureProofError("feature input grains must be non-null and unique across all batches")
    return keys


def _validate_coverage(prepared: PreparedFeatureBatch, route: Mapping[str, Any]) -> None:
    name, proof = prepared.feature_name, prepared.proof
    coverage, reconciliation = proof["coverage"], proof["reconciliation"]
    if type(coverage.get("quarantined_network_count")) is not int or coverage["quarantined_network_count"] < 0:
        raise FeatureProofError("prepared coverage must retain the inventory quarantine count")
    if name == "qoe_collector_guard_5m":
        if {row["source_family"] for row in prepared.rows} != {"SDWAN_EDGE", "WIRELESS_SITE"}:
            raise FeatureProofError("prepared global guard must retain both source families")
        expected_ids, missing = None, []
    else:
        domain = "sdwan" if name.startswith("sdwan_") else "wireless"
        eligible = {row["native_id"] for row in reconciliation["source_outcomes"]
                    if row["domain"] == domain and row["feature_eligible"]}
        key_field = "edge_id" if domain == "sdwan" else "site_id"
        actual_ids = {row[key_field] for row in prepared.rows}
        if not actual_ids.issubset(eligible) or domain == "wireless" and actual_ids != eligible:
            raise FeatureProofError("feature rows must retain exactly the prepared eligible native identity scope")
        if domain == "wireless":
            measurements = set(route["output_fields"]) - set(WIRELESS_IDENTITY_FIELDS) - {
                "site_code", "bucket_start_utc", "bucket_end_utc", "tick_end_utc", "replay_mode",
                "arrival_cutoff_utc", "n_site_samples",
            }
            for row in prepared.rows:
                if (_integer(row["n_site_samples"]) < 0
                        or row["model_series_id"] != f"wireless:41000003:{row['site_id']}"
                        or row["site_code"] != row["source_site_code"]
                        or row["n_site_samples"] == 0 and any(row[field] is not None for field in measurements)):
                    raise FeatureProofError("missing wireless polls require zero samples and NULL measures per UUID")
        present = {row[key_field] for row in prepared.rows if domain == "sdwan" or row["n_site_samples"] > 0}
        expected_ids, missing = len(eligible), sorted(eligible - present)
        if any(coverage.get(field) != value for field, value in reconciliation["domains"][domain].items()):
            raise FeatureProofError("prepared coverage lost the original unresolved/native denominator")
    expected = {"expected_series_count": expected_ids, "missing_series_count": len(missing),
                "missing_series_hash": _digest(missing),
                "reason": "NO_POLL_IN_OUTPUT_BUCKET" if missing and name == "wireless_site_5m"
                else "NO_ENTIRE_SERIES_FILL" if missing else None}
    if any(coverage.get(field) != value for field, value in expected.items()):
        raise FeatureProofError("prepared coverage cannot hide missing source series or fabricate completeness")


def _query_files(name: str, route: Mapping[str, Any]) -> list[str]:
    queries = (["network_multiplicity_audit.opal", "network_post_reduction_audit.opal"]
               if name.startswith("sdwan_") else [])
    queries.append(route["query_file"])
    if "counter_query_file" in route:
        queries.append(route["counter_query_file"])
    return queries


def _query_contract(name: str, bundle: Mapping[str, Any], route: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "bundle_sha256": BUNDLE_SHA256, "manifest_version": bundle["version"],
        "feature_version": bundle["feature_version"], "feature_name": name,
        "bindings": route["bindings"], "source_dataset_ids": route["source_dataset_ids"],
        "lead_in_seconds": route["lead_in_seconds"],
        "templates": [{"query_file": filename,
                       **{key: value for key, value in bundle["queries"][filename].items() if key != "text"}}
                      for filename in _query_files(name, route)],
    }


def _execution_lineage(work: BucketWork, prepared: PreparedFeatureBatch, bundle: Mapping[str, Any],
                       route: Mapping[str, Any]) -> list[dict[str, Any]]:
    name = prepared.feature_name
    domain = "sdwan" if name.startswith("sdwan_") else "wireless"
    native_ids = sorted({row["native_id"] for row in prepared.proof["reconciliation"]["source_outcomes"]
                         if row["domain"] == domain and row["feature_eligible"]})
    size = route["cohort_size"]
    cohorts = [()] if size is None else [native_ids[index:index + size] for index in range(0, len(native_ids), size)]
    expected = []
    for filename in _query_files(name, route):
        query = bundle["queries"][filename]
        bindings = (("src", "41000001"),) if filename.startswith("network_") else route["bindings"]
        for cohort in cohorts:
            expected.append({"query_file": filename, "template_sha256": query["template_sha256"],
                             "query_sha256": payload_hash(render_scoped_query(query, cohort).encode()),
                             "source_dataset_ids": [dataset for _, dataset in bindings],
                             "window_start_utc": _stamp(work.source_window.start),
                             "window_end_utc": _stamp(work.source_window.end)})
    executions = prepared.proof["executions"]
    if len(expected) != len(executions):
        raise FeatureProofError("prepared executions do not cover every reviewed native-ID query cohort")
    for index, (entry, execution) in enumerate(zip(expected, executions)):
        compared = {"opal_sha256": entry["query_sha256"], **{field: entry[field] for field in (
            "source_dataset_ids", "window_start_utc", "window_end_utc")}}
        if any(execution.get(field) != value for field, value in compared.items()):
            raise FeatureProofError("prepared query hash/window differs from reviewed rendered native-ID cohort")
        entry.update(execution_index=index, row_count=_integer(execution["row_count"]),
                     response_hash=_sha(execution["response_hash"]))
    return expected


def _limits(row_limit: int, batch_bytes: int, whole_bytes: int) -> None:
    for limit, maximum in ((row_limit, BATCH_ROW_LIMIT), (batch_bytes, BATCH_BYTE_LIMIT),
                            (whole_bytes, WHOLE_INPUT_BYTE_LIMIT)):
        if type(limit) is not int or not 0 < limit <= maximum:
            raise FeatureProofError("native feature INPUT limits must be positive and cannot exceed reviewed bounds")


def _metadata(work: BucketWork, prepared: PreparedFeatureBatch, bundle: Mapping[str, Any],
              route: Mapping[str, Any], run_id: str, started: str) -> dict[str, Any]:
    if not isinstance(run_id, str) or not run_id.strip() or len(run_id) > 64:
        raise FeatureProofError("feature ingest_run_id must be explicit")
    opal_hash = _digest(_query_contract(prepared.feature_name, bundle, route))
    materialization_id = build_feature_materialization_id(
        feature_table=route["logical_table"], feature_version=bundle["feature_version"], opal_sha256=opal_hash,
        feature_context_hash=prepared.context_hash, replay_mode=bundle["replay_mode"],
        window=work.output_window, ingest_run_id=run_id,
    )
    return {
        "feature_materialization_id": materialization_id, "feature_name": prepared.feature_name,
        "feature_table": route["target_table"], "feature_version": bundle["feature_version"],
        "query_version": bundle["version"], "opal_sha256": opal_hash, "feature_context_hash": prepared.context_hash,
        "feature_scope_hash": build_feature_scope_hash(prepared.source_identities),
        "source_dataset_ids": feature_source_dataset_ids(prepared.source_identities),
        **asdict(work.identity), "cycle_id": work.cycle_id, "attempt_id": work.attempt_id, "ingest_run_id": run_id,
        "replay_mode": bundle["replay_mode"], "window_start_utc": _stamp(work.output_window.start),
        "window_end_utc": _stamp(work.output_window.end), "source_start_utc": _stamp(work.source_window.start),
        "source_end_utc": _stamp(work.source_window.end), "source_kind": SOURCE_KIND, "proof_version": PROOF_VERSION,
        "started_at_utc": started,
    }


def _complete_rows(prepared: PreparedFeatureBatch, route: Mapping[str, Any], metadata: Mapping[str, Any],
                   incident_id: str) -> list[dict[str, Any]]:
    common = {"incident_id": incident_id, "feature_version": metadata["feature_version"],
              "opal_sha256": metadata["opal_sha256"],
              "feature_materialization_id": metadata["feature_materialization_id"],
              "source_dataset_ids": metadata["source_dataset_ids"], "scope_hash": metadata["feature_scope_hash"],
              "context_hash": metadata["feature_context_hash"], "created_at_utc": metadata["started_at_utc"]}
    return [_typed_row({**row, **common}, route["column_types"], route["required_fields"]) for row in prepared.rows]


def _typed_expression(name: str, kind: str) -> str:
    path = f'f.value:"{name}"'
    if kind.startswith("VARCHAR"):
        return f"CASE WHEN IS_NULL_VALUE({path}) THEN NULL::VARCHAR ELSE {path}::VARCHAR END"
    if kind == "VARIANT":
        return f"IFF(IS_NULL_VALUE({path}), NULL, {path})"
    return f"{path}::{kind}"


def _projection(types: Mapping[str, str]) -> str:
    return ",".join(_typed_expression(name, kind) + " AS " + name.upper() for name, kind in types.items())


def _native_projection(route: Mapping[str, Any]) -> str:
    projection = FEATURE_CANONICAL_ROW_EXPRESSIONS[route["logical_table"]]
    if route["logical_table"] == "QOE_FEAT_WIRELESS_SITE_5M":
        projection += "," + ",".join("'" + field + "', F." + field.upper() for field in WIRELESS_IDENTITY_FIELDS)
    return projection


def _input_keys_join(route: Mapping[str, Any], name: str) -> tuple[str, str]:
    fields = GRAINS[name]
    types = {field: route["column_types"][field] for field in fields}
    prefix = ("WITH INPUT_KEYS AS (SELECT " + _projection(types)
              + " FROM TABLE(FLATTEN(INPUT=>PARSE_JSON(%(keys_payload)s))) f), ")
    join = " JOIN INPUT_KEYS E ON " + " AND ".join(f"F.{field.upper()} = E.{field.upper()}" for field in fields)
    return prefix, join


def _native_stored_query(route: Mapping[str, Any], name: str, *, batch: bool = False) -> str:
    prefix, join = _input_keys_join(route, name) if batch else ("WITH ", "")
    return (prefix + "CANONICAL_ROWS AS (SELECT TO_VARCHAR(OBJECT_CONSTRUCT_KEEP_NULL(" + _native_projection(route)
            + ")) AS CANONICAL_ROW_JSON FROM " + qualified_live_target(route["target_table"]) + " F" + join
            + " WHERE F.FEATURE_MATERIALIZATION_ID = %(feature_materialization_id)s) "
            + "SELECT COUNT(F.CANONICAL_ROW_JSON) AS ROW_COUNT, " + FEATURE_ROW_SET_HASH_AGGREGATE
            + " AS ROW_SET_HASH FROM CANONICAL_ROWS F")


def _native_proof(sql_executor: FeatureSqlExecutor, query: str, params: dict[str, Any],
                  expected_count: int) -> dict[str, Any]:
    rows = _rows(sql_executor, query, params)
    if len(rows) != 1 or _integer(rows[0]["row_count"]) != expected_count:
        raise FeatureProofError("native typed feature count does not match original input")
    return {"row_count": expected_count, "row_set_hash": _sha(rows[0]["row_set_hash"])}


def _readback(sql_executor: FeatureSqlExecutor, route: Mapping[str, Any], name: str,
              params: dict[str, Any], *, batch: bool = False) -> list[dict[str, Any]]:
    prefix, join = _input_keys_join(route, name) if batch else ("", "")
    if prefix:
        prefix = prefix.removesuffix(", ") + " "
    query = (prefix + "SELECT " + ",".join("F." + field.upper() for field in route["column_types"])
             + " FROM " + qualified_live_target(route["target_table"]) + " F" + join
             + " WHERE F.FEATURE_MATERIALIZATION_ID = %(feature_materialization_id)s")
    return [_typed_row(row, route["column_types"], route["required_fields"], from_sql=True)
            for row in _rows(sql_executor, query, params)]


def _semantic_match(expected: Sequence[Mapping[str, Any]], actual: Sequence[Mapping[str, Any]]) -> None:
    if len(expected) != len(actual) or sorted(_json(row) for row in expected) != sorted(_json(row) for row in actual):
        raise FeatureProofError("independent typed semantic readback does not match original INPUT")


def _batches(rows: Sequence[Mapping[str, Any]], row_limit: int, byte_limit: int) -> list[list[dict[str, Any]]]:
    result, batch, size = [], [], 2
    for row in rows:
        row_size = len(_json(row).encode())
        if row_size + 2 > byte_limit:
            raise FeatureProofError("one feature row exceeds the native INPUT batch byte limit")
        if batch and (len(batch) == row_limit or size + row_size + 1 > byte_limit):
            result.append(batch)
            batch, size = [], 2
        size += row_size + int(bool(batch))
        batch.append(dict(row))
    if batch or not rows:
        result.append(batch)
    return result


def _insert(sql_executor: FeatureSqlExecutor, table: str, rows: Sequence[Mapping[str, Any]],
            types: Mapping[str, str]) -> None:
    if not rows:
        return
    sql = (f"INSERT INTO {table} (" + ",".join(field.upper() for field in types) + ") SELECT "
           + _projection(types) + " FROM TABLE(FLATTEN(INPUT=>PARSE_JSON(%(payload)s))) f")
    if sql_executor.execute(sql, {"payload": _json(rows)}) != len(rows):
        raise FeatureProofError("native INSERT affected count does not match feature INPUT")


def _lineage(prepared: PreparedFeatureBatch, metadata: Mapping[str, Any]) -> list[dict[str, Any]]:
    return [{"feature_materialization_id": metadata["feature_materialization_id"],
             "feature_table": metadata["feature_table"], "feature_version": metadata["feature_version"],
             "opal_sha256": metadata["opal_sha256"], "feature_context_hash": metadata["feature_context_hash"],
             "source_dataset_id": identity["source_dataset_id"], "route": identity["route_id"],
             "source_ordinal": identity["source_ordinal"], "scope_kind": identity["scope_kind"],
             "scope_version": identity["scope_version"], "scope_hash": identity["scope_hash"],
             "context_hash": identity["context_hash"], "ingest_run_id": metadata["ingest_run_id"],
             "source_detail": identity["source_detail"], "created_at_utc": metadata["started_at_utc"]}
            for identity in prepared.source_identities]


def _coverage_status(proof: Mapping[str, Any], rows: Sequence[Mapping[str, Any]]) -> str:
    coverage = proof["coverage"]
    gaps = any(coverage.get(field, 0) for field in ("missing_series_count", "excluded_series_count",
                                                   "quarantined_network_count"))
    if coverage.get("expected_series_count") == 0:
        gaps = True
    if coverage.get("expected_series_count") is None:
        gaps = gaps or any(row["reporters_24h"] == 0 for row in rows)
        gaps = gaps or any(domain.get("excluded_series_count", 0)
                           for domain in proof["reconciliation"]["domains"].values())
    return "SOURCE_GAPS_OR_EXCLUSIONS" if gaps else "NO_REPORTED_SOURCE_GAPS"


def _receipt(metadata: Mapping[str, Any]) -> CompletedFeatureReceipt:
    fields = ("ingest_run_id", "row_count", "row_set_hash", "feature_materialization_id",
              "feature_name", "feature_table",
              "feature_version", "feature_context_hash", "feature_scope_hash", "source_kind", "proof_version",
              "coverage_status", "proof")
    return CompletedFeatureReceipt(status="complete" if metadata["row_count"] else "empty_complete",
                                   **{field: metadata[field] for field in fields})


def _assert_new(sql_executor: FeatureSqlExecutor, prepared: PreparedFeatureBatch,
                params: dict[str, Any]) -> None:
    existing = _rows(sql_executor, f"SELECT * FROM {MATERIALIZATION} "
                     "WHERE feature_materialization_id = %(feature_materialization_id)s "
                     "OR ingest_run_id = %(ingest_run_id)s", params)
    if existing:
        raise FeatureProofError("feature materialization/run already exists; use an explicit completed ID or new run")
    for table in (prepared.target_table, SOURCE_LINEAGE):
        rows = _rows(sql_executor, f"SELECT COUNT(*) AS ROW_COUNT FROM {table} "
                     "WHERE feature_materialization_id = %(feature_materialization_id)s", params)
        if len(rows) != 1 or _integer(rows[0]["row_count"]) != 0:
            raise FeatureProofError("feature materialization rows already exist without one completed receipt")


def _check_control_rows(sql_executor: FeatureSqlExecutor, metadata: Mapping[str, Any],
                        lineage: Sequence[Mapping[str, Any]], params: dict[str, Any]) -> None:
    for table, types, expected in ((MATERIALIZATION, MATERIALIZATION_COLUMN_TYPES, [metadata]),
                                   (SOURCE_LINEAGE, LINEAGE_COLUMN_TYPES, lineage)):
        saved = [_typed_row(row, types, tuple(types), from_sql=True) for row in _rows(
            sql_executor, f"SELECT * FROM {table} WHERE feature_materialization_id = %(feature_materialization_id)s",
            params)]
        _semantic_match(expected, saved)


def write_prepared_features(
    sql_executor: FeatureSqlExecutor, work: BucketWork, prepared: PreparedFeatureBatch, *,
    ingest_run_id: str | None = None, progress_store: ProgressStore | None = None,
    reuse_completed_id: str | None = None, batch_row_limit: int = BATCH_ROW_LIMIT,
    batch_byte_limit: int = BATCH_BYTE_LIMIT, whole_input_byte_limit: int = WHOLE_INPUT_BYTE_LIMIT,
) -> CompletedFeatureReceipt:
    bundle = load_live_feature_bundle()
    route = _validate_prepared(work, prepared, bundle)
    _limits(batch_row_limit, batch_byte_limit, whole_input_byte_limit)
    metadata = _metadata(work, prepared, bundle, route, ingest_run_id or work.attempt_id,
                         _stamp(datetime.now(timezone.utc)))
    complete = _complete_rows(prepared, route, metadata, bundle["incident_id"])
    batches = _batches(complete, batch_row_limit, batch_byte_limit)
    _check_context(sql_executor)
    if reuse_completed_id is not None:
        if work.kind != "forward":
            raise FeatureProofError("repair must append a new feature materialization")
        receipt = _verified_completed(sql_executor, work, feature_materialization_id=reuse_completed_id)
        if receipt.feature_context_hash != prepared.context_hash or receipt.proof["adapter_proof"] != prepared.proof:
            raise FeatureProofError("explicit completed ID does not match the supplied original prepared input")
        _publish(progress_store, work, receipt)
        return receipt
    params = {"feature_materialization_id": metadata["feature_materialization_id"],
              "ingest_run_id": metadata["ingest_run_id"], "feature_name": prepared.feature_name}
    _assert_new(sql_executor, prepared, params)
    query = build_native_input_query(route, tuple(route["column_types"]))
    input_proofs = []
    offset = 0
    for batch in batches:
        payload = _json(batch)
        native_input = _native_proof(sql_executor, query, {"payload": payload}, len(batch))
        input_proofs.append({"offset": offset, **native_input, "payload_bytes": len(payload.encode()),
                             "grains": _grains(prepared.feature_name, batch),
                             "python_rows_hash": build_feature_row_set_hash(batch)})
        offset += len(batch)
    whole_payload = _json(complete)
    whole_input = None
    if len(whole_payload.encode()) <= whole_input_byte_limit:
        whole_input = _native_proof(sql_executor, query, {"payload": whole_payload}, len(complete))
    input_python_hash = build_feature_row_set_hash(complete)
    lineage = _lineage(prepared, metadata)
    sql_executor.execute("BEGIN", {})
    try:
        _assert_new(sql_executor, prepared, params)
        for batch, expected in zip(batches, input_proofs):
            _insert(sql_executor, prepared.target_table, batch, route["column_types"])
            batch_params = {**params, "keys_payload": _json(expected["grains"])}
            actual = _native_proof(sql_executor, _native_stored_query(route, prepared.feature_name, batch=True),
                                   batch_params, len(batch))
            if actual["row_set_hash"] != expected["row_set_hash"]:
                raise FeatureProofError("persisted native typed batch hash does not match pre-INSERT INPUT")
            _semantic_match(batch, _readback(sql_executor, route, prepared.feature_name, batch_params, batch=True))
        saved = _readback(sql_executor, route, prepared.feature_name, params)
        _semantic_match(complete, saved)
        actual = _native_proof(sql_executor, _native_stored_query(route, prepared.feature_name), params, len(complete))
        if whole_input is not None and actual != whole_input:
            raise FeatureProofError("whole native materialization does not match pre-INSERT whole INPUT")
        proof = {
            "proof_version": PROOF_VERSION, "source_kind": SOURCE_KIND, "bundle_sha256": BUNDLE_SHA256,
            "hash_encoding_contract": bundle["hash_encoding_contract"], "adapter_proof": prepared.proof,
            "query_contract": _query_contract(prepared.feature_name, bundle, route),
            "query_hash_semantics": "REVIEWED_TEMPLATE_SET_CONTRACT_NOT_ONE_SCOPED_QUERY",
            "execution_lineage": _execution_lineage(work, prepared, bundle, route),
            "source_lineage_hash": build_feature_row_set_hash(lineage),
            "input_batches": input_proofs, "native_whole_input": whole_input, "native_materialization": actual,
            "whole_hash_basis": "PRE_INSERT_WHOLE_TYPED_INPUT" if whole_input is not None
            else "POST_VERIFICATION_METADATA_AFTER_DISJOINT_INPUT_BATCHES_AND_GLOBAL_COUNT",
            "python_input_rows_hash": input_python_hash,
            "semantic_readback": {"row_count": len(saved), "python_rows_hash": build_feature_row_set_hash(saved)},
            "batch_row_limit": batch_row_limit, "batch_byte_limit": batch_byte_limit,
            "whole_input_byte_limit": whole_input_byte_limit, "metric_completeness": "NOT_ATTESTED",
            "work_kind": work.kind,
        }
        metadata.update(status="COMPLETED", row_count=len(complete), row_set_hash=actual["row_set_hash"],
                        python_input_rows_hash=input_python_hash,
                        coverage_status=_coverage_status(prepared.proof, complete),
                        proof=proof, completed_at_utc=_stamp(datetime.now(timezone.utc)))
        metadata = _typed_row(metadata, MATERIALIZATION_COLUMN_TYPES, tuple(MATERIALIZATION_COLUMN_TYPES))
        _insert(sql_executor, SOURCE_LINEAGE, lineage, LINEAGE_COLUMN_TYPES)
        _insert(sql_executor, MATERIALIZATION, [metadata], MATERIALIZATION_COLUMN_TYPES)
        _check_control_rows(sql_executor, metadata, lineage, params)
        sql_executor.execute("COMMIT", {})
    except BaseException:
        sql_executor.execute("ROLLBACK", {})
        raise
    receipt = _receipt(metadata)
    _publish(progress_store, work, receipt)
    return receipt


def _publish(progress_store: ProgressStore | None, work: BucketWork, receipt: CompletedFeatureReceipt) -> None:
    if progress_store is not None:
        try:
            progress_store.complete(work, receipt.as_runtime_receipt())
        except Exception as error:
            raise FeaturePublicationError(receipt, type(error).__name__) from None


def _verified_completed(sql_executor: FeatureSqlExecutor, work: BucketWork, *,
                        feature_materialization_id: str | None = None,
                        runtime_receipt: MaterializationReceipt | None = None) -> CompletedFeatureReceipt:
    bundle = load_live_feature_bundle()
    route = _route_for_work(work, bundle)
    if feature_materialization_id is not None:
        params = {"feature_materialization_id": _sha(feature_materialization_id)}
        predicate = "feature_materialization_id = %(feature_materialization_id)s"
    elif runtime_receipt is not None and runtime_receipt.ingest_run_id:
        params = {"ingest_run_id": runtime_receipt.ingest_run_id}
        predicate = "ingest_run_id = %(ingest_run_id)s"
    else:
        raise FeatureProofError("feature receipt must explicitly identify one completed materialization/run")
    rows = _rows(sql_executor, f"SELECT * FROM {MATERIALIZATION} WHERE {predicate}", params)
    if len(rows) != 1:
        raise FeatureProofError("feature receipt requires exactly one native completed materialization")
    metadata = _typed_row(rows[0], MATERIALIZATION_COLUMN_TYPES, tuple(MATERIALIZATION_COLUMN_TYPES), from_sql=True)
    if (metadata["status"] != "COMPLETED" or metadata["source_kind"] != SOURCE_KIND
            or metadata["proof_version"] != PROOF_VERSION):
        raise FeatureProofError("feature receipt source kind, proof version or completion is invalid")
    params = {"feature_materialization_id": _sha(metadata["feature_materialization_id"]),
              "feature_name": work.identity.route_id}
    sources = [_typed_row(row, LINEAGE_COLUMN_TYPES, tuple(LINEAGE_COLUMN_TYPES), from_sql=True) for row in _rows(
        sql_executor, f"SELECT * FROM {SOURCE_LINEAGE} "
        "WHERE feature_materialization_id = %(feature_materialization_id)s",
        params)]
    identities = tuple({"source_dataset_id": row["source_dataset_id"], "route_id": row["route"],
                        **{field: row[field] for field in ("scope_kind", "scope_version", "scope_hash", "context_hash",
                                                         "source_ordinal", "source_detail")}}
                       for row in sorted(sources, key=lambda row: row["source_ordinal"]))
    proof = metadata["proof"]
    if not isinstance(proof, dict) or not isinstance(proof.get("adapter_proof"), dict):
        raise FeatureProofError("completed feature has no original adapter INPUT proof")
    saved = _readback(sql_executor, route, work.identity.route_id, params)
    outputs = tuple({field: row[field] for field in route["output_fields"]} for row in saved)
    prepared = PreparedFeatureBatch(work.identity.route_id, qualified_live_target(route["target_table"]), outputs,
                                    identities, metadata["feature_context_hash"], proof["adapter_proof"])
    _validate_prepared(work, prepared, bundle)
    expected_metadata = _metadata(work, prepared, bundle, route, metadata["ingest_run_id"], metadata["started_at_utc"])
    for field, value in expected_metadata.items():
        if (field not in {"cycle_id", "attempt_id"} or work.kind == "repair") and metadata[field] != value:
            raise FeatureProofError("completed feature metadata does not match work and original source identities")
    if metadata["completed_at_utc"] < metadata["started_at_utc"]:
        raise FeatureProofError("feature receipt completion clock precedes its start")
    _semantic_match(_lineage(prepared, metadata), sources)
    complete = _complete_rows(prepared, route, metadata, bundle["incident_id"])
    _semantic_match(complete, saved)
    expected_hash = build_feature_row_set_hash(complete)
    _limits(proof.get("batch_row_limit"), proof.get("batch_byte_limit"), proof.get("whole_input_byte_limit"))
    whole_expected = len(_json(complete).encode()) <= proof["whole_input_byte_limit"]
    basis = ("PRE_INSERT_WHOLE_TYPED_INPUT" if whole_expected
             else "POST_VERIFICATION_METADATA_AFTER_DISJOINT_INPUT_BATCHES_AND_GLOBAL_COUNT")
    if ((proof.get("native_whole_input") is not None) != whole_expected or proof.get("whole_hash_basis") != basis
            or proof.get("query_contract") != _query_contract(prepared.feature_name, bundle, route)
            or proof.get("query_hash_semantics") != "REVIEWED_TEMPLATE_SET_CONTRACT_NOT_ONE_SCOPED_QUERY"
            or proof.get("execution_lineage") != _execution_lineage(work, prepared, bundle, route)
            or proof.get("source_lineage_hash") != build_feature_row_set_hash(sources)
            or proof.get("metric_completeness") != "NOT_ATTESTED" or proof.get("work_kind") != work.kind):
        raise FeatureProofError("completed proof lost original query/lineage or bounded whole-INPUT evidence")
    if (metadata["row_count"] != len(saved) or metadata["python_input_rows_hash"] != expected_hash
            or proof.get("python_input_rows_hash") != expected_hash
            or proof.get("semantic_readback") != {"row_count": len(saved), "python_rows_hash": expected_hash}
            or proof.get("source_kind") != SOURCE_KIND or proof.get("proof_version") != PROOF_VERSION
            or proof.get("bundle_sha256") != BUNDLE_SHA256
            or proof.get("hash_encoding_contract") != bundle["hash_encoding_contract"]
            or metadata["coverage_status"] != _coverage_status(prepared.proof, complete)):
        raise FeatureProofError("completed feature INPUT/semantic proof metadata changed")
    by_grain = {_json(key): row for key, row in zip(_grains(prepared.feature_name, complete), complete)}
    seen, offset = set(), 0
    batches = proof.get("input_batches")
    if not isinstance(batches, list) or not batches:
        raise FeatureProofError("completed feature is missing independent typed INPUT batches")
    for batch in batches:
        keys = batch["grains"]
        selected = [_json(key) for key in keys]
        if (batch["offset"] != offset or batch["row_count"] != len(keys) or len(set(selected)) != len(keys)
                or seen.intersection(selected) or not set(selected).issubset(by_grain)):
            raise FeatureProofError("completed INPUT batches do not identify unique disjoint source grains")
        seen.update(selected)
        offset += len(keys)
        subset = [by_grain[key] for key in selected]
        if (build_feature_row_set_hash(subset) != batch["python_rows_hash"]
                or len(_json(subset).encode()) != batch["payload_bytes"]
                or not 0 < batch["payload_bytes"] <= proof["batch_byte_limit"]
                or not 0 <= batch["row_count"] <= proof["batch_row_limit"]):
            raise FeatureProofError("completed batch semantic hash/size no longer matches bounded original INPUT")
        actual = _native_proof(sql_executor, _native_stored_query(route, prepared.feature_name, batch=True),
                               {**params, "keys_payload": _json(keys)}, len(keys))
        if actual["row_set_hash"] != batch["row_set_hash"]:
            raise FeatureProofError("completed batch native hash no longer matches original INPUT")
    if seen != set(by_grain) or offset != len(saved):
        raise FeatureProofError("completed INPUT batches do not cover the whole materialization")
    actual = _native_proof(sql_executor, _native_stored_query(route, prepared.feature_name), params, len(saved))
    if actual != proof.get("native_materialization") or actual["row_set_hash"] != metadata["row_set_hash"]:
        raise FeatureProofError("completed materialization native hash changed")
    if proof.get("native_whole_input") is not None and actual != proof["native_whole_input"]:
        raise FeatureProofError("completed whole materialization differs from pre-INSERT whole INPUT")
    receipt = _receipt(metadata)
    if runtime_receipt is not None and receipt.as_runtime_receipt() != runtime_receipt:
        raise FeatureProofError("runtime feature receipt does not match the typed native completion ledger")
    return receipt


def verify_feature_receipt(sql_executor: FeatureSqlExecutor, work: BucketWork, receipt: MaterializationReceipt) -> None:
    _route_for_work(work, load_live_feature_bundle())
    if (receipt.status not in COMPLETE_STATUSES or type(receipt.row_count) is not int or receipt.row_count < 0
            or (receipt.status == "empty_complete") != (receipt.row_count == 0)):
        raise FeatureProofError("feature publication requires a complete or explicit empty typed receipt")
    _sha(receipt.row_set_hash)
    _check_context(sql_executor)
    _verified_completed(sql_executor, work, runtime_receipt=receipt)


def find_reusable_feature_receipt(sql_executor: FeatureSqlExecutor, work: BucketWork, *,
                                  feature_materialization_id: str | None = None) -> MaterializationReceipt | None:
    _route_for_work(work, load_live_feature_bundle())
    if feature_materialization_id is None or work.kind != "forward":
        return None
    _check_context(sql_executor)
    receipt = _verified_completed(sql_executor, work, feature_materialization_id=feature_materialization_id)
    return receipt.as_runtime_receipt()


def make_feature_progress_store(
    sql_executor: FeatureSqlExecutor, *, scheduler_owner: str,
    reusable_materialization_id: Callable[[BucketWork], str | None] | None = None,
) -> SnowflakeProgressStore:
    return SnowflakeProgressStore(
        sql_executor, scheduler_owner=scheduler_owner,
        verify_receipt=lambda work, receipt: verify_feature_receipt(sql_executor, work, receipt),
        find_reusable=lambda work: find_reusable_feature_receipt(
            sql_executor, work,
            feature_materialization_id=reusable_materialization_id(work) if reusable_materialization_id else None),
    )


def write_prepared_feature_bucket(
    sql_executor: FeatureSqlExecutor, works: Mapping[str, BucketWork],
    prepared_batches: Mapping[str, PreparedFeatureBatch], *,
    progress_stores: Mapping[str, ProgressStore],
) -> FeatureBucketResult:
    bundle = load_live_feature_bundle()
    routes = bundle["routes"]
    if set(works) != set(routes) or set(prepared_batches) != set(routes) or set(progress_stores) != set(routes):
        raise FeatureProofError("feature bucket requires all five routes, prepared batches and progress stores")
    if (len({work.output_window for work in works.values()}) != 1
            or len({work.identity.scope_hash for work in works.values()}) != 1
            or len({work.attempt_id for work in works.values()}) != len(routes)
            or any(work.identity.route_id != name for name, work in works.items())):
        raise FeatureProofError("feature bucket work must share output/scope with independent route attempts")
    for name, work in works.items():
        route = _route_for_work(work, bundle)
        prepared = prepared_batches[name]
        if (not isinstance(prepared, PreparedFeatureBatch) or prepared.feature_name != name
                or prepared.target_table != qualified_live_target(route["target_table"])):
            raise FeatureProofError("feature bucket has an invalid prepared route/target")
        if (not prepared.source_identities
                or any(identity.get("scope_hash") != work.identity.scope_hash
                       for identity in prepared.source_identities)):
            raise FeatureProofError("feature bucket work scope does not match prepared source identities")
    _check_context(sql_executor)
    outcomes = []
    for name in routes:
        work, state = works[name], progress_stores[name]
        receipt, started = None, False
        try:
            state.start_attempt(work)
            started = True
            receipt = write_prepared_features(sql_executor, work, prepared_batches[name])
            state.complete(work, receipt.as_runtime_receipt())
            outcomes.append(FeatureWriteOutcome(name, receipt.status, receipt))
        except Exception as error:
            secondary_error = None
            if started:
                try:
                    state.fail(work, "failed")
                except Exception as failure:
                    secondary_error = type(failure).__name__
            status = "publication_failed" if receipt is not None else "failed"
            outcomes.append(FeatureWriteOutcome(name, status, receipt, type(error).__name__, secondary_error))
    completed = sum(outcome.status in COMPLETE_STATUSES for outcome in outcomes)
    status = "extraction_complete" if completed == len(routes) else "partial" if completed else "failed"
    coverage = "INCOMPLETE" if completed != len(routes) else (
        "SOURCE_GAPS_OR_EXCLUSIONS" if any(outcome.receipt.coverage_status == "SOURCE_GAPS_OR_EXCLUSIONS"
                                         for outcome in outcomes) else "NO_REPORTED_SOURCE_GAPS")
    return FeatureBucketResult(status, tuple(outcomes), coverage, coverage == "NO_REPORTED_SOURCE_GAPS")
