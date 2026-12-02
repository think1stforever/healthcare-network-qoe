from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Protocol

from observe_ingest.hashing import build_context_hash
from observe_ingest.live_routes import (
    build_live_manifest,
    get_live_route,
    validate_landed_route_row,
)
from observe_ingest.live_runtime import COMPLETE_STATUSES, BucketWork, MaterializationReceipt
from observe_ingest.live_target import SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA, qualified_live_target
from observe_ingest.native_raw_proof import (
    ALGORITHM,
    digest_expected_members,
    native_member_proof_sql,
    native_safe_payload,
    verify_native_summary,
)
from observe_ingest.types import LandingRow

MEMBER = qualified_live_target("QOE_LIVE_RAW_MEMBER")
RECEIPT = qualified_live_target("QOE_LIVE_RAW_RECEIPT")
LANDING = qualified_live_target("OBSERVE_RAW_LANDING")
RUN = qualified_live_target("OBSERVE_INGEST_RUN")
ATTEMPT = qualified_live_target("QOE_LIVE_ATTEMPT")
IDENTITY_FIELDS = ("route_id", "scope_hash", "manifest_version", "mode")
ROW_FIELDS = (
    "landing_key", "payload_hash", "source_dataset_id", "source_dataset_label", "source_event_time",
    "source_event_time_status", "request_window_start", "request_window_end", "schema_hash",
    "manifest_version", "route_id", "incident_id", "scope_hash", "scope_version", "scope_kind", "context_hash",
)
RUN_FIELDS = (
    "run_id", "source_dataset_id", "manifest_version", "route_id", "incident_id", "scope_hash", "scope_version",
    "scope_kind", "context_hash", "request_window_start", "request_window_end", "status", "ended_at",
    "rows_landed", "rows_skipped_duplicate", "raw_manifest",
)


class RawReceiptSqlExecutor(Protocol):
    def execute(self, sql: str, named_params: dict[str, Any]) -> int: ...
    def fetch_all(self, sql: str, named_params: dict[str, Any]) -> Sequence[Mapping[str, Any]]: ...
    def iter_rows(self, sql: str, named_params: dict[str, Any]) -> AbstractContextManager[
        Iterator[Mapping[str, Any]]
    ]: ...


def _rows(sql_executor: RawReceiptSqlExecutor, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    return [{str(key).lower(): value for key, value in row.items()} for row in sql_executor.fetch_all(sql, params)]


def _normalized(value: Any) -> Any:
    if isinstance(value, datetime):
        utc = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
        return utc.isoformat(timespec="microseconds")
    return value


def _matches(row: Mapping[str, Any], expected: Mapping[str, Any]) -> bool:
    return all(key in row and _normalized(row[key]) == _normalized(value) for key, value in expected.items())


def _work_params(work: BucketWork) -> dict[str, Any]:
    return {
        **asdict(work.identity), "cycle_id": work.cycle_id, "attempt_id": work.attempt_id,
        "output_start_utc": work.output_window.start, "output_end_utc": work.output_window.end,
        "source_start_utc": work.source_window.start, "source_end_utc": work.source_window.end,
    }


def _source_context(work: BucketWork) -> dict[str, Any]:
    return {
        "route_id": work.identity.route_id, "source_dataset_id": work.identity.route_id,
        "scope_hash": work.identity.scope_hash, "incident_id": None,
        "scope_kind": get_live_route(work.identity.route_id).scope_kind,
        "manifest_version": work.identity.manifest_version,
        "request_window_start": work.source_window.start, "request_window_end": work.source_window.end,
    }


def _context_hash(work: BucketWork, row: Mapping[str, Any]) -> str:
    return build_context_hash(
        source_dataset_id=row["source_dataset_id"], route_id=work.identity.route_id,
        manifest_version=work.identity.manifest_version, incident_id=row["incident_id"],
        window=work.source_window, scope_hash=work.identity.scope_hash,
    )


def _read_run(sql_executor: RawReceiptSqlExecutor, work: BucketWork, run_id: str,
              require_success: bool) -> tuple[dict[str, Any], tuple[str, ...] | None]:
    runs = _rows(sql_executor, f"SELECT {', '.join(RUN_FIELDS)} FROM {RUN} WHERE run_id = %(ingest_run_id)s",
                 {"ingest_run_id": run_id})
    if len(runs) != 1:
        raise ValueError("RAW receipt requires exactly one ingest run")
    run = runs[0]
    if (work.identity.mode != "live" or not _matches(run, _source_context(work))
            or run.get("context_hash") != _context_hash(work, run)
            or run.get("status") not in ({"success"} if require_success else {"running", "success"})
            or (require_success and run.get("ended_at") is None)):
        raise ValueError("RAW receipt ingest run context or success does not match")
    raw_manifest = run.get("raw_manifest")
    if isinstance(raw_manifest, str):
        raw_manifest = json.loads(raw_manifest)
    metadata = raw_manifest.get("run_metadata") if isinstance(raw_manifest, dict) else None
    if (not isinstance(metadata, dict) or type(metadata.get("all_reference")) is not bool
            or not isinstance(metadata.get("native_ids"), list)
            or any(not isinstance(value, str) or not value for value in metadata["native_ids"])):
        raise ValueError("RAW receipt requires explicit native source and payload policy metadata")
    from observe_ingest.live_window_export import (
        WINDOW_RAW_KIND,
        WINDOW_RAW_RECEIPT_ALGORITHM,
        validate_window_export,
    )

    receipt_algorithm = metadata.get("raw_receipt_algorithm")
    if receipt_algorithm not in (None, ALGORITHM, WINDOW_RAW_RECEIPT_ALGORITHM):
        raise ValueError("unknown RAW receipt proof algorithm")
    if ((receipt_algorithm == WINDOW_RAW_RECEIPT_ALGORITHM) != (metadata.get("partition_kind") == WINDOW_RAW_KIND)
            or (require_success and receipt_algorithm == WINDOW_RAW_RECEIPT_ALGORITHM
                and "window_export" not in metadata)):
        raise ValueError("window RAW receipt policy is incomplete or inconsistent")
    if receipt_algorithm == WINDOW_RAW_RECEIPT_ALGORITHM and "window_export" in metadata:
        validate_window_export(metadata["window_export"])
    route = get_live_route(work.identity.route_id)
    native_ids = tuple(metadata["native_ids"])
    manifest = build_live_manifest(route, native_ids, all_reference=metadata["all_reference"])
    expected_manifest = {
        "version": manifest.version, "route_id": manifest.route_id, "scope_hash": manifest.scope_hash,
        "scope_kind": manifest.scope_kind, "scope_version": manifest.scope_version,
        "required_fields": manifest.required_fields, "context_hash": run["context_hash"],
    }
    if manifest.scope_kind == "approved_projection":
        expected_manifest.update(approved_fields=list(manifest.approved_fields),
                                 approved_opal_sha256=manifest.approved_opal_sha256)
    if (metadata.get("payload_policy") != route.payload_policy or metadata.get("source_kind") != route.source_kind
            or not _matches(raw_manifest, expected_manifest)
            or not _matches(run, {"manifest_version": manifest.version, "scope_hash": manifest.scope_hash,
                                  "scope_kind": manifest.scope_kind, "scope_version": manifest.scope_version})):
        raise ValueError("RAW receipt manifest does not match the current route policy")
    if "parent_scope_hash" in metadata:
        from observe_ingest.live_partitions import cohort_key

        if (metadata.get("execution_partition_kind") != "native_id_cohort_v1"
                or metadata.get("request_query_opal") != manifest.approved_filter
                or metadata.get("request_query_hash") != manifest.scope_hash
                or metadata.get("partition_key") != cohort_key(native_ids)
                or metadata["all_reference"] or not native_ids):
            raise ValueError("RAW cohort physical query does not match its exact native scope")
    execution_kind = metadata.get("execution_partition_kind")
    if execution_kind == "cursor_page_v1":
        from observe_ingest.live_cursor_pages import validate_cursor_page_run

        validate_cursor_page_run(metadata, work, run, manifest)
    elif execution_kind not in (None, "native_id_cohort_v1"):
        raise ValueError("unknown RAW execution partition kind")
    return run, None if metadata["all_reference"] else native_ids


def _semantic_equal(expected: Any, actual: Any) -> bool:
    if isinstance(expected, dict):
        return (isinstance(actual, dict) and expected.keys() == actual.keys()
                and all(_semantic_equal(value, actual[key]) for key, value in expected.items()))
    if isinstance(expected, list):
        return (isinstance(actual, list) and len(expected) == len(actual)
                and all(_semantic_equal(left, right) for left, right in zip(expected, actual)))
    if type(expected) in (int, float, Decimal):
        return type(actual) in (int, float, Decimal) and Decimal(str(expected)) == Decimal(str(actual))
    return type(expected) is type(actual) and expected == actual


def _verify_payload(source_json: str, payload_hash: str, actual: Any) -> None:
    if not isinstance(source_json, str) or hashlib.sha256(source_json.encode()).hexdigest() != payload_hash:
        raise ValueError("original source bytes do not match payload hash")
    expected = json.loads(source_json, parse_float=Decimal, parse_int=Decimal)
    if isinstance(actual, str):
        actual = json.loads(actual, parse_float=Decimal, parse_int=Decimal)
    if not isinstance(expected, dict) or not _semantic_equal(expected, actual):
        raise ValueError("actual RAW payload does not match the original source payload")


def _utc_datetime(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _iter_members(sql_executor: RawReceiptSqlExecutor, run_id: str, work: BucketWork,
                  native_ids: tuple[str, ...] | None, *, include_payload: bool = False,
                  native_eligible: bool = False) -> Iterator[dict[str, Any]]:
    cursor = None
    sql = (
        f"SELECT M.landing_key AS member_landing_key, M.payload_hash AS member_payload_hash, "
        "COUNT(*) OVER (PARTITION BY M.landing_key) AS member_key_count, "
        "M.source_event_key, M.source_payload_json, L.raw_payload, "
        f"{', '.join('L.' + field for field in ROW_FIELDS)} FROM {MEMBER} M "
        f"LEFT JOIN {LANDING} L ON L.landing_key = M.landing_key AND L.payload_hash = M.payload_hash "
        "WHERE M.ingest_run_id = %(ingest_run_id)s ORDER BY M.landing_key"
    )
    with sql_executor.iter_rows(sql, {"ingest_run_id": run_id}) as rows:
        for raw_row in rows:
            row = {str(key).lower(): value for key, value in raw_row.items()}
            key = row["member_landing_key"]
            if (not isinstance(key, str) or row.get("member_key_count") != 1
                    or (cursor is not None and key <= cursor)
                    or key != row.get("landing_key")
                    or row["member_payload_hash"] != row.get("payload_hash")):
                raise ValueError("RAW membership is duplicated, missing, or does not match original payload hashes")
            _verify_payload(row["source_payload_json"], row["payload_hash"], row["raw_payload"])
            if native_eligible:
                native_safe_payload(row["source_payload_json"])
            source_payload = json.loads(row["source_payload_json"], parse_float=Decimal, parse_int=Decimal)
            validation_row = {field: row[field] for field in ROW_FIELDS}
            for field in ("source_event_time", "request_window_start", "request_window_end"):
                validation_row[field] = _utc_datetime(validation_row[field])
            validate_landed_route_row({**validation_row, "raw_payload": source_payload},
                                      work.source_window, native_ids=native_ids)
            member = {field: _normalized(row[field]) for field in ROW_FIELDS}
            member["source_event_key"] = row["source_event_key"]
            if include_payload:
                payload = row["raw_payload"]
                member["raw_payload"] = (
                    json.loads(payload, parse_float=Decimal, parse_int=Decimal) if isinstance(payload, str) else payload
                )
            cursor = key
            yield member


def _read_members(sql_executor: RawReceiptSqlExecutor, run_id: str, work: BucketWork,
                  native_ids: tuple[str, ...] | None, *, include_payload: bool = False) -> dict[str, dict[str, Any]]:
    return {member["landing_key"]: member for member in
            _iter_members(sql_executor, run_id, work, native_ids, include_payload=include_payload)}


def _canonical_member(member: Mapping[str, Any]) -> bytes:
    stable = {field: value for field, value in member.items() if field != "raw_payload"}
    return json.dumps(stable, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()


def summarize_persisted_members(sql_executor: RawReceiptSqlExecutor, run_id: str, work: BucketWork,
                                native_ids: tuple[str, ...] | None) -> tuple[int, str, int]:
    run, _ = _read_run(sql_executor, work, run_id, False)
    context = {field: run[field] for field in (
        "source_dataset_id", "manifest_version", "route_id", "incident_id", "scope_hash", "scope_version",
        "scope_kind", "context_hash", "request_window_start", "request_window_end",
    )}
    digest = hashlib.sha256(b"[")
    count = 0
    for member in _iter_members(sql_executor, run_id, work, native_ids):
        if not _matches(member, context):
            raise ValueError("persisted RAW rows do not match ingest run context")
        if count:
            digest.update(b",")
        digest.update(_canonical_member(member))
        count += 1
    digest.update(b"]")
    conflicts = _rows(
        sql_executor,
        "SELECT COUNT(*) AS source_key_conflict_count FROM ("
        f"SELECT source_event_key FROM {MEMBER} WHERE ingest_run_id = %(ingest_run_id)s "
        "AND source_event_key IS NOT NULL GROUP BY source_event_key HAVING COUNT(DISTINCT payload_hash) > 1)",
        {"ingest_run_id": run_id},
    )
    if (len(conflicts) != 1 or type(conflicts[0].get("source_key_conflict_count")) is not int
            or conflicts[0]["source_key_conflict_count"] < 0):
        raise ValueError("RAW source key conflict count is invalid")
    return count, digest.hexdigest(), conflicts[0]["source_key_conflict_count"]


def _row_set_hash(members: Mapping[str, Mapping[str, Any]]) -> str:
    digest = hashlib.sha256(b"[")
    for index, key in enumerate(sorted(members)):
        if index:
            digest.update(b",")
        digest.update(_canonical_member(members[key]))
    digest.update(b"]")
    return digest.hexdigest()






@dataclass(frozen=True)
class NativeProofAnchor:
    policy_hash: str
    row_count: int
    proof_hash: str
    source_key_conflict_count: int


class NativeProofOperation:
    def __init__(self):
        self.anchors: dict[str, NativeProofAnchor] = {}
        self.closed = False

    def close(self):
        self.anchors.clear()
        self.closed = True


def _native_policy_hash(run, work):
    document = json.loads(run["raw_manifest"]) if isinstance(run["raw_manifest"], str) else run["raw_manifest"]
    context = {field: _normalized(run[field]) for field in (
        "source_dataset_id", "manifest_version", "route_id", "incident_id", "scope_hash", "scope_version",
        "scope_kind", "context_hash", "request_window_start", "request_window_end",
    )}
    policy = {"context": context, "manifest": document, "identity": asdict(work.identity)}
    return hashlib.sha256(json.dumps(policy, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _native_verified_summary(sql_executor, run_id, work, native_ids, run, operation=None, expected=None):
    if operation is not None and operation.closed:
        raise ValueError("native proof operation is already closed")
    policy_hash = _native_policy_hash(run, work)
    anchor = operation.anchors.get(run_id) if operation is not None else None
    if anchor is not None and anchor.policy_hash != policy_hash:
        raise ValueError("native proof policy changed within the controlled operation")
    if anchor is None:
        members = {row["landing_key"]: row for row in _iter_members(
            sql_executor, run_id, work, native_ids, native_eligible=True,
        )}
        context = {field: run[field] for field in (
            "source_dataset_id", "manifest_version", "route_id", "incident_id", "scope_hash", "scope_version",
            "scope_kind", "context_hash", "request_window_start", "request_window_end",
        )}
        if any(not _matches(member, context) for member in members.values()):
            raise ValueError("native verified payload members differ from approved run context")
        summary = _native_summary(sql_executor, run_id, work, native_ids)
        verify_native_summary(members, summary)
        if expected is not None:
            verify_native_summary(expected, summary)
        anchor = NativeProofAnchor(policy_hash, summary["row_count"], summary["proof_hash"],
                                   summary["source_key_conflict_count"])
        if operation is not None:
            operation.anchors[run_id] = anchor
        return summary
    summary = _native_summary(sql_executor, run_id, work, native_ids)
    if (summary["row_count"] != anchor.row_count or summary["proof_hash"] != anchor.proof_hash
            or summary["source_key_conflict_count"] != anchor.source_key_conflict_count):
        raise ValueError("native RAW rows changed after the full semantic proof")
    return summary




def _window_verified_summary(sql_executor, run_id, work, native_ids, run, metadata, operation=None, expected=None):
    if operation is not None and operation.closed:
        raise ValueError("native proof operation is already closed")
    policy_hash = _native_policy_hash(run, work)
    anchor = operation.anchors.get(run_id) if operation is not None else None
    if anchor is not None and anchor.policy_hash != policy_hash:
        raise ValueError("native proof policy changed within the controlled operation")

    from observe_ingest.live_window_export import (
        verify_window_python_members,
        window_native_summary,
        window_raw_receipt_hash,
    )

    if anchor is None:
        verify_window_python_members(sql_executor, run_id, work, metadata, native_ids, expected)
    summary = window_native_summary(sql_executor, run_id, work, metadata)
    if (summary["row_count"] != metadata["unique_member_count"]
            or summary["proof_hash"] != window_raw_receipt_hash(metadata)
            or summary["source_key_conflict_count"] != metadata["source_key_conflict_count"]):
        raise ValueError("window grouped proof differs from its source-attested descriptor")
    if anchor is None and operation is not None:
        operation.anchors[run_id] = NativeProofAnchor(
            policy_hash, summary["row_count"], summary["proof_hash"], summary["source_key_conflict_count"],
        )
    elif anchor is not None and (
        summary["row_count"] != anchor.row_count or summary["proof_hash"] != anchor.proof_hash
        or summary["source_key_conflict_count"] != anchor.source_key_conflict_count
    ):
        raise ValueError("window RAW rows changed after the full semantic proof")
    return summary


def _native_summary(sql_executor, run_id, work, native_ids):
    route = get_live_route(work.identity.route_id)
    context = _source_context(work)
    context.update(scope_version=work.identity.manifest_version,
                   context_hash=_context_hash(work, context))
    conditions = [f"L.{field} IS NOT DISTINCT FROM %({field})s" for field in context]
    params = {"ingest_run_id": run_id, **context}
    if native_ids is not None:
        path = ":" + ".".join(f'"{part}"' for part in route.scope_field.split("."))
        conditions.append(f"L.raw_payload{path}::VARCHAR IN (SELECT value::VARCHAR "
                          "FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%(native_ids_json)s))))")
        params["native_ids_json"] = json.dumps(native_ids)
    rows = _rows(sql_executor, native_member_proof_sql(" AND ".join(conditions)), params)
    if len(rows) != 1:
        raise ValueError("native RAW proof must return exactly one scalar summary")
    result = rows[0]
    fields = ("row_count", "duplicate_key_count", "bad_payload_count", "source_key_conflict_count")
    if (result.get("proof_algorithm") != ALGORITHM
            or any(type(result.get(field)) is not int or result[field] < 0 for field in fields)
            or result["duplicate_key_count"] or result["bad_payload_count"]
            or not isinstance(result.get("proof_hash"), str) or len(result["proof_hash"]) != 64):
        raise ValueError("native RAW proof reports invalid rows or counts")
    return result


def _verify_stored(sql_executor: RawReceiptSqlExecutor, work: BucketWork, receipt: MaterializationReceipt,
                   require_success: bool, operation=None) -> tuple[str, ...] | None:
    if (receipt.status not in COMPLETE_STATUSES or not receipt.ingest_run_id
            or type(receipt.row_count) is not int or receipt.row_count < 0
            or (receipt.status == "empty_complete") != (receipt.row_count == 0)):
        raise ValueError("RAW receipt must identify a complete or explicitly empty run")
    stored = _rows(sql_executor, f"SELECT * FROM {RECEIPT} WHERE ingest_run_id = %(ingest_run_id)s",
                   {"ingest_run_id": receipt.ingest_run_id})
    if len(stored) != 1:
        raise ValueError("RAW receipt must identify exactly one durable receipt")
    expected = {key: value for key, value in _work_params(work).items() if key not in {"cycle_id", "attempt_id"}}
    expected.update(asdict(receipt))
    if not require_success:
        expected.update(cycle_id=work.cycle_id, attempt_id=work.attempt_id)
    row = stored[0]
    if not _matches(row, expected):
        raise ValueError("durable RAW receipt does not match work and receipt")
    if (type(row.get("export_row_count")) is not int or type(row.get("duplicate_count")) is not int
            or row["duplicate_count"] < 0 or row["export_row_count"] != receipt.row_count + row["duplicate_count"]):
        raise ValueError("RAW export and duplicate counts do not match membership")
    run, native_ids = _read_run(sql_executor, work, receipt.ingest_run_id, require_success)
    if require_success and row["export_row_count"] != run["rows_landed"] + run["rows_skipped_duplicate"]:
        raise ValueError("RAW export count does not match successful ingest run")
    raw_manifest = run["raw_manifest"]
    if isinstance(raw_manifest, str):
        raw_manifest = json.loads(raw_manifest)
    metadata = raw_manifest["run_metadata"]
    if metadata.get("partition_kind") == "window_raw_export_v1":
        window_export = metadata["window_export"]
        if (row["export_row_count"] != window_export["export_row_count"]
                or row["duplicate_count"] != window_export["duplicate_count"]
                or row["source_key_conflict_count"] != window_export["source_key_conflict_count"]):
            raise ValueError("window logical receipt counts differ from source-derived page/proof metadata")
        if require_success and (
            type(run.get("rows_landed")) is not int
            or type(run.get("rows_skipped_duplicate")) is not int
            or run["rows_landed"] < 0
            or run["rows_skipped_duplicate"] < 0
            or run["rows_landed"] > window_export["unique_member_count"]
            or run["rows_landed"] + run["rows_skipped_duplicate"] != window_export["export_row_count"]
        ):
            raise ValueError("window physical RUN counts differ from unique members and source occurrences")
    if (metadata.get("partition_kind") in ("cursor_paged_raw_export_v1", "window_raw_export_v1")
            or metadata.get("execution_partition_kind") == "cursor_page_v1"):
        if (row.get("attempt_id") != receipt.ingest_run_id
                or metadata.get("attempt_id") != receipt.ingest_run_id
                or metadata.get("cycle_id") != row.get("cycle_id")):
            raise ValueError("cursor receipt original attempt or cycle lineage changed")
    if metadata.get("partition_kind") == "cursor_paged_raw_export_v1":
        from observe_ingest.live_cursor_pages import verify_cursor_parent

        conflicts = verify_cursor_parent(sql_executor, work, run, receipt, operation)
        if conflicts != row.get("source_key_conflict_count"):
            raise ValueError("cursor parent RAW conflict count differs from verified member union")
        return native_ids
    if metadata.get("partition_kind") == "window_raw_export_v1":
        from observe_ingest.live_window_export import validate_window_receipt_lineage

        window_export = metadata.get("window_export")
        validate_window_receipt_lineage(run, row, receipt, work)
        summary = _window_verified_summary(
            sql_executor, receipt.ingest_run_id, work, native_ids, run, window_export, operation,
        )
        if (summary["row_count"] != receipt.row_count or summary["proof_hash"] != receipt.row_set_hash
                or summary["source_key_conflict_count"] != row.get("source_key_conflict_count")):
            raise ValueError("window grouped proof differs from durable receipt")
        return native_ids
    if metadata.get("partition_kind") in ("partitioned_raw_export_v1", "partitioned_raw_export_v2"):
        from observe_ingest.live_partitions import verify_partition_parent

        conflicts = (verify_partition_parent(sql_executor, work, run, receipt, operation) if operation is not None
                     else verify_partition_parent(sql_executor, work, run, receipt))
        if conflicts != row.get("source_key_conflict_count"):
            raise ValueError("parent RAW conflict count differs from verified children")
        return native_ids
    if ("partition_children" in metadata
            or ("partition_kind" in metadata and metadata.get("partition_kind") != "window_raw_export_v1")):
        raise ValueError("RAW partition receipt kind is invalid")
    if (metadata.get("partition_kind") == "window_raw_export_v1"
            and metadata.get("raw_receipt_algorithm") != "window_native_member_digest_v1"):
        raise ValueError("window partition kind requires the grouped window proof algorithm")
    if metadata.get("raw_receipt_algorithm") == ALGORITHM:
        summary = _native_verified_summary(
            sql_executor, receipt.ingest_run_id, work, native_ids, run, operation,
        )
        count, row_set_hash, conflicts = (summary["row_count"], summary["proof_hash"],
                                           summary["source_key_conflict_count"])
    else:
        count, row_set_hash, conflicts = summarize_persisted_members(
            sql_executor, receipt.ingest_run_id, work, native_ids,
        )
    if (count != receipt.row_count or row_set_hash != receipt.row_set_hash
            or conflicts != row.get("source_key_conflict_count")):
        raise ValueError("persisted RAW rows do not match durable receipt")
    return native_ids


class LiveRawReceiptWriter:
    def __init__(self, sql_executor: RawReceiptSqlExecutor, work: BucketWork, run_id: str, *,
                 source_event_key: Callable[[LandingRow], str] | None = None, native_proof: bool = False,
                 operation=None, window_client=None, compact_event: bool = False):
        if not isinstance(run_id, str) or not run_id.strip():
            raise ValueError("RAW receipt requires an ingest run id")
        if type(native_proof) is not bool:
            raise ValueError("native proof selection must be explicit boolean")
        if type(compact_event) is not bool:
            raise ValueError("compact event selection must be explicit boolean")
        if compact_event and (
            not native_proof or work.identity.route_id != "41000001" or window_client is not None
            or source_event_key is None
        ):
            raise ValueError(
                "compact event RAW requires native proof, a source key, route 41000001, and no window export"
            )
        self.sql = sql_executor
        self.work = work
        self.expected_source_context = _source_context(work)
        self.expected_context_hash = _context_hash(work, self.expected_source_context)
        self.run_id = run_id
        self.source_event_key = source_event_key
        self.native_proof = native_proof
        self.operation = operation
        self.window_client = window_client
        self.compact_event = compact_event
        self._compact_member_handoff_complete = False
        self.window_expected: dict[str, dict[str, Any]] = {}
        self.window_member_inserted: set[str] = set()
        self.input_digests: dict[str, str] = {}
        self.compact_source_keys: dict[str, str | None] = {}
        self.native_ids = None
        self.native_context_loaded = False
        self.source_lines: dict[str, str] = {}
        self.observed_row_count = 0
        self.expected: dict[str, dict[str, Any]] = {}
        self.export_row_count = 0
        self._receipt: MaterializationReceipt | None = None

    @property
    def receipt(self) -> MaterializationReceipt:
        if self._receipt is None:
            raise ValueError("RAW export has not been verified complete")
        return self._receipt

    def observe_source_line(self, row: LandingRow, line: str) -> str | None:
        if self._receipt is not None:
            raise ValueError("RAW receipt is already complete")
        _verify_payload(line, row.payload_hash, row.raw_payload)
        if self.native_proof or self.window_client is not None:
            if not self.native_context_loaded:
                _, self.native_ids = _read_run(self.sql, self.work, self.run_id, False)
                self.native_context_loaded = True
            native_safe_payload(line)
            validate_landed_route_row(row, self.work.source_window, self.native_ids)
            member = {field: getattr(row, field) for field in ROW_FIELDS}
            if (row.run_id != self.run_id or not _matches(member, self.expected_source_context)
                    or row.context_hash != self.expected_context_hash):
                raise ValueError("native source input does not match approved run context")
            source_key = self.source_event_key(row) if self.source_event_key is not None else None
            if self.compact_event and (
                not isinstance(source_key, str) or len(source_key) != 64
                or any(char not in "0123456789abcdef" for char in source_key)
            ):
                raise ValueError("source event key must be a SHA-256 digest")
            member["source_event_key"] = source_key
            if self.compact_event:
                prior_key = self.compact_source_keys.get(row.landing_key)
                if row.landing_key in self.compact_source_keys and prior_key != source_key:
                    raise ValueError("native source input changed its event key for one landing key")
                self.compact_source_keys[row.landing_key] = source_key
            if self.window_client is not None:
                from observe_ingest.live_window_export import MAX_WINDOW_RAW_MEMBERS

                prior = self.window_expected.get(row.landing_key)
                if prior is not None and any(
                    _normalized(prior[field]) != _normalized(member[field])
                    for field in ROW_FIELDS + ("source_event_key",)
                ):
                    raise ValueError("window source input changed immutable metadata for one landing key")
                if prior is None and len(self.window_expected) >= MAX_WINDOW_RAW_MEMBERS:
                    raise ValueError("window source unique-member bound exceeded before this row is staged")
                self.window_expected[row.landing_key] = member
            else:
                digest = digest_expected_members({row.landing_key: member})
                if row.landing_key in self.input_digests and self.input_digests[row.landing_key] != digest:
                    raise ValueError("native source input changed for one landing key")
                self.input_digests[row.landing_key] = digest
        prior = self.source_lines.get(row.landing_key)
        if prior is not None and prior != line:
            raise ValueError("export has conflicting original bytes for one landing key")
        self.source_lines[row.landing_key] = line
        self.observed_row_count += 1
        return source_key if self.compact_event else None

    def batch_landed(self, rows: list[LandingRow]) -> None:
        if self._receipt is not None:
            raise ValueError("RAW receipt is already complete")
        additions = {}
        for row in rows:
            source = {field: getattr(row, field) for field in ROW_FIELDS}
            if (self.work.identity.mode != "live" or row.run_id != self.run_id
                    or not _matches(source, self.expected_source_context)
                    or row.context_hash != self.expected_context_hash):
                raise ValueError("export row does not match RAW receipt context")
            validate_landed_route_row(row, self.work.source_window)
            source_line = self.source_lines.get(row.landing_key)
            _verify_payload(source_line, row.payload_hash, row.raw_payload)
            stable = {field: _normalized(value) for field, value in source.items()}
            if self.compact_event:
                if row.landing_key not in self.compact_source_keys:
                    raise ValueError("compact staged row has no independently observed source event key")
                key = self.compact_source_keys[row.landing_key]
            else:
                key = self.source_event_key(row) if self.source_event_key is not None else None
            if self.source_event_key is not None and (
                not isinstance(key, str) or len(key) != 64 or any(char not in "0123456789abcdef" for char in key)
            ):
                raise ValueError("source event key must be a SHA-256 digest")
            stable["source_event_key"] = key
            if self.window_client is not None:
                prior = self.window_expected.get(row.landing_key)
                if prior is None or any(
                    _normalized(prior.get(field)) != _normalized(stable.get(field))
                    for field in ROW_FIELDS + ("source_event_key",)
                ):
                    raise ValueError("window staged row differs from immutable input metadata")
                if row.landing_key not in self.window_member_inserted and row.landing_key not in additions:
                    additions[row.landing_key] = stable
            else:
                prior = self.expected.get(row.landing_key, additions.get(row.landing_key))
                if prior is not None and prior != stable:
                    raise ValueError("export has conflicting rows for one landing key")
                if prior is None:
                    additions[row.landing_key] = stable
        if not self.compact_event and additions:
            members_json = json.dumps([
                {"landing_key": key, "payload_hash": value["payload_hash"],
                 "source_event_key": value["source_event_key"], "source_payload_json": self.source_lines[key]}
                for key, value in additions.items()
            ], separators=(",", ":"))
            self.sql.execute(
                f"INSERT INTO {MEMBER} "
                "(ingest_run_id, landing_key, payload_hash, source_event_key, source_payload_json) "
                "SELECT %(ingest_run_id)s, F.value:landing_key::VARCHAR, F.value:payload_hash::VARCHAR, "
                "IFF(IS_NULL_VALUE(F.value:source_event_key), NULL, F.value:source_event_key::VARCHAR), "
                "F.value:source_payload_json::VARCHAR "
                "FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%(members_json)s))) F",
                {"ingest_run_id": self.run_id, "members_json": members_json},
            )
        if self.window_client is not None:
            self.window_member_inserted.update(additions)
        else:
            self.expected.update(additions)
        self.export_row_count += len(rows)
        for row in rows:
            self.source_lines.pop(row.landing_key, None)

    def stage_complete(self, stage_table: str) -> None:
        if not self.compact_event:
            raise ValueError("stage member handoff requires compact event mode")
        if self._receipt is not None:
            raise ValueError("RAW receipt is already complete")
        if self._compact_member_handoff_complete:
            raise ValueError("compact RAW member handoff is already complete")
        from observe_ingest.snowflake_sql import _check_ident

        _check_ident("stage table", stage_table)
        if self.source_lines or self.observed_row_count != self.export_row_count:
            raise ValueError("compact stage does not account for every observed source line")
        if set(self.compact_source_keys) != set(self.input_digests):
            raise ValueError("compact source event keys differ from independently digested input")
        if set(self.expected) != set(self.input_digests) or any(
            digest_expected_members({key: member}) != self.input_digests[key]
            for key, member in self.expected.items()
        ):
            raise ValueError("compact source membership differs from independently observed input")
        schema = SNOWFLAKE_SCHEMA
        stage_counts = _rows(
            self.sql, f"SELECT COUNT(*) AS staged_row_count FROM {schema}.{stage_table}", {},
        )
        if (len(stage_counts) != 1 or type(stage_counts[0].get("staged_row_count")) is not int
                or stage_counts[0]["staged_row_count"] != self.export_row_count):
            raise ValueError("compact stage occurrence count differs from independently observed export")
        if not self.compact_source_keys:
            self._compact_member_handoff_complete = True
            return
        from observe_ingest.event_compact_sql import build_event_compact_member_insert

        statement = build_event_compact_member_insert(
            SNOWFLAKE_SCHEMA, MEMBER.rsplit(".", 1)[-1], stage_table,
        )
        affected = self.sql.execute(statement, {})
        if type(affected) is int and affected >= 0 and affected != len(self.compact_source_keys):
            raise ValueError("compact member handoff row count differs from independently expected membership")
        self._compact_member_handoff_complete = True

    def verify_complete(self) -> None:
        if self._receipt is not None:
            raise ValueError("RAW receipt is already complete")
        if self.compact_event and not self._compact_member_handoff_complete:
            raise ValueError("compact RAW member handoff is not complete")
        if self.source_lines or self.observed_row_count != self.export_row_count:
            raise ValueError("persisted RAW membership does not exactly match the current export")
        run, _ = _read_run(self.sql, self.work, self.run_id, False)
        document = json.loads(run["raw_manifest"]) if isinstance(run["raw_manifest"], str) else run["raw_manifest"]
        receipt_algorithm = document["run_metadata"].get("raw_receipt_algorithm")
        if self.window_client is not None:
            if receipt_algorithm != "window_native_member_digest_v1" or not self.window_client._complete:
                raise ValueError("window RAW writer proof kind differs from complete input cursor cover")
            if self.expected or set(self.window_expected) != self.window_member_inserted:
                raise ValueError("window RAW source metadata state is inconsistent")
        elif (receipt_algorithm == ALGORITHM) != self.native_proof:
            raise ValueError("RAW writer proof algorithm differs from its run metadata")
        if self.native_proof:
            if set(self.expected) != set(self.input_digests) or any(
                digest_expected_members({key: member}) != self.input_digests[key]
                for key, member in self.expected.items()
            ):
                raise ValueError("native receipt expected metadata differs from observed input")
        self._receipt = finalize_persisted_receipt(
            self.sql, self.work, self.run_id, self.expected, self.export_row_count, self.operation,
            window_client=self.window_client, window_expected=self.window_expected if self.window_client else None,
        )


def finalize_persisted_receipt(
    sql_executor: RawReceiptSqlExecutor,
    work: BucketWork,
    run_id: str,
    expected: Mapping[str, Mapping[str, Any]] | None,
    export_row_count: int,
    operation=None,
    *,
    window_client=None,
    window_expected: Mapping[str, Mapping[str, Any]] | None = None,
) -> MaterializationReceipt:
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("RAW receipt requires an ingest run id")
    if type(export_row_count) is not int or export_row_count < 0:
        raise ValueError("RAW export count must be a nonnegative integer")
    if expected is None:
        raise ValueError("RAW receipt finalization requires expected membership metadata")
    if any(key != member.get("landing_key") for key, member in expected.items()):
        raise ValueError("RAW expected membership keys do not match row metadata")
    if window_client is not None and expected:
        raise ValueError("window proof state must remain separate from legacy single-proof expected map")
    run, native_ids = _read_run(sql_executor, work, run_id, False)
    document = json.loads(run["raw_manifest"]) if isinstance(run["raw_manifest"], str) else run["raw_manifest"]
    if window_client is not None:
        from observe_ingest.live_window_export import (
            WINDOW_RAW_KIND,
            WINDOW_RAW_RECEIPT_ALGORITHM,
            build_window_export,
            window_raw_receipt_hash,
        )

        if (document["run_metadata"].get("partition_kind") != WINDOW_RAW_KIND
                or document["run_metadata"].get("raw_receipt_algorithm") != WINDOW_RAW_RECEIPT_ALGORITHM
                or window_expected is None
                or export_row_count != window_client.export_row_count):
            raise ValueError("window receipt requires exact input-derived metadata and page occurrence count")
        window_export = build_window_export(
            window_client.pages, window_expected, export_row_count=export_row_count,
        )
        document["run_metadata"]["window_export"] = window_export
        raw_manifest = {**document}
        sql_executor.execute(
            f"UPDATE {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.OBSERVE_INGEST_RUN "
            "SET RAW_MANIFEST = PARSE_JSON(%(raw_manifest)s) "
            "WHERE RUN_ID = %(run_id)s",
            {"raw_manifest": json.dumps(raw_manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                                       allow_nan=False), "run_id": run_id},
        )
        current_run, native_ids = _read_run(sql_executor, work, run_id, False)
        summary = _window_verified_summary(
            sql_executor, run_id, work, native_ids, current_run, window_export, operation, window_expected,
        )
        count, row_set_hash, conflicts = (summary["row_count"], summary["proof_hash"],
                                           summary["source_key_conflict_count"])
        if count != len(window_expected) or row_set_hash != window_raw_receipt_hash(window_export):
            raise ValueError("window native proof differs from immutable input-derived membership")
    elif document["run_metadata"].get("raw_receipt_algorithm") == ALGORITHM:
        summary = _native_verified_summary(sql_executor, run_id, work, native_ids, run, operation, expected)
        verify_native_summary(expected, summary)
        count, row_set_hash, conflicts = (summary["row_count"], summary["proof_hash"],
                                           summary["source_key_conflict_count"])
    else:
        count, row_set_hash, conflicts = summarize_persisted_members(sql_executor, run_id, work, native_ids)
        if count != len(expected) or row_set_hash != _row_set_hash(expected):
            raise ValueError("persisted RAW membership does not exactly match the current export")
    if export_row_count < count:
        raise ValueError("RAW export count cannot be smaller than membership")
    receipt = MaterializationReceipt(
        status="complete" if count else "empty_complete", ingest_run_id=run_id,
        row_count=count, row_set_hash=row_set_hash,
    )
    params = {
        **_work_params(work), **asdict(receipt), "export_row_count": export_row_count,
        "duplicate_count": export_row_count - count,
        "source_key_conflict_count": conflicts,
    }
    columns = ", ".join(params)
    values = ", ".join(f"%({column})s" for column in params)
    sql_executor.execute(f"INSERT INTO {RECEIPT} ({columns}) SELECT {values}", params)
    _verify_stored(sql_executor, work, receipt, False, operation)
    return receipt


def verify_raw_receipt(sql_executor: RawReceiptSqlExecutor, work: BucketWork,
                       receipt: MaterializationReceipt, operation=None) -> None:
    _verify_stored(sql_executor, work, receipt, True, operation)


def find_reusable_raw_receipt(sql_executor: RawReceiptSqlExecutor, work: BucketWork,
                              operation=None) -> MaterializationReceipt | None:
    if work.kind not in {"forward", "priority"}:
        return None
    identity = " AND ".join(f"R.{field} = %({field})s AND A.{field} = R.{field}" for field in IDENTITY_FIELDS)
    rows = _rows(
        sql_executor,
        f"SELECT R.* FROM {RECEIPT} R JOIN {ATTEMPT} A "
        "ON A.attempt_id = R.ingest_run_id AND A.attempt_id = R.attempt_id AND A.cycle_id = R.cycle_id "
        f"JOIN {RUN} I ON I.run_id = R.ingest_run_id "
        f"WHERE {identity} AND R.output_start_utc = %(output_start_utc)s "
        "AND R.output_end_utc = %(output_end_utc)s AND R.source_start_utc = %(source_start_utc)s "
        "AND R.source_end_utc = %(source_end_utc)s AND A.bucket_start_utc = R.output_start_utc "
        "AND A.bucket_end_utc = R.output_end_utc AND A.source_start_utc = R.source_start_utc "
        "AND A.source_end_utc = R.source_end_utc AND A.status IN ('started', 'failed', 'complete', 'empty_complete') "
        "AND A.kind IN ('forward', 'priority') AND A.attempt_id <> %(attempt_id)s "
        "AND I.status = 'success' AND I.ended_at IS NOT NULL "
        "AND R.status IN ('complete', 'empty_complete') "
        "ORDER BY I.ended_at DESC, R.attempt_id DESC LIMIT 1",
        _work_params(work),
    )
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError("RAW recovery must select exactly one receipt")
    row = rows[0]
    receipt = MaterializationReceipt(status=row["status"], ingest_run_id=row["ingest_run_id"],
                                     row_count=row["row_count"], row_set_hash=row["row_set_hash"])
    verify_raw_receipt(sql_executor, work, receipt, operation)
    return receipt


@dataclass(frozen=True)
class CurrentRawMembership:
    receipt: MaterializationReceipt
    members: tuple[Mapping[str, Any], ...]



def _read_window_members(sql_executor: RawReceiptSqlExecutor, run_id: str, work: BucketWork,
                         native_ids: tuple[str, ...] | None) -> tuple[dict[str, Any], ...]:
    from observe_ingest.live_window_export import validate_window_receipt_lineage, verify_window_member_sequence

    run, _ = _read_run(sql_executor, work, run_id, True)
    receipts = _rows(sql_executor, f"SELECT * FROM {RECEIPT} WHERE ingest_run_id = %(ingest_run_id)s",
                     {"ingest_run_id": run_id})
    if len(receipts) != 1:
        raise ValueError("current window membership requires one stored receipt")
    receipt_row = receipts[0]
    receipt = MaterializationReceipt(
        status=receipt_row["status"], ingest_run_id=receipt_row["ingest_run_id"],
        row_count=receipt_row["row_count"], row_set_hash=receipt_row["row_set_hash"],
    )
    validate_window_receipt_lineage(run, receipt_row, receipt, work)
    raw_manifest = run["raw_manifest"]
    if isinstance(raw_manifest, str):
        raw_manifest = json.loads(raw_manifest)
    metadata = raw_manifest["run_metadata"]["window_export"]
    members = tuple(_iter_members(sql_executor, run_id, work, native_ids, include_payload=True,
                                  native_eligible=True))
    verify_window_member_sequence(members, work, metadata)
    if len(members) != receipt.row_count:
        raise ValueError("current window membership changed after grouped verification")
    return members

def read_current_raw_membership(sql_executor: RawReceiptSqlExecutor, work: BucketWork) -> CurrentRawMembership | None:
    identity = " AND ".join(f"{field} = %({field})s" for field in IDENTITY_FIELDS)
    rows = _rows(
        sql_executor,
        "WITH current_attempt AS ("
        f"SELECT *, COUNT(*) OVER (PARTITION BY attempt_id) AS attempt_count FROM {ATTEMPT} "
        f"WHERE {identity} AND bucket_start_utc = %(output_start_utc)s AND bucket_end_utc = %(output_end_utc)s "
        "AND source_start_utc = %(source_start_utc)s AND source_end_utc = %(source_end_utc)s "
        "AND status IN ('complete', 'empty_complete') AND completed_at_utc IS NOT NULL "
        "ORDER BY completed_at_utc DESC, attempt_id DESC LIMIT 1) "
        "SELECT R.*, A.status AS attempt_status, A.ingest_run_id AS attempt_ingest_run_id, "
        "A.row_count AS attempt_row_count, A.row_set_hash AS attempt_row_set_hash, A.attempt_count "
        f"FROM current_attempt A LEFT JOIN {RECEIPT} R ON R.ingest_run_id = A.ingest_run_id",
        _work_params(work),
    )
    if not rows:
        return None
    if len(rows) != 1 or rows[0]["attempt_count"] != 1:
        raise ValueError("current RAW publication must identify one attempt and receipt")
    row = rows[0]
    fields = ("status", "ingest_run_id", "row_count", "row_set_hash")
    if any(row.get(field) != row[f"attempt_{field}"] for field in fields):
        raise ValueError("published RAW attempt does not match its durable receipt")
    receipt = MaterializationReceipt(**{field: row[field] for field in fields})
    native_ids = _verify_stored(sql_executor, work, receipt, True)
    run, _ = _read_run(sql_executor, work, receipt.ingest_run_id, True)
    raw_manifest = run["raw_manifest"]
    if isinstance(raw_manifest, str):
        raw_manifest = json.loads(raw_manifest)
    if raw_manifest["run_metadata"].get("partition_kind") == "cursor_paged_raw_export_v1":
        from observe_ingest.live_cursor_pages import read_cursor_membership

        return CurrentRawMembership(receipt, read_cursor_membership(sql_executor, work, run, receipt))
    if raw_manifest["run_metadata"].get("partition_kind") == "window_raw_export_v1":
        native_ids = _read_run(sql_executor, work, receipt.ingest_run_id, True)[1]
        members = _read_window_members(sql_executor, receipt.ingest_run_id, work, native_ids)
        return CurrentRawMembership(receipt, tuple(members))
    if raw_manifest["run_metadata"].get("partition_kind") in ("partitioned_raw_export_v1", "partitioned_raw_export_v2"):
        from observe_ingest.live_partitions import read_partition_membership

        return CurrentRawMembership(receipt, read_partition_membership(sql_executor, work, run, receipt))
    members = _read_members(sql_executor, receipt.ingest_run_id, work, native_ids, include_payload=True)
    digest = (digest_expected_members(members)
              if raw_manifest["run_metadata"].get("raw_receipt_algorithm") == ALGORITHM else _row_set_hash(members))
    if len(members) != receipt.row_count or digest != receipt.row_set_hash:
        raise ValueError("current RAW membership changed during readback")
    return CurrentRawMembership(receipt, tuple(members[key] for key in sorted(members)))
