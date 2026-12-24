from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, replace
from datetime import datetime, timezone
from typing import Any

from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.live_routes import build_live_manifest, get_live_route
from observe_ingest.live_runtime import COMPLETE_STATUSES, MaterializationReceipt, ProgressIdentity
from observe_ingest.run_id import new_run_id

COHORT_ID_LIMIT = 32
THRESHOLD_COHORT_ID_LIMIT = 1024
THRESHOLD_COHORT_ROW_TARGET = 20000
PARTITION_KIND = "partitioned_raw_export_v1"
PARTITION_HASH_ALGORITHM = "ordered_child_receipts_sha256_v1"
NATIVE_PARTITION_KIND = "partitioned_raw_export_v2"
NATIVE_PARTITION_HASH_ALGORITHM = "ordered_child_receipts_sha256_v2"
PARTITIONED_ROUTE_IDS = frozenset({"41000001", "41000009", "41000011", "41000014", "41000013"})


def _ids(values: tuple[str, ...]) -> tuple[str, ...]:
    if (not isinstance(values, tuple) or any(not isinstance(value, str) or not value.strip()
            or value != value.strip() or any(ord(char) < 32 for char in value) for value in values)
            or len(set(values)) != len(values)):
        raise ValueError("partition identities must be distinct explicit strings")
    return tuple(sorted(values))


def cohort_key(native_ids: tuple[str, ...]) -> str:
    return hashlib.sha256(json.dumps(_ids(native_ids), separators=(",", ":")).encode()).hexdigest()


def initial_cohorts(native_ids: tuple[str, ...], max_ids: int = COHORT_ID_LIMIT) -> tuple[tuple[str, ...], ...]:
    if type(max_ids) is not int or max_ids < 1:
        raise ValueError("cohort size must be a positive integer")
    values = _ids(native_ids)
    return tuple(values[index:index + max_ids] for index in range(0, len(values), max_ids))


def partition_cover(native_ids: tuple[str, ...], cohorts: tuple[tuple[str, ...], ...]) -> None:
    expected = _ids(native_ids)
    flat = tuple(value for group in cohorts for value in _ids(group))
    if any(not group for group in cohorts) or _ids(flat) != expected:
        raise ValueError("cohorts must exactly and disjointly cover the parent native identities")


def threshold_catalog(client: Any, window) -> tuple[tuple[tuple[str, int], ...], int]:
    rows, source_count = client.query_live_threshold_catalog(window)
    if type(source_count) is not int or source_count < 0:
        raise ValueError("threshold catalog requires a nonnegative exact count")
    counts = []
    for row in rows:
        if not isinstance(row, dict) or set(row) != {"path_id", "source_count"}:
            raise ValueError("threshold catalog schema changed")
        count = row["source_count"]
        if type(count) not in (str, int) or not str(count).isdigit() or int(count) < 1:
            raise ValueError("threshold path count must be a positive integer")
        counts.append((row["path_id"], int(count)))
    _ids(tuple(key for key, count in counts))
    if sum(count for key, count in counts) != source_count:
        raise ValueError("threshold catalog does not cover the full source count")
    return tuple(sorted(counts)), source_count


def threshold_cohorts(counts):
    groups, current, total = [], [], 0
    for native_id, count in sorted(counts):
        if current and (len(current) >= THRESHOLD_COHORT_ID_LIMIT
                        or total + count > THRESHOLD_COHORT_ROW_TARGET):
            groups.append(tuple(current))
            current, total = [], 0
        current.append(native_id)
        total += count
    if current:
        groups.append(tuple(current))
    return tuple(groups)


def complete_cohorts(native_ids, reusable, materialize, *, cohorts=None):
    def complete(group):
        receipt = reusable(group)
        if receipt is None:
            receipt = materialize(group)
        if receipt.status in COMPLETE_STATUSES:
            return [(group, receipt)]
        if receipt.status == "cap" and len(group) > 1:
            middle = len(group) // 2
            return complete(group[:middle]) + complete(group[middle:])
        error_class = ErrorClass.pagination if receipt.status == "cap" else ErrorClass.partial
        raise IngestError(error_class, "native cohort did not complete; parent publication is blocked")

    groups = initial_cohorts(native_ids) if cohorts is None else cohorts
    partition_cover(native_ids, groups)
    completed = tuple(child for group in groups for child in complete(group))
    partition_cover(native_ids, tuple(group for group, receipt in completed))
    return completed


def _metadata(run):
    raw = run["raw_manifest"]
    return (json.loads(raw) if isinstance(raw, str) else raw)["run_metadata"]


def _child_receipt(child):
    return MaterializationReceipt(**{key: child[key] for key in (
        "status", "ingest_run_id", "row_count", "row_set_hash",
    )})


def _child_work(work, native_ids, run_id):
    manifest = build_live_manifest(get_live_route(work.identity.route_id), native_ids)
    return replace(work, identity=ProgressIdentity(manifest.route_id, manifest.scope_hash, manifest.version),
                   attempt_id=run_id)


def validate_partition_plan(metadata: dict[str, Any], native_ids: tuple[str, ...]) -> int:
    algorithms = {PARTITION_KIND: PARTITION_HASH_ALGORITHM,
                  NATIVE_PARTITION_KIND: NATIVE_PARTITION_HASH_ALGORITHM}
    if (metadata.get("partition_kind") not in algorithms
            or metadata.get("partition_hash_algorithm") != algorithms[metadata["partition_kind"]]
            or metadata.get("partition_catalog_hash") != cohort_key(native_ids)
            or tuple(metadata["partition_ids"]) != _ids(native_ids)):
        raise ValueError("parent partition kind, algorithm or catalog identity changed")
    children = metadata["partition_children"]
    if not isinstance(children, list) or not children:
        raise ValueError("partition parent requires completed child receipts")
    groups, runs = [], set()
    count = 0
    for child in children:
        fields = {"native_ids", "status", "ingest_run_id", "row_count", "row_set_hash", "scope_hash"}
        if metadata["partition_kind"] == NATIVE_PARTITION_KIND:
            fields.add("raw_receipt_algorithm")
        if set(child) != fields:
            raise ValueError("partition child receipt schema changed")
        if child.get("raw_receipt_algorithm", "canonical_member_json_v1") not in (
            "canonical_member_json_v1", "native_member_digest_v1",
        ):
            raise ValueError("partition child proof algorithm is invalid")
        groups.append(tuple(child["native_ids"]))
        run_id = child["ingest_run_id"]
        if not isinstance(run_id, str) or not run_id or run_id in runs:
            raise ValueError("partition child run must be distinct and nonempty")
        runs.add(run_id)
        n, digest = child["row_count"], child["row_set_hash"]
        if (child["status"] not in COMPLETE_STATUSES or type(n) is not int or n < 0
                or (child["status"] == "empty_complete") != (n == 0)
                or not isinstance(digest, str) or len(digest) != 64
                or any(char not in "0123456789abcdef" for char in digest)):
            raise ValueError("partition child receipt is incomplete or invalid")
        count += n
    partition_cover(native_ids, tuple(groups))
    return count


def partition_receipt_hash(metadata):
    proof = {key: metadata[key] for key in (
        "partition_kind", "partition_hash_algorithm", "partition_catalog_hash", "partition_ids",
        "partition_source_count", "partition_catalog_counts",
    )}
    proof["partition_children"] = sorted(metadata["partition_children"], key=lambda child: child["native_ids"])
    encoded = json.dumps(proof, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    return hashlib.sha256(encoded).hexdigest()


def verify_partition_parent(sql, work, run, receipt, operation=None):
    from observe_ingest.live_landing import RECEIPT, _read_run, _rows, verify_raw_receipt

    metadata = _metadata(run)
    ids = tuple(metadata["partition_ids"])
    if work.identity.route_id != "41000013" and ids != tuple(metadata["native_ids"]):
        raise ValueError("partition plan differs from parent scope snapshot")
    expected_count = validate_partition_plan(metadata, ids)
    if receipt.row_count != expected_count or receipt.row_set_hash != partition_receipt_hash(metadata):
        raise ValueError("parent count or versioned child proof hash changed")
    threshold = work.identity.route_id == "41000013"
    if threshold:
        if type(metadata["partition_source_count"]) is not int or metadata["partition_source_count"] < 0:
            raise ValueError("threshold parent requires an independent exact source count")
    elif metadata["partition_source_count"] is not None or metadata["partition_catalog_counts"]:
        raise ValueError("native ID parent cannot claim threshold catalog counts")
    exports, conflicts = 0, 0
    for child in metadata["partition_children"]:
        child_receipt = _child_receipt(child)
        child_work = _child_work(work, tuple(child["native_ids"]), child_receipt.ingest_run_id)
        if child["scope_hash"] != child_work.identity.scope_hash:
            raise ValueError("child query scope hash changed")
        child_run, child_ids = _read_run(sql, child_work, child_receipt.ingest_run_id, True)
        child_metadata = _metadata(child_run)
        if child.get("raw_receipt_algorithm", "canonical_member_json_v1") != child_metadata.get(
            "raw_receipt_algorithm", "canonical_member_json_v1",
        ):
            raise ValueError("child proof algorithm differs from parent sealed proof")
        if (child_ids != tuple(child["native_ids"]) or "partition_kind" in child_metadata
                or child_metadata.get("parent_scope_hash") != work.identity.scope_hash
                or child_metadata.get("partition_key") != cohort_key(tuple(child["native_ids"]))):
            raise ValueError("child receipt does not match exact parent and cohort scope")
        verify_raw_receipt(sql, child_work, child_receipt, operation)
        rows = _rows(sql, f"SELECT export_row_count, source_key_conflict_count FROM {RECEIPT} "
                     "WHERE ingest_run_id = %(ingest_run_id)s",
                     {"ingest_run_id": child_receipt.ingest_run_id})
        if len(rows) != 1 or type(rows[0]["export_row_count"]) is not int:
            raise ValueError("child export count is ambiguous")
        if metadata["partition_source_count"] is not None:
            expected_counts = [[key, count] for key, count in metadata["partition_catalog_counts"]
                               if key in child["native_ids"]]
            if child_metadata.get("partition_catalog_counts") != expected_counts:
                raise ValueError("child catalog counts differ from the parent exact catalog snapshot")
            path_counts = dict(metadata["partition_catalog_counts"])
            if rows[0]["export_row_count"] != sum(path_counts[native_id] for native_id in child["native_ids"]):
                raise ValueError("child export count differs from the exact path catalog counts")
        exports += rows[0]["export_row_count"]
        conflicts += rows[0]["source_key_conflict_count"]
    if metadata["partition_source_count"] is not None:
        counts = metadata["partition_catalog_counts"]
        if (work.identity.route_id != "41000013" or not isinstance(counts, list)
                or tuple(key for key, count in counts) != ids
                or any(type(count) is not int or count < 1 for key, count in counts)
                or sum(count for key, count in counts) != exports
                or metadata["partition_source_count"] != exports):
            raise ValueError("parent exports do not match complete threshold catalog source count")
    if exports != run["rows_landed"] + run["rows_skipped_duplicate"]:
        raise ValueError("parent ledger export count differs from completed child exports")
    return conflicts


def read_partition_membership(sql, work, run, receipt):
    from observe_ingest.live_landing import _read_members, _read_run, _row_set_hash
    from observe_ingest.native_raw_proof import ALGORITHM, digest_expected_members

    verify_partition_parent(sql, work, run, receipt)
    members = []
    for child in _metadata(run)["partition_children"]:
        child_work = _child_work(work, tuple(child["native_ids"]), child["ingest_run_id"])
        rows = _read_members(sql, child["ingest_run_id"], child_work, tuple(child["native_ids"]), include_payload=True)
        child_run, _ = _read_run(sql, child_work, child["ingest_run_id"], True)
        digest = (digest_expected_members(rows)
                  if _metadata(child_run).get("raw_receipt_algorithm") == ALGORITHM else _row_set_hash(rows))
        if len(rows) != child["row_count"] or digest != child["row_set_hash"]:
            raise ValueError("child RAW membership changed during current readback")
        members.extend(rows.values())
    if len(members) != receipt.row_count or len({row["landing_key"] for row in members}) != len(members):
        raise ValueError("current partition membership changed during readback")
    return tuple(sorted(members, key=lambda row: row["landing_key"]))


def find_reusable_cohort(sql, work, native_ids, catalog_counts=(), operation=None):
    from observe_ingest.live_landing import RECEIPT, RUN, _read_run, _rows, verify_raw_receipt

    child_work = _child_work(work, native_ids, work.attempt_id)
    params = {
        "route_id": work.identity.route_id, "scope_hash": child_work.identity.scope_hash,
        "parent_scope_hash": work.identity.scope_hash, "manifest_version": work.identity.manifest_version,
        "window_start": work.source_window.start, "window_end": work.source_window.end,
        "partition_key": cohort_key(native_ids), "kind": work.kind, "cycle_id": work.cycle_id,
    }
    rows = _rows(sql,
        f"SELECT R.* FROM {RECEIPT} R JOIN {RUN} I ON I.run_id = R.ingest_run_id "
        "WHERE I.route_id = %(route_id)s AND I.scope_hash = %(scope_hash)s "
        "AND I.manifest_version = %(manifest_version)s AND I.request_window_start = %(window_start)s "
        "AND I.request_window_end = %(window_end)s AND I.status = 'success' AND I.ended_at IS NOT NULL "
        "AND I.raw_manifest:run_metadata:partition_key::VARCHAR = %(partition_key)s "
        "AND I.raw_manifest:run_metadata:parent_scope_hash::VARCHAR = %(parent_scope_hash)s "
        "AND (%(kind)s = 'forward' OR I.raw_manifest:run_metadata:cycle_id::VARCHAR = %(cycle_id)s) "
        "AND R.status IN ('complete', 'empty_complete') ORDER BY I.ended_at DESC LIMIT 1", params,
    )
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError("cohort recovery selected ambiguous receipts")
    receipt = _child_receipt(rows[0])
    run, ids = _read_run(sql, child_work, receipt.ingest_run_id, True)
    if (ids != native_ids or "partition_kind" in _metadata(run)
            or _metadata(run).get("parent_scope_hash") != work.identity.scope_hash):
        raise ValueError("reusable cohort has different native identities or parent")
    if work.identity.route_id == "41000013":
        expected_counts = [[key, count] for key, count in catalog_counts if key in native_ids]
        if _metadata(run).get("partition_catalog_counts") != expected_counts:
            return None
    verify_raw_receipt(sql, child_work, receipt, operation)
    return receipt


def publish_partition_parent(sql, work, config, children, native_ids, catalog_counts, source_count, operation=None):
    from observe_ingest.hashing import build_context_hash
    from observe_ingest.live_landing import RECEIPT, _read_run, _rows, _verify_stored, _work_params
    from observe_ingest.snowflake_sql import build_ingest_run_insert, build_ingest_run_update

    child_plan = [
        {"native_ids": list(ids), "scope_hash": _child_work(work, ids, receipt.ingest_run_id).identity.scope_hash,
         **asdict(receipt)} for ids, receipt in children
    ]
    child_algorithms = []
    for child in child_plan:
        child_work = _child_work(work, tuple(child["native_ids"]), child["ingest_run_id"])
        child_run, _ = _read_run(sql, child_work, child["ingest_run_id"], True)
        child_algorithms.append(_metadata(child_run).get("raw_receipt_algorithm", "canonical_member_json_v1"))
    native_children = any(algorithm != "canonical_member_json_v1" for algorithm in child_algorithms)
    if native_children:
        for child, algorithm in zip(child_plan, child_algorithms):
            child["raw_receipt_algorithm"] = algorithm
    metadata = {
        "native_ids": list(config.native_ids), "all_reference": config.all_reference,
        "payload_policy": get_live_route(config.route_id).payload_policy,
        "source_kind": get_live_route(config.route_id).source_kind,
        "scope_snapshot_id": config.snapshot_id, "captured_at_utc": config.captured_at_utc.isoformat(),
        "partition_kind": NATIVE_PARTITION_KIND if native_children else PARTITION_KIND,
        "partition_hash_algorithm": NATIVE_PARTITION_HASH_ALGORITHM if native_children else PARTITION_HASH_ALGORITHM,
        "partition_ids": list(native_ids), "partition_catalog_hash": cohort_key(native_ids),
        "partition_source_count": source_count, "partition_catalog_counts": list(catalog_counts),
        "partition_children": child_plan, "cycle_id": work.cycle_id, "attempt_id": work.attempt_id,
    }
    count = validate_partition_plan(metadata, native_ids)
    exports, conflicts = 0, 0
    for ids, child in children:
        rows = _rows(sql, f"SELECT export_row_count, source_key_conflict_count FROM {RECEIPT} "
                     "WHERE ingest_run_id = %(ingest_run_id)s", {"ingest_run_id": child.ingest_run_id})
        if len(rows) != 1:
            raise ValueError("parent requires exactly one child receipt per cohort")
        exports += rows[0]["export_row_count"]
        conflicts += rows[0]["source_key_conflict_count"]
    context = build_context_hash(source_dataset_id=config.route_id, route_id=config.route_id,
                                 manifest_version=config.manifest.version, incident_id=None,
                                 window=work.source_window, scope_hash=config.manifest.scope_hash)
    raw_manifest = {"version": config.manifest.version, "route_id": config.route_id,
                    "scope_hash": config.manifest.scope_hash, "scope_kind": config.manifest.scope_kind,
                    "scope_version": config.manifest.scope_version, "required_fields": config.manifest.required_fields,
                    "context_hash": context, "run_metadata": metadata}
    params = {"run_id": work.attempt_id, "manifest_version": config.manifest.version,
              "raw_manifest": json.dumps(raw_manifest), "source_dataset_id": config.route_id,
              "route_id": config.route_id, "incident_id": None,
              "request_window_start": work.source_window.start, "request_window_end": work.source_window.end,
              "scope_hash": config.manifest.scope_hash, "scope_version": config.manifest.scope_version,
              "scope_kind": config.manifest.scope_kind, "context_hash": context,
              "started_at": datetime.now(timezone.utc), "status": "running",
              "last_watermark_before": None, "notebook_git_sha": None}
    receipt = MaterializationReceipt("complete" if count else "empty_complete", work.attempt_id,
                                     count, partition_receipt_hash(metadata))
    receipt_params = {**_work_params(work), **asdict(receipt), "export_row_count": exports,
                      "duplicate_count": exports - count, "source_key_conflict_count": conflicts}
    sql.execute("BEGIN TRANSACTION", {})
    try:
        sql.execute(build_ingest_run_insert("TELEMETRY_STG", "OBSERVE_INGEST_RUN"), params)
        sql.execute(build_ingest_run_update("TELEMETRY_STG", "OBSERVE_INGEST_RUN"), {
            "run_id": work.attempt_id, "status": "running", "ended_at": None,
            "pages_fetched": len(children), "rows_landed": count, "rows_skipped_duplicate": exports - count,
            "last_watermark_after": None, "error_class": None, "error_message_redacted": None,
        })
        run, _ = _read_run(sql, work, work.attempt_id, False)
        verify_partition_parent(sql, work, run, receipt, operation)
        columns = ", ".join(receipt_params)
        values = ", ".join(f"%({column})s" for column in receipt_params)
        sql.execute(f"INSERT INTO {RECEIPT} ({columns}) SELECT {values}", receipt_params)
        _verify_stored(sql, work, receipt, False, operation)
        sql.execute(build_ingest_run_update("TELEMETRY_STG", "OBSERVE_INGEST_RUN"), {
            "run_id": work.attempt_id, "status": "success", "ended_at": datetime.now(timezone.utc),
            "pages_fetched": len(children), "rows_landed": count, "rows_skipped_duplicate": exports - count,
            "last_watermark_after": None, "error_class": None, "error_message_redacted": None,
        })
        sql.execute("COMMIT", {})
        return receipt
    except BaseException:
        sql.execute("ROLLBACK", {})
        raise






class EmptyThresholdClient:
    def __init__(self, client):
        self.client = client

    def query_dataset(self, dataset_id, window, opal, *, manifest=None):
        for page, cursor, lines in self.client.query_dataset(dataset_id, window, opal):
            if lines:
                raise IngestError(ErrorClass.partial, "empty threshold catalog disagrees with raw export")
            yield page, cursor, lines
        if threshold_catalog(self.client, window) != ((), 0):
            raise IngestError(ErrorClass.partial, "empty threshold catalog changed during export")


class FixedCohortClient:
    def __init__(self, client, manifest):
        self.client, self.manifest = client, manifest

    def query_dataset(self, dataset_id, window, opal, *, manifest=None):
        if dataset_id != self.manifest.route_id or opal != self.manifest.approved_filter:
            raise ValueError("cohort request must exactly match its physical query manifest")
        yield from self.client.query_live_cohort(dataset_id, window, self.manifest)


def materialize_partitioned(client, sql, config, work, materialize, operation=None):
    if config.route_id not in PARTITIONED_ROUTE_IDS:
        return materialize(client, config, work, None)
    catalog_counts, source_count = (threshold_catalog(client, work.source_window) if config.route_id == "41000013"
                                    else ((), None))
    ids = tuple(key for key, count in catalog_counts) if config.route_id == "41000013" else config.native_ids
    if not ids:
        return materialize(EmptyThresholdClient(client), config, work, None)

    def cohort(group):
        manifest = build_live_manifest(get_live_route(config.route_id), group)
        child_config = replace(config, native_ids=group, all_reference=False, manifest=manifest)
        child_work = _child_work(work, group, new_run_id())
        parent_metadata = {
            "parent_scope_hash": work.identity.scope_hash,
            "partition_key": cohort_key(group),
            "execution_partition_kind": "native_id_cohort_v1",
            "request_query_opal": manifest.approved_filter,
            "request_query_hash": manifest.scope_hash,
        }
        if config.route_id == "41000013":
            parent_metadata["partition_catalog_counts"] = [
                [key, count] for key, count in catalog_counts if key in group
            ]
        return materialize(FixedCohortClient(client, manifest), child_config, child_work, parent_metadata)

    children = complete_cohorts(
        ids, lambda group: find_reusable_cohort(sql, work, group, catalog_counts, operation), cohort,
        cohorts=threshold_cohorts(catalog_counts) if config.route_id == "41000013" else None,
    )
    if (config.route_id == "41000013"
            and threshold_catalog(client, work.source_window) != (catalog_counts, source_count)):
        raise IngestError(ErrorClass.partial, "threshold catalog changed during export; parent publication is blocked")
    return publish_partition_parent(sql, work, config, children, ids, catalog_counts, source_count, operation)
