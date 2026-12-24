from __future__ import annotations

import hashlib
import json
import math
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone

from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.hashing import build_context_hash
from observe_ingest.live_routes import build_live_manifest, get_live_route
from observe_ingest.live_runtime import COMPLETE_STATUSES, MaterializationReceipt
from observe_ingest.live_target import OBSERVE_TENANT_ID
from observe_ingest.native_raw_proof import ALGORITHM, FIELDS, _sql_frame, digest_expected_members
from observe_ingest.paginated_export import (
    MAX_DEADLINE_SECONDS,
    MAX_HTTP_REQUESTS,
    MAX_PAGE_SIZE,
    MAX_PAGINATED_ROW_COUNT,
    CursorPageMetadata,
    build_paginated_request,
)
from observe_ingest.run_id import new_run_id

CURSOR_KIND = "cursor_paged_raw_export_v1"
CURSOR_HASH_ALGORITHM = "ordered_cursor_child_receipts_sha256_v1"
PAGE_KIND = "cursor_page_v1"
CURSOR_ROUTE_IDS = frozenset({"41000008", "41000013"})
APPROVED_ORIGIN = f"https://{OBSERVE_TENANT_ID}.observeinc.com"


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _digest(value):
    return isinstance(value, str) and len(value) == 64 and all(ch in "0123456789abcdef" for ch in value)


def _integer(value, minimum=0):
    return type(value) is int and value >= minimum


def _metadata(run):
    document = run["raw_manifest"]
    return (json.loads(document) if isinstance(document, str) else document)["run_metadata"]


@dataclass(frozen=True)
class PaginatedSourcePolicy:
    row_count: int
    page_size: int
    deadline_seconds: float
    max_http_requests: int

    def __post_init__(self):
        for value, maximum in ((self.row_count, MAX_PAGINATED_ROW_COUNT), (self.page_size, MAX_PAGE_SIZE),
                               (self.max_http_requests, MAX_HTTP_REQUESTS)):
            _require(_integer(value, 1) and value <= maximum, "invalid explicit pagination bound")
        _require(type(self.deadline_seconds) in (int, float) and math.isfinite(self.deadline_seconds)
                 and 0 < self.deadline_seconds <= MAX_DEADLINE_SECONDS, "invalid pagination deadline")


def _page(value):
    _require(isinstance(value, dict), "cursor page metadata must be an object")
    page = CursorPageMetadata(**value)
    _require(page.version == "observe-cursor-page-v1", "unknown cursor page version")
    for field in ("cursor_sha256", "query_scope_sha256", "body_sha256", "cumulative_payload_sha256"):
        _require(_digest(getattr(page, field)), "invalid cursor page hash")
    for field in ("page_index", "offset", "row_count", "total_rows", "observed_rows"):
        _require(_integer(getattr(page, field)), "invalid cursor page count")
    _require(type(page.complete) is bool and page.independent_source_count is None,
             "integration requires uncapped source total without count override")
    _require(_integer(page.source_row_cap, 1) and page.source_row_cap <= MAX_PAGINATED_ROW_COUNT
             and page.total_rows < page.source_row_cap, "cursor source cap reached or invalid")
    _require(_integer(page.requested_page_size, 1) and page.requested_page_size <= MAX_PAGE_SIZE,
             "invalid requested cursor page size")
    _require(_integer(page.http_request_count, 1) and page.http_request_count <= MAX_HTTP_REQUESTS,
             "invalid cursor request count")
    _require(page.offset <= page.total_rows
             and page.row_count == min(page.requested_page_size, page.total_rows - page.offset)
             and page.observed_rows == page.offset + page.row_count, "cursor page span mismatch")
    if page.complete:
        _require(page.next_offset is None and page.observed_rows == page.total_rows, "incomplete terminal page")
    else:
        _require(_integer(page.next_offset, 1) and page.next_offset == page.observed_rows
                 and page.row_count > 0 and page.observed_rows < page.total_rows, "invalid next cursor offset")
    page.to_cursor()
    return page


def _manifest(work, metadata):
    _require(work.identity.route_id in CURSOR_ROUTE_IDS and metadata.get("all_reference") is True
             and metadata.get("native_ids") == [], "cursor route requires approved ALL reference scope")
    manifest = build_live_manifest(get_live_route(work.identity.route_id), (), all_reference=True)
    _require(manifest.approved_filter == "filter true" and manifest.scope_hash == work.identity.scope_hash
             and manifest.version == work.identity.manifest_version, "cursor parent semantic scope changed")
    return manifest


def validate_cursor_page_run(metadata, work, run, manifest):
    _manifest(work, metadata)
    _require(metadata.get("execution_partition_kind") == PAGE_KIND
             and metadata.get("raw_receipt_algorithm") == ALGORITHM
             and "partition_kind" not in metadata and "parent_scope_hash" not in metadata,
             "invalid cursor child execution policy")
    parent_id = metadata.get("cursor_parent_ingest_run_id")
    _require(isinstance(parent_id, str) and bool(parent_id) and parent_id != run["run_id"],
             "invalid cursor child parent identity")
    _require(metadata.get("request_query_opal") == manifest.approved_filter
             and metadata.get("request_query_hash") == manifest.scope_hash, "cursor child query changed")
    page = _page(metadata.get("cursor_page"))
    _, _, query_hash = build_paginated_request(APPROVED_ORIGIN, work.identity.route_id, work.source_window,
                                                manifest.approved_filter, page.source_row_cap)
    _require(page.query_scope_sha256 == query_hash, "cursor child request scope changed")
    return page


class FixedCursorPageClient:
    def __init__(self, dataset_id, window, manifest, page, lines):
        self.dataset_id, self.window, self.manifest = dataset_id, window, manifest
        self.page, self.lines = page, tuple(lines)
        self.used = False
        _require(len(self.lines) == page.row_count, "cursor page line count changed")

    def query_dataset(self, dataset_id, window, opal, *, manifest=None):
        _require(not self.used and dataset_id == self.dataset_id and window == self.window
                 and opal == self.manifest.approved_filter and manifest in (None, self.manifest),
                 "fixed cursor page request mismatch or reuse")
        self.used = True
        yield self.page.page_index, self.page.to_cursor(), self.lines


def validate_cursor_cover(metadata, work, run):
    manifest = _manifest(work, metadata)
    _require(metadata.get("partition_kind") == CURSOR_KIND
             and metadata.get("partition_hash_algorithm") == CURSOR_HASH_ALGORITHM,
             "unknown cursor parent kind")
    children = metadata.get("cursor_children")
    _require(isinstance(children, list) and 1 <= len(children) < MAX_HTTP_REQUESTS,
             "cursor parent requires bounded complete children")
    runs = set()
    observed, previous_requests = 0, 1
    lineage = None
    for index, child in enumerate(children):
        _require(isinstance(child, dict) and set(child) == {
            "page", "status", "ingest_run_id", "row_count", "row_set_hash", "raw_receipt_algorithm",
            "export_row_count", "duplicate_count"}, "cursor child descriptor schema changed")
        run_id = child["ingest_run_id"]
        _require(isinstance(run_id, str) and bool(run_id) and run_id not in runs and run_id != run["run_id"],
                 "cursor child run duplicated or invalid")
        runs.add(run_id)
        page = _page(child["page"])
        _require(page.page_index == index and page.offset == observed
                 and page.complete == (index == len(children) - 1), "cursor cover gap or premature terminal")
        current = (page.cursor_sha256, page.query_scope_sha256, page.total_rows,
                   page.source_row_cap, page.requested_page_size)
        _require(lineage is None or lineage == current, "cursor snapshot lineage changed")
        lineage = current
        _require(page.http_request_count > previous_requests, "cursor request sequence changed")
        previous_requests = page.http_request_count
        observed = page.observed_rows
        _require(child["raw_receipt_algorithm"] == ALGORITHM and child["status"] in COMPLETE_STATUSES
                 and _integer(child["row_count"]) and child["row_count"] <= MAX_PAGE_SIZE
                 and _integer(child["duplicate_count"]) and _integer(child["export_row_count"])
                 and child["export_row_count"] == page.row_count
                 and child["row_count"] + child["duplicate_count"] == page.row_count
                 and (child["status"] == "empty_complete") == (child["row_count"] == 0)
                 and _digest(child["row_set_hash"]), "cursor child receipt count or algorithm changed")
    cursor_hash, query_hash, total, cap, size = lineage
    _require(observed == total and metadata.get("cursor_sha256") == cursor_hash
             and metadata.get("query_scope_sha256") == query_hash and metadata.get("cursor_total_rows") == total
             and metadata.get("source_row_cap") == cap and metadata.get("requested_page_size") == size
             and metadata.get("terminal_payload_sha256") == children[-1]["page"]["cumulative_payload_sha256"],
             "cursor terminal cover summary changed")
    _, _, expected_hash = build_paginated_request(APPROVED_ORIGIN, work.identity.route_id, work.source_window,
                                                 manifest.approved_filter, cap)
    _require(query_hash == expected_hash, "cursor parent request scope changed")
    if total == 0:
        _require(len(children) == 1, "empty cursor requires exactly one empty page")
    return total


def cursor_parent_receipt_hash(metadata):
    fields = ("partition_kind", "partition_hash_algorithm", "cursor_sha256", "query_scope_sha256",
              "cursor_total_rows", "source_row_cap", "requested_page_size", "terminal_payload_sha256",
              "cursor_children", "cursor_union_summary", "scope_snapshot_id", "captured_at_utc",
              "cycle_id", "attempt_id", "native_ids", "all_reference", "payload_policy", "source_kind")
    proof = {field: metadata[field] for field in fields}
    return hashlib.sha256(json.dumps(proof, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                                     allow_nan=False).encode()).hexdigest()


def cursor_union_summary(sql, child_run_ids):
    from observe_ingest.live_landing import LANDING, MEMBER, _rows

    _require(len(set(child_run_ids)) == len(child_run_ids) and 0 < len(child_run_ids) < MAX_HTTP_REQUESTS,
             "invalid cursor union child identities")
    frames = " || ".join(_sql_frame(field) for field in FIELDS)
    query = f"""WITH selected AS (
    SELECT M.landing_key, M.payload_hash, M.source_event_key, M.source_payload_json,
        SHA2({frames}, 256) AS member_digest
    FROM {MEMBER} M JOIN {LANDING} L ON L.landing_key = M.landing_key
    WHERE M.ingest_run_id IN (SELECT value::VARCHAR FROM TABLE(FLATTEN(INPUT =>
        PARSE_JSON(%(child_run_ids_json)s))))
), overlaps AS (
    SELECT landing_key FROM selected GROUP BY landing_key
    HAVING COUNT(DISTINCT member_digest) > 1 OR COUNT(DISTINCT source_payload_json) > 1
), conflicts AS (
    SELECT source_event_key FROM selected WHERE source_event_key IS NOT NULL
    GROUP BY source_event_key HAVING COUNT(DISTINCT payload_hash) > 1
)
SELECT COUNT(DISTINCT landing_key) AS membership_row_count,
    (SELECT COUNT(*) FROM conflicts) AS source_key_conflict_count,
    (SELECT COUNT(*) FROM overlaps) AS bad_overlap_count FROM selected"""
    rows = _rows(sql, query, {"child_run_ids_json": json.dumps(child_run_ids, separators=(",", ":"))})
    _require(len(rows) == 1 and all(_integer(rows[0].get(field)) for field in (
        "membership_row_count", "source_key_conflict_count", "bad_overlap_count")),
        "cursor union summary must contain exact scalar counts")
    _require(rows[0]["bad_overlap_count"] == 0, "cursor union has conflicting overlapping member metadata")
    return rows[0]


def _child_work(work, run_id):
    return replace(work, attempt_id=run_id)


def verify_cursor_parent(sql, work, run, receipt, operation=None):
    from observe_ingest.live_landing import RECEIPT, _matches, _read_run, _rows, _source_context, verify_raw_receipt

    metadata = _metadata(run)
    total = validate_cursor_cover(metadata, work, run)
    _require(run["run_id"] == receipt.ingest_run_id, "cursor parent receipt lineage changed")
    _require(metadata.get("attempt_id") == run["run_id"], "cursor original parent attempt changed")
    for child in metadata["cursor_children"]:
        child_work = _child_work(work, child["ingest_run_id"])
        child_receipt = MaterializationReceipt(**{key: child[key] for key in (
            "status", "ingest_run_id", "row_count", "row_set_hash")})
        child_run, _ = _read_run(sql, child_work, child_receipt.ingest_run_id, True)
        child_metadata = _metadata(child_run)
        _require(child_metadata.get("execution_partition_kind") == PAGE_KIND
                 and child_metadata.get("cursor_parent_ingest_run_id") == receipt.ingest_run_id
                 and child_metadata.get("cursor_page") == child["page"]
                 and all(child_metadata.get(field) == metadata.get(field) for field in (
                     "scope_snapshot_id", "captured_at_utc", "cycle_id"))
                 and child_metadata.get("attempt_id") == child_receipt.ingest_run_id,
                 "cursor child original parent or snapshot lineage changed")
        verify_raw_receipt(sql, child_work, child_receipt, operation)
        rows = _rows(sql, f"SELECT export_row_count, duplicate_count FROM {RECEIPT} "
                     "WHERE ingest_run_id = %(ingest_run_id)s", {"ingest_run_id": child_receipt.ingest_run_id})
        _require(len(rows) == 1 and all(rows[0].get(field) == child[field]
                                       and _integer(rows[0].get(field)) for field in (
                                           "export_row_count", "duplicate_count")),
                 "cursor child stored export count changed")
    summary = cursor_union_summary(sql, [child["ingest_run_id"] for child in metadata["cursor_children"]])
    count = summary["membership_row_count"]
    expected_summary = {"export_row_count": total, "membership_row_count": count,
                        "duplicate_count": total - count,
                        "source_key_conflict_count": summary["source_key_conflict_count"]}
    _require(count <= total and metadata.get("cursor_union_summary") == expected_summary
             and receipt.row_count == count and receipt.row_set_hash == cursor_parent_receipt_hash(metadata)
             and run["rows_landed"] == count and run["rows_skipped_duplicate"] == total - count,
             "cursor parent global member or receipt summary changed")
    _require(_matches(run, _source_context(work)), "cursor parent context changed")
    return summary["source_key_conflict_count"]


def publish_cursor_parent(sql, work, config, children, operation=None, snowflake_session_id=None):
    from observe_ingest.live_landing import RECEIPT, _read_run, _verify_stored, _work_params
    from observe_ingest.snowflake_sql import build_ingest_run_insert, build_ingest_run_update

    last = children[-1]["page"]
    summary = cursor_union_summary(sql, [child["ingest_run_id"] for child in children])
    total, count = last["total_rows"], summary["membership_row_count"]
    _require(count <= total, "cursor membership exceeds export total")
    route = get_live_route(config.route_id)
    metadata = {"native_ids": list(config.native_ids), "all_reference": config.all_reference,
                "payload_policy": route.payload_policy, "source_kind": route.source_kind,
                "scope_snapshot_id": config.snapshot_id, "captured_at_utc": config.captured_at_utc.isoformat(),
                "cycle_id": work.cycle_id, "attempt_id": work.attempt_id,
                "partition_kind": CURSOR_KIND, "partition_hash_algorithm": CURSOR_HASH_ALGORITHM,
                "cursor_sha256": last["cursor_sha256"], "query_scope_sha256": last["query_scope_sha256"],
                "cursor_total_rows": total, "source_row_cap": last["source_row_cap"],
                "requested_page_size": last["requested_page_size"],
                "terminal_payload_sha256": last["cumulative_payload_sha256"], "cursor_children": children,
                "cursor_union_summary": {"export_row_count": total, "membership_row_count": count,
                    "duplicate_count": total - count,
                    "source_key_conflict_count": summary["source_key_conflict_count"]}}
    if snowflake_session_id is not None:
        metadata["snowflake_session_id"] = snowflake_session_id
    context = build_context_hash(source_dataset_id=config.route_id, route_id=config.route_id,
        manifest_version=config.manifest.version, incident_id=None, window=work.source_window,
        scope_hash=config.manifest.scope_hash)
    raw_manifest = {"version": config.manifest.version, "route_id": config.route_id,
        "scope_hash": config.manifest.scope_hash, "scope_kind": config.manifest.scope_kind,
        "scope_version": config.manifest.scope_version, "required_fields": config.manifest.required_fields,
        "context_hash": context, "run_metadata": metadata}
    params = {"run_id": work.attempt_id, "manifest_version": config.manifest.version,
        "raw_manifest": json.dumps(raw_manifest), "source_dataset_id": config.route_id, "route_id": config.route_id,
        "incident_id": None, "request_window_start": work.source_window.start,
        "request_window_end": work.source_window.end, "scope_hash": config.manifest.scope_hash,
        "scope_version": config.manifest.scope_version, "scope_kind": config.manifest.scope_kind,
        "context_hash": context, "started_at": datetime.now(timezone.utc), "status": "running",
        "last_watermark_before": None, "notebook_git_sha": None}
    receipt = MaterializationReceipt("complete" if count else "empty_complete", work.attempt_id,
                                     count, cursor_parent_receipt_hash(metadata))
    ledger = {"run_id": work.attempt_id, "status": "running", "ended_at": None,
        "pages_fetched": len(children), "rows_landed": count, "rows_skipped_duplicate": total - count,
        "last_watermark_after": None, "error_class": None, "error_message_redacted": None}
    sql.execute("BEGIN TRANSACTION", {})
    try:
        sql.execute(build_ingest_run_insert("TELEMETRY_STG", "OBSERVE_INGEST_RUN"), params)
        sql.execute(build_ingest_run_update("TELEMETRY_STG", "OBSERVE_INGEST_RUN"), ledger)
        run, _ = _read_run(sql, work, work.attempt_id, False)
        verify_cursor_parent(sql, work, run, receipt, operation)
        receipt_params = {**_work_params(work), **asdict(receipt), "export_row_count": total,
            "duplicate_count": total - count, "source_key_conflict_count": summary["source_key_conflict_count"]}
        columns = ", ".join(receipt_params)
        values = ", ".join(f"%({column})s" for column in receipt_params)
        sql.execute(f"INSERT INTO {RECEIPT} ({columns}) SELECT {values}", receipt_params)
        _verify_stored(sql, work, receipt, False, operation)
        sql.execute(build_ingest_run_update("TELEMETRY_STG", "OBSERVE_INGEST_RUN"),
                    {**ledger, "status": "success", "ended_at": datetime.now(timezone.utc)})
        sql.execute("COMMIT", {})
        return receipt
    except BaseException:
        sql.execute("ROLLBACK", {})
        raise


def materialize_cursor_pages(client, sql, config, work, materialize_raw, operation=None, snowflake_session_id=None):
    from observe_ingest.live_landing import RECEIPT, _rows

    _require(config.route_id in CURSOR_ROUTE_IDS and config.all_reference
             and config.proof_algorithm == ALGORITHM and config.manifest.approved_filter == "filter true",
             "cursor materialization requires approved native ALL reference route")
    _require(getattr(client, "_configured_base_url", None) == APPROVED_ORIGIN,
             "cursor materialization requires exact approved Observe origin")
    _require(config.pagination is not None, "explicit pagination policy required")
    policy = config.pagination
    iterator = client.query_dataset(config.route_id, work.source_window, config.manifest.approved_filter,
        manifest=config.manifest, paginated=True, row_count=policy.row_count, page_size=policy.page_size,
        deadline_seconds=policy.deadline_seconds, max_http_requests=policy.max_http_requests)
    children = []
    cumulative = hashlib.sha256()
    try:
        for page_index, serialized, lines in iterator:
            page = _page(json.loads(serialized))
            _require(page_index == len(children) and page.page_index == page_index,
                     "cursor source page index changed")
            _, _, query_hash = build_paginated_request(APPROVED_ORIGIN, config.route_id, work.source_window,
                                                       config.manifest.approved_filter, policy.row_count)
            _require(page.source_row_cap == policy.row_count and page.requested_page_size == policy.page_size
                     and page.http_request_count <= policy.max_http_requests
                     and page.query_scope_sha256 == query_hash, "cursor source execution policy changed")
            if children:
                previous = _page(children[-1]["page"])
                _require(not previous.complete and page.offset == previous.observed_rows
                         and page.http_request_count > previous.http_request_count
                         and page.cursor_sha256 == previous.cursor_sha256
                         and page.total_rows == previous.total_rows, "cursor source snapshot or offset changed")
            else:
                _require(page.offset == 0 and page.http_request_count >= 2, "cursor first page changed")
            for line in lines:
                cumulative.update(line.encode("utf-8") + b"\n")
            _require(cumulative.hexdigest() == page.cumulative_payload_sha256,
                     "cursor original source stream changed")
            run_id = new_run_id()
            execution = {"execution_partition_kind": PAGE_KIND, "cursor_parent_ingest_run_id": work.attempt_id,
                "cursor_page": asdict(page), "request_query_opal": config.manifest.approved_filter,
                "request_query_hash": config.manifest.scope_hash}
            if snowflake_session_id is not None:
                execution["snowflake_session_id"] = snowflake_session_id
            fixed = FixedCursorPageClient(config.route_id, work.source_window, config.manifest, page, lines)
            receipt = materialize_raw(fixed, replace(config, pagination=None), _child_work(work, run_id), execution)
            if receipt.status not in COMPLETE_STATUSES:
                raise IngestError(ErrorClass.partial, "cursor child proof failed; parent publication blocked")
            _require(fixed.used and receipt.ingest_run_id == run_id,
                     "cursor child callback did not prove its allocated source page")
            rows = _rows(sql, f"SELECT export_row_count, duplicate_count FROM {RECEIPT} "
                         "WHERE ingest_run_id = %(ingest_run_id)s", {"ingest_run_id": receipt.ingest_run_id})
            _require(len(rows) == 1, "cursor child requires one durable receipt")
            children.append({"page": asdict(page), **asdict(receipt), "raw_receipt_algorithm": ALGORITHM,
                             "export_row_count": rows[0]["export_row_count"],
                             "duplicate_count": rows[0]["duplicate_count"]})
            del fixed, lines
        _require(children and children[-1]["page"]["complete"], "cursor export stopped before terminal page")
        return publish_cursor_parent(
            sql, work, config, children, operation, snowflake_session_id=snowflake_session_id,
        )
    finally:
        close = getattr(iterator, "close", None)
        if close is not None:
            close()


def read_cursor_membership(sql, work, run, receipt):
    from observe_ingest.live_landing import _read_members

    verify_cursor_parent(sql, work, run, receipt)
    members = {}
    for child in _metadata(run)["cursor_children"]:
        rows = _read_members(sql, child["ingest_run_id"], _child_work(work, child["ingest_run_id"]),
                             None, include_payload=True)
        _require(len(rows) == child["row_count"] and digest_expected_members(rows) == child["row_set_hash"],
                 "cursor child membership changed during current readback")
        for key, member in rows.items():
            _require(key not in members or members[key] == member, "cursor overlapping current members changed")
            members[key] = member
    _require(len(members) == receipt.row_count, "cursor current membership union changed")
    return tuple(members[key] for key in sorted(members))
