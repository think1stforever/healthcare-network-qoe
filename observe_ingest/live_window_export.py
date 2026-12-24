from __future__ import annotations

import hashlib
import json
from dataclasses import asdict
from datetime import datetime
from typing import Any, Mapping

from observe_ingest.native_raw_proof import FIELDS, LANDING, MAX_MEMBERS, MEMBER, _sql_frame, digest_expected_members
from observe_ingest.paginated_export import (
    MAX_DEADLINE_SECONDS,
    MAX_HTTP_REQUESTS,
    MAX_PAGINATED_ROW_COUNT,
    CursorPageMetadata,
    build_paginated_request,
)

WINDOW_RAW_KIND = "window_raw_export_v1"
WINDOW_RAW_RECEIPT_ALGORITHM = "window_native_member_digest_v1"
WINDOW_RAW_HASH_ALGORITHM = "window_raw_receipt_sha256_v1"
WINDOW_PAGE_HASH_ALGORITHM = "ordered_cursor_window_pages_sha256_v1"
WINDOW_PIECE_HASH_ALGORITHM = "sorted_landing_key_member_digest_v1"
MAX_WINDOW_RAW_MEMBERS = 1_000_000
MAX_WINDOW_HTTP_PAGE_SIZE = 10_000
WINDOW_EXPORT_FIELDS = frozenset({
    "version", "receipt_algorithm", "partition_hash_algorithm", "page_hash_algorithm",
    "piece_hash_algorithm", "cursor_sha256", "query_scope_sha256", "cursor_total_rows",
    "source_row_cap", "requested_page_size", "terminal_payload_sha256", "pages", "export_row_count",
    "unique_member_count", "duplicate_count", "source_key_conflict_count", "proof_piece_count", "proof_pieces",
})
WINDOW_PIECE_FIELDS = frozenset({
    "piece_index", "first_landing_key", "last_landing_key", "member_count", "member_digest", "piece_id",
})
WINDOW_CONTEXT_FIELDS = (
    "source_dataset_id", "manifest_version", "route_id", "incident_id", "scope_hash", "scope_kind",
    "request_window_start", "request_window_end",
)


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _sha256(value: Any) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(char in "0123456789abcdef" for char in value)


def _integer(value: Any, minimum: int = 0) -> bool:
    return type(value) is int and value >= minimum


def _canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False).encode("utf-8")


def build_window_proof_pieces(members: Mapping[str, Mapping[str, Any]]) -> list[dict[str, Any]]:
    if len(members) > MAX_WINDOW_RAW_MEMBERS:
        raise ValueError("window unique member count exceeds the explicit one-million-row bound")
    keys = sorted(members)
    if any(not isinstance(key, str) or not _sha256(key) or members[key].get("landing_key") != key for key in keys):
        raise ValueError("window source member key does not match immutable input metadata")
    for key in keys:
        row = members[key]
        if set(row) != set(FIELDS):
            raise ValueError("window source member metadata schema is not the frozen 17-field proof schema")
        for field in ("landing_key", "payload_hash", "schema_hash", "context_hash"):
            if not _sha256(row.get(field)):
                raise ValueError("window source member hash field is not lowercase SHA-256")
        for field in ("source_dataset_id", "source_event_time_status", "manifest_version", "route_id",
                      "scope_hash", "scope_version", "scope_kind"):
            if row[field] is not None and not isinstance(row[field], str):
                raise ValueError("window source member identifier or status must retain its explicit string type")
        for field in ("source_event_time", "request_window_start", "request_window_end"):
            if row[field] is not None and not isinstance(row[field], datetime):
                raise ValueError("window source timestamp field must be datetime or null")
        if row["source_event_key"] is not None and not _sha256(row["source_event_key"]):
            raise ValueError("window source event key must be lowercase SHA-256 or null")
        label = row["source_dataset_label"]
        if label is not None and (not isinstance(label, str) or len(label.encode("utf-8")) > 256):
            raise ValueError("window source label exceeds the fixed landing column bound")
        if any(isinstance(row[field], str) and len(row[field].encode("utf-8")) > 64
               for field in ("source_event_time_status", "manifest_version", "scope_version", "scope_kind")):
            raise ValueError("window source status or version exceeds its fixed landing column bound")
    pieces = []
    for piece_index, offset in enumerate(range(0, len(keys), MAX_MEMBERS)):
        selected = keys[offset:offset + MAX_MEMBERS]
        expected = {key: members[key] for key in selected}
        member_digest = digest_expected_members(expected)
        descriptor = {
            "piece_index": piece_index,
            "first_landing_key": selected[0],
            "last_landing_key": selected[-1],
            "member_count": len(selected),
            "member_digest": member_digest,
        }
        descriptor["piece_id"] = hashlib.sha256(_canonical({
            "algorithm": WINDOW_PIECE_HASH_ALGORITHM,
            **descriptor,
        })).hexdigest()
        pieces.append(descriptor)
    return pieces


def _source_key_conflict_count(members: Mapping[str, Mapping[str, Any]]) -> int:
    values: dict[str, set[str]] = {}
    for member in members.values():
        source_key = member.get("source_event_key")
        if source_key is not None:
            values.setdefault(source_key, set()).add(member["payload_hash"])
    return sum(len(payload_hashes) > 1 for payload_hashes in values.values())


def build_window_export(pages: list[Mapping[str, Any]], members: Mapping[str, Mapping[str, Any]],
                        *, export_row_count: int) -> dict[str, Any]:
    if type(export_row_count) is not int or export_row_count < 0:
        raise ValueError("window export occurrence count must be a nonnegative integer")
    validate_window_pages(pages)
    if len(members) > MAX_WINDOW_RAW_MEMBERS:
        raise ValueError("window unique member count exceeds the explicit one-million-row bound")
    total = pages[-1]["total_rows"]
    if export_row_count != total or sum(page["row_count"] for page in pages) != total:
        raise ValueError("window occurrence count differs from the complete source page cover")
    if total >= pages[-1]["source_row_cap"]:
        raise ValueError("window source total reached the configured source row cap")
    pieces = build_window_proof_pieces(members)
    metadata = {
        "version": WINDOW_RAW_KIND,
        "receipt_algorithm": WINDOW_RAW_RECEIPT_ALGORITHM,
        "partition_hash_algorithm": WINDOW_RAW_HASH_ALGORITHM,
        "page_hash_algorithm": WINDOW_PAGE_HASH_ALGORITHM,
        "piece_hash_algorithm": WINDOW_PIECE_HASH_ALGORITHM,
        "cursor_sha256": pages[-1]["cursor_sha256"],
        "query_scope_sha256": pages[-1]["query_scope_sha256"],
        "cursor_total_rows": total,
        "source_row_cap": pages[-1]["source_row_cap"],
        "requested_page_size": pages[-1]["requested_page_size"],
        "terminal_payload_sha256": pages[-1]["cumulative_payload_sha256"],
        "pages": [dict(page) for page in pages],
        "export_row_count": export_row_count,
        "unique_member_count": len(members),
        "duplicate_count": export_row_count - len(members),
        "source_key_conflict_count": _source_key_conflict_count(members),
        "proof_piece_count": len(pieces),
        "proof_pieces": pieces,
    }
    validate_window_export(metadata)
    return metadata


def window_raw_receipt_hash(metadata: Mapping[str, Any]) -> str:
    validate_window_export(metadata)
    return hashlib.sha256(_canonical(dict(metadata))).hexdigest()


def _validate_piece(piece: Mapping[str, Any], index: int) -> None:
    if not isinstance(piece, Mapping) or set(piece) != WINDOW_PIECE_FIELDS:
        raise ValueError("window proof-piece descriptor schema changed")
    if type(piece.get("piece_index")) is not int or piece["piece_index"] != index:
        raise ValueError("window proof-piece order changed")
    if (not _sha256(piece.get("first_landing_key")) or not _sha256(piece.get("last_landing_key"))
            or piece["first_landing_key"] > piece["last_landing_key"]):
        raise ValueError("window proof-piece key bounds are invalid")
    if not _integer(piece.get("member_count"), 1) or piece["member_count"] > MAX_MEMBERS:
        raise ValueError("window proof-piece actual bound must be within 100000 members")
    if (not _sha256(piece.get("member_digest")) or not _sha256(piece.get("piece_id"))):
        raise ValueError("window proof-piece digest is invalid")
    body = {key: piece[key] for key in (
        "piece_index", "first_landing_key", "last_landing_key", "member_count", "member_digest",
    )}
    expected_id = hashlib.sha256(_canonical({"algorithm": WINDOW_PIECE_HASH_ALGORITHM, **body})).hexdigest()
    if piece["piece_id"] != expected_id:
        raise ValueError("window proof-piece ID does not bind its exact range/count/digest")


def validate_window_pages(pages: list[Mapping[str, Any]]) -> None:
    if not isinstance(pages, list) or not pages or len(pages) >= MAX_HTTP_REQUESTS:
        raise ValueError("window source requires a bounded nonempty cursor page cover")
    previous_requests = 1
    observed = 0
    lineage = None
    first_page = True
    page_field_names = set(CursorPageMetadata.__dataclass_fields__)
    for index, value in enumerate(pages):
        if not isinstance(value, Mapping) or set(value) != page_field_names:
            raise ValueError("window cursor page descriptor schema changed")
        page = CursorPageMetadata(**dict(value))
        if page.version != "observe-cursor-page-v1":
            raise ValueError("unknown cursor page version")
        for field in ("cursor_sha256", "query_scope_sha256", "body_sha256", "cumulative_payload_sha256"):
            if not _sha256(getattr(page, field)):
                raise ValueError("invalid cursor page hash")
        for field in ("page_index", "offset", "row_count", "total_rows", "observed_rows", "source_row_cap",
                      "requested_page_size", "http_request_count"):
            if not _integer(getattr(page, field)):
                raise ValueError("invalid cursor page count")
        if type(page.complete) is not bool or page.independent_source_count is not None:
            raise ValueError("window page must retain independent uncapped source total policy")
        if (page.page_index != index or page.offset != observed or page.source_row_cap > MAX_PAGINATED_ROW_COUNT
                or page.total_rows >= page.source_row_cap or page.requested_page_size > MAX_WINDOW_HTTP_PAGE_SIZE
                or page.row_count > page.requested_page_size
                or page.http_request_count > MAX_HTTP_REQUESTS or page.http_request_count <= previous_requests):
            raise ValueError("window page order, policy, cap, or request sequence changed")
        if first_page:
            if page.offset != 0 or page.http_request_count < 2:
                raise ValueError("window first page has no bounded initial cursor request")
            lineage = (page.cursor_sha256, page.query_scope_sha256, page.total_rows,
                       page.source_row_cap, page.requested_page_size)
            first_page = False
        elif tuple((page.cursor_sha256, page.query_scope_sha256, page.total_rows, page.source_row_cap,
                    page.requested_page_size)) != lineage:
            raise ValueError("window cursor lineage or page policy changed")
        expected_rows = min(page.requested_page_size, page.total_rows - page.offset)
        if (page.offset > page.total_rows or page.row_count != expected_rows
                or page.observed_rows != page.offset + page.row_count):
            raise ValueError("window page count or offset cover changed")
        is_last = index == len(pages) - 1
        if page.complete != is_last:
            raise ValueError("window source has a premature or missing terminal page")
        if is_last:
            if page.next_offset is not None or page.observed_rows != page.total_rows:
                raise ValueError("window terminal page does not exactly cover source total")
        elif (page.row_count <= 0 or type(page.next_offset) is not int or page.next_offset != page.observed_rows
              or page.observed_rows >= page.total_rows):
            raise ValueError("window nonterminal page has a gap or empty page")
        observed = page.observed_rows
        previous_requests = page.http_request_count
    if observed != pages[-1]["total_rows"]:
        raise ValueError("window page cover ended before source total")


def validate_window_export(metadata: Mapping[str, Any]) -> None:
    if not isinstance(metadata, Mapping) or set(metadata) != WINDOW_EXPORT_FIELDS:
        raise ValueError("window export metadata schema changed")
    for field, expected in (
        ("version", WINDOW_RAW_KIND), ("receipt_algorithm", WINDOW_RAW_RECEIPT_ALGORITHM),
        ("partition_hash_algorithm", WINDOW_RAW_HASH_ALGORITHM), ("page_hash_algorithm", WINDOW_PAGE_HASH_ALGORITHM),
        ("piece_hash_algorithm", WINDOW_PIECE_HASH_ALGORITHM),
    ):
        if metadata.get(field) != expected:
            raise ValueError("window export algorithm or version changed")
    for field in ("cursor_sha256", "query_scope_sha256", "terminal_payload_sha256"):
        if not _sha256(metadata.get(field)):
            raise ValueError("window export source attestation is invalid")
    if any(not _integer(metadata.get(field)) for field in (
        "cursor_total_rows", "source_row_cap", "requested_page_size", "export_row_count",
        "unique_member_count", "duplicate_count", "source_key_conflict_count", "proof_piece_count",
    )):
        raise ValueError("window export counts are invalid")
    pages = metadata["pages"]
    validate_window_pages(pages)
    terminal = pages[-1]
    if (metadata["cursor_sha256"] != terminal["cursor_sha256"]
            or metadata["query_scope_sha256"] != terminal["query_scope_sha256"]
            or metadata["cursor_total_rows"] != terminal["total_rows"]
            or metadata["source_row_cap"] != terminal["source_row_cap"]
            or metadata["requested_page_size"] != terminal["requested_page_size"]
            or metadata["terminal_payload_sha256"] != terminal["cumulative_payload_sha256"]
            or metadata["source_row_cap"] <= metadata["cursor_total_rows"]):
        raise ValueError("window export page terminal summary changed")
    if (metadata["export_row_count"] != metadata["cursor_total_rows"]
            or metadata["export_row_count"] != sum(page["row_count"] for page in pages)
            or metadata["cursor_total_rows"] >= metadata["source_row_cap"]
            or metadata["cursor_total_rows"] >= MAX_PAGINATED_ROW_COUNT
            or metadata["duplicate_count"] != metadata["export_row_count"] - metadata["unique_member_count"]
            or metadata["unique_member_count"] > MAX_WINDOW_RAW_MEMBERS
            or metadata["unique_member_count"] > metadata["export_row_count"]):
        raise ValueError("window export occurrence or unique membership count changed")
    pieces = metadata["proof_pieces"]
    if not isinstance(pieces, list) or len(pieces) != metadata["proof_piece_count"]:
        raise ValueError("window proof-piece list/count mismatch")
    prior_last = None
    member_total = 0
    for index, piece in enumerate(pieces):
        _validate_piece(piece, index)
        if prior_last is not None and prior_last >= piece["first_landing_key"]:
            raise ValueError("window proof-piece key ranges overlap or are not ordered")
        if index < len(pieces) - 1 and piece["member_count"] != MAX_MEMBERS:
            raise ValueError("window proof-piece boundary is not the deterministic 100000-key chunk")
        member_total += piece["member_count"]
        prior_last = piece["last_landing_key"]
    if member_total != metadata["unique_member_count"] or bool(pieces) != bool(member_total):
        raise ValueError("window proof-piece member cover differs from unique-member count")
    if metadata["unique_member_count"] == 0 and metadata["source_key_conflict_count"] != 0:
        raise ValueError("empty window cannot contain source-key conflicts")


def window_native_member_proof_sql(context_predicate: str = "TRUE") -> str:
    frames = " || ".join(
        _sql_frame(field).replace("M.", "J.").replace("L.", "J.") for field in FIELDS
    )
    landing_fields = ", ".join(f"L.{field}" for field in FIELDS if field != "source_event_key")
    unsafe = f"""SELECT DISTINCT L.landing_key FROM {MEMBER} M JOIN {LANDING} L
        ON L.landing_key = M.landing_key, LATERAL FLATTEN(INPUT => L.raw_payload, RECURSIVE => TRUE) F
        WHERE M.ingest_run_id = %(ingest_run_id)s AND TYPEOF(F.value) IN ('DOUBLE', 'DECIMAL')"""
    return f"""WITH expected_pieces AS (
    SELECT F.value:piece_index::NUMBER(10,0) AS piece_index,
        F.value:first_landing_key::VARCHAR AS first_landing_key,
        F.value:last_landing_key::VARCHAR AS last_landing_key,
        F.value:member_count::NUMBER(10,0) AS expected_member_count,
        F.value:member_digest::VARCHAR AS expected_member_digest
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(%(proof_pieces_json)s))) F
), assigned_members AS (
    SELECT M.landing_key AS member_landing_key, M.payload_hash AS member_payload_hash,
        M.source_event_key, M.source_payload_json, P.piece_index
    FROM {MEMBER} M LEFT JOIN expected_pieces P
        ON M.landing_key >= P.first_landing_key AND M.landing_key <= P.last_landing_key
    WHERE M.ingest_run_id = %(ingest_run_id)s
), unsafe_payloads AS ({unsafe}), joined_all AS (
    SELECT M.member_landing_key, M.member_payload_hash, M.source_event_key, M.source_payload_json,
        M.piece_index, L.run_id AS landing_run_id, {landing_fields},
        COUNT(L.landing_key) OVER (PARTITION BY M.member_landing_key) AS landing_match_count,
        IFF(L.landing_key IS NULL OR M.member_payload_hash IS NULL OR M.source_payload_json IS NULL
            OR M.member_payload_hash IS DISTINCT FROM L.payload_hash
            OR SHA2(M.source_payload_json, 256) IS DISTINCT FROM M.member_payload_hash
            OR TRY_PARSE_JSON(M.source_payload_json) IS NULL
            OR TRY_PARSE_JSON(M.source_payload_json) IS DISTINCT FROM L.raw_payload
            OR TYPEOF(L.raw_payload) IN ('DOUBLE', 'DECIMAL')
            OR U.landing_key IS NOT NULL
            OR NOT COALESCE(({context_predicate}), FALSE), 1, 0) AS bad_payload
    FROM assigned_members M LEFT JOIN {LANDING} L ON L.landing_key = M.member_landing_key
    LEFT JOIN unsafe_payloads U ON U.landing_key = M.member_landing_key
), ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY piece_index
        ORDER BY member_landing_key, landing_run_id) AS actual_ordinal
    FROM joined_all WHERE piece_index IS NOT NULL
), digest_inputs AS (
    SELECT J.piece_index, J.member_landing_key, LOWER(SHA2({frames}, 256)) AS row_digest
    FROM ranked J
    WHERE J.actual_ordinal <= {MAX_MEMBERS} AND J.landing_match_count = 1
), piece_hashes AS (
    SELECT piece_index, COUNT(*) AS digest_input_count,
        LOWER(SHA2(COALESCE(LISTAGG(row_digest, '') WITHIN GROUP (ORDER BY member_landing_key), ''), 256)) AS proof_hash
    FROM digest_inputs GROUP BY piece_index
), member_counts AS (
    SELECT piece_index, COUNT(*) AS actual_row_count, COUNT(DISTINCT member_landing_key) AS unique_member_count,
        MIN(member_landing_key) AS actual_first_landing_key, MAX(member_landing_key) AS actual_last_landing_key
    FROM assigned_members WHERE piece_index IS NOT NULL GROUP BY piece_index
), joined_counts AS (
    SELECT piece_index, COUNT(*) AS actual_joined_row_count,
        COALESCE(SUM(bad_payload), 0) AS bad_payload_count,
        COUNT(DISTINCT IFF(landing_match_count > 1, member_landing_key, NULL)) AS duplicate_landing_key_count
    FROM joined_all WHERE piece_index IS NOT NULL GROUP BY piece_index
), piece_results AS (
    SELECT P.piece_index, P.expected_member_count,
        COALESCE(M.actual_row_count, 0) AS actual_member_count,
        COALESCE(M.unique_member_count, 0) AS unique_member_count,
        M.actual_first_landing_key, M.actual_last_landing_key,
        COALESCE(J.actual_joined_row_count, 0) AS actual_joined_row_count,
        COALESCE(J.bad_payload_count, 0) AS bad_payload_count,
        COALESCE(J.duplicate_landing_key_count, 0) AS duplicate_landing_key_count,
        COALESCE(H.digest_input_count, 0) AS digest_input_count,
        H.proof_hash
    FROM expected_pieces P LEFT JOIN member_counts M USING (piece_index)
    LEFT JOIN joined_counts J USING (piece_index) LEFT JOIN piece_hashes H USING (piece_index)
), member_summary AS (
    SELECT COUNT(*) AS actual_row_count, COUNT(DISTINCT member_landing_key) AS unique_member_count,
        COALESCE(SUM(IFF(piece_index IS NULL, 1, 0)), 0) AS unassigned_member_count,
        COALESCE(COUNT(*) - COUNT(DISTINCT member_landing_key), 0) AS duplicate_member_count
    FROM assigned_members
), missing_pieces AS (
    SELECT COALESCE(COUNT_IF(COALESCE(M.actual_row_count, 0) <> P.expected_member_count), 0) AS missing_piece_count
    FROM expected_pieces P LEFT JOIN member_counts M USING (piece_index)
), conflicts AS (
    SELECT COUNT(*) AS source_key_conflict_count FROM (
        SELECT source_event_key FROM assigned_members WHERE source_event_key IS NOT NULL
        GROUP BY source_event_key HAVING COUNT(DISTINCT member_payload_hash) > 1)
), proof_summary AS (
    SELECT COALESCE(COUNT_IF(actual_member_count > {MAX_MEMBERS}
        OR actual_joined_row_count > {MAX_MEMBERS}), 0) AS overflow_count,
        COALESCE(SUM(bad_payload_count), 0) AS bad_payload_count,
        COALESCE(SUM(duplicate_landing_key_count), 0) AS duplicate_landing_key_count
    FROM piece_results
)
SELECT 'summary' AS row_kind, NULL::NUMBER(10,0) AS piece_index,
    NULL::NUMBER(10,0) AS expected_member_count, NULL::NUMBER(10,0) AS actual_member_count,
    NULL::NUMBER(10,0) AS actual_joined_row_count, NULL::NUMBER(10,0) AS digest_input_count,
    NULL::VARCHAR AS proof_hash,
    S.actual_row_count, S.unique_member_count, S.unassigned_member_count, S.duplicate_member_count,
    MP.missing_piece_count, C.source_key_conflict_count, P.bad_payload_count, P.duplicate_landing_key_count,
    P.overflow_count, NULL::VARCHAR AS actual_first_landing_key, NULL::VARCHAR AS actual_last_landing_key
FROM member_summary S CROSS JOIN missing_pieces MP CROSS JOIN conflicts C CROSS JOIN proof_summary P
UNION ALL
SELECT 'piece' AS row_kind, R.piece_index, R.expected_member_count, R.actual_member_count,
    R.actual_joined_row_count, R.digest_input_count, R.proof_hash,
    S.actual_row_count, S.unique_member_count, S.unassigned_member_count, S.duplicate_member_count,
    MP.missing_piece_count, C.source_key_conflict_count, P.bad_payload_count, P.duplicate_landing_key_count,
    P.overflow_count, R.actual_first_landing_key, R.actual_last_landing_key
FROM piece_results R
CROSS JOIN member_summary S
CROSS JOIN missing_pieces MP
CROSS JOIN conflicts C
CROSS JOIN proof_summary P
ORDER BY row_kind, piece_index"""


def WindowCursorClient(client, config, work):
    return _WindowCursorClient(client, config, work)


class _WindowCursorClient:
    def __init__(self, client, config, work):
        self.client = client
        self.config = config
        self.work = work
        self.policy = config.pagination
        self.pages: list[dict[str, Any]] = []
        self.export_row_count = 0
        self._used = False
        self._complete = False
        if self.policy.page_size > MAX_WINDOW_HTTP_PAGE_SIZE:
            raise ValueError("window HTTP page size exceeds its unchanged 10000-row guard")

    def query_dataset(self, dataset_id, window, opal, *, manifest=None):
        from observe_ingest.live_cursor_pages import APPROVED_ORIGIN, _manifest, _page

        _require(not self._used and dataset_id == self.config.route_id and window == self.work.source_window
                 and opal == self.config.manifest.approved_filter and manifest in (None, self.config.manifest),
                 "window cursor query identity changed or was reused")
        configured_origin = getattr(self.client, "_configured_base_url", None)
        _require(configured_origin == APPROVED_ORIGIN,
                 "window materialization requires the exact approved Observe origin")
        _manifest(self.work, {"all_reference": True, "native_ids": []})
        self._used = True
        policy = self.policy
        iterator = self.client.query_dataset(
            dataset_id, window, opal, manifest=self.config.manifest, paginated=True,
            row_count=policy.row_count, page_size=policy.page_size,
            deadline_seconds=policy.deadline_seconds, max_http_requests=policy.max_http_requests,
        )
        cumulative = hashlib.sha256()
        observed = 0
        lineage = None
        previous_requests = 1
        terminal = False
        try:
            for page_index, serialized, lines in iterator:
                page = _page(json.loads(serialized))
                _require(not terminal and page_index == len(self.pages) and page.page_index == page_index,
                         "window cursor page index repeated or follows terminal")
                _, _, query_hash = build_paginated_request(
                    APPROVED_ORIGIN, dataset_id, window, opal, policy.row_count,
                )
                _require(page.source_row_cap == policy.row_count
                         and page.requested_page_size == policy.page_size
                         and page.http_request_count <= policy.max_http_requests
                         and page.query_scope_sha256 == query_hash,
                         "window source execution policy changed")
                if lineage is None:
                    _require(page.offset == 0 and page.http_request_count >= 2,
                             "window first page must begin at zero after cursor creation")
                    lineage = (page.cursor_sha256, page.query_scope_sha256, page.total_rows,
                               page.source_row_cap, page.requested_page_size)
                else:
                    _require((page.cursor_sha256, page.query_scope_sha256, page.total_rows,
                              page.source_row_cap, page.requested_page_size) == lineage
                             and page.offset == observed and page.http_request_count > previous_requests,
                             "window cursor snapshot, page offset, or request sequence changed")
                _require(page.offset == observed and len(lines) == page.row_count
                         and len(lines) <= policy.page_size,
                         "window page lines differ from validated cursor cover")
                for line in lines:
                    cumulative.update(line.encode("utf-8") + b"\n")
                _require(cumulative.hexdigest() == page.cumulative_payload_sha256,
                         "window normalized source-line stream attestation changed")
                observed = page.observed_rows
                previous_requests = page.http_request_count
                terminal = page.complete
                self.pages.append(asdict(page))
                self.export_row_count += len(lines)
                yield page_index, page.to_cursor(), lines
            _require(self.pages and terminal and observed == self.pages[-1]["total_rows"]
                     and self.export_row_count == observed,
                     "window source stopped before the complete terminal cursor page")
            validate_window_pages(self.pages)
            self._complete = True
        finally:
            close = getattr(iterator, "close", None)
            if close is not None:
                close()


def _context_conditions(work) -> tuple[str, dict[str, Any]]:
    from observe_ingest.live_landing import _context_hash, _source_context

    context = _source_context(work)
    context.update(scope_version=work.identity.manifest_version, context_hash=_context_hash(work, context))
    return " AND ".join(f"L.{field} IS NOT DISTINCT FROM %({field})s" for field in context), context


def _validate_grouped_summary(rows: list[dict[str, Any]], metadata: Mapping[str, Any]) -> dict[str, int | str]:
    pieces = metadata["proof_pieces"]
    summary_rows = [row for row in rows if row.get("row_kind") == "summary"]
    piece_rows = [row for row in rows if row.get("row_kind") == "piece"]
    if len(summary_rows) != 1 or len(piece_rows) != len(pieces):
        raise ValueError("window grouped proof must return one global summary and every proof piece")
    summary = summary_rows[0]
    for field in ("actual_row_count", "unique_member_count", "unassigned_member_count", "duplicate_member_count",
                  "missing_piece_count", "source_key_conflict_count", "bad_payload_count",
                  "duplicate_landing_key_count", "overflow_count"):
        if type(summary.get(field)) is not int or summary[field] < 0:
            raise ValueError("window grouped proof reports invalid global count")
    if (summary["actual_row_count"] != metadata["unique_member_count"]
            or summary["unique_member_count"] != metadata["unique_member_count"]
            or summary["unassigned_member_count"] != 0
            or summary["duplicate_member_count"] != 0
            or summary["missing_piece_count"] != 0
            or summary["source_key_conflict_count"] != metadata["source_key_conflict_count"]
            or summary["bad_payload_count"] != 0
            or summary["duplicate_landing_key_count"] != 0
            or summary["overflow_count"] != 0):
        raise ValueError("window grouped proof reports extra, duplicate, unsafe, or out-of-range rows")
    by_index = {row.get("piece_index"): row for row in piece_rows}
    if set(by_index) != set(range(len(pieces))):
        raise ValueError("window grouped proof piece indexes changed")
    for piece in pieces:
        result = by_index[piece["piece_index"]]
        for field in ("expected_member_count", "actual_member_count", "actual_joined_row_count", "digest_input_count"):
            if type(result.get(field)) is not int or result[field] < 0:
                raise ValueError("window grouped proof reports invalid per-piece count")
        if (result["expected_member_count"] != piece["member_count"]
                or result["actual_member_count"] != piece["member_count"]
                or result["actual_joined_row_count"] != piece["member_count"]
                or result["digest_input_count"] != piece["member_count"]
                or result.get("actual_first_landing_key") != piece["first_landing_key"]
                or result.get("actual_last_landing_key") != piece["last_landing_key"]
                or result.get("proof_hash") != piece["member_digest"]):
            raise ValueError("window grouped proof does not match source-derived piece digest or exact extrema")
    return {
        "row_count": metadata["unique_member_count"],
        "proof_hash": window_raw_receipt_hash(metadata),
        "source_key_conflict_count": metadata["source_key_conflict_count"],
    }


def window_native_summary(sql_executor, run_id, work, metadata):
    from observe_ingest.live_landing import _rows

    validate_window_export(metadata)
    context_predicate, context = _context_conditions(work)
    rows = _rows(sql_executor, window_native_member_proof_sql(context_predicate), {
        "ingest_run_id": run_id,
        "proof_pieces_json": json.dumps(metadata["proof_pieces"], sort_keys=True, separators=(",", ":")),
        **context,
    })
    return _validate_grouped_summary(rows, metadata)


def _verify_actual_window_piece(piece, members) -> None:
    if (len(members) != piece["member_count"]
            or digest_expected_members(members) != piece["member_digest"]
            or min(members) != piece["first_landing_key"]
            or max(members) != piece["last_landing_key"]):
        raise ValueError("window actual member piece count, digest, or exact extrema changed")


def _verify_window_member_rows(members, work, metadata, expected=None) -> None:
    from observe_ingest.live_landing import _context_hash, _matches, _normalized, _source_context

    validate_window_export(metadata)
    pieces = metadata["proof_pieces"]
    context = _source_context(work)
    context.update(scope_version=work.identity.manifest_version, context_hash=_context_hash(work, context))
    piece_index = 0
    piece_members: dict[str, Mapping[str, Any]] = {}
    observed_keys = set() if expected is not None else None
    previous_key = None
    for actual in members:
        key = actual["landing_key"]
        if not isinstance(key, str) or (previous_key is not None and key <= previous_key):
            raise ValueError("window actual member iterator is not in unique landing-key order")
        previous_key = key
        if not _matches(actual, context):
            raise ValueError("window actual member context differs from approved source work")
        while piece_index < len(pieces) and key > pieces[piece_index]["last_landing_key"]:
            piece = pieces[piece_index]
            _verify_actual_window_piece(piece, piece_members)
            piece_members.clear()
            piece_index += 1
        if piece_index >= len(pieces):
            raise ValueError("window actual member lies outside the input-derived piece cover")
        piece = pieces[piece_index]
        if not piece["first_landing_key"] <= key <= piece["last_landing_key"]:
            raise ValueError("window actual member lies in a gap between input-derived proof ranges")
        if len(piece_members) >= MAX_MEMBERS:
            raise ValueError("window actual piece exceeds the 100000-member bound")
        stable = {field: actual[field] for field in FIELDS}
        piece_members[key] = stable
        if expected is not None:
            source = expected.get(key)
            if source is None or any(
                _normalized(source.get(field)) != _normalized(actual.get(field)) for field in FIELDS
            ):
                raise ValueError("window stored member differs from immutable pre-write source metadata")
            observed_keys.add(key)
    while piece_index < len(pieces):
        piece = pieces[piece_index]
        _verify_actual_window_piece(piece, piece_members)
        piece_members.clear()
        piece_index += 1
    if expected is not None and observed_keys != set(expected):
        raise ValueError("window actual member set differs from immutable pre-write source keys")


def verify_window_python_members(sql_executor, run_id, work, metadata, native_ids=None,
                                 expected: Mapping[str, Mapping[str, Any]] | None = None) -> None:
    from observe_ingest.live_landing import _iter_members

    members = _iter_members(sql_executor, run_id, work, native_ids, include_payload=False, native_eligible=True)
    _verify_window_member_rows(members, work, metadata, expected)


def verify_window_member_sequence(members, work, metadata,
                                  expected: Mapping[str, Mapping[str, Any]] | None = None) -> None:
    _verify_window_member_rows(members, work, metadata, expected)


def validate_window_receipt_lineage(run, receipt_row, receipt, work) -> None:
    from observe_ingest.live_cursor_pages import APPROVED_ORIGIN, PaginatedSourcePolicy, _manifest, _metadata
    from observe_ingest.live_landing import _context_hash, _matches, _source_context

    metadata = _metadata(run)
    window = metadata.get("window_export")
    validate_window_export(window)
    source_policy = metadata.get("window_source_policy")
    policy_fields = {"row_count", "page_size", "deadline_seconds", "max_http_requests"}
    if not isinstance(source_policy, Mapping) or set(source_policy) != policy_fields:
        raise ValueError("window source policy is missing or changed")
    policy = PaginatedSourcePolicy(**dict(source_policy))
    validate_window_page_source_bound(policy, window["pages"])
    if (policy.row_count != window["source_row_cap"]
            or policy.page_size != window["requested_page_size"]):
        raise ValueError("window page cover differs from the original source policy")
    manifest = _manifest(work, metadata)
    _, _, query_hash = build_paginated_request(
        APPROVED_ORIGIN, work.identity.route_id, work.source_window, manifest.approved_filter, policy.row_count,
    )
    context = _source_context(work)
    context.update(scope_version=work.identity.manifest_version, context_hash=_context_hash(work, context))
    if (window["query_scope_sha256"] != query_hash or window["cursor_total_rows"] >= policy.row_count
            or not _matches(run, context)):
        raise ValueError("window request or run context differs from the current approved work")
    if (metadata.get("partition_kind") != WINDOW_RAW_KIND
            or metadata.get("raw_receipt_algorithm") != WINDOW_RAW_RECEIPT_ALGORITHM
            or metadata.get("partition_hash_algorithm") != WINDOW_RAW_HASH_ALGORITHM
            or metadata.get("attempt_id") != receipt.ingest_run_id
            or metadata.get("cycle_id") != receipt_row.get("cycle_id")
            or receipt_row.get("attempt_id") != receipt.ingest_run_id
            or window_raw_receipt_hash(window) != receipt.row_set_hash
            or receipt.row_count != window["unique_member_count"]
            or receipt_row.get("export_row_count") != window["export_row_count"]
            or receipt_row.get("duplicate_count") != window["duplicate_count"]
            or receipt_row.get("source_key_conflict_count") != window["source_key_conflict_count"]):
        raise ValueError("window receipt original attempt, source cover, or logical counts changed")

def validate_window_page_source_bound(policy, pages):
    if policy.row_count > MAX_PAGINATED_ROW_COUNT or policy.page_size > MAX_WINDOW_HTTP_PAGE_SIZE:
        raise ValueError("window source row/page policy exceeds the reviewed input bounds")
    if policy.max_http_requests > MAX_HTTP_REQUESTS or policy.deadline_seconds > MAX_DEADLINE_SECONDS:
        raise ValueError("window source request/deadline policy exceeds existing bounds")
    if not isinstance(pages, list) or not pages:
        raise ValueError("window source requires its persisted bounded page cover")
    if any(not isinstance(page, Mapping) or not _integer(page.get("http_request_count"), 1)
           or page["http_request_count"] > policy.max_http_requests for page in pages):
        raise ValueError("window page request sequence exceeds the persisted source policy")
