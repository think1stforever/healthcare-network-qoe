from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterator, Protocol

from observe_ingest.errors import ErrorClass, IngestError
from observe_ingest.event_compact import (
    compact_event_context_prefix,
    compact_event_row_json,
    compact_object_size,
    preflight_compact_context_strings,
    preflight_compact_event_row,
)
from observe_ingest.event_compact_sql import (
    EVENT_COMPACT_CONTEXT_FIELDS,
    EVENT_COMPACT_ROW_FIELDS,
    build_event_compact_stage_create,
    build_event_compact_stage_insert,
)
from observe_ingest.hashing import (
    REFERENCE_AGGREGATE_GRAINS,
    aggregate_grain_hash,
    build_context_hash,
    build_landing_key,
    payload_hash,
    schema_descriptor,
    schema_hash,
)
from observe_ingest.projections import PROJECTION_TABLE_BY_DATASET_ID, build_projection_merge, projection_params
from observe_ingest.redact import redact_for_error_column
from observe_ingest.route_manifest import E2E_EDGE_PREFIXES
from observe_ingest.scope import predicate_hash, validate_route_opal
from observe_ingest.snowflake_sql import (
    build_ingest_run_insert,
    build_ingest_run_update,
    build_landing_batch_merge,
    build_landing_stage_create,
    build_landing_stage_drop,
    build_landing_stage_insert,
)
from observe_ingest.types import LandingRow, Manifest, RunResult, Window
from observe_ingest.windowing import advance_watermark

LANDING_SCHEMA = "TELEMETRY_STG"
LANDING_TABLE = "OBSERVE_RAW_LANDING"
RUN_TABLE = "OBSERVE_INGEST_RUN"
LANDING_BATCH_SIZE = 500
MAX_LANDING_BATCH_BYTES = 4 * 1024 * 1024


class SqlExecutor(Protocol):
    def execute(self, sql: str, params: dict[str, Any]) -> int: ...


class ObserveClientLike(Protocol):
    def query_dataset(
        self, dataset_id: str, window: Window, opal: str = "", *, manifest: Manifest | None = None
    ) -> Iterator[tuple[int, str | None, list[str]]]: ...


def run(
    *,
    client: ObserveClientLike,
    sql_executor: SqlExecutor,
    manifest: Manifest,
    window: Window,
    incident_id: str | None,
    run_id: str,
    initial_watermark: datetime | None,
    dataset_id: str,
    started_at: datetime,
    opal: str = "",
    now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    dataset_label: str | None = None,
    notebook_git_sha: str | None = None,
    batch_size: int = LANDING_BATCH_SIZE,
    edge_site_prefixes: tuple[str, ...] = E2E_EDGE_PREFIXES,
    projection_enabled: bool = True,
    validate_row: Callable[[LandingRow], None] | None = None,
    source_line_observed: Callable[[LandingRow, str], str | None] | None = None,
    batch_landed: Callable[[list[LandingRow]], None] | None = None,
    verify_complete: Callable[[], None] | None = None,
    run_metadata: dict[str, Any] | None = None,
    include_error_details: bool = True,
    parse_source_time: Callable[[dict[str, Any]], tuple[datetime | None, str]] | None = None,
    merge_after_export: bool = False,
    compact_event: bool = False,
    stage_complete: Callable[[str], None] | None = None,
) -> RunResult:
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError("batch_size must be a positive integer")
    if type(compact_event) is not bool:
        raise ValueError("compact event selection must be explicit boolean")
    if compact_event and (
        dataset_id != "41000001" or manifest.route_id != "41000001" or not merge_after_export
        or projection_enabled or batch_size > 5000 or source_line_observed is None
        or batch_landed is None or stage_complete is None or verify_complete is None
    ):
        raise ValueError(
            "compact Event requires route 41000001, native source callbacks, a merged unprojected path, "
            "and the fixed batch cap"
        )
    if compact_event:
        if not isinstance(run_id, str) or not run_id:
            raise ValueError("compact Event run context requires a nonempty run id")
        preflight_compact_context_strings(
            (run_id, dataset_id, dataset_label, manifest.version, manifest.route_id, incident_id, opal,
             manifest.scope_hash, manifest.scope_version, manifest.scope_kind, manifest.baseline_schema_hash),
            max_bytes=MAX_LANDING_BATCH_BYTES,
        )
    if opal and manifest.approved_filter is None and manifest.scope_kind != "approved_projection":
        raise ValueError("OPAL filters require a manifest-approved predicate")
    filter_text = validate_route_opal(
        opal,
        scope_kind=manifest.scope_kind,
        approved_filter=manifest.approved_filter,
        approved_fields=manifest.approved_fields,
        approved_opal_sha256=manifest.approved_opal_sha256,
    )
    if manifest.scope_kind in {"approved_projection", "approved_reference_aggregate"} and (
        tuple(manifest.required_fields) != manifest.approved_fields
    ):
        raise ValueError("projection required_fields must match the ordered approved_fields")
    computed_scope_hash = predicate_hash(filter_text)
    if manifest.scope_hash is not None and manifest.scope_hash != computed_scope_hash:
        raise ValueError("scope_hash does not match the manifest predicate")
    scope_hash = computed_scope_hash
    scope_version = manifest.scope_version or manifest.version
    scope_kind = manifest.scope_kind
    aggregate_grain = (
        REFERENCE_AGGREGATE_GRAINS.get(dataset_id, ())
        if scope_kind == "approved_reference_aggregate" else ()
    )
    context_hash = build_context_hash(
        source_dataset_id=dataset_id,
        route_id=manifest.route_id,
        manifest_version=manifest.version,
        incident_id=incident_id,
        window=window,
        scope_hash=scope_hash,
    )
    compact_prefix = None
    compact_base_bytes = 0
    compact_ordinal = 0
    if compact_event:
        compact_context_values = {
            "run_id": run_id,
            "source_dataset_id": dataset_id,
            "source_dataset_label": dataset_label,
            "request_window_start": _sql_timestamp_value(window.start),
            "request_window_end": _sql_timestamp_value(window.end),
            "manifest_version": manifest.version,
            "route_id": manifest.route_id,
            "incident_id": incident_id,
            "scope_hash": scope_hash,
            "scope_version": scope_version,
            "scope_kind": scope_kind,
            "context_hash": context_hash,
        }
        compact_context = {field: compact_context_values[field] for field in EVENT_COMPACT_CONTEXT_FIELDS}
        compact_prefix, compact_base_bytes = compact_event_context_prefix(
            compact_context, max_bytes=MAX_LANDING_BATCH_BYTES,
        )
    sql_executor.execute(
        build_ingest_run_insert(LANDING_SCHEMA, RUN_TABLE),
        {
            "run_id": run_id,
            "manifest_version": manifest.version,
            "raw_manifest": json.dumps({
                "version": manifest.version,
                "route_id": manifest.route_id,
                "required_fields": manifest.required_fields,
                "baseline_schema_hash": manifest.baseline_schema_hash,
                "scope_hash": scope_hash,
                "scope_version": scope_version,
                "scope_kind": scope_kind,
                **({
                    "approved_fields": manifest.approved_fields,
                    "approved_opal_sha256": manifest.approved_opal_sha256,
                } if scope_kind in ("approved_projection", "approved_reference_aggregate") else {}),
                "context_hash": context_hash,
                **({"run_metadata": run_metadata} if run_metadata is not None else {}),
            }),
            "source_dataset_id": dataset_id,
            "route_id": manifest.route_id,
            "incident_id": incident_id,
            "request_window_start": window.start,
            "request_window_end": window.end,
            "scope_hash": scope_hash,
            "scope_version": scope_version,
            "scope_kind": scope_kind,
            "context_hash": context_hash,
            "started_at": started_at,
            "status": "running",
            "last_watermark_before": initial_watermark,
            "notebook_git_sha": notebook_git_sha,
        },
    )

    pages_fetched = 0
    rows_landed = 0
    rows_skipped_duplicate = 0
    rows_staged = 0
    status = "success"
    error_class: str | None = None
    error_message_redacted: str | None = None
    batch_sequence = 0
    batch: list[LandingRow] = []
    compact_row_parts: list[str] = []
    batch_bytes = compact_base_bytes if compact_event else 0
    stage_table = "QOE_LANDING_STAGE_" + hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:24].upper()
    stage_created = False

    def merge_staged(row_count: int, *, all_batches: bool = False) -> int:
        affected = sql_executor.execute(
            build_landing_batch_merge(
                LANDING_SCHEMA, LANDING_TABLE, stage_table,
                **({"aggregate_grain": aggregate_grain} if aggregate_grain else {}),
                **({"all_batches": True} if all_batches else {}),
            ),
            {} if all_batches else {"batch_sequence": batch_sequence},
        )
        if type(affected) is not int or affected < 0 or affected > row_count:
            raise RuntimeError("landing merge returned an invalid affected-row count")
        return affected

    def flush_batch() -> None:
        nonlocal batch, compact_row_parts, batch_bytes, batch_sequence, rows_landed, rows_skipped_duplicate, rows_staged
        if not batch:
            return
        if compact_event:
            envelope_suffix = "]}"
            batch_json = compact_prefix + ",".join(compact_row_parts) + envelope_suffix
            if len(batch_json.encode("utf-8")) != batch_bytes or batch_bytes > MAX_LANDING_BATCH_BYTES:
                raise RuntimeError("compact Event batch byte accounting mismatch")
            sql_executor.execute(
                build_event_compact_stage_insert(LANDING_SCHEMA, stage_table),
                {"batch_json": batch_json, "batch_sequence": batch_sequence},
            )
        else:
            records = [_landing_record(row) for row in batch]
            batch_json = json.dumps(records, separators=(",", ":"), ensure_ascii=False)
            sql_executor.execute(
                build_landing_stage_insert(LANDING_SCHEMA, stage_table),
                {"batch_json": batch_json, "batch_sequence": batch_sequence},
            )
        affected = 0 if merge_after_export else merge_staged(len(batch))
        if batch_landed is not None:
            batch_landed(batch)
        if not merge_after_export:
            rows_landed += affected
            rows_skipped_duplicate += len(batch) - affected
        rows_staged += len(batch)
        batch_sequence += 1
        batch = []
        compact_row_parts = []
        batch_bytes = compact_base_bytes if compact_event else 0

    try:
        if compact_event:
            sql_executor.execute(
                build_event_compact_stage_create(LANDING_SCHEMA, LANDING_TABLE, stage_table),
                {},
            )
        else:
            sql_executor.execute(
                build_landing_stage_create(LANDING_SCHEMA, LANDING_TABLE, stage_table),
                {},
            )
        stage_created = True
        query_kwargs = {"manifest": manifest} if scope_kind in (
            "approved_projection", "approved_reference_aggregate"
        ) else {}
        for page_index, cursor, lines in client.query_dataset(dataset_id, window, filter_text, **query_kwargs):
            pages_fetched += 1
            for line in lines:
                compact_line_size = 0
                source_payload_size = 0
                cursor_size = 4
                if compact_event:
                    compact_line_size, source_payload_size, cursor_size = preflight_compact_event_row(
                        line, cursor, page_index, compact_ordinal,
                        max_bytes=MAX_LANDING_BATCH_BYTES,
                    )
                    if batch and batch_bytes + 1 + compact_line_size > MAX_LANDING_BATCH_BYTES:
                        flush_batch()
                raw = line.encode("utf-8")
                try:
                    obj = json.loads(line)
                except (ValueError, TypeError) as error:
                    raise IngestError(ErrorClass.other, f"malformed JSON on page {page_index}: {error}") from error
                if not isinstance(obj, dict):
                    raise IngestError(ErrorClass.other, f"non-object row on page {page_index}")
                if scope_kind in {"approved_projection", "approved_reference_aggregate"} and (
                    set(obj) != set(manifest.approved_fields)
                ):
                    raise IngestError(
                        ErrorClass.schema_drift,
                        f"row fields do not match approved projection on page {page_index}",
                    )
                for required in manifest.required_fields:
                    if required not in obj:
                        raise IngestError(
                            ErrorClass.schema_drift,
                            f"missing required field {required!r} on page {page_index}",
                        )
                obj_schema = schema_descriptor(obj)
                payload_digest = payload_hash(raw)
                row_schema_hash = schema_hash(obj_schema)
                if manifest.baseline_schema_hash is not None and row_schema_hash != manifest.baseline_schema_hash:
                    raise IngestError(
                        ErrorClass.schema_drift,
                        f"schema hash mismatch on page {page_index}",
                    )
                source_event_time, source_event_time_status = (parse_source_time or _parse_event_time)(obj)
                row = LandingRow(
                    run_id=run_id,
                    source_dataset_id=dataset_id,
                    source_dataset_label=dataset_label,
                    landing_key=build_landing_key(
                        source_dataset_id=dataset_id,
                        window=window,
                        incident_id=incident_id,
                        manifest_version=manifest.version,
                        route_id=manifest.route_id,
                        payload_hash=aggregate_grain_hash(obj, aggregate_grain) if aggregate_grain else payload_digest,
                        scope_hash=scope_hash,
                    ),
                    source_event_time=source_event_time,
                    source_event_time_status=source_event_time_status,
                    retrieval_time=now(),
                    request_window_start=window.start,
                    request_window_end=window.end,
                    page_index=page_index,
                    cursor=cursor,
                    payload_hash=payload_digest,
                    schema_hash=row_schema_hash,
                    manifest_version=manifest.version,
                    route_id=manifest.route_id,
                    raw_payload=obj,
                    incident_id=incident_id,
                    scope_hash=scope_hash,
                    scope_version=scope_version,
                    scope_kind=scope_kind,
                    context_hash=context_hash,
                )
                if validate_row is not None:
                    validate_row(row)
                compact_record = None
                if compact_event:
                    compact_values = {
                        "landing_key": row.landing_key,
                        "source_event_time": _sql_timestamp_value(row.source_event_time),
                        "source_event_time_status": row.source_event_time_status,
                        "retrieval_time": _sql_timestamp_value(row.retrieval_time),
                        "page_index": row.page_index,
                        "page_cursor": cursor,
                        "payload_hash": row.payload_hash,
                        "schema_hash": row.schema_hash,
                        "source_payload_json": line,
                        "source_event_key": "0" * 64,
                        "source_ordinal": compact_ordinal,
                    }
                    compact_record = {field: compact_values[field] for field in EVENT_COMPACT_ROW_FIELDS}
                    compact_record_size = compact_object_size(
                        compact_record, max_bytes=MAX_LANDING_BATCH_BYTES,
                        string_sizes={"source_payload_json": source_payload_size, "page_cursor": cursor_size},
                    )
                    if batch_bytes + compact_record_size > MAX_LANDING_BATCH_BYTES:
                        raise ValueError("compact Event source row exceeds the 4 MiB batch limit")
                source_event_key = None
                if source_line_observed is not None:
                    source_event_key = source_line_observed(row, line)
                if compact_event:
                    if source_event_key is not None and (
                        not isinstance(source_event_key, str) or len(source_event_key) != 64
                        or any(char not in "0123456789abcdef" for char in source_event_key)
                    ):
                        raise ValueError("compact Event source key must be a SHA-256 digest or None")
                    compact_record["source_event_key"] = source_event_key
                    encoded_row, encoded_row_size = compact_event_row_json(
                        compact_record,
                        max_bytes=MAX_LANDING_BATCH_BYTES - batch_bytes,
                        string_sizes={"source_payload_json": source_payload_size, "page_cursor": cursor_size},
                    )
                    if batch_bytes + encoded_row_size > MAX_LANDING_BATCH_BYTES:
                        raise RuntimeError("compact Event row exceeded its pre-observation size reserve")
                    batch.append(row)
                    compact_row_parts.append(encoded_row)
                    batch_bytes += encoded_row_size + (1 if len(compact_row_parts) > 1 else 0)
                    compact_ordinal += 1
                else:
                    serialized_row = json.dumps(_landing_record(row), separators=(",", ":"), ensure_ascii=False)
                    serialized_size = len(serialized_row.encode("utf-8"))
                    batch.append(row)
                    batch_bytes += serialized_size
                if len(batch) >= batch_size or (not compact_event and batch_bytes >= MAX_LANDING_BATCH_BYTES):
                    flush_batch()
        flush_batch()
        if merge_after_export and rows_staged:
            rows_landed = merge_staged(rows_staged, all_batches=True)
            rows_skipped_duplicate = rows_staged - rows_landed
        if scope_kind == "approved_reference_aggregate":
            _require_complete_reference_snapshot(rows_landed, rows_skipped_duplicate)
        if compact_event:
            stage_complete(stage_table)
    except IngestError as error:
        status = "failure"
        error_class = error.error_class.value
        error_message_redacted = redact_for_error_column(str(error))
    except Exception as error:
        status = "failure"
        error_class = ErrorClass.other.value
        error_message_redacted = redact_for_error_column(f"unexpected: {error}")
    finally:
        if stage_created:
            try:
                sql_executor.execute(build_landing_stage_drop(LANDING_SCHEMA, stage_table), {})
            except Exception as error:
                if status == "success":
                    status = "failure"
                    error_class = ErrorClass.other.value
                    error_message_redacted = redact_for_error_column(f"temporary landing cleanup failed: {error}")

    if not include_error_details and error_class is not None:
        error_message_redacted = error_class
    watermark_after = advance_watermark(initial_watermark, window, status)
    update_sql = build_ingest_run_update(LANDING_SCHEMA, RUN_TABLE)
    update_params = {
        "run_id": run_id,
        "status": status,
        "ended_at": now(),
        "pages_fetched": pages_fetched,
        "rows_landed": rows_landed,
        "rows_skipped_duplicate": rows_skipped_duplicate,
        "last_watermark_after": watermark_after,
        "error_class": error_class,
        "error_message_redacted": error_message_redacted,
    }

    projection_table = PROJECTION_TABLE_BY_DATASET_ID.get(dataset_id)
    if status == "success":
        transaction_started = False
        try:
            sql_executor.execute("BEGIN TRANSACTION", {})
            transaction_started = True
            if verify_complete is not None:
                verify_complete()
            if projection_enabled and projection_table is not None:
                sql_executor.execute(
                    build_projection_merge(
                        dataset_id=dataset_id, schema=LANDING_SCHEMA, edge_site_prefixes=edge_site_prefixes,
                        **({"scope_kind": scope_kind}
                           if dataset_id in ("41000020", "41000021", "41000003", "41000001") else {}),
                    ),
                    projection_params(
                        dataset_id=dataset_id,
                        manifest_version=manifest.version,
                        incident_id=incident_id,
                        window=window,
                        scope_hash=scope_hash,
                        scope_version=scope_version,
                        scope_kind=scope_kind,
                        context_hash=context_hash,
                        route_id=manifest.route_id,
                        run_id=run_id,
                        edge_site_prefixes=edge_site_prefixes,
                    ),
                )
            update_params["ended_at"] = now()
            sql_executor.execute(update_sql, update_params)
            sql_executor.execute("COMMIT", {})
            transaction_started = False
        except Exception as error:
            if transaction_started:
                try:
                    sql_executor.execute("ROLLBACK", {})
                except Exception:
                    pass
            status = "failure"
            error_class = ErrorClass.other.value
            error_message_redacted = (redact_for_error_column(f"projection/finalization failed: {error}")
                                      if include_error_details else error_class)
            watermark_after = advance_watermark(initial_watermark, window, status)
            update_params.update(
                {
                    "status": status,
                    "ended_at": now(),
                    "last_watermark_after": watermark_after,
                    "error_class": error_class,
                    "error_message_redacted": error_message_redacted,
                }
            )
            sql_executor.execute(update_sql, update_params)
    else:
        sql_executor.execute(update_sql, update_params)

    return RunResult(
        run_id=run_id,
        status=status,
        pages_fetched=pages_fetched,
        rows_landed=rows_landed,
        rows_skipped_duplicate=rows_skipped_duplicate,
        last_watermark_before=initial_watermark,
        last_watermark_after=watermark_after,
        error_class=error_class,
        error_message_redacted=error_message_redacted,
    )


def _require_complete_reference_snapshot(rows_landed: int, rows_skipped_duplicate: int) -> None:
    if rows_landed + rows_skipped_duplicate == 0:
        raise IngestError(ErrorClass.partial, "reference aggregate export returned no rows")
    if rows_skipped_duplicate:
        raise IngestError(
            ErrorClass.partial,
            f"reference aggregate run landed {rows_landed} of {rows_landed + rows_skipped_duplicate} rows; "
            f"{rows_skipped_duplicate} were already landed for this context",
        )


def _landing_record(row: LandingRow) -> dict[str, Any]:
    return {
        "run_id": row.run_id,
        "source_dataset_id": row.source_dataset_id,
        "source_dataset_label": row.source_dataset_label,
        "landing_key": row.landing_key,
        "source_event_time": _sql_timestamp_value(row.source_event_time),
        "source_event_time_status": row.source_event_time_status,
        "retrieval_time": _sql_timestamp_value(row.retrieval_time),
        "request_window_start": _sql_timestamp_value(row.request_window_start),
        "request_window_end": _sql_timestamp_value(row.request_window_end),
        "page_index": row.page_index,
        "page_cursor": row.cursor,
        "payload_hash": row.payload_hash,
        "schema_hash": row.schema_hash,
        "manifest_version": row.manifest_version,
        "route_id": row.route_id,
        "incident_id": row.incident_id,
        "scope_hash": row.scope_hash,
        "scope_version": row.scope_version,
        "scope_kind": row.scope_kind,
        "context_hash": row.context_hash,
        "raw_payload": row.raw_payload,
    }


def _sql_timestamp_value(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")


def _parse_event_time(obj: dict[str, Any]) -> tuple[datetime | None, str]:
    invalid_seen = False
    for key in (
        "eventTime", "timestamp", "_c_valid_from", "event_time", "time", "poll_time", "Valid From",
        "test_time", "first_test",
    ):
        if key not in obj or obj[key] is None:
            continue
        if not isinstance(obj[key], str):
            invalid_seen = True
            continue
        value = obj[key].strip()
        if not value:
            invalid_seen = True
            continue
        if re.fullmatch(r"[+-]?[0-9]{19}", value):
            microseconds = int(value) // 1000
            dt = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=microseconds)
            return dt, "parsed"
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            invalid_seen = True
            continue
        if dt.tzinfo is None:
            invalid_seen = True
            continue
        return dt.astimezone(timezone.utc), "parsed"
    return None, "unparseable" if invalid_seen else "missing"
