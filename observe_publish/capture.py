import gzip
import hashlib
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from io import BytesIO

from .contracts import ROUTES, PublishedEvent, build_event, canonical_json_bytes

CAPTURE_SCHEMA_VERSION = 1
GZIP_COMPRESSLEVEL = 6
ROUTE_COMPLETE = "complete"
ROUTE_EMPTY_COMPLETE = "empty_complete"


class CaptureError(ValueError):
    pass


class CaptureLimitError(CaptureError):
    pass


class DuplicateLogicalKeyError(CaptureError):
    pass


class SourceConflictError(CaptureError):
    pass


@dataclass(frozen=True, slots=True)
class CaptureIdentity:
    publication_id: str
    source_capture_id: str
    source_snapshot_id: str
    source_revision: str
    run_key: str
    tick_end_utc: datetime
    incident_id: str
    definition_version: str
    parameter_version: str
    input_context_hash: str


@dataclass(frozen=True, slots=True)
class RouteReceipt:
    route: str
    identity: CaptureIdentity
    acceptance_evidence_id: str
    acceptance_evidence_sha256: str
    projected_rowset_sha256: str
    status: str
    row_count: int


@dataclass(frozen=True, slots=True)
class RouteInput:
    receipt: RouteReceipt
    rows: tuple[Mapping[str, object], ...]


@dataclass(frozen=True, slots=True)
class CaptureRequest:
    identity: CaptureIdentity
    route_inputs: tuple[RouteInput, ...]


@dataclass(frozen=True, slots=True)
class CaptureLimits:
    max_row_raw_bytes: int
    max_row_gzip_bytes: int
    max_chunk_raw_bytes: int
    max_chunk_gzip_bytes: int
    max_publication_raw_bytes: int
    max_publication_gzip_bytes: int

    def __post_init__(self) -> None:
        for name in (
            "max_row_raw_bytes",
            "max_row_gzip_bytes",
            "max_chunk_raw_bytes",
            "max_chunk_gzip_bytes",
            "max_publication_raw_bytes",
            "max_publication_gzip_bytes",
        ):
            value = getattr(self, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name} must be a positive integer byte limit")


@dataclass(frozen=True, slots=True)
class CapturedChunk:
    route: str
    chunk_index: int
    chunk_id: str
    event_ids: tuple[str, ...]
    payload_hashes: tuple[str, ...]
    row_raw_bytes: tuple[int, ...]
    row_gzip_bytes: tuple[int, ...]
    raw_bytes: bytes
    gzip_bytes: bytes
    raw_bytes_count: int
    gzip_bytes_count: int
    raw_sha256: str
    gzip_sha256: str


@dataclass(frozen=True, slots=True)
class RouteManifest:
    route: str
    acceptance_evidence_id: str
    acceptance_evidence_sha256: str
    status: str
    row_count: int
    chunk_ids: tuple[str, ...]
    raw_bytes_count: int
    gzip_bytes_count: int
    raw_sha256: str
    gzip_sha256: str


@dataclass(frozen=True, slots=True)
class ValidatedPublication:
    identity: CaptureIdentity
    limits: CaptureLimits
    route_manifests: tuple[RouteManifest, ...]
    chunks: tuple[CapturedChunk, ...]
    row_count: int
    raw_bytes_count: int
    gzip_bytes_count: int
    raw_sha256: str
    gzip_sha256: str
    manifest_bytes: bytes
    manifest_sha256: str


@dataclass(frozen=True, slots=True)
class _PendingRow:
    event: PublishedEvent
    raw_bytes: bytes
    row_gzip_bytes_count: int


def _text(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise CaptureError(f"{name} must be a non-empty string")
    return value


def _tick_value(value: object) -> tuple[datetime, str]:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise CaptureError("capture tick must be timezone-aware")
    utc_tick = value.astimezone(timezone.utc)
    if utc_tick.minute % 5 or utc_tick.second or utc_tick.microsecond:
        raise CaptureError("capture tick must be a five-minute UTC boundary")
    return utc_tick, utc_tick.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _normalized_identity(identity: CaptureIdentity) -> tuple[CaptureIdentity, tuple[str, ...]]:
    if not isinstance(identity, CaptureIdentity):
        raise CaptureError("capture identity is required")
    fields = (
        ("publication_id", identity.publication_id),
        ("source_capture_id", identity.source_capture_id),
        ("source_snapshot_id", identity.source_snapshot_id),
        ("source_revision", identity.source_revision),
        ("run_key", identity.run_key),
        ("incident_id", identity.incident_id),
        ("definition_version", identity.definition_version),
        ("parameter_version", identity.parameter_version),
        ("input_context_hash", identity.input_context_hash),
    )
    for name, value in fields:
        _text(value, name)
    utc_tick, tick_text = _tick_value(identity.tick_end_utc)
    normalized = CaptureIdentity(
        publication_id=identity.publication_id,
        source_capture_id=identity.source_capture_id,
        source_snapshot_id=identity.source_snapshot_id,
        source_revision=identity.source_revision,
        run_key=identity.run_key,
        tick_end_utc=utc_tick,
        incident_id=identity.incident_id,
        definition_version=identity.definition_version,
        parameter_version=identity.parameter_version,
        input_context_hash=identity.input_context_hash,
    )
    signature = tuple(value for _, value in fields) + (tick_text,)
    return normalized, signature


def _validate_receipt(receipt: RouteReceipt, identity_signature: tuple[str, ...]) -> None:
    if not isinstance(receipt, RouteReceipt):
        raise CaptureError("every route input requires a receipt")
    if not isinstance(receipt.route, str) or receipt.route not in ROUTES:
        raise CaptureError("receipt route is not in the fixed route set")
    _, receipt_signature = _normalized_identity(receipt.identity)
    if receipt_signature != identity_signature:
        raise CaptureError("route receipts must share one capture, snapshot, revision, run, tick, and context")
    _text(receipt.acceptance_evidence_id, "acceptance_evidence_id")
    digest = receipt.acceptance_evidence_sha256
    if not isinstance(digest, str) or len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
        raise CaptureError("acceptance_evidence_sha256 must be lowercase SHA-256 hex")
    projected_digest = receipt.projected_rowset_sha256
    if (
        not isinstance(projected_digest, str)
        or len(projected_digest) != 64
        or any(char not in "0123456789abcdef" for char in projected_digest)
    ):
        raise CaptureError("projected_rowset_sha256 must be lowercase SHA-256 hex")
    if type(receipt.row_count) is not int or receipt.row_count < 0:
        raise CaptureError("receipt row_count must be a non-negative integer")
    if not isinstance(receipt.status, str) or receipt.status not in {ROUTE_COMPLETE, ROUTE_EMPTY_COMPLETE}:
        raise CaptureError("source receipt is not a complete accepted outcome")
    if receipt.status == ROUTE_COMPLETE and receipt.row_count == 0:
        raise CaptureError("zero-row outcomes require an explicit empty_complete receipt")
    if receipt.status == ROUTE_EMPTY_COMPLETE and receipt.row_count != 0:
        raise CaptureError("empty_complete receipt cannot contain rows")


def _gzip_bytes(value: bytes) -> bytes:
    output = BytesIO()
    with gzip.GzipFile(
        fileobj=output,
        mode="wb",
        filename="",
        compresslevel=GZIP_COMPRESSLEVEL,
        mtime=0,
    ) as stream:
        stream.write(value)
    return output.getvalue()


def _chunk_descriptor(chunk: CapturedChunk) -> dict[str, object]:
    return {
        "route": chunk.route,
        "chunk_index": chunk.chunk_index,
        "chunk_id": chunk.chunk_id,
        "event_ids": chunk.event_ids,
        "payload_hashes": chunk.payload_hashes,
        "row_raw_bytes": chunk.row_raw_bytes,
        "row_gzip_bytes": chunk.row_gzip_bytes,
        "raw_bytes": chunk.raw_bytes_count,
        "gzip_bytes": chunk.gzip_bytes_count,
        "raw_sha256": chunk.raw_sha256,
        "gzip_sha256": chunk.gzip_sha256,
    }


def _make_chunk(
    publication_id: str,
    route: str,
    chunk_index: int,
    pending_rows: tuple[_PendingRow, ...],
    raw_bytes: bytes,
    gzip_bytes: bytes,
    limits: CaptureLimits,
) -> CapturedChunk:
    if len(raw_bytes) > limits.max_chunk_raw_bytes:
        raise CaptureLimitError("chunk exceeds max_chunk_raw_bytes")
    if len(gzip_bytes) > limits.max_chunk_gzip_bytes:
        raise CaptureLimitError("chunk exceeds max_chunk_gzip_bytes")
    event_ids = tuple(row.event.event_id for row in pending_rows)
    payload_hashes = tuple(row.event.payload_hash for row in pending_rows)
    raw_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    gzip_sha256 = hashlib.sha256(gzip_bytes).hexdigest()
    chunk_id = hashlib.sha256(
        canonical_json_bytes(
            [
                "obs_sync-chunk-v1",
                publication_id,
                route,
                chunk_index,
                event_ids,
                raw_sha256,
                gzip_sha256,
            ]
        )
    ).hexdigest()
    return CapturedChunk(
        route=route,
        chunk_index=chunk_index,
        chunk_id=chunk_id,
        event_ids=event_ids,
        payload_hashes=payload_hashes,
        row_raw_bytes=tuple(len(row.raw_bytes) for row in pending_rows),
        row_gzip_bytes=tuple(row.row_gzip_bytes_count for row in pending_rows),
        raw_bytes=raw_bytes,
        gzip_bytes=gzip_bytes,
        raw_bytes_count=len(raw_bytes),
        gzip_bytes_count=len(gzip_bytes),
        raw_sha256=raw_sha256,
        gzip_sha256=gzip_sha256,
    )


def _raw_groups(
    pending_rows: tuple[_PendingRow, ...],
    max_chunk_raw_bytes: int,
) -> Iterator[tuple[_PendingRow, ...]]:
    current: list[_PendingRow] = []
    current_bytes = 0
    for row in pending_rows:
        row_size = len(row.raw_bytes)
        if row_size > max_chunk_raw_bytes:
            raise CaptureLimitError("one record exceeds max_chunk_raw_bytes")
        if current and current_bytes + row_size > max_chunk_raw_bytes:
            yield tuple(current)
            current = []
            current_bytes = 0
        current.append(row)
        current_bytes += row_size
    if current:
        yield tuple(current)


def _gzip_partition(
    pending_rows: tuple[_PendingRow, ...],
    limits: CaptureLimits,
) -> Iterator[tuple[tuple[_PendingRow, ...], bytes, bytes]]:
    raw_bytes = b"".join(row.raw_bytes for row in pending_rows)
    gzip_bytes = _gzip_bytes(raw_bytes)
    if len(gzip_bytes) <= limits.max_chunk_gzip_bytes:
        yield pending_rows, raw_bytes, gzip_bytes
        return
    if len(pending_rows) == 1:
        raise CaptureLimitError("one record exceeds max_chunk_gzip_bytes")
    midpoint = len(pending_rows) // 2
    yield from _gzip_partition(pending_rows[:midpoint], limits)
    yield from _gzip_partition(pending_rows[midpoint:], limits)


def _route_chunks(
    publication_id: str,
    route: str,
    pending_rows: tuple[_PendingRow, ...],
    limits: CaptureLimits,
    remaining_publication_gzip_bytes: int,
) -> tuple[tuple[CapturedChunk, ...], int]:
    chunks: list[CapturedChunk] = []
    for raw_group in _raw_groups(pending_rows, limits.max_chunk_raw_bytes):
        for group, raw_bytes, gzip_bytes in _gzip_partition(raw_group, limits):
            if len(gzip_bytes) > remaining_publication_gzip_bytes:
                raise CaptureLimitError("publication exceeds max_publication_gzip_bytes")
            chunk_index = len(chunks)
            chunk = _make_chunk(publication_id, route, chunk_index, group, raw_bytes, gzip_bytes, limits)
            if chunk.raw_bytes != raw_bytes or chunk.gzip_bytes != gzip_bytes:
                raise RuntimeError("chunk compression changed during capture")
            chunks.append(chunk)
            remaining_publication_gzip_bytes -= len(gzip_bytes)
    return tuple(chunks), remaining_publication_gzip_bytes


def _receipt_manifest(receipt: RouteReceipt, chunks: tuple[CapturedChunk, ...]) -> RouteManifest:
    raw_bytes = b"".join(chunk.raw_bytes for chunk in chunks)
    gzip_bytes = b"".join(chunk.gzip_bytes for chunk in chunks)
    return RouteManifest(
        route=receipt.route,
        acceptance_evidence_id=receipt.acceptance_evidence_id,
        acceptance_evidence_sha256=receipt.acceptance_evidence_sha256,
        status=receipt.status,
        row_count=receipt.row_count,
        chunk_ids=tuple(chunk.chunk_id for chunk in chunks),
        raw_bytes_count=sum(chunk.raw_bytes_count for chunk in chunks),
        gzip_bytes_count=sum(chunk.gzip_bytes_count for chunk in chunks),
        raw_sha256=hashlib.sha256(raw_bytes).hexdigest(),
        gzip_sha256=hashlib.sha256(gzip_bytes).hexdigest(),
    )


def _identity_manifest(identity: CaptureIdentity) -> dict[str, object]:
    _, tick_text = _tick_value(identity.tick_end_utc)
    return {
        "publication_id": identity.publication_id,
        "source_capture_id": identity.source_capture_id,
        "source_snapshot_id": identity.source_snapshot_id,
        "source_revision": identity.source_revision,
        "run_key": identity.run_key,
        "tick_end_utc": tick_text,
        "context": {
            "incident_id": identity.incident_id,
            "definition_version": identity.definition_version,
            "parameter_version": identity.parameter_version,
            "input_context_hash": identity.input_context_hash,
        },
    }


def capture_publication(request: CaptureRequest, limits: CaptureLimits) -> ValidatedPublication:
    if not isinstance(request, CaptureRequest):
        raise TypeError("request must be a CaptureRequest")
    if not isinstance(limits, CaptureLimits):
        raise TypeError("limits must be CaptureLimits")
    identity, identity_signature = _normalized_identity(request.identity)
    if not isinstance(request.route_inputs, tuple) or len(request.route_inputs) != len(ROUTES):
        raise CaptureError("capture requires exactly one route input for each fixed route")

    inputs_by_route: dict[str, RouteInput] = {}
    for route_input in request.route_inputs:
        if not isinstance(route_input, RouteInput):
            raise CaptureError("capture route entries must pair one receipt with projected rows")
        receipt = route_input.receipt
        _validate_receipt(receipt, identity_signature)
        if receipt.route in inputs_by_route:
            raise CaptureError("capture has duplicate route receipts")
        if not isinstance(route_input.rows, tuple):
            raise CaptureError("projected route rows must be an immutable tuple")
        if receipt.row_count != len(route_input.rows):
            raise CaptureError("receipt row_count does not match its projected row set")
        inputs_by_route[receipt.route] = route_input
    if set(inputs_by_route) != set(ROUTES):
        raise CaptureError("capture is missing a route receipt")

    route_pending: dict[str, tuple[_PendingRow, ...]] = {}
    route_chunks: dict[str, tuple[CapturedChunk, ...]] = {}
    route_manifests: dict[str, RouteManifest] = {}
    seen_keys: dict[tuple[str, tuple[tuple[str, str, str | None], ...]], bytes] = {}
    total_rows = 0
    total_raw_row_bytes = 0

    for route in ROUTES:
        route_input = inputs_by_route[route]
        receipt = route_input.receipt
        pending_rows: list[_PendingRow] = []
        for row in route_input.rows:
            event = build_event(route, row)
            if row["run_key"] != identity.run_key:
                raise CaptureError("row run_key does not match the accepted capture")
            if row["incident_id"] != identity.incident_id:
                raise CaptureError("row incident_id does not match the accepted context")
            if row["definition_version"] != identity.definition_version:
                raise CaptureError("row definition_version does not match the accepted context")
            if row["parameter_version"] != identity.parameter_version:
                raise CaptureError("row parameter_version does not match the accepted context")
            if row["input_context_hash"] != identity.input_context_hash:
                raise CaptureError("row input_context_hash does not match the accepted context")
            key_values = {name: value for name, _, value in event.logical_key}
            if key_values["tick_end_utc"] != _tick_value(identity.tick_end_utc)[1]:
                raise CaptureError("row tick_end_utc does not match the accepted capture")

            source_key = (route, event.logical_key)
            if source_key in seen_keys:
                if seen_keys[source_key] != event.payload_bytes:
                    raise SourceConflictError("different payloads share one route logical key")
                raise DuplicateLogicalKeyError("duplicate route logical key in projected rows")
            seen_keys[source_key] = event.payload_bytes

            raw_bytes = event.payload_bytes + b"\n"
            if len(raw_bytes) > limits.max_row_raw_bytes:
                raise CaptureLimitError("record exceeds max_row_raw_bytes")
            row_gzip_bytes = _gzip_bytes(raw_bytes)
            if len(row_gzip_bytes) > limits.max_row_gzip_bytes:
                raise CaptureLimitError("record exceeds max_row_gzip_bytes")
            next_raw_row_bytes = total_raw_row_bytes + len(raw_bytes)
            if next_raw_row_bytes > limits.max_publication_raw_bytes:
                raise CaptureLimitError("publication exceeds max_publication_raw_bytes")
            pending_rows.append(_PendingRow(event, raw_bytes, len(row_gzip_bytes)))
            total_rows += 1
            total_raw_row_bytes = next_raw_row_bytes

        if receipt.status == ROUTE_EMPTY_COMPLETE and pending_rows:
            raise CaptureError("empty_complete receipt contains projected rows")
        if receipt.status == ROUTE_COMPLETE and not pending_rows:
            raise CaptureError("complete receipt has no projected rows")
        pending_rows.sort(key=lambda pending: canonical_json_bytes(pending.event.logical_key))
        projected_rowset = b"".join(pending.raw_bytes for pending in pending_rows)
        if hashlib.sha256(projected_rowset).hexdigest() != receipt.projected_rowset_sha256:
            raise CaptureError("projected row set does not match the accepted route receipt")
        route_pending[route] = tuple(pending_rows)

    if total_raw_row_bytes > limits.max_publication_raw_bytes:
        raise CaptureLimitError("publication exceeds max_publication_raw_bytes")

    remaining_publication_gzip_bytes = limits.max_publication_gzip_bytes
    for route in ROUTES:
        route_input = inputs_by_route[route]
        chunks, remaining_publication_gzip_bytes = _route_chunks(
            identity.publication_id,
            route,
            route_pending[route],
            limits,
            remaining_publication_gzip_bytes,
        )
        route_chunks[route] = chunks
        route_manifests[route] = _receipt_manifest(route_input.receipt, chunks)

    ordered_chunks = tuple(chunk for route in ROUTES for chunk in route_chunks[route])
    route_manifest_tuple = tuple(route_manifests[route] for route in ROUTES)
    raw_bytes = b"".join(chunk.raw_bytes for chunk in ordered_chunks)
    gzip_bytes = b"".join(chunk.gzip_bytes for chunk in ordered_chunks)
    total_raw_bytes = sum(chunk.raw_bytes_count for chunk in ordered_chunks)
    total_gzip_bytes = sum(chunk.gzip_bytes_count for chunk in ordered_chunks)
    if total_raw_bytes > limits.max_publication_raw_bytes:
        raise CaptureLimitError("publication exceeds max_publication_raw_bytes")
    raw_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    gzip_sha256 = hashlib.sha256(gzip_bytes).hexdigest()

    base_manifest = {
        "capture_schema_version": CAPTURE_SCHEMA_VERSION,
        "capture_state": "validated_in_memory",
        "identity": _identity_manifest(identity),
        "limits": {
            "max_row_raw_bytes": limits.max_row_raw_bytes,
            "max_row_gzip_bytes": limits.max_row_gzip_bytes,
            "max_chunk_raw_bytes": limits.max_chunk_raw_bytes,
            "max_chunk_gzip_bytes": limits.max_chunk_gzip_bytes,
            "max_publication_raw_bytes": limits.max_publication_raw_bytes,
            "max_publication_gzip_bytes": limits.max_publication_gzip_bytes,
            "gzip_compresslevel": GZIP_COMPRESSLEVEL,
        },
        "routes": [
            {
                "route": manifest.route,
                "acceptance_evidence_id": manifest.acceptance_evidence_id,
                "acceptance_evidence_sha256": manifest.acceptance_evidence_sha256,
                "status": manifest.status,
                "row_count": manifest.row_count,
                "chunk_ids": manifest.chunk_ids,
                "raw_bytes": manifest.raw_bytes_count,
                "gzip_bytes": manifest.gzip_bytes_count,
                "raw_sha256": manifest.raw_sha256,
                "gzip_sha256": manifest.gzip_sha256,
            }
            for manifest in route_manifest_tuple
        ],
        "chunks": [_chunk_descriptor(chunk) for chunk in ordered_chunks],
        "totals": {
            "row_count": total_rows,
            "raw_bytes": total_raw_bytes,
            "gzip_bytes": total_gzip_bytes,
            "raw_sha256": raw_sha256,
            "gzip_sha256": gzip_sha256,
        },
    }
    manifest_sha256 = hashlib.sha256(canonical_json_bytes(base_manifest)).hexdigest()
    manifest_bytes = canonical_json_bytes({**base_manifest, "manifest_sha256": manifest_sha256})
    return ValidatedPublication(
        identity=identity,
        limits=limits,
        route_manifests=route_manifest_tuple,
        chunks=ordered_chunks,
        row_count=total_rows,
        raw_bytes_count=total_raw_bytes,
        gzip_bytes_count=total_gzip_bytes,
        raw_sha256=raw_sha256,
        gzip_sha256=gzip_sha256,
        manifest_bytes=manifest_bytes,
        manifest_sha256=manifest_sha256,
    )
