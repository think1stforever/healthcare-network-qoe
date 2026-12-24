from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any


def _utf8_size(value: str, *, max_bytes: int) -> int:
    if len(value) > max_bytes:
        raise ValueError(f"compact text exceeds {max_bytes} UTF-8 bytes")
    if value.isascii():
        return len(value)
    size = 0
    for character in value:
        codepoint = ord(character)
        if 0xD800 <= codepoint <= 0xDFFF:
            raise UnicodeEncodeError("utf-8", value, 0, len(value), "surrogates not allowed")
        size += 1 if codepoint < 0x80 else 2 if codepoint < 0x800 else 3 if codepoint < 0x10000 else 4
        if size > max_bytes:
            raise ValueError(f"compact text exceeds {max_bytes} UTF-8 bytes")
    return size


def _json_string_size(value: str, *, max_bytes: int) -> int:
    if len(value) + 2 > max_bytes:
        raise ValueError(f"compact JSON exceeds {max_bytes} bytes")
    if value.isascii() and value.isprintable():
        size = len(value) + 2 + value.count('"') + value.count("\\")
        if size > max_bytes:
            raise ValueError(f"compact JSON exceeds {max_bytes} bytes")
        return size
    size = 2
    for character in value:
        codepoint = ord(character)
        if character in ('"', "\\", "\b", "\t", "\n", "\f", "\r"):
            size += 2
        elif codepoint < 0x20:
            size += 6
        elif 0xD800 <= codepoint <= 0xDFFF:
            raise UnicodeEncodeError("utf-8", value, 0, len(value), "surrogates not allowed")
        elif codepoint < 0x80:
            size += 1
        elif codepoint < 0x800:
            size += 2
        elif codepoint < 0x10000:
            size += 3
        else:
            size += 4
        if size > max_bytes:
            raise ValueError(f"compact JSON exceeds {max_bytes} bytes")
    return size


def _scalar_json_size(value: Any, *, max_bytes: int) -> int:
    if value is None:
        return 4
    if value is True:
        return 4
    if value is False:
        return 5
    if isinstance(value, str):
        return _json_string_size(value, max_bytes=max_bytes)
    if isinstance(value, int):
        return len(str(value))
    if isinstance(value, float):
        encoded = json.dumps(value, separators=(",", ":"), allow_nan=False)
        return len(encoded)
    raise TypeError(f"compact Event metadata must be scalar, got {type(value).__name__}")


def compact_object_size(
    value: Mapping[str, Any],
    *,
    max_bytes: int,
    string_sizes: Mapping[str, int] | None = None,
) -> int:
    size = 2
    known_sizes = string_sizes or {}
    for index, (key, nested) in enumerate(value.items()):
        if not isinstance(key, str):
            raise TypeError("compact Event metadata keys must be strings")
        if index:
            size += 1
        size += _json_string_size(key, max_bytes=max_bytes) + 1
        size += known_sizes[key] if key in known_sizes else _scalar_json_size(nested, max_bytes=max_bytes)
        if size > max_bytes:
            raise ValueError(f"compact JSON exceeds {max_bytes} bytes")
    return size


def compact_object_json(
    value: Mapping[str, Any],
    *,
    max_bytes: int,
    string_sizes: Mapping[str, int] | None = None,
) -> tuple[str, int]:
    size = compact_object_size(value, max_bytes=max_bytes, string_sizes=string_sizes)
    encoded = json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return encoded, size


def preflight_compact_context_strings(values: tuple[Any, ...], *, max_bytes: int) -> None:
    for value in values:
        if isinstance(value, str):
            try:
                _utf8_size(value, max_bytes=max_bytes)
            except ValueError as error:
                raise ValueError("compact Event context field exceeds the 4 MiB batch limit") from error


def compact_event_context_prefix(context: Mapping[str, Any], *, max_bytes: int) -> tuple[str, int]:
    context_json, context_size = compact_object_json(context, max_bytes=max_bytes)
    prefix = '{"context":' + context_json + ',"rows":['
    total = len('{"context":') + context_size + len(',"rows":[') + 2
    if total > max_bytes:
        raise ValueError(f"compact JSON exceeds {max_bytes} bytes")
    return prefix, total


def compact_event_row_json(
    row: Mapping[str, Any],
    *,
    max_bytes: int,
    string_sizes: Mapping[str, int] | None = None,
) -> tuple[str, int]:
    return compact_object_json(row, max_bytes=max_bytes, string_sizes=string_sizes)


def preflight_compact_event_row(
    line: str,
    cursor: str | None,
    page_index: int,
    source_ordinal: int,
    *,
    max_bytes: int,
) -> tuple[int, int, int]:
    try:
        source_payload_size = _json_string_size(line, max_bytes=max_bytes)
    except ValueError as error:
        raise ValueError("compact Event source row exceeds the 4 MiB batch limit") from error
    if cursor is not None:
        if not isinstance(cursor, str):
            raise ValueError("compact Event cursor must be a string or null")
        try:
            cursor_size = _json_string_size(cursor, max_bytes=max_bytes)
        except ValueError as error:
            raise ValueError("compact Event cursor exceeds the 4 MiB batch limit") from error
    else:
        cursor_size = 4

    row = {
        "landing_key": "0" * 64,
        "source_event_time": "9999-12-31 23:59:59.999999",
        "source_event_time_status": "unparseable",
        "retrieval_time": "9999-12-31 23:59:59.999999",
        "page_index": page_index,
        "page_cursor": cursor,
        "payload_hash": "0" * 64,
        "schema_hash": "0" * 64,
        "source_payload_json": line,
        "source_event_key": "0" * 64,
        "source_ordinal": source_ordinal,
    }
    try:
        row_size = compact_object_size(
            row, max_bytes=max_bytes,
            string_sizes={"page_cursor": cursor_size, "source_payload_json": source_payload_size},
        )
    except ValueError as error:
        raise ValueError("compact Event source row exceeds the 4 MiB batch limit") from error
    return row_size, source_payload_size, cursor_size
