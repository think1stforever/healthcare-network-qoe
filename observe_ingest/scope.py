from __future__ import annotations

import hashlib
import json
import re

_FILTER = re.compile(r"^filter\s+\S.*$", re.IGNORECASE)
_JSON_STRING = r'"(?:[^"\\\x00-\x1f]|\\["\\/bfnrt]|\\u[0-9a-fA-F]{4})*"'
_PATH_FILTER = re.compile(
    rf'^filter path_id = "Static" or in\(path_id, ({_JSON_STRING}(?:, {_JSON_STRING})*)\)$'
)
PATH_ID_EXPRESSION = (
    "string(hash(concat_strings(string(labels.edge_name), string(labels.vcePathPeerName), "
    "string(labels.vcePathIfIntId), string(labels.vcePathGwAddr), string(labels.vcePathIp), "
    "string(labels.instance), string(labels.logical_id))))"
)
PATH_METRIC_FILTER = 'filter metric = "vcePathRxAveLatency" or metric = "vcePathTxAveLatency"'



def validate_route_opal(
    opal: str,
    *,
    scope_kind: str = "unscoped",
    approved_filter: str | None = None,
    approved_fields: tuple[str, ...] = (),
    approved_opal_sha256: str | None = None,
) -> str:
    if scope_kind == "approved_reference_aggregate":
        if not isinstance(opal, str) or not opal.strip() or approved_filter is None or opal != approved_filter:
            raise ValueError("OPAL does not match the manifest approved aggregate")
        if approved_opal_sha256 is None or predicate_hash(opal) != approved_opal_sha256:
            raise ValueError("OPAL does not match the manifest approved SHA256")
        return opal
    if scope_kind != "approved_projection":
        return validate_filter_only_opal(opal, approved_filter=approved_filter)
    if not isinstance(opal, str):
        raise ValueError("OPAL must be a projection string")
    if approved_filter is not None and opal != approved_filter:
        raise ValueError("OPAL does not match the manifest approved projection")
    if (
        not approved_fields
        or any(not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value)
               for value in approved_fields)
        or len(set(approved_fields)) != len(approved_fields)
    ):
        raise ValueError("projection requires distinct approved field names")
    statements = opal.strip().split("\n")
    if len(statements) == 2:
        validate_filter_only_opal(statements[0])
    elif len(statements) != 1:
        raise ValueError("projection accepts an optional filter then one pick_col only")
    projection = statements[-1].strip()
    if _has_pipeline_delimiter(projection):
        raise ValueError("projection accepts one pick_col only")
    match = re.fullmatch(r"pick_col\s+(.+)", projection)
    aliases = {
        "test_time:row_start_time()": "test_time",
        "valid_from:row_start_time()": "valid_from",
        "valid_to:row_end_time()": "valid_to",
    }
    columns = tuple(value.strip() for value in match.group(1).split(",")) if match else ()
    if tuple(aliases.get(column, column) for column in columns) != tuple(approved_fields):
        raise ValueError("pick_col must match the ordered manifest approved fields")
    if any(column in aliases for column in columns) and (
        approved_opal_sha256 is None or predicate_hash(opal) != approved_opal_sha256
    ):
        raise ValueError("time aliases require the manifest approved SHA256")
    return opal


def validate_filter_only_opal(opal: str, approved_filter: str | None = None) -> str:
    if not isinstance(opal, str):
        raise ValueError("OPAL must be a filter-only string")
    if opal.strip() == "":
        if approved_filter not in (None, ""):
            raise ValueError("OPAL does not match the manifest approved filter")
        return ""
    candidate = opal.strip()
    if not _FILTER.fullmatch(candidate) or _has_pipeline_delimiter(candidate):
        raise ValueError("OPAL accepts one filter statement only")
    unquoted = re.sub(_JSON_STRING, '""', candidate)
    if re.search(r"\bin\s*\(", unquoted, re.IGNORECASE):
        match = _PATH_FILTER.fullmatch(candidate)
        if match is None or any(not value for value in json.loads("[" + match.group(1) + "]")):
            raise ValueError("OPAL accepts only the approved path_id in form")
    if approved_filter is not None and opal != approved_filter:
        raise ValueError("OPAL does not match the manifest approved filter")
    return opal


def _has_pipeline_delimiter(value: str) -> bool:
    quoted = False
    escaped = False
    for character in value:
        if quoted:
            if escaped:
                escaped = False
            elif character == "\\":
                escaped = True
            elif character == '"':
                quoted = False
        elif character == '"':
            quoted = True
        elif character in "\n\r;|#":
            return True
    return quoted or escaped


def predicate_hash(opal: str) -> str | None:
    if not isinstance(opal, str):
        raise ValueError("OPAL must be a string")
    if opal == "":
        return None
    return hashlib.sha256(opal.encode("utf-8")).hexdigest()


def build_metric_filter(metric_names: list[str] | tuple[str, ...]) -> str:
    if any(not isinstance(value, str) or not value for value in metric_names):
        raise ValueError("metric catalog contains an invalid name")
    values = sorted(set(metric_names))
    if not values:
        raise ValueError("metric catalog is empty")
    return "filter " + " or ".join(f"metric = {json.dumps(value, ensure_ascii=True)}" for value in values)


def build_path_filter(path_ids: list[str] | tuple[str, ...]) -> str:
    if any(not isinstance(value, str) or not value for value in path_ids):
        raise ValueError("path catalog contains an invalid ID")
    values = sorted(set(path_ids))
    if not values:
        raise ValueError("path catalog is empty")
    literals = ", ".join(json.dumps(value, ensure_ascii=True) for value in values)
    return validate_filter_only_opal(f'filter path_id = "Static" or in(path_id, {literals})')
