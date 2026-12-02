from __future__ import annotations

import json
import re
from typing import Any

from observe_ingest.redact import redact

_STRIP_KEYS = {
    "authorization",
    "token",
    "token_id",
    "access_token",
    "refresh_token",
    "session_token",
    "master_token",
    "client_secret",
    "password",
    "pwd",
    "secret",
    "api_key",
    "api-key",
    "x-api-key",
    "cursor",
    "email",
    "user_email",
    "ip",
    "src_ip",
    "dst_ip",
    "user_id",
    "userid",
}

_EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_IPV4 = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b")


def sanitize_object(obj: Any) -> Any:
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            if k.lower() in _STRIP_KEYS:
                out[k] = "[REDACTED]"
            else:
                out[k] = sanitize_object(v)
        return out
    if isinstance(obj, list):
        return [sanitize_object(x) for x in obj]
    if isinstance(obj, str):
        s = redact(obj)
        s = _EMAIL.sub("[REDACTED_EMAIL]", s)
        s = _IPV4.sub("[REDACTED_IP]", s)
        return s
    return obj


def sanitize_ndjson_line(line: str) -> str:
    if not line.strip():
        return line
    obj = json.loads(line)
    return json.dumps(sanitize_object(obj), separators=(",", ":"))
