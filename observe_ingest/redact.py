from __future__ import annotations

import re

_REDACTED = "[REDACTED]"

_JWT = re.compile(r"eyJ[A-Za-z0-9_\-]+\.eyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+")
_BEARER = re.compile(r"Bearer\s+[A-Za-z0-9._~\-+/=\s]+", re.IGNORECASE)
_BASIC = re.compile(r"Basic\s+[A-Za-z0-9+/=]{4,}", re.IGNORECASE)
_SF_SESSION = re.compile(r"ver:\d+-hint:[A-Za-z0-9\-]+=*")
_URL_USERINFO = re.compile(r"://([^/\s:@]+):[^/\s@]+@")
_TOKEN_KV = re.compile(
    r"(authorization|x-api-key|api[_-]?token|api[_-]?key|access_token|refresh_token|session_token|master_token|client_secret|token_id|user_id|userid|password|pwd|secret|token|cursor)"
    r'"?\s*[:=]\s*"?([^"\s&]+)"?',
    re.IGNORECASE,
)
_URL_QS = re.compile(r"(\?|&)([^=&\s]+)=([^&\s]+)")
_EMAIL = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
_IPV4 = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b")


def redact(msg: str) -> str:
    out = msg
    out = _JWT.sub(_REDACTED, out)
    out = _BEARER.sub(f"Bearer {_REDACTED}", out)
    out = _BASIC.sub(f"Basic {_REDACTED}", out)
    out = _SF_SESSION.sub(_REDACTED, out)
    out = _URL_USERINFO.sub(r"://\1:" + _REDACTED + "@", out)
    out = _TOKEN_KV.sub(lambda m: f"{m.group(1)}={_REDACTED}", out)
    out = _EMAIL.sub(_REDACTED, out)
    out = _IPV4.sub(_REDACTED, out)
    out = _URL_QS.sub(lambda m: f"{m.group(1)}{m.group(2)}={_REDACTED}", out)
    return out


def redact_for_error_column(msg: str, max_len: int = 1024) -> str:
    scrubbed = redact(msg)
    if len(scrubbed) > max_len:
        return scrubbed[:max_len]
    return scrubbed
