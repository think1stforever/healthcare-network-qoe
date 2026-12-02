from __future__ import annotations

from datetime import datetime

from observe_ingest.types import Window


def advance_watermark(before: datetime | None, window: Window, status: str) -> datetime | None:
    if status != "success":
        return before
    if before is not None and window.end < before:
        return before
    return window.end


def is_watermark_safe(before: datetime | None, after: datetime | None, status: str) -> bool:
    if status == "success":
        if before is None:
            return after is not None
        if after is None:
            return False
        return after >= before
    return after == before
