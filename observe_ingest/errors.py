from __future__ import annotations

from enum import Enum


class ErrorClass(str, Enum):
    auth = "auth"
    pagination = "pagination"
    rate_limit = "rate_limit"
    timeout = "timeout"
    schema_drift = "schema_drift"
    partial = "partial"
    other = "other"


class IngestError(Exception):
    def __init__(self, error_class: ErrorClass | str, message: str) -> None:
        self.error_class = ErrorClass(error_class) if not isinstance(error_class, ErrorClass) else error_class
        self.message = message
        super().__init__(message)
