from observe_ingest.errors import ErrorClass, IngestError


def test_error_class_values():
    assert {e.value for e in ErrorClass} == {
        "auth",
        "pagination",
        "rate_limit",
        "timeout",
        "schema_drift",
        "partial",
        "other",
    }


def test_ingest_error_carries_class_and_message():
    err = IngestError(error_class=ErrorClass.auth, message="unauthorized")
    assert err.error_class is ErrorClass.auth
    assert err.message == "unauthorized"
    assert str(err) == "unauthorized"


def test_ingest_error_is_exception():
    with __import__("pytest").raises(IngestError):
        raise IngestError(error_class=ErrorClass.timeout, message="read timeout")


def test_ingest_error_accepts_string_error_class():
    err = IngestError(error_class="rate_limit", message="429")
    assert err.error_class is ErrorClass.rate_limit
