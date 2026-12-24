import json
import pathlib

from tests.contract.sanitize import sanitize_ndjson_line, sanitize_object

FIXTURE_ROOT = pathlib.Path(__file__).parent / "fixtures"
REQUIRED_DIRS = ("happy_multi_page", "empty_page", "truncated_ndjson", "schema_drift_page")


def test_fixture_dirs_exist():
    for name in REQUIRED_DIRS:
        assert (FIXTURE_ROOT / name).is_dir(), name


def test_sanitize_strips_authorization_key():
    line = json.dumps({"Authorization": "Bearer supersecret1234567890", "_id": "1"})
    out = sanitize_ndjson_line(line)
    assert "supersecret1234567890" not in out


def test_sanitize_strips_cursor():
    obj = {"cursor": "abc123def456", "row": 1}
    out = sanitize_object(obj)
    assert out["cursor"] == "[REDACTED]"


def test_sanitize_strips_email_and_ip():
    obj = {"note": "sent to alice@example.com from 10.0.0.7"}
    out = sanitize_object(obj)
    assert "alice@example.com" not in out["note"]
    assert "10.0.0.7" not in out["note"]


def test_sanitize_strips_bearer_token_key_forms():
    obj = {
        "access_token": "at_secretvalue111",
        "refresh_token": "rt_secretvalue222",
        "session_token": "st_secretvalue333",
        "master_token": "mt_secretvalue444",
    }
    out = sanitize_object(obj)
    assert out["access_token"] == "[REDACTED]"
    assert out["refresh_token"] == "[REDACTED]"
    assert out["session_token"] == "[REDACTED]"
    assert out["master_token"] == "[REDACTED]"


def test_sanitize_strips_embedded_credential_in_free_text():
    obj = {"message": "auth failed for Authorization: Bearer embeddedsecret12345"}
    out = sanitize_object(obj)
    assert "embeddedsecret12345" not in out["message"]


def test_sanitize_strips_embedded_token_kv_in_free_text():
    line = json.dumps({"msg": "retry with token=freetextsecret987"})
    out = sanitize_ndjson_line(line)
    assert "freetextsecret987" not in out


def test_sanitize_strips_password_and_client_secret_keys():
    obj = {"password": "PlainTextPW999", "client_secret": "csSECRET789value", "pwd": 123456, "secret": "sk_x"}
    out = sanitize_object(obj)
    assert out["password"] == "[REDACTED]"
    assert out["client_secret"] == "[REDACTED]"
    assert out["pwd"] == "[REDACTED]"
    assert out["secret"] == "[REDACTED]"
