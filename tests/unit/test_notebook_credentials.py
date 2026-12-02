import hashlib
import hmac
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

_NB = Path(__file__).parent.parent.parent / "notebooks" / "observe_ingest.py"


def _load_notebook():
    spec = importlib.util.spec_from_file_location("observe_ingest_credential_notebook", _NB)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_legacy_plain_credential_remains_a_token_without_a_salt():
    nb = _load_notebook()

    assert nb.parse_cred_value("legacy-token") == ("legacy-token", None)


def test_json_credential_returns_token_and_salt():
    nb = _load_notebook()
    value = json.dumps({"token": "json-token", "salt": "json-salt"})

    assert nb.parse_cred_value(value) == ("json-token", "json-salt")


def test_json_without_salt_keeps_ordinary_ingest_token_but_blocks_features():
    nb = _load_notebook()
    token, salt = nb.parse_cred_value(json.dumps({"token": "legacy-compatible-token"}))

    assert token == "legacy-compatible-token"
    assert salt is None
    with pytest.raises(RuntimeError, match="feature key secret unavailable") as error:
        nb.require_feature_salt(salt)
    assert "legacy-compatible-token" not in str(error.value)


@pytest.mark.parametrize(
    "value",
    [
        json.dumps({"token": "", "salt": "fixture-salt"}),
        json.dumps({"token": None, "salt": "fixture-salt"}),
        json.dumps({"salt": "fixture-salt"}),
        json.dumps({"token": 123, "salt": "fixture-salt"}),
    ],
)
def test_invalid_credential_json_is_rejected_without_echoing_fields(value):
    nb = _load_notebook()

    with pytest.raises(RuntimeError, match="invalid Observe credential JSON") as error:
        nb.parse_cred_value(value)
    assert "fixture-salt" not in str(error.value)
    assert "token" not in str(error.value)


def test_read_cred_rejects_salt_bearing_invalid_json_without_logging(monkeypatch, capsys):
    nb = _load_notebook()
    value = json.dumps({"token": "", "salt": "fixture-salt"})
    fake_snowflake = SimpleNamespace(get_generic_secret_string=lambda _alias: value)
    monkeypatch.setitem(sys.modules, "_snowflake", fake_snowflake)

    with pytest.raises(RuntimeError, match="invalid Observe credential JSON") as error:
        nb.read_cred()
    assert "fixture-salt" not in str(error.value)
    assert value not in str(error.value)
    assert capsys.readouterr().out == ""


def test_unrelated_json_object_remains_a_legacy_plain_token():
    nb = _load_notebook()
    value = json.dumps({"scope": "legacy"})

    assert nb.parse_cred_value(value) == (value, None)


def test_malformed_json_falls_back_to_the_whole_legacy_token():
    nb = _load_notebook()
    malformed = '{"token":"unfinished"'

    assert nb.parse_cred_value(malformed) == (malformed, None)


def test_salt_fingerprint_uses_hmac_sha256_and_only_the_required_message():
    nb = _load_notebook()
    salt = "fixture-salt"
    expected = hmac.new(salt.encode(), b"qoe-salt-fingerprint-v1", hashlib.sha256).hexdigest()[:12]

    assert nb.salt_fingerprint(salt) == expected


def test_read_cred_logs_only_the_salt_fingerprint(monkeypatch, capsys):
    nb = _load_notebook()
    token = "dummy-token-must-not-log"
    salt = "dummy-salt-must-not-log"
    secret_value = json.dumps({"token": token, "salt": salt})
    def read_secret(alias):
        if alias != "cred":
            pytest.fail(alias)
        return secret_value

    fake_snowflake = SimpleNamespace(get_generic_secret_string=read_secret)
    monkeypatch.setitem(sys.modules, "_snowflake", fake_snowflake)

    assert nb.read_cred() == (token, salt)
    output = capsys.readouterr().out.strip()
    assert output == f"salt_fingerprint={nb.salt_fingerprint(salt)}"
    assert token not in output
    assert salt not in output


def test_read_cred_rejects_empty_legacy_value_without_echoing_it(monkeypatch):
    nb = _load_notebook()
    fake_snowflake = SimpleNamespace(get_generic_secret_string=lambda _alias: "")
    monkeypatch.setitem(sys.modules, "_snowflake", fake_snowflake)

    with pytest.raises(RuntimeError, match="Observe credential is empty") as error:
        nb.read_cred()
    assert "" == str(error.value).replace("Observe credential is empty", "")
