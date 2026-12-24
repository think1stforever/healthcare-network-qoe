from observe_ingest.redact import redact, redact_for_error_column


def test_redact_bearer_token():
    out = redact("Authorization: Bearer 000000000000 abcdef1234567890abcdef12")
    assert "Bearer" not in out or "abcdef" not in out
    assert "abcdef" not in out


def test_redact_bearer_token_plain():
    out = redact("Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1c2VyIn0.signaturevalue123")
    assert "eyJhbGciOiJIUzI1NiJ9" not in out
    assert "REDACTED" in out


def test_redact_jwt_three_segment():
    jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1c2VyMTIzNDU2Nzg5MCJ9.abcdef1234567890abcdef1234567890"
    out = redact(f"token={jwt}")
    assert jwt not in out


def test_redact_basic_auth():
    out = redact("Authorization: Basic dXNlcjpwYXNzd29yZDEyMzQ1Ng==")
    assert "dXNlcjpwYXNzd29yZDEyMzQ1Ng" not in out


def test_redact_cursor_query_param():
    out = redact("GET /v1/meta/export/query?cursor=abc123def456ghi789 HTTP/1.1")
    assert "abc123def456ghi789" not in out


def test_redact_authorization_key_value():
    out = redact('authorization="Bearer supersecrettokenvalue"')
    assert "supersecrettokenvalue" not in out


def test_redact_api_token_key_value():
    out = redact("api_token=abcdef1234567890abcdef")
    assert "abcdef1234567890" not in out


def test_redact_access_token_key_value():
    out = redact("access_token=zyx098-ABCDE_FGHIJ.KLM")
    assert "zyx098" not in out


def test_redact_refresh_token_key_value():
    out = redact("refresh_token: rt_abcdef1234567890")
    assert "rt_abcdef1234567890" not in out


def test_redact_x_api_key_header():
    out = redact("x-api-key: SECRETKEYVALUEHERE1234567890")
    assert "SECRETKEYVALUEHERE" not in out


def test_redact_snowflake_session_token():
    out = redact("master_token=ver:1-hint:12345678-ETMs=")
    assert "12345678-ETMs" not in out


def test_redact_url_query_value():
    out = redact("https://x.observeinc.com/v1?foo=hello&bar=secretbar")
    assert "hello" not in out
    assert "secretbar" not in out


def test_redact_preserves_non_secret_text():
    out = redact("connection failed after 3 retries")
    assert "connection failed after 3 retries" == out


def test_redact_for_error_column_caps_at_1024():
    long = "x" * 2000
    out = redact_for_error_column(long)
    assert len(out) <= 1024


def test_redact_for_error_column_trims_payload_fragment_before_cap():
    payload = "{" + ",".join([f'"k{i}":"v{i}"' for i in range(200)]) + "}"
    msg = f"boom: parsing {payload}"
    out = redact_for_error_column(msg)
    assert len(out) <= 1024
    assert "boom: parsing" in out


def test_redact_for_error_column_custom_cap():
    out = redact_for_error_column("abcdef", max_len=3)
    assert len(out) <= 3


def test_redact_for_error_column_still_redacts_bearer():
    out = redact_for_error_column("failed: Bearer sk-abcdefghijklmnop123456")
    assert "sk-abcdefghijklmnop" not in out



def test_redact_bare_token_key_value():
    out = redact("token=plaintextsecretvalue123")
    assert "plaintextsecretvalue123" not in out


def test_redact_token_id_key_value():
    out = redact("token_id=tid_abcdef123456")
    assert "tid_abcdef123456" not in out


def test_redact_api_key_underscore():
    out = redact("api_key=AKIASECRETVALUE1234")
    assert "AKIASECRETVALUE1234" not in out


def test_redact_api_key_dash():
    out = redact("api-key: dashsecretvalue9876")
    assert "dashsecretvalue9876" not in out


def test_redact_for_error_column_redacts_bare_token():
    out = redact_for_error_column("connect failed token=leakysecret098765")
    assert "leakysecret098765" not in out


def test_redact_short_bearer_value():
    out = redact("boom: Bearer q7x")
    assert "q7x" not in out


def test_redact_json_quoted_token_key():
    out = redact('{"token": "jsonsecret999abc"}')
    assert "jsonsecret999abc" not in out


def test_redact_json_quoted_authorization_key():
    out = redact('{"authorization": "Bearer jsonbearer777"}')
    assert "jsonbearer777" not in out


def test_redact_bearer_value_with_tilde():
    out = redact("boom: Bearer abc~secret~tok999")
    assert "abc~secret~tok999" not in out
    assert "secret~tok999" not in out


def test_redact_for_error_column_redacts_before_truncating():
    jwt = "eyJ" + "a" * 100 + ".eyJ" + "b" * 100 + "." + "c" * 100
    out = redact_for_error_column(jwt, max_len=16)
    assert "eyJ" not in out
    assert "aaaaaaaaaa" not in out


def test_redact_password_key_value():
    out = redact("connect failed password=PlainTextPW999")
    assert "PlainTextPW999" not in out


def test_redact_pwd_key_value():
    out = redact("dsn pwd=snowflakePassword1 host=x")
    assert "snowflakePassword1" not in out


def test_redact_client_secret_json_key():
    out = redact('{"client_secret": "csSECRET789value"}')
    assert "csSECRET789value" not in out


def test_redact_secret_key_value():
    out = redact("secret=topsecretvalue111")
    assert "topsecretvalue111" not in out


def test_redact_strips_email():
    out = redact("row rejected for user alice@example.com on page 3")
    assert "alice@example.com" not in out


def test_redact_strips_ipv4():
    out = redact("upstream connection to 10.0.0.7 failed")
    assert "10.0.0.7" not in out


def test_redact_url_userinfo_password():
    out = redact("transport error https://testuser:SuperSecret123@x.observeinc.com/v1/meta/export/query")
    assert "SuperSecret123" not in out


def test_redact_user_id_key_value():
    out = redact("merge failed for user_id=1234567890 on page 2")
    assert "1234567890" not in out
    assert "user_id=[REDACTED]" in out


def test_redact_userid_key_value():
    out = redact('{"userid": "abc-9988-xyz"}')
    assert "abc-9988-xyz" not in out
