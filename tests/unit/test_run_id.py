from observe_ingest.run_id import new_run_id


def test_new_run_id_is_hex_32_chars():
    rid = new_run_id()
    assert isinstance(rid, str)
    assert len(rid) == 32
    int(rid, 16)


def test_new_run_id_uuidv7_version_bits():
    rid = new_run_id(now_ns=1_700_000_000_000_000_000)
    version_nibble = rid[12]
    assert version_nibble == "7"
    variant_nibble = int(rid[16], 16)
    assert variant_nibble >> 2 == 0b10


def test_new_run_id_timestamp_prefix_reflects_now_ns():
    now_ms = 1_700_000_000_000
    rid = new_run_id(now_ns=now_ms * 1_000_000)
    ts_hex = rid[:12]
    assert int(ts_hex, 16) == now_ms


def test_new_run_id_default_uses_time():
    a = new_run_id()
    b = new_run_id()
    assert a != b
