from observe_ingest.hashing import payload_hash, schema_descriptor, schema_hash


def test_payload_hash_is_sha256_hex():
    h = payload_hash(b"hello")
    assert len(h) == 64
    int(h, 16)


def test_payload_hash_deterministic():
    assert payload_hash(b"x") == payload_hash(b"x")


def test_payload_hash_different_inputs_differ():
    assert payload_hash(b"a") != payload_hash(b"b")


def test_schema_hash_key_order_independent():
    a = schema_hash({"a": "int", "b": "str"})
    b = schema_hash({"b": "str", "a": "int"})
    assert a == b


def test_schema_hash_type_sensitive():
    a = schema_hash({"a": "int"})
    b = schema_hash({"a": "str"})
    assert a != b


def test_schema_hash_nested_key_order_independent():
    a = schema_hash({"outer": {"a": "int", "b": "str"}})
    b = schema_hash({"outer": {"b": "str", "a": "int"}})
    assert a == b


def test_schema_descriptor_detects_nested_key_addition():
    a = schema_hash(schema_descriptor({"outer": {"a": 1}}))
    b = schema_hash(schema_descriptor({"outer": {"a": 1, "b": 2}}))
    assert a != b


def test_schema_descriptor_list_length_independent():
    a = schema_hash(schema_descriptor({"items": [1, 2]}))
    b = schema_hash(schema_descriptor({"items": [1, 2, 3]}))
    assert a == b


def test_schema_descriptor_list_element_type_sensitive():
    a = schema_hash(schema_descriptor({"items": [1, 2]}))
    b = schema_hash(schema_descriptor({"items": ["x", "y"]}))
    assert a != b
