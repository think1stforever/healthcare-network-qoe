import pytest

from observe_ingest.manifest import load_manifest
from observe_ingest.types import Manifest


def test_load_from_dataclass_passthrough():
    m = Manifest(version="v0.1.0-poc", route_id="41000001", required_fields=["_id"])
    assert load_manifest(m) is m


def test_load_from_dict_minimum():
    m = load_manifest({"version": "v0.1.0-poc", "route_id": "41000001", "required_fields": ["_id"]})
    assert m.version == "v0.1.0-poc"
    assert m.route_id == "41000001"
    assert m.required_fields == ["_id"]
    assert m.baseline_schema_hash is None


def test_load_from_dict_with_baseline_schema_hash():
    m = load_manifest({
        "version": "v0.1.0-poc",
        "route_id": "41000001",
        "required_fields": ["_id", "timestamp"],
        "baseline_schema_hash": "a" * 64,
    })
    assert m.baseline_schema_hash == "a" * 64


def test_load_from_dict_rejects_missing_version():
    with pytest.raises(ValueError):
        load_manifest({"route_id": "1", "required_fields": []})


def test_load_from_dict_rejects_missing_route_id():
    with pytest.raises(ValueError):
        load_manifest({"version": "v0.1.0-poc", "required_fields": []})


def test_load_from_dict_rejects_missing_required_fields():
    with pytest.raises(ValueError):
        load_manifest({"version": "v0.1.0-poc", "route_id": "1"})


def test_load_rejects_unknown_type():
    with pytest.raises(TypeError):
        load_manifest("not-a-manifest")
