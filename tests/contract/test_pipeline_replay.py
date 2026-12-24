import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from observe_ingest.pipeline import run
from observe_ingest.types import Manifest, Window

FIXTURES = Path(__file__).parent / "fixtures"


def _utc(*a):
    return datetime(*a, tzinfo=timezone.utc)


def _window():
    return Window(start=_utc(2026, 4, 30), end=_utc(2026, 5, 1))


class FakeExecutor:
    def __init__(self):
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.batch: list[dict[str, Any]] = []

    def execute(self, sql: str, params: dict[str, Any]) -> int:
        self.calls.append((sql, dict(params)))
        if "batch_json" in params:
            self.batch = json.loads(params["batch_json"])
            return len(self.batch)
        if sql.upper().startswith("MERGE INTO TELEMETRY_STG.OBSERVE_RAW_LANDING"):
            return len(self.batch)
        return 1


class ReplayClient:
    def __init__(self, fixture_dir: Path):
        self._pages: list[tuple[int, str | None, list[str]]] = []
        files = sorted(fixture_dir.glob("*.ndjson"))
        for i, p in enumerate(files):
            body = p.read_text(encoding="utf-8")
            lines = [ln for ln in body.split("\n") if ln != ""]
            cursor = f"cur{i}" if i < len(files) - 1 else None
            self._pages.append((i, cursor, lines))

    def query_dataset(self, dataset_id, window, opal=""):
        for page in self._pages:
            yield page


def _run(fixture_name: str, manifest: Manifest, initial=None):
    ex = FakeExecutor()
    client = ReplayClient(FIXTURES / fixture_name)
    return ex, run(
        client=client,
        sql_executor=ex,
        manifest=manifest,
        window=_window(),
        incident_id="INC0010001",
        run_id=f"R-{fixture_name}",
        initial_watermark=initial,
        dataset_id="41000001",
        started_at=_utc(2026, 5, 1, 1),
        now=lambda: _utc(2026, 5, 1, 2),
    )


def test_happy_multi_page_advances_watermark():
    m = Manifest(version="v0.1.0-poc", route_id="41000001", required_fields=[])
    _ex, r = _run("happy_multi_page", m, initial=_utc(2026, 4, 30))
    assert r.status == "success"
    assert r.pages_fetched == 2
    assert r.rows_landed == 3
    assert r.last_watermark_before == _utc(2026, 4, 30)
    assert r.last_watermark_after == _utc(2026, 5, 1)


def test_empty_page_success_zero_rows():
    m = Manifest(version="v0.1.0-poc", route_id="41000001", required_fields=[])
    _ex, r = _run("empty_page", m, initial=_utc(2026, 4, 30))
    assert r.status == "success"
    assert r.rows_landed == 0
    assert r.last_watermark_after == _utc(2026, 5, 1)


def test_truncated_ndjson_is_other_and_keeps_watermark():
    m = Manifest(version="v0.1.0-poc", route_id="41000001", required_fields=[])
    _ex, r = _run("truncated_ndjson", m, initial=_utc(2026, 4, 30))
    assert r.status == "failure"
    assert r.error_class == "other"
    assert r.last_watermark_after == _utc(2026, 4, 30)


def test_schema_drift_missing_required_field_keeps_watermark():
    m = Manifest(
        version="v0.1.0-poc",
        route_id="41000001",
        required_fields=["needed_field"],
    )
    _ex, r = _run("schema_drift_page", m, initial=_utc(2026, 4, 30))
    assert r.status == "failure"
    assert r.error_class == "schema_drift"
    assert r.last_watermark_after == _utc(2026, 4, 30)
