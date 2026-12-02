import json
from dataclasses import replace
from datetime import timedelta

import pytest

from observe_ingest import live_landing
from observe_ingest.live_routes import build_live_manifest, get_live_route
from observe_ingest.live_runtime import ProgressIdentity
from observe_ingest.types import Window
from tests.unit.test_live_landing import WORK, Sql, landing


def _line(row):
    return json.dumps(row.raw_payload, separators=(",", ":"))


def _work_with_changed_identity_or_window(change):
    if change == "route":
        route = get_live_route("41000003")
        manifest = build_live_manifest(route, ("edge-one",), all_reference=False)
        identity = ProgressIdentity(route.dataset_id, manifest.scope_hash, manifest.version)
        return replace(WORK, identity=identity)
    if change == "scope":
        return replace(WORK, identity=replace(WORK.identity, scope_hash="f" * 64))
    if change == "window":
        window = Window(WORK.source_window.start + timedelta(minutes=5),
                        WORK.source_window.end + timedelta(minutes=5))
        return replace(WORK, source_window=window)
    raise AssertionError(change)


def test_writer_computes_expected_context_and_hash_once_for_its_work(monkeypatch):
    calls = {"source_context": 0, "context_hash": 0}
    source_context = live_landing._source_context
    context_hash = live_landing._context_hash

    def counted_source_context(work):
        calls["source_context"] += 1
        return source_context(work)

    def counted_context_hash(*args):
        calls["context_hash"] += 1
        return context_hash(*args)

    monkeypatch.setattr(live_landing, "_source_context", counted_source_context)
    monkeypatch.setattr(live_landing, "_context_hash", counted_context_hash)
    monkeypatch.setattr(live_landing, "_read_run", lambda *args, **kwargs: ({}, ("edge-one",)))
    writer = live_landing.LiveRawReceiptWriter(Sql(), WORK, "run", native_proof=True)
    rows = [landing(1), landing(2), landing(3)]
    for row in rows:
        writer.observe_source_line(row, _line(row))
    writer.batch_landed(rows)

    assert calls == {"source_context": 1, "context_hash": 1}


@pytest.mark.parametrize("change", [
    {"run_id": "other-run"},
    {"scope_hash": "e" * 64},
    {"context_hash": "d" * 64},
])
def test_canonical_observation_keeps_context_rejection_at_staging(change):
    writer = live_landing.LiveRawReceiptWriter(Sql(), WORK, "run")
    row = replace(landing(), **change)

    writer.observe_source_line(row, _line(row))

    assert row.landing_key in writer.source_lines
    with pytest.raises(ValueError, match="context"):
        writer.batch_landed([row])


@pytest.mark.parametrize("change", ["route", "scope", "window"])
def test_context_cache_is_isolated_by_source_identity_and_window(change):
    other_work = _work_with_changed_identity_or_window(change)
    writer = live_landing.LiveRawReceiptWriter(Sql(), other_work, "run")
    row = landing()
    writer.observe_source_line(row, _line(row))

    with pytest.raises(ValueError, match="context"):
        writer.batch_landed([row])


def test_context_cache_is_isolated_by_replay_attempt_run_id():
    replay_work = replace(WORK, cycle_id="replay-cycle", attempt_id="replay-attempt")
    writer = live_landing.LiveRawReceiptWriter(Sql(), replay_work, "replay-run")
    row = landing(run_id="run")
    writer.observe_source_line(row, _line(row))

    with pytest.raises(ValueError, match="context"):
        writer.batch_landed([row])


def test_tampered_staged_row_is_compared_to_cached_context():
    writer = live_landing.LiveRawReceiptWriter(Sql(), WORK, "run")
    row = landing()
    writer.observe_source_line(row, _line(row))

    with pytest.raises(ValueError, match="context"):
        writer.batch_landed([replace(row, context_hash="c" * 64)])
