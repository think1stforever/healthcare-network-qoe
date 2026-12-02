import hashlib
import json
from contextlib import contextmanager
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone

import pytest

from observe_ingest.hashing import build_context_hash, build_landing_key
from observe_ingest.live_landing import (
    LiveRawReceiptWriter,
    find_reusable_raw_receipt,
    read_current_raw_membership,
    verify_raw_receipt,
)
from observe_ingest.live_routes import build_live_manifest, get_live_route
from observe_ingest.live_runtime import BucketWork, ProgressIdentity
from observe_ingest.types import LandingRow, Window

START = datetime(2026, 11, 18, 12, tzinfo=timezone.utc)
WINDOW = Window(START, START + timedelta(minutes=5))
ROUTE = get_live_route("41000001")
MANIFEST = build_live_manifest(ROUTE, ("edge-one",), all_reference=False)
WORK = BucketWork(ProgressIdentity(ROUTE.dataset_id, MANIFEST.scope_hash, MANIFEST.version),
                  "cycle", "run", WINDOW, WINDOW, "forward")


def raw_manifest_for(work=WORK, native_ids=("edge-one",), all_reference=False):
    route = get_live_route(work.identity.route_id)
    manifest = build_live_manifest(route, native_ids, all_reference=all_reference)
    context = build_context_hash(
        source_dataset_id=work.identity.route_id, route_id=work.identity.route_id,
        manifest_version=work.identity.manifest_version, incident_id=None,
        window=work.source_window, scope_hash=work.identity.scope_hash,
    )
    return {
        "version": manifest.version, "route_id": manifest.route_id, "scope_hash": manifest.scope_hash,
        "scope_kind": manifest.scope_kind, "scope_version": manifest.scope_version,
        "required_fields": manifest.required_fields, "context_hash": context,
        **({"approved_fields": list(manifest.approved_fields), "approved_opal_sha256": manifest.approved_opal_sha256}
           if manifest.scope_kind == "approved_projection" else {}),
        "run_metadata": {"native_ids": list(native_ids), "all_reference": all_reference,
                         "payload_policy": route.payload_policy, "source_kind": route.source_kind},
    }


def landing(value=1, run_id="run"):
    payload = ('{"timestamp":"2026-11-18T12:01:00Z","labels":{"logical_id":"edge-one"},'
               '"meta":{},"metric":"latency","value":' + str(value) + '}')
    digest = hashlib.sha256(payload.encode()).hexdigest()
    context = dict(source_dataset_id="41000001", route_id=WORK.identity.route_id,
                   manifest_version=WORK.identity.manifest_version, incident_id=None,
                   window=WINDOW, scope_hash=WORK.identity.scope_hash)
    return LandingRow(
        run_id=run_id, source_dataset_id="41000001", source_dataset_label="source",
        landing_key=build_landing_key(**context, payload_hash=digest),
        source_event_time=START + timedelta(minutes=1), source_event_time_status="parsed",
        retrieval_time=START + timedelta(minutes=6), request_window_start=WINDOW.start,
        request_window_end=WINDOW.end, page_index=0, cursor=None, payload_hash=digest,
        schema_hash="b" * 64, manifest_version=WORK.identity.manifest_version,
        route_id=WORK.identity.route_id, raw_payload=json.loads(payload), scope_hash=WORK.identity.scope_hash,
        scope_version=MANIFEST.scope_version, scope_kind=MANIFEST.scope_kind,
        context_hash=build_context_hash(**context),
    )


def land_batch(writer, rows):
    for row in rows:
        writer.observe_source_line(row, json.dumps(row.raw_payload, separators=(",", ":")))
    writer.batch_landed(rows)


class Sql:
    def __init__(self):
        row = landing()
        self.raw = []
        self.members = []
        self.receipts = []
        self.runs = [{**asdict(row), "status": "running", "ended_at": None,
                      "rows_landed": 0, "rows_skipped_duplicate": 0, "raw_manifest": raw_manifest_for()}]
        self.attempts = [{"attempt_id": "run", "cycle_id": "cycle", "status": "started", "kind": "forward"}]
        self.calls = []
        self.drop_member = False
        self.drop_receipt = False

    def execute(self, sql, params):
        self.calls.append((sql, params))
        if "INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_MEMBER" in sql:
            records = json.loads(params["members_json"])
            if not self.drop_member:
                self.members.extend({**row, "ingest_run_id": params["ingest_run_id"]} for row in records)
            return len(records)
        if "INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_RECEIPT" in sql:
            if not self.drop_receipt:
                self.receipts.append(dict(params))
            return 1
        raise AssertionError(sql)

    @contextmanager
    def iter_rows(self, sql, params):
        yield iter(self.fetch_all(sql, params))

    def fetch_all(self, sql, params):
        self.calls.append((sql, params))
        if "FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_MEMBER M" in sql:
            result = []
            for member in self.members:
                if member["ingest_run_id"] != params["ingest_run_id"]:
                    continue
                matches = [row for row in self.raw if row["landing_key"] == member["landing_key"]
                           and row["payload_hash"] == member["payload_hash"]]
                for row in matches or [{}]:
                    result.append({**row, "member_landing_key": member["landing_key"],
                                   "member_payload_hash": member["payload_hash"],
                                   "source_event_key": member.get("source_event_key"),
                                   "source_payload_json": member.get("source_payload_json"),
                                   "page_cursor": row.get("cursor")})
            counts = {}
            for row in result:
                key = row["member_landing_key"]
                counts[key] = counts.get(key, 0) + 1
            result = sorted(result, key=lambda row: row["member_landing_key"])
            cursor = params.get("landing_key_cursor")
            result = [{**row, "member_key_count": counts[row["member_landing_key"]]}
                      for row in result if cursor is None or row["member_landing_key"] > cursor]
            if "LIMIT 1000" in sql:
                result = result[:1000]
            return [{key.upper(): value for key, value in row.items()} for row in result]
        if "AS source_key_conflict_count" in sql:
            hashes = {}
            for member in self.members:
                key = member.get("source_event_key")
                if member["ingest_run_id"] == params["ingest_run_id"] and key is not None:
                    hashes.setdefault(key, set()).add(member["payload_hash"])
            return [{"source_key_conflict_count": sum(len(values) > 1 for values in hashes.values())}]
        if "FROM current_attempt A" in sql:
            candidates = [attempt for attempt in self.attempts
                          if attempt["status"] in {"complete", "empty_complete"}
                          and attempt.get("completed_at_utc") is not None
                          and all(attempt.get(field) == params[field]
                                  for field in ("route_id", "scope_hash", "manifest_version", "mode"))
                          and attempt["bucket_start_utc"] == params["output_start_utc"]
                          and attempt["bucket_end_utc"] == params["output_end_utc"]
                          and attempt["source_start_utc"] == params["source_start_utc"]
                          and attempt["source_end_utc"] == params["source_end_utc"]]
            if not candidates:
                return []
            attempt = max(candidates, key=lambda a: (a["completed_at_utc"], a["attempt_id"]))
            receipts = [r for r in self.receipts if r["ingest_run_id"] == attempt["ingest_run_id"]]
            return [{**receipt, **{f"attempt_{field}": attempt[field]
                                  for field in ("status", "ingest_run_id", "row_count", "row_set_hash")},
                     "attempt_count": sum(a["attempt_id"] == attempt["attempt_id"] for a in candidates)}
                    for receipt in receipts or [{}]]
        if "JOIN HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_ATTEMPT" in sql:
            candidates = []
            for receipt in self.receipts:
                attempt = next((a for a in self.attempts if a["attempt_id"] == receipt["attempt_id"]), {})
                run = next((r for r in self.runs if r["run_id"] == receipt["ingest_run_id"]), {})
                eligible = ({"started", "failed", "complete", "empty_complete"}
                            if "A.status IN ('started', 'failed', 'complete', 'empty_complete')" in sql
                            else {"started"})
                context_fields = (
                    ("route_id", "route_id"), ("scope_hash", "scope_hash"),
                    ("manifest_version", "manifest_version"), ("mode", "mode"),
                    ("output_start_utc", "output_start_utc"), ("output_end_utc", "output_end_utc"),
                    ("source_start_utc", "source_start_utc"), ("source_end_utc", "source_end_utc"),
                )
                if (attempt.get("status") in eligible and attempt.get("kind") in {"forward", "priority"}
                        and attempt["attempt_id"] != params["attempt_id"] and run.get("status") == "success"
                        and all(receipt.get(column) == params.get(parameter)
                                for column, parameter in context_fields)):
                    candidates.append(receipt)
            return candidates
        if "FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_RECEIPT" in sql:
            return [r for r in self.receipts if r["ingest_run_id"] == params["ingest_run_id"]]
        if "FROM HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_INGEST_RUN" in sql:
            return [r for r in self.runs if r["run_id"] == params["ingest_run_id"]]
        raise AssertionError(sql)


def write(sql, rows):
    sql.raw.extend(asdict(row) for row in {row.landing_key: row for row in rows}.values())
    writer = LiveRawReceiptWriter(sql, WORK, "run")
    land_batch(writer, rows)
    writer.verify_complete()
    return writer


def succeed(sql, count):
    sql.runs[0].update(status="success", ended_at=START + timedelta(minutes=7), rows_landed=count)


def test_exact_membership_counts_duplicates_across_batches_and_keeps_original_hash():
    sql = Sql()
    rows = [landing(0.10000000000000001), landing(2)]
    sql.raw = [asdict(row) for row in rows]
    sql.raw[0]["raw_payload"]["value"] = 0.1
    writer = LiveRawReceiptWriter(sql, WORK, "run")
    land_batch(writer, [rows[0], rows[0]])
    land_batch(writer, [rows[1], rows[0]])
    with pytest.raises(ValueError):
        _ = writer.receipt
    writer.verify_complete()
    assert writer.receipt.row_count == 2
    assert writer.receipt.status == "complete"
    assert len(sql.members) == 2
    assert sql.receipts[0]["export_row_count"] == 4
    assert sql.receipts[0]["duplicate_count"] == 2
    assert sql.members[0]["payload_hash"] == rows[0].payload_hash
    assert any("L.raw_payload" in query for query, _ in sql.calls)
    assert all("HEALTH_OPS_DB.STG_OBSERVE." in query for query, _ in sql.calls)


def test_repair_exact_current_membership_does_not_union_prior_export():
    sql = Sql()
    sql.raw = [asdict(landing(1, "old")), asdict(landing(2, "old"))]
    sql.members = [{"ingest_run_id": "old", "landing_key": landing(1).landing_key,
                    "payload_hash": landing(1).payload_hash}]
    writer = LiveRawReceiptWriter(sql, replace(WORK, kind="repair"), "run")
    land_batch(writer, [landing(2)])
    writer.verify_complete()
    assert writer.receipt.row_count == 1
    assert len(sql.raw) == 2
    assert [r["landing_key"] for r in sql.members if r["ingest_run_id"] == "run"] == [landing(2).landing_key]


def test_empty_complete_requires_empty_readback():
    sql = Sql()
    writer = write(sql, [])
    assert writer.receipt.row_count == 0
    assert writer.receipt.status == "empty_complete"
    assert sql.receipts[0]["export_row_count"] == sql.receipts[0]["duplicate_count"] == 0
    succeed(sql, 0)
    verify_raw_receipt(sql, WORK, writer.receipt)


@pytest.mark.parametrize("corruption", ["missing_member", "extra_member", "duplicate_member", "missing_raw",
                                       "duplicate_raw", "wrong_payload", "wrong_event_time", "wrong_source",
                                       "wrong_context", "wrong_window"])
def test_verify_complete_rejects_persisted_corruption(corruption):
    sql = Sql()
    row = landing()
    sql.raw = [asdict(row)]
    writer = LiveRawReceiptWriter(sql, WORK, "run")
    land_batch(writer, [row])
    if corruption == "missing_member":
        sql.members.clear()
    elif corruption == "extra_member":
        extra = landing(2)
        sql.members.append({"ingest_run_id": "run", "landing_key": extra.landing_key,
                            "payload_hash": extra.payload_hash})
        sql.raw.append(asdict(extra))
    elif corruption == "duplicate_member":
        sql.members.append(dict(sql.members[0]))
    elif corruption == "missing_raw":
        sql.raw.clear()
    elif corruption == "duplicate_raw":
        sql.raw.append(dict(sql.raw[0]))
    else:
        field, value = {"wrong_payload": ("payload_hash", "c" * 64),
                        "wrong_event_time": ("source_event_time", START),
                        "wrong_source": ("source_dataset_id", "456"),
                        "wrong_context": ("context_hash", "d" * 64),
                        "wrong_window": ("request_window_end", START)}[corruption]
        sql.raw[0][field] = value
    with pytest.raises(ValueError):
        writer.verify_complete()
    assert not sql.receipts


def test_conflicting_export_payload_for_one_key_is_rejected():
    sql = Sql()
    writer = LiveRawReceiptWriter(sql, WORK, "run")
    land_batch(writer, [landing()])
    with pytest.raises(ValueError):
        land_batch(writer, [replace(landing(), payload_hash="c" * 64)])


@pytest.mark.parametrize("change", [{"route_id": "wrong"}, {"run_id": "wrong"}, {"scope_hash": "wrong"},
                                    {"request_window_start": START - timedelta(minutes=5)}])
def test_batch_rejects_wrong_work_context(change):
    writer = LiveRawReceiptWriter(Sql(), WORK, "run")
    with pytest.raises(ValueError):
        land_batch(writer, [replace(landing(), **change)])


def test_missing_receipt_write_is_not_reported_complete():
    sql = Sql()
    sql.drop_receipt = True
    with pytest.raises(ValueError):
        write(sql, [landing()])


def test_callback_accepts_running_ledger_but_recovery_requires_success():
    sql = Sql()
    writer = write(sql, [landing()])
    with pytest.raises(ValueError):
        verify_raw_receipt(sql, WORK, writer.receipt)
    succeed(sql, 1)
    verify_raw_receipt(sql, replace(WORK, cycle_id="later", attempt_id="later"), writer.receipt)


@pytest.mark.parametrize("corruption", ["member", "metadata", "receipt", "ledger", "duplicate_receipt",
                                       "duplicate_run", "count", "duplicate_count"])
def test_recovery_rechecks_durable_evidence(corruption):
    sql = Sql()
    writer = write(sql, [landing()])
    succeed(sql, 1)
    if corruption == "member":
        sql.members.clear()
    elif corruption == "metadata":
        sql.raw[0]["source_event_time"] = START
    elif corruption == "receipt":
        sql.receipts[0]["source_end_utc"] = START
    elif corruption == "ledger":
        sql.runs[0]["source_dataset_id"] = "456"
    elif corruption == "duplicate_receipt":
        sql.receipts.append(dict(sql.receipts[0]))
    elif corruption == "duplicate_run":
        sql.runs.append(dict(sql.runs[0]))
    elif corruption == "count":
        sql.runs[0]["rows_skipped_duplicate"] = 1
    else:
        sql.receipts[0]["duplicate_count"] = 2
    with pytest.raises(ValueError):
        verify_raw_receipt(sql, WORK, writer.receipt)


def test_recovery_reuses_verified_forward_and_priority_receipts_but_never_repairs():
    sql = Sql()
    writer = write(sql, [landing()])
    succeed(sql, 1)
    later = replace(WORK, cycle_id="later", attempt_id="later")
    assert find_reusable_raw_receipt(sql, later) == writer.receipt
    assert find_reusable_raw_receipt(sql, replace(later, kind="priority")) == writer.receipt
    assert find_reusable_raw_receipt(sql, replace(later, kind="repair")) is None
    sql.attempts[0]["status"] = "failed"
    assert find_reusable_raw_receipt(sql, later) == writer.receipt
    sql.attempts[0].update(status="complete", ingest_run_id="run")
    assert find_reusable_raw_receipt(sql, later) == writer.receipt


def test_timestamp_ntz_readback_and_order_are_normalized():
    sql = Sql()
    writer = write(sql, [landing(1), landing(2)])
    succeed(sql, 2)
    for row in sql.raw + sql.runs + sql.receipts:
        for key, value in row.items():
            if isinstance(value, datetime):
                row[key] = value.replace(tzinfo=None)
    verify_raw_receipt(sql, WORK, writer.receipt)


def test_failed_member_insert_is_not_hidden_by_affected_count():
    sql = Sql()
    sql.drop_member = True
    with pytest.raises(ValueError):
        write(sql, [landing()])
    assert not sql.receipts


def test_receipt_requires_fresh_unique_run_membership_even_for_empty_export():
    sql = Sql()
    sql.raw = [asdict(landing())]
    sql.members = [{"ingest_run_id": "run", "landing_key": landing().landing_key,
                    "payload_hash": landing().payload_hash}]
    with pytest.raises(ValueError):
        LiveRawReceiptWriter(sql, WORK, "run").verify_complete()


def test_complete_writer_cannot_append_or_complete_twice():
    sql = Sql()
    writer = write(sql, [landing()])
    with pytest.raises(ValueError):
        land_batch(writer, [landing(2)])
    with pytest.raises(ValueError):
        writer.verify_complete()


def test_member_order_does_not_change_receipt_hash():
    first = write(Sql(), [landing(1), landing(2)])
    second = write(Sql(), [landing(2), landing(1)])
    assert first.receipt == second.receipt


def test_source_event_conflicts_are_retained_and_counted_separately_from_duplicates():
    sql = Sql()
    first, second = landing(1), landing(2)
    sql.raw = [asdict(first), asdict(second)]
    writer = LiveRawReceiptWriter(sql, WORK, "run", source_event_key=lambda row: "e" * 64)
    land_batch(writer, [first, second, first])
    writer.verify_complete()
    assert writer.receipt.row_count == 2
    assert sql.receipts[0]["export_row_count"] == 3
    assert sql.receipts[0]["duplicate_count"] == 1
    assert sql.receipts[0]["source_key_conflict_count"] == 1
    assert all(member["source_event_key"] == "e" * 64 for member in sql.members)
    succeed(sql, 3)
    verify_raw_receipt(sql, WORK, writer.receipt)
    sql.members[0]["source_event_key"] = "f" * 64
    with pytest.raises(ValueError):
        verify_raw_receipt(sql, WORK, writer.receipt)


def test_no_native_identity_never_invents_source_event_key():
    sql = Sql()
    write(sql, [landing(1), landing(2)])
    assert all(member["source_event_key"] is None for member in sql.members)
    assert sql.receipts[0]["source_key_conflict_count"] == 0


@pytest.mark.parametrize("value", [None, "", "site-and-time", "G" * 64])
def test_native_identity_callback_must_supply_valid_digest(value):
    writer = LiveRawReceiptWriter(Sql(), WORK, "run", source_event_key=lambda row: value)
    with pytest.raises(ValueError):
        land_batch(writer, [landing()])


@pytest.mark.parametrize("value", [2, True, None, "1"])
def test_payload_corruption_with_unchanged_hash_cannot_complete(value):
    sql = Sql()
    row = landing()
    sql.raw = [asdict(row)]
    writer = LiveRawReceiptWriter(sql, WORK, "run")
    land_batch(writer, [row])
    sql.raw[0]["raw_payload"]["value"] = value
    with pytest.raises(ValueError):
        writer.verify_complete()


def test_original_line_required_and_digest_checked():
    writer = LiveRawReceiptWriter(Sql(), WORK, "run")
    with pytest.raises(ValueError):
        writer.batch_landed([landing()])
    with pytest.raises(ValueError):
        writer.observe_source_line(landing(), '{"unexpected":"payload"}')


def test_recovery_detects_actual_payload_and_original_text_corruption():
    sql = Sql()
    writer = write(sql, [landing()])
    succeed(sql, 1)
    sql.raw[0]["raw_payload"]["value"] = 2
    with pytest.raises(ValueError):
        verify_raw_receipt(sql, WORK, writer.receipt)
    sql.raw[0]["raw_payload"]["value"] = 1
    sql.members[0]["source_payload_json"] = '{"timestamp":"2026-11-18T12:01:00Z","value":2}'
    with pytest.raises(ValueError):
        verify_raw_receipt(sql, WORK, writer.receipt)


def test_numeric_semantic_equality_does_not_rehash_snowflake_float_representation():
    sql = Sql()
    original = json.dumps(landing(0.1).raw_payload, separators=(",", ":")).replace('"value":0.1', '"value":1e-1')
    row = replace(landing(0.1), payload_hash=hashlib.sha256(original.encode()).hexdigest())
    sql.raw = [asdict(row)]
    sql.raw[0]["raw_payload"] = json.dumps(row.raw_payload)
    writer = LiveRawReceiptWriter(sql, WORK, "run")
    writer.observe_source_line(row, original)
    writer.batch_landed([row])
    writer.verify_complete()
    assert sql.members[0]["source_payload_json"] == original
    succeed(sql, 1)
    verify_raw_receipt(sql, WORK, writer.receipt)


@pytest.mark.parametrize("changes", [{"source_dataset_id": "456"}, {"incident_id": "incident"},
                                     {"scope_kind": "unscoped"}])
def test_empty_export_rejects_self_consistent_wrong_approved_source(changes):
    sql = Sql()
    run = sql.runs[0]
    run.update(changes)
    run["context_hash"] = build_context_hash(
        source_dataset_id=run["source_dataset_id"], route_id=run["route_id"],
        manifest_version=run["manifest_version"], incident_id=run["incident_id"],
        window=WINDOW, scope_hash=run["scope_hash"],
    )
    with pytest.raises(ValueError):
        LiveRawReceiptWriter(sql, WORK, "run").verify_complete()


def test_receipt_rejects_non_live_mode():
    work = replace(WORK, identity=replace(WORK.identity, mode="backfill"))
    with pytest.raises(ValueError):
        LiveRawReceiptWriter(Sql(), work, "run").verify_complete()


@pytest.mark.parametrize("changes", [{"source_event_time": None}, {"source_event_time": WINDOW.end},
                                     {"source_event_time_status": "missing"}])
def test_source_time_must_be_parsed_and_in_fixed_source_window(changes):
    sql = Sql()
    row = replace(landing(), **changes)
    with pytest.raises(ValueError):
        write(sql, [row])


def test_original_decimal_precision_must_not_silently_round_in_raw_variant():
    sql = Sql()
    original = json.dumps(landing(0.1).raw_payload, separators=(",", ":")).replace(
        '"value":0.1', '"value":0.10000000000000001',
    )
    row = replace(landing(0.1), payload_hash=hashlib.sha256(original.encode()).hexdigest())
    writer = LiveRawReceiptWriter(sql, WORK, "run")
    with pytest.raises(ValueError):
        writer.observe_source_line(row, original)


def test_every_observed_source_line_must_be_accounted_for_before_completion():
    sql = Sql()
    writer = LiveRawReceiptWriter(sql, WORK, "run")
    row = landing()
    writer.observe_source_line(row, json.dumps(row.raw_payload, separators=(",", ":")))
    with pytest.raises(ValueError):
        writer.verify_complete()


@pytest.mark.parametrize("route_id", ["41000001", "41000003"])
@pytest.mark.parametrize("invalid_scope_kind", ["approved_projection", "live_native_filter"])
def test_native_receipt_requires_existing_site_scoped_filter_only_scope(route_id, invalid_scope_kind):
    manifest = build_live_manifest(get_live_route(route_id), ("edge-one",))
    identity = ProgressIdentity(route_id, manifest.scope_hash, manifest.version)
    work = replace(WORK, identity=identity)
    sql = Sql()
    run = sql.runs[0]
    run.update(route_id=identity.route_id, source_dataset_id=identity.route_id, scope_kind=manifest.scope_kind,
               scope_hash=manifest.scope_hash, scope_version=manifest.scope_version, manifest_version=manifest.version,
               raw_manifest=raw_manifest_for(work))
    run["context_hash"] = build_context_hash(
        source_dataset_id=identity.route_id, route_id=identity.route_id,
        manifest_version=identity.manifest_version, incident_id=None,
        window=WINDOW, scope_hash=identity.scope_hash,
    )
    writer = LiveRawReceiptWriter(sql, work, "run")
    writer.verify_complete()
    succeed(sql, 0)
    verify_raw_receipt(sql, work, writer.receipt)
    run["scope_kind"] = invalid_scope_kind
    with pytest.raises(ValueError):
        verify_raw_receipt(sql, work, writer.receipt)


def publish(sql, run_id, values, status, sequence):
    work = replace(WORK, attempt_id=run_id, cycle_id=f"cycle-{run_id}", kind="repair")
    rows = [landing(value, run_id) for value in values]
    sql.runs.append({**asdict(landing(run_id=run_id)), "status": "running", "ended_at": None,
                     "rows_landed": len(rows), "rows_skipped_duplicate": 0, "raw_manifest": raw_manifest_for(work)})
    for row in rows:
        if not any(raw["landing_key"] == row.landing_key for raw in sql.raw):
            sql.raw.append(asdict(row))
    writer = LiveRawReceiptWriter(sql, work, run_id)
    land_batch(writer, rows)
    writer.verify_complete()
    sql.runs[-1].update(status="success", ended_at=START + timedelta(minutes=sequence))
    sql.attempts.append({
        **asdict(work.identity), "attempt_id": run_id, "cycle_id": work.cycle_id,
        "kind": work.kind, "bucket_start_utc": WINDOW.start, "bucket_end_utc": WINDOW.end,
        "source_start_utc": WINDOW.start, "source_end_utc": WINDOW.end,
        "completed_at_utc": START + timedelta(minutes=sequence), **asdict(writer.receipt), "status": status,
    })
    return writer.receipt


def test_current_membership_keeps_prior_success_after_failed_repair():
    sql = Sql()
    receipt = publish(sql, "published", [1], "complete", 7)
    publish(sql, "failed-repair", [2], "failed", 8)
    current = read_current_raw_membership(sql, WORK)
    assert current.receipt == receipt
    assert [member["raw_payload"]["value"] for member in current.members] == [1]


def test_current_membership_empty_success_supersedes_older_rows():
    sql = Sql()
    publish(sql, "published", [1, 2], "complete", 7)
    receipt = publish(sql, "empty", [], "empty_complete", 8)
    current = read_current_raw_membership(sql, WORK)
    assert current.receipt == receipt
    assert current.members == ()
    assert len(sql.raw) == 2


def test_current_membership_uses_only_corrected_export_not_union():
    sql = Sql()
    publish(sql, "published", [1, 2], "complete", 7)
    receipt = publish(sql, "corrected", [3], "complete", 8)
    current = read_current_raw_membership(sql, WORK)
    assert current.receipt == receipt
    assert [member["raw_payload"]["value"] for member in current.members] == [3]
    assert len(sql.raw) == 3


def test_current_membership_requires_matching_scope_and_windows():
    sql = Sql()
    assert read_current_raw_membership(sql, WORK) is None
    publish(sql, "published", [1], "complete", 7)
    different_scope = replace(WORK, identity=replace(WORK.identity, scope_hash="f" * 64))
    assert read_current_raw_membership(sql, different_scope) is None
    different_source = replace(WORK, source_window=Window(START, WINDOW.end + timedelta(minutes=5)))
    assert read_current_raw_membership(sql, different_source) is None


@pytest.mark.parametrize("corruption", ["status", "row_count", "row_set_hash", "missing_receipt",
                                       "duplicate_receipt", "duplicate_attempt", "payload"])
def test_current_membership_fails_closed_for_invalid_newest_publication(corruption):
    sql = Sql()
    publish(sql, "published", [1], "complete", 7)
    publish(sql, "newest", [2], "complete", 8)
    if corruption in {"status", "row_count", "row_set_hash"}:
        invalid = {"status": "empty_complete", "row_count": 0, "row_set_hash": "f" * 64}
        sql.attempts[-1][corruption] = invalid[corruption]
    elif corruption == "missing_receipt":
        sql.receipts.pop()
    elif corruption == "duplicate_receipt":
        sql.receipts.append(dict(sql.receipts[-1]))
    elif corruption == "duplicate_attempt":
        sql.attempts.append(dict(sql.attempts[-1]))
    else:
        sql.raw[-1]["raw_payload"]["value"] = 3
    with pytest.raises(ValueError):
        read_current_raw_membership(sql, WORK)


@pytest.mark.parametrize("corruption", ["payload", "metadata", "missing_member"])
def test_current_membership_revalidates_the_rows_actually_returned(corruption):
    sql = Sql()
    publish(sql, "published", [1], "complete", 7)
    original_fetch = sql.fetch_all
    member_reads = 0

    def corrupt_second_member_read(query, params):
        nonlocal member_reads
        if "FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_MEMBER M" in query:
            member_reads += 1
            if member_reads == 2:
                if corruption == "payload":
                    sql.raw[0]["raw_payload"]["value"] = 2
                elif corruption == "metadata":
                    sql.raw[0]["source_event_time"] = START
                else:
                    sql.members.clear()
        return original_fetch(query, params)

    sql.fetch_all = corrupt_second_member_read
    with pytest.raises(ValueError):
        read_current_raw_membership(sql, WORK)


def test_event_receipt_rejects_landing_timestamp_not_derived_from_own_payload_time():
    sql = Sql()
    row = replace(landing(), source_event_time=START)
    with pytest.raises(ValueError):
        write(sql, [row])


def test_unknown_route_cannot_receive_even_an_empty_receipt():
    sql = Sql()
    work = replace(WORK, identity=replace(WORK.identity, route_id="123"))
    run = sql.runs[0]
    run.update(route_id="123", source_dataset_id="123", scope_kind="approved_projection")
    run["context_hash"] = build_context_hash(
        source_dataset_id="123", route_id="123", manifest_version=work.identity.manifest_version,
        incident_id=None, window=WINDOW, scope_hash=work.identity.scope_hash,
    )
    with pytest.raises(ValueError):
        LiveRawReceiptWriter(sql, work, "run").verify_complete()


@pytest.mark.parametrize("corruption", ["missing_metadata", "native_ids", "all_reference", "payload_policy",
                                       "source_kind", "required_fields", "scope_hash", "version"])
def test_receipt_reconstructs_dynamic_source_policy_from_run_manifest(corruption):
    sql = Sql()
    writer = write(sql, [landing()])
    succeed(sql, 1)
    manifest = sql.runs[0]["raw_manifest"]
    if corruption == "missing_metadata":
        manifest.pop("run_metadata")
    elif corruption in {"native_ids", "all_reference", "payload_policy", "source_kind"}:
        changes = {"native_ids": ["other-edge"], "all_reference": True,
                   "payload_policy": "unknown", "source_kind": "Table"}
        manifest["run_metadata"][corruption] = changes[corruption]
    else:
        changes = {"required_fields": ["timestamp"], "scope_hash": "f" * 64, "version": "unapproved"}
        manifest[corruption] = changes[corruption]
    with pytest.raises(ValueError):
        verify_raw_receipt(sql, WORK, writer.receipt)


def test_ledger_manifest_may_be_connector_json_without_weakening_policy():
    sql = Sql()
    sql.runs[0]["raw_manifest"] = json.dumps(sql.runs[0]["raw_manifest"])
    writer = write(sql, [landing()])
    succeed(sql, 1)
    verify_raw_receipt(sql, WORK, writer.receipt)


def test_original_payload_native_id_must_match_reconstructed_scope():
    sql = Sql()
    raw_payload = {**landing().raw_payload, "labels": {"logical_id": "other-edge"}}
    original = json.dumps(raw_payload, separators=(",", ":"))
    row = replace(landing(), raw_payload=raw_payload, payload_hash=hashlib.sha256(original.encode()).hexdigest())
    with pytest.raises(ValueError):
        write(sql, [row])


THRESHOLDS = {
    "MetricName": "latency-voice", "Metric": "latency", "Direction": "rx",
    "Voice_Fair": "1.5", "Voice_Critical": "2", "Video_Fair": "1.5", "Video_Critical": "2.5",
    "Transactional_Fair": "3", "Transactional_Critical": "4",
}
RESOURCE_PAYLOAD = {
    "valid_from": "2026-11-18T11:00:00Z", "valid_to": "2026-11-18T13:00:00Z", "logicalId": "edge-one",
    "id": "1", "Name": "synthetic-edge", "siteCode": "synthetic-site", "is_non_production": "false",
    "is_business_partner": "false", "edgeState": "connected",
}
INTERVAL_PAYLOAD = {**THRESHOLDS, "path_id": "path-one", "_c_valid_from": "2026-11-18T11:00:00Z",
                    "_c_valid_to": "2026-11-18T13:00:00Z"}


def route_fixture(route_id, payload):
    route = get_live_route(route_id)
    all_reference = route.scope_field is None or route_id == "41000013"
    native_ids = () if all_reference else ("edge-one",)
    manifest = build_live_manifest(route, native_ids, all_reference=all_reference)
    work = replace(WORK, identity=ProgressIdentity(route_id, manifest.scope_hash, manifest.version))
    raw = json.dumps(payload, separators=(",", ":"))
    digest = hashlib.sha256(raw.encode()).hexdigest()
    event_time, event_status = route.parse_source_time(payload)
    context = dict(source_dataset_id=route_id, route_id=route_id, manifest_version=manifest.version,
                   incident_id=None, window=work.source_window, scope_hash=manifest.scope_hash)
    row = replace(landing(), source_dataset_id=route_id, route_id=route_id, raw_payload=payload,
                  source_event_time=event_time, source_event_time_status=event_status,
                  manifest_version=manifest.version, scope_hash=manifest.scope_hash,
                  scope_version=manifest.scope_version, scope_kind=manifest.scope_kind,
                  payload_hash=digest, landing_key=build_landing_key(**context, payload_hash=digest),
                  context_hash=build_context_hash(**context))
    sql = Sql()
    sql.runs = [{**asdict(row), "status": "running", "ended_at": None, "rows_landed": 1,
                 "rows_skipped_duplicate": 0, "raw_manifest": raw_manifest_for(work, native_ids, all_reference)}]
    sql.raw = [asdict(row)]
    return sql, work, row


@pytest.mark.parametrize("route_id,payload", [("41000002", RESOURCE_PAYLOAD), ("41000008", THRESHOLDS),
                                             ("41000013", INTERVAL_PAYLOAD)])
def test_receipt_recovery_applies_resource_table_and_interval_source_kinds(route_id, payload):
    sql, work, row = route_fixture(route_id, payload)
    writer = LiveRawReceiptWriter(sql, work, "run")
    land_batch(writer, [row])
    writer.verify_complete()
    succeed(sql, 1)
    verify_raw_receipt(sql, work, writer.receipt)
    if route_id == "41000008":
        assert row.source_event_time is None
        assert row.source_event_time_status == "not_applicable"
    else:
        assert row.source_event_time < WINDOW.start


@pytest.mark.parametrize("route_id,payload", [("41000002", RESOURCE_PAYLOAD), ("41000008", THRESHOLDS),
                                             ("41000013", INTERVAL_PAYLOAD)])
def test_source_kind_timestamp_mismatch_fails_before_receipt_publication(route_id, payload):
    sql, work, row = route_fixture(route_id, payload)
    altered = replace(row, source_event_time=START, source_event_time_status="parsed")
    sql.raw = [asdict(altered)]
    writer = LiveRawReceiptWriter(sql, work, "run")
    with pytest.raises(ValueError):
        land_batch(writer, [altered])
        writer.verify_complete()


@pytest.mark.parametrize("route_id,payload,end_field", [("41000002", RESOURCE_PAYLOAD, "valid_to"),
                                                       ("41000013", INTERVAL_PAYLOAD, "_c_valid_to")])
def test_nonoverlapping_resource_or_interval_is_not_a_valid_current_export(route_id, payload, end_field):
    sql, work, row = route_fixture(route_id, {**payload, end_field: "2026-11-18T12:00:00Z"})
    writer = LiveRawReceiptWriter(sql, work, "run")
    with pytest.raises(ValueError):
        land_batch(writer, [row])
        writer.verify_complete()


def test_projected_route_policy_cannot_be_replaced_by_ledger_approved_fields():
    sql, work, row = route_fixture("41000002", RESOURCE_PAYLOAD)
    sql.runs[0]["raw_manifest"]["approved_fields"].append("secret_field")
    writer = LiveRawReceiptWriter(sql, work, "run")
    land_batch(writer, [row])
    with pytest.raises(ValueError):
        writer.verify_complete()


@pytest.mark.parametrize("route_id,payload", [("41000002", RESOURCE_PAYLOAD), ("41000008", THRESHOLDS),
                                             ("41000013", INTERVAL_PAYLOAD)])
def test_recovery_revalidates_source_time_even_when_receipt_hash_was_recomputed(route_id, payload):
    from observe_ingest.live_landing import ROW_FIELDS, _row_set_hash

    sql, work, row = route_fixture(route_id, payload)
    writer = LiveRawReceiptWriter(sql, work, "run")
    land_batch(writer, [row])
    writer.verify_complete()
    succeed(sql, 1)
    sql.raw[0]["source_event_time"] = START
    sql.raw[0]["source_event_time_status"] = "parsed"
    stable = {field: sql.raw[0][field] for field in ROW_FIELDS}
    for key, value in stable.items():
        if isinstance(value, datetime):
            stable[key] = value.isoformat(timespec="microseconds")
    stable["source_event_key"] = None
    changed_hash = _row_set_hash({row.landing_key: stable})
    sql.receipts[0]["row_set_hash"] = changed_hash
    receipt = replace(writer.receipt, row_set_hash=changed_hash)
    with pytest.raises(ValueError, match="landed source timestamp"):
        verify_raw_receipt(sql, work, receipt)


@pytest.mark.parametrize("end_value", [None, "9223372036854775807"])
def test_resource_open_ended_validity_remains_valid_before_bucket_start(end_value):
    sql, work, row = route_fixture("41000002", {**RESOURCE_PAYLOAD, "valid_to": end_value})
    writer = LiveRawReceiptWriter(sql, work, "run")
    land_batch(writer, [row])
    writer.verify_complete()
    succeed(sql, 1)
    verify_raw_receipt(sql, work, writer.receipt)
