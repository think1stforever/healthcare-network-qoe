from __future__ import annotations

import hashlib
import json
import re
from collections import Counter, defaultdict
from contextlib import contextmanager
from dataclasses import asdict, replace
from datetime import datetime, timezone

import pytest

from observe_ingest import live_landing
from observe_ingest.live_routes import source_event_key as route_source_event_key
from observe_ingest.native_raw_proof import ALGORITHM, digest_expected_members
from tests.test_native_writer import NativeSql
from tests.unit.test_live_landing import WORK, landing
from tests.unit.test_live_notebook import NativeIngestionSql, prom_config, valid_config

STAGE = "COMPACT_STAGE"


class CompactNativeSql(NativeSql):
    def __init__(self):
        super().__init__()
        self.stage_rows = []
        self.member_insert_calls = []
        self.fail_member_insert = False
        self.drop_member_rows = False
        self.stage_count_override = None

    @staticmethod
    def _qualified(sql):
        return re.sub(r"(?<![A-Za-z0-9_.])STG_OBSERVE\.",
                      "HEALTH_OPS_DB.STG_OBSERVE.", sql)

    def execute(self, sql, params):
        sql = self._qualified(sql)
        if "INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_MEMBER" in sql and "COMPACT_STAGE" in sql:
            self.member_insert_calls.append((sql, params))
            self.calls.append((sql, params))
            if self.fail_member_insert:
                raise RuntimeError("compact member handoff failed")
            selected = {}
            for row in self.stage_rows:
                selected.setdefault(row["landing_key"], row)
            if not self.drop_member_rows:
                self.members.extend({
                    "ingest_run_id": row["run_id"],
                    "landing_key": row["landing_key"],
                    "payload_hash": row["payload_hash"],
                    "source_event_key": row["source_event_key"],
                    "source_payload_json": row["source_payload_json"],
                } for row in selected.values())
            return len(selected)
        return super().execute(sql, params)

    @contextmanager
    def iter_rows(self, sql, params):
        sql = self._qualified(sql)
        if f"FROM HEALTH_OPS_DB.STG_OBSERVE.{STAGE}" in sql:
            self.calls.append((sql, params))
            yield iter(self.stage_rows)
            return
        with super().iter_rows(sql, params) as rows:
            yield rows

    def fetch_all(self, sql, params):
        qualified = self._qualified(sql)
        if "SELECT COUNT(*) AS STAGED_ROW_COUNT FROM HEALTH_OPS_DB.STG_OBSERVE.COMPACT_STAGE" in qualified.upper():
            self.calls.append((qualified, params))
            count = len(self.stage_rows) if self.stage_count_override is None else self.stage_count_override
            return [{"staged_row_count": count}]
        if "WITH native_members AS" not in sql:
            return super().fetch_all(sql, params)
        self.calls.append((sql, params))
        members = [row for row in self.members if row["ingest_run_id"] == params["ingest_run_id"]]
        counts = Counter(row["landing_key"] for row in members)
        expected = {}
        source_payloads = defaultdict(set)
        for member in members:
            landing_row = next(
                row for row in self.raw
                if row["landing_key"] == member["landing_key"]
                and row["payload_hash"] == member["payload_hash"]
            )
            expected[member["landing_key"]] = {
                **{field: landing_row[field] for field in live_landing.ROW_FIELDS},
                "source_event_key": member["source_event_key"],
            }
            key = member["source_event_key"]
            if key is not None:
                source_payloads[key].add(member["payload_hash"])
        conflicts = sum(len(hashes) > 1 for hashes in source_payloads.values())
        return [{
            "proof_algorithm": ALGORITHM,
            "row_count": len(members),
            "proof_hash": digest_expected_members(expected),
            "duplicate_key_count": sum(count > 1 for count in counts.values()),
            "bad_payload_count": 0,
            "source_key_conflict_count": conflicts,
        }]


class CompactLiveIngestionSql(NativeIngestionSql):
    @staticmethod
    def _utc_timestamp(value):
        if value is None:
            return None
        result = datetime.fromisoformat(value)
        return result.replace(tzinfo=timezone.utc) if result.tzinfo is None else result.astimezone(timezone.utc)

    def execute(self, sql, params):
        if "batch_json" in params:
            batch = json.loads(params["batch_json"])
            if isinstance(batch, dict) and "context" in batch and "rows" in batch:
                self.calls.append((sql, params))
                context = batch["context"]
                for compact_row in batch["rows"]:
                    row = dict(context)
                    row.update(compact_row)
                    row["source_event_time"] = self._utc_timestamp(row["source_event_time"])
                    row["retrieval_time"] = self._utc_timestamp(row["retrieval_time"])
                    row["request_window_start"] = self._utc_timestamp(row["request_window_start"])
                    row["request_window_end"] = self._utc_timestamp(row["request_window_end"])
                    row["cursor"] = row.pop("page_cursor")
                    row["raw_payload"] = json.loads(row["source_payload_json"])
                    row["batch_sequence"] = params["batch_sequence"]
                    self.stage.append(row)
                return len(batch["rows"])
        if (sql.startswith("INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_MEMBER")
                and "ROW_NUMBER() OVER (PARTITION BY landing_key" in sql):
            self.calls.append((sql, params))
            members = {}
            for row in self.stage:
                members.setdefault(row["landing_key"], row)
            self.receipt_sql.members.extend({
                "ingest_run_id": row["run_id"],
                "landing_key": row["landing_key"],
                "payload_hash": row["payload_hash"],
                "source_event_key": row["source_event_key"],
                "source_payload_json": row["source_payload_json"],
            } for row in members.values())
            return len(members)
        return super().execute(sql, params)

    def fetch_all(self, sql, params):
        if sql.startswith("SELECT COUNT(*) AS staged_row_count FROM HEALTH_OPS_DB.STG_OBSERVE."):
            self.calls.append((sql, params))
            return [{"staged_row_count": len(self.stage)}]
        return super().fetch_all(sql, params)


def compact_config(raw=None):
    from observe_ingest.live_notebook import parse_live_config

    value = prom_config() if raw is None else raw
    value.update(proof_algorithm=ALGORITHM, compact_event=True)
    return parse_live_config(json.dumps(value))


def compact_writer(sql=None, *, source_event_key=route_source_event_key):
    sql = sql or CompactNativeSql()
    sql.runs[0]["raw_manifest"]["run_metadata"]["raw_receipt_algorithm"] = ALGORITHM
    return sql, live_landing.LiveRawReceiptWriter(
        sql, WORK, "run", native_proof=True, source_event_key=source_event_key, compact_event=True,
    )


def source_line(row):
    return json.dumps(row.raw_payload, separators=(",", ":"))


def add_stage_row(sql, row, line, key, ordinal):
    sql.stage_rows.append({
        **{field: getattr(row, field) for field in live_landing.ROW_FIELDS},
        "run_id": row.run_id,
        "raw_payload": row.raw_payload,
        "source_payload_json": line,
        "source_event_key": key,
        "source_ordinal": ordinal,
        "batch_sequence": ordinal,
        "page_index": row.page_index,
        "page_cursor": row.cursor,
        "retrieval_time": row.retrieval_time,
    })


def observe_and_land(writer, sql, row, ordinal):
    line = source_line(row)
    key = writer.observe_source_line(row, line)
    writer.batch_landed([row])
    add_stage_row(sql, row, line, key, ordinal)
    return key


def test_live_config_compact_event_is_strict_opt_in_and_cohort_replace_keeps_it():
    from dataclasses import replace as dataclass_replace

    from observe_ingest.live_cursor_pages import PaginatedSourcePolicy
    from observe_ingest.live_notebook import parse_live_config
    from observe_ingest.live_routes import build_live_manifest, get_live_route

    default_raw = prom_config()
    default = parse_live_config(json.dumps(default_raw))
    assert default.compact_event is False

    enabled = compact_config()
    assert enabled.compact_event is True
    assert enabled.route_id == "41000001"
    assert enabled.proof_algorithm == ALGORITHM
    child = dataclass_replace(
        enabled, native_ids=("logical-two",),
        manifest=build_live_manifest(get_live_route(enabled.route_id), ("logical-two",)),
    )
    assert child.compact_event is True

    for invalid in ("true", 1, None):
        raw = prom_config()
        raw.update(proof_algorithm=ALGORITHM, compact_event=invalid)
        with pytest.raises(ValueError, match="boolean"):
            parse_live_config(json.dumps(raw))

    raw = prom_config()
    raw["compact_event"] = True
    with pytest.raises(ValueError, match="native"):
        parse_live_config(json.dumps(raw))

    raw = valid_config()
    raw.update(proof_algorithm=ALGORITHM, compact_event=True)
    with pytest.raises(ValueError, match="compact event"):
        parse_live_config(json.dumps(raw))

    raw = prom_config()
    raw.update(proof_algorithm=ALGORITHM, pagination={
        "row_count": 1, "page_size": 1, "deadline_seconds": 1, "max_http_requests": 1,
    })
    with pytest.raises(ValueError):
        parse_live_config(json.dumps(raw))

    with pytest.raises(ValueError, match="compact event"):
        dataclass_replace(
            enabled,
            pagination=PaginatedSourcePolicy(row_count=1, page_size=1, deadline_seconds=1,
                                             max_http_requests=1),
        )


def test_compact_source_expectations_precede_stage_and_single_handoff_covers_many_batches():
    sql, writer = compact_writer()
    first, conflict = landing(1), landing(2)
    sql.raw = [asdict(first), asdict(conflict)]

    first_key = observe_and_land(writer, sql, first, 0)
    second_key = observe_and_land(writer, sql, conflict, 1)
    assert first_key == second_key
    assert len(writer.input_digests) == 2
    assert set(writer.expected) == {first.landing_key, conflict.landing_key}
    assert not sql.members
    assert not sql.member_insert_calls
    assert writer.export_row_count == writer.observed_row_count == 2

    writer.stage_complete(STAGE)
    assert len(sql.member_insert_calls) == 1
    insert, params = sql.member_insert_calls[0]
    assert params == {}
    assert "FROM HEALTH_OPS_DB.STG_OBSERVE.COMPACT_STAGE" in insert
    assert "QUALIFY ROW_NUMBER() OVER (PARTITION BY landing_key ORDER BY source_ordinal" in insert
    writer.verify_complete()
    assert writer.receipt.row_count == 2
    assert writer.receipt.status == "complete"
    assert sql.receipts[0]["source_key_conflict_count"] == 1


def test_compact_duplicate_occurrences_across_batches_create_one_member_row():
    sql, writer = compact_writer()
    row = landing(1)
    sql.raw = [asdict(row)]
    first_key = observe_and_land(writer, sql, row, 0)
    second_key = observe_and_land(writer, sql, row, 1)
    assert first_key == second_key
    assert len(writer.input_digests) == len(writer.expected) == 1
    assert writer.export_row_count == writer.observed_row_count == 2
    assert not sql.members

    writer.stage_complete(STAGE)
    assert len(sql.member_insert_calls) == 1
    assert len(sql.members) == 1
    writer.verify_complete()
    assert writer.receipt.row_count == 1
    assert sql.receipts[0]["export_row_count"] == 2
    assert sql.receipts[0]["duplicate_count"] == 1


def test_compact_source_key_is_retained_from_observation_without_recomputation():
    sql = CompactNativeSql()
    calls = []
    row = landing(1)
    sql.raw = [asdict(row)]

    def changing_key(value):
        calls.append(value)
        return ("a" if len(calls) == 1 else "b") * 64

    sql, writer = compact_writer(sql, source_event_key=changing_key)
    original = source_line(row)
    source_key = writer.observe_source_line(row, original)
    writer.batch_landed([row])
    add_stage_row(sql, row, original, source_key, 0)
    assert source_key == "a" * 64
    assert len(calls) == 1
    assert writer.expected[row.landing_key]["source_event_key"] == source_key

    writer.stage_complete(STAGE)
    writer.verify_complete()
    assert len(calls) == 1
    assert sql.members[0]["source_event_key"] == source_key


def test_compact_writer_rejects_conflicting_bytes_context_payload_and_observed_key():
    sql, writer = compact_writer()
    row = landing(1)
    sql.raw = [asdict(row)]
    original = source_line(row)
    writer.observe_source_line(row, original)

    with pytest.raises(ValueError):
        writer.observe_source_line(row, " " + original)
    with pytest.raises(ValueError, match="context"):
        writer.batch_landed([replace(row, context_hash="f" * 64)])
    changed_payload = {**row.raw_payload, "value": 2}
    with pytest.raises(ValueError, match="payload"):
        writer.batch_landed([replace(row, raw_payload=changed_payload)])

    sql2 = CompactNativeSql()
    sql2.runs[0]["raw_manifest"]["run_metadata"]["raw_receipt_algorithm"] = ALGORITHM
    key_calls = iter(("a" * 64, "b" * 64))
    writer2 = live_landing.LiveRawReceiptWriter(
        sql2, WORK, "run", native_proof=True, compact_event=True,
        source_event_key=lambda _: next(key_calls),
    )
    writer2.observe_source_line(row, original)
    with pytest.raises(ValueError, match="event key"):
        writer2.observe_source_line(row, original)


def test_compact_stage_handoff_is_required_and_sql_failure_blocks_verification():
    sql, writer = compact_writer()
    row = landing(1)
    sql.raw = [asdict(row)]
    observe_and_land(writer, sql, row, 0)
    sql.fail_member_insert = True

    with pytest.raises(RuntimeError, match="handoff"):
        writer.stage_complete(STAGE)
    with pytest.raises(ValueError, match="handoff"):
        writer.verify_complete()
    assert not sql.receipts

    sql2, writer2 = compact_writer()
    row2 = landing(1)
    sql2.raw = [asdict(row2)]
    observe_and_land(writer2, sql2, row2, 0)
    with pytest.raises(ValueError, match="handoff"):
        writer2.verify_complete()
    assert not sql2.receipts


def test_live_opt_in_materializer_wires_writer_callback_after_merge(monkeypatch):
    from observe_ingest import live_notebook

    raw = prom_config()
    raw.update(
        proof_algorithm=ALGORITHM, compact_event=True,
        max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0,
    )
    config = compact_config(raw)
    start = config.bootstrap_start
    payload = {
        "timestamp": "1794960060000000001", "metric": "native_metric", "value": "0.125", "meta": {},
        "labels": {"logical_id": "logical-1", "instance": "approved-raw-only", "interface": "one"},
    }
    line = json.dumps(payload, separators=(",", ":"))
    config_ref = config
    sql = CompactLiveIngestionSql()
    original_materialize = live_notebook.materialize_partitioned
    materializer_names = []

    def observing_materializer(client, executor, route_config, work, materialize, operation=None):
        return original_materialize(
            client, executor, route_config, work,
            lambda raw_client, child_config, child_work, metadata: (
                materializer_names.append(child_config.compact_event)
                or materialize(raw_client, child_config, child_work, metadata)
            ),
            operation,
        )

    monkeypatch.setattr(live_notebook, "materialize_partitioned", observing_materializer)
    result = live_notebook.run_live_mode(
        client=type("Client", (), {
            "query_live_cohort": lambda self, dataset_id, window, manifest: iter([(0, None, [line])]),
        })(),
        sql_executor=sql,
        config=config_ref,
        now=start.replace(minute=10),
    )
    assert result.outcomes[0].status == "complete", result.outcomes[0]
    assert result.frontier_after == start.replace(minute=5)
    assert materializer_names == [True]
    assert len(sql.receipt_sql.members) == 1
    assert len(sql.receipt_sql.receipts) == 2
    assert sql.receipt_sql.members[0]["source_event_key"] == route_source_event_key(
        type("Row", (), {"source_dataset_id": config.route_id, "raw_payload": payload})(),
    )
    assert any("ROW_NUMBER() OVER (PARTITION BY landing_key ORDER BY source_ordinal" in query
               for query, _ in sql.calls)
    assert any("SELECT COUNT(*) AS staged_row_count" in query for query, _ in sql.calls)
    merge_index = next(i for i, (query, _) in enumerate(sql.calls) if query.startswith("MERGE INTO"))
    member_index = next(i for i, (query, _) in enumerate(sql.calls)
                        if query.startswith("INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_MEMBER"))
    drop_index = next(i for i, (query, _) in enumerate(sql.calls) if query.startswith("DROP TABLE IF EXISTS"))
    assert merge_index < member_index < drop_index


def test_live_opt_in_duplicate_across_compact_byte_flush_preserves_source_line_and_proof(monkeypatch):
    from observe_ingest import live_landing, live_notebook

    raw = prom_config()
    raw.update(
        proof_algorithm=ALGORITHM, compact_event=True,
        max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0,
    )
    config = compact_config(raw)
    start = config.bootstrap_start
    payload = {
        "timestamp": "1794960060000000001", "metric": "native_metric", "value": "0.125",
        "labels": {"logical_id": "logical-1", "instance": "approved-raw-only", "interface": "one"},
        "meta": {"large": "x" * 2_200_000},
    }
    line = json.dumps(payload, separators=(",", ":"))
    assert len(line.encode("utf-8")) < 4 * 1024 * 1024
    assert 2 * len(line.encode("utf-8")) > 4 * 1024 * 1024
    events = []

    class TrackingCompactWriter(live_landing.LiveRawReceiptWriter):
        def observe_source_line(self, row, source_line):
            pending_before = row.landing_key in self.source_lines
            source_key = super().observe_source_line(row, source_line)
            events.append(("observe", self.observed_row_count, row.landing_key, pending_before,
                           row.landing_key in self.source_lines))
            return source_key

        def batch_landed(self, rows):
            keys = tuple(row.landing_key for row in rows)
            super().batch_landed(rows)
            events.append(("batch", self.export_row_count, keys,
                           tuple(key in self.source_lines for key in keys)))

    monkeypatch.setattr(live_landing, "LiveRawReceiptWriter", TrackingCompactWriter)
    sql = CompactLiveIngestionSql()
    client = type("Client", (), {
        "query_live_cohort": lambda self, dataset_id, window, manifest: iter([(0, None, [line, line])]),
    })()

    result = live_notebook.run_live_mode(
        client=client,
        sql_executor=sql,
        config=config,
        now=start.replace(minute=10),
    )

    assert result.outcomes[0].status == "complete", result.outcomes[0]
    assert result.frontier_after == start.replace(minute=5)
    assert [event[0] for event in events] == ["observe", "batch", "observe", "batch"]
    first_observe, first_batch, second_observe, second_batch = events
    assert first_observe[1] == 1 and not first_observe[3] and first_observe[4]
    assert first_batch[1] == 1 and first_batch[2] == (first_observe[2],)
    assert first_batch[3] == (False,)
    assert second_observe[1] == 2 and second_observe[2] == first_observe[2]
    assert not second_observe[3] and second_observe[4]
    assert second_batch[1] == 2 and second_batch[2] == (first_observe[2],)
    assert second_batch[3] == (False,)

    compact_batches = [params["batch_json"] for _, params in sql.calls if "batch_json" in params]
    assert len(compact_batches) == 2
    bind_sizes = [len(batch.encode("utf-8")) for batch in compact_batches]
    assert all(size <= 4 * 1024 * 1024 for size in bind_sizes)
    assert sum(bind_sizes) > 4 * 1024 * 1024
    member_inserts = [query for query, _ in sql.calls
                      if query.startswith("INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_MEMBER")
                      and "ROW_NUMBER() OVER (PARTITION BY landing_key" in query]
    assert len(member_inserts) == 1
    members = sql.receipt_sql.members
    assert len(members) == 1
    assert members[0]["source_payload_json"] == line
    assert hashlib.sha256(members[0]["source_payload_json"].encode()).hexdigest() == members[0]["payload_hash"]
    assert members[0]["source_event_key"] == route_source_event_key(
        type("Row", (), {"source_dataset_id": config.route_id, "raw_payload": payload})(),
    )
    receipts = [row for row in sql.receipt_sql.receipts if row.get("export_row_count") == 2]
    assert receipts
    assert all(row["row_count"] == 1 and row["duplicate_count"] == 1 for row in receipts)
    batch_sequences = [params["batch_sequence"] for query, params in sql.calls if "batch_json" in params]
    assert batch_sequences == [0, 1]
    merge_index = next(i for i, (query, _) in enumerate(sql.calls) if query.startswith("MERGE INTO"))
    member_index = next(i for i, (query, _) in enumerate(sql.calls)
                        if query.startswith("INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_MEMBER")
                        and "ROW_NUMBER() OVER (PARTITION BY landing_key" in query)
    drop_index = next(i for i, (query, _) in enumerate(sql.calls) if query.startswith("DROP TABLE IF EXISTS"))
    assert merge_index < member_index < drop_index


def test_compact_empty_export_checks_stage_count_and_skips_member_insert():
    sql, writer = compact_writer()
    writer.batch_landed([])
    writer.stage_complete(STAGE)
    writer.verify_complete()
    assert writer.receipt.status == "empty_complete"
    assert writer.receipt.row_count == 0
    assert len([query for query, _ in sql.calls if "SELECT COUNT(*) AS staged_row_count" in query]) == 1
    assert not sql.member_insert_calls


def test_compact_stage_occurrence_count_and_full_persisted_member_proof_reject_corruption():
    sql, writer = compact_writer()
    row = landing(1)
    sql.raw = [asdict(row)]
    observe_and_land(writer, sql, row, 0)
    sql.stage_count_override = 0
    with pytest.raises(ValueError, match="occurrence count"):
        writer.stage_complete(STAGE)
    assert not sql.member_insert_calls

    sql2, writer2 = compact_writer()
    row2 = landing(1)
    sql2.raw = [asdict(row2)]
    observe_and_land(writer2, sql2, row2, 0)
    sql2.drop_member_rows = True
    writer2.stage_complete(STAGE)
    with pytest.raises(ValueError):
        writer2.verify_complete()
    assert not sql2.receipts


@pytest.mark.parametrize("corruption", ["missing_member", "duplicate_member"])
def test_compact_native_full_proof_rejects_missing_or_duplicate_persisted_members(corruption):
    sql, writer = compact_writer()
    row = landing(1)
    sql.raw = [asdict(row)]
    observe_and_land(writer, sql, row, 0)
    writer.stage_complete(STAGE)
    if corruption == "missing_member":
        sql.members.clear()
    else:
        sql.members.append(dict(sql.members[0]))
    with pytest.raises(ValueError):
        writer.verify_complete()
    assert not sql.receipts
