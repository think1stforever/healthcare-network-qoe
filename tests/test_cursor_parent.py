import hashlib
import json
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from observe_ingest.live_landing import read_current_raw_membership, verify_raw_receipt
from observe_ingest.live_notebook import parse_live_config, run_live_mode
from observe_ingest.live_partitions import _metadata
from observe_ingest.live_routes import get_live_route
from observe_ingest.live_runtime import MaterializationReceipt
from observe_ingest.paginated_export import CursorPageMetadata, build_paginated_request
from tests.unit.test_live_notebook import NativeIngestionSql, route_config, synthetic_native_payload

ORIGIN = "https://000000000000.observeinc.com"
START = datetime(2026, 11, 18, tzinfo=timezone.utc)
NOW = START + timedelta(minutes=10)
KIND = "cursor_paged_raw_export_v1"
ALGORITHM = "ordered_cursor_child_receipts_sha256_v1"
NATIVE = "native_member_digest_v1"


def config_for(route_id="41000008", **changes):
    raw = route_config(route_id)
    raw.update(max_catchup_buckets=1, repair_horizon_seconds=0, max_repair_buckets=0,
               proof_algorithm=NATIVE,
               pagination={"row_count": 7, "page_size": 2,
                           "deadline_seconds": 120, "max_http_requests": 20})
    raw.update(changes)
    return parse_live_config(json.dumps(raw))


def payload(name, *, route_id="41000008", value="1"):
    row = synthetic_native_payload(get_live_route(route_id), START)
    row.update(MetricName=name, Voice_Critical=value)
    return row


class CursorClient:
    _configured_base_url = ORIGIN
    _read_timeout = 35.0

    def __init__(self, rows):
        self.rows = deepcopy(rows)
        self.calls = []
        self.pages = []

    def query_dataset(self, dataset_id, window, opal="", *, manifest=None, **options):
        assert options == {"paginated": True, "row_count": 7, "page_size": 2,
                           "deadline_seconds": 120, "max_http_requests": 20}
        assert opal == "filter true"
        assert manifest.route_id == dataset_id
        assert manifest.approved_filter == opal
        self.calls.append((dataset_id, window, opal, manifest.scope_hash))
        _, _, query_hash = build_paginated_request(ORIGIN, dataset_id, window, opal, options["row_count"])
        lines = [json.dumps(row, separators=(",", ":")) for row in self.rows]
        total = len(lines)
        cumulative = hashlib.sha256()
        for page_index, offset in enumerate(range(0, max(total, 1), options["page_size"])):
            page = lines[offset:offset + options["page_size"]]
            body = b"".join(line.encode() + b"\n" for line in page)
            cumulative.update(body)
            observed = offset + len(page)
            metadata = CursorPageMetadata(
                version="observe-cursor-page-v1", cursor_sha256=hashlib.sha256(b"fixed-cursor").hexdigest(),
                query_scope_sha256=query_hash, page_index=page_index, offset=offset, row_count=len(page),
                next_offset=observed if observed < total else None, total_rows=total, observed_rows=observed,
                complete=observed == total, body_sha256=hashlib.sha256(body).hexdigest(),
                cumulative_payload_sha256=cumulative.hexdigest(), independent_source_count=None,
                source_row_cap=options["row_count"], requested_page_size=options["page_size"],
                http_request_count=page_index + 2,
            )
            cursor = metadata.to_cursor()
            self.pages.append(json.loads(cursor))
            yield page_index, cursor, page


class CursorSql(NativeIngestionSql):
    def __init__(self):
        super().__init__()
        self.receipt_sql.attempts = []
        self.transaction = None
        self.clock = 0
        self.fail_frontier_once = False
        self.fail_parent_receipt = False

    def execute(self, query, values):
        command = query.strip().upper()
        if command in {"BEGIN", "BEGIN TRANSACTION"}:
            assert self.transaction is None
            self.calls.append((query, dict(values)))
            self.transaction = deepcopy((self.progress, self.stage, self.receipt_sql.raw,
                                         self.receipt_sql.members, self.receipt_sql.receipts,
                                         self.receipt_sql.runs, self.receipt_sql.attempts))
            return 1
        if command == "COMMIT":
            assert self.transaction is not None
            self.calls.append((query, dict(values)))
            self.transaction = None
            return 1
        if command == "ROLLBACK":
            assert self.transaction is not None
            self.calls.append((query, dict(values)))
            (self.progress, self.stage, self.receipt_sql.raw, self.receipt_sql.members,
             self.receipt_sql.receipts, self.receipt_sql.runs,
             self.receipt_sql.attempts) = self.transaction
            self.transaction = None
            return 1
        if "frontier_before" in values and self.fail_frontier_once:
            self.fail_frontier_once = False
            raise RuntimeError("injected progress publication failure")
        if (self.fail_parent_receipt and "INSERT INTO" in query and "QOE_LIVE_RAW_RECEIPT" in query
                and any(run["run_id"] == values["ingest_run_id"] and "cursor_children" in _metadata(run)
                        for run in self.receipt_sql.runs)):
            raise RuntimeError("injected parent receipt failure")
        if query.startswith("INSERT INTO HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_ATTEMPT"):
            self.calls.append((query, dict(values)))
            row = dict(values)
            row.update(status="failed" if "'failed'" in query else "started",
                       bucket_start_utc=values["bucket_start"],
                       bucket_end_utc=values["bucket_end"], source_start_utc=values["source_start"],
                       source_end_utc=values["source_end"], source_request_started_at_utc=None)
            self.receipt_sql.attempts.append(row)
            return 1
        if query.startswith("UPDATE HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_ATTEMPT") and "SET status = %(status)s" in query:
            self.calls.append((query, dict(values)))
            target_id = values.get("reused_attempt_id", values["attempt_id"])
            row = next(row for row in self.receipt_sql.attempts if row["attempt_id"] == target_id)
            assert row["status"] in {"started", "failed"}
            self.clock += 1
            updates = {
                key: value
                for key, value in values.items()
                if key in {"status", "ingest_run_id", "row_count", "row_set_hash"}
            }
            row.update(updates, completed_at_utc=NOW + timedelta(seconds=self.clock))
            return 1
        return super().execute(query, values)

    def fetch_all(self, query, values):
        if "child_run_ids_json" in values:
            self.calls.append((query, dict(values)))
            ids = json.loads(values["child_run_ids_json"])
            assert isinstance(ids, list) and ids and len(ids) == len(set(ids))
            assert all(isinstance(value, str) and value for value in ids)
            members = [row for row in self.receipt_sql.members if row["ingest_run_id"] in ids]
            keys = {row["landing_key"] for row in members}
            identities = {}
            overlaps = {}
            for row in members:
                identities.setdefault(row["source_event_key"], set()).add(row["payload_hash"])
                overlaps.setdefault(row["landing_key"], set()).add((row["payload_hash"], row["source_event_key"],
                                                                  row["source_payload_json"]))
            return [{"membership_row_count": len(keys),
                     "source_key_conflict_count": sum(key is not None and len(hashes) > 1
                                                      for key, hashes in identities.items()),
                     "bad_overlap_count": sum(len(proofs) > 1 for proofs in overlaps.values())}]
        result = super().fetch_all(query, values)
        if "WITH native_members AS" in query:
            identities = {}
            for row in self.receipt_sql.members:
                if row["ingest_run_id"] == values["ingest_run_id"]:
                    identities.setdefault(row["source_event_key"], set()).add(row["payload_hash"])
            result[0]["source_key_conflict_count"] = sum(key is not None and len(hashes) > 1
                                                        for key, hashes in identities.items())
        return result


def run_rows(rows, *, config=None, sql=None):
    config = config or config_for()
    sql = sql or CursorSql()
    client = CursorClient(rows)
    result = run_live_mode(client=client, sql_executor=sql, config=config, now=NOW)
    return sql, result, client, config


def parent_evidence(sql, result):
    work = result.outcomes[0].work
    attempts = [row for row in sql.receipt_sql.attempts if row["attempt_id"] == work.attempt_id]
    assert len(attempts) == 1
    run = next(run for run in sql.receipt_sql.runs if "cursor_children" in _metadata(run)
               and run["run_id"] == attempts[0].get("ingest_run_id", work.attempt_id))
    stored = next(row for row in sql.receipt_sql.receipts if row["ingest_run_id"] == run["run_id"])
    receipt = MaterializationReceipt(**{key: stored[key] for key in (
        "status", "ingest_run_id", "row_count", "row_set_hash")})
    return work, run, stored, receipt


@pytest.mark.parametrize("route_id", ["41000008", "41000013"])
def test_six_rows_three_pages_keep_one_all_reference_query_and_native_children(route_id):
    rows = [payload("metric-" + str(index), route_id=route_id) for index in range(6)]
    sql, result, client, config = run_rows(rows, config=config_for(route_id))
    assert config.pagination.row_count == 7
    assert config.pagination.page_size == 2
    assert result.outcomes[0].status == "complete"
    assert result.frontier_after == START + timedelta(minutes=5)
    assert len(client.calls) == 1
    work, parent, stored, receipt = parent_evidence(sql, result)
    assert client.calls == [(config.route_id, work.source_window, "filter true", config.manifest.scope_hash)]
    assert work.source_window == work.output_window
    metadata = _metadata(parent)
    assert metadata["partition_kind"] == KIND
    assert metadata["partition_hash_algorithm"] == ALGORITHM
    children = metadata["cursor_children"]
    assert len(children) == 3
    assert [child["page"] for child in children] == client.pages
    assert [page["offset"] for page in client.pages] == [0, 2, 4]
    assert [page["complete"] for page in client.pages] == [False, False, True]
    assert len({page["query_scope_sha256"] for page in client.pages}) == 1
    assert len({page["cursor_sha256"] for page in client.pages}) == 1
    for child in children:
        assert set(child) == {"page", "status", "ingest_run_id", "row_count", "row_set_hash",
                              "raw_receipt_algorithm", "export_row_count", "duplicate_count"}
        assert child["raw_receipt_algorithm"] == NATIVE
        assert child["status"] == "complete"
        assert child["row_count"] == child["export_row_count"] == 2
        assert child["duplicate_count"] == 0
        child_run = next(run for run in sql.receipt_sql.runs if run["run_id"] == child["ingest_run_id"])
        assert child_run["scope_hash"] == parent["scope_hash"] == config.manifest.scope_hash
        assert child_run["request_window_start"] == work.source_window.start
        assert child_run["request_window_end"] == work.source_window.end
        assert _metadata(child_run)["raw_receipt_algorithm"] == NATIVE
    assert receipt.row_count == stored["export_row_count"] == 6
    assert stored["duplicate_count"] == 0
    assert len(sql.receipt_sql.members) == len(sql.receipt_sql.raw) == 6
    assert all(member["ingest_run_id"] != parent["run_id"] for member in sql.receipt_sql.members)
    current = read_current_raw_membership(sql, work)
    assert current.receipt == receipt
    assert {row["raw_payload"]["MetricName"] for row in current.members} == {row["MetricName"] for row in rows}
    summary_calls = [(query, values) for query, values in sql.calls if "child_run_ids_json" in values]
    assert summary_calls
    assert all(json.loads(values["child_run_ids_json"]) == [child["ingest_run_id"] for child in children]
               for _, values in summary_calls)
    assert not any("QOE_FEATURE" in query or "QOE_NORMALIZED_METRIC" in query for query, _ in sql.calls)


def test_cross_page_duplicates_use_union_membership_but_count_every_occurrence():
    a, b, c = payload("a"), payload("b"), payload("c")
    sql, result, _, _ = run_rows([a, b, a, c, b, b])
    assert result.outcomes[0].status == "complete"
    work, parent, stored, receipt = parent_evidence(sql, result)
    assert receipt.row_count == 3
    assert stored["export_row_count"] == 6
    assert stored["duplicate_count"] == 3
    assert sum(child["row_count"] for child in _metadata(parent)["cursor_children"]) == 5
    assert parent["rows_landed"] == 3
    assert parent["rows_skipped_duplicate"] == 3
    current = read_current_raw_membership(sql, work)
    assert len(current.members) == len({row["landing_key"] for row in current.members}) == 3


def test_source_key_conflicts_are_global_not_summed_across_pages():
    a, b, c = [payload("same-source-key", value=str(index)) for index in (1, 2, 3)]
    sql, result, _, _ = run_rows([a, b, a, c])
    assert result.outcomes[0].status == "complete"
    _, parent, stored, receipt = parent_evidence(sql, result)
    children = _metadata(parent)["cursor_children"]
    child_ids = {child["ingest_run_id"] for child in children}
    assert sum(row["source_key_conflict_count"] for row in sql.receipt_sql.receipts
               if row["ingest_run_id"] in child_ids) == 2
    assert stored["source_key_conflict_count"] == 1
    assert receipt.row_count == 3
    assert stored["export_row_count"] == 4
    assert stored["duplicate_count"] == 1


@pytest.mark.parametrize("replacement", [[], [payload("corrected")]])
def test_empty_or_corrected_repair_supersedes_membership_without_union(replacement):
    config = config_for(repair_horizon_seconds=300, max_repair_buckets=1)
    sql, first, _, _ = run_rows([payload("old-a"), payload("old-b")], config=config)
    assert first.outcomes[0].status == "complete"
    work, _, _, original = parent_evidence(sql, first)
    repair_config = replace(config, max_catchup_buckets=0)
    client = CursorClient(replacement)
    second = run_live_mode(client=client, sql_executor=sql, config=repair_config, now=NOW)
    assert len(second.outcomes) == 1
    assert second.outcomes[0].work.kind == "repair"
    assert second.outcomes[0].status == ("complete" if replacement else "empty_complete")
    assert not second.outcomes[0].reused
    assert second.frontier_after == first.frontier_after
    current = read_current_raw_membership(sql, work)
    assert current.receipt.ingest_run_id != original.ingest_run_id
    assert current.receipt.row_count == len(replacement)
    assert {row["raw_payload"]["MetricName"] for row in current.members} == {row["MetricName"] for row in replacement}
    assert len(sql.receipt_sql.raw) == 2 + len(replacement)
    assert len(client.calls) == 1


def test_empty_cursor_is_explicit_empty_parent_and_current_membership():
    sql, result, client, _ = run_rows([])
    assert result.outcomes[0].status == "empty_complete"
    work, parent, stored, receipt = parent_evidence(sql, result)
    assert receipt.row_count == stored["export_row_count"] == stored["duplicate_count"] == 0
    assert len(_metadata(parent)["cursor_children"]) == 1
    assert client.pages[0]["row_count"] == client.pages[0]["total_rows"] == 0
    assert client.pages[0]["complete"] is True
    assert read_current_raw_membership(sql, work).members == ()
    assert not sql.receipt_sql.raw and not sql.receipt_sql.members


def test_complete_orphan_parent_is_verified_and_published_by_new_attempt_without_post():
    sql = CursorSql()
    sql.fail_frontier_once = True
    sql, first, client, config = run_rows([payload("a"), payload("b"), payload("c")], sql=sql)
    assert first.outcomes[0].status == "failed"
    assert first.frontier_after == START
    old_work, parent, stored, receipt = parent_evidence(sql, first)
    old_lineage = deepcopy((_metadata(parent), stored))
    assert parent["status"] == "success"
    assert read_current_raw_membership(sql, old_work) is None
    calls_before = len(client.calls)
    recovered = run_live_mode(client=client, sql_executor=sql, config=config, now=NOW)
    assert recovered.outcomes[0].status == "complete"
    assert recovered.outcomes[0].reused
    assert recovered.outcomes[0].work.attempt_id != old_work.attempt_id
    assert len(client.calls) == calls_before
    assert recovered.frontier_after == START + timedelta(minutes=5)
    latest = sql.receipt_sql.attempts[-1]
    assert latest["ingest_run_id"] == parent["run_id"] == receipt.ingest_run_id
    assert latest["attempt_id"] == stored["attempt_id"]
    assert (_metadata(parent), stored) == old_lineage
    current = read_current_raw_membership(sql, recovered.outcomes[0].work)
    assert current.receipt == receipt
    assert len(current.members) == 3


@pytest.mark.parametrize("corruption", ["query_hash", "page_offset", "cursor", "child_algorithm",
                                         "duplicate_child_id", "parent_hash", "payload"])
def test_tampered_orphan_cannot_be_recovered_or_advance_frontier(corruption):
    sql = CursorSql()
    sql.fail_frontier_once = True
    sql, first, client, config = run_rows([payload("a"), payload("b"), payload("c")], sql=sql)
    assert first.outcomes[0].status == "failed"
    _, parent, stored, _ = parent_evidence(sql, first)
    if corruption == "payload":
        sql.receipt_sql.raw[0]["raw_payload"]["Voice_Critical"] = "99"
    elif corruption == "parent_hash":
        stored["row_set_hash"] = "f" * 64
    else:
        document = json.loads(parent["raw_manifest"])
        child = document["run_metadata"]["cursor_children"][0]
        if corruption == "query_hash":
            child["page"]["query_scope_sha256"] = "f" * 64
        elif corruption == "page_offset":
            child["page"]["offset"] = 1
        elif corruption == "cursor":
            child["page"]["cursor_sha256"] = "f" * 64
        elif corruption == "duplicate_child_id":
            document["run_metadata"]["cursor_children"][1]["ingest_run_id"] = child["ingest_run_id"]
        else:
            child["raw_receipt_algorithm"] = "canonical_member_json_v1"
        parent["raw_manifest"] = json.dumps(document)
    count = len(client.calls)
    recovered = run_live_mode(client=client, sql_executor=sql, config=config, now=NOW)
    assert recovered.outcomes[0].status == "failed"
    assert recovered.frontier_after == START
    assert len(client.calls) == count
    assert not any(row["status"] in {"complete", "empty_complete"} for row in sql.receipt_sql.attempts)


def test_current_cursor_membership_revalidates_actual_rows_after_parent_verification(monkeypatch):
    from observe_ingest import live_landing

    sql, result, _, _ = run_rows([payload("a"), payload("b"), payload("c")])
    assert result.outcomes[0].status == "complete"
    work, _, _, receipt = parent_evidence(sql, result)
    verify_raw_receipt(sql, work, receipt)
    original = live_landing._read_members
    calls = []

    def mutate_actual_member_read(*args, **kwargs):
        calls.append(True)
        sql.receipt_sql.raw[0]["raw_payload"]["Voice_Critical"] = "99"
        return original(*args, **kwargs)

    monkeypatch.setattr(live_landing, "_read_members", mutate_actual_member_read)
    with pytest.raises(ValueError):
        read_current_raw_membership(sql, work)
    assert calls, "mutation must occur in actual membership read, not earlier parent verification"


def test_parent_receipt_transaction_failure_preserves_children_but_never_publishes_parent():
    sql = CursorSql()
    sql.fail_parent_receipt = True
    sql, result, _, _ = run_rows([payload("a"), payload("b"), payload("c")], sql=sql)
    assert result.outcomes[0].status == "failed"
    assert result.frontier_after == START
    assert sql.transaction is None
    assert not any("cursor_children" in _metadata(run) for run in sql.receipt_sql.runs)
    assert len(sql.receipt_sql.receipts) == 2
    assert all(run["status"] == "success" for run in sql.receipt_sql.runs)
    assert any(query == "ROLLBACK" for query, _ in sql.calls)
    assert read_current_raw_membership(sql, result.outcomes[0].work) is None


def test_real_cursor_transport_records_exact_pipeline_observer_sequence(monkeypatch):
    from observe_ingest.client import ObserveClient
    from observe_ingest.live_landing import LiveRawReceiptWriter

    rows = [payload("metric-" + str(index)) for index in range(6)]
    original_lines = [json.dumps(row, separators=(",", ":")) for row in rows]
    requests = []
    observed = []
    responses = []
    original = LiveRawReceiptWriter.observe_source_line

    def observe(self, row, line):
        observed.append((row.page_index, json.loads(row.cursor), line, row.scope_hash,
                         row.request_window_start, row.request_window_end, self.native_proof))
        return original(self, row, line)

    monkeypatch.setattr(LiveRawReceiptWriter, "observe_source_line", observe)

    class Response:
        def __init__(self, status, headers, lines):
            self.status_code, self.headers = status, headers
            self.body = b"".join(line.encode() + b"\n" for line in lines)
            self.closed = False
            responses.append(self)

        def iter_content(self, chunk_size):
            yield self.body

        def close(self):
            self.closed = True

    class Session:
        def post(self, url, **kwargs):
            requests.append(("POST", url, kwargs))
            return Response(202, {"X-Observe-Cursor-Id": "http-fixed-cursor",
                                  "X-Observe-Next-Page":
                                      "/v1/meta/export/query/page?cursorId=http-fixed-cursor&offset=0"}, [])

        def get(self, url, **kwargs):
            requests.append(("GET", url, kwargs))
            offset = kwargs["params"]["offset"]
            headers = {"Content-Type": "application/x-ndjson", "X-Observe-Total-Rows": "6"}
            if offset < 4:
                headers["X-Observe-Next-Page"] = (
                    "/v1/meta/export/query/page?cursorId=http-fixed-cursor&offset=" + str(offset + 2))
            return Response(200, headers, original_lines[offset:offset + 2])

    client = ObserveClient(session=Session(), sleep=lambda _: pytest.fail("unexpected retry"),
                           base_url=ORIGIN, customer_id="000000000000", token="mock-token",
                           row_count=7, read_timeout=35, max_window_split_depth=0)
    config = config_for()
    sql = CursorSql()
    result = run_live_mode(client=client, sql_executor=sql, config=config, now=NOW)
    assert result.outcomes[0].status == "complete"
    work, parent, _, _ = parent_evidence(sql, result)
    assert [method for method, _, _ in requests] == ["POST", "GET", "GET", "GET"]
    assert [kwargs["params"]["offset"] for method, _, kwargs in requests if method == "GET"] == [0, 2, 4]
    params, body, query_hash = build_paginated_request(ORIGIN, config.route_id, work.source_window, "filter true", 7)
    assert requests[0][2]["params"] == params
    assert requests[0][2]["json"] == body
    assert all(not kwargs["allow_redirects"] and kwargs["stream"] for _, _, kwargs in requests)
    assert all(response.closed for response in responses)
    assert [line for _, _, line, *_ in observed] == original_lines
    assert [index for index, *_ in observed] == [0, 0, 1, 1, 2, 2]
    children = _metadata(parent)["cursor_children"]
    for index, page, line, scope_hash, start, end, native in observed:
        assert page == children[index]["page"]
        assert page["query_scope_sha256"] == query_hash
        assert page["source_row_cap"] == 7
        assert page["requested_page_size"] == 2
        assert scope_hash == config.manifest.scope_hash
        assert (start, end) == (work.source_window.start, work.source_window.end)
        assert native is True
    assert [member["source_payload_json"] for member in sql.receipt_sql.members] == original_lines


class ChangedCursorClient(CursorClient):
    def __init__(self, rows, page_index, mutation):
        super().__init__(rows)
        self.changed_page = page_index
        self.mutation = mutation

    def query_dataset(self, dataset_id, window, opal="", **kwargs):
        for index, serialized, lines in super().query_dataset(dataset_id, window, opal, **kwargs):
            if index == self.changed_page:
                metadata = json.loads(serialized)
                metadata.update(self.mutation)
                if "source_row_cap" in self.mutation:
                    _, _, metadata["query_scope_sha256"] = build_paginated_request(
                        ORIGIN, dataset_id, window, opal, metadata["source_row_cap"])
                serialized = json.dumps(metadata, separators=(",", ":"))
            yield index, serialized, lines


@pytest.mark.parametrize("mutation", [{"source_row_cap": 8}, {"requested_page_size": 3},
                                      {"http_request_count": 21}])
def test_first_page_policy_mismatch_rejects_before_any_child_write(mutation):
    sql = CursorSql()
    config = config_for()
    client = ChangedCursorClient([payload("a")], 0, mutation)
    result = run_live_mode(client=client, sql_executor=sql, config=config, now=NOW)
    assert result.outcomes[0].status == "failed"
    assert result.frontier_after == START
    assert not sql.receipt_sql.runs
    assert not sql.receipt_sql.raw and not sql.receipt_sql.members and not sql.receipt_sql.receipts


@pytest.mark.parametrize("mutation", [{"offset": 3, "observed_rows": 5, "next_offset": 5},
                                      {"cursor_sha256": "f" * 64}, {"total_rows": 5}])
def test_changed_cursor_cover_stops_before_writing_next_child(mutation):
    sql = CursorSql()
    client = ChangedCursorClient([payload(str(index)) for index in range(6)], 1, mutation)
    result = run_live_mode(client=client, sql_executor=sql, config=config_for(), now=NOW)
    assert result.outcomes[0].status == "failed"
    assert result.frontier_after == START
    assert len(sql.receipt_sql.runs) == 1
    assert len(sql.receipt_sql.receipts) == 1
    assert len(sql.receipt_sql.raw) == len(sql.receipt_sql.members) == 2
    assert not any("cursor_children" in _metadata(run) for run in sql.receipt_sql.runs)


@pytest.mark.parametrize("origin", ["https://other.observeinc.com", ORIGIN + ":443"])
def test_unknown_cursor_origin_rejects_before_query_or_child_write(origin):
    sql = CursorSql()
    client = CursorClient([payload("a")])
    client._configured_base_url = origin
    result = run_live_mode(client=client, sql_executor=sql, config=config_for(), now=NOW)
    assert result.outcomes[0].status == "failed"
    assert result.frontier_after == START
    assert client.calls == []
    assert not sql.receipt_sql.runs and not sql.receipt_sql.receipts


def test_unsafe_native_source_token_never_falls_back_or_publishes_parent():
    unsafe = payload("a")
    unsafe["Voice_Fair"] = 1.25
    sql, result, client, _ = run_rows([unsafe])
    assert result.outcomes[0].status == "failed"
    assert result.frontier_after == START
    assert len(client.calls) == 1
    assert len(sql.receipt_sql.runs) == 1
    assert sql.receipt_sql.runs[0]["status"] == "failure"
    assert _metadata(sql.receipt_sql.runs[0])["raw_receipt_algorithm"] == NATIVE
    assert not sql.receipt_sql.raw and not sql.receipt_sql.members and not sql.receipt_sql.receipts


@pytest.mark.parametrize("wrong", ["dataset_id", "window", "opal", "manifest"])
def test_fixed_cursor_page_client_is_single_use_and_rejects_wrong_request(wrong):
    from observe_ingest.live_cursor_pages import FixedCursorPageClient
    from observe_ingest.types import Window

    config = config_for()
    window = Window(START, START + timedelta(minutes=5))
    client = CursorClient([payload("a")])
    _, cursor, lines = next(client.query_dataset(config.route_id, window, "filter true", manifest=config.manifest,
        paginated=True, row_count=7, page_size=2, deadline_seconds=120, max_http_requests=20))
    page = CursorPageMetadata(**json.loads(cursor))
    fixed = FixedCursorPageClient(config.route_id, window, config.manifest, page, lines)
    request = {"dataset_id": config.route_id, "window": window, "opal": "filter true", "manifest": config.manifest}
    changed = dict(request)
    changed[wrong] = {"dataset_id": "41000013", "window": Window(START, START + timedelta(minutes=10)),
                      "opal": "filter false", "manifest": config_for("41000013").manifest}[wrong]
    with pytest.raises(ValueError):
        list(fixed.query_dataset(**changed))
    assert list(fixed.query_dataset(**request)) == [(0, cursor, tuple(lines))]
    with pytest.raises(ValueError):
        list(fixed.query_dataset(**request))


def test_cursor_page_after_terminal_stops_before_writing_another_child():
    sql = CursorSql()
    client = ChangedCursorClient([payload(str(index)) for index in range(6)], 0,
                                  {"total_rows": 2, "complete": True, "next_offset": None})
    result = run_live_mode(client=client, sql_executor=sql, config=config_for(), now=NOW)
    assert result.outcomes[0].status == "failed"
    assert result.frontier_after == START
    assert len(sql.receipt_sql.runs) == len(sql.receipt_sql.receipts) == 1
    assert len(sql.receipt_sql.raw) == len(sql.receipt_sql.members) == 2


def test_cold_foreign_scope_rehash_does_not_override_approved_origin():
    from observe_ingest.live_cursor_pages import cursor_parent_receipt_hash

    sql, result, _, config = run_rows([payload("a"), payload("b"), payload("c")])
    assert result.outcomes[0].status == "complete"
    work, parent, stored, receipt = parent_evidence(sql, result)
    _, _, foreign_hash = build_paginated_request("https://other.observeinc.com", config.route_id,
                                                 work.source_window, "filter true", 7)
    document = json.loads(parent["raw_manifest"])
    metadata = document["run_metadata"]
    metadata["query_scope_sha256"] = foreign_hash
    for child in metadata["cursor_children"]:
        child["page"]["query_scope_sha256"] = foreign_hash
        child_run = next(run for run in sql.receipt_sql.runs if run["run_id"] == child["ingest_run_id"])
        child_document = json.loads(child_run["raw_manifest"])
        child_document["run_metadata"]["cursor_page"]["query_scope_sha256"] = foreign_hash
        child_run["raw_manifest"] = json.dumps(child_document)
    parent["raw_manifest"] = json.dumps(document)
    stored["row_set_hash"] = cursor_parent_receipt_hash(metadata)
    receipt = replace(receipt, row_set_hash=stored["row_set_hash"])
    with pytest.raises(ValueError, match="scope"):
        verify_raw_receipt(sql, work, receipt)
