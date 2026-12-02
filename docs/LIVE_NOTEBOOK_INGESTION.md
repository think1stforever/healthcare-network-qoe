# Live notebook ingestion — all 16 POC sources

## Status and boundary

**Operational goal active, not complete. Throughput notebook build `c168c267` (source `cf5d540`) is deployed with 57 uploaded files GET/SHA-256 verified. Observe authentication still returns 401; no successful live ingestion or recurring acceptance is claimed.**
The owner's scope includes all 16 historically ingested Observe sources, including comparison inputs. The [five-family derived adapter/writer](LIVE_FEATURE_INGESTION.md) is locally reviewed and being integrated; its native feature data, growing baseline summaries, automatic SiteInventory refresh and downstream scoring/app acceptance remain separate. Do not call this a complete live POC service.
Use [the notebook](../notebooks/observe_ingest.py) with `INGEST_MODE=live` (or `mode=live`) and exactly one of inline `LIVE_CONFIG` or saved `LIVE_CONFIG_ID`. Historical raw/feature execution is not this live contract.

- Existing production Observe sources are read-only. Execution/output objects remain `environment=dev` in tenant `000000000000`; do not mutate or retag production objects or substitute the separate Dev tenant.
- Every Snowflake object stays in **`HEALTH_OPS_DB.STG_OBSERVE`** with verified compute context **`HEALTH_OPS_WH_S`**. Before credentials/API/writes, check actual `CURRENT_DATABASE()`, `CURRENT_SCHEMA()` and `CURRENT_WAREHOUSE()` with [the boundary helper](../observe_ingest/live_target.py). No `USE`, fallback schema or elevated role.
- Keep approved export payloads and original export lines only in the approved Snowflake raw tables. Never print/save raw responses, labels, secrets or exception bodies locally. Evidence is aggregate counts, hashes, query/run IDs and sanitized errors. Resource and ControlUp projections deliberately exclude broad raw fields; no network/floor/room expansion.

## Fixed route registry and payload/time contract

[The registry](../observe_ingest/live_routes.py) fixes the exact 16 routes, field types, native kind, key fields and query contracts. [Integration](../observe_ingest/live_notebook.py), [runtime](../observe_ingest/live_runtime.py), [progress](../observe_ingest/live_progress.py) and [receipt verification](../observe_ingest/live_landing.py) share that authority. A manifest entry alone cannot enable another route.

| Source ID | Source | Kind | Scope / payload |
|---|---|---|---|
| `41000001` | Prometheus Metrics | Event | Explicit logical IDs; full native labels/meta |
| `41000016` | Prometheus Metadata | Event | Explicit metric-name catalog; never `all_reference` |
| `41000009` | QoE_PATH_RAW_METRICS | Event | Explicit logical IDs; `_c_valid_from` is event time |
| `41000010` | QoE_LINK_RAW_METRICS | Event | Explicit logical IDs; native payload |
| `41000011` | QoE_PATH_SCORE | Event | Explicit logical IDs; retained comparison input |
| `41000012` | QoE_LINK_SCORE | Event | Explicit logical IDs; retained comparison input |
| `41000014` | Path Metric Score with Dynamic Thresholds | Event | Explicit logical IDs; retained comparison input |
| `41000015` | Path Score by Traffic Type | Event | Explicit logical IDs; retained comparison input |
| `41000013` | QoE Thresholds | Interval | Explicit `all_reference`; native path/metric identity |
| `41000008` | Static path reference | Table | Explicit `all_reference`; native `MetricName` key |
| `41000007` | Static link reference | Table | Explicit `all_reference`; native `MetricName` key |
| `41000002` | Edge Devices | Resource | Logical IDs or explicit `all_reference`; safe projection |
| `41000006` | Observe Sites | Resource | Site codes or explicit `all_reference`; safe projection |
| `41000003` | Wireless site health | Event | Explicit UUIDs; all 35 declared native fields |
| `41000020` | ControlUp Entra_ID | Event | Explicit scout IDs; six-field projection |
| `41000021` | ControlUp Net_HTTP | Event | Explicit scout IDs; six-field projection |

- Events require source time in `[start,end)` at native nanosecond precision. Event `41000009` does **not** become Interval because its columns include `_c_valid_to`.
- Resource/Interval rows require valid intervals overlapping the query: start before window end, and null/open end or end after window start; a present end must exceed start. Start **may precede the request**. This is observation-window state history, not proven state as of the window end or a complete current snapshot.
- Tables have `SOURCE_EVENT_TIME=NULL`, status `not_applicable`. Null time does not mean absent ingestion; never synthesize an epoch/event timestamp. Repeated complete checks may observe unchanged content without creating new event facts.
- Resource temporal aliases are exactly `valid_from:row_start_time()` and `valid_to:row_end_time()`; global Resource queries are exactly `filter true` followed by the fixed safe projection, matching supplemental native proof. Tables/Interval use `filter true` alone. ControlUp exports only `test_time:row_start_time(), collected_at, scout_id, sub_type, status, latency_ms`. Alias projections require the exact full-query hash, not a generic OPAL bypass.
- Numeric strings remain strings and are validated with Decimal; native boolean strings are exact `true`/`false`. Nullable score descriptors (`metric_type`, `metric_direction`) and ControlUp `sub_type` remain null; actual native identities remain required. Missing/extra fields fail closed. Original timestamps and diagnostic keys retain nanoseconds; parsed Python timestamps retain microseconds and are not exact identity alone.
- Candidate event keys are diagnostics, not guaranteed native uniqueness or permission to deduplicate different payloads. Landing membership retains source-byte digests, exact duplicate counts and changed-payload conflicts. Projected ControlUp duplicates mean identical approved exports, not proven full-source duplicates.

## Evidence limits

The all-POC inventory/coverage contract and native verification report are under the sibling `poc-parity/` directory. They establish 16 historical source IDs / 20 contexts, not recurring live acceptance. Old two-route implementation statements in those historical reports are superseded by this registry.
Historical readback verified 40 selected latest feature materializations / 805,284 rows with count/hash/time/grain checks; legacy landing verified 2,394,056 rows by counts/distinct keys, not recomputed full payload semantics. Neither is a new source re-export or proof that this notebook ran.
Bounded probes of the other 14 sources establish syntax/schema/wire shape only. The two static endpoints each returned all six rows with equal canonical content across the tested query forms; this is source-export equality, **not Snowflake landing proof**. One-row resource/interval probes do not prove complete reference membership.
Current operational receipts are in sibling `operations/CURRENT_OPERATOR_STATUS.md` and its linked JSON files. Deployment completed at 21:31 UTC; the two-static-source canary at 21:33 failed HTTP 401, pages/rows zero, with no frontier advance. The latest inspected 22:42 check still returned 401. The proposed new two-year token awaits dedicated-account approval and user SSO; no token creation is claimed. The five-minute `QOE_LIVE_5M_INGEST` task was created **SUSPENDED / NO_OVERLAP** at 21:42 after CREATE TASK was granted; the earlier grant failure is historical. These facts prove deployment/state/failure handling, not successful raw transfer.
For local throughput commit `cf5d540`, merged validation reports **1,299 focused passed; 2,762 full-suite passed / one proven inherited single-tag failure; 92.59% coverage; Ruff passed**. Independent staged review passed 862 tests and parent staged checks passed 576; overlapping suites must not be added. Native SQL, nonempty composite readback and sustained capacity remain unaccepted.

## Explicit per-route and batch configuration

`parse_live_config` accepts either one route object or a batch object with `routes` and optional `required_route_ids`. Each `routes` item has exactly the fields below. The required list defaults to the fixed 16 IDs; configuring a subset requires an explicit unique known list. Actual route objects must cover that list exactly, with no duplicates. All configuration is checked before credentials.

| Field | Contract |
|---|---|
| `route_id` | One registry source ID. |
| `bootstrap_start` | Explicit UTC string on a five-minute boundary; immutable for an existing identity. |
| `processing_delay_seconds` | Explicit nonnegative integer; no inferred lag default. |
| `repair_horizon_seconds` | Explicit nonnegative integer, a multiple of 300. |
| `max_catchup_buckets` | Explicit nonnegative bound on forward work per cycle. |
| `max_repair_buckets` | Explicit nonnegative bound covering the whole horizon (`* 300 >= repair_horizon_seconds`). |
| `scheduler_owner` | Explicit nonempty owner, stable for an existing identity. |
| `export_row_limit` | Explicit positive integer; a capped export is incomplete. |
| `scope_snapshot` | Required `snapshot_id`, UTC `captured_at_utc`, `observe_tenant_id`, `sites`, `sources`, `explicit_mappings`; optional `scope_kind`. |

`scope_kind` defaults to `explicit_ids`: nonempty source identities with independent catalog/reporting flags. SDWAN uses `native_id == logical_id`; Wireless uses `native_id == wireless_uuid`; metadata uses metric names/domain `metadata`; ControlUp uses scout IDs/domain `controlup`; Sites uses site codes/domain `sites`. `sites` contains safe SiteInventory rows for `project_site`; mappings contain `source_key` plus `canonical_site_id`. No component-ID or guessed prefix substitution.
`scope_kind="all_reference"` is an explicit opt-in **only for the two Resources, two Tables and one Interval above**, with empty `sources` and `explicit_mappings`. Empty IDs never mean all-data for another route. Metadata always needs an explicit metric-name catalog. Tables/Interval have no site-identity replacement.
Manifest version stays `qoe-live-raw-v1` within `VARCHAR(32)`; scope hash pins the exact generated filter/projection. Snapshot capture/classification alone does not reset progress. Do not pass historical incident, feature or arbitrary OPAL overrides; `HEALTH_CHECK_ONLY` is not a live-mode dry run.
**300 seconds is the only requested timing constant**, not a source freshness guarantee, processing delay, horizon or SLA. No runnable production inventory is embedded here.

### Saved configuration and actual invocation

[The additive config migration](../db/migrations/V1.6.2__qoe_live_config.sql) has been applied in DEV along with the four progress/raw-receipt tables; verify current schema rather than reapplying ad hoc. Store a validated configuration JSON document in `HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_CONFIG` with a distinct `CONFIG_ID`; use parameter binding for both the ID and JSON, not an inline giant SQL string. The loader requires exactly one matching row and rejects missing, duplicate or null documents before reading the Observe credential. The config ID is a value, never a table name. Context validation runs before the saved-config read. No implicit default config or scope refresh occurs.

For a saved ID `live-config-example`, the native invocation is:

```sql
EXECUTE NOTEBOOK HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_INGEST_QOE(
  'mode=live', 'live_config_id=live-config-example'
);
```

The invocation is not a schedule and is not evidence that it ran. Config data contains safe native identities and SiteInventory classification, not credentials or event payloads. Scope and bootstrap remain explicit; changing query membership requires deliberate new identity initialization, not silently replacing a running configuration.

### Interpret batch output correctly

- `required_routes_configured`: true only when the configured required set is the exact registry 16. A successful subset/single-route canary is false.
- `all_routes_caught_up`: every configured route has a cycle and frontier at or beyond its eligible end. It does not prove upstream freshness or current inventory.
- `work_performed_count`: total forward/repair outcomes across cycles, not source rows or unique routes.
- `extraction_success`: no route failure; it can be true with backlog or no work. `status` prioritizes `failure`, then `backlog`, otherwise `no_work` or `all_eligible_complete`.
- A zero exit or `no_work` can mean **no extraction occurred**. It is not a fresh-data receipt. Routes run sequentially with independent progress; no atomic all-source publication or complete-POC label is implied.

## Scope refresh and baseline history

The notebook uses a **caller-supplied snapshot**, not automatic Observe/SiteInventory discovery. A native Snowflake SiteInventory GET returned `transport_connection`; the cause remains unknown (EAI allowlist, DNS and TLS are possibilities, not a diagnosis). Successful automatic SiteInventory refresh is not proven.
1. Refresh complete bounded SiteInventory `status=all` pagination with network/floor/room expansions disabled; retain safe identity/classification fields only. Separately refresh Observe catalogs plus recent reporting outer unions, the metadata metric catalog and ControlUp scout catalog. Silent and reporting-only identities stay visible.
2. Reconcile exact authoritative codes/unique aliases or verified explicit mappings. Keep Standalone independent; group Campus Home/Satellite/Mobile by authoritative campus code; report missing/multiple Homes and unresolved/excluded mappings. Do not filter raw acquisition by classification eligibility or infer WAN sharing.
3. Record capture/content hash, source counts and mismatches across catalog edges, reporting-only identities, Wireless UUIDs, Observe Sites, and SiteInventory rows. SiteInventory's inspected list exposes no edge IDs; missing exact relationship evidence stays unresolved.
4. Review changed query membership/policy independently from provenance-only updates. A changed scope/manifest gets a new identity: stop the previous owner, serialize initialization, and explicitly choose UTC bootstrap and bounded overlap/replay. Never copy frontiers implicitly. Assign refresh ownership/cadence before recurring operation; until then coverage is snapshot-scoped.
5. Retain the four historical seven-day baseline contexts as history, not four new native sources. Accumulate new accepted event facts for future versioned summaries; do not recopy a fixed September week each cycle or claim approximate-percentile replay equality. Growing summaries and the five latest derived feature families are not implemented by raw acquisition.

## Progress, current membership and recovery

- `eligible_end = floor_5min(now - processing_delay)`. Each output/source request is a fixed half-open 300-second window; source lead-in is zero. Apply the route's Event/Resource/Interval/Table interpretation, not one event-only rule.
- Progress key is route + scope hash + manifest version + mode. Forward work starts at the durable frontier and stops on its first incomplete bucket; only verified `complete`/`empty_complete` publishes. Caps/partial/failed/schema/readback errors cannot advance it. Automatic export time-splitting is disabled.
- Repairs re-export prior completed buckets in the explicit horizon and never move the frontier or reuse an older cycle's partition result. A partitioned repair may reuse verified children within that same cycle. Forward retries can recover exact-scope/window child proof; Threshold reuse also requires matching current catalog counts. Older late data needs a bounded recovery plan, not ad hoc frontier edits.
- Receipt checks reconstruct the registry query/policy from `RAW_MANIFEST` (`native_ids`, `all_reference`, `payload_policy`, `source_kind`), validate scope/fields/source-mode time, and compare actual `RAW_PAYLOAD` with original approved export text. Composite parents dispatch to child proof, not ordinary parent membership. The undeployed earlier two-route prototype needs no legacy reconstruction; deployed failed RAW16 attempts remain audit history, not successful reusable receipts.
- `read_current_raw_membership(sql_executor, work)` returns verified `CurrentRawMembership(receipt, members)` or `None`. Latest-success/empty-supersession/fail-closed semantics remain. For a composite parent this deliberately materializes child payload rows; it is **not bounded proof memory** and must not be used for fleet verification. Never union old revisions or print returned payloads.
- **Single external scheduler, no overlap, serialized first bootstrap.** Standard-table PKs do not guarantee uniqueness or safe concurrent initialization. Publication is transactional with affected-row checks. No view or CREATE VIEW privilege is required.

After a hard crash, suspend dispatch and prove the prior execution ended. Inspect owner/cycle/attempt/receipt/run state using safe identifiers. `ACTIVE_CYCLE_ID` intentionally remains set; no automatic lease steal. Only then call `SnowflakeProgressStore.recover_cycle(identity, abandoned_cycle_id)` for the exact owner/cycle. It clears ownership, not data/frontier. Read durable state after a lost commit response before retrying; do not delete receipts or assume rollback.

## Deployed throughput implementation — native data acceptance pending

[Partition orchestration](../observe_ingest/live_partitions.py) in local commit `cf5d5401248f05cd3d3be76a5b2b11f11733fccd` addresses high-volume source exports at multi-million-row daily volume, not yet a measured Snowflake load.

- Five large routes (`41000001`, `41000009`, `41000011`, `41000014`, `41000013`) use disjoint native-identity cohorts; eleven remain direct. Nonthreshold cohorts start at **32 IDs**. A capped multi-ID cohort splits by identity, never time; a capped singleton fails closed. Interval time bisection is not a completeness solution.
- Thresholds build a complete path-ID/count catalog packed toward **20,000 rows** per cohort, with an independent full-source count before and after export. `Static` is one catalog identity included once, not added to each cohort. Reject missing/duplicate/blank IDs, partial/capped catalogs and count drift. Empty catalog requires empty raw export and a second zero catalog. Equal counts do not establish transactional source isolation or detect same-count payload changes.
- Each child executes its **actual** query manifest, scope/context and landing identity. Metadata records `execution_partition_kind=native_id_cohort_v1`, exact `request_query_opal`, `request_query_hash`, `partition_key` and separate `parent_scope_hash`. Never label a child query as the full parent query.
- Parent metadata declares `partition_kind=partitioned_raw_export_v1` and `partition_hash_algorithm=ordered_child_receipts_sha256_v1`. It owns **no copied RAW_MEMBER/LANDING rows** and executes no raw export. Its `row_set_hash` is a versioned digest of ordered child receipts/catalog proof, **not a canonical parent raw-row hash**. Child hashes retain the canonical member algorithm.
- Parent proof requires exact disjoint/exhaustive identity coverage, verified child query/window/context/payloads, counts and conflict sums. Every child, including empty ones, must succeed before parent frontier publication. Missing/corrupt children block it; prior successful children remain recoverable under the exact reuse rules.
- Live writes stage **5,000 rows** per batch and MERGE only after complete export; historical default stays **500**. **4 MiB** remains a post-append flush trigger, not a hard SQL-bind limit: one row/framing/escaping may exceed it. Original lines are released after member insertion, but one bounded HTTP response and cohort metadata are still buffered.
- Proof reads **1,000-row keyset pages**, checks strict key order/duplicate joins, hashes original bytes and compares actual VARIANT semantically. Parent proof streams verified children, not a materialized union. Repeated scans remain expensive (approximately five child scans during new-parent finalization/publication in review); runtime/memory/query volume at full scope is unproven.

These initial implementation bounds are not freshness/SLA/capacity guarantees. No runtime delay/horizon or scoring policy changed. Any further proof-scan optimization is a separate **unaccepted candidate**, not this deployed contract.

## Optional native proof — local opt-in, not deployed

The reviewed six-file update adds `run_live_mode(..., native_proof=True)` with default **False**. It is not exposed as an enabled notebook/`LIVE_CONFIG`/all16 switch. Canonical verification and parent v1 remain the deployed/default behavior. Local merge: **1,417 focused tests passed**, Ruff/diff passed; full regression **2,981 passed / one proven inherited single-tag failure, 92.47% coverage**. Independent candidate review passed **980 tests** and Ruff; these overlap, not add. Evidence: sibling `operations/native-proof-review.md` and `native-proof-transfer.json`.

- `native_member_digest_v1` is a **different algorithm**, not the canonical JSON-array member hash. It hashes unambiguously framed metadata/source-payload SHA-256 per row, then ordered row digests in landing-key order. Native empty proof hashes empty bytes; canonical empty proof hashes `[]`. Never compare or relabel them as equivalent hashes.
- Parents with native children use `partitioned_raw_export_v2` / `ordered_child_receipts_sha256_v2`. Each child record binds `raw_receipt_algorithm`: `canonical_member_json_v1` or `native_member_digest_v1`. Missing/unknown algorithms or a native child under v1 fail even if a parent digest is recomputed. Canonical-only parent v1 keeps its original six-field child contract.
- Before writes, the source callback independently captures metadata digests tied to original bytes and approved source policy. Before installing an anchor, the first cohort proof still performs a **complete bounded semantic pass**: original-byte SHA-256, actual VARIANT equality, duplicates/joins, schema/types, native identity/scope, event/validity time and run context. Its result must agree with the native aggregate and original input evidence.
- Repeated checks in the **same controlled invocation** reread current run/receipt/policy and execute the native aggregate against a frozen in-memory `NativeProofAnchor`. The anchor binds digest/count/conflicts and run/manifest/work context; it is never replaced by a changed stored summary. `run_live_mode` creates and closes its operation internally in `finally`; no prior operation can be supplied. **Cold recovery/new invocation performs the full semantic pass again.** This is not an indefinite cache or permission to skip original payload checks.
- The opt-in accepts only its safe recursive JSON form. It rejects fractional/exponent numeric tokens, nonfinite values, duplicate object keys and integers outside **±(2^53−1)**. It does not round unsupported values. Quoted numeric strings, including quoted decimals/exponents/large IDs, remain exact strings. Determine eligibility from actual wire payloads, not a route's `Float64` label; unsupported payloads fail this opt-in while the default canonical/Decimal path remains available.
- A native aggregate is bounded to **100,000 members** (6.4 MB of 64-character row digests), not 100,000 payloads held in memory. This does not bound warehouse joins, first-pass parsing, total route size or elapsed time. Existing cohort32, threshold20k, batch5000/historical500 and proof-page1000 limits are unchanged.

The parent executed five exact current **synthetic CTE SELECTs**: valid scoped row, wrong context, wrong native identity, empty scope and ALL-reference/null-time. Native hashes/defect counters matched independent expectations. This closes only those SQL/fixture cases: it is **not** a full-scale cohort benchmark, deployed opt-in proof or schedule readiness. Current members APIs can still materialize a full payload union and are not bounded proof APIs.
The independent native-child/v2 verifier is **READY for code/offline use**: root independently passed 38 merged-repository tests. It retains independent paged original-byte/Decimal/schema/time/scope checks. Earlier empty SQL and five current synthetic CTE cases are native proof only for those inputs; actual source-cohort correctness and new-hash performance remain unverified. Then verify a real eligible cohort, cold retry, mixed/empty children, failure without parent advance and measured runtime/memory/query cost. No native opt-in deployment or real source acceptance is claimed. This detects ordinary corruption under the reviewed in-process model, not an attacker able to rewrite all data, receipts, policy and independent anchors consistently.

## Deploy only approved, verified code

The initial `3ef2d7e` marker and first RAW16 deployment `e9c939f` are superseded by **`c168c267d18f45422958ad470d38a9345204690c`**, completed 22:26:58 UTC. The operator verified all **57 uploaded files** by GET SHA-256; source bundle is throughput commit `cf5d540`. Receipt: sibling `operations/throughput-deployment/deploy-receipt.json`. This raw deployment does not include or accept the new derived-feature writer. Local commits/comment markers never replace file-readback evidence.

1. Use the reviewed committed bundle and operator-controlled branch. The [deployment helper](../notebooks/deploy_notebook.py) requires tracked, clean notebook/package source; do not bypass it or mix unaccepted optimization files into the build.
2. Follow the active DEV deployment plan and verify existing progress/raw-receipt/config tables. Do not run old app deployment instructions targeting another schema or treat the earlier deployment as proof of the throughput bundle.
3. Package the generated notebook **and every package dependency** from the approved clean build. The helper uploads and downloads each file for SHA-256 comparison, then checks runtime/warehouse/EAI/secret bindings and records the build SHA. Preserve a redacted build/file-hash receipt and independently verify the intended live version before execution.
4. Resolve credentials only through protected runtime configuration and the notebook's `cred` alias; never place tokens in commands. Verify effective access separately from metadata visibility.
5. Keep the existing task **SUSPENDED**. Native follow-up verified CREATE TASK, EXECUTE TASK and created `QOE_LIVE_5M_INGEST` at 21:42 UTC with five-minute schedule and `NO_OVERLAP`. The earlier CREATE TASK denial is resolved; authentication, successful canary/replay and capacity are not. Do not resume merely because creation succeeded.

## Bounded manual canary — first attempt failed; successful proof pending

The 21:33 UTC static two-route canary failed auth before any page/row; both frontiers stayed at 21:00 UTC and active cycles cleared. Secret checks through 22:42 returned 401. Do not reinterpret these failures as accepted empty exports. Fix authentication through the approved secret owner; no token copying/logging or blind canary retries.

After auth readiness and exact deployed-build verification, use one closed **300-second** request window with current scopes, explicit caps and a bounded cost envelope. Start with one route or an explicit subset, then validate the exact-16 batch. One route/subset success is not all-source acceptance. Keep scheduling disabled throughout.

1. Use explicit bootstrap at the chosen window start, `max_catchup_buckets=1`, `repair_horizon_seconds=0`, `max_repair_buckets=0`, and an approved processing delay making the window eligible. These are one-window test settings, **not recurring defaults**. Use only one manual owner and no scheduler.
2. Execute the native live path once per chosen configuration. Retain safe run/cycle IDs, route/policy/scope, request and source-mode bounds, status/count/hash/duration/query IDs and all four batch counters. Confirm the exact-16 set only for a full batch, actual work per route, DEV-only writes and no Observe mutations.
3. Compare a native baseline for each exact query/window with exports, duplicates, members and source identities. Read actual stored payloads in process, never print them. Verify numeric strings/nulls/nanoseconds, full native objects where allowed, exact Resource/ControlUp projections, interval overlap, valid resource starts before request start, and Table null time with `not_applicable`. Do not claim as-of-end resource state or full snapshot membership from overlap alone.
4. Re-run the same completed partition as a **repair**, keeping snapshot/bootstrap/owner unchanged, setting forward budget to zero and an explicit horizon/budget that includes it. Only one completed bucket should exist for this isolated canary identity. A plain second forward call would target the next bucket, not prove replay idempotency.
5. With unchanged source response and unchanged child partition plan, require unchanged child landing-key sets, canonical hashes and payload semantics. Parent composite digest includes ordered child receipt provenance, so fresh child run IDs can change it even when payloads agree. Reconcile identity-plan/source changes explicitly; never demand ordinary raw-row hash equality from a composite parent.
6. Validate late data/correction with injected offline fixtures first. A later authorized native repair must retain changed payloads/conflicts, publish only a verified new receipt and leave the forward frontier unchanged. No source mutation is allowed to manufacture test data.
7. Empty complete extraction, unchanged reference content and `no_work` are distinct. Check genuine event-report freshness separately; none implies healthy/current upstream data, outage or measured zero. A static row with null event time is not an empty export. Require current membership readback for every accepted route, not only a batch exit code.

### Count/hash and stored-payload acceptance

First inspect the explicit parent receipt kind. The query below applies to **ordinary direct/child runs only**, never a composite parent (which intentionally has zero direct members). A native verifier must select the published parent, validate its ordered child proof and traverse actual child runs with bounded pages. The independent helper's earlier canonical/v1 proof passed 16 new / 164 combined tests and empty-query/literal checks with zero source rows. Native-child/v2 verifier code/offline readiness is recorded above. Neither result is nonempty composite data acceptance. Do not use `read_current_raw_membership` to allocate the full fleet union. Bind the reviewed child/direct run ID and keep raw values/credentials out of SQL text and output.

```sql
SELECT COUNT(*) AS joined_rows, COUNT(DISTINCT M.LANDING_KEY) AS unique_members,
       COALESCE(COUNT_IF(L.LANDING_KEY IS NULL), 0) AS missing_rows,
       COALESCE(COUNT_IF(SHA2(M.SOURCE_PAYLOAD_JSON, 256) <> M.PAYLOAD_HASH), 0) AS source_hash_errors,
       COALESCE(COUNT_IF(L.RAW_PAYLOAD IS DISTINCT FROM PARSE_JSON(M.SOURCE_PAYLOAD_JSON)), 0) AS payload_errors
FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_LIVE_RAW_MEMBER M
LEFT JOIN HEALTH_OPS_DB.STG_OBSERVE.OBSERVE_RAW_LANDING L
  ON L.LANDING_KEY = M.LANDING_KEY AND L.PAYLOAD_HASH = M.PAYLOAD_HASH
WHERE M.INGEST_RUN_ID = ?;
```

This is an ordinary-run acceptance template, **not successful native data proof**; use bounded keyset pages for the large independent verification path. Require zero missing/hash/payload errors and exact count reconciliation with `QOE_LIVE_RAW_RECEIPT` and successful `OBSERVE_INGEST_RUN`: `export_row_count = row_count + duplicate_count = rows_landed + rows_skipped_duplicate`. Read `RAW_PAYLOAD` through the executor and run the semantic verifier in process as an independent check. Recompute each child/direct receipt's declared algorithm (canonical by default; `native_member_digest_v1` only for explicit opt-in), then independently recompute its composite parent's declared ordered-child proof hash. Do not compare parent proof to raw-row hashes or arbitrary SQL `HASH_AGG` to a different Python SHA algorithm. Check duplicate join rows, identity/context, source/output windows and source-key conflicts as well as payloads. Treat SQL compilation/type/precision differences as a failed gate, not a reason to skip verification.

## Offline checks and release evidence

From the repository's existing project environment; these commands do not call live services:

```text
.venv/bin/python -m pytest tests/test_live_partitions.py tests/test_live_partition_integration.py tests/test_live_bounded_receipts.py tests/test_live_bulk_merge.py tests/unit/test_live_routes.py tests/unit/test_scope.py tests/unit/test_live_runtime.py tests/unit/test_live_progress.py tests/unit/test_live_target.py tests/unit/test_live_landing.py tests/unit/test_live_notebook.py tests/unit/test_site_inventory.py -q --no-cov
.venv/bin/python -m pytest -q
```

Require all-16 mocked MAIN coverage plus regressions for exact/subset batch scope and counters, Event/Resource/Interval/Table time rules, pinned aliases, metadata/scout scopes, native null/numeric types, auth/timeout/partial/cap, write/readback corruption, empty/replay/correction membership, ownership conflict and crash recovery. Run scoped Ruff and final full regression in the project environment. The inherited baseline had one unrelated owner-tag pytest failure and repository-wide Ruff debt; report inherited versus new failures, never label the whole repository green without evidence.

Recurring activation remains gated on canary/replay proof, refreshed scope, approved source freshness expectations, catch-up/repair capacity, measured runtime/cost and scheduler privileges. No source constants, delay, horizon, score threshold or SLA is selected by this document.
