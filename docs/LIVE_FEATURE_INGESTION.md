# Live derived-feature ingestion

## Status and boundary

**Local adapter/writer merged; seven DEV tables created; native feature data ingestion is NOT accepted.** Merged 101 focused tests and Ruff passed; full regression reports 2,863 passed / one proven inherited single-tag failure, 92.30% coverage. Operator wheel build verified all 11 nested bundle files byte-for-byte. The operator verified all seven table types/nullability and five INPUT plus five empty-target hash queries (zero rows), with 24 recorded operations. Evidence: sibling `operations/derived-native/ddl-empty-query-result.json`; initial type-normalization mismatch is resolved without changing DDL. A subsequent native virtual-INPUT/typed-semantic roundtrip passed for all five families using six synthetic rows in SELECTs only; **zero INSERTs or persisted synthetic facts**. Evidence: sibling `operations/derived-native/nonempty-virtual-input-result.json`. No native writer transaction, Observe feature execution, notebook callback or recurring feature run is claimed.
The existing RAW16 throughput notebook build `c168c267` (source `cf5d540`) was deployed at 22:26 UTC with 57 uploaded files verified by GET SHA-256. This is **raw deployment**, not feature deployment. The latest inspected auth check at 22:31 UTC returned HTTP 401. The task remains SUSPENDED; the user SSO/token step is still pending. See [raw runbook](LIVE_NOTEBOOK_INGESTION.md).
All feature objects stay in **`HEALTH_OPS_DB.STG_OBSERVE`**, compute **`HEALTH_OPS_WH_S`**. Existing production Observe sources are read-only. Historical `QRC2_*` data and its 40 materializations / 805,284 rows remain immutable historical evidence. No scoring, app, calibration or model training is included.

## Exact producer reuse, not a new feature formula

[The adapter](../observe_ingest/live_features.py) loads the [pinned bundle](../observe_ingest/routes/live_features/manifest.json). It reuses the current v4 producer's ten query templates and native calculation semantics. Nine templates replace only the finite-ID filter with `{{SCOPE_FILTER}}`; substituting the original IDs reconstructs the original pinned bytes. The global collector guard is byte-identical and has no finite-scope placeholder. No historical runner/scope file is executed at runtime.
Reviewed pins: producer SHA-256 `b94f86686df95f1128683277ff7b5968c7864fc6b8a35d4359d42e0635e4e5e1`; historical manifest `3c025d5ab01664295bca0cdf14591a57bfdf7daac76b2ac6775b6b3745384439`; packaged bundle `642772f83214a569153db8562e18986976a732a614cf4e1fc633366436db2a7d`.

Each output is one UTC-aligned half-open **300-second** bucket. Source requests end at output end and retain these existing lead-ins:

| Feature route | Lead-in | Fact table suffix after `QOE_LIVE_FEAT_` |
|---|---:|---|
| `sdwan_edge_heartbeat_5m` | 86,400 s | `SDWAN_EDGE_HEARTBEAT_5M` |
| `sdwan_link_5m` | 86,400 s | `SDWAN_LINK_5M` |
| `sdwan_edge_quality_5m` | 900 s | `SDWAN_EDGE_QUALITY_5M` |
| `wireless_site_5m` | 0 s | `WIRELESS_SITE_5M` |
| `qoe_collector_guard_5m` | 86,400 s | `COLLECTOR_GUARD_5M` |

Network/Wireless execution uses bounded ten-native-ID cohorts over the **whole source interval**; no aggregate time splitting. Guard queries all reporters from both original sources across its 24-hour lead-in, not just eligible SiteInventory cohorts; both SDWAN_EDGE and WIRELESS_SITE grains are required.
Full metric/all-label/event-time/value reduction precedes lag. Conflicting/mixed-null grains and post-reduction repeats block preparation. Packet-counter rules stay `0 < interval <= 900` seconds; missing/null/invalid-gap deltas remain NULL and accepted resets retain zero delta. Counts are not rates or normalized five-minute increments. These are existing formula constants, not newly chosen delay/SLA defaults.

## Current scope and missing-source semantics

`build_current_feature_scope` takes a trusted current `SiteScope`, overlapping network inventory versions, Wireless identity rows, output window and explicit reference-as-of time. It does not fetch or prove completeness of those inputs. SiteInventory remains current mapping authority, not September topology or inferred WAN sharing. No fixed edge/UUID fleet rule is loaded.
- Network inventory supplies logical ID, edge name, source code, validity and explicit nonproduction/business-partner flags. All overlapping versions matter; CONNECTED/reporting status does not choose survivors. Unknown/true flags, staged identity or unresolved history remain quarantined.
- Wireless retains UUID, original code/hierarchy/type and current canonical mapping. Same-code UUIDs remain distinct. Complete supplied identity snapshots are required; source-code/model bijection is not presumed.
- Unresolved/excluded native identities remain in reconciliation and its denominators/reasons. Eligible feature rows do not erase the wider supplied native universe. Stable classification affects scope hash; reporting/reference time affects context/proof without resetting unchanged stable scope.
- A known Wireless UUID with no poll has `n_site_samples=0` and NULL measures, not healthy fill, zero issues or a fabricated event time. Genuine empty network exports can complete **extraction**, while missing native/eligible counts remain visible. Transport/cap/cursor/malformed failures are not empty success.

`PreparedFeatureBatch.proof.status` remains **`PREPARED_NOT_MATERIALIZED`**. After all five independent route publications, the bucket result may be `extraction_complete`; `data_coverage_complete` and `coverage_status` are separate. Source gaps/exclusions can make coverage false even after extraction completes. `metric_completeness` stays `NOT_ATTESTED`; none of these fields proves freshness or health.

## Writer, seven tables and proof

[The writer](../observe_ingest/live_feature_writer.py) adds metadata and persists typed rows; it does no feature math and writes no raw/QRC2 table. [DDL](../db/ddl/qoe_live_features.sql) declares exactly seven fully qualified tables:

- Five fact tables listed above.
- `QOE_LIVE_FEAT_MATERIALIZATION` — 31 metadata columns.
- `QOE_LIVE_FEAT_SOURCE_LINEAGE` — 15 lineage columns.

All seven tables now have native creation/DESCRIBE evidence for exact types/nullability. The operator normalized Snowflake's default VARCHAR display to its 16 MiB size for comparison; reviewed DDL was unchanged. `CREATE TABLE IF NOT EXISTS` alone would not prove shape. These empty-table checks establish schema/query readiness, not successful writer/data proof. Primary keys are informational, not concurrency locks. No redundant Wireless identity table is needed; its five UUID/source/model identity fields remain on the fact rows and in proof.

The append-only write contract is:
1. Reject work/route/window/source-scope mismatch before SQL/progress side effects; check actual native DB/schema/warehouse before progress callbacks or writes. Caller owns one exclusive session and no enclosing transaction.
2. Validate original adapter coverage, audits, diagnostics, execution lineage and unique full grains. Bound inputs to at most **500 rows / 1 MiB per JSON batch**, and **8 MiB for whole INPUT proof**; callers may lower, not raise these limits. A single oversized row fails.
3. **Before any INSERT**, query a native typed virtual INPUT relation for each batch and retain its count/hash. When the whole input fits its bound, also retain a whole pre-INSERT native proof. Expected proof is not derived from persisted target rows.
4. In one transaction, append facts, compare each persisted batch against its saved native INPUT count/hash and independently compare full typed row semantics, including creation times. Require exact disjoint/global grain coverage and whole count/readback.
5. For bounded whole INPUT, compare the whole persisted native hash to its pre-INSERT proof. Otherwise label the whole hash `POST_VERIFICATION_METADATA_AFTER_DISJOINT_INPUT_BATCHES_AND_GLOBAL_COUNT`; never relabel a hash of batch hashes as a native row-set hash. Native FLOAT encoding and Python semantic hashes remain separate.
6. Insert source lineage and `COMPLETED` materialization metadata only after fact proof; read control rows back, then COMMIT. Precommit failure rolls back; a lost COMMIT response is unknown until deterministic materialization-ID readback proves the outcome.
7. Publish progress **after commit**, separately. Publication failure retains committed facts/receipt and must not mark the durable materialization failed or claim frontier advancement.

`source_kind` is exactly `DIRECT_DERIVED_OBSERVE_EXPORT_NOT_RAW_TELEMETRY_LANDING`; `incident_id="LIVE"` is an operational profile marker, not a historical incident. Proof version is `qoe-live-derived-native-input-full-identity-v4.1`. The template-set `opal_sha256` is labeled `REVIEWED_TEMPLATE_SET_CONTRACT_NOT_ONE_SCOPED_QUERY`; actual rendered cohort query hashes/windows/bindings/counts remain separate execution lineage.
Batch limits bound arguments, **not whole-materialization RAM or native ARRAY_AGG output size**. Native SQL/connector/null/float behavior and five-minute fleet capacity remain unproven by mocks.

## Actual APIs and publication recovery

Call flow for an integrated native caller, **not a runnable notebook mode or a claim it executed**:

```python
bundle = load_live_feature_bundle()
scope = build_current_feature_scope(
    site_scope=current_site_scope, inventory_rows=current_inventory_versions,
    wireless_identity_rows=current_wireless_identities,
    window=output_window, reference_as_of=reference_as_of,
)
prepared = prepare_bucket(observe_client, work, scope, bundle=bundle)
receipt = write_prepared_features(sql_executor, work, prepared)
```

Work uses one feature-family route, manifest `qoe-live-derived-v4`, `scope.scope_hash`, `mode="live"`, and its exact lead-in source window. `CompletedFeatureReceipt.as_runtime_receipt()` adapts to the existing runtime receipt. Use `make_feature_progress_store(sql_executor, scheduler_owner=...)` with **derived** verification/recovery callbacks, never raw receipt callbacks.
Under `run_cycle`, omit the writer's optional `progress_store`; let the runtime publish once. For direct calls, that optional store must already be claimed and the attempt started. `write_prepared_feature_bucket` requires all five work/prepared/store mappings for one output window/scope with distinct attempts; the caller owns claim/release. It is not a second scheduler or atomic five-route transaction.
The direct API raises `FeaturePublicationError` carrying the committed receipt. Bucket outcomes use **`publication_failed`** with receipt plus sanitized error classes; failure recording must not suppress later routes. Recover using an explicit completed materialization ID, exact source/context/window/proof and native re-verification. No newest-row guessing or silent overwrite. Repairs append fresh attempts and cannot reuse an old completed ID.

## Validation and remaining native gates

Independent local adapter review: **38 passed, 91.26% module coverage**. Frozen writer review: **101 passed** (60 writer + those 38 adapter + three DDL tests), **90.88% writer coverage**, Ruff passed. Operator merged checks: **101 focused passed; 2,863 full-suite passed / one inherited single-tag failure; 92.30% package coverage**; all 11 wheel bundle files matched source bytes. Suites overlap; do not add counts. FakeSql is not Snowflake, and empty native SQL is not native feature ingestion or actual source-query parity.
Run local checks from the repository environment after the operator's merge:

```text
.venv/bin/python -m pytest tests/test_live_features.py tests/test_live_feature_writer.py tests/test_live_feature_ddl.py -o addopts= --no-cov -q
```

Before claiming operational features: verify committed/deployed feature package pins; integrate the native caller/derived callbacks; acquire complete current reference inputs; resolve Observe auth; run exact-window real-source native count/hash/full semantic/lineage proof; exercise rollback and postcommit publication recovery; measure fleet duration/memory/cost and keep scheduling suspended until readiness passes. Seven-table shape and zero-row SQL checks do not close these gates.
Native **synthetic virtual-INPUT SELECT/semantic roundtrip** now passes for all five families (six rows), with no INSERT or persisted facts. This validates native typed INPUT encoding only. A future synthetic transaction/readback/failure test must stay explicitly synthetic and must not fabricate `COMPLETED` live Observe source evidence. Real writer commit/progress and source-coverage acceptance remain pending.
No score/app/model-training implementation, historical reload or automatic SiteInventory/catalog refresh is delivered by this writer. Documentation changed no source constants, query math, credentials, grants or live data.
