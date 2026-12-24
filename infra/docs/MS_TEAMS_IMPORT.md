# MS Teams Ingestion + Call Records -> Terraform

Brings the **MS Teams voice-quality feature** under Terraform management by adopting existing objects via **config-driven `import` blocks** (adopt-not-recreate) and standardizing call deduplication, health tiles, call-level grading, and site rollups.

No Observe API tokens, datastream tokens, or secrets appear in this repo — only non-secret identifiers (object OIDs and placeholder customer ID `000000000000`).

> [!NOTE]
> **Multi-vendor portability:** Microsoft Teams Call Records serves as the reference collaboration telemetry feed. Adapt the CIDR site lookup and QoE bands for **Webex, Zoom, or Slack** voice/video quality exports — see the [Pluggable Multi-Vendor Matrix](../../docs/ARCHITECTURE_AND_SCORING.md#2-pluggable-multi-vendor-source--platform-matrix).

> [!NOTE]
> All example percentages, latency lags, volume thresholds, and backfill credit notes below are **illustrative placeholders** — measure and tune against your own call volume and Graph ingestion latency.

## What This Adopts

| Object | Terraform Address | Import ID | Kind | Plan |
| --- | --- | --- | --- | --- |
| `MS_Teams` datastream | `module.ms_teams.observe_datastream.ms_teams` | `<MS_TEAMS_DATASTREAM_ID>` (synthetic `41000050`) | Datastream (ingestion) | import, **0 change** |
| `MS Teams/Call Records` | `module.ms_teams.observe_dataset.call_records` | `<CALL_RECORDS_DATASET_ID>` (synthetic `41000023`) | Dataset (2-stage OPAL) | import + **QoE/network refactor** |
| `MS Teams Overview` | `module.ms_teams.observe_dashboard.ms_teams_overview` | `<MS_TEAMS_DASHBOARD_ID>` (synthetic `41000053`) | Dashboard (KPI + health tiles) | import, **1 change** (bug fix) |

Example validated Terraform plan shape:

```text
Plan: 3 to import, 2 to add, 2 to change, 0 to destroy.
```

## Lineage

```text
MS_Teams datastream (<MS_TEAMS_DATASTREAM_OID>)
  -> MS_Teams backing dataset (observe_datastream.ms_teams.dataset, Event; datastream-owned)
     -> MS Teams/Call Records (<CALL_RECORDS_DATASET_OID>)   [+ SDWAN/Sites CIDRs]
        -> MS Teams Overview dashboard (<MS_TEAMS_DASHBOARD_OID>)
```

The datastream **owns** its backing dataset (schema-on-read); it is referenced via `observe_datastream.ms_teams.dataset` and never `resource`-managed directly. `SDWAN/Sites` is bound via `regex("^o:::dataset:[0-9]+", var.sdwan_sites_oid)` to prevent version-OID drift.

## Making the Import Plan-Clean

- **OPAL fidelity:** Stage 1 (`opal/call_records_stage1_cidrs.opal`) matches the CIDR lookup. Stage 2 (`opal/call_records_stage2_main.opal`) applies externalized classification tables (UTF-8 preserved); pre-refactor baseline lives under [`baseline/call_records/`](./baseline/call_records/README.md) for rollback.
- **`freshness = "2m0s"`** matches the target freshness.
- **`data_table_view_state`** and dashboard `stages`/`layout` JSON preserve exact provider serialization so diffs stay minimal and intentional.

## Dashboard & Dataset Improvements

### 1. Partition All Six QoE Grades (`Critical` Included)

**Defect:** Legacy KPI tiles partitioned `pct_good` (`Excellent + Good`), `pct_poor` (`Poor + Fair`), and `pct_unknown` (`Unknown`), omitting **`Critical`**. Whenever any call graded `Critical`, the three tiles summed to `< 100%`.

**Fix:** Card 5 counts `qoe_grade = "Poor" or "Fair" or "Critical"`, guaranteeing all six grades partition cleanly to 100%.

### 2. One Row Per Call in Every Card

**Defect:** Microsoft Graph re-sends a call record whenever `lastModifiedDateTime` advances. Grouping by `(call_id, 30m send bucket)` yields duplicate rows for updated calls, causing naive sums/averages to double-count them and push grade percentages above 100%.

**Fix:** Prefix every dashboard card (and external consumer query) with this deterministic rank keeping only the newest `_c_bucket` per `call_id` inside the query window:

```opal
make_col _dedup_rank: window(row_number(), group_by(call_id), order_by(desc(_c_bucket)))
filter _dedup_rank = 1
drop_col _dedup_rank
```

Keeping deduplication at query time avoids forcing an expensive multi-hour lookahead `window()` inside the streaming dataset transform.

### 3. Volume & Freshness Health Tiles (Upstream Outage Visibility)

External upstream outages — such as the **public Microsoft Graph outage** affecting call-record delivery — can cause call volume to plummet while legacy KPI tiles stay falsely green (empty threshold lists with hardcoded green defaults).

Two fixed-window tiles in the top row expose both **partial** and **full** upstream drops regardless of the dashboard picker:

- **Calls vs Same Hours Last Week (`stage-mtvolwow`, Past 4 hours):** Compares complete call volume (e.g., ended 90 min to 3 h ago) against `timewrap 7d` (ranking by `call_id, period_index`). Turns red below your configured drop floor (illustrative starter: `25%`, matching a `25%–400%` volume band).
- **Minutes Since Newest Call Ended (`stage-mtfresh1`, Past 24 hours):** `query_end_time() - max(call_end)`. Turns red above your cadence wait threshold (illustrative starter: `90 min`; shows `1440` when zero calls arrive in 24 h).

The six existing KPI tiles use neutral `Default` color until an owner ratifies domain-specific thresholds.

### 4. Call-Level Grading from `avg_qoe_score`

**Defect:** Applying `any_not_null(qoe_grade)` across all media streams picks arbitrary stream rows lacking network metrics (e.g., unidirectional video/screen-share layers), inflating `% Unknowns` and under-reporting `data_completeness = "Full"`.

**Fix:**
- Only streams with `>= 2` of `{RTT, jitter, packet loss}` receive a `qoe_score`.
- Stage 2 aggregates `avg_qoe_score: avg(qoe_score)` and `max(metrics_available)` across streams.
- `qoe_grade` is assigned once per call from `avg_qoe_score` using the `Thresholds` reference table; `Unknown` occurs only when zero streams report `>= 2` metrics. Breach counters (`rtt_breaches`, `packet_loss_breaches`, `jitter_breaches`) continue counting every stream.

### 5. Extended Call-Quality Fields, Site Tag & AI SRE Context

Stage 2 projects additional Microsoft Graph diagnostics (null until the collector emits them):

| Column | MS Graph Field | Meaning |
| --- | --- | --- |
| `avg_audio_degradation` | `averageAudioDegradation` | Average audio quality loss in MOS points (`0` = no degradation) |
| `max_packet_loss_pct` | `maxPacketLossRate` | Peak packet loss across streams (%) |
| `max_audio_network_jitter_ms` | `maxAudioNetworkJitter` | Peak audio jitter over a 20 s window (ms) |
| `avg_concealed_samples_pct`, `max_concealed_samples_pct` | `averageRatioOfConcealedSamples`, `maxRatioOfConcealedSamples` | Concealed audio ratio (%) |
| `fec_used_streams` | `isAudioForwardErrorCorrectionUsed` | Count of streams using FEC |
| `avg_post_fec_loss_pct` | `postForwardErrorCorrectionPacketLossRate` | Residual packet loss after FEC (%) |
| `total_packets` | `packetUtilization` | Total packets across all streams |
| `caller_`/`callee_` `delay_event_pct`, `received_quality_event_pct`, `sent_quality_event_pct`, `bandwidth_low_event_pct` | `callerNetwork`/`calleeNetwork` `*EventRatio` | Endpoint-observed impairment shares (%) |
| `caller_`/`callee_` `wifi_signal_strength`, `wifi_band`, `wifi_channel`, `wifi_radio_type` | Wi-Fi diagnostics | Signal strength (%) and radio metadata (null when wired) |

`teams/ms_teams/correlation_tags.tf` attaches the shared `site_code` tag to `caller_site_coded` and `callee_site_coded`. Video/screen-share quality, BSSID/DNS suffix, and user identities are intentionally omitted pending privacy review.

### 6. Retaining Long & Late-Arriving Calls (`max_time_diff:16h`)

Observe defaults `set_valid_from` / `set_valid_to` to `max_time_diff:1h`, silently dropping calls longer than 1 hour or delayed by upstream catch-up runs. Setting `max_time_diff:16h` (illustrative starter trade-off) captures full workday calls plus tail arrival lag without incurring the higher transform scan cost of `32h`. Benchmark transform credits on a 30-minute window in your own tenant before tuning further, then re-run "Accelerate full range" after apply.

### 7. Prod Sender & Token Isolation

Run only the prod collector against `MS_Teams` using a dedicated Key Vault secret (`<KEY_VAULT_PROD>/ms-teams-runtime-observe-host-token`; Graph secret in `<KEY_VAULT_PROD>/ms-teams-runtime-graph-client-secret`). Stage 2 starts with:

```opal
filter DATASTREAM_TOKEN_ID = "${prod_token_id}"
```

passing only the non-secret `ds...` token ID (`var.ms_teams_prod_token_id`, e.g., `dsExampleMsTeams01`). Disable obsolete dev token copies after prod cutover so test traffic cannot leak into curated datasets.

### 8. Site Quality Rollup (`MS_Teams/Site_Quality_30m`)

Derived PII-free dataset rolling call quality into 30-minute site buckets (`MS Teams/Call Records` + `SDWAN/Sites`):
- Each call counts once per distinct endpoint site (`caller_calls` retains caller-only count).
- Columns: `site_code`, `calls`, `caller_calls`, `poor_calls` (Poor + Critical), `poor_call_pct`, `unknown_calls`, `unknown_pct`, `avg_qoe_score`, `site_region`, `site_type`.
- Shared correlation tag `site_code` + Viewer grant for `svc-platform-correlation`.
- Exclude `SHARED SERVICES` / VPN egress sites (`MHDAT01`, `CSDAT01`) and Business Partner sites from facility monitors so remote-worker gateway calls do not skew campus alarms. Monitor poor-call share rather than raw call count because CIDR table updates can swing daily per-site call counts significantly.

## Apply / Rollout & Rollback

1. Review `terraform plan` in CI (confirm adopt-not-recreate: zero destroys).
2. Merge via the gated `prod` GitHub Environment (`terraform_observe_apply`).
3. Verify the three KPI tiles sum to 100% and both health tiles render live data.
4. **Rollback:** Remove `import {}` blocks / `terraform state rm` to detach cleanly without deleting live objects, or restore Stage 2 OPAL from [`baseline/call_records/`](./baseline/call_records/README.md).

## Phase 2 — Externalized Classification Tables

Classification rules live in CSV-backed reference tables (`infra/prod/teams/ms_teams/reference_tables.tf`, `infra/prod/reference-tables/*.csv`):
- **QoE scoring constants** (`Call Records QoE Thresholds`): RTT/loss/jitter bounds, weights, grade bands, RFC-3550 breach limits (`SiteScope="ALL"`).
- **Network classification** (`Call Records Network Classification`): longest-prefix-wins CIDR -> `network_type` lookup replacing inline `starts_with` ladders.

Update CSVs via PR without editing OPAL or triggering full dataset rematerializations.
