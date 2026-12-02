# MS Teams ingestion + Call Records -> Terraform

Brings the **MS Teams voice-quality feature** under Terraform management by
adopting the existing UI-created objects via **config-driven `import` blocks**
(adopt-not-recreate), and fixes one dashboard defect. Nothing is recreated; the
plan is validated read-only and the apply is gated (see below).

No Observe API tokens, datastream tokens, or other secrets appear in this repo —
only non-secret identifiers (object OIDs and the tenant/customer id
`000000000000`).

## What this adopts

| Object | Terraform address | Import id | Kind | Plan |
|---|---|---|---|---|
| `MS_Teams` datastream | `module.ms_teams.observe_datastream.ms_teams` | `<MS_TEAMS_DATASTREAM_ID>` (synthetic `41000050`) | Datastream (ingestion) | import, **0 change** |
| `MS Teams/Call Records` | `module.ms_teams.observe_dataset.call_records` | `<CALL_RECORDS_DATASET_ID>` (synthetic `41000023`) | Dataset (2-stage OPAL) | import + **QoE/network refactor** |
| `MS Teams Overview` | `module.ms_teams.observe_dashboard.ms_teams_overview` | `<MS_TEAMS_DASHBOARD_ID>` (synthetic `41000053`) | Dashboard (14 cards at import; 16 since 2026-11-12) | import, **1 change** (bug fix) |

Full validated plan (local, read-only, no apply):

```
Plan: 3 to import, 2 to add, 2 to change, 0 to destroy.
```

## Lineage

```
MS_Teams datastream (<MS_TEAMS_DATASTREAM_OID>)
  -> MS_Teams backing dataset (observe_datastream.ms_teams.dataset, Event; datastream-owned)
     -> MS Teams/Call Records (<CALL_RECORDS_DATASET_OID>)   [+ SDWAN/Sites CIDRs]
        -> MS Teams Overview dashboard (<MS_TEAMS_DASHBOARD_OID>)
```

The datastream **owns** its backing dataset (schema-on-read); the backing
dataset is referenced through `observe_datastream.ms_teams.dataset` and is
**not** `resource`-managed (repo critical rule). `SDWAN/Sites` is referenced via
`regex("^o:::dataset:[0-9]+", var.sdwan_sites_oid)`.

## How the import was made plan-clean

The datastream and dashboard adopt with **0 drift**; the Call Records dataset
adopts the current inline pipeline and then applies the Phase 2 refactor. Each
difference from a naive import was reconciled:

- **OPAL fidelity.** Stage 1 (`opal/call_records_stage1_cidrs.opal`) stays
  byte-identical to live. Stage 2 (`opal/call_records_stage2_main.opal`) is the
  live pipeline with the classification refactor applied (UTF-8 preserved -- the
  comments contain box-drawing characters); the pre-refactor version is kept
  verbatim under `baseline/call_records/` for rollback.
- **Input pinning.** `SDWAN/Sites` is bound to the unversioned OID extracted via
  `regex("^o:::dataset:[0-9]+", var.sdwan_sites_oid)` (a plain versioned OID
  would drift on every upstream dataset publish).
- **`freshness = "2m0s"`** matches the live target freshness.
- **`data_table_view_state`** (UI column formatting) is adopted verbatim from
  `call_records_view_state.json` -- the provider treats it as opaque.
- **Dashboard `stages`/`layout`** are the provider's own serialization captured
  verbatim into `dashboards/ms_teams_overview.{stages,layout}.json`, so the only
  dashboard diff is the intentional fix below.

## The dashboard fix

**Defect:** the MS Teams Overview dashboard has three QoE-grade KPI tiles that
are meant to partition all calls -- `pct_good` (Excellent+Good), `pct_poor`
(Poor+Fair), `pct_unknown` (Unknown). But `qoe_grade` has **six** values
(Excellent, Good, Fair, Poor, **Critical**, Unknown). `Critical` was counted in
**no** tile, so the three percentages summed to **< 100%** whenever any call
graded Critical -- exactly during voice-quality incidents, when it matters most.
The card's own variable name (`poor_or_critical`) shows Critical was intended.

**Fix:** card 5 now counts `qoe_grade = "Poor" or "Fair" or "Critical"`, so the
three tiles partition all six grades and always sum to 100%. This is the only
change; `layout` and the other 13 cards are untouched.

**Evidence (24h live, read-only):** grade distribution Unknown 13133, Excellent
10673, Fair 485, Good 449, Poor 146, Critical 1. Critical is currently tiny
(rounds to 0.0%), so the bug is presently dormant but structurally live; it
resurfaces the moment Critical share is non-trivial.

## One row per call in every card (2026-11-12)

**Defect:** `MS Teams/Call Records` can have more than one row for one
`call_id`. The service sends a call again when Microsoft Graph changes its
`lastModifiedDateTime`, and stage 2 groups by `call_id` in 30-minute bins of
the send time. In 7 days to 2026-11-12, 5,450 of 131,951 calls (4.1%) had 2 or
3 rows. Cards that sum or average rows counted these calls more than once: the
three grade tiles summed to 104.2% (Good 46.7%, Poor 2.4%, Unknown 55.1%).

**Fix:** every card now starts with the same 3 lines, which keep one row for
each `call_id` in the query window: the row with the highest `_c_bucket`. That
column is the 30-minute bin of the send time from the stage 2 `timechart`, so
the highest value is the newest send, which carries the newest Graph version.
`(call_id, _c_bucket)` is unique (7 days to 2026-11-12: 135,479 keys, none with
more than one row), so the choice is deterministic and every card keeps the same
row for a call.

```
make_col _dedup_rank: window(row_number(), group_by(call_id), order_by(desc(_c_bucket)))
filter _dedup_rank = 1
drop_col _dedup_rank
```

With the fix, the same 7 days give 131,919 rows for 131,919 calls, and the
three grade tiles sum to 100% (45.8%, 2.3%, 51.9%). The duplicate rows are
almost the same: only 76 of the 5,450 calls had two different grades.

**Why not in the dataset:** a newest-version filter in stage 2 needs
`window(..., frame(ahead: 8h))`. That makes each run of the transform read about
8 hours of input instead of about 30 minutes. The dataset used 45.85 transform
credits in the same 7 days. The cards are query-time, so their cost does not
grow with the transform. A consumer outside this dashboard must add the same 3
lines.

## Health tiles (2026-11-12)

**Defect:** on 2026-11-12 MS Graph delivered almost no call records from about
12:00 UTC, but the dashboard stayed green. The six KPI tiles had an empty
threshold list with a fixed green starting color, so they could never change
color, and no tile compared the volume with normal or showed data age.

**Fix:**

- Two new tiles in a new top row. Both keep one row per `call_id` (the
  `_c_bucket` rank above) and use a fixed card time range, so the dashboard
  time range does not change them.
  - **Calls vs Same Hours Last Week** (`stage-mtvolwow`, card time Past 4 hours):
    calls that ended 90 minutes to 3 hours ago (complete data; the MS Teams
    cadence wait is 90 minutes) as a percentage of the same window 7 days
    earlier. `timewrap 7d` reads the earlier week; the rank groups by
    `call_id, period_index`. Red below 25% (the low end of the MS_Teams volume
    band, 25% to 400%), green otherwise. A week with 0 calls gives 0% (red).
  - **Minutes Since Newest Call Ended** (`stage-mtfresh1`, card time Past 24
    hours): query end time minus the newest `call_end`. Red above 90 minutes
    (the MS Teams cadence wait), green otherwise. No call in 24 hours shows
    1440.
- The six existing KPI tiles change from a fixed green to the neutral
  `Default` color, and their color field is now the tile's own value (two tiles
  pointed at a column that does not exist). No platform threshold exists for
  call count, call duration or QoE; QoE colors wait for the MS Teams owner.

**Evidence (Prod, read-only):**

- Volume tile at 2026-11-12T18:43Z: 11 calls against 3,539 a week before, 0.3%
  (red). Hourly, the same ratio was below 25% in 0 hours from 2026-11-06 to
  2026-11-11 (lowest 36.1%) and in 8 hours on 2026-11-12.
- Freshness: in 30-minute arrival bins of the raw `MS_Teams` datastream, the
  newest call that arrived ended at most 51 minutes before the bin end from
  2026-11-04 to 2026-11-11; 0 bins above 90 minutes. On 2026-11-12, 6 bins
  were above 90 (up to 218 minutes). At 18:43Z the tile shows 46 minutes
  (green): a few records still arrive, so the volume tile is the signal for a
  partial outage and the freshness tile for a full stop.

## Call grade from the call score (2026-11-20)

**Defect:** the `% Unknowns` tile showed about 52% of calls as `Unknown`, but
96% of those calls had an `avg_qoe_score`. Stage 2 graded each stream and then
the `timechart` took `any_not_null(qoe_grade)`, which is the grade of one
random stream. MS Graph sends many streams with no network metrics (for
example the `callerToCallee` stream of every `main-videoN` layer, and many
`data` and `applicationsharing-video` streams). Those streams have the grade
`Unknown`, and `Unknown` is not null, so it was often the grade of the call.
`data_completeness` had the same defect: only 87 of 24,128 calls showed `Full`.

**Fix:**

- A stream with fewer than 2 of RTT, jitter and packet loss gets no
  `qoe_score`. Streams are not graded one by one.
- The `timechart` keeps `avg_qoe_score: avg(qoe_score)` and adds
  `max(metrics_available)`.
- After the `timechart`, `qoe_grade` comes from `avg_qoe_score` and the
  `grade_*_min` bands of the `Thresholds` reference table. A call is `Unknown`
  only when no stream has 2 or more metrics. `data_completeness` comes from the
  stream with the most metrics.

**Evidence (24h live on 2026-11-20, full stage 1 + stage 2 run through the
query API with the same inputs, dashboard row rank applied):**

| | Before | After |
|---|---|---|
| Calls | 24,128 | 24,194 |
| `Unknown` | 12,507 (51.8%) | 633 (2.6%) |
| Excellent + Good | 11,088 (46.0%) | 23,356 (96.5%) |
| Fair + Poor + Critical | 533 (2.2%) | 205 (0.8%) |
| `data_completeness = "Full"` | 87 | 11,687 |
| Average `avg_qoe_score` | 9.68 | 9.68 |

The grade now shows the call average, so one poor stream in a good call does
not make the call Poor. The breach counts (`rtt_breaches`,
`packet_loss_breaches`, `jitter_breaches`) still count every stream.

## Call quality fields, site tag and skills (2026-11-20)

**Why:** MS Graph sends more call-quality data than stage 2 used. These fields
tell why a call was poor (network, Wi-Fi or device) and let other teams find
MS Teams calls by site. The service (`telemetry-collector-msteams`)
must send them first; until its release they are null.

**New columns on `MS Teams/Call Records` (one row per call):**

| Column | MS Graph field | Meaning |
|---|---|---|
| `avg_audio_degradation` | stream `averageAudioDegradation` | Average loss of audio quality from network loss and jitter, in MOS points (0 = no effect). |
| `max_packet_loss_pct` | stream `maxPacketLossRate` | Highest packet loss of any stream, in percent. |
| `max_audio_network_jitter_ms` | stream `maxAudioNetworkJitter` | Highest audio jitter in a 20-second window, in ms. |
| `avg_concealed_samples_pct`, `max_concealed_samples_pct` | stream `averageRatioOfConcealedSamples`, `maxRatioOfConcealedSamples` | Audio that the client had to fill in because packets were lost, in percent. |
| `fec_used_streams` | stream `isAudioForwardErrorCorrectionUsed` | Streams that used forward error correction (the client repaired loss). |
| `avg_post_fec_loss_pct` | stream `postForwardErrorCorrectionPacketLossRate` | Packet loss after the repair, in percent. |
| `total_packets` | stream `packetUtilization` | Packets in all streams of the call. A stream with few packets has no RTT or jitter. |
| `caller_`/`callee_` `delay_event_pct`, `received_quality_event_pct`, `sent_quality_event_pct`, `bandwidth_low_event_pct` | `callerNetwork`/`calleeNetwork` `delayEventRatio`, `receivedQualityEventRatio`, `sentQualityEventRatio`, `bandwidthLowEventRatio` | Part of the call (worst media, in percent) where the endpoint itself saw network delay, poor received or sent audio, or low bandwidth. |
| `caller_`/`callee_` `wifi_signal_strength` | `wifiSignalStrength` | Lowest Wi-Fi signal of the call, in percent. Null when wired. |
| `caller_`/`callee_` `wifi_band`, `wifi_channel`, `wifi_radio_type` | `wifiBand`, `wifiChannel`, `wifiRadioType` | Wi-Fi band (2.4, 5 or 60 GHz), channel and radio (802.11a/b/g/n/ac/ax). |

**Site correlation tag:** `teams/ms_teams/correlation_tags.tf` puts the
`site_code` correlation tag on `caller_site_coded` and `callee_site_coded`, the
same tag as `SDWAN/Sites` and ControlUp. `#site_code` on this dataset coalesces
the two sides; filter on the two columns when the side matters.

**Skills:** AI SRE glossary/skill definitions add the `Critical` grade and document
that `Unknown` means no stream with 2 or more metrics. Site-health correlation
reads the evidence for every endpoint of the call that is at the
site (caller, callee or both) and splits the poor calls into: network events at
the site endpoint, no events at the site endpoint (not proof of a device cause,
because the other endpoint also counts in the score) and no evidence.

**Evidence (24h live on 2026-11-20, full pipeline through the query API):**
the extended pipeline compiles; 24,854 calls, `Unknown` 646 (2.6%, same as
before); `total_packets` is set on 23,906 calls; the other new columns are
null until the service release.

**Not added:** video and screen-share quality, device glitch ratios, user
feedback, BSSID and DNS suffix (privacy review first), participant and
organizer identities (personal data).

## Keep long and late calls: `max_time_diff:16h` (2026-11-23)

**Defect:** stage 2 ended with `set_valid_from call_start` and
`set_valid_to call_end` with no options, so the default `max_time_diff` of 1h
applied. The input time of a row is the 30-minute send bucket of the
`timechart`. Observe drops every row whose new time is more than 1h from it.
So a call was kept only if it was sent less than 1h after it started: long
meetings and late sends were lost.

**Evidence (prod, read-only, 2026-11-23):**

- Kept rows: (send bucket start − call start) is at most 1.0h in all 567,063
  Call Records rows of 30 days, so this rule is the one that drops calls.
  (bucket end − call end) is always smaller, so `set_valid_to` is not the
  binding limit.
- Raw `MS_Teams` has 687,359 distinct calls from 2026-10-25 to 2026-11-22;
  Call Records has 540,343 of them (78.6%). Normal days kept 80-84%;
  2026-11-12 (Exchange incident, late sends) kept 48.3% (16,237 of 33,616).
- On 2026-11-10, calls of 1h or longer kept 0-20%; calls sent more than 2h
  after they ended kept 0%; short calls sent within 30 min kept 95%.

**Raw `MS_Teams`, 2026-10-24 to 2026-11-22 (689,145 distinct calls):**

| Measure | Value |
|---|---|
| Duration above 4h / 8h / 10h / 12h | 2,336 / 440 / 237 / 181 calls (0.34% / 0.064% / 0.034% / 0.026%) |
| Longest duration | 25.55h |
| Lag after call end at the first send: P99 / P99.9 / max | 2.25h / 4.46h / 28.8h |
| (send bucket start − call start) at the first send: P99 / P99.9 / max | 3.50h / 7.06h / 28.95h |

Some people keep one call open for the whole work day. Many 24h+ calls get
their first send while they are still open, so their age at the first send is
only 3-8h.

**Choice: 16h** on both lines. A 12h work-day call plus the P99.9 send lag
(4.5h) is about 16.5h. Calls kept by the model (first send only, so a lower
bound):

| `max_time_diff` | Normal days | 2026-11-12 | All 30 days |
|---|---|---|---|
| 1h (before) | 66.7% (measured 80-84%) | 41.2% (measured 48.3%) | 65.5% (measured 78.6%) |
| 4h | 99.52% | 95.79% | 99.34% |
| 14h | 99.977% | 99.88% | 99.973% |
| **16h** | **99.990%** | **99.94%** | **99.988%** |
| 32h | 100% | 100% | 100% |

**Limit:** a call whose first send is more than 16h after it started is still
dropped. These are catch-up sends of 16-30h (the 6-hourly catch-up run with a
30h lookback) and calls longer than about 16h that are sent after they end:
about 0.01% of calls, more on incident days. 32h keeps them, but each
transform run then reads about twice as much input and the probe runs took
3-5 times longer, so it is not used.

**Cost check:** the real stage 1 + stage 2 pipeline ran for one 30-minute
output window, 2 times for each value. Wall time per run: default 34-45s, 4h
52-78s, 16h 57-74s, 32h 149-252s. 16h costs about the same as 4h. The
measured transform credits per day before and after the apply are recorded
after the apply.

After the apply, Observe re-materializes the dataset and the accelerated range
starts again from about 1 day back; run "Accelerate full range" again for the
history (the 2026-11-23 30-day backfill used about 9 credits).

## Prod sender and token filter (2026-11-24)

**Before:** only the dev `ms-teams` pod sent to the `MS_Teams` datastream
(Helm `values-dev.yaml`); stage and prod were disabled. One ingest
token sent every row: token ID `dsExampleMsTeams01`.

**Sender:** the prod `ms-teams` pod is the primary sender. It uses the same ingest token, stored in
`kv-healthops-prod/ms-teams-runtime-observe-host-token`, so the token ID does not
change. The dev pod keeps running with `OBSERVE_ENABLED: "false"`.

**Filter:** stage 2 starts with
`filter DATASTREAM_TOKEN_ID = "${prod_token_id}"`, matching standard per-environment
isolation across curated datasets. The root configuration owns `var.ms_teams_prod_token_id` and
passes it to the `ms_teams` module; the module variable accepts only the token
ID (`ds...`), never the full `id:secret` token. A future test token on the same
datastream does not add rows to Call Records. If
the prod token is rotated, update that one value in the same change.

Every row in the raw dataset has this token ID, so the filter removes no rows
today. The apply re-materializes Call Records and resets its accelerated
range; run "Accelerate full range" (30 days) after it.

**Graph app registration:** store the Graph client secret in Key Vault (`kv-healthops-prod/ms-teams-runtime-graph-client-secret`).

**Dev token copies disabled (2026-11-24):** after the prod pod sent its first
rows (16:16Z), `kv-healthops-dev/observe-msteams-host-token` and
`kv-healthops-dev/ms-teams-runtime-observe-host-token` were disabled, not
deleted (tag `reason=disabled-2026-11-24-prod-sender-only`; the engineering lead approved).
To roll back, enable them again. The source tag of the prod copy points to the
disabled dev secret: a future token rotation updates
`kv-healthops-prod/ms-teams-runtime-observe-host-token` directly.

## Site quality: `MS_Teams/Site_Quality_30m` (2026-11-24)

A derived dataset that makes Teams call quality a site signal, with no
personal data. Inputs: `MS Teams/Call Records` and `SDWAN/Sites`.

- **Bucket:** 30 minutes of the call start (`make_event`, then one row per
  `call_id`), because the trend template uses 30-minute buckets.
- **Site rule:** a call counts once at each distinct site of its two ends
  (once when both ends are at the same site), as in the AI SRE skills.
  `caller_calls` keeps the caller-only count.
- **Columns:** `site_code`, `calls`, `caller_calls`, `poor_calls` (Poor and
  Critical), `poor_call_pct`, `unknown_calls`, `unknown_pct`,
  `avg_qoe_score`, `site_region`, `site_type`. No names, user IDs, call IDs or
  IPs. The region column is `site_region`, because the trend template adds
  `region` with its own lookup.
- **Access:** correlation tag `site_code`; the authoritative ACL; Viewer for
  the read-only correlation relay (`svc-platform-correlation`).
- **History:** run "Accelerate full range" (30 days) after the create.
- **Trend monitor:** `MS_Teams/Site Poor Call Trend`, evaluated in shadow mode
  before alert activation.

Measured on 30 days (example baseline window): 0.12% Poor or
Critical, 2.5% Unknown; per site and 30-minute bucket on weekday business
hours, median 2 calls and p90 11; 93% of a bucket's calls are present 90
minutes after the bucket end and 98.7% after 150 minutes. Sample hospital and
campus sites (`WSMED01`, `WSCAMP2`, `WSCAMP3`) can be monitored directly.

**Value:** a confirmatory signal for campus hospital sites in business
hours. Data-center/VPN egress sites (`MHDAT01`, `CSDAT01`, region `SHARED SERVICES`) capture
remote/hybrid gateway calls; monitors typically exclude `SHARED SERVICES` and Business Partner sites.

**Known risk:** per-site call counts change up to 4x by day because of site
coding (the `SDWAN/Sites` CIDRs), not traffic (non-data-center site calls:
1,973 on 2026-11-16, 8,320 on 2026-11-18). The monitor uses the poor-call
share, not the volume. Check the `SDWAN/Sites` CIDR history for 2026-11-16
and 2026-11-17 before promotion; this does not block shadow.

## Apply / rollout (gated -- do NOT apply before review)

1. Review the `terraform plan` on the PR (CI posts it): confirm **4 to import,
   2 to add, 2 to change, 0 to destroy** -- the 2 creates are the reference
   tables, and the 2 changes are the dataset (QoE + network refactor) and the
   dashboard (card 5).
2. Merge is gated by the `prod` GitHub Environment; the
   `terraform_observe_apply` workflow performs the import + the dashboard fix on
   apply. No local apply is run.
3. After apply, confirm the three KPI tiles sum to 100% on a window containing
   Critical calls.

## Rollback

Remove the `import {}` blocks and the resource files, or
`terraform state rm` the four addresses; the live objects are unaffected by
removing them from state. To revert only the dashboard fix, restore card 5 to
`"Poor" or "Fair"` (dashboard version history also retains the prior form).

## Phase 2 — externalize the classification

With Call Records under Terraform, stage 2 is refactored so its hard-coded
classification lives in reference tables (`infra/prod/teams/ms_teams/reference_tables.tf`,
`infra/prod/reference-tables/*.csv`) instead of inline OPAL — the point of:

- **QoE scoring constants** (`Reference Tables/MS Teams/Call Records QoE Thresholds`):
  RTT/loss/jitter score bounds, composite weights, grade bands, and RFC-3550
  breach limits, joined on a constant `SiteScope="ALL"` row.
- **Network classification** (`Reference Tables/MS Teams/Call Records Network
  Classification`): the caller/callee IP-prefix → `network_type` map, applied
  via a longest-prefix-wins lookup (3-/2-/1-octet + IPv6 prefixes, coalesced
  most-specific-first) that replaces the inline `starts_with` ladder.

Editing a CSV + re-applying now changes classifications with **no dataset OPAL
edit and no re-materialization**. Both refactors are verified output-equivalent
to the previous inline logic against 24h of live data (**0 mismatches** on the
per-metric/composite QoE scores and on the network algorithm). The original
pipeline is snapshotted in `baseline/call_records/` for rollback.

The plan therefore shows **2 reference tables to create** and the **dataset
updated in-place** (adopt current inline → apply the refactor), on top of the
Phase 1 imports and the dashboard fix:

```
Plan: 4 to import, 2 to add, 2 to change, 0 to destroy.
```

### Deferred (V3)
`call_side_classification` still derives from the (now table-sourced)
`network_type` labels inline; and site-specific classification overrides can be
added later as extra `SiteScope` / prefix rows without an OPAL edit.
