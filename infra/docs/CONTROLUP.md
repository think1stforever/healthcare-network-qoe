# ControlUp curated Observe datasets

Implementation and precedent notes for the curated ControlUp datasets defined in
[`infra/prod/teams/controlup/datasets_custom.tf`](../prod/teams/controlup/datasets_custom.tf) with OPAL under
[`infra/prod/teams/controlup/opal/`](../prod/teams/controlup/opal). V1 derives curated datasets from the **existing raw
ControlUp Scout records**; it does not change upstream ingestion or the raw
records, and infers no facility Site Codes.

No Observe API tokens, datastream token values, or other secrets appear in this
repo. Pipelines scope to ControlUp with `var.controlup_datastream_id` (default placeholder
`41000022`), never the datastream token.

## Inspected source (lineage)

| Object | Value |
|---|---|
| Datastream | `ControlUp` — `o:::datastream:<CONTROLUP_DATASTREAM_ID>` |
| Backing dataset (input) | `ControlUp` — `data.observe_dataset.controlup_raw.oid`, Event kind |
| Reference | `data.observe_dataset.controlup_raw` (read-only; datastream-owned) |
| Payload shape | records nested at `FIELDS.records[]`, one array per observation |
| Discriminator | `record_type` ∈ `controlup_scout \| controlup_hive \| controlup_test \| controlup_alert` |

Raw field names were taken from live data, re-sampled from **today's** post-merge
DEV egress (not a stale 30-day window). Note the authoritative names differ from
the story's prose: the subtype discriminator is **`sub_type`** (not "subtype");
the alert counter is **`state_count`** (not "stateCount").

## Curated datasets

| Dataset | Kind | Key / grouping | Notes |
|---|---|---|---|
| `ControlUp/Static/Scout` | Resource | `primary_key(scout_id)` | Shared. `hives[] = [{id, kind}]` = scout→hive membership across Custom/Cloud. `tags[]` carries ControlUp Scout tags (e.g. `applicationID=…`, `ehrApp=…`, `assignment_group=…`) for relating Scouts to other Observe data. `application_id`, `assignment_group` and `incident_priority` hold the value of the `applicationID`, `assignment_group` and `incident_priority` tags as string columns, so you can filter and group without parsing `tags[]`. A column is null when the Scout does not carry the tag (`incident_priority` is a text value such as `5`). `approved` is `true` for a Scout in the ingestion allowlist and `false` for a live Scout that is not (a new Scout that needs a reviewed allowlist entry). `status_reason` says why an `offline` Scout is offline: `missing_from_inventory`, `disabled_in_inventory`, `type_or_subtype_mismatch` or `disabled_in_allowlist`. Both are null on records collected before the service emitted them. `enabled` is the approval decision (the ingestion allowlist's on/off flag; for a Scout that is not approved it is the inverse of ControlUp's disabled flag). `status` is `online` or `offline`, reconciled against the live ControlUp inventory every cycle: an approved Scout is `online` only when it is enabled, present in the inventory, enabled there, and still matches its approved type and subtype. `enabled = true` with `status = offline` marks an approved Scout that is not confirmed online under its approved configuration: it is not running, is missing from the inventory, is disabled there, or its type or subtype changed. `status` is null on records collected before the service emitted it. |
| `ControlUp/Static/Hive` | Resource | `primary_key(hive_type, hive_id)` | Shared. Preserves the Custom/Cloud namespace distinction; Cloud hives carry `slug`. Enriched with `site_code` / `facility_name` / `site_state` / `location_type` / `server_host` parsed from the Hive name (execution-location identity). |
| `ControlUp/Alert` | Event | none (at-least-once) | Shared. Raw `state_count` preserved; no provider alert-trigger PK inferred. |
| `ControlUp/Static/Scout_Site` | Resource | `primary_key(site_code)` | Shared (renamed from `ControlUp/Site`). Scout Site↔Scout relation parsed from Hive names: `site_code` (7-char `[STATE][FACILITY]`, or cloud region slug), `facility_name`, `site_state`, `location_type ∈ {facility, datacenter, cloud_region}`. Coverage: 35 facilities + 3 datacenters + 17 cloud regions. Cross-correlates to `SDWAN/Sites` on `site_code` (shared tag). |
| `ControlUp/Test/<Name>` ×12 | Event | one per `sub_type`, nested under the `Test/` folder | Leaf display names (capitalized tokens, acronym caps): Net_HTTP, Net_Ping, Net_Traceroute, Net_DNS, Entra_ID, Shell, MS_Teams, Mail, Site_Load, Citrix_Gateway, Citrix_Storefront, Web_Transactions. Underlying `sub_type` value is unchanged (e.g. `net_http`) — only the display name is styled. One row per `test_id`: the first arrival of a ControlUp result is kept (see below). |

### Environments and duplicate Test results (2026-11-23)

The ControlUp service runs in dev, stage and prod, and all three send to the
same datastream, each with its own ingest token (per-environment token-ID isolation). Every row carries the ID
part of its token in `DATASTREAM_TOKEN_ID`. Every dataset above starts with:

```
filter DATASTREAM_TOKEN_ID = "${prod_token_id}"
```

`prod_token_id` is configured via `var.controlup_prod_token_id` and passed to the `controlup` module in
[`infra/prod/teams.tf`](../prod/teams.tf). It is the ID of the token in Key
Vault `kv-healthops-prod`, `controlup-host-api-token` (`dsExampleControlup01`).
All ControlUp data before 2026-11-23 was sent with that token, so the history
stays. If the prod token is rotated, update that one value. Dev and stage use
their own tokens in `kv-healthops-dev` and `kv-healthops-stage`, so their samples
never reach the curated datasets. Each payload also carries a top-level
`deployment_environment` field (service PR #22, the Contract 6 attribute) for
ad-hoc queries on the raw datastream.
The service delivers at least once: each Test window overlaps the previous one
by 5 minutes, and a restart replays the last slot. Each `ControlUp/Test/*`
dataset therefore keeps exactly one row per `test_id`: the first arrival, then
the first position in that payload, because two copies can share one bundle
(`window(min(...), group_by(test_id), frame(back:1m, ahead:1m))` twice; copies
of one result share `test_time`). Live check, Net_HTTP 2026-11-23 16:00-20:30 UTC:
35,971 rows for 20,674 results before, 20,674 rows after. Rows without a
`test_id` are kept. Alerts are not de-duplicated (no stable provider ID).

### Why twelve Test datasets (the currently-ingested subtypes)

The AC scopes Test datasets to "each distinct ControlUp Scout subtype **currently
ingested**". The authoritative set is the ingestion service's telemetry allowlist
(`model/telemetry.go` → `TelemetryTypeForControlUpSubType`): the 6 network
subtypes, the 3 application subtypes (Teams, Mail, Site Load) added
(merged **2026-08-17**), and the 3 EUC/application subtypes
(Citrix Gateway, Citrix StoreFront, Web Transactions) added by the
egress expansion (merged **2026-08-18**). Each was verified against live DEV AKS
egress (`controlup_test`):

```
controlup_test sub_type counts (DEV):
  2026-08-17, last 8h:
    net_http 51,422 | net_ping 50,698 | net_traceroute 11,412 | net_dns 3,432
    entra_id 3,588  | shell 160       | ms_teams 1,196       | mail 52 | siteload 1,794
  2026-08-18, first cap-1500 Test cycle (~20 min):
    citrix_storefront 703 | web_transactions 52 | citrix_gateway 26
```

> A 30-day window is misleading here: Teams/Mail/Site Load only began emitting
> after the 2026-08-17 merge, and Citrix/Web Transactions after the 2026-08-18
> deploy, so all are absent from historical samples. The DEV pod
> (`healthops/controlup-ingester`) is the current truth.

`ms_exchange` remains **excluded**: the Exchange Scout (`Microsoft Exchange
Online`) is enrolled and arrives as a `controlup_scout` record, but its Test
executions are emitted as **child `network/net_ping`** runs, not as a distinct
`ms_exchange` Test record. Those measurements are already captured under `net_ping`
(with Exchange parent context retained on the record), so a dedicated
`ControlUp/Test/MS_Exchange` dataset would be permanently empty. The Citrix / Web
Transactions records carry **only safe projected metrics** (Citrix
session/auth/connection timing; Web Transactions browser/workflow timing) — the
ingestion service applies a positive metric allowlist (`observeMetrics`), so
topology/account fields (`serverName`, `username`, `brokerName`, `catalogName`,
`desktopGroup`, `resource`, `address`, `dest`) never cross the Observe boundary.
Add each remaining sub_type here only once its own `controlup_test` egress is
verified in DEV.

### Failure text on Web_Transactions, Site_Load and Net_HTTP

`ControlUp/Test/Web_Transactions`, `ControlUp/Test/Site_Load` and
`ControlUp/Test/Net_HTTP` also have `fail_reason` and `fail_reason_details`:
the ControlUp failure text of a failed run (for example a step that timed out
or a required string that was not found). The ControlUp service sends them only
when `status = failure` and only for these three subtypes. It collapses
whitespace and control characters, replaces e-mail addresses, credentials,
JWTs, `user=`/`token=`-style values, URL query strings and opaque strings with
`[redacted]`, and cuts the text to 512 characters. Rows before the service
release and the dataset change have nulls. Only these three subtypes get the
columns (`local.controlup_test_fail_reason_subtypes` in
[`datasets_custom.tf`](../prod/teams/controlup/datasets_custom.tf)); the
pipeline of every other Test dataset renders byte-for-byte as before.

All 12 Test datasets read the raw `ControlUp` dataset through a version-free
input (`regex("^o:::dataset:[0-9]+", ...)`). The 9 Test datasets without the
failure-text columns set `rematerialization_mode =
"must_skip_rematerialization"`: an update applies to new data only, and the
apply fails instead of rematerializing. Adding columns cannot skip
rematerialization, so `Web_Transactions`, `Site_Load` and `Net_HTTP` (and
`Observe_Platform/Trend/ControlUp_Test_30m`, which reads `Net_HTTP`) were
rematerialized once when the columns were added (approved in change review).

### Vendor Portal Scouts dashboard

`ControlUp/Vendor Portal Scouts`
([`dashboards_controlup.tf`](../prod/teams/controlup/dashboards_controlup.tf))
reads only the existing `ControlUp/Test/Net_HTTP`, `ControlUp/Test/Web_Transactions`
and `ControlUp/Test/Site_Load` datasets; it changes no dataset. Nine Scouts
(enrolled 2026-12-01) check the Vendor Portal prod UI every 15 minutes from Custom
Hives 1001 (US-WEST-1), 1002 (US-WEST-2) and 1003 (US-CENTRAL-1):

| Scout name prefix | Type / dataset | What the card shows |
|---|---|---|
| `Vendor Portal - Grid Data API - ` | HTTP, `Net_HTTP` | Grid data load time: p50 and p95 `latency_ms` of the `summaryTable` call that fills the home-page grid |
| `Vendor Portal - Grid Load - ` | Web Transactions, `Web_Transactions` | Grid shown: share of runs where the data grid showed rows (one Wait step on `.MuiDataGrid-row`) |
| `Vendor Portal - Site Load - ` | Site Load, `Site_Load` | Page load: p50 contentful paint and full load from `metrics` |

The Web Transactions `latency_ms` is not the grid load time: ControlUp finishes
the page load and its data calls before step 1, so the Grid Data API Scouts give
the grid time. Times are in seconds. The failed-runs table shows the run time and the ControlUp
failure text (`fail_reason`, `fail_reason_details`). Alert thresholds are a separate
story, after two weeks of data.

## Naming / grouping precedent

Existing datasets follow `Package/Dataset`, with curated datasets in the raw
datastream's package — e.g. `ClinicalIoT/Policy_Drops`, `SDWAN/Sites`,
`Wireless/site_health_5m_curated`. ControlUp curated datasets therefore live
under the `ControlUp/` package. No ControlUp curated datasets existed before
this story (verified against the tenant dataset inventory).

Observe has no published dataset-naming standard; the convention is behavioral:
`/` in a dataset name renders as a **folder tree** in the dataset browser, and
the tenant already nests three levels (e.g. `SDWAN/WIP/QoE_LINK_RAW_METRICS`).
ControlUp therefore styles leaf names as **capitalized underscore-delimited
tokens with acronym caps** (matching `Scout` / `Hive` / `Alert`; acronyms
upper-cased — HTTP, DNS, ID, MS) and groups datasets into folders: the three
Resource/dimension datasets under `ControlUp/Static/`, and the 12 per-subtype
Test event datasets under `ControlUp/Test/`. The raw `ControlUp` datastream
dataset stays at the top of the package:

```text
ControlUp                        (raw datastream dataset; also the ControlUp/ folder prefix)
├─ ControlUp/Static/Scout
├─ ControlUp/Static/Hive
├─ ControlUp/Static/Scout_Site
├─ ControlUp/Alert
└─ ControlUp/Test/Net_HTTP … (×12)
```

Renames change only the `name`; the dataset OID (and every correlation tag /
downstream reference keyed on it) is preserved.

## OPAL-pattern precedent

- **Event flatten/extract:** `ClinicalIoT/Policy_Drops` (`o:::dataset:<CLINICAL_IOT_DATASET_ID>`)
  — `make_col records_array: FIELDS."records"` → `flatten_single` → typed
  `make_col` → `set_valid_from options(max_time_diff:4h), <event_time>` →
  `pick_col`.
- **Resource inventory:** `SDWAN/Sites` (`o:::dataset:<SDWAN_SITES_DATASET_ID>`) and
  `SDWAN/Edge Devices` — `pick_col` → `make_resource options(expiry:25h), …,
  primary_key(…)` → `set_label`.

Deviations, with justification:

| Deviation | Justification |
|---|---|
| `filter int64(DATASTREAM_ID) = ${controlup_datastream_id}` instead of hardcoding `DATASTREAM_TOKEN_ID = "<token>"` | Avoids committing a token-like value to source control. The `data`-source input is already ControlUp-scoped, so this is only a defensive guard. Since 2026-11-23 a second filter keeps only the prod token's rows; it uses the non-secret token **ID** (`DATASTREAM_TOKEN_ID`) for environment isolation. |
| `hive_type` normalized to lower-case in every dataset | Test/Alert carry no `hive_type`; `execution_location_type` is the namespace (Test `custom`/`cloud`, Alert upper-case `CUSTOM`). All datasets apply `lower(...)` — including `ControlUp/Static/Hive` on its raw `hive_type` — so the authoritative `(hive_type, hive_id)` composite key stays casing-consistent across joins. Current data is already lower-case; this guards against future casing drift. |
| `scout_id` cast to string everywhere | `scout_id` is a string on Scout/Hive-scope records but an int on Test/Alert; a single string type keeps the join key consistent. |
| `metrics` kept as a JSON string column | Observe rejects a bare `variant` column on dataset save; `string(...)` preserves the full subtype-specific measures as text. Use `parse_json(metrics)` to read fields. Promoting per-subtype keys to typed columns is a future enhancement. |
| Test/Alert `hive_id = coalesce(hive_id, cloud_hive_id)` | Cloud Test/Alert records leave `hive_id` null and carry the id in `cloud_hive_id`. Coalescing yields the correct `(hive_type, hive_id)` value so cloud records still join to `ControlUp/Static/Hive`. |
| Scout `tags` and Hive `slug` retained | `tags[]` (`applicationID=…`, `ehrApp=…`, `assignment_group=…`) are the link keys for relating ControlUp Scouts to other Observe datasets; Cloud Hive `slug` is retained for downstream mapping. |
| `ControlUp/Static/Scout_Site` + Hive `site_code`/`facility_name`/`site_state`/`location_type` parsed from the Hive `name` | The provider Hive name is structured `"<SITECODE> - <Facility> - <Server>"` (custom) or a cloud region (cloud); the 7-char `site_code` is the first delimited segment. This is the authoritative execution/connector location, **not** an inferred end-user Site Code — nothing is guessed from hostnames, addresses, or coordinates. The `EHR ` facility prefix is normalized so `site_code → facility_name` is 1:1 (validated read-only: no `site_code` maps to >1 facility). |

## Join model

- **Test/Alert → Scout:** `scout_id`.
- **Test/Alert → Hive:** composite `(hive_type, hive_id)`, Custom/Cloud namespaces
  preserved. Cloud records source the id from `cloud_hive_id` (coalesced into
  `hive_id`).
- **Test/Alert/Scout → Scout Site:** `hive_id → ControlUp/Static/Hive.site_code →
  ControlUp/Static/Scout_Site.site_code`. `ControlUp/Static/Scout_Site` is keyed by `site_code` and
  classifies each execution location as `facility`, `datacenter`, or `cloud_region`,
  exposing `facility_name` / `site_state` dimensions for tagging and site-level
  rollups (e.g. AI SRE correlation). This is the Hive/connector execution location,
  not an end-user Site Code.
- **Scout Site / Hive → SDWAN/Sites (cross-domain):** the shared `site_code`
  correlation tag links `ControlUp/Static/Scout_Site.site_code` and `ControlUp/Static/Hive.site_code`
  to the canonical `SDWAN/Sites` registry (`o:::dataset:<SDWAN_SITES_DATASET_ID>`), which already
  publishes a `site_code` tag. Validated read-only (7-day window): **all 38 physical
  ControlUp sites (35 facilities + 3 datacenters) resolve in `SDWAN/Sites`**; the 17
  cloud regions intentionally do not (Azure region slugs, not physical sites). This
  lets the AI SRE pivot ControlUp telemetry onto the same site dimensions (division,
  region, address, tier) the rest of Meridian Health network data uses.
- **Scout → other Observe data (tags):** `ControlUp/Static/Scout.tags[]` carries the
  ControlUp Scout tags (`applicationID=…`, `ehrApp=…`, `assignment_group=…`).
  These are the intended link keys for relating ControlUp Scouts (and, via
  `scout_id`, their Tests/Alerts) to other Observe datasets keyed on the same
  application/CMDB identifiers. The values of `applicationID`, `assignment_group`
  and `incident_priority` are also projected as the columns `application_id`,
  `assignment_group` and `incident_priority` (null when the tag is absent).
  Test and Alert rows carry no tags: join them to the Scout on `scout_id`.
- **Alert ↔ Test:** heuristic only — shared `scout_id`, optional compatible
  `(hive_type, hive_id)`, and aligned `test_time` / normalized UTC RFC3339
  `trigger_time`. There is no direct foreign key and it is not one-to-one.
  The ingestion service canonicalizes application/EUC alert sub_type aliases to the
  Scout/Test vocabulary (`app_ms_teams`→`ms_teams`, `app_mail`→`mail`,
  `app_siteload`→`siteload`, `citrix`→`citrix_gateway`,
  `storefront`→`citrix_storefront`, `app_web_transactions`→`web_transactions`,
  `app_ms_exchange`→`ms_exchange`); unknown alert sub_types are preserved as
  emitted rather than guessed.

## Correlation tags

Correlation tags (`observe_correlation_tag`) wire the curated datasets into one
Observe correlation graph so queries and the AI SRE can pivot across them by
shared key. ControlUp-internal tags live in
`infra/prod/teams/controlup/correlation_tags.tf`; the shared cross-domain `site_code`
tags live in the root `infra/prod/correlation_tags.tf`:

| Tag | Column | Datasets |
|---|---|---|
| `controlup.scout_id` | `scout_id` | Scout, Alert, all 12 Test |
| `controlup.hive_id` | `hive_id` | Hive, Alert, all 12 Test |
| `controlup.parent_scout_id` | `parent_scout_id` | Net_Ping (child runs, for example the Exchange Online parent `90001`) |
| `site_code` | `site_code` | Scout_Site, Hive (**shared, cross-domain**) |
| `controlup.facility` | `facility_name` | Scout_Site, Hive |

The resource is idempotent (it adopts an existing UI-created tag with the same
`(dataset, name, column)`). `scout_id` / `hive_id` / `facility` use the
`controlup.*` namespace (ControlUp-internal — no cross-domain twin). `site_code`
is deliberately the **bare, shared** tag name: `SDWAN/Sites` (`var.sdwan_sites_dataset_oid`)
already publishes a `site_code` correlation tag on its own `site_code` column, so
tagging the ControlUp Scout Site / Hive `site_code` columns with the same name
correlates the two domains automatically — no change to `SDWAN/Sites` is required.

## Lineage verification (per ingested domain)

Every ingested domain has end-to-end lineage: `data.observe_dataset.controlup_raw`
→ the curated dataset. Confirmed on 2026-08-17 (the original 9 sub_types) and
2026-08-18 (`citrix_gateway`, `citrix_storefront`, `web_transactions`) that each
`controlup_test` sub_type emitting from the DEV pod maps to a
`ControlUp/Test <sub_type>` dataset, and that Scout/Hive/Alert derive from the same
raw source, so Observe's dataset graph links each domain back to the ControlUp
datastream.

**Internal correlation completeness (verified read-only, 7-day window):** the
curated graph has zero orphans — **386 Scouts, 60 Hives, 55 Sites**. Every
`controlup_test` / `controlup_alert` record resolves to both its Scout (`scout_id`)
and its Hive (`hive_type, hive_id`) — 0 unknown scout_ids, 0 unknown hive keys, 0
null hive_ids across 1,679 scout/hive combinations spanning Alert + all 12 Test
datasets — and every Hive resolves to a `ControlUp/Static/Scout_Site` (0 hive
site_codes missing from the dimension). The `SDWAN/Sites` bridge extends this to the
38 physical sites; the 17 cloud regions remain fully correlated within ControlUp.

## Validation

Each pipeline was validated read-only against the live tenant via the Observe
query API before commit (rows over a 6-hour window): Scout 1,930, Hive 120,
Alert 30, Test net_ping 34,109 / siteload 1,794 / ms_teams 1,196 / mail 52.
Sub_type coverage and the current record schema (Scout `tags`, Hive `slug`,
Test/Alert `cloud_hive_id`, Test `jitter_ms`/`packet_loss_pct`) were re-sampled
from **today's** post-merge DEV egress, not a stale 30-day window.
`terraform plan`/`apply` run in CI (`terraform_observe_plan.yml` /
`terraform_observe_apply.yml`).

## Alerts

Five monitors watch the Scout inventory and the Test results (configured alongside the ControlUp monitor definitions).
