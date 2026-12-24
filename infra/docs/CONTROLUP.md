# ControlUp Curated Observe Datasets

Implementation notes for the curated ControlUp DEX/synthetic-probe datasets defined in
[`infra/prod/teams/controlup/datasets_custom.tf`](../prod/teams/controlup/datasets_custom.tf) with OPAL under
[`infra/prod/teams/controlup/opal/`](../prod/teams/controlup/opal). V1 derives curated datasets from **raw
ControlUp Scout records** without changing upstream ingestion or inferring facility Site Codes.

No Observe API tokens, datastream token values, or other secrets appear in this repo. Pipelines scope to ControlUp with `var.controlup_datastream_id` (default placeholder `41000022`), never the full datastream token.

> [!NOTE]
> **Multi-vendor portability:** This module uses ControlUp as the reference DEX/synthetic-monitoring feed. Equivalent probe schemas from **ThousandEyes, Catchpoint, Nexthink, Citrix Analytics, or Omnissa Horizon** can replace this layer while keeping the downstream health datasets unchanged — see the [Pluggable Multi-Vendor Matrix](../../docs/ARCHITECTURE_AND_SCORING.md#2-pluggable-multi-vendor-source--platform-matrix).

## Inspected Source (Lineage)

| Object | Value |
| --- | --- |
| Datastream | `ControlUp` — `o:::datastream:<CONTROLUP_DATASTREAM_ID>` |
| Backing dataset (input) | `ControlUp` — `data.observe_dataset.controlup_raw.oid`, Event kind |
| Reference | `data.observe_dataset.controlup_raw` (read-only; datastream-owned) |
| Payload shape | records nested at `FIELDS.records[]`, one array per observation |
| Discriminator | `record_type` ∈ `controlup_scout \| controlup_hive \| controlup_test \| controlup_alert` |

Note the authoritative raw field names: the subtype discriminator is **`sub_type`** (not `subtype`), and the alert counter is **`state_count`** (not `stateCount`).

## Curated Datasets

| Dataset | Kind | Key / Grouping | Notes |
| --- | --- | --- | --- |
| `ControlUp/Static/Scout` | Resource | `primary_key(scout_id)` | Shared. `hives[] = [{id, kind}]` = scout->hive membership across Custom/Cloud. `tags[]` carries Scout tags (e.g., `applicationID=...`, `ehrApp=...`, `assignment_group=...`). `application_id`, `assignment_group`, and `incident_priority` project those tags as string columns (null when absent). `approved`, `enabled`, `status` (`online`/`offline`), and `status_reason` (`missing_from_inventory`, `disabled_in_inventory`, `type_or_subtype_mismatch`, `disabled_in_allowlist`) track allowlist reconciliation. |
| `ControlUp/Static/Hive` | Resource | `primary_key(hive_type, hive_id)` | Shared. Preserves Custom/Cloud namespace distinction; Cloud hives carry `slug`. Enriched with `site_code` / `facility_name` / `site_state` / `location_type` / `server_host` parsed from the Hive name (execution-location identity). |
| `ControlUp/Alert` | Event | none (at-least-once) | Shared. Raw `state_count` preserved; no provider alert-trigger PK inferred. |
| `ControlUp/Static/Scout_Site` | Resource | `primary_key(site_code)` | Shared. Scout Site <-> Scout relation parsed from Hive names: `site_code` (7-char `[STATE][FACILITY]`, or cloud region slug), `facility_name`, `site_state`, `location_type ∈ {facility, datacenter, cloud_region}`. Cross-correlates to `SDWAN/Sites` on `site_code` (shared tag). |
| `ControlUp/Test/<Name>` ×12 | Event | one per `sub_type`, nested under `Test/` | Leaf display names: `Net_HTTP`, `Net_Ping`, `Net_Traceroute`, `Net_DNS`, `Entra_ID`, `Shell`, `MS_Teams`, `Mail`, `Site_Load`, `Citrix_Gateway`, `Citrix_Storefront`, `Web_Transactions`. Underlying `sub_type` value stays lowercase (e.g., `net_http`). Deduplicated to one row per `test_id` (first arrival kept). |

### Environments & Duplicate Test Results

Dev, stage, and prod services send to the same datastream using separate ingest tokens (`DATASTREAM_TOKEN_ID`). Every curated dataset starts with:

```opal
filter DATASTREAM_TOKEN_ID = "${prod_token_id}"
```

`prod_token_id` is configured via `var.controlup_prod_token_id` and passed to the `controlup` module in [`infra/prod/teams.tf`](../prod/teams.tf) (referencing Key Vault `<KEY_VAULT_PROD>`, e.g., token ID `dsExampleControlup01`). Dev and stage use separate tokens in `<KEY_VAULT_DEV>` and `kv-healthops-stage`, isolating non-prod traffic from curated prod datasets. Each payload also carries `deployment_environment` for ad-hoc filtering on the raw datastream.

Because the service delivers at least once (overlapping polling windows and restart replays), each `ControlUp/Test/*` dataset retains exactly one row per `test_id` using two `window(min(...), group_by(test_id), frame(back:1m, ahead:1m))` passes — keeping the first arrival and first position inside a bundle. *(Illustrative example: a single 4.5-hour polling window with overlapping retries may land `~2x` raw rows relative to unique `test_id` counts; verify dedup ratio in your own tenant.)* Rows without a `test_id` are kept. Alerts are not deduplicated because they lack a stable provider ID.

### Twelve Ingested Subtypes

The curated set matches the ingestion service's telemetry allowlist (`model/telemetry.go` -> `TelemetryTypeForControlUpSubType`):
- **Network (6):** `net_http`, `net_ping`, `net_traceroute`, `net_dns`, `entra_id`, `shell`
- **Application (3):** `ms_teams`, `mail`, `siteload`
- **EUC / Browser Workflow (3):** `citrix_gateway`, `citrix_storefront`, `web_transactions`

*(Validate active `sub_type` counts directly against recent live egress rather than a long trailing window, since newly enabled subtypes will be absent from older history.)*

`ms_exchange` remains **excluded** because Exchange Scout executions emit as child `network/net_ping` runs (retaining parent Exchange context), so a separate `MS_Exchange` dataset would be empty. Citrix and Web Transactions apply a strict metric allowlist (`observeMetrics`), keeping topology and account fields (`serverName`, `username`, `brokerName`, `catalogName`, `desktopGroup`, `resource`, `address`, `dest`) out of Observe.

### Failure Text on `Web_Transactions`, `Site_Load` & `Net_HTTP`

`ControlUp/Test/Web_Transactions`, `ControlUp/Test/Site_Load`, and `ControlUp/Test/Net_HTTP` include `fail_reason` and `fail_reason_details` when `status = failure`. The collector collapses whitespace/control characters, replaces emails, credentials, JWTs, `user=`/`token=` values, URL query strings, and opaque strings with `[redacted]`, and truncates to 512 characters (`local.controlup_test_fail_reason_subtypes` in [`datasets_custom.tf`](../prod/teams/controlup/datasets_custom.tf)).

All 12 Test datasets read raw `ControlUp` via a version-free input (`regex("^o:::dataset:[0-9]+", ...)`). The 9 Test datasets without failure-text columns set `rematerialization_mode = "must_skip_rematerialization"` so updates apply forward-only without expensive backfills.

### Portal Scouts Dashboard

`ControlUp/Vendor Portal Scouts` ([`dashboards_controlup.tf`](../prod/teams/controlup/dashboards_controlup.tf)) reads `Net_HTTP`, `Web_Transactions`, and `Site_Load` across example cloud/custom hives (e.g., `1001` `US-WEST-1`, `1002` `US-WEST-2`, `1003` `US-CENTRAL-1`):

| Scout Name Prefix | Type / Dataset | What the Card Shows |
| --- | --- | --- |
| `Vendor Portal - Grid Data API - ` | HTTP, `Net_HTTP` | Grid data load time: p50 and p95 `latency_ms` of the `summaryTable` call |
| `Vendor Portal - Grid Load - ` | Web Transactions, `Web_Transactions` | Share of runs where the data grid rendered rows (Wait step on `.MuiDataGrid-row`) |
| `Vendor Portal - Site Load - ` | Site Load, `Site_Load` | Page load: p50 contentful paint and full load from `metrics` |

Calibrate alert thresholds after collecting at least two weeks of baseline probe data in your environment.

## Naming / Grouping Precedent

Observe renders `/` as a folder tree. Curated datasets live under `ControlUp/` with capitalized underscore-delimited leaf names and acronym caps (`HTTP`, `DNS`, `ID`, `MS`):

```text
ControlUp                        (raw datastream dataset; folder prefix)
├─ ControlUp/Static/Scout
├─ ControlUp/Static/Hive
├─ ControlUp/Static/Scout_Site
├─ ControlUp/Alert
└─ ControlUp/Test/Net_HTTP … (×12)
```

Renames update only `name` and preserve dataset OIDs and correlation tags.

## OPAL-Pattern Precedent

- **Event flatten/extract:** `make_col records_array: FIELDS."records"` -> `flatten_single` -> typed `make_col` -> `set_valid_from options(max_time_diff:4h), <event_time>` -> `pick_col`.
- **Resource inventory:** `pick_col` -> `make_resource options(expiry:25h), ..., primary_key(...)` -> `set_label`.

Key design choices:

| Choice | Justification |
| --- | --- |
| `filter int64(DATASTREAM_ID) = ${controlup_datastream_id}` + `DATASTREAM_TOKEN_ID = "${prod_token_id}"` | Avoids committing token secrets while strictly isolating prod data from dev/stage tokens. |
| `hive_type` lower-cased everywhere | Keeps composite `(hive_type, hive_id)` join consistent across Scout/Hive/Test/Alert. |
| `scout_id` cast to string everywhere | Normalizes string vs. integer representations across record types. |
| `metrics` kept as JSON string | Avoids bare `variant` column rejection on save; read via `parse_json(metrics)`. |
| `hive_id = coalesce(hive_id, cloud_hive_id)` | Preserves cloud execution hive joins. |
| `tags[]` & `slug` retained | Exposes application/CMDB identifiers (`applicationID`, `assignment_group`, `incident_priority`) for cross-domain correlation. |
| `site_code` parsed from Hive `name` | Uses structured `"<SITECODE> - <Facility> - <Server>"` (or cloud region slug) as authoritative execution location without guessing end-user sites. |

## Join Model & Correlation Tags

- **Test/Alert -> Scout:** `scout_id`.
- **Test/Alert -> Hive:** composite `(hive_type, hive_id)`.
- **Scout Site / Hive -> `SDWAN/Sites`:** shared bare `site_code` correlation tag (`infra/prod/correlation_tags.tf`). Physical facility/datacenter hives resolve against `SDWAN/Sites`, while cloud-region hives remain scoped to ControlUp.
- **Alert <-> Test:** heuristic match on `scout_id`, `(hive_type, hive_id)`, and aligned timestamp; the collector canonicalizes alert `sub_type` aliases (`app_ms_teams` -> `ms_teams`, `app_mail` -> `mail`, `app_siteload` -> `siteload`, `citrix` -> `citrix_gateway`, `storefront` -> `citrix_storefront`, `app_web_transactions` -> `web_transactions`, `app_ms_exchange` -> `ms_exchange`).

| Tag | Column | Datasets |
| --- | --- | --- |
| `controlup.scout_id` | `scout_id` | Scout, Alert, all 12 Test |
| `controlup.hive_id` | `hive_id` | Hive, Alert, all 12 Test |
| `controlup.parent_scout_id` | `parent_scout_id` | `Net_Ping` (child runs, e.g., parent `90001`) |
| `site_code` | `site_code` | `Scout_Site`, `Hive` (**shared, cross-domain**) |
| `controlup.facility` | `facility_name` | `Scout_Site`, `Hive` |

## Validation Checklist

After deploying to your tenant, verify read-only via the Observe query API over a sample window (e.g., 6 hours to 7 days):
1. All 12 `ControlUp/Test/*` datasets populate with `0` duplicate `test_id` rows per window.
2. Zero orphaned `scout_id` or `(hive_type, hive_id)` keys across `Alert` and `Test/*` datasets *(illustrative healthy fleet target: `0` orphans across all active Scout/Hive pairs)*.
3. All physical `Scout_Site` rows resolve to `SDWAN/Sites` via `site_code`, while cloud-region slugs stay ControlUp-internal.
4. `terraform plan`/`apply` run cleanly in CI (`terraform_observe_plan.yml` / `terraform_observe_apply.yml`).

Five platform monitors watch Scout inventory and Test results alongside the ControlUp dataset definitions.
