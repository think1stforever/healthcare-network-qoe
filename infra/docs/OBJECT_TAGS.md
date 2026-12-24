# Observe Object Tag standard

The canonical standard that Terraform-managed Observe **Object Tags** must conform
to in this repo. Object Tags **classify** datasets and assets so they are
discoverable and auditable on the single shared Observe **Prod tenant**. They do
**not** isolate data — environment separation is the `deployment.environment`
attribute on the data (see the disambiguation in
[`TEAM_FOLDER_STRUCTURE.md`](./TEAM_FOLDER_STRUCTURE.md#9-disambiguation--folder--environment--tenant)).

## Canonical keys

| Key | Status | Meaning | Example values |
|---|---|---|---|
| `environment` | **baseline (required)** | The Observe **tenant** environment this asset lives in. The platform baseline sets `prod`. A derived per-environment dataset overrides it per dataset. | `prod`, `dev`, `stage` |
| `team` | **baseline (required)** | The owning team. | `controlup`, `clinical_iot`, `endpoint_auth`, `sdwan`, `ms_teams`, `wireless`, `snowflake_publish`, `platform` |
| `product` | **baseline (required)** | The product / data type within the team. | `calls`, `scout`, `iomt`, `ad_auth`, `inventory`, `qoe`, `call_records`, `site_health`, `observability` |
| `apm` | optional | Free-form APM application id for the first slice (ServiceNow-backed sync is a later capability). | e.g. an APM id |
| `service_line` | reserved / deferred | Reserved; not populated in the first slice. | — |

**No other keys are allowed.** A managed dataset that needs a new classification
key must add it to this standard (and the module validation) first.

## How tags are applied

Every Terraform-managed `observe_dataset` in a team module carries:

```hcl
object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
```

- `var.production_dataset_object_tags` — the **platform baseline**
  (`environment = "prod"`), defined at the Terraform root and passed to
  every team module. Do not fork it per team.
- `var.team_object_tags` — the **team-owned** classification. Each team module
  declares the validated variable in `teams/<team>/object_tags.tf`, and
  [`infra/prod/teams.tf`](../prod/teams.tf) sets its `team` and `product` for the
  module call (e.g. `team_object_tags = { team = "controlup", product = "scout" }`).
- Root/platform datasets merge `local.platform_object_tags`
  (`team = "platform"`, `product = "observability"`).
- For a **derived per-environment dataset**, override `environment` on that one
  dataset (last-wins): `merge(var.production_dataset_object_tags, var.team_object_tags, { environment = "dev" })`,
  paired with `filter deployment.environment = "dev"` in OPAL. Derive the
  environment — never hand-name an environment folder.

**Deployment-gate role of `environment`.** In the CI deploy pipeline
(`terraform_observe_apply.yml`), the `environment` object tag also selects the
GitHub deployment approval gate. A plan that changes only `environment=dev` or
`environment=stage` resources deploys after the standard SWE review. A plan that
changes any `environment=prod` resource — or any changed resource whose
`environment` cannot be determined (fail-safe) — additionally requires the
prod-environment approval. An imported resource counts as changed, so a plan
that imports an untagged or `environment=prod` object needs the prod approval
too, even when the import changes nothing. This drives approval routing only; it does not isolate
data or compute.

## Current owners

| Module (`teams.tf`) | `team` | `product` | Managed datasets |
|---|---|---|---|
| `controlup` | `controlup` | `scout` | `ControlUp/*` (16) |
| `clinical_iot` (example extension) | `clinical_iot` | `iomt` | `IoT_Telemetry/*` |
| `endpoint_auth` (example extension) | `endpoint_auth` | `ad_auth` | `Identity_Auth/AD_Auth_Events` |
| `sdwan` | `sdwan` | `inventory` | `SDWAN/Sites`, `SDWAN/Edge Devices`; `Syslog/*` datasets use `product = "syslog"` |
| `sdwan_qoe` | `sdwan` | `qoe` | `SDWAN QoE/*` heartbeat spines & QoE datasets |
| `ms_teams` | `ms_teams` | `call_records` | `MS Teams/Call Records`; its `MS Teams Overview` dashboard carries the same tags |
| `wireless` | `wireless` | `site_health` | `Wireless/site_health_5m_curated` and the `Wireless/Overview` and `Wireless/Trends` dashboards |
| `snowflake_publish` | `snowflake_publish` | `qoe` | Snowflake-to-Observe Sync (`OBS_SYNC`) publisher QoE rollup datasets and monitor outputs |

A platform module dataset joins the root dataset grants and the coverage check
when its OID and object tags are included in the root `managed_dataset_targets` map.

## Dashboards

Every Terraform-managed `observe_dashboard` carries the same
`merge(var.production_dataset_object_tags, var.team_object_tags)` object tags as
the datasets of its module.

## What is not tagged

Only objects that Terraform manages carry these tags. App-managed datasets and
dashboards (Azure, GitHub, Host Explorer, Kubernetes Explorer, Tracing, usage),
datastream-backed and system datasets, reference-table datasets, and datasets
or dashboards built in the UI have none.
Tagging a UI-built object means importing it into Terraform first.

## Enforcement

- **Automated (keys):** each team module's `team_object_tags` variable has a
  Terraform `validation` block that **fails the plan** if any key is outside the
  canonical set (`team`, `product`, `environment`, `apm`, `service_line`). This
  runs on every `terraform_observe_plan` CI run.
- **Automated (coverage):** the root output `managed_dataset_owner_tags` lists the `team`
  and `product` of every dataset in `local.managed_dataset_targets`. Its
  precondition **fails the plan** when any of them is missing or empty, so a new
  team module must set both before its first dataset can plan.
- **Automated (new objects):** CI plan checks ensure new or imported datasets, dashboards,
  worksheets, or bookmarks include a canonical `environment`, a known `team`, and
  a `lower_snake_case` `product`.
- **Reviewed (values):** canonical *values* and drift are reviewed in
  `infra/prod/**` pull requests and audited periodically.

## Check coverage in the tenant

After an apply, run this read-only GraphQL query (`POST /v1/meta`) and confirm
that every dataset whose `source` starts with `terraform/` and that is in the
Terraform state has `team` and `product`:

```graphql
{ projects { datasets { id name source objectTags { key values } } } }
```

Reference tables and datastreams cannot carry object tags with provider
`0.14.74` (`observe_reference_table` and `observe_datastream` have no
`object_tags` argument), so the coverage covers `observe_dataset` resources.

## Updating a tagged dataset

Every Terraform-managed dataset update changes its versioned OID
(`o:::dataset:<id>/<saved time>`). Two consequences:

- Correlation tags that take a module's dataset OID set
  `lifecycle { ignore_changes = [dataset] }`, so they are not replaced; the tag
  binds to the dataset ID, which does not change.
- `module.qoe_object_access` grants show an in-place `oid` update for each
  updated `environment=prod` dataset. The grant subjects and roles stay the same.

## Baseline vs App-managed / datastream-backed objects

The baseline `environment = "prod"` Object Tag applies to **Terraform-managed
`observe_dataset` resources** only. It is **not** applied to App-managed datasets
(`Host Explorer/*`, `Tracing/*`, `LLMExplorer/*`), datastream-backing datasets, or
other object types — those are read-only `data` sources (see [`README.md`](../../README.md)).
