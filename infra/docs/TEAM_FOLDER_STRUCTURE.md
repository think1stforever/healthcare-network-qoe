# Per-team folder structure

> **Status: ADOPTED — iteration 1.** This is the structure used for
> `prod`. Domain teams (ControlUp, Clinical IoT, SD-WAN,
> MS Teams, Wireless, Snowflake Publish) are organized into per-team modules
> with isolated variables, OPAL, and object-tag assignments while sharing one
> Terraform root and state. Ownership activation via CODEOWNERS is optional
> (see [section 6](#6-codeowners-mapping-documented-target-not-yet-activated)).

This doc explains how `prod` gives each onboarded team its **own folder**
(a per-team Terraform module) while staying a single flat Terraform root with one
shared state, and how ownership can be routed with CODEOWNERS.

## 1. Why

`prod` began as a **single flat Terraform root** shared by every team:
all `.tf` files sat side by side in one directory, so any team's PR touched the
same folder as everyone else's, and CODEOWNERS had **no per-team ownership**.
Moving each domain into its own subfolder keeps cross-team correlation clean
while isolating day-to-day changes.

The goal: give each onboarded team its own folder so it only touches its own
resources, and let CODEOWNERS route review of that folder to that team — while
keeping cross-team correlation, shared reference data, and tenant-wide monitors
working on one state.

## 2. The Terraform constraint (why folders == modules)

Terraform reads **only the `.tf` files in a single root directory**. It does
**not** recurse into subdirectories. So "a folder per team" **cannot** be
achieved by simply moving `.tf` files into `infra/prod/<team>/` — Terraform in
the `prod` root would silently stop seeing them.

A real folder-per-team therefore needs one of:

- **Option A — per-team MODULES** called from the root. The root declares a
  `module "<team>"` block with `source = "./teams/<team>"`. Terraform reads those
  subfolders **because** the module block points at them. One state, one backend.
  **This is what we adopted.**
- **Option B — separate per-team ROOTS**, each its own Terraform root with its
  own state, backend key, and CI. Stronger isolation, heavier cross-team wiring.
  See [section 4](#4-alternative-considered-separate-per-team-roots-option-b).

## 3. Adopted structure: per-team modules (Option A)

`prod` stays one flat root (one `azurerm` state, one backend). The base /
shared config stays at the root; each team owns an isolated module under
`teams/<team>/`, invoked from [`teams.tf`](../prod/teams.tf):

```text
prod/
├── provider.tf                 # provider + azurerm backend            [Platform]
├── variables.tf                # root variables                        [Platform]
├── credentials.tf              # data.azurerm_key_vault.creds + Observe API token [Platform]
├── teams.tf                    # module "controlup" / "sdwan" / ... wiring        [Platform]
├── correlation_tags.tf         # SHARED cross-domain site_code tags               [Platform]
├── datastream_freshness.tf     # freshness baselines reference table              [Platform]
└── teams/
    ├── controlup/         # controlup_raw source + curated dataset modules + internal correlation tags
    ├── sdwan/             # SDWAN/Sites + SDWAN/Edge Devices + Syslog/* datasets
    ├── sdwan_qoe/         # dev/prod SDWAN QoE metrics & score datasets
    ├── ms_teams/          # MS Teams datastream + Call Records dataset + dashboard + reference tables
    ├── wireless/          # Wireless curated dataset + Wireless dashboards
    └── snowflake_publish/ # Snowflake-to-Observe (SF2O) publisher datastream + QoE rollup datasets
```

Each team folder is pulled in from the root [`teams.tf`](../prod/teams.tf); this
is what makes the folder part of the root despite the no-recurse rule. Each call
also sets the module's `team` and `product` object tags:

```hcl
module "controlup"         { source = "./teams/controlup"         ... team_object_tags = { team = "controlup", product = "scout" } }
module "sdwan"             { source = "./teams/sdwan"             ... team_object_tags = { team = "sdwan", product = "inventory" } }
module "sdwan_qoe"         { source = "./teams/sdwan_qoe"         ... team_object_tags = { team = "sdwan", product = "qoe" } }
module "ms_teams"          { source = "./teams/ms_teams"          ... team_object_tags = { team = "ms_teams", product = "call_records" } }
module "wireless"          { source = "./teams/wireless"          ... team_object_tags = { team = "wireless", product = "site_health" } }
module "snowflake_publish" { source = "./teams/snowflake_publish" ... team_object_tags = { team = "snowflake_publish", product = "qoe" } }
```

### Why Option A

- **Single prod state is preserved.** The shared cross-domain
  [`correlation_tags.tf`](../prod/correlation_tags.tf) (`site_code`) and the
  baseline Object Tag map keep working because every module resolves into the
  same state.
- **Cross-team reads stay simple.** ControlUp's Scout Site / Hive correlate to
  the canonical SDWAN/Sites registry through the shared `site_code` tag, and the
  MS Teams Call Records dataset reads SDWAN/Sites by its unversioned OID — all
  **same-state** references, not cross-state lookups. A dataset that reads a
  managed dataset of another module is saved after it: `teams.tf` passes the
  parent OID into the module (`sdwan_sites_oid`, `sdwan_edge_devices_oid`) and
  the dataset declares `depends_on` for it.
- **State-address safety.** Moving existing resources into modules uses
  standard Terraform `moved {}` blocks so refactors do not recreate live objects.

```mermaid
flowchart TD
    root["prod root<br/>provider · variables · credentials · teams.tf<br/>(single azurerm state)"]
    shared["shared at root<br/>correlation_tags (site_code) · freshness baselines<br/>rbac · object-tag baseline"]
    controlup["module.controlup"]
    msteams["module.ms_teams"]
    sdwan["module.sdwan"]
    sdwan_qoe["module.sdwan_qoe"]
    wireless["module.wireless"]
    sf2o["module.snowflake_publish"]

    root --> shared
    root --> controlup
    root --> msteams
    root --> sdwan
    root --> sdwan_qoe
    root --> wireless
    root --> sf2o
    controlup -. "site_code (shared root tag)" .-> sdwan
    msteams -. "reads SDWAN/Sites by OID" .-> sdwan
```

### How the shared cross-domain tags stay shared

A correlation tag that ties datasets from **different** team modules together
cannot live inside one team module. The `site_code` family stays at the root in
[`correlation_tags.tf`](../prod/correlation_tags.tf): the two ControlUp tags
consume `module.controlup.site_dataset_oid` / `module.controlup.hive_dataset_oid`
(exported by [`teams/controlup/outputs.tf`](../prod/teams/controlup/outputs.tf)),
and the SDWAN tag binds the unversioned SDWAN/Sites OID directly. Team-internal
ControlUp tags (`controlup.scout_id` / `controlup.hive_id` / `controlup.facility`)
live in [`teams/controlup/correlation_tags.tf`](../prod/teams/controlup/correlation_tags.tf)
with the datasets they reference. The SD-WAN `sdwan.edge_name` tags (on
`labels.edge_name` of Link_Metrics and Link_Score/Prod) live in
[`teams/sdwan_qoe/correlation_tags.tf`](../prod/teams/sdwan_qoe/correlation_tags.tf)
with those datasets. The site join model is documented in [`OBSERVE_DATASET_CATALOG.md`](../../docs/OBSERVE_DATASET_CATALOG.md).

## 4. Alternative considered: separate per-team ROOTS (Option B)

Each team could instead own a separate Terraform root with its own **state,
backend key, and CI plan/apply**.

- **Pro:** strongest blast-radius isolation — a broken team plan/apply cannot
  touch another team's state.
- **Con:** shared and cross-team concerns must cross a state boundary. Shared
  datasets and cross-domain correlation become
  [`terraform_remote_state`](https://developer.hashicorp.com/terraform/language/state/remote-state-data)
  / data-source lookups across states; tenant-wide monitors and shared tables
  need a dedicated shared root; and migration needs cross-state
  `terraform state mv` / `import` rather than in-place `moved {}`.

We chose Option A because the current cross-team correlation and shared baseline
make one state materially simpler. Option B remains the escalation path if a team
ever needs hard state isolation.

## 5. Shared / Platform-owned vs per-team

| Stays **shared / Platform-owned** (root) | Owned **per-team** (`teams/<team>/`) |
|---|---|
| `provider.tf` + `azurerm` backend | that team's **datastream** (adopted via import) |
| `correlation_tags.tf` — cross-domain `site_code` | that team's **curated datasets** |
| App-managed **read-only** data sources | that team's **OPAL** transforms |
| `rbac` & folder/baseline modules | that team's **read-only source** data lookups (e.g. `controlup_raw`, `clinical_iot_raw`) |
| Baseline Object Tag map (passed to modules as a variable) | team-specific **reference tables** (e.g. Call Records) |
| Webhook/alerting feeds | optional **Key Vault token reference** |
| `datastream_freshness.tf` — datastream freshness baselines ([`DATASTREAM_FRESHNESS.md`](./DATASTREAM_FRESHNESS.md)) | a `datastream_names` output for every datastream the team module manages, so the plan requires its baselines row |

Notes reflecting what actually moved:

- **Reference tables moved with their team.** The `observe_reference_table`
  definitions moved to
  [`teams/ms_teams/reference_tables.tf`](../prod/teams/ms_teams/reference_tables.tf).
  Their **CSV data files stay at the stable root path
  `infra/prod/reference-tables/`** (referenced via `${path.root}`): the provider
  records `source_file` in state, so keeping the path stable makes the move a true
  no-op (0 change). The MS Teams team owns those CSVs via CODEOWNERS.
- **Each team classifies its own assets.** Every team module has an
  `object_tags.tf` declaring a validated team-owned `team_object_tags` variable
  merged onto the baseline — see [Object Tags and multi-environment teams](#object-tags-and-multi-environment-teams) below and the [`OBJECT_TAGS.md`](./OBJECT_TAGS.md) standard.
- **The Object Tag baseline stays authoritative at the root.**
  `dataset_object_tags.tf` defines the baseline map;
  each team module receives it as `var.production_dataset_object_tags`, so the
  baseline has one source of truth.
- **App-managed datasets never move.** `Host Explorer/*`, `Tracing/*`,
  `LLMExplorer/*`, and `usage/Monitor Detections` stay read-only `data` sources at
  the root.

### Object Tags and multi-environment teams

A team with several environments (dev / stage / prod) still sends **all** of its
telemetry to the single shared Observe **Prod tenant** — the per-team folder does
not give a team its own tenant or its own environment. A team differentiates its
pipelines on the shared tenant in three ways, **none of which is the folder**:

1. **`deployment.environment` (the authoritative separator).** Every signal
   carries the `deployment.environment` OTel resource attribute (dev/stage/prod)
   on the data. One datastream per data type carries all environments; queries,
   dashboards, and alerts filter `deployment.environment` to get a single
   environment. Environment is **not** a separate datastream, folder, or tenant.

2. **Object Tags (classification).** Each team classifies its datasets/assets with
   Observe **Object Tags** (`team` / `product` / `environment`) so they are
   discoverable and auditable on the shared tenant. Object Tags **describe**; they
   do **not** isolate rows — that is the `deployment.environment` filter's job.
   Every team module has an **`object_tags.tf`** declaring a team-owned
   `team_object_tags` variable (default `{}`) merged onto the platform baseline
   (`environment = "prod"`) for every managed dataset. [`teams.tf`](../prod/teams.tf)
   sets its `team` and `product` for each module call. A Terraform `validation`
   block enforces the canonical key set (see [`OBJECT_TAGS.md`](./OBJECT_TAGS.md)):

   ```hcl
   # teams/<team>/object_tags.tf  (declares the validated variable)
   variable "team_object_tags" {
     type    = map(string)
     default = {}
     # validation: keys must be team / product / environment / apm / service_line
   }
   # teams.tf (sets the values for the module call)
   module "voice" {
     team_object_tags = { team = "voice", product = "calls" }
   }
   # every dataset: object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
   ```

   Changing the values is a reviewed change. A non-canonical tag key **fails the
   plan**, and so does a managed dataset without `team` and `product` (the
   `managed_dataset_owner_tags` output precondition).

3. **Optional derived per-environment datasets.** If a team needs *physical*
   per-environment separation (distinct access/retention), Platform derives
   `<Team>/<DataType>/<Env>` datasets from the single raw datastream by filtering
   the attribute, and each derived dataset carries the matching `environment`
   Object Tag:

   ```hcl
   # a derived Dev view, in teams/<team>/
   object_tags = merge(var.production_dataset_object_tags, var.team_object_tags, { environment = "dev" })
   # OPAL: filter deployment.environment = "dev"
   ```

   Derive from the attribute — never hand-name an environment folder (the mandated
   order is `<Team>/<DataType>/<Env>`, e.g. `ControlUp/Tests/Dev`).

Folder (ownership) != environment (`deployment.environment`) != tenant (shared
Prod) — see [section 9](#9-disambiguation--folder--environment--tenant).

## 6. CODEOWNERS mapping (documented target — NOT yet activated)

> The block below shows an **example per-team target** for adopters enabling CODEOWNERS:
>
> | Paths | Who can approve |
> |---|---|
> | Everything (fallback) | Platform admin team or Platform writer team |
> | `/infra/prod/`, `/infra/modules/`, `/.github/workflows/terraform_observe_*.yml` | Platform Admin or any member of the Platform admin team (`platform-admins`) |
> | `/infra/prod/teams/**/*.dev.tf` | Platform admin team or Platform writer team |
>
> The `main` ruleset requires one code-owner approval; one approval from any
> listed owner is enough. Activating per-team
> ownership requires both the real team GitHub groups to exist AND a
> policy decision to allow team-scoped approvals. GitHub treats
> `/.github/CODEOWNERS`, root `/CODEOWNERS`, or `/docs/CODEOWNERS` as active.

GitHub CODEOWNERS uses **last-match-wins** precedence, so the catch-all is listed
first (fallback) and the per-team lines below it override it for their paths.
Because the shared/base config stays at the `infra/prod` **root** (not a
`shared/` subfolder), the Platform lines own the root `*.tf` files and leave each
`teams/<team>/**` folder to its team.

```text
# Fallback owner. Last-match-wins: the more specific lines BELOW override this.
*                                 @meridian-health/platform-admins @meridian-health/platform-writers

# Platform owns the shared/base root files and the CI/workflow config.
/infra/prod/*.tf                  @meridian-health/platform-admins @meridian-health/platform-writers
/.github/**                       @meridian-health/platform-admins @meridian-health/platform-writers

# Per-team folders — placeholder handles to map to your GitHub teams.
/infra/prod/teams/controlup/**    @meridian-health/controlup-writers
/infra/prod/teams/clinical_iot/** @meridian-health/iomt-writers
/infra/prod/teams/ms_teams/**     @meridian-health/call-records-writers
/infra/prod/teams/sdwan/**        @meridian-health/sdwan-writers
/infra/prod/reference-tables/**   @meridian-health/call-records-writers

# A future greenfield team folder would add one line, e.g.:
# /infra/prod/teams/clinical_apps/**  @meridian-health/clinical-apps-writers
```

Every `@meridian-health/*` team handle above is a **placeholder** — replace with your organization's
GitHub team slugs before creating `.github/CODEOWNERS`. The platform admin/writer
groups stay the fallback owners and keep the root `*.tf` and `.github/`.

### Approval and per-push compliance checks

Once activated, the **team Writers group owns approval** of any PR that touches
its `teams/<team>/**` folder — CODEOWNERS review by that group is required to
merge. Beyond ownership, every push already runs the shared
**`terraform_observe_plan`** gate (fmt, validate, plan) plus the per-team Object
Tag key validation ([`OBJECT_TAGS.md`](./OBJECT_TAGS.md)). Additional **per-push
compliance checks** can be added as required status checks so every contributor
stays compliant regardless of which team folder they touch. The specific
compliance skills/checks to run on each push are **to be confirmed** (owner:
Platform + team leads); wire them into `.github/workflows/terraform_observe_*.yml`
and add them to the branch-protection ruleset as required checks once agreed.

## 7. Migration status: done vs remaining

The state-address refactor separates core root resources from per-team modules via `moved {}` blocks when reorganizing existing tenants:

- **Done:** each team module lives in `infra/prod/teams/<team>/` with its own
  variables, OPAL, and object tags.
- **Remaining (optional per-org setup):** activate per-team CODEOWNERS
  ([section 6](#6-codeowners-mapping-documented-target-not-yet-activated)) once
  team GitHub groups are created, and onboard additional greenfield modules
  ([section 8](#8-onboarding-future-domain-teams)).

App-managed datasets are read-only `data` sources with no state address and stay outside team modules.

### Terraform-managed objects change only through a PR

After an object is imported, Terraform owns it. Change it only through a
`healthcare-network-qoe` pull request and the gated apply. The next apply overwrites any
edit made in the Observe UI (dataset OPAL, dashboard cards, layout, names,
tags). To change an imported dashboard, export its new JSON from the UI into
the matching `teams/<team>/dashboards/*.json` file in a PR, or edit the OPAL file
in `teams/<team>/opal/`. Tell the creators and owners of an object before its
import is applied.

## 8. Onboarding future domain teams

A new team is **greenfield**: it adds a `teams/<team>/` folder, one `module`
block in [`teams.tf`](../prod/teams.tf), and one CODEOWNERS line — no `moved {}`
migration, because it has no pre-existing flat resources. A clinical-applications team builds directly
in `teams/clinical_apps/` from day one.

## 9. Disambiguation — folder != environment != tenant

The per-team **folder** is about **code ownership only**. It is a different axis
from environment separation and from tenant separation. Aligning with the Observe
convention:

| Axis | Question | Mechanism | This doc? |
|---|---|---|---|
| **Folder** (this doc) | "Who owns and reviews this Terraform?" | per-team module folder + CODEOWNERS | **Yes** |
| **Environment** | "Which environment produced this data?" | the `deployment.environment` OTel attribute on a **single** datastream | No |
| **Tenant** | "Where does the telemetry live?" | the **shared Observe Prod tenant** (all consumer telemetry) | No |

- **Folder != environment.** Environments are **not** folder segments and **not**
  separate datastreams; a single datastream carries dev/stage/prod and queries
  filter `deployment.environment`.
- **Folder != tenant.** All consumer telemetry stays in the **shared Observe Prod
  tenant**; Observe Dev is reserved for Platform testing. A team's code folder is
  not a tenant.

**Deployment-gate role of `environment`.** In the CI deploy pipeline
(`terraform_observe_apply.yml`), the `environment` object tag also selects the
GitHub deployment approval gate. A plan that changes only `environment=dev` or
`environment=stage` resources deploys after standard review. A plan that
changes any `environment=prod` resource — or any changed resource whose
`environment` cannot be determined (fail-safe) — additionally requires the
prod-environment approval. This drives approval routing only; it does not isolate
data or compute.

## Related

- [`README.md`](../../README.md) — Repository overview and quickstart
- [`OBJECT_TAGS.md`](./OBJECT_TAGS.md) — Canonical Object Tag standard
- [`TEAM_SERVICE_ACCOUNTS.md`](./TEAM_SERVICE_ACCOUNTS.md) — Service account RBAC and grant model
