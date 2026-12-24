# Team service accounts

A team service account lets one team's application read its approved Observe
datasets with the export query. By design it is read-only: no workspace role,
only Viewer grants. Each team has one group `svc-<team>` that holds the team's
service accounts; the dataset grants name the group.

Module: [`infra/modules/observe_team_service_account`](../modules/observe_team_service_account/README.md).

> **Everyone sharing overrides "read-only".** Every service account is in
> Everyone. It can read every dataset shared with Everyone, and it can **edit**
> every dataset on which Everyone is Editor. Always restrict `Everyone` to Viewer
> on datasets managed by `observe_qoe_object_access` so a service account cannot
> mutate datasets.

## Add an account (Terraform)

1. The requesting team specifies: team, purpose, datasets, query frequency, and
   the managed identity that reads the token. The engineering lead approves.
2. In `infra/prod/rbac.tf`, add the team module (one call for each team; a
   new purpose is one more `accounts` entry) and merge its grants:

   ```hcl
   module "svc_clinical_iot" {
     source = "../modules/observe_team_service_account"

     team = "clinical_iot"
     accounts = {
       query = { daily_query_credit_limit = 5 }
     }
     dataset_keys = ["clinical_iot_policy_drops"]
   }

   module "qoe_object_access" {
     # existing inputs
     service_account_viewer_grants = concat(
       module.svc_clinical_iot.dataset_viewer_grants,
     )
   }
   ```

   `dataset_keys` are keys of `local.managed_dataset_targets`. A key without
   an `environment=prod` ACL fails the plan.
3. The Prod plan shows: 1 `observe_rbac_group` create (`svc-<team>`; only for
   the first account of the team), and for each account 1
   `observe_service_account`, 1 `observe_rbac_group_member` and 1
   `observe_layered_setting_record` create, and an update of each approved
   dataset ACL.
4. Merge, then the engineering lead approves the gated Prod apply.

Never add the account to another group (`Admin`, `sso-observe-admin`,
`sso-observe-serviceaccounts`, a human role group, a restricted
data role group), never give the account or the team group a workspace role
or an `observe_grant` (the only exceptions are the Platform reader group and
the correlation relay group below),
and never write a second `observe_resource_grants` for a dataset that
`observe_qoe_object_access` already manages.
`observe_qoe_object_access` refuses a user OID, a group name that is not
`svc-<team>`, and the Everyone and writer groups.

Keep the description of an `observe_service_account` at 255 characters or
less (Observe enforces this limit on API save).

## Platform reader accounts

Platform automation reads move off legacy admin tokens to dedicated accounts
(`svc-platform`) with one account per job:

| Account | Job | Configurable Daily Credit Cap *(illustrative starter)* |
|---|---|---|
| `svc-platform-render-check` | Dashboard render check; token secret `platform-render-check-runtime-observe-query-token` | e.g., `10–50` credits/day |
| `svc-platform-freshness` | External `freshness-monitor` Azure Function; token secret `platform-freshness-runtime-observe-query-token` (`api:read`) | e.g., `10–50` credits/day |
| `svc-platform-datastream-report` | Daily datastream declaration check ([`DATASTREAM_FRESHNESS.md`](./DATASTREAM_FRESHNESS.md#daily-datastream-declaration-check)); token secret `platform-datastream-report-runtime-observe-query-token` | e.g., `10–50` credits/day |

What the group can view:

- Platform observability and DNS/usage datasets
  through their authoritative ACL (`service_account_viewer_grants`).
- `ControlUp/Test/Web_Transactions`, `ControlUp/Test/Site_Load` and
  `ControlUp/Test/Net_HTTP`
  through the same authoritative dataset ACL.
- Platform dashboards and `ControlUp/Vendor Portal Scouts`
  through their authoritative object ACL (`managed_objects`
  with `viewer_oids`), and the reference-table input datasets through one
  `observe_grant` Viewer each, qualified by the object. This is the only allowed `observe_grant` for a `svc-<team>`
  group. When a dataset has an authoritative ACL,
  its grant belongs in that ACL.
- **No datastream grant and no default sharing.** Because the GraphQL `datastreams`
  list returns datastream metadata cleanly, freshness and declaration checks
  need no datastream grant. Both fail loudly if an expected datastream is missing from
  the list.

Rollout pattern:

1. Ensure watchdog/freshness jobs accept `svc-platform` token names and fail loudly on missing datastreams.
2. Provision the `svc-platform` group, accounts, and grants via Terraform.
3. Issue tokens (naming `svc-platform-<purpose>-<yyyymm>`), stored in
   `platform-<purpose>-runtime-observe-query-token` in `<KEY_VAULT_PROD>`:
   - Always pass `"scopes": ["api:read"]` when creating read-only tokens; check `"scopes"` on creation and disable immediately if unscoped.
   - Example accounts & secrets:

     | Token | Account | Secret | Expires | Renew by |
     |---|---|---|---|---|
     | `svc-platform-render-check-<yyyymm>` | `svc-platform-render-check` (`70010`) | `platform-render-check-runtime-observe-query-token` | `<EXPIRY_DATE>` | `<RENEW_BY_DATE>` |
     | `svc-platform-datastream-report-<yyyymm>` | `svc-platform-datastream-report` (`70011`) | `platform-datastream-report-runtime-observe-query-token` | `<EXPIRY_DATE>` | `<RENEW_BY_DATE>` |
     | `svc-platform-freshness-<yyyymm>` | `svc-platform-freshness` (`70012`) | `platform-freshness-runtime-observe-query-token` | `<EXPIRY_DATE>` | `<RENEW_BY_DATE>` |

   - Check after creation: `GET` confirms `"scopes": ["api:read"]`, export queries return HTTP 200 on granted datasets and HTTP 403 on restricted datasets, and `accessCheck` reports `edit = false`.
4. Migrate each consumer to its dedicated secret in its own PR.

### Renew the Platform reader tokens

For `svc-platform` tokens:

- Lifetime: **17520 hours (2 years)**. Set Key Vault secret `expires_on` to match the token expiry.
- Renew each token **60 days before expiry**.
- The external watchdog monitors token expiry and warns at
  14 days or less (`OBSERVE_MONITOR_API_TOKEN_WARN_DAYS`, default 14).
- Use the "Rotate" steps below: create and test the new token, write it as a
  new version of the same secret, disable the old token after each consumer
  runs with the new version, then verify.

## Platform watchdog account

The external watchdog reads the API token list (`searchAuthtokens`, for expiry warnings) and the
datastream list using a dedicated account `svc-platform-watchdog`:

- Account `svc-platform-watchdog`, the only member of the group
  `svc-platform-watchdog`, which has the workspace role `administrator` (required because `searchAuthtokens` refuses scoped or non-admin tokens). No object grant, and a configurable daily cap (e.g., `10–50` credits/day).
- Token `svc-platform-watchdog-<yyyymm>`, 17520 hours, secret
  `platform-watchdog-runtime-observe-admin-token` in `<KEY_VAULT_PROD>`
  (unscoped exception for watchdog only; e.g. account `70001`, group `8000000010`, administrator statement `8000000090`, token `id_example_token_01`).

## Platform Terraform account

Terraform runs with a dedicated `svc-platform-terraform` service account (replacing any legacy bootstrap admin account):

- Account `svc-platform-terraform`, member of group `svc-platform-terraform` (`administrator` role) and writer group `sso-observe-serviceaccounts` (Editor on managed datasets). No query credit limit needed as the provider runs no export queries.
- Token `svc-platform-terraform-<yyyymm>`, unscoped (provider writes),
  17520 hours, secret `platform-terraform-runtime-observe-token` in
  `<KEY_VAULT_PROD>` and `<KEY_VAULT_DEV>`.

## Dev watchdog and freshness accounts

For Dev environments, dedicated Dev `svc-platform-watchdog` (unscoped, configurable cap e.g., `10–50` credits/day) and
`svc-platform-freshness` (configurable cap e.g., `10–50` credits/day, `api:read`) tokens live in `<KEY_VAULT_DEV>`
under the same secret names (`platform-watchdog-runtime-observe-admin-token` and
`platform-freshness-runtime-observe-query-token`).

## Portal query account

The portal backend in dev, stage, and prod reads Observe with a dedicated `svc-portal` group and `svc-portal-query` (`api:read`, configurable cap e.g., `10–50` credits/day) account mapped to Key Vault secret `observe-api-token` (`<KEY_VAULT_DEV>`, `kv-healthops-stage`, `<KEY_VAULT_PROD>`, mapped to `OBSERVE_API_TOKEN` via Helm), granted Viewer through authoritative ACLs on `SDWAN/Sites`, `SDWAN/Edge Devices`, `MS Teams/Call Records`, `SDWAN/Prometheus Metrics`, `SDWAN/QoE/Link_Score`, and `SDWAN/QoE/Path_Score`.

## Cross-domain correlation relay account

A dedicated group `svc-platform-correlation` with account
`svc-platform-correlation-relay` (configurable cap e.g., `10–50` credits/day, `api:read` token in `<KEY_VAULT_DEV>/platform-correlation-relay-runtime-observe-query-token`, e.g. account `70013`, group `8000000091`) is granted Viewer **only** on non-sensitive summary datasets:

| Dataset | Key |
|---|---|
| `Observe_Platform/Trend/Alarm_Events` | `trend_alarm_events` |
| `Observe_Platform/Trend/ControlUp_Test_30m` | `controlup_test_30m` |
| `SDWAN/Sites` | `sdwan_sites` |
| `Wireless/site_health_5m_curated` | `site_health_5m_curated` |
| `SDWAN/QoE/Link_Score/Prod` | `sdwan_qoe_link_score_prod` |

and one `observe_grant` Viewer on the `Observe_Platform/Dataset_Catalog`
reference table. It receives **no grant** on `MS Teams/Call Records`,
`Voice`, `Identity_Auth`, raw ControlUp tests, or `usage/Monitor Detections`.
Because new service accounts belong to `Everyone` by default, verify that export
queries return HTTP 403 on restricted datasets before enabling the token (`id_example_token_03`).

## Daily credit limit

`daily_query_credit_limit` sets `QueryGovernor.userCreditsPerDay` on the
account (start with a configurable daily cap, e.g. `10–50` credits/day, and tune after measuring usage). The Observe UI does not show this setting: it is an API setting
(GraphQL `createLayeredSettingRecord`), and Terraform manages it (an account
made in the UI gets the setting by API with the module's record name
`svc-<team>-<purpose> daily query credit limit`, then an import). It is enforced: over the limit, the export query returns HTTP 429
with `OB-64: Cannot run query because credit usage is over the configured
query credit rate limit`. The application must stop and
alert on `OB-64`, not retry in a loop. Start from the team's estimate and
review the account's credits in `usage/*` after 7 days.

## Token runbook

Terraform has no token resource (provider 0.14.74), and a token in Terraform
would be in the state. A Platform admin makes the token. Every Prod token and
every Prod Key Vault write needs the engineering lead's approval first.

Rules:

- Scope: **`api:read`** for every team token and every Platform reader
  token. Always send `"scopes": ["api:read"]` in the create request; without
  it the token is unscoped (`GET .../api-tokens` then shows no `scopes`
  field). `api:read` allows read actions such as `dataset:view` and the
  export query; the scope does not limit the datasets (the group grants do).
  When verified in Dev: `GET` shows `"scopes": ["api:read"]`; the export
  query (a read) returns HTTP 200, while edit calls (such as `dataset:edit` or
  a dashboard edit) are refused even if Everyone grants Editor; after disabling,
  requests return HTTP 401.
  Check the `scopes` field after each create; a token with no `scopes` field
  must be disabled and created again.
- Lifetime: **17520 hours (2 years)** for team tokens and the Platform
  reader tokens. Renew 60 days before expiry (see
  "Renew the Platform reader tokens"; the same rule applies to team tokens).
- Where the value goes:
  - **Team token:** only into the **onboarded team's own Key Vault**. Platform keeps no copy and does not need access to
    that vault. A person of the team with the Observe right to create
    service account tokens and the set right on the team vault creates it
    with the API sample below (scope `api:read`). The team's identity reads
    it there (`Key Vault Secrets User` on that one secret).
  - **Platform reader token:** secret
    `platform-<purpose>-runtime-observe-query-token` in `<KEY_VAULT_PROD>`.
    The job identity reads that one secret only, never the whole vault:
    `<KEY_VAULT_PROD>` also holds the Observe admin tokens.
  - One secret for each account; secret versions are only for the rotation
    of that account.
- Never print, log, paste or commit the value. Never put it in Terraform, a
  pipeline variable, an issue tracker, a PR or a chat. Do not pass it on a command line.
- Record only the token ID and the expiry (as Key Vault secret tags).

### Create

Use the API, not the UI: UI-created tokens may omit the `api:read` scope (missing
`scopes` field).

API (the value stays in memory). `LIFETIME_HOURS` is 17520 for every token:

```python
import os
from datetime import datetime, timezone

import requests
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient

CUSTOMER = "000000000000"
ACCOUNT_ID = "<service account id, module output id>"
VAULT = "https://<KEY_VAULT_PROD>.vault.azure.net"
SECRET = "<team>-<purpose>-runtime-observe-query-token"
LIFETIME_HOURS = 17520

admin_token = os.environ["OBSERVE_ADMIN_TOKEN"]
api = f"https://{CUSTOMER}.observeinc.com/v1/service-accounts/{ACCOUNT_ID}/api-tokens"
headers = {"Authorization": f"Bearer {CUSTOMER} {admin_token}"}
response = requests.post(
    api,
    headers=headers,
    json={
        "label": f"svc-<team>-<purpose>-{datetime.now(timezone.utc):%Y%m%d}",
        "lifetimeHours": LIFETIME_HOURS,
        "scopes": ["api:read"],
    },
    timeout=60,
)
response.raise_for_status()
token = response.json()
if token.get("scopes") != ["api:read"]:
    requests.patch(f"{api}/{token['id']}", headers=headers, json={"disabled": True}, timeout=60).raise_for_status()
    raise SystemExit("the new token has no api:read scope; it is disabled")
print("token id", token["id"], "expires", token["expiration"])
try:
    SecretClient(VAULT, DefaultAzureCredential()).set_secret(
        SECRET,
        token["secret"],
        expires_on=datetime.fromisoformat(token["expiration"].replace("Z", "+00:00")),
        tags={"observe_service_account_id": ACCOUNT_ID, "observe_token_id": token["id"], "observe_token_scopes": "api:read"},
    )
except Exception:
    requests.patch(f"{api}/{token['id']}", headers=headers, json={"disabled": True}, timeout=60).raise_for_status()
    raise
finally:
    token.pop("secret", None)
```

If the Key Vault write fails, the sample disables the new token before it
stops, so no unrecorded token stays active.

The request sets the `api:read` scope and the sample disables a token that
comes back without it.

`OBSERVE_ADMIN_TOKEN` is set in the same process from Key Vault, never typed
on the command line. Then the team runs one example query from the KB guide.

### Rotate (60 days before the expiry)

1. Create a new token as above. Key Vault keeps it as a new version of the
   same secret.
2. Confirm that each consumer ran with the new version. GitHub Actions jobs
   read the secret at run time. A Key Vault reference with no version (the
   freshness function) picks up the new version in at most 24 hours.
3. Disable the old token:
   `PATCH /v1/service-accounts/<id>/api-tokens/<old token id>` with
   `{"disabled": true}` (HTTP 200).
4. Check: the secret expiry and tags match the new token, and the next run of
   each consumer passes. For a `svc-platform` token in Prod, the watchdog
   expiry check applies only after the freshness change is in Prod
   ("Platform reader accounts", step 1).

### Disable now (leak or offboarding)

1. `PATCH .../api-tokens/<token id>` with `{"disabled": true}`.
2. Disable the Key Vault secret version.
3. For offboarding, remove the module call and its grants in a PR; the apply
   deletes the account, which ends all its tokens.

### Review every 90 days

Check the account list (`GET /v1/service-accounts`), each account's tokens and
their last use (UI), and the Key Vault expiry dates. Remove what is not used.

## Facts from Observe behavior verification

- **Monitors:** the scheduled evaluation of a monitor does not depend on the
  dataset access of its creator. Monitors keep evaluating and their actions
  fire after an access change. A user who can open a monitor but not its
  dataset sees the definition, but the preview chart does not load.
- **App upgrades:** group grants are preserved across Usage app upgrades.
  After any app or content upgrade, verify grants on 1 or 2 datasets in Permission Manager.
- **Metadata:** an account sees the names and columns of datasets even without row access.
- **Default sharing:** new monitors and reference tables follow workspace
  default grants; a derived dataset copies the grants of its inputs when it
  is created.
- **Read-only support account (`observe-reader`):** keeps explicit Viewer grants on ACLs when enabled.

## Owner shares on objects with an ACL

Dashboards, worksheets, monitors, and datasets managed by `observe_qoe_object_access` have an authoritative ACL. Any manual share added in the UI is drift that the next `terraform apply` reconciles back to code.

## Example team onboarding (`svc-clinical-iot`)

The `svc-clinical-iot` service account (`70002`) demonstrates scoping a team consumer via `observe_team_service_account` with a configurable daily cap (e.g., `10–50` credits/day), `api:read` scoped token (`id_example_token_02`), and authoritative Viewer grants only on `IoT_Telemetry/*` datasets — ensuring zero access to restricted datasets. The token watchdog checks expiry across all `svc-*` service accounts.

