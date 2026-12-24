# Module: `observe_team_service_account`

The read-only Observe service accounts of one team, in one team group
`svc-<team>`, each with a daily query credit limit. The group and the accounts
get **no workspace role**. The team's access is only the Viewer grants that the
group contributes to the authoritative dataset ACLs of
[`observe_qoe_object_access`](../observe_qoe_object_access). This is the
pattern that Observe support recommends: one group per team that holds the
team's service accounts, and grants that name the group.

## Usage

In `infra/prod/rbac.tf`:

```hcl
module "svc_clinical_iot" {
  source = "../modules/observe_team_service_account"

  team = "clinical_iot"
  accounts = {
    query = { daily_query_credit_limit = 5 }
  }
  dataset_keys = ["clinical_iot_policy_drops", "clinical_iot_iomt_internet_traffic"]
}

module "qoe_object_access" {
  source = "../modules/observe_qoe_object_access"

  everyone_group_oid            = data.observe_rbac_group.qoe_everyone.oid
  writer_group_oid              = data.observe_rbac_group.qoe_terraform_writer.oid
  managed_datasets              = local.managed_dataset_targets
  service_account_viewer_grants = module.svc_clinical_iot.dataset_viewer_grants
}
```

Call the module once for each team. Use `concat()` of the outputs when there
is more than one team.

- The group is `svc-<team>` and each account is `svc-<team>-<purpose>`; `_` in
  the team ID becomes `-` (`ms_teams` + `query` = group `svc-ms-teams`, account
  `svc-ms-teams-query`).
- All accounts of a team are in the team group, so they read the same datasets.
  Each account has its own credit limit and its own tokens.
- `dataset_keys` are keys of `local.managed_dataset_targets`. A key that is not
  a managed dataset tagged `environment=prod` fails the plan in
  `observe_qoe_object_access`, so a grant can never go to an object that has no
  authoritative ACL.
- The module never creates an `observe_resource_grants` or an `observe_grant`.
  A second authoritative grant resource on the same object would remove the
  other grants on each apply.
- While a dataset is still shared with Everyone, the accounts can read it (and
  every other Everyone-shared dataset) through Everyone. Where Everyone is
  Editor, they can also **edit** it. Ensure dataset ACLs are switched away
  from Everyone before enabling team service accounts in production.
- Terraform has no service account token resource. A Platform admin creates the
  token with the API and stores it in Key Vault:
  [`infra/docs/TEAM_SERVICE_ACCOUNTS.md`](../../docs/TEAM_SERVICE_ACCOUNTS.md).

## Inputs

| Name | Description | Type | Required |
|---|---|---|---|
| `team` | Team module ID from `infra/prod/teams.tf` (`lower_snake_case`). | `string` | yes |
| `accounts` | Accounts by purpose (`lower-case-hyphen`), each with `daily_query_credit_limit` (`QueryGovernor.userCreditsPerDay`, more than 0); at least one. | `map(object)` | yes |
| `dataset_keys` | Managed dataset keys that the team group may read; at least one. | `set(string)` | yes |

## Outputs

| Name | Description |
|---|---|
| `group_oid` | OID of the team group. |
| `group_name` | `svc-<team>`. |
| `accounts` | By purpose: `id` (token API path), `oid`, `label`. |
| `dataset_viewer_grants` | `[{ dataset_key, subject, group_name }]` (subject = the team group) for `service_account_viewer_grants` of `observe_qoe_object_access`. |

## Tests

```bash
terraform -chdir=infra/modules/observe_team_service_account init -backend=false
terraform -chdir=infra/modules/observe_team_service_account test
terraform -chdir=infra/modules/observe_team_service_account/tests/fixtures/merged_access init -backend=false
terraform -chdir=infra/modules/observe_team_service_account/tests/fixtures/merged_access test
```

`tests/test_qoe_rbac_config.py` fails if the module declares a resource other
than the team group, its members, the service accounts and their credit
settings (for example a workspace role or a grant).