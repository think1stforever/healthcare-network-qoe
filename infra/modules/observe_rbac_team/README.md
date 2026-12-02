# Module: `observe_rbac_team`

One Observe RBAC v2 group with its workspace roles and, optionally, its
members, so per-team access stays declarative and reviewable in PRs.

## Why

RBAC drift is a HIPAA-audit risk. Each group is defined exactly once with its
roles, so a PR diff makes any access change obvious.

## Usage

```hcl
module "security_role" {
  source = "../modules/observe_rbac_team"

  group_name  = "sso-observe-security"
  description = "Creator + Security telemetry data"
  roles       = ["dashboard_creator", "dataset_creator", "monitor_creator"]
}
```

Name an SSO-backed group exactly like its IdP group (case-sensitive); Observe
adds users to it at login, so leave `manage_members` off. Restrict an object to
the group with an `observe_resource_grants` outside the module.

> **Note:** membership is opt-in. Set `manage_members = true` only when this
> configuration should own the group's membership. Terraform then adds AND
> removes members to match `member_emails`. The default (`false`) leaves existing
> members untouched, so an omitted or empty list can never delete them.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `group_name` | Display name of the group in the Observe UI. | `string` | — | yes |
| `description` | Optional human-readable description. | `string` | `""` | no |
| `roles` | Workspace-wide `observe_grant` roles, one unqualified grant each (for example `administrator`, `dashboard_creator`). Object roles such as `dataset_viewer` belong in an `observe_resource_grants`. | `set(string)` | `[]` | no |
| `member_emails` | List of Observe user emails. Users must already exist in the instance. | `list(string)` | `[]` | no |
| `manage_members` | When `true`, this module owns group membership from `member_emails` (adds AND removes to match). | `bool` | `false` | no |

## Outputs

| Name | Description |
|---|---|
| `group_oid` | OID of the created `observe_rbac_group`. |
| `grant_oids` | Map of workspace role → `observe_grant` OID. |
| `member_oids` | Map of email → group member OID. |

## Importing existing groups

```bash
terraform import 'module.<name>.observe_rbac_group.this' <GROUP_ID>

terraform import 'module.<name>.observe_grant.this["dashboard_creator"]' <GRANT_ID>

terraform import 'module.<name>.observe_rbac_group_member.this["alice@meridian-health.example"]' <MEMBER_ID>
```

## Notes

- Uses `observe_grant` (RBAC v2). The deprecated `observe_rbac_statement` is not used.
- Observe RBAC v2 no longer lets a group be a member of another group, so a
  group that should have another group's permissions lists the same `roles`.
- Users are looked up via `data.observe_user`. Adding an email that
  doesn't exist in the Observe instance will fail at plan time.
- Tests: `terraform -chdir=infra/modules/observe_rbac_team init -backend=false`
  then `terraform -chdir=infra/modules/observe_rbac_team test`.
