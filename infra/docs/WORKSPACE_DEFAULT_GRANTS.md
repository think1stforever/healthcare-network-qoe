# Workspace default grants (Stage 1)

The workspace default grants decide who gets a grant on a **new** object.
Until Stage 1, the default was Everyone, view, all object types, so every new
object was visible to every account, also to every team service account.

`infra/prod/workspace_default_grants.tf`
manages the one `observe_workspace_default_grants` of the tenant:

| Group | Permission | Object types |
|---|---|---|
| `sso-observe-readonly` | view | all |
| `sso-observe-creator` | view | all |
| Restricted data role groups (e.g. `sso-observe-security`, from `module.security_role`) | view | all |

Everyone is not in the list. Existing objects do not change.

## What follows the defaults (Dev, 2026-11-05)

A rehearsal in the Dev tenant with the same configuration created one object
of each type with the Terraform account:

| New object | Grants after creation |
|---|---|
| Datastream | Read-only and Creator groups Viewer, the creator Editor |
| The datastream's own dataset | Read-only and Creator groups Viewer, the creator Editor |
| Dashboard | Read-only and Creator groups Viewer, the creator Editor |
| Worksheet | Read-only and Creator groups Viewer, the creator Editor |
| Monitor | Read-only and Creator groups Viewer, the creator Editor |
| Reference table (its dataset) | Read-only and Creator groups Viewer, the creator Editor |
| Derived dataset | **Not the defaults**: a copy of its input's grants (here Everyone Viewer), plus the creator Editor |

- A Creator member could view each new object and could not edit it. The
  creator kept Editor.
- A service account with no role could view none of the new objects, except the
  derived dataset, which copied Everyone from its input.
- Observe support said that monitors do not follow the defaults. In Dev they do.

So Stage 1 stops Everyone on new datastreams, dashboards, worksheets, monitors
and reference tables. A new **derived** dataset keeps Everyone while its input
has Everyone; Stages 2 and 3b fix that.

## Terraform reference tables

Reference-table Viewer grants are split into two groups:

- `reference_tables_before_default_grants`: tables created before default-grant
  hardening. Terraform owns all four Viewer grants (readonly, creator, restricted
  security role, `observe-reader`). Do not move a table out of this map: its
  statements would be destroyed.
- `reference_tables_after_default_grants`: tables created after default-grant
  hardening. Observe creates the readonly, creator and restricted security role
  statements from the defaults when the table is created, so a Terraform grant
  for the same subject fails with "conflict with existing grant". Terraform adds
  only the `observe-reader` grant, because that user is not in the defaults. Add
  every new reference table here.

## Import and plan

The provider imports with any ID and stores `workspace_default_grants`. The
first Prod plan shows `1 to import, 0 to add, 1 to change, 0 to destroy`:
Everyone view goes out and the 3 groups come in. The address is untagged, so it
needs an environment-tag guard entry (update), and the import makes the plan
`shared`, so it needs a `blast_radius` approval.

## Never destroy

`prevent_destroy = true` is set. A destroy calls the API with an **empty**
list (provider code): every new object would then be shared with nobody except
its creator and the admins. Do not remove the resource block and do not revert
the PR to undo Stage 1.

## Rollback

Own PR and gated apply, with the engineering lead's approval: set the `group` blocks to one
block for Everyone (`data.observe_rbac_group.qoe_everyone.oid`, permission
`view`) and apply. The plan shows 1 change. Objects created between the apply
and the rollback keep their grants; give them Everyone with an `observe_grant`
if needed. In an emergency (Terraform cannot run), an admin sets the default
sharing back to Everyone, view in Admin > Workspace settings; the next plan then
shows the change back, and the PR must follow the same day.

Back up pre-hardening default grants in your state storage container before
applying changes so you can audit or revert Everyone sharing if needed.

## Who is affected (Prod, read-only, 2026-11-05)

- Every active person is in the Read-only, Creator or an admin group, so people
  see new objects as before. The legacy Manager groups hold only deleted
  accounts.
- `observe-reader` (60001, an Observe internal account) is in no group. It does
  not see new objects after Stage 1. This is an approved **exception** to the
  `observe-reader` rule (the engineering lead, 2026-11-05, Q44) until Observe answers.
  Internal accounts can be group members (4 internal accounts are members of
  `Admin`), so a group for it is possible later. It ran no query in 30 days.
- New objects are no longer visible to team service accounts unless a grant
  names their `svc-<team>` group.

## Checks after the apply

1. `rbacDefaultSharingGroups`: the 3 groups, view, all object types; no Everyone.
2. The next object that a person creates (or a test datastream created by a
   Platform admin with the engineering lead's approval): Read-only and Creator groups Viewer,
   the creator Editor; `accessCheck` view true for a Read-only and a Creator
   member.
3. The next Prod plan shows no change on `observe_workspace_default_grants.this`.

## Watch

A change in Admin > Workspace settings shows as a change of
`observe_workspace_default_grants.this` in the daily blast-radius plan. Stop
and report it; do not apply it back without the engineering lead.
