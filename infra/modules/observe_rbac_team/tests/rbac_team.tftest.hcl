mock_provider "observe" {
  mock_resource "observe_rbac_group" {
    defaults = {
      oid = "o:::rbacgroup:8000000001"
    }
  }
}

variables {
  group_name = "sso-observe-example"
}

run "grants_every_workspace_role_to_the_group" {
  command = apply

  variables {
    roles = ["dashboard_creator", "dataset_creator", "monitor_creator"]
  }

  assert {
    condition     = keys(observe_grant.this) == ["dashboard_creator", "dataset_creator", "monitor_creator"]
    error_message = "Each workspace role must become one grant keyed by role."
  }

  assert {
    condition     = alltrue([for grant in observe_grant.this : grant.subject == observe_rbac_group.this.oid && length(grant.qualifier) == 0])
    error_message = "Every role must be granted workspace-wide to the group."
  }

  assert {
    condition     = alltrue([for role, grant in observe_grant.this : grant.role == role])
    error_message = "Each grant must carry the role it is keyed by."
  }

  assert {
    condition     = keys(output.grant_oids) == ["dashboard_creator", "dataset_creator", "monitor_creator"]
    error_message = "The module must expose each grant OID by role."
  }
}

run "creates_no_grant_without_roles" {
  command = plan

  assert {
    condition     = length(observe_grant.this) == 0
    error_message = "A group without roles must not receive a workspace grant."
  }
}

run "leaves_sso_managed_membership_alone_by_default" {
  command = plan

  variables {
    member_emails = ["operator@meridian-health.example"]
  }

  assert {
    condition     = length(observe_rbac_group_member.this) == 0
    error_message = "Membership must stay unmanaged unless manage_members is true."
  }
}
