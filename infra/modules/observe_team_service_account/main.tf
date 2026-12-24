locals {
  team_slug  = replace(var.team, "_", "-")
  group_name = "svc-${local.team_slug}"
}

resource "observe_rbac_group" "this" {
  name        = local.group_name
  description = "Team ${var.team} service accounts. Object grants name this group; it has no workspace role. Managed by Terraform in healthcare-network-qoe."
}

resource "observe_service_account" "this" {
  for_each = var.accounts

  label       = "svc-${local.team_slug}-${each.key}"
  description = "Read-only query account of team ${var.team} for ${each.key}. Managed by Terraform in healthcare-network-qoe."
}

resource "observe_rbac_group_member" "this" {
  for_each = var.accounts

  group = observe_rbac_group.this.oid

  member {
    user = observe_service_account.this[each.key].oid
  }
}

resource "observe_layered_setting_record" "daily_query_credits" {
  for_each = var.accounts

  name          = "svc-${local.team_slug}-${each.key} daily query credit limit"
  setting       = "QueryGovernor.userCreditsPerDay"
  value_float64 = each.value.daily_query_credit_limit
  target        = observe_service_account.this[each.key].oid
}
