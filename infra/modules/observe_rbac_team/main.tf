terraform {
  required_version = ">= 1.3.0"

  required_providers {
    observe = {
      source  = "observeinc/observe"
      version = "~> 0.14"
    }
  }
}

resource "observe_rbac_group" "this" {
  name        = var.group_name
  description = var.description
}

data "observe_user" "members" {
  for_each = var.manage_members ? toset(var.member_emails) : toset([])
  email    = each.value
}

resource "observe_rbac_group_member" "this" {
  for_each = var.manage_members ? data.observe_user.members : {}

  group = observe_rbac_group.this.oid

  member {
    user = each.value.oid
  }
}

resource "observe_grant" "this" {
  for_each = var.roles
  subject  = observe_rbac_group.this.oid
  role     = each.value
}
