output "group_oid" {
  description = "OID of the created RBAC group."
  value       = observe_rbac_group.this.oid
}

output "grant_oids" {
  description = "Map of workspace role -> observe_grant OID."
  value       = { for role, grant in observe_grant.this : role => grant.oid }
}

output "member_oids" {
  description = "Map of member email -> RBAC group member OID."
  value       = { for email, m in observe_rbac_group_member.this : email => m.oid }
}
