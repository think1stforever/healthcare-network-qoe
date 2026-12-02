output "group_oid" {
  description = "OID of the team group svc-<team>. Object grants name this group."
  value       = observe_rbac_group.this.oid
}

output "group_name" {
  description = "Name of the team group (svc-<team>)."
  value       = observe_rbac_group.this.name
}

output "accounts" {
  description = "Service accounts by purpose: id (token API path /v1/service-accounts/<id>/api-tokens), oid and label (svc-<team>-<purpose>)."
  value = {
    for purpose, account in observe_service_account.this : purpose => {
      id    = account.id
      oid   = account.oid
      label = account.label
    }
  }
}

output "dataset_viewer_grants" {
  description = "Viewer grant entries of the team group for the service_account_viewer_grants input of observe_qoe_object_access."
  value = [
    for key in sort(tolist(var.dataset_keys)) : {
      dataset_key = key
      subject     = observe_rbac_group.this.oid
      group_name  = local.group_name
    }
  ]
}
