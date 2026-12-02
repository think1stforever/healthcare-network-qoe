output "target_oids" {
  value = { for key, target in local.prod_targets : key => target.oid }
}
