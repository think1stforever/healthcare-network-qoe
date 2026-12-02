output "dataset_oid" {
  description = "OID of the reference table's dataset, used as the Baselines input of the freshness monitors and dashboard."
  value       = observe_reference_table.this.dataset
}
