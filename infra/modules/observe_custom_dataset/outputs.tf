output "dataset_oid" {
  description = "OID of the created custom dataset."
  value       = observe_dataset.this.oid
}

output "dataset_id" {
  description = "Numeric ID of the dataset (last segment of the OID)."
  value       = observe_dataset.this.id
}

output "object_tags" {
  description = "Object tags configured on the managed dataset."
  value       = var.object_tags
}
