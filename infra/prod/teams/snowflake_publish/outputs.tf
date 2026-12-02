output "datastream_id" {
  description = "Observe ID of the managed nonproduction Snowflake publisher datastream."
  value       = observe_datastream.snowflake_publish.id
}

output "datastream_names" {
  description = "Datastreams this module manages; each needs a freshness-baselines row."
  value       = [observe_datastream.snowflake_publish.name]
}

output "datastream_dataset_oid" {
  description = "OID of the datastream-owned backing dataset for downstream route datasets."
  value       = observe_datastream.snowflake_publish.dataset
}
