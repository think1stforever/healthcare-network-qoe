output "datastream_id" {
  description = "Observe ID of the team datastream, for its object ACL (Stage 3b datastream batch)."
  value       = observe_datastream.ms_teams.id
}

output "datastream_names" {
  description = "Datastreams this team module manages; each must be declared in the datastream freshness baselines."
  value       = [observe_datastream.ms_teams.name]
}

output "dataset_access_targets" {
  value = {
    ms_teams_call_records = {
      oid         = observe_dataset.call_records.oid
      object_tags = observe_dataset.call_records.object_tags
    }
    ms_teams_site_quality_30m = {
      oid         = observe_dataset.site_quality_30m.oid
      object_tags = observe_dataset.site_quality_30m.object_tags
    }
  }
}

output "site_quality_30m_dataset_oid" {
  description = "Dataset OID of MS_Teams/Site_Quality_30m, the input of the MS Teams site trend monitor."
  value       = observe_dataset.site_quality_30m.oid
}

output "call_records_network_classification_dataset_oid" {
  description = "Dataset OID of Reference Tables/MS Teams/Call Records Network Classification."
  value       = observe_reference_table.call_records_network_classification.dataset
}

output "call_records_qoe_thresholds_dataset_oid" {
  description = "Dataset OID of Reference Tables/MS Teams/Call Records QoE Thresholds."
  value       = observe_reference_table.call_records_qoe_thresholds.dataset
}

output "dashboard_ids" {
  description = "Observe IDs of the team dashboards, for their object ACL (Stage 3b batch 6)."
  value = {
    ms_teams_overview = observe_dashboard.ms_teams_overview.id
  }
}
