output "dataset_access_targets" {
  description = "OID and object tags of every managed dataset in this module, for the root dataset grants and the owner-tag check."
  value = {
    site_health_5m_curated = {
      oid         = observe_dataset.site_health_5m_curated.oid
      object_tags = observe_dataset.site_health_5m_curated.object_tags
    }
  }
}

output "dashboard_ids" {
  description = "Observe IDs of the team dashboards, for their object ACL (Stage 3b batch 6)."
  value = {
    wireless_overview = observe_dashboard.wireless_overview.id
    wireless_trends   = observe_dashboard.wireless_trends.id
  }
}
