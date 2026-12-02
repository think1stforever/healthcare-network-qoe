output "site_dataset_oid" {
  description = "OID of the curated ControlUp/Static/Scout_Site dataset. Consumed by the shared cross-domain site_code correlation tag in ../../correlation_tags.tf."
  value       = module.controlup_site.dataset_oid
}

output "hive_dataset_oid" {
  description = "OID of the curated ControlUp/Static/Hive dataset. Consumed by the shared cross-domain site_code correlation tag in ../../correlation_tags.tf."
  value       = module.controlup_hive.dataset_oid
}

output "dataset_access_targets" {
  value = merge(
    {
      controlup_scout = {
        oid         = module.controlup_scout.dataset_oid
        object_tags = module.controlup_scout.object_tags
      }
      controlup_hive = {
        oid         = module.controlup_hive.dataset_oid
        object_tags = module.controlup_hive.object_tags
      }
      controlup_alert = {
        oid         = module.controlup_alert.dataset_oid
        object_tags = module.controlup_alert.object_tags
      }
      controlup_site = {
        oid         = module.controlup_site.dataset_oid
        object_tags = module.controlup_site.object_tags
      }
    },
    {
      for key, dataset in module.controlup_test : "controlup_test_${key}" => {
        oid         = dataset.dataset_oid
        object_tags = dataset.object_tags
      }
    }
  )
}

output "dashboard_ids" {
  description = "Observe IDs of the team dashboards, for their object ACL (Stage 3b batch 6)."
  value = {
    portal_scouts = observe_dashboard.portal_scouts.id
  }
}
