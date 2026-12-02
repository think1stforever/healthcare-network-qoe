output "dataset_access_targets" {
  value = {
    sdwan_edge_devices = {
      oid         = observe_dataset.sdwan_edge_devices.oid
      object_tags = observe_dataset.sdwan_edge_devices.object_tags
    }
    sdwan_sites = {
      oid         = observe_dataset.sdwan_sites.oid
      object_tags = observe_dataset.sdwan_sites.object_tags
    }
    syslog_all_syslog_logs = {
      oid         = observe_dataset.syslog_all_syslog_logs.oid
      object_tags = observe_dataset.syslog_all_syslog_logs.object_tags
    }
    syslog_failed_parse_logs = {
      oid         = observe_dataset.syslog_failed_parse_logs.oid
      object_tags = observe_dataset.syslog_failed_parse_logs.object_tags
    }
    syslog_infoblox_logs = {
      oid         = observe_dataset.syslog_infoblox_logs.oid
      object_tags = observe_dataset.syslog_infoblox_logs.object_tags
    }
    syslog_edge_logs = {
      oid         = observe_dataset.syslog_edge_logs.oid
      object_tags = observe_dataset.syslog_edge_logs.object_tags
    }
    syslog_dns_query_failure_metric = {
      oid         = observe_dataset.syslog_dns_query_failure_metric.oid
      object_tags = observe_dataset.syslog_dns_query_failure_metric.object_tags
    }
  }
}

output "syslog_infoblox_logs_oid" {
  description = "OID of Syslog/Infoblox Logs, the input of the Platform DNS health datasets."
  value       = observe_dataset.syslog_infoblox_logs.oid
}
