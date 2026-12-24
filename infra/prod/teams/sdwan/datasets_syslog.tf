resource "observe_dataset" "syslog_all_syslog_logs" {
  name        = "Syslog/All Syslog Logs"
  freshness   = "2m0s"
  icon_url    = "plants/trees/palm-tree"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags, { product = "syslog" })

  data_table_view_state = "{\"viewType\":\"Auto\",\"columnWidths\":[],\"columnVisibility\":[],\"columnOrderOverride\":[],\"cellValuePresentation\":[]}"

  inputs = {
    "SDWAN/SYSLOGS" = var.sdwan_syslogs_dataset_oid
  }

  stage {
    pipeline = file("${path.module}/opal/syslog_all_syslog_logs.opal")
  }
}

resource "observe_dataset" "syslog_failed_parse_logs" {
  name        = "Syslog/Failed Parse Logs"
  freshness   = "2m0s"
  icon_url    = "military/explosive/bomb"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags, { product = "syslog" })

  data_table_view_state = "{\"viewType\":\"Auto\",\"columnWidths\":[],\"columnVisibility\":[],\"columnOrderOverride\":[],\"cellValuePresentation\":[]}"

  inputs = {
    "Syslog/All Syslog Logs" = regex(local.sdwan_input_oid_pattern, observe_dataset.syslog_all_syslog_logs.oid)
  }

  stage {
    pipeline = file("${path.module}/opal/syslog_failed_parse_logs.opal")
  }

  depends_on = [observe_dataset.syslog_all_syslog_logs]
}

resource "observe_dataset" "syslog_infoblox_logs" {
  name        = "Syslog/Infoblox Logs"
  freshness   = "2m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags, { product = "syslog" })

  data_table_view_state = "{\"viewType\":\"Auto\",\"columnWidths\":[[\"message\",1235]],\"columnVisibility\":[],\"columnOrderOverride\":[[1,\"infoblox_timestamp\"]],\"cellValuePresentation\":[]}"

  inputs = {
    "Syslog/All Syslog Logs" = regex(local.sdwan_input_oid_pattern, observe_dataset.syslog_all_syslog_logs.oid)
  }

  stage {
    pipeline = file("${path.module}/opal/syslog_infoblox_logs.opal")
  }

  depends_on = [observe_dataset.syslog_all_syslog_logs]
}

resource "observe_dataset" "syslog_edge_logs" {
  name        = "Syslog/Edge Logs"
  freshness   = "2m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags, { product = "syslog" })

  data_table_view_state = "{\"viewType\":\"Auto\",\"columnWidths\":[],\"columnVisibility\":[],\"columnOrderOverride\":[],\"cellValuePresentation\":[]}"

  inputs = {
    "EdgeDevices"            = regex(local.sdwan_input_oid_pattern, observe_dataset.sdwan_edge_devices.oid)
    "Syslog/All Syslog Logs" = regex(local.sdwan_input_oid_pattern, observe_dataset.syslog_all_syslog_logs.oid)
  }

  stage {
    input    = "Syslog/All Syslog Logs"
    pipeline = file("${path.module}/opal/syslog_edge_logs.opal")
  }

  depends_on = [observe_dataset.sdwan_edge_devices, observe_dataset.syslog_all_syslog_logs]
}

resource "observe_dataset" "syslog_dns_query_failure_metric" {
  name        = "SYSLOG/DNS Query Failure Metric"
  freshness   = "2m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags, { product = "syslog" })

  data_table_view_state = "{\"viewType\":\"Auto\",\"columnWidths\":[[\"message\",1235]],\"columnVisibility\":[],\"columnOrderOverride\":[[1,\"infoblox_timestamp\"]],\"cellValuePresentation\":[]}"

  inputs = {
    "Syslog/Infoblox Logs" = regex(local.sdwan_input_oid_pattern, observe_dataset.syslog_infoblox_logs.oid)
  }

  stage {
    pipeline = file("${path.module}/opal/syslog_dns_query_failure_metric.opal")
  }

  depends_on = [observe_dataset.syslog_infoblox_logs]
}
