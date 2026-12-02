resource "observe_dataset" "link_metrics" {
  name        = "SDWAN/QoE/Link_Metrics"
  description = "SD-WAN link latency, jitter and loss per link in 5-minute buckets, one row per metric. Input of every SDWAN/QoE/Link_Score dataset."
  freshness   = "2m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  data_table_view_state = jsonencode({
    cellValuePresentation = []
    columnOrderOverride   = []
    columnVisibility      = []
    columnWidths          = []
    viewType              = "Auto"
  })

  inputs = {
    "sdwan_prometheus" = var.sdwan_prometheus_dataset_oid
  }

  stage {
    input    = "sdwan_prometheus"
    pipeline = file("${path.module}/opal/qoe_link_metrics.opal")
  }
}

resource "observe_dataset" "path_metrics" {
  name        = "SDWAN/QoE/Path_Metrics"
  description = "SD-WAN path latency, jitter and loss per path in 5-minute buckets, one row per metric. Input of every SDWAN/QoE/Path_Score dataset."
  freshness   = "2m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  data_table_view_state = jsonencode({
    cellValuePresentation = []
    columnOrderOverride   = []
    columnVisibility      = []
    columnWidths          = []
    viewType              = "Auto"
  })

  inputs = {
    "sdwan_prometheus" = var.sdwan_prometheus_dataset_oid
  }

  stage {
    input    = "sdwan_prometheus"
    pipeline = file("${path.module}/opal/qoe_path_metrics.opal")
  }
}