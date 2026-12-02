resource "observe_dataset" "path_five_minute_grid" {
  name        = "SDWAN QoE/Edge Heartbeat Spine"
  freshness   = "5m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags, { environment = "dev" })

  data_table_view_state = jsonencode({
    cellValuePresentation = []
    columnOrderOverride   = []
    columnVisibility      = []
    columnWidths          = []
    viewType              = "Auto"
  })

  inputs = {
    "sdwan_prometheus"   = var.sdwan_prometheus_dataset_oid
    "sdwan_edge_devices" = regex(local.sdwan_qoe_input_oid_pattern, var.sdwan_edge_devices_oid)
  }

  stage {
    alias    = "ActiveEdges"
    input    = "sdwan_edge_devices"
    pipeline = file("${path.module}/opal/active_edges.opal")
  }

  stage {
    input    = "sdwan_prometheus"
    pipeline = file("${path.module}/opal/edge_heartbeat.opal")
  }

  depends_on = [var.sdwan_edge_devices_oid]
}
