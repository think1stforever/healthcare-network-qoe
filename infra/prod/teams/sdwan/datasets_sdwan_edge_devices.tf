resource "observe_dataset" "sdwan_edge_devices" {
  name        = "SDWAN/Edge Devices"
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
    "sdwan_velocloud" = var.velocloud_raw_dataset_oid
  }

  stage {
    pipeline = file("${path.module}/opal/sdwan_edge_devices.opal")
  }
}
