resource "observe_dataset" "site_health_5m_curated" {
  name        = "Wireless/site_health_5m_curated"
  freshness   = "2m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  data_table_view_state = "{\"viewType\":\"Auto\",\"columnWidths\":[],\"columnVisibility\":[],\"columnOrderOverride\":[[0,\"poll_time\"]],\"cellValuePresentation\":[]}"

  inputs = {
    "wireless_raw" = var.wireless_raw_dataset_oid
  }

  stage {
    pipeline = file("${path.module}/opal/site_health_5m_curated.opal")
  }
}
