resource "observe_dashboard" "wireless_overview" {
  name        = "Wireless/Overview"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  stages      = file("${path.module}/dashboards/wireless_overview.stages.json")
  layout      = file("${path.module}/dashboards/wireless_overview.layout.json")
}

resource "observe_dashboard" "wireless_trends" {
  name        = "Wireless/Trends"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  stages      = file("${path.module}/dashboards/wireless_trends.stages.json")
  layout      = file("${path.module}/dashboards/wireless_trends.layout.json")
}
