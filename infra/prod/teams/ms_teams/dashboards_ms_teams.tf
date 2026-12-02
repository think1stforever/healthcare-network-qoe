resource "observe_dashboard" "ms_teams_overview" {
  name        = "MS Teams Overview"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  stages      = file("${path.module}/dashboards/ms_teams_overview.stages.json")
  layout      = file("${path.module}/dashboards/ms_teams_overview.layout.json")

  depends_on = [observe_dataset.call_records]
}
