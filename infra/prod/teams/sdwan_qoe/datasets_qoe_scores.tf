resource "observe_dataset" "link_score_prod" {
  name                   = "SDWAN/QoE/Link_Score/Prod"
  description            = "Voice, video and transactional score (10, 5 or 0) per link metric against the link thresholds. Production copy, read by Vendor Portal outside dev as OBSERVE_QOE_LINKS_DATASET_ID."
  freshness              = "2m0s"
  rematerialization_mode = "must_skip_rematerialization"
  object_tags            = merge(var.production_dataset_object_tags, var.team_object_tags)

  data_table_view_state = jsonencode({
    cellValuePresentation = []
    columnOrderOverride   = []
    columnVisibility      = []
    columnWidths          = []
    viewType              = "Auto"
  })

  inputs = {
    "Link_Metrics" = regex(local.sdwan_qoe_input_oid_pattern, observe_dataset.link_metrics.oid)
    "QoE_Scores"   = var.qoe_link_thresholds_dataset_oid
  }

  stage {
    input    = "Link_Metrics"
    pipeline = file("${path.module}/opal/qoe_link_score.opal")
  }
}

resource "observe_dataset" "path_score_prod" {
  name                   = "SDWAN/QoE/Path_Score/Prod"
  description            = "Voice, video and transactional score (10, 5 or 0) per path metric against the path thresholds. Production copy, read by Vendor Portal outside dev as OBSERVE_QOE_PATH_SCORE_DATASET_ID."
  freshness              = "2m0s"
  rematerialization_mode = "must_skip_rematerialization"
  object_tags            = merge(var.production_dataset_object_tags, var.team_object_tags)

  data_table_view_state = jsonencode({
    cellValuePresentation = []
    columnOrderOverride   = []
    columnVisibility      = []
    columnWidths          = []
    viewType              = "Auto"
  })

  inputs = {
    "Path_Metrics" = regex(local.sdwan_qoe_input_oid_pattern, observe_dataset.path_metrics.oid)
    "QoE_Scores"   = var.qoe_path_thresholds_dataset_oid
  }

  stage {
    input    = "Path_Metrics"
    pipeline = file("${path.module}/opal/qoe_path_score.opal")
  }
}