locals {
  call_records_stage2_pipeline = templatefile("${path.module}/opal/call_records_stage2_main.opal", { prod_token_id = var.prod_token_id })
}

resource "observe_dataset" "call_records" {
  name        = "MS Teams/Call Records"
  freshness   = "2m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  data_table_view_state = file("${path.module}/call_records_view_state.json")

  inputs = {
    "ms_teams_raw" = observe_datastream.ms_teams.dataset
    "SDWAN/Sites"  = regex("^o:::dataset:[0-9]+", var.sdwan_sites_oid)
    "NetClass"     = observe_reference_table.call_records_network_classification.dataset
    "Thresholds"   = observe_reference_table.call_records_qoe_thresholds.dataset
  }

  stage {
    alias    = "CIDRs"
    input    = "SDWAN/Sites"
    pipeline = file("${path.module}/opal/call_records_stage1_cidrs.opal")
  }

  stage {
    input    = "ms_teams_raw"
    pipeline = local.call_records_stage2_pipeline
  }

  depends_on = [var.sdwan_sites_oid]
}
