resource "observe_dataset" "qoe_v2_route_datasets" {
  for_each = var.obs_sync_qoe_v2_routes_enabled ? local.obs_sync_qoe_v2_route_definitions : {}

  name        = each.value.dataset_name
  description = "QoE v2 DEV ${each.key} score events from ${each.value.source_table} with five-minute ticks."
  freshness   = "5m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags, { environment = "dev" })

  inputs = {
    "Snowflake_QoE_Publish" = regex(local.sdwan_qoe_input_oid_pattern, var.obs_sync_snowflake_publish_dataset_oid)
  }

  stage {
    pipeline = templatefile("${path.module}/${each.value.pipeline_template}", {
      token_id_literal = jsonencode(var.obs_sync_observe_dev_token_id)
    })
  }
}
