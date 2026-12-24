locals {
  obs_sync_qoe_v2_route_definitions = {
    site_qoe = {
      source_table      = "NETOPS_DB.TELEMETRY_STG.QOE_V2_SITE_QOE"
      dataset_name      = "SDWAN/QoE/V2_Site_Score/Dev"
      access_target_key = "sdwan_qoe_v2_site_score_dev"
      pipeline_template = "opal/obs_sync_site_qoe.opal.tftpl"
    }
    component_score = {
      source_table      = "NETOPS_DB.TELEMETRY_STG.QOE_V2_COMPONENT_SCORE"
      dataset_name      = "SDWAN/QoE/V2_Component_Score/Dev"
      access_target_key = "sdwan_qoe_v2_component_score_dev"
      pipeline_template = "opal/obs_sync_component_score.opal.tftpl"
    }
    edge_score = {
      source_table      = "NETOPS_DB.TELEMETRY_STG.QOE_V2_EDGE_SCORE"
      dataset_name      = "SDWAN/QoE/V2_Edge_Score/Dev"
      access_target_key = "sdwan_qoe_v2_edge_score_dev"
      pipeline_template = "opal/obs_sync_edge_score.opal.tftpl"
    }
    path_score = {
      source_table      = "NETOPS_DB.TELEMETRY_STG.QOE_V2_PATH_SCORE"
      dataset_name      = "SDWAN/QoE/V2_Path_Score/Dev"
      access_target_key = "sdwan_qoe_v2_path_score_dev"
      pipeline_template = "opal/obs_sync_path_score.opal.tftpl"
    }
  }
}
