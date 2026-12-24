locals {
  production_dataset_object_tags = {
    environment = var.environment
  }
}

module "controlup" {
  source = "./teams/controlup"

  datastream_id                  = var.controlup_datastream_id
  prod_token_id                  = var.controlup_prod_token_id
  sdwan_sites_dataset_id         = regex("^o:::dataset:([0-9]+)", module.sdwan.dataset_access_targets.sdwan_sites.oid)[0]
  production_dataset_object_tags = local.production_dataset_object_tags
  team_object_tags = {
    team    = "controlup"
    product = "scout"
  }
}

module "sdwan" {
  source = "./teams/sdwan"

  velocloud_raw_dataset_oid      = var.velocloud_raw_dataset_oid
  sdwan_syslogs_dataset_oid      = var.sdwan_syslogs_dataset_oid
  production_dataset_object_tags = local.production_dataset_object_tags
  team_object_tags = {
    team    = "sdwan"
    product = "inventory"
  }
}

module "snowflake_publish" {
  source = "./teams/snowflake_publish"

  team_object_tags = {
    team    = "sdwan"
    product = "qoe"
  }
}

module "sdwan_qoe" {
  source = "./teams/sdwan_qoe"

  sdwan_edge_devices_oid                 = module.sdwan.dataset_access_targets.sdwan_edge_devices.oid
  sdwan_prometheus_dataset_oid           = var.sdwan_prometheus_dataset_oid
  qoe_link_thresholds_dataset_oid        = var.qoe_link_thresholds_dataset_oid
  qoe_path_thresholds_dataset_oid        = var.qoe_path_thresholds_dataset_oid
  obs_sync_snowflake_publish_dataset_oid = module.snowflake_publish.datastream_dataset_oid
  obs_sync_qoe_v2_routes_enabled         = var.obs_sync_qoe_v2_routes_enabled
  obs_sync_observe_dev_token_id          = var.obs_sync_observe_dev_token_id

  production_dataset_object_tags = local.production_dataset_object_tags
  team_object_tags = {
    team    = "sdwan"
    product = "qoe"
  }
}

module "ms_teams" {
  source = "./teams/ms_teams"

  sdwan_sites_oid = module.sdwan.dataset_access_targets.sdwan_sites.oid
  prod_token_id   = var.ms_teams_prod_token_id

  production_dataset_object_tags = local.production_dataset_object_tags
  team_object_tags = {
    team    = "ms_teams"
    product = "call_records"
  }
}

module "wireless" {
  source = "./teams/wireless"

  wireless_raw_dataset_oid       = var.wireless_raw_dataset_oid
  production_dataset_object_tags = local.production_dataset_object_tags
  team_object_tags = {
    team    = "wireless"
    product = "site_health"
  }
}
