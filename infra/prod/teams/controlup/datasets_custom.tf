locals {
  controlup_input_oid_pattern = "^o:::dataset:[0-9]+"
  # Keys are raw subtype values used by OPAL; values are display-only leaves.
  controlup_test_subtypes = {
    net_http          = "Net_HTTP"
    net_ping          = "Net_Ping"
    net_traceroute    = "Net_Traceroute"
    net_dns           = "Net_DNS"
    entra_id          = "Entra_ID"
    shell             = "Shell"
    ms_teams          = "MS_Teams"
    mail              = "Mail"
    siteload          = "Site_Load"
    citrix_gateway    = "Citrix_Gateway"
    citrix_storefront = "Citrix_Storefront"
    web_transactions  = "Web_Transactions"
  }
  controlup_test_fail_reason_subtypes = ["net_http", "siteload", "web_transactions"]
}


module "controlup_scout" {
  source = "../../../modules/observe_custom_dataset"

  name        = "ControlUp/Static/Scout"
  description = "Curated ControlUp Scout inventory (Resource, keyed by scout_id). Shared supporting dataset; not duplicated per subtype."
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  inputs      = { "controlup" = data.observe_dataset.controlup_raw.oid }
  pipeline    = templatefile("${path.module}/opal/controlup_scout.opal.tftpl", { prod_token_id = var.prod_token_id, datastream_id = var.datastream_id })
}

module "controlup_hive" {
  source = "../../../modules/observe_custom_dataset"

  name        = "ControlUp/Static/Hive"
  description = "Curated ControlUp Hive inventory (Resource, keyed by the composite hive_type+hive_id). Shared supporting dataset."
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  inputs      = { "controlup" = data.observe_dataset.controlup_raw.oid }
  pipeline    = templatefile("${path.module}/opal/controlup_hive.opal.tftpl", { prod_token_id = var.prod_token_id, datastream_id = var.datastream_id })
}

module "controlup_alert" {
  source = "../../../modules/observe_custom_dataset"

  name        = "ControlUp/Alert"
  description = "Curated ControlUp Alert events (at-least-once, no primary key; raw state_count preserved). Shared supporting dataset."
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  inputs      = { "controlup" = data.observe_dataset.controlup_raw.oid }
  pipeline    = templatefile("${path.module}/opal/controlup_alert.opal.tftpl", { prod_token_id = var.prod_token_id, datastream_id = var.datastream_id })
}

module "controlup_site" {
  source = "../../../modules/observe_custom_dataset"

  name        = "ControlUp/Static/Scout_Site"
  description = "Curated ControlUp Scout Site reference (Resource, keyed by site_code) parsed from Hive execution-location names. Relates Scouts/Tests/Alerts to a physical site, datacenter, or cloud region via (hive_type, hive_id) -> ControlUp/Static/Hive.site_code, and cross-correlates to the canonical SDWAN/Sites registry via the shared site_code correlation tag. Hive/connector location identity; no Site Code is inferred from hostnames, addresses, or coordinates."
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  inputs      = { "controlup" = data.observe_dataset.controlup_raw.oid }
  pipeline    = templatefile("${path.module}/opal/controlup_site.opal.tftpl", { prod_token_id = var.prod_token_id, datastream_id = var.datastream_id })
}


module "controlup_test" {
  source   = "../../../modules/observe_custom_dataset"
  for_each = local.controlup_test_subtypes

  name        = "ControlUp/Test/${each.value}"
  description = "Curated ControlUp Test results for Scout sub_type '${each.key}'. Joins to ControlUp/Static/Scout on scout_id and to ControlUp/Static/Hive on (hive_type, hive_id)."
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  inputs      = { "controlup" = regex(local.controlup_input_oid_pattern, data.observe_dataset.controlup_raw.oid) }
  pipeline    = templatefile("${path.module}/opal/controlup_test.opal.tftpl", { sub_type = each.key, prod_token_id = var.prod_token_id, datastream_id = var.datastream_id, with_fail_reason = contains(local.controlup_test_fail_reason_subtypes, each.key) })

  rematerialization_mode = contains(local.controlup_test_fail_reason_subtypes, each.key) ? null : "must_skip_rematerialization"
}
