module "controlup_citrix_sessions" {
  source = "../../../modules/observe_custom_dataset"

  name        = "ControlUp/Citrix/Sessions_Connected"
  description = "Curated ControlUp Citrix Sessions Connected (Event). One row per site_code per 5-minute interval: connected Citrix sessions mapped to a site by the collector (site_code = unmapped for home, public and VPN clients). A site with no sessions sends no row, so a missing site in the newest interval_end is 0. The sum over all site_code for one interval_end is all connected sessions. Joins to SDWAN/Sites, ControlUp/Static/Hive and MS Teams on the site_code correlation tag. No user, client name or per-user IP is stored."
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  inputs      = { "controlup" = data.observe_dataset.controlup_raw.oid }
  pipeline    = templatefile("${path.module}/opal/controlup_citrix_sessions.opal", { prod_token_id = var.prod_token_id, datastream_id = var.datastream_id })
}

module "controlup_citrix_attempts" {
  source = "../../../modules/observe_custom_dataset"

  name        = "ControlUp/Citrix/Connection_Attempts"
  description = "Curated ControlUp Citrix connection attempts (Event). One row per site_code per 5-minute bucket (valid from the bucket start): attempts_total, attempts_succeeded, attempts_failed, attempts_timed_out_or_canceled, attempts_aborted, attempts_other, with failure_stages and failure_categories counts. logons_measured and logon_duration_ms_sum give the logon duration of the successful attempts (average = sum of logon_duration_ms_sum / sum of logons_measured; null before 2026-12-15 18:21Z). The collector re-sends each bucket for 2 hours; the dataset keeps the row with the largest attempts_total, then the largest logons_measured. The source lags about 40 minutes. User connection failures = attempts_failed + attempts_timed_out_or_canceled + attempts_aborted (all failed attempts, equal to the sum of failure_categories). Joins to SDWAN/Sites, ControlUp/Static/Hive and MS Teams on the site_code correlation tag."
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  inputs      = { "controlup" = data.observe_dataset.controlup_raw.oid }
  pipeline    = templatefile("${path.module}/opal/controlup_citrix_attempts.opal", { prod_token_id = var.prod_token_id, datastream_id = var.datastream_id })

  rematerialization_mode = "skip_rematerialization"
}

module "controlup_citrix_unmapped" {
  source = "../../../modules/observe_custom_dataset"

  name        = "ControlUp/Citrix/Unmapped_Clients"
  description = "Curated ControlUp Citrix unmapped client IPs (Event). Clients that the collector could not map to a site (site_code = unmapped): one row per measure and client_ip per 5-minute interval (valid from interval_start). measure = sessions holds sessions_connected; measure = attempts holds attempts_total, attempts_failed, attempts_timed_out_or_canceled, attempts_aborted, logons_measured and logon_duration_ms_sum. The collector sends the top 200 IPs per interval and measure and one client_ip = other row for the rest. ip_class is private, cgnat, public, reserved, ipv6_ula, ipv6_public or other. The collector re-sends attempts rows for 2 hours; the dataset keeps the complete snapshot with the largest total per measure and interval. User connection failures = attempts_failed + attempts_timed_out_or_canceled + attempts_aborted. The client IP is personal data: do not copy it to tickets, chats or documents."
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  inputs      = { "controlup" = regex("^o:::dataset:[0-9]+", data.observe_dataset.controlup_raw.oid) }
  pipeline    = templatefile("${path.module}/opal/controlup_citrix_unmapped_clients.opal", { prod_token_id = var.prod_token_id, datastream_id = var.datastream_id })

  rematerialization_mode = "skip_rematerialization"
}
