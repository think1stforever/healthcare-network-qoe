locals {
  site_quality_input_oid_pattern = "^o:::dataset:[0-9]+"
}

resource "observe_dataset" "site_quality_30m" {
  name        = "MS_Teams/Site_Quality_30m"
  description = "MS Teams call quality per site_code in 30-minute buckets of the call start: calls, caller_calls, poor_calls (Poor and Critical), poor_call_pct, unknown_calls, unknown_pct, avg_qoe_score, and site_region and site_type from SDWAN/Sites. A call counts once at each distinct site of its two ends. No names, user IDs, call IDs or IPs. Reads MS Teams/Call Records and does not change it. Calls arrive about 90 minutes late. See infra/docs/MS_TEAMS_IMPORT.md."
  freshness   = "30m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  inputs = {
    "Call_Records" = regex(local.site_quality_input_oid_pattern, observe_dataset.call_records.oid)
    "Sites"        = regex(local.site_quality_input_oid_pattern, var.sdwan_sites_oid)
  }

  stage {
    input    = "Call_Records"
    pipeline = file("${path.module}/opal/site_quality_30m.opal")
  }

  depends_on = [observe_dataset.call_records, var.sdwan_sites_oid]
}
