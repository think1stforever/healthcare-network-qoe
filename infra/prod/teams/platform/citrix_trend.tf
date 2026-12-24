# Standalone reference template (not wired into infra/prod/teams.tf in this public snapshot).
# Full root deployment also includes trend_baseline.tf, dns_health.tf, dashboards.tf, and skills_datasets.tf.

resource "observe_dataset" "citrix_attempts_30m" {
  name        = "Observe_Platform/Trend/Citrix_Attempts_30m"
  description = "ControlUp Citrix connection attempts in 30-minute buckets per site_code: tests = attempts_total, failures = attempts_failed + attempts_timed_out_or_canceled + attempts_aborted (the User connection failures definition: all failed attempts, equal to the sum of the failure categories). sub_type is always citrix_connect. Reads ControlUp/Citrix/Connection_Attempts and does not change it. Input of the Platform trend monitors (infra/prod/trend_monitors.tf)."
  freshness   = "10m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  inputs = {
    "Attempts" = regex(local.trend_input_oid_pattern, var.controlup_citrix_dataset_oids.attempts)
  }

  stage {
    input    = "Attempts"
    pipeline = file("${path.module}/opal/trend/citrix_attempts_30m.opal")
  }
}

resource "observe_dataset" "citrix_sessions_30m" {
  name        = "Observe_Platform/Trend/Citrix_Sessions_30m"
  description = "Connected ControlUp Citrix sessions in 30-minute buckets per site_code: tests = the sessions of the site summed over the bucket's 5-minute counts and divided by the number of 5-minute counts the collector sent in the bucket and rounded up (a site with no row in a count has 0 sessions), so a missing count does not look like a drop and a site with almost no sessions is still judged. failures is always 0 and sub_type is always citrix_sessions. Reads ControlUp/Citrix/Sessions_Connected and does not change it. Input of the Platform trend monitors (infra/prod/trend_monitors.tf) and of Observe_Platform/Health/Site_30m."
  freshness   = "10m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  inputs = {
    "Sessions" = regex(local.trend_input_oid_pattern, var.controlup_citrix_dataset_oids.sessions)
  }

  stage {
    input    = "Sessions"
    pipeline = file("${path.module}/opal/trend/citrix_sessions_30m.opal")
  }
}
