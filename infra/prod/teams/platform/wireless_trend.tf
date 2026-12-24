# Standalone reference template (not wired into infra/prod/teams.tf in this public snapshot).
# Full root deployment also includes trend_baseline.tf, dns_health.tf, dashboards.tf, and skills_datasets.tf.

resource "observe_dataset" "wireless_site_30m" {
  name        = "Observe_Platform/Trend/Wireless_Site_30m"
  description = "Wireless site health in 30-minute buckets per site_code and sub type (client, wireless_client, ap, wlc, network_device): tests = the clients or devices summed over the bucket's 5-minute polls, failures = those not in good health. A sub type with no client or device at the site has no row. A site with no site_code is unmapped. Reads Wireless/site_health_5m_curated and does not change it. Input of the Platform trend monitors (infra/prod/trend_monitors.tf) and of Observe_Platform/Health/Site_30m."
  freshness   = "10m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  inputs = {
    "Wireless" = regex(local.trend_input_oid_pattern, var.wireless_site_health_dataset_oid)
  }

  stage {
    input    = "Wireless"
    pipeline = file("${path.module}/opal/trend/wireless_site_30m.opal")
  }
}
