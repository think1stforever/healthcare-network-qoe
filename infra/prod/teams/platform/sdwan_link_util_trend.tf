# Standalone reference template (not wired into infra/prod/teams.tf in this public snapshot).
# Full root deployment also includes trend_baseline.tf, dns_health.tf, dashboards.tf, and skills_datasets.tf.

resource "observe_dataset" "sdwan_link_util_30m" {
  name                   = "Observe_Platform/Trend/SDWAN_Link_Utilization_30m"
  description            = "SD-WAN link utilization in 30-minute buckets per edge and link: util_pct = the higher of download and upload bytes against the VeloCloud link capacity, tests = the smaller of the rx and tx counter samples. A bucket with a counter reset, no capacity or a value outside 0-100 has no row. LAB edges are left out. Reads the vceLinkTot and vceLinkCapacityBpsGauge rows of SDWAN/Prometheus Metrics and does not change them. Input of the trend baseline job (row sdwan_link_bandwidth, Baseline_Slots_Bandwidth) for Platform/SD-WAN Link Bandwidth Utilization (infra/docs/SDWAN_LINK_BANDWIDTH.md)."
  freshness              = "10m0s"
  rematerialization_mode = "skip_rematerialization"
  object_tags            = merge(var.production_dataset_object_tags, var.team_object_tags)

  inputs = {
    "Link_State" = regex(local.trend_input_oid_pattern, var.sdwan_trend_input_oids["Link_State"])
  }

  stage {
    input    = "Link_State"
    pipeline = file("${path.module}/opal/trend/sdwan_link_util_30m.opal")
  }
}
