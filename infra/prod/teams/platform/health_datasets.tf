# Standalone reference template (not wired into infra/prod/teams.tf in this public snapshot).
# Full root deployment also includes trend_baseline.tf, dns_health.tf, dashboards.tf, and skills_datasets.tf.

locals {
  health_judge          = trimspace(file("${path.module}/opal/health/judge.opal"))
  health_slot           = format(local.trend_slot_expression, "bucket_end - 30m", "bucket_end - 30m", "bucket_end - 30m")
  health_link_rule_key  = "sdwan_edge_link_quality"
  health_link_sub_types = ["latency", "jitter", "loss", "qoe", "down"]
  health_site_sources = {
    controlup_site_failure = {
      family    = "controlup"
      prepare   = ""
      site_code = "if(coalesce(hive_type, \"\") = \"custom\", coalesce(site_code, \"unmapped\"), \"cloud\")"
      monitored = "site_code != \"cloud\" and site_code != \"unmapped\""
    }
    controlup_site_slow = {
      family    = "controlup_slow"
      prepare   = "filter sub_type = \"net_http\" or sub_type = \"net_ping\"\nfilter not coalesce(match_regex(service_name, /${local.trend_nonprod_epic_service_pattern}/), false)"
      site_code = "if(coalesce(hive_type, \"\") = \"custom\", coalesce(site_code, \"unmapped\"), \"cloud\")"
      monitored = "site_code != \"cloud\" and site_code != \"unmapped\""
    }
    controlup_site_tests = {
      family    = "controlup_tests"
      prepare   = ""
      site_code = "if(coalesce(hive_type, \"\") = \"custom\", coalesce(site_code, \"unmapped\"), \"cloud\")"
      monitored = "site_code != \"cloud\" and site_code != \"unmapped\""
    }
    citrix_site_sessions = {
      family    = "citrix"
      prepare   = ""
      site_code = "site_code"
      monitored = "site_code != \"unmapped\""
    }
    wireless_site_health = {
      family    = "wireless"
      prepare   = ""
      site_code = "site_code"
      monitored = "site_code != \"unmapped\""
    }
    sdwan_site_link_quality = {
      family    = "sdwan"
      prepare   = local.trend_groupings.sdwan_site.prefilter
      site_code = "site_code"
      monitored = "true"
    }
    ms_teams_site_poor_call = {
      family    = "ms_teams"
      prepare   = "make_col tests:calls, failures:poor_calls, sub_type:\"poor_call\""
      site_code = "site_code"
      monitored = "coalesce(region, \"\") != \"SHARED SERVICES\" and coalesce(site_type, \"\") != \"Business Partner\""
    }
    citrix_site_failure = {
      family    = "citrix"
      prepare   = ""
      site_code = "site_code"
      monitored = "site_code != \"unmapped\""
    }
  }
  health_site_ready = alltrue([for key in keys(local.health_site_sources) : contains(keys(local.trend_monitors), key)])
  health_link_ready = contains(keys(local.trend_monitors), local.health_link_rule_key)
  health_site_list = local.health_site_ready ? [
    for key in sort(keys(local.health_site_sources)) : {
      key   = key
      input = local.trend_monitors[key].input
      steps = templatefile("${path.module}/opal/health/site_source.opal.tftpl", {
        key                 = key
        family              = local.health_site_sources[key].family
        prepare             = local.health_site_sources[key].prepare
        site_code           = local.health_site_sources[key].site_code
        monitored           = local.health_site_sources[key].monitored
        input_prefilter     = lookup(local.trend_input_prefilters, local.trend_monitors[key].input, "") == "" ? "" : "filter ${local.trend_input_prefilters[local.trend_monitors[key].input]}"
        aggregates          = strcontains(local.trend_monitors[key].measure_def.aggregates, "failures:") ? local.trend_monitors[key].measure_def.aggregates : "${local.trend_monitors[key].measure_def.aggregates}, failures:sum(failures)"
        lower_is_bad        = local.trend_monitors[key].measure_def.lower
        value               = local.trend_monitors[key].measure_def.value
        unit                = trimspace(local.trend_monitors[key].measure_def.unit)
        group_by            = join(", ", distinct(concat(["sub_type"], local.trend_groupings[local.trend_monitors[key].grouping].group_by, ["monitored"])))
        group_key           = local.trend_monitors[key].group_key
        floor               = local.trend_monitors[key].floor
        min_samples         = local.trend_monitors[key].min_samples
        min_history_buckets = local.trend_monitors[key].min_history_buckets
        ready_minutes       = local.trend_monitors[key].ready_minutes
        baseline_factor     = local.trend_monitors[key].baseline_factor
        delta_pct           = local.trend_monitors[key].delta_pct
      })
    }
  ] : []
  health_link_rule = local.health_link_ready ? local.trend_monitors[local.health_link_rule_key] : null
}

resource "observe_dataset" "health_site_30m" {
  count = local.health_site_ready ? 1 : 0

  name                  = "Observe_Platform/Health/Site_30m"
  description           = "Health of each site in 30-minute buckets: one row per site_code, source (controlup, controlup_slow and controlup_tests:<test type>, sdwan:<sub type>, ms_teams:poor_call, citrix:citrix_connect and citrix_sessions, wireless:<sub type>) and bucket, with the value, the source's own normal (slot p90 from Observe_Platform/Trend/Baseline_Slots or Baseline_Slots_Wireless) and state ok, degraded, bad or no_data by the same rule as the source's trend monitor (monitor_catalog.csv; lower is bad for the counts). bad = the monitor flag of one bucket. Rows without a site keep site_code unmapped or cloud and are never bad. Not accelerated (runs at query time); the read query computes the data age from bucket_end and complete from ready_minutes. Reads the trend summaries and does not change them. See infra/docs/HEALTH_DATASETS.md."
  acceleration_disabled = true
  object_tags           = merge(var.production_dataset_object_tags, var.team_object_tags)

  inputs = {
    "controlup_test_30m"        = regex(local.trend_input_oid_pattern, observe_dataset.controlup_test_30m.oid)
    "sdwan_link_30m"            = regex(local.trend_input_oid_pattern, observe_dataset.sdwan_link_30m.oid)
    "ms_teams_site_quality_30m" = regex(local.trend_input_oid_pattern, var.ms_teams_site_quality_dataset_oid)
    "citrix_attempts_30m"       = regex(local.trend_input_oid_pattern, observe_dataset.citrix_attempts_30m.oid)
    "citrix_sessions_30m"       = regex(local.trend_input_oid_pattern, observe_dataset.citrix_sessions_30m.oid)
    "wireless_site_30m"         = regex(local.trend_input_oid_pattern, observe_dataset.wireless_site_30m.oid)
    "Sites"                     = regex(local.trend_input_oid_pattern, var.sdwan_sites_dataset_oid)
    "Baseline"                  = regex(local.trend_input_oid_pattern, observe_reference_table.trend_baseline_slots.dataset)
    "Baseline_Wireless"         = regex(local.trend_input_oid_pattern, observe_reference_table.trend_baseline_slots_wireless.dataset)
  }

  stage {
    input = local.health_site_list[0].input
    pipeline = templatefile("${path.module}/opal/health/site_30m.opal.tftpl", {
      first  = local.health_site_list[0]
      others = slice(local.health_site_list, 1, length(local.health_site_list))
      slot   = local.health_slot
      judge  = local.health_judge
    })
  }

  depends_on = [observe_dataset.controlup_test_30m, observe_dataset.sdwan_link_30m, observe_dataset.citrix_attempts_30m, observe_dataset.citrix_sessions_30m, observe_dataset.wireless_site_30m]
}

resource "observe_dataset" "health_link_30m" {
  count = local.health_link_ready ? 1 : 0

  name                  = "Observe_Platform/Health/Link_30m"
  description           = "Health of each SD-WAN link in 30-minute buckets: one row per edge_name, link and bucket with site_code, the QoE link thresholds (critical latency, jitter and loss samples from SDWAN/QoE/Link_Score/Prod), link QoE (average and samples under 8.5), SNMP down samples and a state per sub type and overall (worst): the SD-WAN edge trend rule (monitor_catalog.csv) on the link's own samples against the edge's slot p90; edge_flagged is the exact edge monitor flag (all counted links of the edge). A standby backup link (counted false) is never bad. Not accelerated (runs at query time); the read query computes the data age from bucket_end and complete from ready_minutes. Reads Observe_Platform/Trend/SDWAN_Link_30m and does not change it. See infra/docs/HEALTH_DATASETS.md."
  acceleration_disabled = true
  object_tags           = merge(var.production_dataset_object_tags, var.team_object_tags)

  inputs = {
    "SDWAN_Link_30m" = regex(local.trend_input_oid_pattern, observe_dataset.sdwan_link_30m.oid)
    "Sites"          = regex(local.trend_input_oid_pattern, var.sdwan_sites_dataset_oid)
    "Baseline"       = regex(local.trend_input_oid_pattern, observe_reference_table.trend_baseline_slots.dataset)
  }

  stage {
    input = "SDWAN_Link_30m"
    pipeline = templatefile("${path.module}/opal/health/link_30m.opal.tftpl", {
      key                 = local.health_link_rule_key
      value               = local.health_link_rule.measure_def.value
      min_samples         = local.health_link_rule.min_samples
      min_history_buckets = local.health_link_rule.min_history_buckets
      ready_minutes       = local.health_link_rule.ready_minutes
      floor               = local.health_link_rule.floor
      baseline_factor     = local.health_link_rule.baseline_factor
      delta_pct           = local.health_link_rule.delta_pct
      group_key           = local.health_link_rule.group_key
      slot                = local.health_slot
      judge               = local.health_judge
      sub_types           = local.health_link_sub_types
    })
  }

  depends_on = [observe_dataset.sdwan_link_30m]
}

resource "observe_dataset" "health_tenant_1h" {
  name                  = "Observe_Platform/Health/Tenant_1h"
  description           = "Health of the shared services that have no site, in 1-hour buckets, for every site card. Today one source: dns:servfail, one row per Infoblox DNS server and hour with lookups, SERVFAIL lookups (noise names left out), the SERVFAIL percent and state bad (10 percent or more of at least 10,000 lookups, the limits of Platform/DNS Server SERVFAIL; the monitor needs 3 hours together), ok or no_data (under 10,000 lookups). There is no normal, so no degraded. Not accelerated (runs at query time); the read query computes the data age from bucket_end and complete from ready_minutes. Reads Infoblox/DNS/Server_1h and does not change it. See infra/docs/HEALTH_DATASETS.md."
  acceleration_disabled = true
  object_tags           = merge(var.production_dataset_object_tags, var.team_object_tags)

  inputs = {
    "Server_1h" = regex(local.trend_input_oid_pattern, observe_dataset.dns_server_1h.oid)
  }

  stage {
    input = "Server_1h"
    pipeline = templatefile("${path.module}/opal/health/tenant_1h.opal.tftpl", {
      noise            = local.dns_health.noise
      servfail_percent = local.dns_health.servfail_alert_percent
      min_lookups      = local.dns_health.server_min_lookups
      ready_minutes    = 30
    })
  }

  depends_on = [observe_dataset.dns_server_1h]
}
