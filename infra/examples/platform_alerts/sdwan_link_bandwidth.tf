# Standalone reference integration template (not wired into infra/prod/teams.tf in this public snapshot).
# Requires tenant_operations.tf, monitor_alert_webhook.tf, trend_monitors.tf, and module.platform in a full deployment.

locals {
  sdwan_link_bandwidth_rule = {
    threshold_pct       = 80
    margin_pct          = 20
    min_pct             = 50
    min_history_buckets = 8
    row_key             = "sdwan_link_bandwidth"
    buckets             = 3
    bucket_minutes      = 30
    ready_minutes       = 10
    min_samples         = 4
  }
  sdwan_link_bandwidth = merge(local.sdwan_link_bandwidth_rule, {
    read_minutes        = (local.sdwan_link_bandwidth_rule.buckets + 1) * local.sdwan_link_bandwidth_rule.bucket_minutes + local.sdwan_link_bandwidth_rule.ready_minutes
    consecutive_minutes = (local.sdwan_link_bandwidth_rule.buckets - 1) * local.sdwan_link_bandwidth_rule.bucket_minutes
  })
  sdwan_link_bandwidth_groupings = ["edge_name", "link", "site_code", "region", "sub_type"]
  sdwan_link_bandwidth_event_body = jsonencode(merge(local.monitor_alert_envelope, {
    details = merge({
      for column in local.sdwan_link_bandwidth_groupings :
      column => "{{#alert.valuesByName.${column}}}{{value}}{{/alert.valuesByName.${column}}}"
      }, {
      title        = "{{monitor.name}}"
      value        = local.monitor_alert_last_value
      unit         = "%"
      dashboardUrl = local.itsm_bridge_alert_page_url
      alarmDataUrl = "{{alert.dataUrl}}"
      subject      = "{{#alert.valuesByName.edge_name}}{{value}}{{/alert.valuesByName.edge_name}} | {{#alert.valuesByName.link}}{{value}}{{/alert.valuesByName.link}}"
      action       = "Check the traffic and the capacity of this SD-WAN link. The ServiceNow incident (ITSM Bridge Test) follows in this thread."
    })
  }))
}

resource "observe_monitor_v2" "sdwan_link_bandwidth" {
  count                                 = local.observe_tenant_operations_alert_configuration_complete ? 1 : 0
  ai_sre_investigation_window           = local.ai_sre_incident_triage.investigation_window
  ai_sre_max_investigations_per_monitor = local.ai_sre_incident_triage.max_investigations_per_monitor
  ai_sre_trigger_levels                 = local.ai_sre_incident_triage.trigger_levels
  ai_triaging_mode                      = local.ai_sre_incident_triage.triaging_mode
  data_stabilization_delay              = "0s"
  description                           = "ServiceNow ITSM Bridge pilot (non-prod). An SD-WAN link (edge and link name) whose utilization (the higher of download and upload bytes against the VeloCloud link capacity) was at or above its threshold in each of the last ${local.sdwan_link_bandwidth_rule.buckets} complete ${local.sdwan_link_bandwidth_rule.bucket_minutes}-minute buckets. Threshold: ${local.sdwan_link_bandwidth_rule.threshold_pct}%, or the link's slot p90 (Observe_Platform/Trend/Baseline_Slots_Bandwidth) + ${local.sdwan_link_bandwidth_rule.margin_pct} points when that is lower, but at least ${local.sdwan_link_bandwidth_rule.min_pct}%; ${local.sdwan_link_bandwidth_rule.threshold_pct}% when the slot has fewer than ${local.sdwan_link_bandwidth_rule.min_history_buckets} buckets. A bucket needs ${local.sdwan_link_bandwidth_rule.min_samples} samples and a capacity; counter resets are skipped; LAB edges are left out. Sent to ServiceNow ITSM Bridge Test through wf-observe-monitor-v2-router. Owner sdwan; rule approver: the platform owner. See https://github.com/YOUR_ORG/healthcare-network-qoe/blob/main/infra/docs/SDWAN_LINK_BANDWIDTH.md."
  lookback_time                         = format("%dh%dm0s", floor(local.sdwan_link_bandwidth.read_minutes / 60), local.sdwan_link_bandwidth.read_minutes % 60)
  max_alerts_per_hour                   = 50
  name                                  = "Platform/SD-WAN Link Bandwidth Utilization"
  rule_kind                             = "threshold"

  inputs = {
    "Metrics"  = local.sdwan_link_never_up_input_oid
    "Sites"    = local.sdwan_sites_dataset_oid
    "Baseline" = regex(local.trend_input_oid_pattern, module.platform.trend_baseline_bandwidth_dataset_oid)
  }

  scheduling {
    scheduled {
      alarm_mode = "ongoing"
      raw_cron   = "10,40 * * * *"
      timezone   = var.observe_usage_timezone
    }
  }

  rules {
    level = "warning"

    threshold {
      aggregation       = "min"
      value_column_name = "highest_util_pct"

      compare_values {
        compare_fn = "greater_or_equal"
        value_float64 = [
          local.sdwan_link_bandwidth.min_pct,
        ]
      }
    }
  }

  dynamic "groupings" {
    for_each = ["edge_name", "link", "site_code", "region", "sub_type"]

    content {
      column_path {
        name = groupings.value
      }
    }
  }

  dynamic "actions" {
    for_each = local.itsm_bridge_router_webhook_enabled ? [local.sdwan_link_bandwidth_event_body] : []

    content {
      levels                 = ["warning"]
      send_end_notifications = true

      action {
        type = "webhook"

        webhook {
          body   = actions.value
          method = "post"
          url    = data.azurerm_key_vault_secret.tenant_operations_teams_webhook[0].value

          headers {
            header = "Content-Type"
            value  = "application/json"
          }
        }
      }
    }
  }

  stage {
    input        = "Metrics"
    output_stage = false
    pipeline     = templatefile("${path.root}/opal/sdwan_link_bandwidth.opal.tftpl", local.sdwan_link_bandwidth)
  }
}
