# Standalone reference integration template (not wired into infra/prod/teams.tf in this public snapshot).
# Requires tenant_operations.tf, monitor_alert_webhook.tf, trend_monitors.tf, and module.platform in a full deployment.

locals {
  controlup_inventory_drift_input_oid_pattern = "^o:::dataset:[0-9]+"
}

resource "observe_monitor_v2" "controlup_inventory_drift" {
  count                    = local.observe_tenant_operations_alert_configuration_complete ? 1 : 0
  data_stabilization_delay = "0s"
  description              = "The newest ControlUp Hive and Scout snapshots differ from the snapshot at least 150 minutes older: added, removed or renamed Hive or Scout, Hive site_code, Scout sub_type, Hive list, enabled or approved. One card lists the changes. No card when a newest snapshot has less than 80% of the older row count. See infra/docs/CONTROLUP_SCOUT_ALERTS.md."
  lookback_time            = "9h0m0s"
  max_alerts_per_hour      = 20
  name                     = "Platform/ControlUp Inventory Drift"
  rule_kind                = "threshold"

  inputs = {
    "Hives"  = regex(local.controlup_inventory_drift_input_oid_pattern, data.observe_dataset.controlup_alert_hive[0].oid)
    "Scouts" = regex(local.controlup_inventory_drift_input_oid_pattern, data.observe_dataset.controlup_alert_scout[0].oid)
  }

  scheduling {
    scheduled {
      alarm_mode = "ongoing"
      raw_cron   = "55 */3 * * *"
      timezone   = var.observe_usage_timezone
    }
  }

  rules {
    level = "warning"

    threshold {
      aggregation       = "max"
      value_column_name = "n_changes"

      compare_values {
        compare_fn = "greater_or_equal"
        value_float64 = [
          1,
        ]
      }
    }
  }

  groupings {
    column_path {
      name = "drift_run"
    }
  }

  groupings {
    column_path {
      name = "drift_list"
    }
  }

  actions {
    levels                  = ["warning"]
    send_end_notifications  = false
    send_reminders_interval = "168h0m0s"

    action {
      type = "webhook"

      webhook {
        body = jsonencode(merge(local.monitor_alert_envelope, {
          details = {
            title          = "{{monitor.name}}"
            value          = local.monitor_alert_last_value
            unit           = "changes"
            thresholdValue = 1
            subject        = local.monitor_alert_group["drift_list"]
            action         = "Check that each change is planned in ControlUp and the allowlist (runbook: ${local.controlup_scout_alert_doc_url}#inventory-drift)."
            dashboardUrl   = local.controlup_scout_health_dashboard_url
            dashboardTitle = local.controlup_scout_health_dashboard_title
            alarmDataUrl   = "{{alert.dataUrl}}"
          }
        }))
        method = "post"
        url    = data.azurerm_key_vault_secret.tenant_operations_teams_webhook[0].value
      }
    }
  }

  stage {
    input        = "Hives"
    output_stage = false
    pipeline     = file("${path.root}/opal/controlup_inventory_drift.opal")
  }
}
