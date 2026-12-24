# Standalone reference integration template (not wired into infra/prod/teams.tf in this public snapshot).
# Requires tenant_operations.tf, monitor_alert_webhook.tf, trend_monitors.tf, and module.platform in a full deployment.

locals {
  controlup_citrix_alert_doc_url           = "https://github.com/YOUR_ORG/healthcare-network-qoe/blob/main/infra/docs/CONTROLUP.md"
  controlup_citrix_silent_minutes          = 15
  controlup_citrix_drop_percent            = 30
  controlup_citrix_attempts_silent_minutes = 120
  controlup_citrix_logon_warning_seconds   = 45
  controlup_citrix_logon_critical_seconds  = 55
  controlup_citrix_logon_min_logons        = 50
  controlup_citrix_failures_limit          = 200
  controlup_citrix_bucket_delay_minutes    = 60
}

resource "observe_monitor_v2" "controlup_citrix_silent" {
  count                    = local.observe_tenant_operations_alert_configuration_complete ? 1 : 0
  data_stabilization_delay = "0s"
  description              = "Teams card through the Correlation Relay relay. The newest row in ControlUp/Citrix/Sessions_Connected is more than ${local.controlup_citrix_silent_minutes} minutes old. The collector sends a snapshot every 5 minutes, so 3 missed cycles mean the Citrix session feed stopped. Looks back 2 hours; a window with no rows counts as 9999 minutes. See ${local.controlup_citrix_alert_doc_url}."
  lookback_time            = "2h0m0s"
  max_alerts_per_hour      = 5
  name                     = "Platform/ControlUp Citrix Sessions Silent"
  rule_kind                = "threshold"

  inputs = {
    "Sessions" = regex(local.entity_health_input_oid_pattern, module.controlup.citrix_sessions_dataset_oid)
  }

  scheduling {
    scheduled {
      alarm_mode = "ongoing"
      raw_cron   = "3,18,33,48 * * * *"
      timezone   = var.observe_usage_timezone
    }
  }

  rules {
    level = "warning"

    threshold {
      aggregation       = "min"
      value_column_name = "minutes_since_last_row"

      compare_values {
        compare_fn = "greater"
        value_float64 = [
          local.controlup_citrix_silent_minutes,
        ]
      }
    }
  }

  stage {
    input        = "Sessions"
    output_stage = false
    pipeline     = file("${path.root}/opal/controlup_citrix_silent.opal")
  }
}

resource "observe_monitor_v2" "controlup_citrix_sessions_drop" {
  count                    = local.observe_tenant_operations_alert_configuration_complete ? 1 : 0
  data_stabilization_delay = "0s"
  description              = "Teams card through the Correlation Relay relay. The total of connected Citrix sessions in the newest 5-minute snapshot is more than ${local.controlup_citrix_drop_percent}% below the average total of the same UTC hour on the other days in the last 7 days. Needs at least 36 snapshots of history for that hour (3 days). Looks back 7 days and 2 hours. See ${local.controlup_citrix_alert_doc_url}."
  lookback_time            = "170h0m0s"
  max_alerts_per_hour      = 5
  name                     = "Platform/ControlUp Citrix Sessions Drop"
  rule_kind                = "threshold"

  inputs = {
    "Sessions" = regex(local.entity_health_input_oid_pattern, module.controlup.citrix_sessions_dataset_oid)
  }

  scheduling {
    scheduled {
      alarm_mode = "ongoing"
      raw_cron   = "8,23,38,53 * * * *"
      timezone   = var.observe_usage_timezone
    }
  }

  rules {
    level = "warning"

    threshold {
      aggregation       = "min"
      value_column_name = "drop_percent"

      compare_values {
        compare_fn = "greater"
        value_float64 = [
          local.controlup_citrix_drop_percent,
        ]
      }
    }
  }

  stage {
    input        = "Sessions"
    output_stage = false
    pipeline     = file("${path.root}/opal/controlup_citrix_sessions_drop.opal")
  }
}

resource "observe_monitor_v2" "controlup_citrix_attempts_silent" {
  count                    = local.observe_tenant_operations_alert_configuration_complete ? 1 : 0
  data_stabilization_delay = "0s"
  description              = "Teams card through the Correlation Relay relay. The newest record in ControlUp/Citrix/Connection_Attempts was collected more than ${local.controlup_citrix_attempts_silent_minutes} minutes ago. The collector sends attempt records only when a 5-minute bucket grows, and the ControlUp batch table sometimes does not move for up to about 70 minutes (2026-12-15), so the limit is ${local.controlup_citrix_attempts_silent_minutes} minutes. It fires when the collector or the ControlUp attempts table stops while the sessions continue. Looks back 4 hours; a window with no records counts as 9999 minutes. See ${local.controlup_citrix_alert_doc_url}."
  lookback_time            = "4h0m0s"
  max_alerts_per_hour      = 5
  name                     = "Platform/ControlUp Citrix Attempts Silent"
  rule_kind                = "threshold"

  inputs = {
    "Attempts" = regex(local.entity_health_input_oid_pattern, module.controlup.citrix_attempts_dataset_oid)
  }

  scheduling {
    scheduled {
      alarm_mode = "ongoing"
      raw_cron   = "13,28,43,58 * * * *"
      timezone   = var.observe_usage_timezone
    }
  }

  rules {
    level = "warning"

    threshold {
      aggregation       = "min"
      value_column_name = "minutes_since_last_row"

      compare_values {
        compare_fn = "greater"
        value_float64 = [
          local.controlup_citrix_attempts_silent_minutes,
        ]
      }
    }
  }

  stage {
    input        = "Attempts"
    output_stage = false
    pipeline     = file("${path.root}/opal/controlup_citrix_attempts_silent.opal")
  }
}

resource "observe_monitor_v2" "controlup_citrix_logon_slow" {
  count                    = local.observe_tenant_operations_alert_configuration_complete ? 1 : 0
  data_stabilization_delay = "0s"
  description              = "Teams card through the Correlation Relay relay. The fleet average Citrix logon duration (sum of logon_duration_ms_sum divided by sum of logons_measured in ControlUp/Citrix/Connection_Attempts) of the newest complete 30-minute bucket is above ${local.controlup_citrix_logon_warning_seconds} s (warning) or ${local.controlup_citrix_logon_critical_seconds} s (critical), the VDI Ops limits. A bucket counts as complete ${local.controlup_citrix_bucket_delay_minutes} minutes after it ends. A bucket with fewer than ${local.controlup_citrix_logon_min_logons} logons is ignored. See ${local.controlup_citrix_alert_doc_url}."
  lookback_time            = "3h0m0s"
  max_alerts_per_hour      = 5
  name                     = "Platform/ControlUp Citrix Average Logon"
  rule_kind                = "threshold"

  inputs = {
    "Attempts" = regex(local.entity_health_input_oid_pattern, module.controlup.citrix_attempts_dataset_oid)
  }

  scheduling {
    scheduled {
      alarm_mode = "ongoing"
      raw_cron   = "7,37 * * * *"
      timezone   = var.observe_usage_timezone
    }
  }

  rules {
    level = "warning"

    threshold {
      aggregation       = "max"
      value_column_name = "avg_logon_s"

      compare_values {
        compare_fn = "greater"
        value_float64 = [
          local.controlup_citrix_logon_warning_seconds,
        ]
      }
    }
  }

  rules {
    level = "critical"

    threshold {
      aggregation       = "max"
      value_column_name = "avg_logon_s"

      compare_values {
        compare_fn = "greater"
        value_float64 = [
          local.controlup_citrix_logon_critical_seconds,
        ]
      }
    }
  }

  stage {
    input        = "Attempts"
    output_stage = false
    pipeline     = file("${path.root}/opal/controlup_citrix_logon_slow.opal")
  }
}

resource "observe_monitor_v2" "controlup_citrix_failures_high" {
  count                    = local.observe_tenant_operations_alert_configuration_complete ? 1 : 0
  data_stabilization_delay = "0s"
  description              = "Teams card through the Correlation Relay relay. The fleet total of failed Citrix connection attempts (attempts_failed + attempts_timed_out_or_canceled + attempts_aborted in ControlUp/Citrix/Connection_Attempts) of the newest complete 30-minute bucket is above ${local.controlup_citrix_failures_limit}. A bucket counts as complete ${local.controlup_citrix_bucket_delay_minutes} minutes after it ends. The limit gave 5 alarms in the replay of 2026-12-14 to 2026-12-17. See ${local.controlup_citrix_alert_doc_url}."
  lookback_time            = "3h0m0s"
  max_alerts_per_hour      = 5
  name                     = "Platform/ControlUp Citrix Connection Failures"
  rule_kind                = "threshold"

  inputs = {
    "Attempts" = regex(local.entity_health_input_oid_pattern, module.controlup.citrix_attempts_dataset_oid)
  }

  scheduling {
    scheduled {
      alarm_mode = "ongoing"
      raw_cron   = "22,52 * * * *"
      timezone   = var.observe_usage_timezone
    }
  }

  rules {
    level = "warning"

    threshold {
      aggregation       = "max"
      value_column_name = "failures"

      compare_values {
        compare_fn = "greater"
        value_float64 = [
          local.controlup_citrix_failures_limit,
        ]
      }
    }
  }

  stage {
    input        = "Attempts"
    output_stage = false
    pipeline     = file("${path.root}/opal/controlup_citrix_failures_high.opal")
  }
}