resource "observe_dataset" "path_thresholds_dynamic" {
  name        = "SDWAN/QoE/Path_Thresholds_Dynamic"
  description = "Dynamic latency thresholds per SD-WAN path: 24-hour mean plus 2 (Fair) or 3 (Critical) times sigma, with sigma floored at max(sigma, 2 ms, 10% of the mean). No threshold when the path has fewer than 6 samples. Input of SDWAN/QoE/Path_Score_Dynamic."
  freshness   = "2m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  data_table_view_state = jsonencode({
    cellValuePresentation = []
    columnOrderOverride   = []
    columnVisibility      = []
    columnWidths          = []
    viewType              = "Auto"
  })

  inputs = {
    "RAW_PROMETHEUS" = var.sdwan_prometheus_dataset_oid
  }

  stage {
    input    = "RAW_PROMETHEUS"
    pipeline = file("${path.module}/opal/qoe_path_thresholds_dynamic.opal")
  }
}

resource "observe_dataset" "path_score_dynamic" {
  name        = "SDWAN/QoE/Path_Score_Dynamic"
  description = "Voice, video and transactional score (10, 5 or 0) per path metric. Latency uses the dynamic per-path thresholds of SDWAN/QoE/Path_Thresholds_Dynamic; jitter and loss use the static thresholds. A latency value without a dynamic threshold gets no score."
  freshness   = "2m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  data_table_view_state = jsonencode({
    cellValuePresentation = []
    columnOrderOverride   = []
    columnVisibility      = []
    columnWidths          = []
    viewType              = "Auto"
  })

  inputs = {
    "Path_Metrics" = regex(local.sdwan_qoe_input_oid_pattern, observe_dataset.path_metrics.oid)
    "Thresholds"   = regex(local.sdwan_qoe_input_oid_pattern, observe_dataset.path_thresholds_dynamic.oid)
    "QoE_Scores"   = var.qoe_path_thresholds_dataset_oid
  }

  stage {
    input    = "Path_Metrics"
    pipeline = file("${path.module}/opal/qoe_path_score_dynamic.opal")
  }
}

resource "observe_dataset" "path_latency_deviations" {
  name        = "SDWAN/QoE/Path_Latency_Deviations"
  description = "Hourly average latency of each SD-WAN path to its first hub against its 6-hour baseline: mean plus 2 (Fair) or 3 (Critical) times sigma, with sigma floored at max(sigma, 2 ms, 10% of the mean). Read by the monitor SDWAN/Path Latency Critical Deviation."
  freshness   = "2m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  data_table_view_state = jsonencode({
    cellValuePresentation = []
    columnOrderOverride   = []
    columnVisibility      = []
    columnWidths          = []
    viewType              = "Auto"
  })

  inputs = {
    "RAW_PROMETHEUS" = var.sdwan_prometheus_dataset_oid
    "EdgeDevices"    = var.sdwan_edge_devices_oid
  }

  stage {
    alias    = "Latency"
    input    = "RAW_PROMETHEUS"
    pipeline = file("${path.module}/opal/qoe_path_latency_series.opal")
  }

  stage {
    alias    = "Baseline"
    input    = "Latency"
    pipeline = file("${path.module}/opal/qoe_path_latency_baseline.opal")
  }

  stage {
    input    = "Latency"
    pipeline = file("${path.module}/opal/qoe_path_latency_deviations.opal")
  }
}

resource "observe_monitor_v2" "path_latency_critical_deviation" {
  name                     = "SDWAN/Path Latency Critical Deviation"
  description              = "An edge's path to its hub has an hourly latency above the Critical line of its 6-hour baseline (SDWAN/QoE/Path_Latency_Deviations). Scope: the POC edges SITE002 and SITE003. No action rule."
  data_stabilization_delay = "0s"
  disabled                 = false
  lookback_time            = "5m0s"
  max_alerts_per_hour      = -1
  rule_kind                = "threshold"
  object_tags              = merge(var.production_dataset_object_tags, var.team_object_tags)

  custom_variables = jsonencode({
    message = "https://000000000000.observeinc.com/workspace/40000001/dashboard/${observe_dashboard.copies["edge_qoe"].id}?param-EdgeName={{alert.valuesByName.edgeName.value}}"
    title   = ""
  })

  inputs = {
    "SDWAN/QoE/Path_Latency_Deviations" = regex(local.sdwan_qoe_input_oid_pattern, observe_dataset.path_latency_deviations.oid)
  }

  stage {
    pipeline = file("${path.module}/opal/monitor_path_latency_critical_deviation.opal")
  }

  groupings {
    column_path {
      name = "edgeName"
    }
  }

  groupings {
    column_path {
      name = "hub"
    }
  }

  rules {
    level = "error"

    threshold {
      aggregation       = "any_of"
      value_column_name = "aboveBaseline"

      compare_values {
        compare_fn    = "less"
        value_float64 = [0]
      }
    }
  }
}
