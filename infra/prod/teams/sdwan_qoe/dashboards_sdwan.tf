locals {
  dashboard_dataset_ids = {
    path_score_id         = observe_dataset.path_score_prod.id
    path_score_dynamic_id = observe_dataset.path_score_dynamic.id
    link_score_id         = observe_dataset.link_score_prod.id
    link_metrics_id       = observe_dataset.link_metrics.id
  }

  dashboard_copies = {
    path_metrics_threshold = {
      name        = "SDWAN/Path Metrics Threshold"
      description = "Path QoE, voice, video and transactional scores, link and path latency and edge logs of one SD-WAN edge. Copy of dashboard 41000071; path scores use the dynamic per-path thresholds of SDWAN/QoE/Path_Score_Dynamic."
    }
    path_metrics = {
      name        = "SDWAN/Path Metrics"
      description = "Path QoE, voice, video and transactional scores and link and path latency of one SD-WAN edge. Copy of dashboard 41000072 on SDWAN/QoE/Path_Score/Prod."
    }
    edge_qoe = {
      name        = "SDWAN/Edge QoE"
      description = "Path and link QoE, latency, jitter and packet loss of one SD-WAN edge. Copy of dashboard 41000073 on SDWAN/QoE/Path_Score/Prod, SDWAN/QoE/Link_Score/Prod and SDWAN/QoE/Link_Metrics."
    }
    link_metrics = {
      name        = "SDWAN/Link Metrics"
      description = "Link transmit and receive metrics of one SD-WAN edge. Copy of dashboard 41000074 on SDWAN/QoE/Path_Score/Prod."
    }
    main_qoe = {
      name        = "SDWAN/Main QoE"
      description = "Regional network QoE and provider QoE from link scores. Copy of dashboard 41000075 on SDWAN/QoE/Link_Score/Prod."
    }
    qoe_replay = {
      name        = "SDWAN/QoE Replay Example"
      description = "Example incident v1 score views and event-time QoE features. Copy of dashboard 41000076 on SDWAN/QoE/Path_Score/Prod, SDWAN/QoE/Path_Score_Dynamic and SDWAN/QoE/Link_Score/Prod."
    }
  }
}

resource "observe_dashboard" "copies" {
  for_each = local.dashboard_copies

  name             = each.value.name
  description      = each.value.description
  object_tags      = merge(var.production_dataset_object_tags, var.team_object_tags)
  stages           = jsonencode(jsondecode(templatefile("${path.module}/dashboards/${each.key}.stages.json.tftpl", local.dashboard_dataset_ids)))
  layout           = jsonencode(jsondecode(templatefile("${path.module}/dashboards/${each.key}.layout.json.tftpl", local.dashboard_dataset_ids)))
  parameters       = fileexists("${path.module}/dashboards/${each.key}.parameters.json") ? jsonencode(jsondecode(file("${path.module}/dashboards/${each.key}.parameters.json"))) : jsonencode([])
  parameter_values = fileexists("${path.module}/dashboards/${each.key}.parameter_values.json") ? jsonencode(jsondecode(file("${path.module}/dashboards/${each.key}.parameter_values.json"))) : null
}
