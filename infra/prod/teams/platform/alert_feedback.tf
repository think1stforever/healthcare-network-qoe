# Standalone reference template (not wired into infra/prod/teams.tf in this public snapshot).
# Full root deployment also includes trend_baseline.tf, dns_health.tf, dashboards.tf, and skills_datasets.tf.

locals {
  alert_feedback_oid_pattern = "^o:::dataset:[0-9]+"
  alert_feedback_opal        = "${path.module}/dashboards/alert_feedback"

  alert_feedback_inputs = {
    alarms   = { name = "Alarm Events", dataset_id = regex("^o:::dataset:([0-9]+)", data.observe_dataset.alarm_events.oid)[0], stage = null }
    feedback = { name = "Feedback", dataset_id = regex("^o:::dataset:([0-9]+)", observe_dataset.alert_feedback_latest.oid)[0], stage = null }
  }

  alert_feedback_cards = [
    {
      key        = "by-monitor"
      label      = "Alarms, feedback and share of Not needed per monitor (past 30 days)"
      inputs     = [local.alert_feedback_inputs.alarms, local.alert_feedback_inputs.feedback]
      pipeline   = file("${local.alert_feedback_opal}/by_monitor.opal")
      vega       = null
      time_range = "30d"
    },
  ]

  alert_feedback_section_title = "Which monitors do people mark Not needed? · past 30 days · feedback counts only the latest verdict per person and alarm"

  alert_feedback_description = join(" ", [
    "Which monitors do people mark Not needed or Useful on Network Operations alert cards? Source: AlertFeedback datastream through Observe_Platform/Feedback/Alert_Feedback_Latest and the NewAlarm events of Observe_Platform/Trend/Alarm_Events.",
    "Feedback counts the latest verdict per person and alarm. Not needed % = Not needed verdicts / feedback. Monitors without an alarm in the past 30 days are not listed.",
  ])
}

data "observe_dataset" "alarm_events" {
  name = "Observe_Platform/Trend/Alarm_Events"
}

resource "observe_datastream" "alert_feedback" {
  name        = "AlertFeedback"
  description = "Network Operations Not needed / Useful verdicts, one event per click, sent by the observe_feedback function."
}

resource "observe_dataset" "alert_feedback" {
  name        = "Observe_Platform/Feedback/Alert_Feedback"
  description = "One event per Not needed or Useful click on a Network Operations alert card: alarm, monitor, verdict and the person (object id and name). Source: the AlertFeedback datastream."
  freshness   = "30m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  inputs = {
    "AlertFeedback" = regex(local.alert_feedback_oid_pattern, observe_datastream.alert_feedback.dataset)
  }

  stage {
    input    = "AlertFeedback"
    pipeline = file("${path.module}/opal/alert_feedback/events.opal")
  }
}

resource "observe_dataset" "alert_feedback_latest" {
  name        = "Observe_Platform/Feedback/Alert_Feedback_Latest"
  description = "The latest verdict per person and alarm from Observe_Platform/Feedback/Alert_Feedback: a second click replaces the first. Read by Platform/Alert Feedback."
  freshness   = "30m0s"
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)

  inputs = {
    "Feedback" = regex(local.alert_feedback_oid_pattern, observe_dataset.alert_feedback.oid)
  }

  stage {
    input    = "Feedback"
    pipeline = file("${path.module}/opal/alert_feedback/latest.opal")
  }
}

resource "observe_dashboard" "alert_feedback" {
  name        = "Platform/Alert Feedback"
  description = local.alert_feedback_description
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  stages      = jsonencode(local.platform_dashboard_stages["alert_feedback"])
  parameters  = jsonencode([])

  layout = jsonencode({
    autoPack = true
    gridLayout = {
      sections = [
        {
          card = { cardType = "section", closed = false, title = local.alert_feedback_section_title }
          items = [
            {
              card   = { cardType = "stage", stageId = local.platform_dashboard_stage_ids["alert_feedback"]["by-monitor"] }
              layout = { h = 14, w = 12, x = 0, y = 0 }
            },
          ]
        },
      ]
    }
    stageListLayout = {
      isModified      = false
      opalVersion     = local.platform_stage_list_opal_version
      selectedStageId = local.platform_dashboard_stage_ids["alert_feedback"]["by-monitor"]
      timeRange       = local.platform_time_ranges["30d"]
    }
  })
}
