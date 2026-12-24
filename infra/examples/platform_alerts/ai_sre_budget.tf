# Standalone reference integration template (not wired into infra/prod/teams.tf in this public snapshot).
# Requires tenant_operations.tf, monitor_alert_webhook.tf, trend_monitors.tf, and module.platform in a full deployment.

locals {
  # Illustrative daily cap — tune to your budget
  ai_sre_daily_question_budget = 400
  ai_sre_incident_triage = {
    triaging_mode                  = "triage"
    trigger_levels                 = ["warning"]
    max_investigations_per_monitor = 10
    investigation_window           = "1h"
  }
}
