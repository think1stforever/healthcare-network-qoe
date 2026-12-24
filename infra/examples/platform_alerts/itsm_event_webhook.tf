# Standalone reference integration template (not wired into infra/prod/teams.tf in this public snapshot).
# Requires tenant_operations.tf, monitor_alert_webhook.tf, trend_monitors.tf, and module.platform in a full deployment.

locals {
  itsm_bridge_router_webhook_enabled = var.itsm_bridge_webhook_enabled && local.observe_tenant_operations_alert_configuration_complete
  itsm_bridge_incident_trend_keys    = ["sdwan_edge_link_quality", "sdwan_site_link_quality"]
  itsm_bridge_alert_page_url         = "https://${var.observe_customer_id}.observeinc.com/workspace/40000001/monitor-alert?alertId={{alert.id}}"
  itsm_bridge_event_columns = merge(
    { for key in local.itsm_bridge_incident_trend_keys : key => local.trend_groupings[local.trend_monitors[key].grouping].group_by },
    {
      sdwan_link_flap     = ["site_code", "edge_name", "link_name", "problem"]
      sdwan_link_never_up = ["edge_name", "link", "site_code"]
    },
  )
  itsm_bridge_event_bodies = {
    for key, columns in local.itsm_bridge_event_columns : key => jsonencode(merge(local.monitor_alert_envelope, {
      details = merge({
        for column in columns :
        column => "{{#alert.valuesByName.${column}}}{{value}}{{/alert.valuesByName.${column}}}"
        }, {
        title        = "{{monitor.name}}"
        dashboardUrl = local.itsm_bridge_alert_page_url
        alarmDataUrl = "{{alert.dataUrl}}"
      })
    }))
  }
}
