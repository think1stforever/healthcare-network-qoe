# Platform Alert Reference Templates

Standalone Terraform and OPAL reference templates moved out of `infra/prod/` so that `terraform validate` and `terraform plan` in `infra/prod/` only load wired root configurations.

These files are **not** auto-loaded by `infra/prod/`. In a full root deployment they require `tenant_operations.tf`, `monitor_alert_webhook.tf`, `trend_monitors.tf`, and `module.platform` (or equivalent locals/variables and data sources).

- `ai_sre_budget.tf` — AI SRE daily question budget and triage defaults.
- `controlup_citrix_alerts.tf` — ControlUp Citrix Monitor V2 alert definitions (`opal/controlup_citrix_*.opal`).
- `controlup_inventory_drift_alerts.tf` — ControlUp Hive/Scout inventory drift monitor (`opal/controlup_inventory_drift.opal`).
- `itsm_event_webhook.tf` — ServiceNow ITSM Bridge webhook payload locals for incident monitors.
- `sdwan_link_bandwidth.tf` — SD-WAN link bandwidth utilization monitor (`opal/sdwan_link_bandwidth.opal.tftpl`; paired with `opal/sdwan_link_flap.opal.tftpl` and `opal/sdwan_link_never_up.opal.tftpl`).
