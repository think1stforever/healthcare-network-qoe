# Platform Module (Standalone Reference Templates)

This directory contains sanitized Observe Platform Terraform, OPAL, dashboard, and AI SRE skill templates extracted from the platform module. They are **standalone reference templates** and are intentionally **not wired into [`infra/prod/teams.tf`](../../teams.tf)** in this public snapshot (the full tenant stack also depends on workspace-specific `trend_baseline.tf`, `dns_health.tf`, `dashboards.tf`, and `skills_datasets.tf`).

Included templates:
- `health_datasets.tf` + `opal/health/*.opal*` — unified `Site_30m`, `Link_30m`, and `Tenant_1h` health rollup datasets.
- `citrix_trend.tf`, `sdwan_link_util_trend.tf`, `wireless_trend.tf` + `opal/trend/*.opal` — 30-minute trend aggregation datasets.
- `alert_feedback.tf` + `opal/alert_feedback/*.opal` + `dashboards/alert_feedback/by_monitor.opal` — Network Operations Useful / Not needed feedback loop.
- `monitor_cards.tf` — validated reference table backing `Observe_Platform/Trend/Monitor_Cards`.
- `skills_ai_sre.tf` + `skills/*.md.tftpl` — workspace AI SRE skills (including sanitized `healthcare_glossary.md.tftpl` and `correlation_relay_site_alert.md.tftpl`).
