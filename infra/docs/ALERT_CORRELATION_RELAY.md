# Observe Alert Correlation Relay

The **Correlation Relay** turns alarms emitted by Platform shadow monitors into concise Alert Dispatcher **glance** cards enriched with live site context. Exactly one Function App instance executes the relay timer (`OBSERVE_CORRELATION_ACTIVE_ENVIRONMENTS = "prod"`; non-prod stays inactive `""`).

Design principles:
- **Pull-only architecture:** No new inbound port, public endpoint, or direct Teams webhook action on shadow monitors.
- **Single card poster:** Every Teams card flows through `wf-alert-dispatcher`.
- **Least-privilege credentials:** The read-only `api:read` Observe token (`platform-correlation-relay-runtime-observe-query-token`) is stored in `<KEY_VAULT_DEV>` and `<KEY_VAULT_PROD>`. Rotate both copies together on a regular schedule.

## Flow

```text
shadow monitors (no actions)                  Observe tenant (000000000000)
  -> usage/Monitor Detections
  -> Observe_Platform/Trend/Alarm_Events      (dataset 41000102)
       ^ outbound export query every 5 min (api:read token)
out_func_observe_correlation_relay            <RELAY_FUNCTION_APP> (single active app)
  -> fixed context queries (same token)
  -> Alert Dispatcher glance card via correlation_relay.ROUTES:
       Portal Scout Failed                    -> NetOps - Alerts (mc-action)
       ControlUp, Wireless site, SD-WAN site,
       SD-WAN edge down, Teams site trends    -> NetOps - FYI (mc-fyi)
       Wireless count, SD-WAN link/count,
       SD-WAN edge latency/jitter/loss/qoe    -> Active Alerts (platform)
```

### Deduplication & Fleet Rollups

- **One SD-WAN site, one card:** While an SD-WAN site `down` alarm is open for a given site, the relay suppresses individual edge `down` cards (and their closing replies) for that site. Closing replies on SD-WAN `down` cards preserve the open title and include a `resolution` line showing when the link last reported down and its current state.
- **Fleet card:** When 10 or more groups of one sub-type breach during the same evaluation run, the relay emits a single `FLEET` card (e.g., *"23 services fail net_http tests more than normal (custom hives)"*) listing the count and the 5 most affected services, sites, or edges over the past 2 hours.
- **Zero-touch monitor discovery:** `Observe_Platform/Trend/Alarm_Events` (`41000102`) captures `NewAlarm`, `AlarmExtended`, and `AlarmConditionEnded` for every monitor whose name begins with `Platform/`.
- **Resilience:** If the Alert Dispatcher is unreachable, the relay logs `observe_correlation_card_failed` (`alert_dispatcher_unreachable:<channel>`) and retains the event for retry on the next 5-minute cycle. When connectivity returns, both open and close replies flush cleanly.
- **No accidental incidents:** Unless explicitly wired through the ITSM Bridge pilot ([`ITSM_EVENT_BRIDGE.md`](./ITSM_EVENT_BRIDGE.md)), relay cards include `"Incident: none created (Teams card only, no ServiceNow)"` in `Details`.

## Handling Auto-Disabled Monitors

When a monitor exceeds its `max_alerts_per_hour` threshold, Observe automatically disables it without emitting `AlarmConditionEnded`. The relay reads `usage/Monitor Messages` for tracked shadow monitors:

- On `"Monitor automatically disabled ..."` or `"Monitor disabled ..."`: posts a `"Resolved"` reply to every open card for that monitor (*"Not a recovery: Observe turned this monitor off at ..."*) and posts one platform alert to Active Alerts (`alert_id = "correlation_relay/monitor-off/<monitor_id>"`).
- On `"Monitor enabled ..."`: closes that platform alert with a `"Resolved"` reply.
- **Remediation:** Re-enable the monitor via Terraform apply (`disabled = false`) or the Observe UI, then inspect why it burst (typically a fleet outage or overly sensitive threshold).

## Reader Service Account

`svc-platform-correlation-relay` (group `svc-platform-correlation`, `10` credits/day, `api:read` token; see [`TEAM_SERVICE_ACCOUNTS.md`](./TEAM_SERVICE_ACCOUNTS.md#cross-domain-correlation-relay-account)) holds Viewer grants strictly on non-sensitive summary datasets:

- `Observe_Platform/Trend/Alarm_Events` (`41000102`)
- `Observe_Platform/Trend/ControlUp_Test_30m`
- `Observe_Platform/Trend/SDWAN_Link_30m`
- `Observe_Platform/Trend/Citrix_Attempts_30m` (`41000110`)
- `SDWAN/Sites`
- `Wireless/site_health_5m_curated` (`41000003`)
- `SDWAN/QoE/Link_Score/Prod`
- `Observe_Platform/Dataset_Catalog` (reference table)

Restricted datasets (`MS Teams/Call Records`, `Voice`, `Identity_Auth`, raw ControlUp tests) must return HTTP `403` before enabling the token in production.

## Context Sources

| Card Field | Source Dataset |
| --- | --- |
| Baseline, current value, duration | `Observe_Platform/Trend/ControlUp_Test_30m` (matches monitor rule) |
| Correlated synthetic tests at site | `Observe_Platform/Trend/ControlUp_Test_30m` |
| Region, facility, tier | `SDWAN/Sites` |
| Wireless health at site | `Wireless/site_health_5m_curated` (`41000003`) |
| SD-WAN links at site | `SDWAN/QoE/Link_Score/Prod` (edge prefix = `site_code`) |

Excluded from v1 cards to prevent PII/MAC exposure: raw edge syslogs (`Syslog/Edge_Logs`), raw call records (`MS Teams/Call Records`), and empty alert tables.

## Monitor Action Routing Note

Action conditions matching a **grouping column** (e.g., `service = mail`) route per-group alarms accurately. Action conditions referencing a **correlation tag** only match when the monitor explicitly groups by that tag.

## AI SRE Integration

Each card's `Investigate (AI SRE)` link opens:

```text
https://000000000000.observeinc.com/workspace/40000001/ai-sre?alertId=<alarm_id>
```

with a pre-filled prompt targeting the `/platform-correlation-site-alert` skill (`AI_SRE_EVENTS` dataset `41000101`), alongside the alert detail URL (`/workspace/40000001/monitor-alert?alertId=<alarm_id>`). AI SRE executes strictly under the viewer's own RBAC scope — no LLM gates or decides whether an alert fires.

## Multi-Vendor Portability

The pull-based correlation pattern is vendor-agnostic: swap the observability query source (Observe, Datadog, Grafana, Splunk, Dynatrace, New Relic, Elastic/OpenSearch), serverless runtime (Azure Functions + Logic Apps, AWS Lambda + Step Functions, GCP Workflows, n8n, Temporal, Prefect, Airflow), and ChatOps/paging target (Microsoft Teams, Slack, PagerDuty, Opsgenie, Webex). See the [Pluggable Multi-Vendor Matrix](../../docs/ARCHITECTURE_AND_SCORING.md#2-pluggable-multi-vendor-source--platform-matrix).
