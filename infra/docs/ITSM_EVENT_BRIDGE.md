# Observe → ServiceNow ITSM Bridge Pilot (SD-WAN, Non-Prod)

Routes selected SD-WAN incident alarms from Observe to the ServiceNow ITSM Event Bridge (ITSM Bridge) **non-prod** endpoint, creating one ServiceNow incident per alarm, resolving it automatically when the alarm ends, and replying to the Microsoft Teams Alert Dispatcher card thread with the ServiceNow incident link and state.

## Incident Alarms

| Alarm | Monitor | Placeholder ID | `Node` |
| --- | --- | --- | --- |
| Site down | `Platform/SD-WAN Site Link Quality Trend` (`sub_type = "down"`) | `41000114` | `site_code` |
| Link down 7+ days | `Platform/SD-WAN Link Never Up` | `41000114` | `edge_name` |
| Fleet outage | Trend `FLEET` rows or link-flapping gateway storm (`problem = "fleet_vco_gateway_storm"`) | `41000114` | `SD-WAN FLEET` |
| Link bandwidth | `Platform/SD-WAN Link Bandwidth Utilization` ([`SDWAN_LINK_BANDWIDTH.md`](./SDWAN_LINK_BANDWIDTH.md)) | `41000113` | `edge_name` |

All five monitors emit alarms to `wf-observe-monitor-v2-router`; the relay Function (`<RELAY_FUNCTION_APP>`) forwards only the incident classes above to ITSM Bridge and responds `dropped` (`not_incident`) for all others.

## Architecture

```mermaid
flowchart LR
  M["5 SD-WAN monitors<br/>webhook action<br/>(observe.monitor.v2/1.1)"] --> R["wf-observe-monitor-v2-router<br/><LOGIC_APP_HOST> (is_itsm_route)"]
  R -->|"managed identity token"| A["APIM Gateway<br/>apim.example.org/itsm-bridge/v1/events"]
  A --> F["ITSM Bridge Relay Function<br/><RELAY_FUNCTION_APP><br/>out_func_itsm_bridge"]
  F -->|"OAuth token (itsm-bridge-client)"| E["ITSM Bridge API<br/>correlation-api.example.org/api/event"]
  E --> S["ServiceNow<br/>your-instance.service-now.com"]
  R -->|"after 2-5 min: lookupIncident"| F
  R -->|"kind: incident (thread reply)"| W["wf-alert-dispatcher<br/>Teams card thread"]
```

- **Observe envelope:** Sends `observe.monitor.v2/1.1` with `details.title`, grouping columns, `dashboardUrl` (`/workspace/40000001/monitor-alert?alertId=<alarm_id>`), and `alarmDataUrl` to the router callback URL stored in Key Vault.
- **Why a Function hop?** Observe webhooks cannot fetch Entra/OAuth bearer tokens directly, so `<RELAY_FUNCTION_APP>` handles OAuth token acquisition (`itsm-bridge-client` secret in Key Vault), incident filtering, and payload normalization.
- **Retry semantics:** HTTP `200` (forwarded or dropped), `400` (bad input), `422` (ITSM Bridge 4xx — no retry), `502`/`504` (transient ITSM Bridge/token failure — router retries twice).
- **Teams separation:** The Correlation Relay posts glance cards for trend/flap/never-up monitors; the router posts the bandwidth card (`mc-fyi` to NetOps - FYI).

## ITSM Bridge Event Payload

| ITSM Bridge Field | Value |
| --- | --- |
| `Source` | `Observe` |
| `Node` (CI) | `edge_name`, `site_code`, or `SD-WAN FLEET` per table above |
| `Priority` | `P4` (Warning severity) |
| `Category` | `Infrastructure > System / Service Unavailable` |
| `State` | `New` on open; `Resolved` on end (`send_end_notifications = true`, no reminders) |
| `MetricName` | `observe/<monitor_id>/<alarm_id>` (identical across open and resolve so ITSM Bridge correlates one incident) |
| `ShortDescription`, `Description` | Edge, sub-type, site code, region, monitor, alarm ID, and Observe alert link |
| `AssignmentGroup` | Omitted (derived from CMDB CI support group) |

Correlated incidents appear in ServiceNow (`https://your-instance.service-now.com`) with `correlation_display` prefixed `itsm-Observe`.

## Incident Lookup and Teams Thread Reply

Because ITSM Bridge processes events asynchronously via an event hub, `POST /api/event` returns only an acceptance status. The ITSM Bridge lookup endpoint resolves the created incident number:

- **Endpoint:** `POST https://correlation-api.example.org/api/getIncidentDet`
- **Request:** `{"Node": "<node>", "MetricName": "observe/<monitor_id>/<alarm_id>"}`
- **Response:** `{"incidentAvailable": true, "message": "...", "data": [{"Incident": "INC0000001", "SysId": "...", "MetricName": "...", "Node": "...", "State": "New"}]}` (or `incidentAvailable: false` with empty `data`).
- **Polling schedule:** `wf-observe-monitor-v2-router` waits **2 minutes** after forwarding an open or resolve event, calls `lookupIncident` on `<RELAY_FUNCTION_APP>`, and retries once after **3 more minutes** if ITSM Bridge has not yet populated the record.
- **Teams thread reply:** Because Adaptive Cards cannot be edited in place after posting, the router invokes `wf-alert-dispatcher` with `kind: "incident"`, posting a reply under the existing alarm thread (*"ServiceNow incident `<link>`, state: New"* and later *"state: Resolved"*). Cards are matched by `alert_id` (`correlation_relay/<alarm_id>` or `observe/alarm/<alarm_id>`). If the initial card has not posted yet, the router waits 5 minutes and retries once.

## Feature Flag & Rollback

- **Switch:** `itsm_bridge_webhook_enabled` (default `true`).
- **Rollback:** Set `itsm_bridge_webhook_enabled = false` and apply Terraform to detach the webhook actions cleanly without deleting router workflows or datasets.

## Operational Guardrails & Open Checklist

- Never commit client secrets, OAuth tokens, or Logic App callback URLs to Git, logs, issues, or chat.
- Confirm whether a single `MetricName` can return multiple incidents after reopen (the relay selects the latest matching entry).
- Confirm CMDB CI mapping and `AssignmentGroup` defaults for `site_code` and `SD-WAN FLEET` placeholders prior to production promotion.
- Track OAuth client secret rotation and maintain strict isolation between non-prod and production ITSM Bridge/ServiceNow endpoints.

## Multi-Vendor Portability

The relay adapter isolates vendor-specific APIs: substitute **Jira Service Management, BMC Helix, Freshservice, or Zendesk** for ServiceNow; **Slack, PagerDuty, Opsgenie, or Webex** for Microsoft Teams; and **AWS Step Functions + Lambda, GCP Workflows, n8n, Temporal, Prefect, or Airflow** for Azure Logic Apps + Functions. See the [Pluggable Multi-Vendor Matrix](../../docs/ARCHITECTURE_AND_SCORING.md#2-pluggable-multi-vendor-source--platform-matrix).
