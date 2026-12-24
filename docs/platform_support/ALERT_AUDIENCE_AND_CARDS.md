# Alert Audience, Alert Dispatcher Routing and Glance Cards

All Microsoft Teams alerts route through the **Alert Dispatcher** Logic App workflow using the **glance** Adaptive Card standard so operators can triage impact, action, and duration in seconds without raw JSON or duplicated threads.

Related: [Network Operations guide](./MONITORING_FOR_NETOPS.md),
[shadow monitor inventory](./SHADOW_MONITORS.md), example cards in
[`alert_cards/`](./alert_cards/) (paste a JSON file into the
[Adaptive Cards Designer](https://adaptivecards.io/designer/) with host app
"Microsoft Teams").

## 1. Route: Everything Through the Alert Dispatcher

- **Host:** Logic App Standard `<LOGIC_APP_HOST>` (resource group `<RESOURCE_GROUP>`, subscription `00000000-0000-0000-0000-000000000002`).
- **Poster:** workflow `wf-alert-dispatcher` (`infra/logic-apps/wf-alert-dispatcher/README.md`). Callers on the same host invoke the workflow directly with no webhook URL or secret.

| Topic | Alert Dispatcher | Per-Channel Webhook |
| --- | --- | --- |
| Card layout | One template for all senders | Each sender builds its own card |
| Open and closed | One thread per `alert_id`; "Still firing" and "Resolved" are replies | Every event is a new post |
| Bad request | HTTP `400` plus a "Alert Dispatcher rejected a request" card | Fails silently or posts a broken card |
| New channel | One `Channel_map` entry | One more webhook secret per channel |

### Alert Producers Consolidated onto the Alert Dispatcher

| Workflow | Sends | Owner | Routing |
| --- | --- | --- | --- |
| `wf-observe-monitor-v2-router` | Observe Monitor V2 alarms (ControlUp Scout/Hive, usage, lineage, DNS, SD-WAN ITSM Bridge) | Platform | Alert Dispatcher, glance, `Route_map` (default: Active Alerts) |
| `observe-freshness-alert` | Datastream freshness, volume, and collector liveness | Platform | Alert Dispatcher, glance, Active Alerts |
| `observe-monitor-alert` | Observe tenant watchdog | Platform | Alert Dispatcher, glance, Active Alerts |
| `wf-correlation-relay` (via `<RELAY_FUNCTION_APP>`) | Site degradation, SD-WAN, Wireless, Citrix, and MS Teams trend alarms | Platform | Alert Dispatcher, glance, `correlation_relay.ROUTES` |
| `portal-url-monitor-alert` | Clinical portal UI and API availability | Clinical Portal | Alert Dispatcher, glance; Prod to NetOps - Alerts, non-prod to Notification testing |

### Choosing the Channel

1. Add the destination channel to `Channel_map` in `wf-alert-dispatcher` (`"<name>": "19:...@thread.tacv2"`). If the channel lives in a different Teams team, also add `"<channel ID>": "<team ID>"` to `Team_map`.
2. For new Observe monitors, do **not** add a direct Teams webhook action. Surface alarms through `Observe_Platform/Trend/Alarm_Events` and add a route entry to `correlation_relay.ROUTES` in `<RELAY_FUNCTION_APP>` so the Correlation Relay posts the glance card. The router keeps its `default` route (Active Alerts, platform) for pre-existing webhook-wired monitors.
3. For fixed-channel relays (`observe-freshness-alert`, `observe-monitor-alert`, portal availability relays), configure `channel` and `audience` in `dispatcher_payload`.

## 2. Who Gets Which Alert

"MC action" means the card asks Network Operations (`NetOps` / `MC`, an illustrative shorthand for your NOC) to act or notify users. "MC FYI" means Network Operations should stay aware while another team resolves the root cause.

| Alert | Audience | Channel |
| --- | --- | --- |
| Clinical portal URL/API monitor (Prod): UI or API down | **MC action** | NetOps - Alerts |
| `Platform/Portal Scout Failed` | **MC action** | NetOps - Alerts (Correlation Relay) |
| Site degradation trends (ControlUp site/region/service, slow response, Wireless site, SD-WAN site, SD-WAN edge link down, MS Teams site) | **MC FYI** (MC action when the card names a site step) | NetOps - FYI (Correlation Relay); edge link-down cards are suppressed while a site card for the same site is open |
| Observe watchdog: tenant availability | **MC FYI**; platform acts | Active Alerts (optional FYI copy) |
| Freshness and collector liveness for ControlUp, SD-WAN, Wireless, MS Teams | **MC FYI**; platform acts | Active Alerts (optional FYI copy) |
| Portal URL monitor (Dev/Stage) | Portal engineering | Notification testing (TEST card via Alert Dispatcher) |
| Freshness of other datastreams, declaration check, Terraform drift | Platform | Active Alerts |
| Ingest and AI utilization, usage lineage | Platform | Active Alerts |
| Watchdog: datastream token stale, API token expiring | Platform | Active Alerts |
| ControlUp inventory (Scout Offline, Unapproved, Without Test Results, Results Stale, Hive Changed, Inventory Drift) | Platform | Active Alerts |
| SD-WAN link and path monitors | SD-WAN team | Team destination; edge quality (`latency`, `jitter`, `loss`, `qoe`) and link-count monitors post to Active Alerts (Correlation Relay) |
| GitHub audit and Actions monitors | Platform / repo owners | Team destination |
| DNS monitors (when enabled) | Platform | Active Alerts |

**Routing rules:** MC receives a card only when clinical portal users or clinicians at a site experience impact now, or when a monitored view is blind. One owner acts; an FYI card names who is acting. Inventory, cost, and credential-expiry alerts stay strictly in Platform channels.

## 3. Legacy Cards vs. Glance Cards

| Alert | Legacy Layout Problem | Glance Card Improvement |
| --- | --- | --- |
| Monitor V2 router | Raw monitor path + event code, UTC ISO timestamps, "Value unavailable" rows, runbook URLs as plain text, new post per reminder | Plain-language title without `Platform/`, one action sentence, `Since` (PT), `What`, `Value` (when known), Runbook button, single thread per alarm |
| Datastream freshness | Wide 6-column table unreadable on mobile, UTC times | Title "Observe data is late or missing", `Since` (PT), first 3 datastreams + count, full table hidden under `Details` |
| Observe watchdog | 11 rows with duplicate Severity and no action line | `Since` (PT), Check, Problem, one action sentence, Runbook and Open Observe buttons |
| Correlation Relay | Long 10-field wall of text burying the ask at row 9 | Concise glance card with plain-language ask, 3 headline facts, and deep context hidden in `Details` |
| Portal URL monitor | Good PT timestamps, but repeated URL/endpoint and no action line | Concise impact title, single action line, `Runbook` and `Open Portal` buttons |

## 4. Glance Card Standard

Reference cards in [`alert_cards/`](./alert_cards/):

| File | Design |
| --- | --- |
| [`glance-platform-datastream-stale.json`](./alert_cards/glance-platform-datastream-stale.json) | Platform team: telemetry data is late |
| [`glance-site-degradation.json`](./alert_cards/glance-site-degradation.json) | MC FYI: mail tests fail at a site, network normal |
| [`v1-correlation-site.json`](./alert_cards/v1-correlation-site.json) | Legacy v1 card comparison (before glance adoption) |
| [`dispatcher-request-glance.json`](./alert_cards/dispatcher-request-glance.json) | Example `wf-alert-dispatcher` request payload (`template: "glance"`) |

Rules:

1. Top line: `ACTION · Network Operations`, `FYI · Network Operations`, `ACTION · Platform team`, or `TEST · Not live`; right side shows `Open`, `Still firing`, or `Resolved`.
2. Title: plain-language impact, up to ~80 characters.
3. One sentence: exact action to take now.
4. At most 3 headline facts: `Since` (Pacific time and duration), then impact magnitude and scope.
5. Buttons: `Runbook` (first), `Open in Observe`, and `Details` (collapsible container with IDs, rule, severity, and alert ID).
6. Repeats post as "Still firing" replies; recovery posts as a short green "Resolved at ... after N min" reply in the same thread (requires `send_end_notifications = true` on routed Observe monitors).
7. Adaptive Card `1.4`, full width, no emoji, colored by severity (`attention` / `warning` / `good`).

### Alert Dispatcher Request Payload (`template: "glance"`)

Set `template: "glance"` on a `kind: "alert"` request (template v1 remains default for backward compatibility):

| Field | Rule |
| --- | --- |
| `audience` | Required: `mc-action`, `mc-fyi`, `platform`, or `test` |
| `ask` | Required string, truncated to 300 characters |
| `since` | Optional ISO-8601 timestamp; formatted as `Wed 10:42 AM PT (34 min)` (invalid timestamps omit the row) |
| `facts` | Optional `name`/`value` pairs; with `Since`, first 3 rows display |
| `details` | Optional `name`/`value` pairs; first 10 rows render inside collapsible `Details` |
| `runbook_url` | Optional `https://` URL (max 500 characters, no spaces) |
| `link`, `link_title` | Optional secondary button (`link_title` defaults to `"Open details"`) |

See [`dispatcher-request-glance.json`](./alert_cards/dispatcher-request-glance.json) for a complete example payload and [`ALERT_CORRELATION_RELAY.md`](../../infra/docs/ALERT_CORRELATION_RELAY.md) for the pull-based relay architecture.
