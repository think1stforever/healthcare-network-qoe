# wf-observe-monitor-v2-router

Receives the webhooks of the Terraform Observe Monitor V2 monitors (contract
`observe.monitor.v2/1.x`, see [`monitor_alert_webhook.tf`](../../prod/monitor_alert_webhook.tf))
and sends one glance alert through `wf-alert-dispatcher` (Invoke workflow;
no URL or secret). It no longer posts to Teams itself.

## Flow

1. `Parse_body`: Observe sends no `Content-Type`, so the body can arrive as
   base64 in `$content`; the action decodes it.
2. `Itsm_bridge_relay`, `Is_itsm_bridge_monitor`, `Is_card_route` and `Is_itsm_bridge_route`: the five
   SD-WAN incident monitors in `monitorNames` (bandwidth, site and edge link
   quality trend, link flapping, link never up) go to the ServiceNow ITSM Bridge relay
   Function (`https://your-apim-host.example.org/itsm-bridge/v1/events`,
   dev APIM) unchanged, with a token of the `<LOGIC_APP_HOST>` system identity for
   `api://<YOUR-CORRELATION-API-APP-ID>`. The Function decides which
   alarms are incidents. `Is_card_route` posts the Alert Dispatcher card (steps 3 to
   6) for every monitor that is not in `monitorNames`, and for the monitors in
   `cardMonitors` (bandwidth only: the Correlation Relay relay posts the cards of the
   other four). For an ITSM Bridge monitor the ITSM Bridge call gives the response:
   `202 {"status":"accepted","relay":<Function status>}`, or `502` when the
   Function does not return 2xx (two retries, 5 s apart, on 408, 429 and 5xx).
   Standard Logic Apps stop a silent HTTP call only after 225 s (host setting
   `Runtime.Backend.HttpOperation.RequestTimeout`, default `00:03:45`;
   `limit.timeout` does not shorten it). Observe waits about 2 minutes, so a
   silent relay makes `Respond_itsm_bridge_accepted` fail with `ActionResponseTimedOut`
   (run `<SAMPLE_RUN_ID>`, 2025-01-15). `Find_incident` still
   runs in that case. To answer inside the window, lower the host setting
   (manual change on `<LOGIC_APP_HOST>`, needs approval).
   For a card monitor (`Card_ok`), a failed Alert Dispatcher card also gives `502`
   after the ITSM Bridge call, and no incident lookup starts, so Observe shows a
   failed delivery.
   See [`ITSM_EVENT_BRIDGE.md`](../../docs/ITSM_EVENT_BRIDGE.md).
   `Find_incident`: after the response, and only when the Function status is
   `forwarded`, the router waits 2 minutes (`Wait_for_incident`) and sends
   `{"action":"lookupIncident","event":<the same event>}` to the same Function
   (`Lookup_incident`). When the answer is not `found`, it waits 3 more minutes
   and asks once again (`Incident_found` else branch). `Incident` holds the
   last answer: `incident`, `sysId`, `state`, `incidentUrl`, or `not_found`.
   `Has_incident`: when `found`, `Post_incident_note` sends `kind` `incident`
   to the Alert Dispatcher with `alert_id` `observe/alarm/<eventId>` (cards in
   `cardMonitors`) or `correlation_relay/<eventId>` (Correlation Relay relay cards); the
   Alert Dispatcher replies in that card thread with the incident link and the ITSM Bridge
   state. When the Alert Dispatcher answers `skipped` (no card yet), the router
   waits 5 minutes (`Wait_for_card`) and sends it once again. The `correlation_relay/` reply prefix is intentional for non-`cardMonitors` ITSM Bridge monitors (returning `200 skipped` if no relay card exists), and `wf-observe-request-hub` is the source tag sent by `wf-observe-request-form-ado`. A failed lookup or
   note does not change the answer to Observe.
3. `Route_map` and `Route`: the channel and the audience for the monitor, by
   exact monitor name (`details.title`). `default` is Active Alerts, `platform`;
   Platform/SD-WAN Link Bandwidth Utilization goes to Observe Users - Platform
   Alerts, `mc-fyi`. An `auto-disable` event always uses `default`, and it is never
   an ITSM Bridge event (`Is_itsm_bridge_monitor` is false), so every monitor that Observe
   turns off gets the "Monitor turned off by Observe" card in Active Alerts.
   The caller cannot choose a channel.
4. `Alert_id`: `observe/alarm/<alert id>` with only `A-Z a-z 0-9 . _ : / -`.
   A reminder has the same alarm ID, so it is a "Still firing" reply.
5. `Is_auto_disable`: true when `eventId` is `auto-disable`. Observe sends this event when it turns a monitor off because of its alarm rate limit (`details.subject` is `- (-, -)`, `value` is `unavailable`). Then `Auto_disable_payload` replaces `AlertDispatcher_payload`: a high-severity card "Monitor turned off by Observe" with the monitor name, the cause (more than the alarm limit per hour), the monitor ID and the action (fix the cause, then turn the monitor on again). Its `alert_id` is `observe/auto-disable/<monitor ID>/<occurredAt>`, so each monitor and each event gets its own card.
   `AlertDispatcher_payload` and `Invoke_AlertDispatcher`.
6. Response `202 {"status":"accepted"}`, or `502` when the Alert Dispatcher does not
   return `200` (Observe then shows a failed delivery; the alarm stays open in
   Observe).

## Mapping

| Alert Dispatcher field | From the event |
| --- | --- |
| `channel`, `audience` | `Route` |
| `severity` | Observe level: Critical -> `critical`, Error -> `high`, Warning -> `medium`, other -> `low` |
| `status` | `alert.resolved` -> `closed`, else `open`. Observe sends `alert.resolved` only when the monitor action has `send_end_notifications = true`. Today only `Platform/ControlUp Approved Scout Offline`, `Platform/ControlUp Scout Without Test Results` and `Platform/ControlUp Test Results Stale` have `true`, so their router cards get a "Resolved" reply; other routed monitors get "Still firing" replies on reminders but no "Resolved" reply. Turning end notifications on is a gated Terraform change per monitor. |
| `title` | monitor name after the last `/` (for example `ControlUp Approved Scout Offline`) |
| `ask` | `details.action` without its ` (runbook: ...)` part |
| `runbook_url` | the `https://` URL in `details.action`, if any |
| `since` | `occurredAt` (the alarm start, also on reminders) |
| `facts` | Level = `severity` (Warning, Error, Critical); What = `details.subject` (not `-`); Value = `value unit (limit threshold unit)`, not when `unavailable` |
| `details` | Monitor, Monitor ID, Event, Started (UTC), Event ID |
| `link` | `details.dashboardUrl` when it starts with `https://` ("Open in Observe") |

## Routes

`Route_map` has only `default` (Active Alerts, `platform`). It serves the
monitors that already have this webhook action (ControlUp Scout and Hive,
usage, lineage, DNS). The ITSM Bridge route (step 2) is the only exception to the
2025-01-15 decision (no new webhook action; that rule is for Teams cards): new monitors and the shadow monitors post through the Correlation Relay
relay, which sets their channel (`infra/docs/CORRELATION_RELAY.md`).

## Deploy

Manual, after `wf-alert-dispatcher` with the glance template is deployed.
Paste `workflow.json` into the workflow on `<LOGIC_APP_HOST>`; the trigger and its
callback URL do not change, so the monitors need no Terraform change. Rollback:
paste the previous version (`git show <commit>^:infra/logic-apps/wf-observe-monitor-v2-router/workflow.json`).
