# Observe Logic Apps on `<LOGIC_APP_HOST>`

Index of the sanitized Observe workflows (`wf-observe-*` plus the two non-prefixed `observe-*` alert relays) designed for a Logic App Standard host (`<LOGIC_APP_HOST>`). Connection names only; no URLs, callback keys, or secrets.

| Workflow | Trigger | Purpose | Calls / posts to | Connections | Source |
| --- | --- | --- | --- | --- | --- |
| [`wf-alert-dispatcher`](./wf-alert-dispatcher/README.md) | HTTP request | Universal Teams poster: builds a v1 card or a glance alert card (`template: "glance"`), accepts a raw card, validates strictly, posts to a named channel, and tracks alert open/closed threads and user feedback | Teams channels (General Requests, Access Requests, Intake Requests, Active Alerts, Announcements, NetOps - FYI, Notification testing); Azure Table `alertdispatchstate` | `teams`, `azureTables` (service provider, managed identity) | Sanitized reference definition |
| [`wf-observe-request-form-ado`](./wf-observe-request-form-ado/README.md) | Microsoft Forms response | Intro to Observe, onboarding, access, and support request routes -> ADO User Story + optional uploads | ADO (`YOUR_ORG/YOUR_PROJECT`); `wf-alert-dispatcher` (General Requests, Intake Requests, Access Requests) | `microsoftforms-1`, `office365users`, `visualstudioteamservices`, `sharepointonline` | Sanitized reference definition |
| [`wf-observe-ado-card-sync`](./wf-observe-ado-card-sync/README.md) | ADO work item updated (polling, stories tagged `alert_dispatcher`) | Syncs the ADO story state back to its Teams request card in place | `wf-alert-dispatcher` (`request_update`) | `visualstudioteamservices` | Sanitized reference definition |
| [`observe-monitor-alert`](./observe-monitor-alert/README.md) | HTTP request (Observe watchdog event, called by `out_func_observe_monitor`) | Watchdog alert relay; maps the event to a Alert Dispatcher glance alert (`platform` audience) and returns `{status, messageId}` | `wf-alert-dispatcher` (Active Alerts) | none directly (Alert Dispatcher uses `teams`) | Sanitized reference definition |
| [`observe-freshness-alert`](./observe-freshness-alert/README.md) | HTTP request (called by `out_func_observe_freshness`) | Datastream freshness alert relay; maps the summary event to one Alert Dispatcher glance alert per environment | `wf-alert-dispatcher` (Active Alerts) | none directly | Sanitized reference definition |
| [`wf-observe-monitor-v2-router`](./wf-observe-monitor-v2-router/README.md) | HTTP request `ObserveMonitorWebhook` | Receives Observe Monitor V2 alert events, decodes the body (Observe sends no `Content-Type`), routes non-relay monitors to Alert Dispatcher glance alerts, forwards SD-WAN incident monitors to the ServiceNow ITSM Bridge Correlation Relay Function (APIM + managed identity), and posts the looked-up incident number back as a thread reply | `wf-alert-dispatcher`, APIM Correlation Relay endpoint | none directly | Sanitized reference definition |

## Notes

- **Placeholder configuration:** Replace all `<YOUR_...>`, `YOUR_ORG`, `YOUR_PROJECT`, `automation@example.org`, `your-instance.service-now.com`, `your-apim-host.example.org`, `<RELAY_FUNCTION_APP>`, and `00000000-0000-0000-0000-00000000000X` values before deploying to a live host.
- **No secrets in repo:** Trigger callback URLs contain SAS tokens and must live only in Key Vault / app settings.
- **Alert routing:** All Observe alert relays call `wf-alert-dispatcher` using the built-in Standard `Workflow` invoke action rather than embedding HTTP callback URLs.
