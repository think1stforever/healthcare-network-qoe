# observe-freshness-alert

HTTP-triggered datastream freshness relay, called by `out_func_observe_freshness`
(`YOUR_ORG/observe-relay-functions`). It maps the function's summary event to one
Alert Dispatcher glance alert and calls `wf-alert-dispatcher` (Invoke workflow;
no URL or secret). It no longer posts to Teams itself. The trigger schema and
the callback URL do not change, so the function needs no change.

Callback URLs are secrets and are not stored here.

## Mapping

| Alert Dispatcher field | From the event |
| --- | --- |
| `channel`, `audience` | `Active Alerts`, `platform` |
| `alert_id` | `observe/datastream-freshness/<environment>`: one thread per episode |
| `status` | `recovery` -> `closed` (green "Resolved" reply), else `open` (first card, then "Still firing" replies) |
| `severity` | `recovery` -> `low`, `warning` -> `medium`, else `high` |
| `title` | "Observe data is late or missing"; recovery "Observe datastreams are healthy again" |
| `since` | `conditionSince` |
| `facts` | Datastreams (first 3 names and "and N more"), Problem (`categoryLabel`) |
| `details` | the rows of the function's condition table, from its `FactSet` fallback (first 10) |
| `runbook_url`, `link`, `link_title` | `runbookUrl`; `pageUrl` and `pageTitle` (the datastream list, "Open datastreams") when `pageUrl` starts with `https://`, else `tenantUrl` and "Open Observe" |

Response: `200 {"status":"processed","messageId":...}` with the Alert Dispatcher
`teamsMessageId` (else the incoming `updateMessageId`); `502` when the
Alert Dispatcher does not return `200`, so the function keeps the event and tries
again on its next run.

## Deploy

Manual, after `wf-alert-dispatcher` with the glance template. Rollback:
paste the previous `workflow.json` (the import before this change).
