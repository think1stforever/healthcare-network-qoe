# wf-alert-dispatcher

Universal Teams poster. A workflow in the existing Logic App
Standard host `<LOGIC_APP_HOST>` (`<RESOURCE_GROUP>`, subscription `ops-prod-01`) that
posts any caller-supplied Adaptive Card to a named Teams channel. The default
team is the Observe Teams team (`00000000-0000-0000-0000-000000000002`);
`Team_map` sets another team for a channel.

## Request

`POST <workflow callback URL>` with `Content-Type: application/json`. Alert Dispatcher
builds a standard Adaptive Card from simple fields; the layout lives only in the
`Build_card` action of `workflow.json` (template version `v1`), so a layout
change updates every card.

| Field | Required | Rule |
|---|---|---|
| `channel` | yes | Exact name from the channel list below. |
| `source` | yes | Caller identifier, 1-64 chars of `A-Z a-z 0-9 . _ -` (e.g. `form-intake-la`). |
| `title` | yes (template mode) | String, truncated to 150 chars. |
| `kind` | yes (template mode) | `request` or `alert` (lowercase). |
| `requester` | no | Truncated to 100 chars. |
| `status` | no | Truncated to 100 chars. |
| `fields` | no | Array of `{ "name", "value" }` strings; first 10 shown, names cut to 60 and values to 300 chars. |
| `ado_url` | no | String starting with `https://dev.azure.com/`, max 300 chars, no spaces; adds an "Open in ADO" button. The caller builds the URL; the workflow hardcodes no org/project. |
| `severity` | alert only | `critical`, `high`, `medium` or `low` (lowercase). |
| `platform` | alert only | String, truncated to 100 chars. |
| `link` | no, alert only | `https://` URL; adds a "Source" button. |
| `card` | raw mode | Escape hatch: a complete Adaptive Card posted as-is. |

If `title` is sent, the card is built from the fields and any `card` is ignored
(fields win). If `title` is absent, `card` is required and posted unchanged, as
before. In raw mode `kind` and the other fields are ignored.

The template shows: kind badge (plus severity for alerts), title, requester,
key-value rows (severity, platform, status, then `fields`), and a footer with
`source`, UTC time and template version, plus the action buttons.

Request sample:

```json
{
  "channel": "Intake Requests",
  "source": "form-intake-la",
  "kind": "request",
  "title": "New access request",
  "requester": "Jane Doe",
  "status": "Pending",
  "ado_url": "https://dev.azure.com/YOUR_ORG/YOUR_PROJECT/_workitems/edit/1000001",
  "fields": [{ "name": "System", "value": "Observe" }]
}
```

Alert sample:

```json
{
  "channel": "Active Alerts",
  "source": "observe-alerting",
  "kind": "alert",
  "title": "Datastream stale",
  "severity": "high",
  "platform": "Observe",
  "link": "https://example.observeinc.com/..."
}
```

Raw card sample (escape hatch):

```json
{
  "channel": "Active Alerts",
  "source": "observe-alerting",
  "card": {
    "type": "AdaptiveCard",
    "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
    "version": "1.4",
    "body": [{ "type": "TextBlock", "text": "Hello from wf-alert-dispatcher", "wrap": true }]
  }
}
```

| Response | When |
|---|---|
| `200` `{"status":"posted","channel":"...","source":"...","format":"template"}` (`format` is `card` in raw mode) | Card posted. |
| `400` `{"error":"..."}` | Any rule above failed (bad channel, source, kind, severity, platform, link, `ado_url`, wrong JSON types, or neither `title` nor `card`). Nothing from the caller is posted; see below. |
| `502` `{"error":"..."}` | Teams connector failed; see run history. |

Logic App expressions have no regex, so validation is deliberately simple
(allow-lists, length checks, `startsWith`, and string-equality type guards).
All type checks run inside the workflow, so a wrong-type body (numeric `title`
or `channel`, non-array `fields`, non-object `card`, ...) is an invalid
request: `400` plus the Active Alerts alert, never a trigger error. The trigger
schema only requires a JSON object; an empty or non-JSON body (or a JSON value
that is not an object) is rejected by the trigger itself and raises no alert.
This is the only no-alert case.
Channels (`Channel_map` Compose action at the top of `workflow.json`, exact and case-sensitive; no host `parameters.json` entry needed):
General Requests, Access Requests, Intake Requests, Active Alerts,
Announcements (Observe team), and NetOps - FYI (team
`00000000-0000-0000-0000-000000000003`), and Notification testing (Dev and Stage
test cards; team Platform Engineering `00000000-0000-0000-0000-000000000004`).
To add a channel, add one entry to `Channel_map`. When the channel is not in
the Observe team, also add `"<channel ID>": "<team ID>"` to `Team_map`; every
Teams action reads `Team_map[<channel ID>]` and uses `Team_map.default` when
there is no entry. The Flow bot account must be a member of that team. For a
shared channel (NetOps - FYI is shared), team membership is not
enough: add the account in the channel's Manage channel > Members too, or Teams
returns `403 UnauthorizedSenderForChannelNotification`.

## Glance template (`template: "glance"`)

Short alert card for readers who do not know the monitoring (Network Operations
and the platform team). Opt-in: a request without `template`, or with
`template: "v1"`, gets the v1 card as before. Glance needs `kind: "alert"` and
uses the same `alert_id` threading.

| Field | Rule |
| --- | --- |
| `audience` | required: `mc-action` (ACTION · Network Operations), `mc-fyi` (FYI · Network Operations), `platform` (ACTION · Platform team), `test` (TEST · Not live) |
| `ask` | required string: what to do now; cut to 300 chars |
| `since` | optional ISO time: first fact "Since" as "Wed 10:42 AM PT (34 min)"; an unreadable value drops the row (action `Glance_since_text` may fail; `Glance_since` handles it) |
| `facts` | optional array of `{name, value}` strings; with Since, at most 4 rows show (Since and the first 3 facts) |
| `details` | optional array of `{name, value}` strings; first 10, in the hidden Details part with Severity and Alert ID |
| `runbook_url` | optional `https://` URL, max 500 chars, no spaces: first button "Runbook" |
| `link`, `link_title` | optional second button; title default "Open details" |
| `data_url` | optional `https://` URL, max 4000 chars, no spaces: third button "Alert data"; never cut (an invalid value rejects the request) |
| `resolution` | optional string, only on a `closed` request: added after the "Resolved at ..." line, cut to 200 chars (the Correlation Relay relay sends when a down SD-WAN link last had a down sample) |

Card: header line with the audience and the state (Open, Still firing,
Resolved), the title, the `ask` sentence, the facts, and the buttons Runbook,
link, Details (`Action.ToggleVisibility`). A `closed` request posts a short
green reply: "Resolved at Wed 11:17 AM PT after 38 min." Design and examples:
[`ALERT_AUDIENCE_AND_CARDS.md`](../../../docs/platform_support/ALERT_AUDIENCE_AND_CARDS.md#4-glance-card-standard-approved-designs).
Invalid glance fields give `400` and the rejection card. The final card is
`Build_card`: the glance card or the closed reply for a valid glance request,
else `Build_card_v1`.

Source of this file: the live `<LOGIC_APP_HOST>` definition of 2025-01-15 (it
includes the request-update changes of open PR #194 and the `teamsMessageId`
response of PR #186), plus the glance actions and the footer separator fix.
`tests/test_alert_dispatcher_glance.py` runs it in a local runner.
## Incident note (`kind: "incident"`)

The router sends this after the ServiceNow ITSM Bridge relay found the incident of an
alarm ([`ITSM_EVENT_BRIDGE.md`](../../docs/ITSM_EVENT_BRIDGE.md#incident-lookup-2025-01-15)).

| Field | Rule |
| --- | --- |
| `alert_id` | required; the `alert_id` of the alarm card (1-128 chars from `A-Z a-z 0-9 . _ : / -`); the card is found by this key in any channel (as for feedback) |
| `incident` | required; `INC` and 1-20 digits |
| `incident_url` | required; at most 500 chars from `A-Z a-z 0-9 . _ : / - ? = % &`, and it starts with a host in `ServiceNow_hosts` (today `https://your-instance.service-now.com/`) |
| `state` | required; string, 1-40 chars (HTML-escaped in the reply) |

It posts one reply in the card thread: "ServiceNow incident <link>, state:
<state>". It does not change the card or its row. Response: `200
{"status":"noted","incidentAction":"incident_note"}`; `200
{"status":"skipped","incidentAction":"no_card"}` when no card has this
`alert_id` yet; `400` for invalid fields; `502` when the reply fails. The
Alert Dispatcher cannot change a posted card, so the incident link is a reply and
not a new button. To add a ServiceNow Prod host, add it to `ServiceNow_hosts`.

## Alert lifecycle

Untested on a host. For `kind` `alert` (template mode) two extra body fields apply:

| Field | Rule |
|---|---|
| `alert_id` | required; string, 1-128 chars from `A-Z a-z 0-9 . _ : / -`; identifies one alert across open/closed |
| `status` | optional; `open` (default) or `closed`; anything else is an invalid request (400 + rejection alert, placeholders only) |

State lives in Azure Table `alertdispatchstate` (PartitionKey = channel name with spaces as `_`; RowKey = `alert_id` with `/` replaced by `~`; columns ChannelId, MessageId, Status, OpenedUtc, ClosedUtc, Source).

| Request | Row state | Action | `alertAction` |
|---|---|---|---|
| open | none/closed | post card, save row (open) | `opened` |
| open | open | no duplicate card; threaded "Still firing (update)" reply on the original message | `updated` |
| closed | open | threaded reply card (status Closed, closed time, duration in min); row set to closed | `closed` |
| closed | none/closed | no card; 200 `skipped` (like an ignored resolve) | `closed_unmatched` |

Table read errors (other than not found) return 502; Teams or table write failures return 502. Re-opening a closed alert posts a new card and overwrites the row.

Sample (open, then close):

```json
{ "channel": "Active Alerts", "source": "observe-alerting", "kind": "alert", "title": "Pipeline stalled", "severity": "high", "platform": "Snowflake", "alert_id": "snowflake/pipeline-1" }
{ "channel": "Active Alerts", "source": "observe-alerting", "kind": "alert", "title": "Pipeline stalled", "severity": "high", "platform": "Snowflake", "alert_id": "snowflake/pipeline-1", "status": "closed" }
```

Response: `{ "status": "posted", "channel": "...", "source": "...", "format": "template", "alertAction": "opened", "teamsMessageId": "<id>" }`.

`teamsMessageId` is a new, additive field: the new card's Teams message id for `opened`, and the original card's id for `updated` (the reply goes under it). Non-alert posts (template and raw) return the posted message's id. It is absent for `closed`, `closed_unmatched` and the 400 response. A duplicate open or a category change for the same `alert_id` returns `updated`; the reply is a full card built from the new request (new title, severity, fields) with an extra "Still firing (update)" row.

### Prerequisites (manual, not done by this PR)

1. Create table `alertdispatchstate` in the `<LOGIC_APP_HOST>` host storage account (`laopsprod`).
2. Grant the `<LOGIC_APP_HOST>` managed identity **Storage Table Data Contributor** on that account.
3. Ensure the host `connections.json` has `serviceProviderConnections.azureTables` (see `connections.template.json`; `wf-ops-alerts` may already define it, in which case reuse it).
4. No secrets are needed (managed identity).

Assumption: the Teams "Post card" action returns the message `id` (or `messageId`); if not, threading will fail to find a message id. Verify on first deploy.

Verification additions: open (200 `opened`); repeat open (`updated`, no new card); close (`closed`, threaded reply, row closed); close with unknown `alert_id` (200 `skipped`, `closed_unmatched`, no card); bad `alert_id` such as `a b` (400 + rejection alert); `status` `done` (400).

## User feedback

Glance cards for `mc-fyi` and `mc-action` show a last row with two tiles, "Useful" (style `good`, dark green) and "Not needed" (style `attention`, dark red), when the request has `feedback_alarm_id`. Each tile is a `selectAction` `Action.OpenUrl`. The other buttons are in an `ActionSet` above the row. The links go to `<FeedbackUrl>?a=<alarm id>&v=useful|not_needed`. The host is the first action `FeedbackUrl` (a Compose, one place). Do not use workflow `parameters` here: Standard apps read only app-level `parameters.json`, so a workflow parameter fails at run time with "parameter not found". Closed cards have no feedback tiles.

The feedback Function calls the Alert Dispatcher with:

```json
{"kind":"feedback","source":"observe_feedback","alert_id":"correlation_relay/<alarm_id>","resolution":"not_needed|useful","resolved_by":"<display name>","resolved_utc":"<ISO UTC Z>"}
```

`alert_id` follows the same rule as alerts (1-128 chars from `A-Za-z0-9._:/-`). The Alert Dispatcher reads `ChannelId` and `MessageId` from the `alertdispatchstate` row (`queryEntities` on `RowKey`).

| Case | Result |
| --- | --- |
| `not_needed`, row exists | Thread reply "Resolved as Not needed by <name>, <time> PT". Row `Status` = `resolved_user`, plus `ResolvedBy`, `ResolvedUtc`. 200 |
| `not_needed`, row already `resolved_user` | No reply. 200 `skipped` |
| `useful`, name not yet in `UsefulBy` | Thread reply "Marked useful by <name>". Row stays open. Name added to `UsefulBy` (`\|A\|B\|`). 200 |
| `useful`, name already in `UsefulBy` | No reply. 200 `skipped` |
| No row for `alert_id` | 200 `skipped` (`no_card`) |
| Bad payload | 400 + rejection alert |
| Teams reply or row save fails | 502 |
| More than one row has the `alert_id` (same alarm in two channels) | 502. No reply, no change. The Function does not send `channel`. |
| `resolved_utc` is not a valid timestamp | 400 |

`useful` re-reads the row just before the save, so a `resolved_user` that landed during the reply is kept. A small race window remains between the re-read and the save: two feedback clicks in that window can lose one update.

`not_needed` is also allowed on a row that the monitor already closed. It does not change the monitor or the Observe alarm. After `resolved_user`, any later open, update or close for that `alert_id` is ignored (`alertAction` `ignored_resolved`: no card, no reply). A new alarm id has a new row and gets a new card.

New table columns: `ResolvedBy`, `ResolvedUtc`, `UsefulBy`. New `Status` value: `resolved_user`. No schema step.

Deploy and rollback: back up the live workflow first (VFS GET), validate with `{"properties": <workflow.json>}`, then VFS PUT. Smoke test in "Notification testing": check that `queryEntities` returns `entities`. Roll back by PUT of the backup, and reset test rows with `resolved_user` to `closed`. Deploying first is safe: buttons stay hidden until the relay sends `feedback_alarm_id`. No app-level parameter is needed.

## Rejected requests

An invalid request still returns `400`, and the workflow also posts a
"Alert Dispatcher rejected a request" card to Active Alerts, built from the same
template (`kind` alert, severity `high`, platform `Alert Dispatcher`) with the failed check,
a UTC timestamp, the run name, and a link to the workflow run history.
Caller-supplied text is never echoed, only these safe values:

| Field | Shown when | Otherwise |
|---|---|---|
| Source | it matches the identifier rule (1-64 chars of `A-Z a-z 0-9 . _ -`) | `<invalid or missing source>` |
| Channel sent | it exactly matches a configured channel name | `<missing>` or `<unrecognized channel>` |

A `source` that fails the identifier rule makes the request invalid. The
caller's card payload and any URL/SAS are never included.

The alert is best effort: it runs after the `400` response is sent, a failure
does not change the response, and it posts directly through the Teams connector
(it never calls the workflow, so it cannot loop). Wrong-type values are invalid requests and raise the alert (see Request). The
caller's `ado_url` and `link` are never echoed in the alert.

## Deploy (requires explicit approval; not done by this PR)

1. Add folder `wf-alert-dispatcher/` containing `workflow.json` to `<LOGIC_APP_HOST>`.
2. It reuses the host's existing `teams` managed connection (same one
   `wf-ops-alerts` uses); no new connection is created.
3. Publish the callback URL to Key Vault (below). Never commit, log, or paste
   the URL; it contains a SAS key.

## Callback URL in Key Vault (`kv-ops-general`)

The secret `observe-alert_dispatcher-url` exists in `kv-ops-general` and holds the
trigger callback URL. Never commit, log, or paste the URL; it contains a SAS key.

`kv-ops-general` blocks public network access (private endpoint only), so
readers and writers need internal network access or VPN. The vault uses access
policies, not RBAC.

- Grant a caller read access (needs explicit user approval):
  `az keyvault set-policy --name kv-ops-general --object-id <principal-id> --secret-permissions get`
  Callers and `<LOGIC_APP_HOST>` need `get` only; writers need `get set`.
- Fetch at runtime and keep in memory only:
  `az keyvault secret show --vault-name kv-ops-general --name observe-alert_dispatcher-url --query value -o tsv`
  Azure-hosted callers may use a Key Vault reference instead.
- Rotate: regenerate the trigger SAS (Workflows > wf-alert-dispatcher >
  Overview), then set a new secret version in ALL THREE vaults without echoing
  the value (decision 2025-01-15, option B; the Dev copy added 2025-01-15 slice 4, D9):
  `az keyvault secret set --vault-name kv-ops-general --name observe-alert_dispatcher-url --value $url --output none`
  `az keyvault secret set --vault-name kv-obs-prod --name platform-observe-alert_dispatcher-callback-url --value $url --output none`
  `az keyvault secret set --vault-name kv-obs-dev --name platform-observe-alert_dispatcher-callback-url --value $url --output none`
  Callers always read the latest version. The copy in `kv-obs-prod` is
  read by the daily datastream declaration check in
  `observe_blast_radius_daily.yml`
  ([`DATASTREAM_FRESHNESS.md`](../../docs/DATASTREAM_FRESHNESS.md#daily-datastream-declaration-check));
  the copy in `kv-obs-dev` is read by the Observe Correlation Relay relay
  (`out_func_observe_correlation_relay` in `observe-relay-functions`, Dev only; see
  [`CORRELATION_RELAY.md`](../../docs/CORRELATION_RELAY.md)). Only the platform
  owner copies it. If one vault is not updated, its caller fails with a
  Alert Dispatcher HTTP error.

## Poster identity

Cards are posted through the shared Teams managed API connection on
`<LOGIC_APP_HOST>`, authorized as `automation@example.org`; they appear as
posted by that account via "Flow bot".

The workflow's connection reference is `teams`.

Troubleshooting: if posts start failing with `502`, re-authorize the Teams
connection (Azure portal > the connection resource > Edit API connection >
Authorize > Save) and re-run.

## Verification

The workflow was last verified on a host before `source`, the rejection alert
and the standard template existed. The standard template has not
been run on a host yet; only JSON validity was checked. After redeploying,
verify:

1. Request: `kind` `request` with `requester`, `status` and `fields` posts a
   standard card to the channel and returns `200` (`format` `template`).
2. Alert: `kind` `alert` with `severity` and `platform` posts with the severity
   colour and rows; `link` adds a "Source" button.
3. ADO link: a valid `ado_url` adds "Open in ADO" and the button opens the
   right work item. An `ado_url` with a space, a non-`dev.azure.com` host, or
   over 300 chars gives `400` and an alert without the URL.
4. Invalid severity (e.g. `urgent`): `400` and a "Alert Dispatcher rejected a
   request" card in Active Alerts showing only placeholders/fixed text.
5. Raw card: a body with `card` and no `title` posts unchanged and returns `200`
   (`format` `card`); with both `card` and `title`, the template wins.
6. Wrong types: numeric `title`, numeric `channel`, `fields` as a string or
   object, `fields` items that are not name/value strings, `card` as a string,
   numeric `source`: each returns `400` and posts an alert with placeholders
   only (no trigger error). An empty body is the only no-alert rejection.
7. Other `400`s: unknown channel, `source` containing `/` or `?`, missing
   `title` and `card`, non-https `link`: each returns `400` with the alert.
## Future hardening (not implemented)

- Entra authentication on the trigger.
- Fronting with APIM or an IP access restriction.