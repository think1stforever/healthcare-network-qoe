# observe-monitor-alert

Watchdog alert relay called by the Azure Function `out_func_observe_monitor` (YOUR_ORG/observe-relay-functions). It maps the event to an Alert Dispatcher glance alert (`template: "glance"`, audience `platform`) and calls `wf-alert-dispatcher`, which posts to **Active Alerts** and tracks open/closed in a thread ( ).

Source of `workflow.json`: the live `<LOGIC_APP_HOST>` definition of 2025-01-15 (it includes the `teamsMessageId` response of open PR #186), plus the glance fields. Not deployed from this change.

## Contract (unchanged)

- Trigger `When_an_HTTP_request_is_received`, request schema identical to the imported live definition. The callback URL is a secret held by the Function (`observe-monitor-alert-workflow-callback-url`); never put it in the repo.
- Success: `200 {"status":"processed","messageId":"<Alert Dispatcher teamsMessageId, else updateMessageId, else empty>"}`.
- Failure: `502 {"error":...}` when the Alert Dispatcher call fails or returns a non-200 status. The Function treats non-2xx as failed delivery, so failures are not swallowed.

## Call method

Built-in "Invoke workflow in this logic app" (`type: Workflow`, `host.workflow.id: wf-alert-dispatcher`) inside scope `Post_to_AlertDispatcher`. No URL or secret.

## Mapping

| Alert Dispatcher field | From the event |
|---|---|
| `channel`, `audience` | `Active Alerts`, `platform` |
| `source` | `observe-monitor-alert` |
| `kind` / `platform` / `template` | `alert` / `Observe` / `glance` |
| `severity` | `recovery` -> `low`; `warning` -> `medium`; anything else (`high`) -> `high` |
| `status` | `recovery` -> `closed`, otherwise `open` |
| `title` | `title` (fallback `Observe monitor alert · <ENV>`) |
| `ask` | recovery: "No action needed."; else: "Check the failing Observe check and follow the runbook. Dashboards and alerts that use Observe may be affected." |
| `since` | `conditionSince` (else `occurredAt`) |
| `facts` | Check (`endpoint`), Problem (`categoryLabel` + HTTP status) |
| `details` | Tenant (`url`), Severity, Detected (UTC), Owner, Event ID |
| `runbook_url` | `runbookUrl` when it starts with `https://` |
| `link`, `link_title` | `pageUrl` and `pageTitle` when `pageUrl` starts with `https://` (the Observe page of the failure, for example the service account of a disabled token); else `url` and "Open Observe". An empty `pageTitle` gives "Open Observe" |
| `alert_id` | see below |

## alert_id

`take(concat(environment, ':', endpoint), 128)` with every character outside `A-Z a-z 0-9 . _ : / -` replaced by `-` (`Alert_id_source` -> `Alert_id_chars` -> `Alert_id`). The Function builds `endpoint` from the target name for both the failure and the recovery event (`build_alert_payload`), and `eventId` differs per event, so it is not used. The source string always contains `:`, so it is never empty.

## Behavior

Recovery is a short green threaded reply under the original alert instead of an in-place card edit.

## Rollback

Re-paste the previous `workflow.json` (git history) into the portal.
