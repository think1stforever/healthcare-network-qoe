# Datastream freshness alerting

Alerts when a datastream stops arriving on its declared cadence (lag) or its
hourly volume drifts from its own history (drop or spike), and shows every
datastream's status on one dashboard. Broken-stream and bad-OPAL errors are out
of scope. The checks run outside Observe, so Observe holds no alert secrets. The
external watchdog function stays the
backstop for Observe itself.

## Components

| Component | Where | What it does |
|---|---|---|
| Baselines | [`datastream_freshness_baselines.csv`](../prod/reference-tables/datastream_freshness_baselines.csv) via [`observe_datastream_freshness_baselines`](../modules/observe_datastream_freshness_baselines) | One row per datastream, published as `Reference Tables/Observe_Platform/Datastream_Freshness_Baselines`. |
| Alerts | External freshness runner (`freshness-monitor` Azure Function) | Reads the baselines and each datastream's last ingest every 5 minutes and keeps one notification summary card current through an alert-relay workflow. |
| Dashboard | Platform `Data Health` dashboard | Freshness, volume, ingest errors, tokens and owners per datastream. |

The baselines are wired in
[`datastream_freshness.tf`](../prod/datastream_freshness.tf).

## Alerts

- **Freshness (high)**, every 5 minutes: minutes since the last ingest
  exceed the datastream's `max_lag_minutes`. A declared datastream that is
  missing or has never ingested also alerts. `max_lag_minutes = 0` marks it
  pending (not alerted).
- **Volume**, hourly, about 15 minutes after the hour closes: the hour is below
  `min_volume_percent` (drop, high) or above `max_volume_percent` (spike,
  warning) of **both** the same hour yesterday and last week. Drops are
  measured over the part of the hour the datastream was delivering, so an
  outage raises one freshness alert and no volume alert, while a datastream
  that keeps sending but loses data still raises a drop. Spikes are judged only
  on fully delivered hours, and a spike also needs the hour to be above
  `max_volume_percent` of the hour just before: when the hour matches the hour
  before, the baseline hours were low (for example, a lost collection cycle),
  so no new spike is raised and an open spike stays open. `0` turns a
  direction off.
- One summary card in `Network Engineering -> Notifications` lists every
  failing condition with its datastream and owning `team`. It is updated in
  place as conditions start or clear, and turns green when they all clear. If
  the baselines or Observe can't be read, the card says so. The card has
  posted to `Notifications` through the
  `observe-freshness-alert` workflow on `la-observability-prod`. Every team, including
  `sample-app` (`app_telemetry`), uses this one card; no team has its own route yet (see
  [Route a team to its own channel](#route-a-team-to-its-own-channel)).

## V1 decisions

| Topic | V1 decision |
|---|---|
| Lag threshold | The seeded values below are V1 defaults. Who owns lag limits, and whether they are declared or derived, is deferred to MVP. The candidate rule: the longest gap seen more than once in 21 days (within ±25%), plus the larger of 15 minutes and half the cadence, rounded up to 15 minutes. It reproduces every seeded value. |
| Approval | Cadences and thresholds change only through an approved PR to this repo and the gated `prod` apply. Nothing updates them automatically. |
| Cadence changes | A sender that changes its schedule ships the matching CSV row change in a `healthcare-network-qoe` PR. The sender table below shows where each schedule is set. |
| Hours | Datastreams send around the clock. Alerts apply at all hours with no business-hours or weekday exceptions. |
| On-call | V1 alerts the platform channel for every gap past lag limits. Paging and on-call per sending service are future work. |

## Senders

| Datastream | Sender | Where its schedule is set | Schedule | Sending deployment today |
|---|---|---|---|---|
| `ControlUp` | `telemetry-collector-controlup` | Helm chart `values-dev.yaml` | tests hourly, alerts every 15 minutes, Hives every 6 hours | dev (prod disabled) |
| `ClinicalIoT` | `telemetry-collector-iomt` | `internal/clinical_iot/model/constants.go` | policy drops every 5 minutes, two daily jobs | dev (prod disabled) |
| `MS_Teams` | `telemetry-collector-msteams` | `DefaultSchedulerInterval` in `internal/ms-teams/model/constants.go` | every 30 minutes | dev (prod disabled) |
| `VELO` | `telemetry-collector-sdwan` (`CollectEdges`) and `telemetry-collector-sites` (`CollectSitesSendToObserve`) | `cmd/backend/main.go` in each | edges daily at 07:00 UTC (configured as 07:00 Pacific; the container has no time-zone data, so it falls back to UTC), sites daily at 08:00 Pacific | dev (prod has `OBSERVE_ENABLED` unset) |
| `EndpointAuth` | `telemetry-collector-security` | `ENDPOINT_AUTH_CRON` per deployment | prod token every 5 minutes, stage every 15 minutes, dev every 30 minutes | dev, stage and prod |
| `app_telemetry` | `sample-web-app` (OpenTelemetry) | application telemetry | continuous, every minute (observed) | dev only |
| `Voice` | `voice` service (UC/telephony) | service code | every 5 minutes (observed) | dev only |
| `Wireless` | `wireless` service (WLAN controller) | service code | every 5 minutes (observed) | dev (prod disabled) |
| `SDWAN/Prometheus`, `SDWAN/SYSLOGS` | Prometheus, SNMP exporter, and rsyslog through the Observe Agent VM | agent and scrape configuration | continuous | not applicable |
| `Host Explorer/OpenTelemetry Logs`, `Host Explorer/Prometheus`, `Observe Agent/Events` | Observe Agent on host `obs-agent-vm-01` (one token for all three) | agent configuration | logs as they occur (usually every 1-4 minutes), host metrics every minute, agent heartbeat every 10 minutes (observed) | not applicable |
| `Github` | GitHub webhooks (token `GitHub webhook events`) and the Observe GitHub app poller (token `github-app-poller-01`) | GitHub organization webhook and the Observe GitHub app | webhook events as they occur (median gap 9 seconds), poller every hour (observed) | not applicable |
| `GitHub Audit Logs` | `azure-eventhub-github-forwarder` (GitHub audit log stream through Azure Event Hub) | forwarder configuration | batches as they arrive (median gap 14 seconds; 90% of gaps under 5 minutes) (observed) | not applicable |
| `Azure` | Observe Azure app, token `azure-test-ingestor-01` (a test sender) | Observe Azure app configuration | irregular: bursts every 15-30 minutes, with silences of up to 43 hours (observed) | not applicable |

Most datastreams are fed by dev deployments that send to the prod tenant with
`deployment.environment=dev`, so a freshness alert today usually means a dev
sender stopped.

## Dashboard statuses

| Status | Meaning |
|---|---|
| `stale` | Declared, and minutes since last ingest exceed max lag plus 15 minutes. Usage data lands 5-10 minutes late, so the dashboard turns stale up to 15 minutes after the alert. |
| `unknown` | Declared, but the selected time range is shorter than its max lag and holds no ingest. Widen the range. |
| `undeclared` | Ingesting but has no baselines row, so it is not alerted. |
| `pending` | Declared with `max_lag_minutes = 0`. |
| `healthy` | Declared and within its max lag. |
| `inactive` | Not declared and no ingest in the selected range. |

## Seeded baselines

Seeded from 21 days of ingest gaps and 14 days of hourly volume (Wireless added
2026-10-05, the rest 2026-10-02), using the candidate rule above.

| Datastream | Team | Cadence (min) | Longest healthy gap | Lag threshold (min) | Hourly volume vs both baselines | Volume band |
|---|---|---|---|---|---|---|
| `Voice` | voice | 5 | 5.7 min | 30 | 73-158% | 50-200% |
| `ControlUp` | controlup | 50 | 52.4 min | 90 | 67-148% | 50-200% |
| `ClinicalIoT` | clinical_iot | 5 | ~35 min | 60 | 50-133% | 25-200% |
| `MS_Teams` | ms_teams | 30 | 61.8 min | 90 | 40-267% | 25-400% |
| `SDWAN/Prometheus` | sdwan | 1 | 0.6 min | 30 | 71-141% | 50-200% |
| `SDWAN/SYSLOGS` | sdwan | 1 | 1.6 min | 30 | 71-152% | 50-200% |
| `VELO` | sdwan | 480 | 960 min | 1215 | runs twice a day | off |
| `Wireless` | wireless | 5 | ~35 min | 60 | 50-100% | 25-200% |
| `EndpointAuth` | endpoint_auth | 5 | 16 min | 45 | prod history too short | off |
| `app_telemetry` | sample-app | 1 | 1 min | 30 | 35-163% | 25-200% |
| `Host Explorer/OpenTelemetry Logs` | platform | 1 | 6 min | 30 | 86-746% | 50-400% |
| `Host Explorer/Prometheus` | platform | 1 | 1 min | 30 | 75-105% | 50-200% |
| `Observe Agent/Events` | platform | 10 | 21 min | 45 | 83-157% | 50-200% |
| `Github` | github | 1 | 2.3 min | 30 | 45-223% | 25-400% |
| `GitHub Audit Logs` | github | 5 | 24.9 min | 45 | 62-160% | 50-200% |
| `Azure` | platform | 30 | irregular (up to 43 hours) | 0 (pending) | history too short | off |

Replaying these rules over the same history raised no volume alerts. Freshness
alerts would have caught the `ClinicalIoT` outage on 2026-09-18 (148.8 minutes), one
missed `VELO` run, and the roughly one-hour silences of both `ClinicalIoT` and `Wireless`
that ended around 16:40 UTC on 2026-10-05.

`EndpointAuth` and `app_telemetry` were set on 2026-10-22 from 21 days of ingest gaps and
14 days of hourly volume, with the same rule:

- `app_telemetry`: one token (`app_telemetry-dev`) sends every minute; the longest gap in 21
  days was 3 minutes, once. The hourly volume stayed at 35-163% of both
  baselines, so the 25-200% band raises no alert on that history.
- `EndpointAuth`: the prod token sends every 5 minutes (98% of the
  observations); its longest gap seen more than once was 16 minutes, so lag threshold
  is 45 minutes. Freshness is checked per datastream, and the stage (15
  minutes) and dev (30 minutes) tokens keep the datastream fresh, so the 45
  minute lag alerts only when all three tokens stop. A prod-only stop is a
  drop of about 98% of the hourly volume, so a volume band would catch it.
  The prod token started on 2026-10-20, so the band stays off (`0`, `0`).
  2026-11-03 is the earliest date to measure it from 14 days of history. The
  date does not turn anything on: volume alerts start only after a separate,
  approved change to this CSV and its gated `prod` apply. Until then, a
  prod-only stop is not alerted.

The three Observe Agent datastreams were set on 2026-10-22 with the same rule
(21 days of gaps, 14 days of hourly volume). The platform team owns them. They
all come from the Observe Agent on `obs-agent-vm-01`, with one token:

- `Host Explorer/OpenTelemetry Logs`: logs arrive when they occur, mostly every
  1-4 minutes; the longest gap seen more than once was 6 minutes, so lag limit is
  30 minutes. The hourly volume stayed at 86% or more of both baselines. Two
  hours were above 200% of both (746% at 07:00 UTC on 2026-10-12, 320% at 15:00
  UTC on 2026-10-15), during agent restarts (the host metrics had short gaps at
  the same times). The 50-400% band raises one spike warning on that history.
- `Host Explorer/Prometheus`: host metrics every minute; one 16-minute gap in
  21 days (2026-10-15 15:46 UTC), so lag threshold is 30 minutes. Volume 75-105%.
- `Observe Agent/Events`: an agent heartbeat every 10 minutes (about 6 events
  an hour); the longest gap seen more than once was 21 minutes, so lag threshold is
  45 minutes. Volume 83-157%.
- The parent `Host Explorer` datastream (41000084) never received data and its
  only token was never used, so it has no baselines row.

These three datastreams and `SDWAN/SYSLOGS` all depend on the one Observe Agent
VM `obs-agent-vm-01`, so they stop and alert together if the agent or the VM
stops. For planned agent maintenance or a move, set their rows to pending
(`max_lag_minutes = 0`) in the same PR, or accept the alert.

`Github`, `GitHub Audit Logs` and `Azure` were set on 2026-11-20 with the same
rule, from 21 days of ingest gaps (2026-10-30 17:00 to 2026-11-20 17:00 UTC) and
14 days of hourly volume (from 2026-11-06 17:00 UTC). Before this change the
three showed as `undeclared` on `Platform/Data Health` and were not alerted.
They have no sender in these repositories.

- `Github`: two tokens. Webhook events arrive as they occur (median gap 9
  seconds); the app poller sends every hour. The datastream is fresh while
  either sends. The longest gap in 21 days was 2.3 minutes, and 2.0 minutes was
  also seen, so max lag is 30 minutes. Hourly volume, outside the GitHub Actions
  freeze for the organization (2026-11-10 21:49 to 2026-11-12 07:30 UTC), stayed
  at 45-223% of both baselines, so the band is 25-400%. During the freeze the
  volume fell as low as 12% of both baselines, a real drop: on that history the
  band raises 8 hourly drop results on 2026-11-11, all inside the freeze, and
  no other alert.
- `GitHub Audit Logs`: one token (`azure-eventhub-github-forwarder`, first data
  2026-10-21). The longest gap seen more than once was 24.9 minutes (23.9 minutes
  was also seen), so max lag is 45 minutes, the same as its collector row.
  Hourly volume stayed at 62-160% of both baselines, so the 50-200% band raises
  no alert on that history.
- `Azure`: one test token (`azure-test-ingestor-01`). Its gaps are irregular (bursts every 15-30 minutes,
  with 9 silences of 45 minutes to 43 hours), and it has less than 14 days of
  history, so it is pending (`0`, `0`, `0`), the same as its collector row.
  2026-11-25 is the earliest date to measure it from 14 days of history. The
  date does not turn anything on: alerts start only after a separate, approved
  change to this CSV and its gated `prod` apply.

Replaying the three rows over the same history raised no freshness alert.

## Change a cadence or threshold

Open a `healthcare-network-qoe` PR that edits the row in the CSV, alongside the sender's
own change; the plan validates the file. After an approved merge, approve the
gated `prod` apply. The alerts and dashboard use the new values within 5
minutes.

## Declare a new datastream

Add its row in the PR that creates the datastream. If the sender is not live
yet, set `max_lag_minutes`, `min_volume_percent`, and `max_volume_percent` to
`0`. A team module that manages a datastream outputs it in `datastream_names`
and is listed in `required_datastreams` in
[`datastream_freshness.tf`](../prod/datastream_freshness.tf), so the plan fails
until the row exists. Any other declared name must already exist in the tenant.

Creators can make a datastream in the UI. When onboarding a new datastream in Terraform, the Platform team adds its owner row and its freshness row, checks the name, and imports it into Terraform with an `import` block in an approved PR.

## Daily datastream declaration check

In deployments that track datastream governance via a scheduled declaration check, an external job inspects Terraform state against the platform owners and collector inventory tables. It changes nothing in Observe.

The job summary reports:

- Each datastream that is not in Terraform state or has no owner entry,
  with its **Owner** team. A datastream with no owner row shows
  `none: open finding, file an owner ticket`.
- Each datastream in the owners table that is not in the Observe datastream
  list (no access, renamed or deleted), ensuring complete visibility.
- Every declared collector
  with its environment, team, last data time, max silence and status. Dev and
  stage collectors are listed here only; they never alert. Prod collectors alert
  on the freshness card ([Collector liveness](#collector-liveness)).

One alert-relay card (template `v1`) goes to the active alerts channel through `wf-observe-alert-relay`, with `alert_id`
`observe/datastream-declaration`, only for a finding or a failure:

| Run result | Card | Severity | Job |
|---|---|---|---|
| A datastream has no owner row | open (first run), then a threaded "Still firing" reply | medium | fails |
| An owner-table datastream is not in the Observe list | open or "Still firing" | high | fails |
| The check failed (Terraform state, Observe query, usage query, collector list or token) | open or "Still firing", title "Datastream declaration check failed" | high | fails |
| No finding, and the alert was open | one threaded "Closed" reply | the open severity | passes |
| No finding, and no alert was open | none | - | passes |

- Failing conditions (alert card) track `Condition` and `Measured` against the threshold `0`, plus Datastreams, Detected/Cleared/Failing-since timestamps (UTC), Owner, What to check, and a Source link opening the job run.

- The job remembers whether the alert is open in a GitHub Actions cache entry
  (`.declaration-alert/state.json`, key prefix `datastream-declaration-alert-`).
  If the cache entry is lost (it expires after 7 days without a run), the next
  clean run sends no "Closed" reply; close the thread by hand.
- The workflow reads the webhook callback URL from Key Vault secret
  `platform-observe-alert-relay-url` in `kv-healthops-prod`
  (mirrored in `kv-platform-secrets`);
  a SAS rotation updates both. The engineering lead rotates that
  secret; nobody else reads, prints or copies it. While the secret is
  missing or empty, every run fails with an `Error` line in the job summary and
  an `::error::` annotation, and sends no card to any other route.
- A card that the relay does not accept (not HTTP 200) fails the job and
  keeps the earlier alert state, so the next run tries again.

Run a declaration check with `OBSERVE_TOKEN` (and `OBSERVE_CUSTOMER_ID`) using the read-only token of the non-admin service account `svc-platform-datastream-report` (Key Vault secret `platform-datastream-report-runtime-observe-query-token`, [`TEAM_SERVICE_ACCOUNTS.md`](./TEAM_SERVICE_ACCOUNTS.md#platform-reader-accounts)). It runs one usage query a day (the past 24 hours, or the longest silence limit plus one hour).

## Collector liveness

Datastream freshness answers "is this datastream arriving?". Collector liveness
answers "is each collector and agent still sending?", also for a datastream with
more than one sender (for example the prod, stage and dev `EndpointAuth`
collectors and the two `Github` senders).

| Component | Where | What it does |
|---|---|---|
| Collector list | Reference table `Reference Tables/Observe_Platform/Collector_Liveness` | One row per collector or agent: `collector`, the `datastream` and ingest token (`token`, `token_id`) it sends, its owning `team`, its `environment` (`prod`, `stage` or `dev`), `expected_cadence_minutes` and `max_silence_minutes`; `svc-platform` has Viewer on it. |
| Check | External `freshness-monitor` function | Every 5 minutes it reads the list and the last ingest of each Prod collector's token and datastream from `usage/License Ingest Events`, and raises `Collector silent` when the silence is longer than `max_silence_minutes`. |
| Alert | the same freshness summary card | The row names the collector and its owning team from `Datastream_Owners`. |
| Daily list | the [daily datastream declaration check](#daily-datastream-declaration-check) | Lists every collector, also dev and stage, with its last data and status. It does not alert on collectors. |

Rules:

- Only `environment = prod` collectors alert. Dev and stage collectors are in
  the daily list only. The plan fails when a token named `-dev` or `-stage` is
  not that environment. A token with no suffix is `prod`, the same rule as the
  token table of `Platform/Data Health`.
- The signal is the last ingest of the collector's token into its datastream.
  For the Observe Agent the row uses `Observe Agent/Events`, the agent's
  10-minute heartbeat. Usage data lands 5-10 minutes late, so a liveness alert
  can come up to 10 minutes after the silence limit.
- `max_silence_minutes = 0` marks a pending collector (not alerted).
- While the collector's datastream has a `Late` or `Missing` row, its
  collector rows stay closed, so one outage gives one row.
- The plan fails when a collector's datastream has no owner row or the
  collector's `team` differs from the owner team, or when a token and
  datastream pair appears twice.
- A collector list that cannot be read raises the row `Collector liveness
  check` (`Check failed`) and keeps the earlier collector results.
- To keep query cost low the function remembers the last ingest per Prod
  collector and reads only the usage rows since its last check (with a 30-minute
  overlap). After a restart, a new collector or an hour without a check, it
  reads back the longest Prod silence limit plus 30 minutes once.

Seeded 2026-11-18 from 21 days of per-token ingest gaps:

- A collector that is the only sender of a datastream with a freshness row
  uses that datastream's `max_lag_minutes`, so both checks agree.
- Every other collector uses the freshness rule: the longest gap seen more
  than once in 21 days (within 25%), plus the larger of 15 minutes and half
  the cadence, rounded up to 15 minutes: `endpoint-auth-collector-prod` 45,
  `github-webhooks` 30, `github-app-poller` 105, `github-audit-log-forwarder`
  45; the dev and stage rows (`endpoint-auth-collector-stage` 45,
  `endpoint-auth-collector-dev` 60, `app_telemetry-dev` 30) are shown in the daily list
  against the same rule.
- Replay over the same 21 days: 0 `Collector silent` rows from Prod collectors.
  The longer gaps of `ClinicalIoT` (4 gaps of 95-1030 minutes) and `MS_Teams` (2
  gaps of about 120 minutes) are single-sender outages, so they show as
  datastream `Late` rows, not collector rows. The stage and dev gaps
  (one of 46 minutes, two of 64 and 90 minutes) show only in the daily list.
- `azure-test-ingestor-01` (the Azure app test sender) is
  pending: its gaps are irregular (up to 43 hours).

Which collectors have no heartbeat signal today: only the Observe
Agent sends a heartbeat. Every other collector is an HTTP sender with no
heartbeat, so its signal is its last ingest. The Observe apps (`System`,
`Observe Usage reporting`, `Tracing/Span`, `Metrics/OpenTelemetry`,
`Kubernetes Explorer/*`, `Host Explorer`) have no sender and no signal, so they
have no row. Unused ingest tokens (e.g., `host-explorer-primary-token`, `voice-host-api-token-dev`, `app_telemetry-stage`,
`app_telemetry-prod`, `app_telemetry`, `METADATA` (VELO), and `clinical-iot-host-api-token-local`) have no row.

Add a collector when creating a new token or datastream (for example EHR interface engines or endpoint DEX agents when their senders go live): add its row with `max_silence_minutes = 0` until it sends, then set the limit with the rule above in a later PR. The owner row of its datastream must exist first.

## Route a team to its own channel

No team has its own channel yet. Each condition on the summary card names its
owning `team`. To give a team its own channel, the function would also post a
summary card for that team's conditions, routed by the `observe-freshness-alert`
workflow to the team's channel. The platform card still lists everything, so
the platform team stays copied.