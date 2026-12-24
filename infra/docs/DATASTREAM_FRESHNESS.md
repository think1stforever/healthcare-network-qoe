# Datastream Freshness Alerting

Alerts when a datastream stops arriving on its declared cadence (lag) or its hourly volume drifts from its own trailing history (drop or spike), and surfaces every datastream's status on one dashboard. Checks execute outside Observe so Observe stores no alert secrets. The external watchdog function remains the backstop for Observe itself.

> [!NOTE]
> **Illustrative starter baselines:** All lag limits, cadences, volume bands, and silence thresholds below are **illustrative starter defaults** — not measured SLAs. Recalibrate every row from your own trailing ingest history (e.g., 21 days of gaps and 14 days of hourly volume) before enabling paging.

> [!NOTE]
> **Multi-vendor portability:** Swap Observe / Azure Functions / Logic Apps for **Datadog, Grafana, Splunk, Dynatrace, New Relic, Elastic/OpenSearch** and **AWS Step Functions + Lambda, GCP Workflows, n8n, Temporal, Prefect, or Airflow** — see the [Pluggable Multi-Vendor Matrix](../../docs/ARCHITECTURE_AND_SCORING.md#2-pluggable-multi-vendor-source--platform-matrix).

## Components

| Component | Where | What It Does |
| --- | --- | --- |
| Baselines | [`datastream_freshness_baselines.csv`](../prod/reference-tables/datastream_freshness_baselines.csv) via [`observe_datastream_freshness_baselines`](../modules/observe_datastream_freshness_baselines) | One row per datastream, published as `Reference Tables/Observe_Platform/Datastream_Freshness_Baselines`. |
| Alerts | External freshness runner (`freshness-monitor` Azure Function) | Reads baselines and each datastream's last ingest every 5 minutes and updates one summary card through an alert-relay workflow. |
| Dashboard | Platform `Data Health` dashboard | Freshness, volume, ingest errors, tokens, and owners per datastream. |

The baselines are wired in [`datastream_freshness.tf`](../prod/datastream_freshness.tf).

## Alert Rules

- **Freshness (high), every 5 minutes:** Minutes since last ingest exceed `max_lag_minutes`. Missing or never-ingested declared datastreams also alert. `max_lag_minutes = 0` marks a row pending (alerts disabled).
- **Volume, hourly (~15 min after hour close):** Flags drops below `min_volume_percent` (high) or spikes above `max_volume_percent` (warning) relative to **both** the same hour yesterday and last week. Drops evaluate over the delivering portion of the hour (so outages emit one freshness alert instead of duplicate volume alerts). Spikes require a fully delivered hour and must also exceed `max_volume_percent` of the prior hour (preventing false spikes right after a recovered collection gap). `0` disables a direction.
- **Single summary card:** Posted to `Network Engineering -> Notifications` via `observe-freshness-alert` on `la-observability-prod`, updated in place and turning green when all conditions clear.

## V1 Design Decisions

| Topic | Decision |
| --- | --- |
| Lag threshold | Candidate rule: longest gap seen more than once in trailing 21 days (within ±25%), plus `max(15 min, cadence / 2)`, rounded up to 15 min. |
| Approval | Cadences and thresholds change strictly via reviewed PR and gated `prod` apply — no automatic threshold mutation. |
| Cadence changes | Any collector changing its poll schedule updates its matching CSV row in the same PR. |
| Hours | Continuous 24x7 evaluation (no business-hours suppression). |
| On-call | Platform channel receives all lag/volume findings in v1; per-team routing is optional future work. |

## Example Senders

| Datastream | Sender | Schedule Source | Typical Cadence |
| --- | --- | --- | --- |
| `ControlUp` | `telemetry-collector-controlup` | Helm chart values | tests hourly, alerts 15m, hives 6h |
| `IoT_Telemetry` | `telemetry-collector-iomt` | collector constants | policy drops 5m, daily jobs |
| `MS_Teams` | `telemetry-collector-msteams` | `DefaultSchedulerInterval` | 30m |
| `VELO` | `telemetry-collector-sdwan` / `sites` | collector entrypoint | daily / twice-daily |
| `Identity_Auth` | `telemetry-collector-security` | `ENDPOINT_AUTH_CRON` | prod 5m, stage 15m, dev 30m |
| `app_telemetry` | `sample-web-app` (OTel) | app config | continuous (1m) |
| `Voice` | `voice` service | service code | 5m |
| `Wireless` | `wireless` service | service code | 5m |
| `SDWAN/Prometheus`, `SDWAN/SYSLOGS` | collector agent + rsyslog | scrape / agent config | continuous |
| `Host Explorer/*`, `Observe Agent/Events` | Observe Agent VM (`obs-agent-vm-01`) | agent config | logs continuous, metrics 1m, heartbeat 10m |
| `Github`, `GitHub Audit Logs` | webhooks / app poller / Event Hub forwarder | org webhook & forwarder config | continuous + hourly poller |
| `Azure` | Observe Azure app | app config | irregular (keep pending until baseline stabilizes) |

## Dashboard Statuses

| Status | Meaning |
| --- | --- |
| `stale` | Declared, and silence exceeds `max_lag_minutes + 15 min` (accounts for usage-table ingestion lag). |
| `unknown` | Declared, but selected time range is shorter than `max_lag_minutes` with no ingest. Widen range. |
| `undeclared` | Ingesting without a baselines CSV row (unmonitored). |
| `pending` | Declared with `max_lag_minutes = 0`. |
| `healthy` | Declared and within `max_lag_minutes`. |
| `inactive` | Undeclared and zero ingest in the selected window. |

## Illustrative Starter Baselines *(placeholder — recalibrate from your own history)*

| Datastream | Team | Starter Cadence (min) | Starter Lag Limit (min) | Starter Volume Band |
| --- | --- | --- | --- | --- |
| `Voice` | `voice` | 5 | 30 | `50%–200%` |
| `ControlUp` | `controlup` | 50 | 90 | `50%–200%` |
| `IoT_Telemetry` | `clinical_iot` | 5 | 60 | `25%–200%` |
| `MS_Teams` | `ms_teams` | 30 | 90 | `25%–400%` |
| `SDWAN/Prometheus` | `sdwan` | 1 | 30 | `50%–200%` |
| `SDWAN/SYSLOGS` | `sdwan` | 1 | 30 | `50%–200%` |
| `VELO` | `sdwan` | 480 | 1215 | off (`0`, `0`) |
| `Wireless` | `wireless` | 5 | 60 | `25%–200%` |
| `Identity_Auth` | `endpoint_auth` | 5 | 45 | off until 14d prod history |
| `app_telemetry` | `sample-app` | 1 | 30 | `25%–200%` |
| `Host Explorer/OpenTelemetry Logs` | `platform` | 1 | 30 | `50%–400%` |
| `Host Explorer/Prometheus` | `platform` | 1 | 30 | `50%–200%` |
| `Observe Agent/Events` | `platform` | 10 | 45 | `50%–200%` |
| `Github` | `github` | 1 | 30 | `25%–400%` |
| `GitHub Audit Logs` | `github` | 5 | 45 | `50%–200%` |
| `Azure` | `platform` | 30 | 0 (pending) | off (`0`, `0`) |

**Operational notes:**
- Multi-sender datastreams (such as `Identity_Auth` or `Github`) stay fresh as long as *any* token sends; enable volume bands and collector-level liveness checks to detect a single stopped sender.
- Agent-hosted streams (`Host Explorer/*`, `Observe Agent/Events`, `SDWAN/SYSLOGS`) share one collector VM (`obs-agent-vm-01`), so they alert together during agent restarts or maintenance. Set them to pending (`max_lag_minutes = 0`) during planned maintenance windows.
- Planned CI/repository freezes or collector restarts can produce expected volume drops or catch-up bursts; tune spike/drop bands against clean trailing history excluding known maintenance events.

## Change a Threshold or Declare a New Datastream

- **Change:** Open a PR editing [`datastream_freshness_baselines.csv`](../prod/reference-tables/datastream_freshness_baselines.csv) alongside the sender change; gated `prod` apply takes effect within ~5 minutes.
- **New datastream:** Add its row with `0, 0, 0` until sending, export `datastream_names` from the team module, and register it in `required_datastreams` inside [`datastream_freshness.tf`](../prod/datastream_freshness.tf). UI-created datastreams should be imported via `import {}` blocks with owner and freshness rows.

## Daily Datastream Declaration Check

An external scheduled check compares Terraform state against owner and collector reference tables (read-only; modifies nothing in Observe):
- Flags datastreams missing from Terraform state or owner mappings.
- Flags owner-table datastreams missing from Observe's datastream list.
- Reports every declared collector's environment, team, last data timestamp, silence limit, and status (dev/stage listed only; prod alerts on the freshness card).

Cards post via `wf-observe-alert-relay` (`alert_id = "observe/datastream-declaration"`, template `v1`), storing open/closed state in CI cache (`.declaration-alert/state.json`) and reading the relay URL from `<KEY_VAULT_PROD>/platform-observe-alert-relay-url` (mirrored in `<KEY_VAULT_PLATFORM>`). Execute with read-only account `svc-platform-datastream-report` (`platform-datastream-report-runtime-observe-query-token`, [`TEAM_SERVICE_ACCOUNTS.md`](./TEAM_SERVICE_ACCOUNTS.md#platform-reader-accounts)).

## Collector Liveness

Complements datastream freshness by verifying **each individual collector token** (essential when multiple senders share one datastream):

| Component | Where | What It Does |
| --- | --- | --- |
| Collector list | `Reference Tables/Observe_Platform/Collector_Liveness` | One row per collector (`collector`, `datastream`, `token`, `token_id`, `team`, `environment`, `expected_cadence_minutes`, `max_silence_minutes`). |
| Check | External `freshness-monitor` function | Every 5 minutes checks last ingest per `prod` collector token from `usage/License Ingest Events` and raises `Collector silent` past `max_silence_minutes`. |
| Alert | Same freshness summary card | Names the collector and owning team. |
| Daily list | [Daily declaration check](#daily-datastream-declaration-check) | Lists all environments (dev/stage non-alerting). |

Rules:
- Only `environment = prod` collectors alert (`-dev`/`-stage` suffix validation enforced at plan time).
- Single-sender collectors mirror their datastream's `max_lag_minutes`; multi-sender collectors use the trailing 21-day gap rule (`max_silence_minutes = 0` marks pending).
- Collector alerts suppress automatically while their parent datastream already carries a `Late` or `Missing` alert (avoiding duplicate noise).
- Checkpoints last ingest per collector with a 30-minute incremental overlap to minimize query cost.

## Route a Team to Its Own Channel

Each condition carries its owning `team`. To add team-specific notifications, extend `observe-freshness-alert` to emit a filtered per-team summary card while keeping the full platform card intact.
