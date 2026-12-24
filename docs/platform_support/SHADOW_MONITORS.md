# Shadow Monitors (Correlation & Trend Detection)

A **shadow** monitor evaluates live production telemetry and opens alarms in Observe, but carries **no direct Observe webhook, email, or ServiceNow action**. Instead, alarms are recorded in `Observe_Platform/Trend/Alarm_Events` and polled every 5 minutes by the **Correlation Relay** (`<RELAY_FUNCTION_APP>`), which enriches each alarm with site context and posts a glance card via the Alert Dispatcher.

> [!NOTE]
> "Shadow" is an internal lifecycle label (`action = shadow`, `shadow_until` = owner review date in `monitor_catalog.csv`): the monitor emits no direct Observe action, and the Correlation Relay handles notification delivery while owners tune rules and false-alarm rates.

## Inventory

| Placeholder Monitor ID | Monitor | What It Watches | Source Dataset | Rule | Cadence | Owner |
| --- | --- | --- | --- | --- | --- | --- |
| `41000114` | `Platform/ControlUp Service Failure Trend` | Synthetic test of one service (e.g., mail) fails above normal | `Observe_Platform/Trend/ControlUp_Test_30m` | 3 of last 4 valid 30m buckets (newest included) `>= max(25%, normal + 10 pp)`; 10+ services = 1 fleet card | Hourly (`:50`) | Platform |
| `41000114` | `Platform/ControlUp Site Failure Trend` | Synthetic tests at one site fail above normal | `Observe_Platform/Trend/ControlUp_Test_30m` | Same rule, grouped by `site_code` | Hourly (`:50`) | Platform |
| `41000114` | `Platform/ControlUp Region Failure Trend` | Synthetic tests across one region fail above normal | `Observe_Platform/Trend/ControlUp_Test_30m` | Same rule, grouped by `region` | Hourly (`:50`) | Platform |
| `41000114` | `Platform/ControlUp Service Slow Response Trend` | Service responds much slower than normal ("slower before down") | `Observe_Platform/Trend/ControlUp_Test_30m` | p95 `>= max(floor, 1.5x normal)`; floor 500 ms HTTP / 50 ms ping; 3 of last 4 buckets; non-prod EHR excluded; fleet `>= 10` | Hourly (`:50`) | Platform |
| `41000114` | `Platform/Wireless Site Missing or Low Volume` | Site stops reporting Wireless health or drops below half | `Wireless/site_health_5m_curated` | No rows in 2 complete hours, or `< 50%` in 2 of 3 hours | Hourly | Platform |
| `41000114` | `Platform/Wireless Site Count Changed` | Total Wireless site count shifts by `> 10%` | `Wireless/site_health_5m_curated` | Latest hour vs. baseline site count | Hourly | Platform |
| `41000114` | `Platform/SD-WAN Link Missing` | Single SD-WAN link stops reporting | `SDWAN/QoE/Link_Metrics` | No rows in 2 complete hours | Hourly | SD-WAN |
| `41000114` | `Platform/SD-WAN Link Count Changed` | Total SD-WAN link count shifts by `> 10%` (collector stop) | `SDWAN/QoE/Link_Metrics` | Latest hour vs. baseline link count | Hourly | SD-WAN |
| `41000114` | `Platform/SD-WAN Edge Link Quality Trend` | Links of one SD-WAN edge breach latency, jitter, loss, QoE, or down thresholds | `Observe_Platform/Trend/SDWAN_Link_30m` | 2 of last 3 valid buckets `>= max(25%, normal + 10 pp)`; 10+ edges = 1 fleet card | Every 30m | SD-WAN |
| `41000114` | `Platform/SD-WAN Site Link Quality Trend` | Counted links at one site degrade above normal | `Observe_Platform/Trend/SDWAN_Link_30m` | Same rule, grouped by `site_code` | Every 30m | SD-WAN |
| `41000114` | `Platform/MS Teams Site Poor Call Trend` | Poor/Critical Teams calls at a site rise above normal | `MS_Teams/Site_Quality_30m` | `>= 5` calls; same rule; remote/VPN users excluded | Every 30m | MS Teams |
| `41000114` | `Platform/Portal Scout Failed` | Clinical portal synthetic check (page load, grid load, API) fails | `ControlUp/Test/*` | 2 of last 3 arrived runs failed | Every 15m | Clinical Portal |

> **"Normal"** is each group's rolling slot baseline: the p90 of the same UTC hour on the same day type (weekday vs. weekend) across up to 90 days (`Observe_Platform/Trend/Baseline_Slots`, refreshed daily at `01:30Z`). Buckets require minimum sample counts so telemetry gaps do not trigger false alarms.

In multi-site deployments, duplicate edge-plus-site SD-WAN quality alarms can represent a substantial share of weekly shadow alarms *(illustrative — measure in your own fleet)*. Consequently, edge quality alerts route to the platform-only `Active Alerts` channel, while site-level alerts route to Network Operations (`NetOps - FYI`).

## Where Alarms Go

- `Observe_Platform/Trend/Alarm_Events` (`41000102`) captures `NewAlarm`, `AlarmExtended`, and `AlarmConditionEnded` events for every monitor whose name begins with `Platform/`.
- The Correlation Relay (`<RELAY_FUNCTION_APP>`) polls `Alarm_Events` every 5 minutes and posts an Alert Dispatcher glance card based on `correlation_relay.ROUTES`:
  - `Portal Scout Failed` → **NetOps - Alerts** (`mc-action`).
  - ControlUp trends, Wireless site missing, SD-WAN site trend, SD-WAN edge `down` trend, and MS Teams site trend → **NetOps - FYI** (`mc-fyi`; edge `down` cards are suppressed while a site `down` card for the same site is open).
  - Wireless count, SD-WAN link missing/count, and SD-WAN edge `latency`/`jitter`/`loss`/`qoe` trends → **Active Alerts** (`platform`).
- Each alarm page links to AI SRE with the `/platform-correlation-site-alert` skill.

See [`ALERT_CORRELATION_RELAY.md`](../../infra/docs/ALERT_CORRELATION_RELAY.md) for relay mechanics and auto-disable handling.

## Graduation Criteria (Leaving Shadow)

1. The data owner (ControlUp, SD-WAN, Wireless, MS Teams, or Clinical Portal) signs off on rule thresholds and false-alarm rate.
2. Target audience is locked: `mc-action`, `mc-fyi`, or `platform` (see [`ALERT_AUDIENCE_AND_CARDS.md`](./ALERT_AUDIENCE_AND_CARDS.md#2-who-gets-which-alert)).
3. Glance card copy (`title`, `ask`, `facts`, `runbook_url`) is approved.
4. `correlation_relay.ROUTES` in `<RELAY_FUNCTION_APP>` points to the target channel (no direct Teams webhook action added to the monitor).
5. The monitor inventory records the assigned channel.

Related: [Network Operations guide](./MONITORING_FOR_NETOPS.md), [Alert Audience & Cards](./ALERT_AUDIENCE_AND_CARDS.md), [Site & Link Health Datasets](../../infra/docs/HEALTH_DATASETS.md).
