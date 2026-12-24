# SD-WAN Link Bandwidth Utilization (ServiceNow ITSM Bridge Pilot)

Monitor **`Platform/SD-WAN Link Bandwidth Utilization`** (placeholder ID `41000113`) tracks sustained circuit saturation and anomalous utilization surges across SD-WAN WAN links and feeds the ServiceNow ITSM Event Bridge (ITSM Bridge) pilot ([`ITSM_EVENT_BRIDGE.md`](./ITSM_EVENT_BRIDGE.md)).

## Detection Rule

- **Source:** `SDWAN/Prometheus Metrics` (`41000001`), using VeloCloud byte counters `vceLinkTotRxBytes` / `vceLinkTotTxbytes` and capacity gauges `vceLinkCapacityBpsGaugeRx` / `vceLinkCapacityBpsGaugeTx` (5-minute samples).
- **Calculation (per `edge_name`, `link`, 30m bucket):** `utilization = (bucket_bytes * 8) / elapsed_seconds / capacity_bps`, computed independently for Rx and Tx; the higher direction wins.
- **Validity guards:** Requires `>= 4` samples per direction, `capacity > 0` (excluding standby and unconfigured cellular links), no counter reset (byte counter lower than prior sample), and utilization within `[0, 100%]`.
- **Dynamic threshold (combined rule):** `min(80%, max(50%, slot_p90 + 20 pp))`, where `slot_p90` is the 90th percentile for the same weekday-or-weekend UTC hour over up to 90 days. Slots with `< 8` history buckets fall back to `80%`. Busy links alert on saturation (`80%`), while quiet links alert on unusual surges without dropping below `50%`.
- **Persistence:** Fires when the link meets or exceeds its threshold across **3 consecutive newest complete 30m buckets** (90 minutes). Evaluates at `:10` and `:40` with one spare bucket to tolerate slight ingest delay. Resolves automatically when a bucket drops below threshold, becomes invalid, or goes missing. `LAB` edges are excluded.

## Baseline Table

- **Dataset:** `Observe_Platform/Trend/SDWAN_Link_Utilization_30m` computes valid 30m buckets using first/last counter checks (window functions are disallowed in Observe dataset transforms).
- **Reference table:** A scheduled baseline job writes per-`edge_name|link` slot p90 values daily at `01:30 UTC` to `Observe_Platform/Trend/Baseline_Slots_Bandwidth` (isolated from other baseline tables to stay below Observe's 9 MB upload limit). Tables older than 3 days are ignored and the monitor defaults to `80%`.
- **Warm-up:** Each UTC slot collects 2 buckets/day, reaching 8 history buckets after 4 weekdays (weekday slot) or 2 weekends (weekend slot).

## ITSM Bridge Webhook & Teams Card Delivery

- The monitor sends the standard `observe.monitor.v2/1.1` webhook envelope (`edge_name`, `link`, `site_code`, `region`, `sub_type = "bandwidth"`, `highest_util_pct`, `dashboardUrl`, `alarmDataUrl`) to `wf-observe-monitor-v2-router` on `<LOGIC_APP_HOST>`.
- The router forwards open and resolve events (no reminders; `send_end_notifications = true`) to the ITSM Bridge relay Function (`<RELAY_FUNCTION_APP>`), setting `Node = edge_name`. Because Observe webhooks do not expose the dynamic per-slot threshold variable, `thresholdValue` is omitted and alert copy notes *"at or above its limit"*.
- The router simultaneously posts a glance card to **NetOps - FYI** (`mc-fyi`): *"Check the traffic and the capacity of this SD-WAN link"*, linking to Observe (`dashboardUrl`) and alert data (`alarmDataUrl`). Once ServiceNow creates or updates the incident, the router posts a follow-up thread reply with the incident link and state ([`ITSM_EVENT_BRIDGE.md`](./ITSM_EVENT_BRIDGE.md#incident-lookup-and-teams-thread-reply)).
- Feature flag: `itsm_bridge_webhook_enabled` controls attachment of the webhook action.

## Reference Volume & Known Limits

> [!NOTE]
> **Illustrative placeholder — tune utilization floor and dynamic multiplier to your link fleet.** Measure your own baseline alarm rate across a pilot window before enabling ITSM ticketing.

- **Illustrative alarm-rate comparison (multi-site WAN fleet):** A static `80%` threshold catches only sustained saturation (fewest alarms), while adding a dynamic surge rule (`min(80%, max(50%, slot_p90 + 20 pp))`) catches unusual jumps on quieter circuits without triggering excessive churn on very low-utilization links. Removing the `50%` floor typically increases false-positive link alarms substantially. Always track counter-reset rates relative to total valid buckets.
- **Reported capacity caveats:** Certain datacenter or hub edges (e.g., `HUB_A`, `HUB_B`) may report a default interface speed rather than contracted circuit capacity, inflating computed utilization. Always verify actual circuit bandwidth before escalating.
- **Multi-vendor portability:** Although the reference OPAL reads VeloCloud counters (`vceLinkTotRxBytes`/`Tx`, `vceLinkCapacityBpsGauge*`), the same rule applies to Cisco Catalyst SD-WAN, Prisma SD-WAN, Fortinet Secure SD-WAN, Aruba EdgeConnect, Juniper Mist/SSR, or Cisco Meraki — see the [Pluggable Multi-Vendor Matrix](../../docs/ARCHITECTURE_AND_SCORING.md#2-pluggable-multi-vendor-source--platform-matrix).
- **Counter resets:** Dataset transforms detect resets that finish below the bucket's starting value; the monitor catches mid-bucket resets via `lag()`. Resets causing deltas `> 100%` are dropped automatically.
