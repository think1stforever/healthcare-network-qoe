# Network Syslog & SolarWinds Orion SWIS Ingestion Architecture & Runbook

This document is the reference architecture, filtering rationale, `rsyslog` configuration, kernel tuning guide, SolarWinds OTLP poller specification, and Day-2 operational runbook for two network observability ingestion pipelines running on a collector VM **`syslog-collector-01`** (`10.0.10.10`):

1. **Filtered Network Syslog Pipeline** (`syslog-fwd-01..04` -> `syslog-collector-01:54514` -> Observe `SDWAN/Syslogs` -> `Syslog/All_Logs` `41000105`).
2. **SolarWinds Orion SWIS -> Observe OTLP Poller** (`10.0.30.11:17778` / `10.0.30.12:17778` -> `syslog-collector-01:4318` -> Observe `Host Explorer/OpenTelemetry Logs` `41000103` & `Metrics/OpenTelemetry` `41000104`).

> [!NOTE]
> All hostnames, IP addresses, Azure subscription GUIDs, resource groups, Key Vault names, service accounts, buffer/queue sizes, volume ratios, and Observe dataset IDs in this document are **illustrative placeholders** — tune capacities, filter patterns, and vendor endpoints (e.g., `syslog-ng`, LogicMonitor, PRTG, Zabbix, LibreNMS, NetBox + Telegraf/OTel Collector, Datadog, Splunk, Grafana Loki) to your environment.

---

## 1. Quick Answers (Executive FAQ)

- **How is the forwarder pool structured?**
  Four forwarder VMs — `syslog-fwd-01` (`10.0.20.11`), `syslog-fwd-02` (`10.0.20.12`), `syslog-fwd-03` (`10.0.20.13`), and `syslog-fwd-04` (`10.0.20.14`) — behind an internal load balancer `lb-syslog-ilb` (`10.0.20.10`) forward filtered syslogs to `syslog-collector-01` (`10.0.10.10:54514`) -> Observe datastream `SDWAN/Syslogs` (token `SDWAN-Router-Syslogs`, `/v2/otel/v1/logs`) -> `Syslog/All_Logs` (`41000105`). Scale forwarder count horizontally to match your peak EPS/bandwidth.

- **How does filtering affect ingest volume? *(illustrative capacity planning)***
  As an *illustrative placeholder — tune to your environment*, dropping high-volume DNS/DHCP query-response churn and routine firewall allow logs typically cuts billed observability ingest substantially (e.g., **`~X GB/hr` unfiltered vs. `~0.1X GB/hr` filtered**, with off-peak rates around `~0.5 * baseline` and business-hour peaks around `~1.5–2 * baseline`). Always measure wire bytes vs. parsed body bytes vs. vendor-billed bytes on a short pilot window before finalizing your budget.

- **What example filters run on the forwarder VMs?**
  Two high-volume noise categories are dropped inside the isolated `observeForward` ruleset (`/etc/rsyslog.d/55-observe.conf`):
  1. **DNS/DHCP query-response churn:** `$programname == "named"`, `"dhcpd"`, `"validate_dhcpd"`, `$msg contains "dns-responses:"` (or your DNS appliance's query-response prefix), or `$msg contains "/dns-appliance/"`.
  2. **Routine firewall allows:** `$msg contains "ACTION=ALLOW"` (**`ACTION=DENY` is preserved**; adjust the regex/substring to match your firewall vendor's log format).
  All other network syslogs (switches, routers, WLCs, SD-WAN edges, firewall denies, BGP/OSPF/interface/hardware events) stream 100% unfiltered.

- **Does filtering affect SIEM forwarding (e.g., Microsoft Sentinel, Splunk)?**
  **Zero impact.** `observeForward` wraps only the secondary `omfwd` action in `if not (...)` with **zero `stop` statements** and an isolated async queue (`FixedArray`, configurable queue cap such as `size=50000`, `timeoutEnqueue="0"`, `discardSeverity="0"`), so the primary SIEM ruleset (`sendtoOMSagent` -> `127.0.0.1:25224`) continues receiving 100% of unfiltered syslogs. Removing deprecated diagnostic extensions also avoids periodic `rsyslog` restart loops that can interrupt SIEM intake.

- **Why filter DNS/DHCP churn & routine firewall allows?**
  In typical multi-site enterprise networks, raw DNS query-response logging, DHCP lease churn, and routine `ACTION=ALLOW` firewall events account for the majority of raw syslog wire bytes while contributing little value to network QoE dashboards or routed alerts. Filtering them downstream of the SIEM protects UDP receive buffers from socket-drop saturation and keeps observability ingest costs proportional to actionable network events.

- **How does NMS / SolarWinds Orion data complement Syslog?**
  A 5-minute OTLP poller (`observe-swis-poller.timer` on `syslog-collector-01`) queries SolarWinds SWIS (`10.0.30.11:17778` with sticky failover to `10.0.30.12:17778`, service account `svc_swis_api` from Key Vault `<KEY_VAULT_NETOPS>`) and ships **7 event/inventory streams** (nodes + custom properties, interfaces, active alerts, Orion events, SNMP traps, routing neighbors, hardware health) into `Host Explorer/OpenTelemetry Logs` (`41000103`) and **29 gauges** into `Metrics/OpenTelemetry` (`41000104`), joining 1:1 with Syslog (`41000105`) via canonical `node.caption` and `node.ip`. Substitute an equivalent exporter when running LogicMonitor, PRTG, Zabbix, LibreNMS, or NetBox + Telegraf/OTel Collector.

---

## 2. End-to-End Architecture & Data Flow

```text
+-----------------------------------------------------------------------------------+
| Azure RG: <SYSLOG_RESOURCE_GROUP> (sub: 00000000-0000-0000-0000-000000000001)        |
| ILB: lb-syslog-ilb (10.0.20.10:514 UDP/TCP)                                       |
|   -> syslog-fwd-01 (10.0.20.11)  syslog-fwd-02 (10.0.20.12)                       |
|   -> syslog-fwd-03 (10.0.20.13)  syslog-fwd-04 (10.0.20.14)                       |
|                                                                                   |
|   rsyslogd (60-sentinel.conf -> ruleset sendtoOMSagent)                           |
|     |-- 100% unfiltered -> 127.0.0.1:25224 (SIEM / OMS Forwarder)                 |
|     '-- call observeForward (55-observe.conf, async FixedArray, non-blocking)     |
|           |-- DROP: named, dhcpd, validate_dhcpd, DNS response / appliance noise  |
|           |-- DROP: ACTION=ALLOW  (ACTION=DENY PRESERVED)                         |
|           '-- PASS -> UDP 10.0.10.10:54514                                        |
+-----------------------------------------------------------------------------------+
                                        |
                                        v
+-----------------------------------------------------------------------------------+
| Azure RG: <RESOURCE_GROUP> (sub: 00000000-0000-0000-0000-000000000002)             |
| VM: syslog-collector-01 (10.0.10.10, RHEL 9.x, SELinux Enforcing)                 |
|                                                                                   |
|   [Pipeline A: Syslog]                                                            |
|   UDP :54514 (configurable SO_RCVBUF / rmem_max / netdev_max_backlog)             |
|     -> observe-agent (udplog/sdwan/syslogs -> memory_limiter -> transform ->      |
|        otlp_http/sdwan/logs, X-Observe-Target-Package: SDWAN, zstd)               |
|     -> Observe Datastream SDWAN/Syslogs -> Dataset 41000105 (Syslog/All_Logs)     |
|                                                                                   |
|   [Pipeline B: SolarWinds SWIS OTLP Poller]                                       |
|   On-Prem SWIS (10.0.30.11:17778 primary, 10.0.30.12:17778 sticky failover, TLS)  |
|     <- observe-swis-poller.timer (every 5m, Python 3.9+ streaming OTLP/HTTP JSON) |
|     -> http://127.0.0.1:4318/v1/{logs,metrics} (observe-agent forwarding)         |
|     -> Observe 41000103 (Host Explorer/OTel Logs) & 41000104 (Metrics/OTel)       |
+-----------------------------------------------------------------------------------+
```

---

## 3. Syslog Tuning & Forwarder Configuration (Phases 1–3)

### 3.1 Phase 1 — Collector UDP Socket & Kernel Tuning (`syslog-collector-01`)

- **Problem:** Default OS `sysctl.conf` UDP buffer caps (often ~1 MiB `rmem_default`/`rmem_max` and small `netdev_max_backlog`) saturate `:54514` receive queues during bursty network events, causing incrementing `RcvbufErrors`.
- **Precedence Fix:** Because `procps-ng` `sysctl --system` loads `/etc/sysctl.d/*.conf` first and `/etc/sysctl.conf` **last**, strip conflicting `rmem_*` / `netdev_max_backlog` lines from `/etc/sysctl.conf` and persist tuning in `/etc/sysctl.d/99-zz-observe-udp.conf` *(illustrative starting caps — size to RAM and peak burst EPS)*:
  ```ini
  net.core.rmem_max = 33554432
  net.core.rmem_default = 16777216
  net.core.netdev_max_backlog = 10000
  ```
- **Socket Rebind:** Restart `observe-agent` after `sysctl --system` because Linux does not resize `SO_RCVBUF` on an already-open UDP socket. Verify `rb<rmem_default>`, `Recv-Q=0`, and `0` incrementing `RcvbufErrors` via `ss -ulnpem` and `/proc/net/snmp`.

### 3.2 Phase 2 — Forwarder Ruleset (`/etc/rsyslog.d/55-observe.conf`)

Deploy the isolated non-blocking `observeForward` ruleset on `syslog-fwd-01..04` *(illustrative queue cap — tune `queue.size` and worker threads to forwarder RAM and EPS)*:

```rainerscript
ruleset(name="observeForward"
  queue.type="FixedArray"
  queue.size="50000"
  queue.workerThreads="2"
  queue.dequeueBatchSize="1024"
  queue.discardMark="45000"
  queue.discardSeverity="0"
  queue.timeoutEnqueue="0"
  queue.timeoutShutdown="1000"
  queue.timeoutActionCompletion="1000"
  queue.saveOnShutdown="off"
) {
  if not (
    $programname == "named" or
    $programname == "dhcpd" or
    $programname == "validate_dhcpd" or
    $msg contains "dns-responses:" or
    $msg contains "/dns-appliance/" or
    $msg contains "ACTION=ALLOW"
  ) then {
    action(type="omfwd" target="10.0.10.10" port="54514" protocol="udp" action.resumeRetryCount="-1")
  }
}
```

- **SIEM Preservation (`/etc/rsyslog.d/60-sentinel.conf`):** Keep `imudp`, `imptcp`, `sendtoOMSagent` (with its own oversized async `FixedArray` queue), and `127.0.0.1:25224` intact, remove any inline synchronous forwarding action to `10.0.10.10`, and insert `call observeForward` immediately after the local SIEM action.
- **SELinux Safety:** Stage `/etc/rsyslog.d/*` writes outside `/tmp` and run `restorecon -F` so `rsyslogd` (`syslogd_t`) never hits `user_tmp_t` read denials under `systemd`.

### 3.3 Phase 3 — Avoiding Legacy Agent `rsyslog` Crash Loops

Deprecated diagnostic VM extensions (such as legacy agent configs referencing a missing local Unix socket with `action.resumeretrycount="-1"` and `queue.saveonshutdown="on"`) can cause `rsyslogd` to hang draining stale queue files during restarts until `systemd` sends `SIGKILL` after `TimeoutStopSec`.

General remediation pattern:
1. Verify your supported monitoring agent (e.g., Azure Monitor Agent / AMA) reports healthy and policy no longer targets the legacy extension.
2. Back up and remove the deprecated VM extension from the control plane.
3. Archive obsolete `/etc/rsyslog.d/*` drop-ins and stale queue spool files to `/var/backups/observe-rollout/`, run `restorecon -F /var/lib/rsyslog`, and validate fast, clean `systemctl restart rsyslog` times.

### 3.4 Illustrative Capacity-Planning Model *(placeholder — tune to your environment)*

| Metric (Forwarder Fleet Combined) | Illustrative Planning Formula | Notes |
| --- | --- | --- |
| **Unfiltered Baseline Firehose** | `X GB/hr` (`24X GB/day`) | Raw stream before DNS/DHCP & `ACTION=ALLOW` drops |
| **Filtered Observability Ingest** | `~0.1X GB/hr` (`~2.4X GB/day`, illustrative) | Measure actual vendor-billed bytes on a 24h pilot |
| **Off-Peak / Peak Diurnal Band** | `~0.5 * avg` / `~1.5–2.0 * avg` | Reserve headroom for incident bursts |
| **Raw Wire `body` vs. Parsed `message`** | Track `raw_bytes / row_count` & `msg_bytes / row_count` | Vendor billed size typically exceeds wire `body` due to metadata/attributes |

*Completeness check:* Parse-failure subsets (`failed_parse = true`, target `<2%` of rows) are subsets of `Syslog/All_Logs` (`41000105`), not additive ingest.

---

## 4. SolarWinds Orion SWIS -> Observe OTLP Poller

### 4.1 Endpoints, Credentials & Deployed Host Files

- **SWIS Endpoints:** Primary `https://10.0.30.11:17778/SolarWinds/InformationService/v3/Json/Query` (`swis-primary.example.internal`), sticky failover `https://10.0.30.12:17778/SolarWinds/InformationService/v3/Json/Query` (`swis-secondary.example.internal`). Pin the internal CA certificate in `/etc/observe-agent/` for production TLS verification (`verify=False` only during initial private-network bring-up).
- **Service Account:** Local Orion read-only SWIS account `svc_swis_api` retrieved at deploy time from Azure Key Vault `<KEY_VAULT_NETOPS>` and stored in `/etc/observe-agent/swis-poller.creds.json` (`0600 root:root`, SELinux `restorecon -RF`).
- **Systemd Units on `syslog-collector-01`:**
  - `/usr/local/libexec/observe-swis-poller/observe_swis_poller.py` (`0755`, Python 3.9+ + `requests`, streaming OTLP/HTTP JSON)
  - `/etc/observe-agent/swis-poller.env` (`0644`, non-secret config + `SWIS_CREDS_FILE`)
  - `/etc/systemd/system/observe-swis-poller.service` (`oneshot`, `TimeoutStartSec=240`, `StateDirectory=observe-swis-poller`, `ProtectSystem=strict`, `ProtectHome=true`, `PrivateTmp=true`, `NoNewPrivileges=true`)
  - `/etc/systemd/system/observe-swis-poller.timer` (`OnBootSec=45s`, `OnUnitActiveSec=5min`, `Persistent=true`)
  - `/var/lib/observe-swis-poller/state.json` (atomic checkpoint + `.corrupt.<ts>` quarantine on parse failure)

### 4.2 Telemetry Streams (`41000103` Logs & `41000104` Metrics)

| Stage | SWQL Source | Observe Logs (`41000103`, `solarwinds.dataset`) | Observe Metrics (`41000104`) |
| --- | --- | --- | --- |
| 1. Nodes & Custom Props | `Orion.Nodes` LEFT JOIN `Orion.NodesCustomProperties` | `node_state_change` (on change), `node_inventory` (cold start + every 15m) | `solarwinds.nodes.count`, `solarwinds.node.{status,up,unmanaged,cpu_load_percent,memory_used_percent,memory_used_bytes,memory_total_bytes,response_time_ms,packet_loss_percent,uptime_seconds}` |
| 2. NPM Interfaces | `Orion.NPM.Interfaces` (streamed per configurable page cap, e.g., `TOP 15000`) | `interface_issue` (every 15m for `Status IN (2,3,14)` or hourly errors `> 0`) | `solarwinds.interfaces.count` (all), plus per-interface `solarwinds.interface.{status,in_bps,out_bps,in_util_percent,out_util_percent,in_errors_hour,out_errors_hour,in_discards_hour,out_discards_hour}` for actionable interfaces (`Status IN (2,3,14)`, util `>= 5%`, errors/discards `> 0`, or traffic `>= 10 Mbps` — tune cutoffs to control cardinality) |
| 3. Active Alerts | `Orion.AlertActive` JOIN `AlertObjects` JOIN `AlertConfigurations` LEFT JOIN `Nodes` | `alert_active` (with canonical `node.id`, `node.caption`, `node.ip`, `node.facility`, `node.tier_level`, `node.platform`, `node.clinical_networks`) | `solarwinds.alerts.active_count` (by `severity`, `acknowledged`) |
| 4. Orion Events | `Orion.Events` JOIN `Orion.EventTypes` (incremental `EventID > @min_event_id`) | `orion_event` | `solarwinds.poller.cursor_capped{stream="orion_event"}` (if page cap hit) |
| 5. SNMP Traps | `Orion.OLM.LogEntry` `WHERE LogEntryTypeID = 3` (incremental `LogEntryID > @min_id`; cold start seeds `MAX(LogEntryID) - 2000` to avoid full-table `DateTime` scans) | `snmp_trap` (enriched with `node.caption`, `node.ip`, `node.facility`) | `solarwinds.poller.cursor_capped{stream="snmp_trap"}` |
| 6. Routing Neighbors | `Orion.Routing.Neighbors` | `routing_neighbor` | `solarwinds.routing.neighbors_count` |
| 7. Hardware Health | `Orion.HardwareHealth.HardwareItem` (`Status IN (0,2,3,14)` + grouped summary; skips Disabled `Status=27`) | `hardware_health_issue` | `solarwinds.hardware.items_count` |
| 8. Poller Self-Telemetry | Internal | — | `solarwinds.poller.{run_success,run_duration_seconds,records_emitted_total,metrics_emitted_total}` |

- **SWIS Schema & Reliability Guards:**
  - `Orion.Nodes` has no `Availability` column — use `Status`, `PercentLoss`, `ResponseTime`, `SystemUpTime`.
  - Clamp `.NET` sentinel dates (`1899-12-30`, `0001-01-01`, `9999-12-31`) to `[2000-01-01, now+3600s]`, falling back to `observed_ns`; drop negative Orion sentinels (`< 0`, `TotalMemory <= 0`).
  - Omit state-varying `status_desc` from per-node/per-interface metric attributes to prevent cardinality explosion.
  - Execute each stage inside an independent `try/except` block; advance cursors only after `OtlpEmitter` succeeds.

### 4.3 OPAL Correlation Examples (SWIS + Syslog)

**Correlate SNMP traps / active alerts (`41000103`) with Syslog (`41000105`):**

```opal
// Dataset: Host Explorer/OpenTelemetry Logs (41000103)
filter in(string(attributes["solarwinds.dataset"]), "snmp_trap", "alert_active", "node_state_change")
make_col
  sw_dataset: string(attributes["solarwinds.dataset"]),
  node_caption: string(attributes["node.caption"]),
  node_ip: string(attributes["node.ip"]),
  facility: string(attributes["node.facility"])
// Join node_caption against Syslog/All_Logs (41000105) hostname,
// or extract original_addr from the retained Syslog body first:
//   extract_regex body, /Original\s*Address\s*=\s*(?P<original_addr>\S+)\s+/
```

**Query live SolarWinds gauges (`41000104`):**

```opal
// Dataset: Metrics/OpenTelemetry (41000104)
filter starts_with(metric, "solarwinds.")
make_col
  node_caption: string(attributes["node.caption"]),
  node_ip: string(attributes["node.ip"]),
  facility: string(attributes["node.facility"])
```

### 4.4 Optional Warehouse Historical Path

If your warehouse mirrors Orion inventory (e.g., `NETOPS_DB.SOURCE.NET_SOLARWINDS_NODE`), grant a dedicated read-only RSA key-pair service role (`NETOPS_READ_ROLE`) to support historical backfills alongside live 5-minute OTLP polling.

---

## 5. Day-2 Operations, Verification & Rollback Runbooks

### 5.1 Verify Collector (`syslog-collector-01`)

```bash
systemctl status observe-agent observe-swis-poller.timer
curl -s http://127.0.0.1:13133/status
ss -ulnpem 'sport = :54514'
nawk '/^Udp:/{getline; print "InDatagrams="$2,"InErrors="$4,"RcvbufErrors="$6}' /proc/net/snmp
journalctl -u observe-swis-poller.service -n 50 --no-pager
```

### 5.2 Verify Forwarders (`syslog-fwd-01..04`)

```bash
rsyslogd -N1
systemctl show -p ActiveState,SubState,MainPID,ActiveEnterTimestamp rsyslog
ss -ulnp 'sport = :514'
ss -tlnp 'sport = :514'
ls -la /etc/rsyslog.d/55-observe.conf /etc/rsyslog.d/60-sentinel.conf
```

### 5.3 Rollback Procedures

- **Collector UDP Sysctl Rollback:** Restore `/var/backups/observe-rollout/sysctl.conf.orig` -> `/etc/sysctl.conf`, remove `/etc/sysctl.d/99-zz-observe-udp.conf`, run `restorecon -F`, `sysctl --system`, and `systemctl restart observe-agent`.
- **Forwarder `observeForward` Rollback:** Restore `/var/backups/observe-rollout/55-observe.conf.orig` and `60-sentinel.conf.orig` via `install -o root -g root -m 0644` + `restorecon -F`, validate `rsyslogd -N1`, and `systemctl restart rsyslog`.
- **SolarWinds SWIS Poller Rollback:** `systemctl disable --now observe-swis-poller.timer observe-swis-poller.service`, remove `/etc/systemd/system/observe-swis-poller.{service,timer}`, `/etc/observe-agent/swis-poller.{env,creds.json}`, `/usr/local/libexec/observe-swis-poller/`, `/var/lib/observe-swis-poller/`, and `systemctl daemon-reload`.
