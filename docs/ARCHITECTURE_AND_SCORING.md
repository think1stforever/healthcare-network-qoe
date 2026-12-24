# Architecture & Scoring Methodology

This document details the end-to-end **Example Organization** Clinical Network Quality of Experience (QoE) architecture, pluggable multi-vendor layer contracts, QCALIB_V2 quantile calibration, ML drift detectors (`M1`/`M2`), and Snowflake Live vNext pipeline.

> [!IMPORTANT]
> **Illustrative starter defaults:** All scoring weights, thresholds, quantile knots, hysteresis/sustain windows, counter-gap bounds, retention tiers, and alert cooldowns described here and in `db/` are **illustrative starter defaults** — not universal clinical or operational SLAs. Calibrate every parameter against your own trailing baseline data before acting on scores or paging teams.

## 1. Platform Objectives & Design Principles

Clinical workflows across hospitals (`MEHOSP1`, `MEMED01`), outpatient clinics (`MECLIN1`, `MECLIN2`), and regional campuses (`MECAMP1`) rely continuously on EHR sessions, VDI/thin-client desktops, telehealth video, and wireless workstations-on-wheels (WOWs). Traditional device-up/down SNMP alerts fail to distinguish partial circuit brownouts from benign standby interfaces or collector dropouts.

Our platform solves this using five architectural principles:

1. **Collector Guard First (`QOE_LIVE_FEAT_COLLECTOR_GUARD_5M`)**: Measure WAN/Wireless ingestion health continuously over a trailing active-reporter baseline (e.g., 24 hours) so collector brownouts cannot masquerade as hospital outages.
2. **Standby Circuit Exclusion**: Backup LTE/standby SD-WAN links reporting `vceLinkState = 'standby'` (or your vendor's equivalent standby role) are explicitly excluded from the connectivity denominator so standby failsafe links do not pull down healthy facilities.
3. **Connectivity-Gated Composite QoE (0–10 scale)**: When WAN connectivity fails (`CONNECTIVITY_SCORE IS NULL` or gated), local Wi-Fi health is still computed and displayed independently, but composite `QOE_SCORE` is gated (`NULL`, status `PARTIAL`/`UNSCORED`) to avoid false green scores during WAN blackouts.
4. **Empirical QCALIB_V2 Quantile Calibration**: Link latency, jitter, packet loss deltas, and wireless health metrics are scored against rolling fleet empirical quantiles (e.g., 7 days) rather than arbitrary static vendor thresholds.
5. **Dual Telemetry Modes**: Supports both **Snowflake Live vNext** continuous 5-minute materialized views/SPs (`db/qoe_live_vnext/`) and **QoE v2 Deterministic Replay** (`db/migrations/R__QOE_V2_*`) for reproducible incident post-mortems.

---

## 2. Pluggable Multi-Vendor Source & Platform Matrix

Every architectural boundary is defined by an interface contract (OTLP/JSON logs & metrics, normalized CSV/SQL tables, or webhook/relay envelopes). Swap any vendor independently without rewriting the scoring math:

| Layer | Reference Implementation | Interchangeable Alternatives | Integration Seam / Contract |
| --- | --- | --- | --- |
| **Observability / Telemetry** | Observe | Datadog, Grafana (Loki / Mimir / Tempo), Splunk, Dynatrace, New Relic, Elastic / OpenSearch | Read-only export query API + OTLP/HTTP log & metric ingest |
| **Warehouse / Compute** | Snowflake | Databricks, BigQuery, Microsoft Fabric, Redshift, ClickHouse | SQL/Python feature tables, quantile calibration, `V_OBS_EXPORT_*` views |
| **SD-WAN** | VMware VeloCloud | Cisco Catalyst SD-WAN (Viptela), Palo Alto Prisma SD-WAN, Fortinet Secure SD-WAN, Aruba EdgeConnect, Juniper Mist / SSR, Cisco Meraki | Per-edge/link/path latency, jitter, packet loss, byte counters, capacity, role |
| **NMS / Polling / Syslog** | SolarWinds Orion (SWIS), rsyslog | LogicMonitor, PRTG, Zabbix, LibreNMS, NetBox + Telegraf / OTel Collector, syslog-ng | OTLP logs/metrics keyed on canonical `node.caption` / `node.ip` + RFC 5424 syslog |
| **DEX / VDI** | ControlUp, Citrix Analytics | ThousandEyes, Catchpoint, Nexthink, Omnissa Horizon | Synthetic probe pass/fail/latency + VDI session & failure counts |
| **ITSM** | ServiceNow | Jira Service Management, BMC Helix, Freshservice, Zendesk | Relay webhook adapter translating `New`/`Resolved` + incident lookup |
| **Work Tracking / DevOps** | Azure DevOps (ADO), GitHub Issues/Projects | Jira, Linear | Read-only ticket/work-item sync into `apps/netops_console/` |
| **CRM / Carrier Ticket Store** | Microsoft Dataverse / Power Platform | Salesforce, Airtable, PostgreSQL / Snowflake table | Carrier ticket/email sync schema feeding operator workbench |
| **Identity / Security** | Entra ID | CrowdStrike, Microsoft Defender, Okta, SentinelOne, Cisco Duo | OAuth/OIDC auth + endpoint/identity health signal inputs |
| **Zero-Trust / IoT / Power** | Schneider EcoStruxure, utility outage APIs | Elisity, Cisco ISE, Forescout, Claroty, Armis, Eaton Brightlayer, Vertiv | County/facility outage snapshots + UPS battery telemetry |
| **ChatOps / Paging** | Microsoft Teams | Slack, PagerDuty, Opsgenie, Webex | Standardized `glance` alert payload (`wf-alert-dispatcher` equivalent) |
| **Orchestration / Serverless** | Azure Logic Apps + Functions | AWS Step Functions + Lambda, GCP Workflows, n8n, Temporal, Prefect, Airflow | 5m pull relay + webhook router + scheduled baseline refreshes |

---

## 3. Telemetry Sources & Observe Dataset Bindings (Reference Tenant)

Runtime bindings are configured dynamically in `NETOPS_DB.TELEMETRY_STG.QOE_PLATFORM_CONFIG`:

| Config Key | Default Synthetic ID | Observe Dataset | Purpose |
| --- | --- | --- | --- |
| `OBSERVE_CUSTOMER_ID` | `000000000000` | Tenant Host | Target Observe tenant (`https://<id>.observeinc.com`) |
| `DS_SDWAN_PROMETHEUS` | `41000001` | `SDWAN/Prometheus Metrics` | Raw `vceLink*` and `vcePath*` counters/gauges (or mapped SD-WAN vendor metrics) |
| `DS_SDWAN_EDGES` | `41000002` | `SDWAN/SDWAN Edge Devices` | Logical edge ID, hostname, state, link inventory |
| `DS_WIRELESS_HEALTH` | `41000003` | `Wireless/site_health_5m_curated` | AP counts, client counts, RF/wireless health percentages |
| `DS_VELO_LINK_SCORE` | `41000004` | `SDWAN/QoE/VeloLinkScore` | Optional vendor-side per-link QoE indicators |
| `DS_VELO_PATH_SCORE` | `41000005` | `SDWAN/QoE/VeloPathScore` | Optional vendor hub cluster path QoE telemetry |

---

## 4. Data Pipeline Stages (`db/qoe_live_vnext/`)

### Stage A — Acquisition (`SP_QOE_REFRESH_EDGE_DIM` & `SP_QOE_ACQ_5M`)

1. **Edge Dimension (`SP_QOE_REFRESH_EDGE_DIM`)**: Hourly query of dataset `41000002` extracts active production SD-WAN edges, excludes lab/staging prefixes (`STAGED-`, `LAB-`), normalizes enterprise-default `siteCode` values (`ENTERPRISE_SITE_DEFAULT`, default `'Enterprise'`) to `NULL`, and extracts facility `SITE_CODE` prefixes from edge hostnames.
2. **Parallel 5-Minute Pulls (`SP_QOE_ACQ_5M`)**: Concurrently pulls 5-minute sliding windows via Observe's export API through Snowflake External Access Integration (`QOE_OBSERVE_EAI`):
   - **Raw Link Telemetry (`QOE_LIVE_RAW_LINK_7M`)**: Exact Prometheus points with a trailing lookback buffer to enable precise `LAG()` differencing on cumulative packet-loss counters (illustrative `900s` max gap guard, clamped at `>= 0` on counter resets).
   - **Edge Quality (`QOE_LIVE_FEAT_SDWAN_EDGE_QUALITY_5M`)**: Directional RX/TX latency, jitter, and lost packet sums per edge.
   - **Edge Heartbeat (`QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M`)**: Poll freshness (`age_s`) and success counts.
   - **Wireless (`QOE_LIVE_RAW_WIRELESS_1H`)**: Site-level AP/client metrics with trailing 60-minute repair lookback.
   - **Collector Guard (`QOE_LIVE_FEAT_COLLECTOR_GUARD_5M`)**: Active reporter shares across SD-WAN and Wireless fleets.

### Stage B — Feature Materialization & Facility Mapping (`SP_QOE_MATERIALIZE_FEATURES` / `SP_QOE_SCORE_HOT_5M`)

1. Maps edges and wireless sites to authoritative clinical facilities in `NETOPS_DB.TOPOLOGY.FACILITY_MASTER` (supporting `Campus Home`, `Campus Satellite`, `Campus Mobile`, `Business Partner`, `Standalone`, and previous-site-code aliases).
2. Computes exact SQL `PERCENTILE_CONT(0.50)` and `PERCENTILE_CONT(0.95)` across link latency, jitter, and loss increase in `QOE_LIVE_FEAT_SDWAN_LINK_5M`.

### Stage C — QCALIB_V2 Empirical Calibration (`SP_QOE_FIT_VNEXT_CALIBRATION`)

Fits smooth monotonic score curves (0–10) from rolling fleet distributions (illustrative starter window: 7 days; stored in `QCALIB_V2_VNEXT_COMPONENT_DIST`, `QCALIB_V2_VNEXT_PHYSICAL_BAU_SUPPORT`, `QCALIB_V2_VNEXT_WIRELESS_BAU_AP`, `QCALIB_V2_VNEXT_BANDS`):
- **Good band**: Composite QoE `>= GOOD_MIN`
- **Fair band**: `POOR_BELOW <= QoE < GOOD_MIN`
- **Poor band**: `QoE < POOR_BELOW`

### Stage D — Component Rollup & Connectivity Gate

Each facility's component scores roll up by configured clinical site profile (tune weights, knots, and cooldowns to match your environment):
1. **Connectivity Score**: Weighted availability & heartbeat health across non-standby circuits.
2. **Network Quality Score**: Weighted percentile scores of WAN link latency, jitter, and packet loss.
3. **Wireless Score**: Weighted AP device availability and wireless client health percentage.
4. **Connectivity Gate**: If `CONNECTIVITY_SCORE IS NULL` (e.g., all WAN links down or unmeasured), `QOE_SCORE` is held `NULL` (`SCORE_STATUS = 'PARTIAL'` / `SCORE_PARTIAL = TRUE`) with reason `CONNECTIVITY_MISSING_QOE_GATED`, while `WIRELESS_SCORE` remains independently visible for campus troubleshooting.

### Stage E — Statistical & ML Drift Detection (`SP_QOE_MODELS_ASYNC_15M` & Hot Signals)

Signals populate `QOE_LIVE_MODEL_SIGNAL_5M` and feed real-time triage in the Streamlit dashboard:
- **M1 (Drift / Degradation Monitors)**: Two-sided EWMA + CUSUM detectors on per-edge latency/loss residuals, edge heartbeat age spikes, and facility wireless AP drops.
- **M2 (Regime & Changepoint Models)**: 3-state Gaussian HMM over multi-metric edge state transitions and online Student-t Bayesian Changepoint Detection (BOCPD) to catch subtle brownouts before hard threshold breaches.

### Stage F — Lifecycle Retention & Baseline Refresh (`05_lifecycle_and_baseline.sql`)

Three-tier warehouse retention prevents unbounded storage growth (illustrative starter tiers):
- **Hot (7–14 days)**: Raw 5-minute gauges (`QOE_LIVE_RAW_*`) and frame details.
- **Warm (30–90 days)**: 5-minute feature projections (`QOE_LIVE_FEAT_*`) and entity scores.
- **Cold / Archive**: Daily summary rollups and QCALIB_V2 calibration snapshots.

---

## 5. Bidirectional Snowflake-to-Observe Sync (`OBS_SYNC`) Delivery

When pushing scored QoE outputs back into Observe dashboards (`infra/prod/teams/sdwan_qoe/datasets_qoe_obs_sync.dev.tf`), `observe_publish/runner.py` reads the four `SECURE VIEW ... COPY GRANTS` exports (`V_OBS_EXPORT_SITE_QOE`, `V_OBS_EXPORT_COMPONENT_SCORE`, `V_OBS_EXPORT_EDGE_SCORE`, `V_OBS_EXPORT_PATH_SCORE`) gated by `OBS_SYNC_ROUTE_CONFIG` and `OBS_SYNC_RUN_ALLOWLIST`, and streams gzip-compressed NDJSON chunks tracked in `OBSERVE_SYNC.OBS_SYNC_CHUNK_LEDGER` with strict budget leases and idempotency keys. For native in-Snowflake execution without an external worker, see [`OBSERVE_SYNC_LIVE_CONNECTOR.md`](./OBSERVE_SYNC_LIVE_CONNECTOR.md).
