# Healthcare Network QoE & Observability Platform

Vendor-agnostic, plug-and-play blueprint for end-to-end **Quality of Experience (QoE)** scoring, **Observe** Terraform Infrastructure-as-Code, **Snowflake** Live vNext analytics & **AI SRE Investigation**, **native in-Snowflake Snowflake-to-Observe Sync (`OBS_SYNC`) publishing**, **multi-vendor telemetry ingestion** (SD-WAN, Wireless, SolarWinds Orion, Syslog, VDI/Citrix, Microsoft Teams, PowerOutage / EcoStruxure UPS), **Azure DevOps (ADO)** & **CTS carrier ticket/email sync**, **ServiceNow ITSM Bridge correlation**, and **Microsoft Teams Alert Dispatcher** alerting — visualized through **Network Operations SiS** and **Executive QoE SiS** Streamlit in Snowflake dashboards.

> [!NOTE]
> All tenant IDs, Customer (`000000000000`), Workspace (`40000001`), Observe dataset/monitor/datastream IDs (`41000001`–`41000005` core, `41000101`–`41000114` expanded), token ID (`ds000000000000000001`), site codes (`MHOSP1`, `MHCLIN2`, `WSMED01`, `HARMED1`, `MHCAMP1`), IP addresses (`10.0.x.x`), Snowflake namespaces (`NETOPS_DB.TELEMETRY_STG`, `NETOPS_DB.OBSERVE_SYNC`), warehouses (`NETOPS_WH_S` / `NETOPS_WH_M`), ServiceNow/ADO/APIM URLs, and Key Vault names in this repository are **sanitized placeholder defaults** ready for plug-and-play deployment.

> [!IMPORTANT]
> **Tune before production:** Every scoring weight, threshold, percentile knot, hysteresis window, rate cap, baseline slot minimum, and alert cooldown in this repository is an **illustrative starter default** — **not** a universal SLA or production recommendation. Calibrate all parameters against your own trailing baseline data and operational false-alarm tolerance before enabling paging or ITSM auto-ticketing.

---

## Pluggable Multi-Vendor Source & Platform Matrix

Observe, Snowflake, Azure, ServiceNow, and Microsoft Teams serve as the **reference implementation** in this repo, but every layer communicates through normalized dataset contracts, OTLP/JSON envelopes, or webhook relays so vendors can be swapped independently:

| Layer | Reference Implementation | Interchangeable Alternatives |
| --- | --- | --- |
| **Observability / Telemetry** | Observe | Datadog, Grafana (Loki / Mimir / Tempo), Splunk, Dynatrace, New Relic, Elastic / OpenSearch |
| **Warehouse / Compute** | Snowflake | Databricks, BigQuery, Microsoft Fabric, Redshift, ClickHouse |
| **SD-WAN** | VMware VeloCloud | Cisco Catalyst SD-WAN (Viptela), Palo Alto Prisma SD-WAN, Fortinet Secure SD-WAN, Aruba EdgeConnect, Juniper Mist / SSR, Cisco Meraki |
| **NMS / Polling / Syslog** | SolarWinds Orion (SWIS), rsyslog | LogicMonitor, PRTG, Zabbix, LibreNMS, NetBox + Telegraf / OTel Collector, syslog-ng |
| **DEX / VDI** | ControlUp, Citrix Analytics | ThousandEyes, Catchpoint, Nexthink, Omnissa Horizon |
| **ITSM** | ServiceNow | Jira Service Management, BMC Helix, Freshservice, Zendesk |
| **Work Tracking / DevOps** | Azure DevOps (ADO), GitHub Issues/Projects | Jira, Linear |
| **CRM / Carrier Ticket Store** | Microsoft Dataverse / Power Platform | Salesforce, Airtable, PostgreSQL / Snowflake table |
| **Identity / Security** | Entra ID | CrowdStrike, Microsoft Defender, Okta, SentinelOne, Cisco Duo |
| **Zero-Trust / IoT / Power** | Schneider EcoStruxure, utility outage APIs | Elisity, Cisco ISE, Forescout, Claroty, Armis, Eaton Brightlayer, Vertiv |
| **ChatOps / Paging** | Microsoft Teams | Slack, PagerDuty, Opsgenie, Webex |
| **Orchestration / Serverless** | Azure Logic Apps + Functions | AWS Step Functions + Lambda, GCP Workflows, n8n, Temporal, Prefect, Airflow |

See [Architecture & Scoring Deep Dive](docs/ARCHITECTURE_AND_SCORING.md#2-pluggable-multi-vendor-source--platform-matrix) and [Observe Dataset Catalog](docs/OBSERVE_DATASET_CATALOG.md#pluggable-multi-vendor-source--platform-matrix) for adapter contract details.

---

## Architecture

```mermaid
flowchart TB
  subgraph SRC["1. Network, Endpoint & External Telemetry (Pluggable)"]
    SDWAN["SD-WAN Edges, Links & Paths<br/>(DS 41000001/02/04/05)"]
    WIFI["Campus Wi-Fi / Wireless Health<br/>(DS 41000003)"]
    SYSLOG["Filtered Network Syslog Forwarders<br/>(syslog-fwd-01..04 -> DS 41000105)"]
    SWIS["NMS / SWIS OTLP Poller<br/>(Logs 41000103 / Metrics 41000104)"]
    EUC["VDI / Citrix Sessions & Attempts<br/>(41000109 / 41000110)"]
    TEAMS["Collaboration Call Records &<br/>DEX Synthetic Scouts"]
    PWR["PowerOutage / MassOutage<br/>(41000108 / 41000112) & Facility UPS"]
    EXT["Carrier Ticket / Email Sync &<br/>Work Tracking (ADO / Jira / GitHub)"]
  end

  subgraph OBS["2. Observability Platform (Reference: Observe in infra/prod)"]
    OPAL["Curated OPAL Datasets &<br/>Site Health 30m (41000111)"]
    MON["Shadow Trend Monitors (41000114)<br/>& Link Bandwidth Monitor (41000113)"]
    ALR["Alarm Events (41000102)<br/>& AI SRE Events (41000101)"]
  end

  subgraph SF["3. Warehouse Analytics, AI & Snowflake-to-Observe Sync (OBS_SYNC)"]
    LIVE["Live vNext Scoring & ML Drift<br/>EWMA+CUSUM, HMM, BOCPD<br/>(db/qoe_live_vnext/)"]
    AI["AI SRE Investigation Engine<br/>(06_qoe_ai_investigation.sql)"]
    OBS_SYNC["Snowflake-to-Observe Sync (OBS_SYNC)<br/>(db/observe_sync/live_sp/ -> DS 41000106/07)"]
  end

  subgraph OPS["4. Operator & Executive Experiences"]
    MC["Network Operations SiS<br/>(apps/netops_console/)"]
    EXEC["Executive QoE SiS<br/>(apps/qoe_sis/)"]
    RELAY["Correlation Relay + Router<br/>(infra/logic-apps/, <LOGIC_APP_HOST>)"]
    SW["Teams Alert Dispatcher<br/>(Glance Cards & Threads)"]
    SNOW["ServiceNow ITSM Bridge<br/>(Incident Create / Resolve / Reply)"]
  end

  SDWAN & WIFI & SYSLOG & SWIS & EUC & TEAMS & PWR --> OPAL
  OPAL --> MON --> ALR
  OPAL -->|"Read-Only Export API"| LIVE
  EXT --> MC
  PWR --> LIVE
  LIVE --> AI
  LIVE --> OBS_SYNC -->|"HTTPS gzip NDJSON (EAI)"| OPAL
  LIVE --> EXEC
  LIVE & AI --> MC
  ALR -->|"5m Pull (api:read)"| RELAY --> SW
  MON -->|"Webhook (observe.monitor.v2/1.1)"| RELAY --> SNOW
  SNOW -.->|"Incident Link Reply"| SW
```

---

## Key Capabilities

1. **Multi-Domain Telemetry & Ingestion (`observe_ingest/`, `infra/`, `docs/`)**
   - **SD-WAN, Wi-Fi, MS Teams & ControlUp:** Fail-closed SHA-256 OPAL manifests, paginated export client, collector silence guard (`QOE_LIVE_FEAT_COLLECTOR_GUARD_5M`), and PII/secret redaction (`observe_ingest.redact`).
   - **Filtered Network Syslog & SolarWinds Orion OTLP:** Drops high-volume DNS/DHCP query-response noise and routine `ACTION=ALLOW` logs (preserving SIEM delivery and `ACTION=DENY` events — tune filter rules and measure reduction in your own traffic), paired with a 5-minute SolarWinds SWIS OTLP poller joining on `node.caption` and `node.ip`. See [`NETWORK_SYSLOG_AND_SOLARWINDS_INGESTION.md`](docs/NETWORK_SYSLOG_AND_SOLARWINDS_INGESTION.md).
   - **VDI/Citrix, PowerOutage, MassOutage & Facility UPS:** Tracks virtual desktop connection attempts/sessions (`41000109`/`41000110`), county/utility grid outages (`41000108`/`41000112`), and facility UPS battery telemetry.

2. **Empirical QoE Scoring, ML Drift & AI SRE Investigation (`db/qoe_live_vnext/`, `db/migrations/`)**
   - **Three-Component Connectivity-Gated QoE (0–10, illustrative starter weights):** Connectivity (e.g., 20%–35%), Network Quality (e.g., 35%–45%), and Wireless Health (e.g., 30%–35%) calibrated via rolling 7-day **QCALIB_V2** empirical quantiles against `NETOPS_DB.TOPOLOGY.FACILITY_MASTER`. Retune weights, knots, and cooldowns against your own baseline data.
   - **Unsupervised ML Anomaly & Drift Detection:** **M1** EWMA + two-sided CUSUM drift monitors, **M2** 3-state Gaussian **HMM** regime classifier, and Bayesian Online Changepoint Detection (Student-t **BOCPD**).
   - **AI SRE Investigation (`db/qoe_live_vnext/06_qoe_ai_investigation.sql`):** Trigger queue, single-entity reservation lock, incident cooldown/state tracker, and structured verdicts (`AI_VERDICT_CLASS`, `AI_CONFIDENCE`, `AI_SUMMARY`) correlating network, wireless, endpoint, and power-outage evidence.

3. **Snowflake-to-Observe Sync (`OBS_SYNC`): Native Connector & External Runner (`db/observe_sync/live_sp/`, `observe_publish/`)**
   - **Config-Driven Native Connector:** `NETOPS_DB.OBSERVE_SYNC.SP_OBS_SYNC_PUBLISH_LIVE` streams `SECURE VIEW`s (`V_OBS_EXPORT_*`) every 5 minutes via `QOE_OBSERVE_OBS_SYNC_EAI` + `OBS_SYNC_OBSERVE_INGEST_TOKEN` (gzipped NDJSON over HTTPS `:443`) to Observe datastream `Snowflake_NetOps_Sync` (`41000106` / dataset `41000107`, token `ds000000000000000001`) with watermark-safe failure handling and `OPS_EMAIL_INT` alerting. See [`OBSERVE_SYNC_LIVE_CONNECTOR.md`](docs/OBSERVE_SYNC_LIVE_CONNECTOR.md).
   - **External Python Publisher:** `observe_publish/` supports transactional chunk ledgers (`OBS_SYNC_CHUNK_LEDGER`), byte/request rate budgets, and automatic bisection on `413`/timeout. See [`OBSERVE_SYNC_DEPLOYMENT.md`](docs/OBSERVE_SYNC_DEPLOYMENT.md).

4. **Network Operations SiS & Executive QoE SiS (`apps/netops_console/`, `apps/qoe_sis/`)**
   - **Network Operations SiS (`apps/netops_console/`):** Operational workbench unifying live QoE health, AI investigation verdicts, **Azure DevOps (ADO)** enriched work-item sync, and **CTS carrier ticket/email sync** (stability tracking & automation views).
   - **Executive QoE SiS (`apps/qoe_sis/`):** Interactive Streamlit in Snowflake + embedded HTML/Canvas executive portal with hospital/campus rollups, carrier heatmaps, and hub path diagnostics.

5. **Unified Alerting: Correlation Relay, Alert Dispatcher Glance Cards & ServiceNow ITSM Bridge (`infra/logic-apps/`, `infra/docs/`, `docs/platform_support/`)**
   - **Unified Site/Link/Tenant Health Model:** `Observe_Platform/Health/Site_30m` (`41000111`), `Link_30m`, and `Tenant_1h` evaluate every source against rolling weekday/weekend UTC-hour p90 baselines (starter defaults; tune per fleet). See [`HEALTH_DATASETS.md`](infra/docs/HEALTH_DATASETS.md).
   - **Correlation Relay & Microsoft Teams Alert Dispatcher:** Pull-based `<RELAY_FUNCTION_APP>` relay reads `Alarm_Events` (`41000102`) every 5 minutes, suppresses duplicate edge-down cards during site outages, rolls up `FLEET` bursts, and posts standardized **glance** Adaptive Cards through `wf-alert-dispatcher` (`<LOGIC_APP_HOST>`) with single-thread `"Still firing"` and `"Resolved"` replies.
   - **ServiceNow ITSM Bridge Pilot:** Dynamic **SD-WAN Link Bandwidth Utilization** (`41000113`) and selected incident trend monitors (`41000114`) route through `wf-observe-monitor-v2-router` -> APIM -> `<RELAY_FUNCTION_APP>` -> ServiceNow ITSM Bridge (`New`/`Resolved`), asynchronously look up the created incident number, and reply in the Teams card thread. See [`ITSM_EVENT_BRIDGE.md`](infra/docs/ITSM_EVENT_BRIDGE.md).

6. **Modular Observe Terraform IaC (`infra/`)**
   - Reusable Terraform modules (`observe_custom_dataset`, `observe_datastream_freshness_baselines`, `observe_qoe_object_access`, `observe_rbac_team`, `observe_team_service_account`), team modules (`controlup`, `ms_teams`, `sdwan`, `sdwan_qoe`, `snowflake_publish`, `wireless`), and standalone platform alert templates under `infra/examples/platform_alerts/`.

---

## Quickstart

### 1. Local Development & Verification

Requires **Python 3.10+** and [`uv`](https://docs.astral.sh/uv/) (plus Terraform `>= 1.9.0` for HCL checks):

```bash
cp .env.example .env

# Run Ruff lint checks
uv run --extra dev ruff check .

# Run full pytest suite with coverage gate
uv run --extra dev pytest

# Check Terraform HCL formatting
terraform fmt -recursive -check infra
```

### 2. Deploy Observe Infrastructure (`infra/prod/`)

1. Configure Azure Key Vault / OIDC variables or copy `infra/prod/terraform.tfvars.example` to `infra/prod/terraform.tfvars`.
2. Set `observe_customer_id` (`000000000000`), `controlup_prod_token_id`, and `ms_teams_prod_token_id` (non-secret `ds...` token IDs).
3. Run:

```bash
cd infra/prod
terraform init
terraform plan
terraform apply
```

### 3. Deploy Snowflake Live vNext, AI SRE & Snowflake-to-Observe Sync (`OBS_SYNC`) (`db/`)

1. Bootstrap External Access Integration & Secret via `db/bootstrap/observe_schema_bootstrap.sql`.
2. Follow [`db/qoe_live_vnext/00_DEPLOY_GUIDE.md`](db/qoe_live_vnext/00_DEPLOY_GUIDE.md) to deploy feature tables, `NETOPS_DB.TOPOLOGY.FACILITY_MASTER`, `QOE_PLATFORM_CONFIG`, stored procedures (`02_sp_qoe_acq_5m.sql`, `03_sp_qoe_score_and_calib.sql`), Task DAG (`04_tasks_dag.sql`), lifecycle (`05_lifecycle_and_baseline.sql`), AI Investigation (`06_qoe_ai_investigation.sql`), and PowerOutage ingest (`07_power_outage_location_ingest_prep.sql`).
3. Deploy the native Snowflake-to-Observe Sync (`OBS_SYNC`) connector (`db/observe_sync/live_sp/`) following [`docs/OBSERVE_SYNC_LIVE_CONNECTOR.md`](docs/OBSERVE_SYNC_LIVE_CONNECTOR.md).

### 4. Deploy Streamlit in Snowflake Apps (`apps/`)

- **Executive QoE SiS:** Run `apps/qoe_sis/deploy_qoe_sis.sql`.
- **Network Operations SiS:** Run `apps/netops_console/deploy_netops_console.sql` after applying ADO and CTS sync SQL/scripts under `apps/netops_console/`.

---

## Repository Layout

| Directory | Purpose |
| --- | --- |
| `observe_ingest/` | Deterministic OPAL route/feature manifests, paginated export client, Snowpark writers, redaction |
| `observe_publish/` | External Snowflake-to-Observe Sync (`OBS_SYNC`) transactional publisher (`observe_publish.runner`), chunk ledger |
| `notebooks/` | Snowflake Notebook orchestrator (`observe_ingest.py`) & verified stage deployer |
| `apps/qoe_sis/` | Executive QoE Streamlit in Snowflake dashboard (`live_data.py`, `streamlit_app.py`, `qoe_exec.html`) |
| `apps/netops_console/` | Operational Network Operations SiS app, ADO enrichment sync, CTS carrier ticket/email sync |
| `db/qoe_live_vnext/` | Live vNext DDL, scoring/ML drift SPs, Task DAG, lifecycle, AI SRE Investigation, PowerOutage ingest |
| `db/observe_sync/`, `db/bootstrap/` | Native in-Snowflake `OBS_SYNC` connector (`live_sp/`), ledger migrations, least-privilege grants |
| `db/migrations/` | Schemachange DDL/SQL migrations (`V1.*`) & QoE v2 composable SQL components (`R__QOE_V2_*`) |
| `infra/modules/`, `infra/prod/`, `infra/examples/platform_alerts/` | Reusable Observe Terraform modules, multi-domain production IaC, and standalone platform alert templates |
| `infra/logic-apps/` | Logic Apps Alert Dispatcher, Monitor V2 router, freshness/watchdog relays, ADO card/request sync |
| `docs/`, `infra/docs/` | Architecture guides, dataset catalog, syslog/SWIS runbook, alert cards, ITSM Bridge & relay docs |
| `tests/` | Unit, SQL contract, OPAL, Terraform config, Logic Apps, and SiS dashboard tests |

---

## Documentation Index

### Architecture & Ingestion
- [Architecture & Scoring Deep Dive](docs/ARCHITECTURE_AND_SCORING.md)
- [Observe Dataset Catalog (`41000001`–`41000025`, `41000101`–`41000114`)](docs/OBSERVE_DATASET_CATALOG.md)
- [Network Syslog & SolarWinds Orion SWIS Ingestion](docs/NETWORK_SYSLOG_AND_SOLARWINDS_INGESTION.md)
- [Live Feature Ingestion](docs/LIVE_FEATURE_INGESTION.md)
- [Live Notebook Ingestion](docs/LIVE_NOTEBOOK_INGESTION.md)
- [QoE v2 Snowflake Design](docs/QOE_V2_SNOWFLAKE_DESIGN.md)
- [QoE Live vNext Deployment Guide](db/qoe_live_vnext/00_DEPLOY_GUIDE.md)
- [SD-WAN Dynamic Threshold Decision](docs/SDWAN_DYNAMIC_THRESHOLD_DECISION.md)

### Snowflake-to-Observe Sync (`OBS_SYNC`)
- [Native In-Snowflake `OBS_SYNC` Live Connector](docs/OBSERVE_SYNC_LIVE_CONNECTOR.md)
- [`OBS_SYNC` External Runner Deployment Guide](docs/OBSERVE_SYNC_DEPLOYMENT.md)
- [`OBS_SYNC` QoE v2 Routes](infra/docs/OBS_SYNC_QOE_ROUTES.md)

### Health Models, Alerting & ServiceNow ITSM Bridge
- [Site & Link Health Datasets (`Site_30m`, `Link_30m`, `Tenant_1h`)](infra/docs/HEALTH_DATASETS.md)
- [SD-WAN Link Bandwidth Utilization](infra/docs/SDWAN_LINK_BANDWIDTH.md)
- [ServiceNow ITSM Bridge Pilot (SD-WAN Non-Prod)](infra/docs/ITSM_EVENT_BRIDGE.md)
- [Alert Correlation Relay](infra/docs/ALERT_CORRELATION_RELAY.md)
- [Alert Audience, Alert Dispatcher Routing & Glance Cards](docs/platform_support/ALERT_AUDIENCE_AND_CARDS.md)
- [Shadow Monitors Inventory](docs/platform_support/SHADOW_MONITORS.md)
- [Monitoring Guide for Network Operations](docs/platform_support/MONITORING_FOR_NETOPS.md)

## License

Released under the [MIT License](LICENSE).
