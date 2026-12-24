# Observe Dataset & Datastream Catalog

This catalog documents the **Terraform-managed Observe datastreams, core reference inputs, curated OPAL datasets, and Snowflake-to-Observe Sync (`OBS_SYNC`) export datasets** included in `infra/prod/`.

> [!NOTE]
> Numeric IDs `41000001`–`41000099` (core Terraform/QoE catalog) and `41000101`–`41000114` (disjoint expanded platform catalog) are deterministic synthetic placeholders mapped across configs, OPAL pipelines, Snowflake DDL, and unit tests. Customer ID is `000000000000`, Workspace ID is `40000001`, and non-secret datastream token ID is `ds000000000000000001`. Override Terraform dataset/datastream inputs via `infra/prod/terraform.tfvars` (`controlup_datastream_id`, `velocloud_raw_dataset_oid`, `sdwan_syslogs_dataset_oid`, `sdwan_prometheus_dataset_oid`, `qoe_link_thresholds_dataset_oid`, `qoe_path_thresholds_dataset_oid`, `wireless_raw_dataset_oid`) and update `QOE_PLATFORM_CONFIG` after provisioning.

---

## Pluggable Multi-Vendor Source & Platform Matrix

Although this catalog maps the **Observe + Snowflake** reference deployment, every dataset family represents a vendor-neutral schema that can be populated by interchangeable tools:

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

---

## 0. Canonical Expanded Platform IDs (`41000101`–`41000114`)

These disjoint placeholder IDs are reserved canonically across the expanded observability, correlation relay, ServiceNow ITSM Bridge pilot, Network Operations, and native Snowflake-to-Observe Sync (`OBS_SYNC`) pipelines (no collision with Sections 1–4):

| Synthetic ID | Canonical Name / Resource | Kind | Integration / Doc |
| --- | --- | --- | --- |
| `41000101` | `AI SRE Events` | Event | Observe AI SRE investigation traces ([`ALERT_CORRELATION_RELAY.md`](../infra/docs/ALERT_CORRELATION_RELAY.md)) |
| `41000102` | `Observe_Platform/Trend/Alarm_Events` | Event | Platform shadow monitor alarms polled by Correlation Relay ([`ALERT_CORRELATION_RELAY.md`](../infra/docs/ALERT_CORRELATION_RELAY.md)) |
| `41000103` | `Host Explorer/OpenTelemetry Logs` | Event | SolarWinds Orion SWIS OTLP logs ([`NETWORK_SYSLOG_AND_SOLARWINDS_INGESTION.md`](./NETWORK_SYSLOG_AND_SOLARWINDS_INGESTION.md)) |
| `41000104` | `Metrics/OpenTelemetry` | Metric | SolarWinds Orion SWIS OTLP gauges ([`NETWORK_SYSLOG_AND_SOLARWINDS_INGESTION.md`](./NETWORK_SYSLOG_AND_SOLARWINDS_INGESTION.md)) |
| `41000105` | `Syslog/All_Logs` | Event | Filtered network syslogs from forwarder VMs ([`NETWORK_SYSLOG_AND_SOLARWINDS_INGESTION.md`](./NETWORK_SYSLOG_AND_SOLARWINDS_INGESTION.md)) |
| `41000106` | `Snowflake_NetOps_Sync` (Datastream) | Datastream | Native in-Snowflake `OBS_SYNC` HTTP ingest (`ds000000000000000001`, [`OBSERVE_SYNC_LIVE_CONNECTOR.md`](./OBSERVE_SYNC_LIVE_CONNECTOR.md)) |
| `41000107` | `Snowflake_NetOps_Sync` (Backing Dataset) | Event | Landed `OBS_SYNC` NDJSON events under `FIELDS.*` ([`OBSERVE_SYNC_LIVE_CONNECTOR.md`](./OBSERVE_SYNC_LIVE_CONNECTOR.md)) |
| `41000108` | `PowerOutage` Dataset | Event | Regional county/utility power-outage snapshots (`db/qoe_live_vnext/07_power_outage_location_ingest_prep.sql`) |
| `41000109` | `Observe_Platform/Trend/Citrix_Sessions_5m` | Event | Connected Citrix/VDI sessions (`count_low` trend, [`HEALTH_DATASETS.md`](../infra/docs/HEALTH_DATASETS.md)) |
| `41000110` | `Observe_Platform/Trend/Citrix_Attempts_5m` | Event | Citrix/VDI connection attempts & failures ([`HEALTH_DATASETS.md`](../infra/docs/HEALTH_DATASETS.md)) |
| `41000111` | `Observe_Platform/Health/Site_30m` | Interval | Unified site/link/tenant health state model ([`HEALTH_DATASETS.md`](../infra/docs/HEALTH_DATASETS.md)) |
| `41000112` | `MassOutage` Datastream | Datastream | County, utility, state-summary, and change-event outage feed |
| `41000113` | `Platform/SD-WAN Link Bandwidth Utilization` | Monitor | Dynamic 30m circuit saturation monitor ([`SDWAN_LINK_BANDWIDTH.md`](../infra/docs/SDWAN_LINK_BANDWIDTH.md)) |
| `41000114` | `Platform/SD-WAN Trend Monitor` | Monitor | SD-WAN / ControlUp / Teams shadow trend monitors ([`SHADOW_MONITORS.md`](./platform_support/SHADOW_MONITORS.md)) |

> [!IMPORTANT]
> Earlier standalone QoE v2 design docs (`LIVE_NOTEBOOK_INGESTION.md`, `QOE_V2_SNOWFLAKE_DESIGN.md`, `SDWAN_DYNAMIC_THRESHOLD_DECISION.md`) retain legacy placeholder examples reusing numbers in `41000010`–`41000025` for curated SD-WAN QoE, ControlUp, and MS Teams tables. When provisioning a single Observe workspace, override all IDs with your tenant's Terraform outputs in `infra/prod/terraform.tfvars` and `QOE_PLATFORM_CONFIG`.

---

## 1. Core Telemetry & Reference Datasets

| Synthetic ID | Canonical Name | Kind | Team | Purpose |
| --- | --- | --- | --- | --- |
| `41000001` | `SDWAN/Prometheus Metrics` | Event | `sdwan` | Raw SD-WAN SNMP/Prometheus telemetry (reference: VeloCloud `vceLink*`, `vcePath*`) |
| `41000002` | `SDWAN/SDWAN Edge Devices` | Resource | `sdwan` | SD-WAN Edge registry (`logicalId`, `Name`, `siteCode`, `edgeState`, `links_json`) |
| `41000003` | `Wireless/site_health_5m_curated` | Event | `wireless` | Parsed wireless controller site health, AP health, and client counts |
| `41000004` | `SDWAN/QoE/VeloLinkScore` | Event | `sdwan_qoe` | Optional vendor per-link QoE metrics & health scores |
| `41000005` | `SDWAN/QoE/VeloPathScore` | Event | `sdwan_qoe` | Optional vendor hub cluster path QoE latency/score metrics |
| `41000006` | `SDWAN/SDWAN Sites` | Resource | `sdwan` | Facility network CIDRs (`site_networks`), `site_code`, `region`, `campus_code` |
| `41000016` | `SDWAN/Prometheus Metadata` | Event | `sdwan` | Prometheus metric metadata (`metric_type`, `metric_unit`, `metric_description`) |
| `41000024` | `Wireless Raw Stream` | Event | `wireless` | Raw wireless poll datastream input (`FIELDS.records[]`) |
| `41000025` | `SDWAN/All Syslog Logs` | Event | `sdwan` | Raw network syslog feed feeding DNS/Edge/IPAM curated datasets |

---

## 2. SD-WAN & QoE Curated Datasets (`infra/prod/teams/sdwan_qoe/`)

| Synthetic ID | Resource / Dataset Name | Kind | Purpose |
| --- | --- | --- | --- |
| `41000007` | `SDWAN/QoE_Scores` (Link Thresholds) | Table | Reference table mapping link metrics to `Voice`/`Video`/`Transactional` Fair/Critical starter cutoffs |
| `41000008` | `SDWAN/QoE_Path_Thresholds` | Table | Reference table mapping path metrics to threshold starter cutoffs |
| `41000009` | `SDWAN/QoE/Edge_Heartbeat_5m` | Interval | 5-minute edge heartbeat telemetry transform |
| `41000010` | `SDWAN/QoE/Edge_QoE_Score` | Event | Legacy/DEV edge quality score transform |
| `41000011` | `SDWAN/QoE/Link_Metrics` | Event | Shared SD-WAN link metric projection |
| `41000012` | `SDWAN/QoE/Link_Score/Prod` & `/Dev` | Event | Graded link QoE scores (`VoiceScore`, `VideoScore`, `TransactionalScore`) |
| `41000013` | `SDWAN/QoE/Edge_Registry` | Resource | Normalized active SD-WAN edge inventory projection |
| `41000014` | `SDWAN/QoE/Path_Metrics` | Interval | Shared SD-WAN path latency/jitter/loss projection |
| `41000015` | `SDWAN/QoE/Path_Score/Prod` & `/Dev` | Event | Graded path QoE scores across peer hubs |

---

## 3. Digital Experience (`infra/prod/teams/controlup/`)

Scopes strictly to `DATASTREAM_TOKEN_ID = "${var.prod_token_id}"` and deduplicates at-least-once deliveries per `test_id`. Replace with equivalent probe schemas if using ThousandEyes, Catchpoint, or Nexthink.

| Synthetic ID | Dataset Name | Kind | Key / Grain | Notes |
| --- | --- | --- | --- | --- |
| `41000022` | `ControlUp` (Raw Datastream) | Event | Stream | Raw datastream input (`record_type` discriminator; parameterized via `var.controlup_datastream_id`) |
| `41000018` | `ControlUp/Static/Scout_Site` | Resource | `site_code` | Parses facility/datacenter/cloud execution locations from Hive names |
| `41000019` | `ControlUp/Static/Hive` | Resource | `hive_type`, `hive_id` | Custom and Cloud execution hives linked to `facility_name` & `site_code` |
| `41000020` | `ControlUp/Static/Scout` | Resource | `scout_id` | Synthetic probe definitions (`Net_HTTP`, `Citrix_*`, `Web_Transactions`, etc.) |
| `41000021` | `ControlUp/Test/<SubType>` (×12) | Event | `test_id` | Deduplicated test metrics across 12 application/VDI/network subtypes |
| — | `ControlUp/Alert` | Event | Unkeyed | Raw alert state transitions preserving `state_count` |

---

## 4. Collaboration Call Records (`infra/prod/teams/ms_teams/`)

Correlates `caller_site_coded` and `callee_site_coded` against `SDWAN/SDWAN Sites` CIDRs (`call_records_network_classification.csv`) and grades audio quality (`Excellent`..`Critical`) using `call_records_qoe_thresholds.csv`. Reference implementation targets Microsoft Teams; adapt the CIDR lookup and QoE bands for Webex or Zoom call-quality exports.

| Synthetic ID | Dataset Name | Kind | Purpose |
| --- | --- | --- | --- |
| `41000023` | `MS_Teams/Call_Records` | Interval | Deduplicated 30m call-quality rollup with Wi-Fi RSSI, jitter, packet loss, and site correlation tags |
| — | `MS_Teams/Site_Quality_30m` | Interval | Site-aggregated call volume, poor-call share, and network-event attribution |

---

## 5. Snowflake-to-Observe Sync (`OBS_SYNC`) Export Datasets (`infra/prod/teams/snowflake_publish/` & `sdwan_qoe/`)

Created when `var.obs_sync_qoe_v2_routes_enabled = true` and `var.obs_sync_observe_dev_token_id` is supplied:

| Route Key | Snowflake Source View | Target Observe Dataset |
| --- | --- | --- |
| `site_qoe` | `NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_SITE_QOE` | `SDWAN/QoE/V2_Site_Score/Dev` |
| `component_score` | `NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_COMPONENT_SCORE` | `SDWAN/QoE/V2_Component_Score/Dev` |
| `edge_score` | `NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_EDGE_SCORE` | `SDWAN/QoE/V2_Edge_Score/Dev` |
| `path_score` | `NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_PATH_SCORE` | `SDWAN/QoE/V2_Path_Score/Dev` |

Datastream name: `Snowflake_QoE_Publish` (`infra/prod/teams/snowflake_publish/datastreams.tf`).
