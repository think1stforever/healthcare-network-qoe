# Observe Dataset & Datastream Catalog

This catalog documents the **Terraform-managed Observe datastreams, core reference inputs, curated OPAL datasets, and SF2O export datasets** included in `infra/prod/`.

> [!NOTE]
> Numeric IDs `41000001`–`41000099` are deterministic synthetic placeholders mapped across configs, OPAL pipelines, Snowflake DDL, and unit tests. Override Terraform dataset/datastream inputs via `infra/prod/terraform.tfvars` (`controlup_datastream_id`, `velocloud_raw_dataset_oid`, `sdwan_syslogs_dataset_oid`, `sdwan_prometheus_dataset_oid`, `qoe_link_thresholds_dataset_oid`, `qoe_path_thresholds_dataset_oid`, `wireless_raw_dataset_oid`) and update `QOE_PLATFORM_CONFIG` after provisioning.

---

## 1. Core Telemetry & Reference Datasets

| Synthetic ID | Canonical Name | Kind | Team | Purpose |
|---|---|---|---|---|
| `41000001` | `SDWAN/Prometheus Metrics` | Event | `sdwan` | Raw VeloCloud SD-WAN SNMP/Prometheus telemetry (`vceLink*`, `vcePath*`) |
| `41000002` | `SDWAN/SDWAN Edge Devices` | Resource | `sdwan` | SD-WAN Edge registry (`logicalId`, `Name`, `siteCode`, `edgeState`, `links_json`) |
| `41000003` | `Wireless/site_health_5m_curated` | Event | `wireless` | Parsed Catalyst Center wireless site health, AP health, and client counts |
| `41000004` | `SDWAN/QoE/VeloLinkScore` | Event | `sdwan_qoe` | Vendor per-link QoE metrics & health scores |
| `41000005` | `SDWAN/QoE/VeloPathScore` | Event | `sdwan_qoe` | Vendor hub cluster path QoE latency/score metrics |
| `41000006` | `SDWAN/SDWAN Sites` | Resource | `sdwan` | Facility network CIDRs (`site_networks`), `site_code`, `region`, `campus_code` |
| `41000016` | `SDWAN/Prometheus Metadata` | Event | `sdwan` | Prometheus metric metadata (`metric_type`, `metric_unit`, `metric_description`) |
| `41000024` | `Wireless Raw Stream` | Event | `wireless` | Raw Catalyst wireless poll datastream input (`FIELDS.records[]`) |
| `41000025` | `SDWAN/All Syslog Logs` | Event | `sdwan` | Raw network syslog feed feeding DNS/Edge/Infoblox curated datasets |

---

## 2. SD-WAN & QoE Curated Datasets (`infra/prod/teams/sdwan_qoe/`)

| Synthetic ID | Resource / Dataset Name | Kind | Purpose |
|---|---|---|---|
| `41000007` | `SDWAN/QoE_Scores` (Link Thresholds) | Table | Reference table mapping link metrics to `Voice`/`Video`/`Transactional` Fair/Critical cutoffs |
| `41000008` | `SDWAN/QoE_Path_Thresholds` | Table | Reference table mapping path metrics to threshold cutoffs |
| `41000009` | `SDWAN/QoE/Edge_Heartbeat_5m` | Interval | 5-minute edge heartbeat telemetry transform |
| `41000010` | `SDWAN/QoE/Edge_QoE_Score` | Event | Legacy/DEV edge quality score transform |
| `41000011` | `SDWAN/QoE/Link_Metrics` | Event | Shared SD-WAN link metric projection (`vceLink*`) |
| `41000012` | `SDWAN/QoE/Link_Score/Prod` & `/Dev` | Event | Graded link QoE scores (`VoiceScore`, `VideoScore`, `TransactionalScore`) |
| `41000013` | `SDWAN/QoE/Edge_Registry` | Resource | Normalized active SD-WAN edge inventory projection |
| `41000014` | `SDWAN/QoE/Path_Metrics` | Interval | Shared SD-WAN path latency/jitter/loss projection |
| `41000015` | `SDWAN/QoE/Path_Score/Prod` & `/Dev` | Event | Graded path QoE scores across peer hubs |

---

## 3. Clinical Digital Experience (`infra/prod/teams/controlup/`)

Scopes strictly to `DATASTREAM_TOKEN_ID = "${var.prod_token_id}"` and deduplicates at-least-once deliveries per `test_id`.

| Synthetic ID | Dataset Name | Kind | Key / Grain | Notes |
|---|---|---|---|---|
| `41000022` | `ControlUp` (Raw Datastream) | Event | Stream | Raw datastream input (`record_type` discriminator; parameterized via `var.controlup_datastream_id`) |
| `41000018` | `ControlUp/Static/Scout_Site` | Resource | `site_code` | Parses facility/datacenter/cloud execution locations from Hive names |
| `41000019` | `ControlUp/Static/Hive` | Resource | `hive_type`, `hive_id` | Custom and Cloud execution hives linked to `facility_name` & `site_code` |
| `41000020` | `ControlUp/Static/Scout` | Resource | `scout_id` | Clinical synthetic probe definitions (`Net_HTTP`, `Citrix_*`, `Web_Transactions`, etc.) |
| `41000021` | `ControlUp/Test/<SubType>` (×12) | Event | `test_id` | Deduplicated test metrics across 12 clinical/EHR/Citrix/network subtypes |
| — | `ControlUp/Alert` | Event | Unkeyed | Raw alert state transitions preserving `state_count` |

---

## 4. Microsoft Teams Call Records (`infra/prod/teams/ms_teams/`)

Correlates `caller_site_coded` and `callee_site_coded` against `SDWAN/SDWAN Sites` CIDRs (`call_records_network_classification.csv`) and grades audio quality (`Excellent`..`Critical`) using `call_records_qoe_thresholds.csv`.

| Synthetic ID | Dataset Name | Kind | Purpose |
|---|---|---|---|
| `41000023` | `MS_Teams/Call_Records` | Interval | Deduplicated 30m call-quality rollup with Wi-Fi RSSI, jitter, packet loss, and site correlation tags |
| — | `MS_Teams/Site_Quality_30m` | Interval | Site-aggregated call volume, poor-call share, and network-event attribution |

---

## 5. Snowflake -> Observe (SF2O) Export Datasets (`infra/prod/teams/snowflake_publish/` & `sdwan_qoe/`)

Created when `var.sf2o_qoe_v2_routes_enabled = true` and `var.sf2o_observe_dev_token_id` is supplied:

| Route Key | Snowflake Source View | Target Observe Dataset |
|---|---|---|
| `site_qoe` | `HEALTH_OPS_DB.STG_OBSERVE.V_SF2O_SITE_QOE` | `SDWAN/QoE/V2_Site_Score/Dev` |
| `component_score` | `HEALTH_OPS_DB.STG_OBSERVE.V_SF2O_COMPONENT_SCORE` | `SDWAN/QoE/V2_Component_Score/Dev` |
| `edge_score` | `HEALTH_OPS_DB.STG_OBSERVE.V_SF2O_EDGE_SCORE` | `SDWAN/QoE/V2_Edge_Score/Dev` |
| `path_score` | `HEALTH_OPS_DB.STG_OBSERVE.V_SF2O_PATH_SCORE` | `SDWAN/QoE/V2_Path_Score/Dev` |

Datastream name: `Snowflake_QoE_Publish` (`infra/prod/teams/snowflake_publish/datastreams.tf`).
