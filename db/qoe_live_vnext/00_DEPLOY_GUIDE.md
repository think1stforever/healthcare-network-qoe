# Healthcare Network QoE Live vNext — Plug-and-Play Deployment Guide

**Target:** `NETOPS_DB.TELEMETRY_STG` | **Topology Schema:** `NETOPS_DB.TOPOLOGY.FACILITY_MASTER` | **Role:** `NETOPS_ENG_ROLE` | **Warehouses:** `NETOPS_WH_S` (acquisition/UI/repair/AI triage), `NETOPS_WH_M` (scoring/models/lifecycle)

## Prerequisites

1. **Observe Tenant & Datasets:** Deploy the Terraform resources under `infra/prod/` (or map your existing Observe dataset IDs):
   - `DS_SDWAN_PROMETHEUS` (`41000001` default placeholder): Raw SD-WAN Prometheus metrics
   - `DS_SDWAN_EDGES` (`41000002` default placeholder): SD-WAN Edge registry / inventory
   - `DS_WIRELESS_HEALTH` (`41000003` default placeholder): Wireless site health telemetry
   - `DS_VELO_LINK_SCORE` (`41000004` default placeholder): SD-WAN vendor link score metrics (optional/supplemental)
   - `DS_VELO_PATH_SCORE` (`41000005` default placeholder): SD-WAN hub path score metrics (optional/supplemental)
   - `DS_AI_SRE_EVENTS` (`41000101` default placeholder): Automated AI SRE investigation/chat events (optional)
   - `DS_MONITOR_ALARMS` (`41000102` default placeholder): Observe monitor alarms linked to AI SRE triage (optional)
   - `DS_SOLARWINDS_LOGS` (`41000103` default placeholder): Network polling node inventory and event logs (optional)
   - `DS_SOLARWINDS_METRICS` (`41000104` default placeholder): Network polling node/interface 5m metrics (optional)
   - `DS_SYSLOG_ALL_LOGS` (`41000105` default placeholder): Aggregated syslog site events (optional)
   - `DS_OBS_SYNC_DATASTREAM` (`41000106` default placeholder): OBS_SYNC ingest datastream ID (optional)
   - `DS_OBS_SYNC_DATASET` (`41000107` default placeholder): OBS_SYNC backing dataset ID (optional)
   - `DS_POWER_OUTAGE` (`41000108` default placeholder): Location-scoped utility power outage dataset (optional)
   - `DS_CITRIX_SESSIONS_5M` (`41000109` default placeholder): VDI session telemetry (optional)
   - `DS_CITRIX_ATTEMPTS_5M` (`41000110` default placeholder): VDI connection attempt telemetry (optional)
   - `DS_SITE_HEALTH_30M` (`41000111` default placeholder): 30-minute site health rule rollup dataset (optional)
   - `DS_MASS_OUTAGE` (`41000112` default placeholder): Mass outage correlation dataset (optional)
2. **Snowflake Compute & External Access Integration:**
   - Provision `NETOPS_WH_S` (small warehouse used for API ingestion, 15m dimension refreshes, hourly repair, AI triage, and the Streamlit app) and `NETOPS_WH_M` (medium warehouse used for 5-minute feature materialization/scoring, 15-minute async trend/changepoint models, and daily lifecycle rollup).
   - Create the Network Rule, API Secret (`NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET`), and External Access Integration (`QOE_OBSERVE_EAI`) from `db/bootstrap/observe_schema_bootstrap.sql`.

## Step 1 — Deploy Live Feature DDL, vNext Tables, Topology Schema & Platform Config

1. Execute `db/ddl/qoe_live_features.sql` first to create the live raw feature tables consumed by the scoring views and executive dashboard (`QOE_LIVE_FEAT_SDWAN_EDGE_QUALITY_5M` including `TOTAL_PKTS_SUM` and `LOSS_PCT`, `QOE_LIVE_FEAT_SDWAN_LINK_5M`, `QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M`, `QOE_LIVE_FEAT_WIRELESS_SITE_5M`).
2. Execute `db/qoe_live_vnext/01_ddl_tables.sql` next. This creates:
   - `NETOPS_DB.TOPOLOGY.FACILITY_MASTER` (authoritative facility metadata including optional location/tier columns `TIER`, `REGION_NAME`, `DIVISION_NAME`, `COUNTRY`, `STATE`, `COUNTY`, `CITY`, `ZIP_CODE`, `LATITUDE`, `LONGITUDE`, `UPDATED_AT`, `PUBLISHED_AT`)
   - `NETOPS_DB.TELEMETRY_STG.QOE_PLATFORM_CONFIG` (runtime tenant/dataset ID table seeded with safe `410000xx` / `410001xx` placeholder defaults)
   - All control, raw (SD-WAN, wireless, network polling, syslog, AI SRE events, VDI sessions/attempts, 30m site health), circuit exclusion, vNext feature, QCALIB_V2 calibration, ML signal, and executive dashboard frame tables.

## Step 2 — Configure Observe Customer & Dataset IDs in `QOE_PLATFORM_CONFIG`

Update `QOE_PLATFORM_CONFIG` with your live Observe Customer ID and dataset IDs before running acquisition:

```sql
USE ROLE NETOPS_ENG_ROLE;
USE DATABASE NETOPS_DB;
USE SCHEMA TELEMETRY_STG;

MERGE INTO QOE_PLATFORM_CONFIG tgt
USING (
    SELECT 'OBSERVE_CUSTOMER_ID'     AS CONFIG_KEY, '<YOUR_OBSERVE_CUSTOMER_ID>' AS CONFIG_VALUE UNION ALL
    SELECT 'DS_SDWAN_PROMETHEUS',                    '<YOUR_PROMETHEUS_DS_ID>'            UNION ALL
    SELECT 'DS_SDWAN_EDGES',                         '<YOUR_EDGES_DS_ID>'                 UNION ALL
    SELECT 'DS_WIRELESS_HEALTH',                     '<YOUR_WIRELESS_DS_ID>'              UNION ALL
    SELECT 'DS_VELO_LINK_SCORE',                     '<YOUR_VELO_LINK_DS_ID>'             UNION ALL
    SELECT 'DS_VELO_PATH_SCORE',                     '<YOUR_VELO_PATH_DS_ID>'             UNION ALL
    SELECT 'DS_AI_SRE_EVENTS',                       '<YOUR_AI_SRE_EVENTS_DS_ID>'         UNION ALL
    SELECT 'DS_MONITOR_ALARMS',                      '<YOUR_MONITOR_ALARMS_DS_ID>'        UNION ALL
    SELECT 'DS_SOLARWINDS_LOGS',                     '<YOUR_SW_LOGS_DS_ID>'               UNION ALL
    SELECT 'DS_SOLARWINDS_METRICS',                  '<YOUR_SW_METRICS_DS_ID>'            UNION ALL
    SELECT 'DS_SYSLOG_ALL_LOGS',                     '<YOUR_SYSLOG_DS_ID>'                UNION ALL
    SELECT 'DS_OBS_SYNC_DATASTREAM',                     '<YOUR_OBS_SYNC_DATASTREAM_ID>'          UNION ALL
    SELECT 'DS_OBS_SYNC_DATASET',                        '<YOUR_OBS_SYNC_DATASET_ID>'             UNION ALL
    SELECT 'DS_POWER_OUTAGE',                        '<YOUR_POWER_OUTAGE_DS_ID>'          UNION ALL
    SELECT 'DS_CITRIX_SESSIONS_5M',                  '<YOUR_CITRIX_SESSIONS_DS_ID>'       UNION ALL
    SELECT 'DS_CITRIX_ATTEMPTS_5M',                  '<YOUR_CITRIX_ATTEMPTS_DS_ID>'       UNION ALL
    SELECT 'DS_SITE_HEALTH_30M',                     '<YOUR_SITE_HEALTH_30M_DS_ID>'       UNION ALL
    SELECT 'DS_MASS_OUTAGE',                         '<YOUR_MASS_OUTAGE_DS_ID>'           UNION ALL
    SELECT 'ENTERPRISE_SITE_DEFAULT',                'Enterprise'
) src ON tgt.CONFIG_KEY = src.CONFIG_KEY
WHEN MATCHED THEN UPDATE SET tgt.CONFIG_VALUE = src.CONFIG_VALUE, tgt.UPDATED_AT_UTC = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (CONFIG_KEY, CONFIG_VALUE) VALUES (src.CONFIG_KEY, src.CONFIG_VALUE);
```

## Step 3 — Seed Sample Healthcare Facilities (`NETOPS_DB.TOPOLOGY.FACILITY_MASTER`)

If you do not yet have an upstream CMDB/Geohub feed replicating into `NETOPS_DB.TOPOLOGY.FACILITY_MASTER`, seed representative hospital and clinic sites to validate end-to-end scoring:

```sql
MERGE INTO NETOPS_DB.TOPOLOGY.FACILITY_MASTER tgt
USING (
    SELECT 'CAHOSP1' AS SITE_CODE, 'SITE-001' AS SITE_ID, 'CAHOSP1' AS CAMPUS_CODE,
           'Regional Medical Center A' AS SITE_NAME, 'Active' AS SITE_STATUS,
           'Open' AS OPERATIONAL_STATUS, 'Campus Home' AS SITE_TYPE,
           PARSE_JSON('[]') AS SITE_PREVIOUS_CODES_PAYLOAD, FALSE AS SITE_IS_DELETED
    UNION ALL
    SELECT 'CACLIN2', 'SITE-002', 'CAHOSP1', 'Outpatient Clinic B',
           'Active', 'Open', 'Campus Satellite', PARSE_JSON('[]'), FALSE
    UNION ALL
    SELECT 'MEMED01', 'SITE-003', NULL, 'Medical Center C',
           'Active', 'Open', 'Standalone', PARSE_JSON('[]'), FALSE
    UNION ALL
    SELECT 'HARMED1', 'SITE-004', 'HARMED1', 'Regional Hospital D',
           'Active', 'Open', 'Campus Home', PARSE_JSON('[]'), FALSE
    UNION ALL
    SELECT 'WSCAMP1', 'SITE-005', 'WSCAMP1', 'West Campus Hospital E',
           'Active', 'Open', 'Campus Home', PARSE_JSON('["WSCLIN8"]'), FALSE
) src ON tgt.SITE_CODE = src.SITE_CODE
WHEN NOT MATCHED THEN INSERT (
    SITE_CODE, SITE_ID, CAMPUS_CODE, SITE_NAME, SITE_STATUS, OPERATIONAL_STATUS,
    SITE_TYPE, SITE_PREVIOUS_CODES_PAYLOAD, SITE_IS_DELETED, MASTER_LOADED_AT
) VALUES (
    src.SITE_CODE, src.SITE_ID, src.CAMPUS_CODE, src.SITE_NAME, src.SITE_STATUS,
    src.OPERATIONAL_STATUS, src.SITE_TYPE, src.SITE_PREVIOUS_CODES_PAYLOAD,
    src.SITE_IS_DELETED, CURRENT_TIMESTAMP()
);
```

## Step 4 — Deploy Procedures & Run Initial Backfill / Calibration

1. Execute `02_sp_qoe_acq_5m.sql` (acquisition SPs reading `QOE_PLATFORM_CONFIG` at runtime, including `SP_QOE_REFRESH_EDGE_DIM`, `SP_QOE_REFRESH_SW_NODE_DIM`, `SP_QOE_ACQ_5M`, `SP_QOE_BACKFILL_WINDOW`, and `SP_QOE_REPAIR_REF_1H`).
2. Execute `03_sp_qoe_score_and_calib.sql` (feature materialization, QCALIB_V2 calibration, 5m scoring, ML models, circuit exclusions, and backfill helpers).
3. Execute `05_lifecycle_and_baseline.sql` for daily 3-tier retention (including 30d raw network/syslog retention and AI triage table retention) and weekly M1 calibration baseline refresh.
4. Execute `06_qoe_ai_investigation.sql` to deploy the automated AI triage queue, verdicts, escalation outbox (`AI_VERDICT_CLASS`, `AI_CONFIDENCE`, `AI_SUMMARY`), and procedures (`SP_QOE_AI_TRIAGE_CYCLE`, `SP_QOE_AI_CHECK_ENTITY`, `SP_QOE_AI_CHECK_ENTITY_OPERATOR`).
5. *(Optional)* Execute `07_power_outage_location_ingest_prep.sql` to enable location-scoped 5-minute utility power outage correlation via `V_QOE_FACILITY_LOCATIONS`, `V_QOE_FACILITY_FOOTPRINT_FILTER`, `QOE_POWER_OUTAGE_INGEST_CONFIG` (configure your own `TRACKED_STATES_CSV` — seeded with sample `'CA,NY,TX,WA'`), and `SP_QOE_ACQ_POWER_OUTAGE_5M`.
6. Run initial setup calls:

```sql
CALL NETOPS_DB.TELEMETRY_STG.SP_QOE_REFRESH_EDGE_DIM();
CALL NETOPS_DB.TELEMETRY_STG.SP_QOE_REFRESH_SW_NODE_DIM();
CALL NETOPS_DB.TELEMETRY_STG.SP_QOE_BACKFILL_WINDOW(NULL, NULL, 168);
CALL NETOPS_DB.TELEMETRY_STG.SP_QOE_MATERIALIZE_FEATURES(168);
CALL NETOPS_DB.TELEMETRY_STG.SP_QOE_FIT_VNEXT_CALIBRATION(7);
CALL NETOPS_DB.TELEMETRY_STG.SP_QOE_SCORE_HOT_5M();
CALL NETOPS_DB.TELEMETRY_STG.SP_QOE_MODELS_ASYNC_15M();
CALL NETOPS_DB.TELEMETRY_STG.SP_QOE_AI_TRIAGE_CYCLE();
CALL NETOPS_DB.TELEMETRY_STG.SP_QOE_BACKFILL_LIVE_SCORES(72);
```

*(Optional)* Validate AI triage determinism and guardrails offline using `python scripts/qoe_ai_eval_suite.py`.

## Step 5 — Schedule Production Tasks & Verify Live Operations

1. Execute `04_tasks_dag.sql` to create the 8-task DAG (all created `SUSPENDED`):
   - `QOE_ACQ_5M` -> `QOE_SCORE_HOT_5M` (`NETOPS_WH_S` -> `NETOPS_WH_M`, cron `1-59/5 * * * * UTC`)
   - `QOE_AI_TRIAGE_5M` (`NETOPS_WH_S`, independent cron `2-59/5 * * * * UTC`, `USER_TASK_TIMEOUT_MS = 240000`)
   - `QOE_MODELS_ASYNC_15M` (`NETOPS_WH_M`, `15 MINUTE`)
   - `QOE_EDGE_DIM_15M` -> `QOE_SW_NODE_DIM_15M` (`NETOPS_WH_S`, cron `3-59/15 * * * * UTC`)
   - `QOE_REPAIR_REF_1H` (`NETOPS_WH_S`, `60 MINUTE`)
   - `QOE_LIFECYCLE_DAILY` (`NETOPS_WH_M`, cron `15 3 * * * UTC`)
2. Resume child tasks before root tasks once initial backfill completes:

```sql
ALTER TASK NETOPS_DB.TELEMETRY_STG.QOE_SCORE_HOT_5M RESUME;
ALTER TASK NETOPS_DB.TELEMETRY_STG.QOE_ACQ_5M RESUME;
ALTER TASK NETOPS_DB.TELEMETRY_STG.QOE_SW_NODE_DIM_15M RESUME;
ALTER TASK NETOPS_DB.TELEMETRY_STG.QOE_EDGE_DIM_15M RESUME;
ALTER TASK NETOPS_DB.TELEMETRY_STG.QOE_AI_TRIAGE_5M RESUME;
ALTER TASK NETOPS_DB.TELEMETRY_STG.QOE_MODELS_ASYNC_15M RESUME;
ALTER TASK NETOPS_DB.TELEMETRY_STG.QOE_REPAIR_REF_1H RESUME;
ALTER TASK NETOPS_DB.TELEMETRY_STG.QOE_LIFECYCLE_DAILY RESUME;
```

3. Deploy the Streamlit app(s) from `apps/qoe_sis/deploy_qoe_sis.sql` and `apps/netops_console/deploy_netops_console.sql`.
