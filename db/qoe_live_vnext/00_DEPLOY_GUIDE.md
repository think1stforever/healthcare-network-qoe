# Healthcare Network QoE Live vNext — Plug-and-Play Deployment Guide

**Target:** `HEALTH_OPS_DB.STG_OBSERVE` | **Topology Schema:** `HEALTH_OPS_DB.TOPOLOGY.FACILITY_MASTER` | **Role:** `HEALTH_OPS_ENG_ROLE` | **Warehouses:** `HEALTH_OPS_WH_S` (acquisition/UI/repair), `HEALTH_OPS_WH_M` (scoring/models/lifecycle)

## Prerequisites

1. **Observe Tenant & Datasets:** Deploy the Terraform resources under `infra/prod/` (or map your existing Observe dataset IDs):
   - `DS_SDWAN_PROMETHEUS` (`41000001` default placeholder): Raw SD-WAN Prometheus metrics
   - `DS_SDWAN_EDGES` (`41000002` default placeholder): SD-WAN Edge registry / inventory
   - `DS_WIRELESS_HEALTH` (`41000003` default placeholder): Wireless site health telemetry
   - `DS_VELO_LINK_SCORE` (`41000004` default placeholder): SD-WAN vendor link score metrics (optional/supplemental)
   - `DS_VELO_PATH_SCORE` (`41000005` default placeholder): SD-WAN hub path score metrics (optional/supplemental)
2. **Snowflake Compute & External Access Integration:**
   - Provision `HEALTH_OPS_WH_S` (small warehouse used for API ingestion, hourly edge refresh, and the Streamlit app) and `HEALTH_OPS_WH_M` (medium warehouse used for 5-minute feature materialization/scoring, 15-minute async trend/changepoint models, and daily lifecycle rollup).
   - Create the Network Rule, API Secret (`HEALTH_OPS_DB.STG_OBSERVE.QOE_OBSERVE_API_SECRET`), and External Access Integration (`QOE_OBSERVE_EAI`) from `db/bootstrap/observe_schema_bootstrap.sql`.

## Step 1 — Deploy Live Feature DDL, vNext Tables, Topology Schema & Platform Config

1. Execute `db/ddl/qoe_live_features.sql` first to create the live raw feature tables consumed by the scoring views and executive dashboard (`QOE_LIVE_FEAT_SDWAN_EDGE_5M`, `QOE_LIVE_FEAT_SDWAN_LINK_5M`, `QOE_LIVE_FEAT_SDWAN_HEARTBEAT_5M`, `QOE_LIVE_FEAT_WIRELESS_HEALTH_5M`).
2. Execute `db/qoe_live_vnext/01_ddl_tables.sql` next. This creates:
   - `HEALTH_OPS_DB.TOPOLOGY.FACILITY_MASTER` (authoritative facility metadata)
   - `HEALTH_OPS_DB.STG_OBSERVE.QOE_PLATFORM_CONFIG` (runtime tenant/dataset ID table seeded with safe placeholder defaults)
   - All control, raw, vNext feature, QRC3C calibration, ML signal, and executive dashboard frame tables.

## Step 2 — Configure Observe Customer & Dataset IDs in `QOE_PLATFORM_CONFIG`

Update `QOE_PLATFORM_CONFIG` with your live Observe Customer ID and dataset IDs before running acquisition:

```sql
USE ROLE HEALTH_OPS_ENG_ROLE;
USE DATABASE HEALTH_OPS_DB;
USE SCHEMA STG_OBSERVE;

MERGE INTO QOE_PLATFORM_CONFIG tgt
USING (
    SELECT 'OBSERVE_CUSTOMER_ID'     AS CONFIG_KEY, '<YOUR_OBSERVE_CUSTOMER_ID>' AS CONFIG_VALUE UNION ALL
    SELECT 'DS_SDWAN_PROMETHEUS',                    '<YOUR_PROMETHEUS_DS_ID>'            UNION ALL
    SELECT 'DS_SDWAN_EDGES',                         '<YOUR_EDGES_DS_ID>'                 UNION ALL
    SELECT 'DS_WIRELESS_HEALTH',                     '<YOUR_WIRELESS_DS_ID>'              UNION ALL
    SELECT 'DS_VELO_LINK_SCORE',                     '<YOUR_VELO_LINK_DS_ID>'             UNION ALL
    SELECT 'DS_VELO_PATH_SCORE',                     '<YOUR_VELO_PATH_DS_ID>'             UNION ALL
    SELECT 'ENTERPRISE_SITE_DEFAULT',                'Enterprise'
) src ON tgt.CONFIG_KEY = src.CONFIG_KEY
WHEN MATCHED THEN UPDATE SET tgt.CONFIG_VALUE = src.CONFIG_VALUE, tgt.UPDATED_AT_UTC = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (CONFIG_KEY, CONFIG_VALUE) VALUES (src.CONFIG_KEY, src.CONFIG_VALUE);
```

## Step 3 — Seed Sample Healthcare Facilities (`HEALTH_OPS_DB.TOPOLOGY.FACILITY_MASTER`)

If you do not yet have an upstream CMDB/Geohub feed replicating into `HEALTH_OPS_DB.TOPOLOGY.FACILITY_MASTER`, seed representative hospital and clinic sites to validate end-to-end scoring:

```sql
MERGE INTO HEALTH_OPS_DB.TOPOLOGY.FACILITY_MASTER tgt
USING (
    SELECT 'CAHOSP1' AS SITE_CODE, 'SITE-001' AS SITE_ID, 'CAHOSP1' AS CAMPUS_CODE,
           'Meridian Regional Medical Center' AS SITE_NAME, 'Active' AS SITE_STATUS,
           'Open' AS OPERATIONAL_STATUS, 'Campus Home' AS SITE_TYPE,
           PARSE_JSON('[]') AS SITE_PREVIOUS_CODES_PAYLOAD, FALSE AS SITE_IS_DELETED
    UNION ALL
    SELECT 'CACLIN2', 'SITE-002', 'CAHOSP1', 'Meridian Outpatient Surgery Clinic',
           'Active', 'Open', 'Campus Satellite', PARSE_JSON('[]'), FALSE
    UNION ALL
    SELECT 'MEMED01', 'SITE-003', NULL, 'Meridian Northwest Medical Center',
           'Active', 'Open', 'Standalone', PARSE_JSON('[]'), FALSE
    UNION ALL
    SELECT 'HARMED1', 'SITE-004', 'HARMED1', 'Meridian Harbor Regional Hospital',
           'Active', 'Open', 'Campus Home', PARSE_JSON('[]'), FALSE
    UNION ALL
    SELECT 'WSCAMP1', 'SITE-005', 'WSCAMP1', 'Meridian West Campus Hospital',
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

1. Execute `02_sp_qoe_acq_5m.sql` (acquisition SPs reading `QOE_PLATFORM_CONFIG` at runtime).
2. Execute `03_sp_qoe_score_and_calib.sql` (feature materialization, QRC3C calibration, 5m scoring, ML models).
3. Run initial setup calls:

```sql
CALL HEALTH_OPS_DB.STG_OBSERVE.SP_QOE_REFRESH_EDGE_DIM();
CALL HEALTH_OPS_DB.STG_OBSERVE.SP_QOE_BACKFILL_WINDOW(NULL, NULL, 168);
CALL HEALTH_OPS_DB.STG_OBSERVE.SP_QOE_FIT_VNEXT_CALIBRATION(7);
CALL HEALTH_OPS_DB.STG_OBSERVE.SP_QOE_SCORE_HOT_5M();
CALL HEALTH_OPS_DB.STG_OBSERVE.SP_QOE_BACKFILL_LIVE_SCORES(72);
```

## Step 5 — Schedule Production Tasks & Lifecycle Retention

1. Execute `04_tasks_dag.sql` to create the task DAG (`QOE_ACQ_5M` -> `QOE_SCORE_HOT_5M`, `QOE_MODELS_ASYNC_15M`, `QOE_REPAIR_REF_1H`, and `QOE_LIFECYCLE_DAILY`) across `HEALTH_OPS_WH_S` and `HEALTH_OPS_WH_M`.
2. Execute `05_lifecycle_and_baseline.sql` for daily 3-tier retention and weekly calibration baseline refresh.
3. Resume child tasks before root tasks once initial backfill completes (`ALTER TASK QOE_SCORE_HOT_5M RESUME; ALTER TASK QOE_ACQ_5M RESUME;`, plus `QOE_MODELS_ASYNC_15M`, `QOE_REPAIR_REF_1H`, and `QOE_LIFECYCLE_DAILY`).
4. Deploy the Streamlit app from `apps/qoe_sis/deploy_qoe_sis.sql`.
