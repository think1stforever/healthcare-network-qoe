-- ============================================================================
-- QoE Live vNext (5-Minute Full-Fleet Pipeline) — 04: Task DAG & Cutover
-- Target: NETOPS_DB.TELEMETRY_STG | Role: NETOPS_ENG_ROLE (No ACCOUNTADMIN)
-- ============================================================================
-- Legacy tasks QOE_LIVE_5M_INGEST & QOE_LIVE_5M_ACQ_LEGACY remain SUSPENDED.
-- Tasks are created SUSPENDED; execute the bootstrap/validation sequence first,
-- then resume child tasks before root tasks!

USE ROLE NETOPS_ENG_ROLE;
USE WAREHOUSE NETOPS_WH_S;
USE DATABASE NETOPS_DB;
USE SCHEMA TELEMETRY_STG;

-- Keep legacy tasks safely suspended
ALTER TASK IF EXISTS QOE_LIVE_5M_INGEST SUSPEND;
ALTER TASK IF EXISTS QOE_LIVE_5M_ACQ_LEGACY SUSPEND;

-- 1. Root 5-Minute Ingestion Task (clock-aligned at :01/:06/:11 UTC, 60s after 5m boundary)
CREATE OR REPLACE TASK QOE_ACQ_5M
    WAREHOUSE = NETOPS_WH_S
    SCHEDULE = 'USING CRON 1-59/5 * * * * UTC'
    ALLOW_OVERLAPPING_EXECUTION = FALSE
    COMMENT = 'QoE vNext 5m full-fleet acquisition (Raw-7 + EdgeQual + Heartbeat + Wireless + SW/Syslog/Citrix/AI SRE)'
AS
    CALL SP_QOE_ACQ_5M();

-- 2. Child Hot Scoring Task (runs immediately after QOE_ACQ_5M on NETOPS_WH_M)
CREATE OR REPLACE TASK QOE_SCORE_HOT_5M
    WAREHOUSE = NETOPS_WH_M
    COMMENT = 'QoE vNext hot 5m SQL features + M1/M2 signals + QCALIB_V2 vNext connectivity-gated dashboard frame'
    AFTER QOE_ACQ_5M
AS
    CALL SP_QOE_SCORE_HOT_5M();

-- 3. Decoupled 5-Minute Automated AI Triage Task (independent root; never blocks scoring)
CREATE OR REPLACE TASK QOE_AI_TRIAGE_5M
    WAREHOUSE = NETOPS_WH_S
    SCHEDULE = 'USING CRON 2-59/5 * * * * UTC'
    ALLOW_OVERLAPPING_EXECUTION = FALSE
    USER_TASK_TIMEOUT_MS = 240000
    COMMENT = 'QoE vNext automated 5m AI investigation triage cycle'
AS
    CALL SP_QOE_AI_TRIAGE_CYCLE();

-- 4. Decoupled 15-Minute Async Trend/Changepoint Models (never blocks 5m SLA)
CREATE OR REPLACE TASK QOE_MODELS_ASYNC_15M
    WAREHOUSE = NETOPS_WH_M
    SCHEDULE = '15 MINUTE'
    ALLOW_OVERLAPPING_EXECUTION = FALSE
    COMMENT = 'QoE vNext async 15m Holt-Winters, Kalman/MK, and BOCPD models'
AS
    CALL SP_QOE_MODELS_ASYNC_15M();

-- 5. 15-Minute SD-WAN Edge Registry Refresh
CREATE OR REPLACE TASK NETOPS_DB.TELEMETRY_STG.QOE_EDGE_DIM_15M
    WAREHOUSE = NETOPS_WH_S
    SCHEDULE = 'USING CRON 3-59/15 * * * * UTC'
    ALLOW_OVERLAPPING_EXECUTION = FALSE
    COMMENT = 'QoE vNext 15m SD-WAN edge inventory dimension refresh'
AS
    CALL NETOPS_DB.TELEMETRY_STG.SP_QOE_REFRESH_EDGE_DIM();

-- 6. Child 15-Minute Network Polling Node Dimension Refresh
CREATE OR REPLACE TASK NETOPS_DB.TELEMETRY_STG.QOE_SW_NODE_DIM_15M
    WAREHOUSE = NETOPS_WH_S
    COMMENT = 'QoE vNext 15m network polling node dimension refresh'
    AFTER NETOPS_DB.TELEMETRY_STG.QOE_EDGE_DIM_15M
AS
    CALL NETOPS_DB.TELEMETRY_STG.SP_QOE_REFRESH_SW_NODE_DIM();

-- 7. Hourly Edge Dim Refresh & 4h Deep Repair Sweep
CREATE OR REPLACE TASK QOE_REPAIR_REF_1H
    WAREHOUSE = NETOPS_WH_S
    SCHEDULE = '60 MINUTE'
    ALLOW_OVERLAPPING_EXECUTION = FALSE
    COMMENT = 'QoE vNext hourly SD-WAN edge registry refresh + 4h late-arrival repair sweep'
AS
    CALL SP_QOE_REPAIR_REF_1H();

-- 8. Daily Lifecycle Rollup/Purge (30d raw SW/syslog + 90d 5m -> +9mo 1H -> 3yr 1D + AI triage retention) + M1 Baseline & Calibration Refresh
CREATE OR REPLACE TASK QOE_LIFECYCLE_DAILY
    WAREHOUSE = NETOPS_WH_M
    SCHEDULE = 'USING CRON 15 3 * * * UTC'
    ALLOW_OVERLAPPING_EXECUTION = FALSE
    COMMENT = 'QoE vNext daily 7d M1 baseline & calibration refresh + retention lifecycle'
AS
    CALL SP_QOE_LIFECYCLE_DAILY();
