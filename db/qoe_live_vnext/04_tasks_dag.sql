-- ============================================================================
-- QoE Live vNext (5-Minute Full-Fleet Pipeline) — 04: Task DAG & Cutover
-- Target: HEALTH_OPS_DB.STG_OBSERVE | Role: HEALTH_OPS_ENG_ROLE (No ACCOUNTADMIN)
-- ============================================================================
-- Legacy tasks QOE_LIVE_5M_INGEST & QOE_LIVE_5M_ACQ_LEGACY remain SUSPENDED.
-- Tasks are created SUSPENDED; execute the bootstrap/validation sequence first,
-- then resume child tasks before root tasks!

USE ROLE HEALTH_OPS_ENG_ROLE;
USE WAREHOUSE HEALTH_OPS_WH_S;
USE DATABASE HEALTH_OPS_DB;
USE SCHEMA STG_OBSERVE;

-- Keep legacy 16-route tasks safely suspended
ALTER TASK IF EXISTS QOE_LIVE_5M_INGEST SUSPEND;
ALTER TASK IF EXISTS QOE_LIVE_5M_ACQ_LEGACY SUSPEND;

-- 1. Root 5-Minute Ingestion Task (clock-aligned at :01/:06/:11 UTC, 60s after 5m boundary)
CREATE OR REPLACE TASK QOE_ACQ_5M
    WAREHOUSE = HEALTH_OPS_WH_S
    SCHEDULE = 'USING CRON 1-59/5 * * * * UTC'
    ALLOW_OVERLAPPING_EXECUTION = FALSE
    COMMENT = 'QoE vNext 5m full-fleet acquisition (Raw-7 + EdgeQual + Heartbeat + 60m Wireless sweep)'
AS
    CALL SP_QOE_ACQ_5M();

-- 2. Child Hot Scoring Task (runs immediately after QOE_ACQ_5M on HEALTH_OPS_WH_M)
CREATE OR REPLACE TASK QOE_SCORE_HOT_5M
    WAREHOUSE = HEALTH_OPS_WH_M
    COMMENT = 'QoE vNext hot 5m SQL features + M1/M2 signals + QRC3C vNext connectivity-gated dashboard frame'
    AFTER QOE_ACQ_5M
AS
    CALL SP_QOE_SCORE_HOT_5M();

-- 3. Decoupled 15-Minute Async Trend/Changepoint Models (never blocks 5m SLA)
CREATE OR REPLACE TASK QOE_MODELS_ASYNC_15M
    WAREHOUSE = HEALTH_OPS_WH_M
    SCHEDULE = '15 MINUTE'
    ALLOW_OVERLAPPING_EXECUTION = FALSE
    COMMENT = 'QoE vNext async 15m Holt-Winters, Kalman/MK, and BOCPD models'
AS
    CALL SP_QOE_MODELS_ASYNC_15M();

-- 4. Hourly Edge Dim Refresh & 4h Deep Repair Sweep
CREATE OR REPLACE TASK QOE_REPAIR_REF_1H
    WAREHOUSE = HEALTH_OPS_WH_S
    SCHEDULE = '60 MINUTE'
    ALLOW_OVERLAPPING_EXECUTION = FALSE
    COMMENT = 'QoE vNext hourly SD-WAN edge registry refresh + 4h late-arrival repair sweep'
AS
    CALL SP_QOE_REPAIR_REF_1H();

-- 5. Daily Lifecycle Rollup/Purge (90d 5m -> +9mo 1H -> 3yr 1D) + M1 Baseline & Calibration Refresh
CREATE OR REPLACE TASK QOE_LIFECYCLE_DAILY
    WAREHOUSE = HEALTH_OPS_WH_M
    SCHEDULE = 'USING CRON 15 3 * * * UTC'
    ALLOW_OVERLAPPING_EXECUTION = FALSE
    COMMENT = 'QoE vNext daily 7d M1 baseline & calibration refresh + 90d 5m -> 9mo 1H -> 3yr 1D retention lifecycle'
AS
    CALL SP_QOE_LIFECYCLE_DAILY();
