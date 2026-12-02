-- Deploy the Meridian Health QoE exec dashboard as a Streamlit-in-Snowflake app.
-- Run from the repository root (PUT reads local paths), for example:
--   snow sql -f apps/qoe_sis/deploy_qoe_sis.sql
-- HEALTH_OPS_ENG_ROLE owns the stage and Streamlit app in HEALTH_OPS_DB.STG_OBSERVE.
-- The app runs with owner's rights, reading HEALTH_OPS_DB.STG_OBSERVE live views/tables.
-- Redeploy: run the PUT statements again. The app reads ROOT_LOCATION, so its URL stays the same.

USE ROLE HEALTH_OPS_ENG_ROLE;
USE WAREHOUSE HEALTH_OPS_WH_S;
USE DATABASE HEALTH_OPS_DB;
USE SCHEMA STG_OBSERVE;

CREATE STAGE IF NOT EXISTS HEALTH_OPS_DB.STG_OBSERVE.QOE_APP_STAGE
  COMMENT = 'Source files for the QOE_EXEC_DASHBOARD Streamlit app (apps/qoe_sis)';

PUT file://apps/qoe_sis/streamlit_app.py @HEALTH_OPS_DB.STG_OBSERVE.QOE_APP_STAGE/qoe_exec
  AUTO_COMPRESS = FALSE OVERWRITE = TRUE;
PUT file://apps/qoe_sis/live_data.py @HEALTH_OPS_DB.STG_OBSERVE.QOE_APP_STAGE/qoe_exec
  AUTO_COMPRESS = FALSE OVERWRITE = TRUE;
PUT file://apps/qoe_sis/qoe_exec.html @HEALTH_OPS_DB.STG_OBSERVE.QOE_APP_STAGE/qoe_exec
  AUTO_COMPRESS = FALSE OVERWRITE = TRUE;

CREATE OR REPLACE STREAMLIT HEALTH_OPS_DB.STG_OBSERVE.QOE_EXEC_DASHBOARD
  ROOT_LOCATION = '@HEALTH_OPS_DB.STG_OBSERVE.QOE_APP_STAGE/qoe_exec'
  MAIN_FILE = 'streamlit_app.py'
  QUERY_WAREHOUSE = HEALTH_OPS_WH_S
  TITLE = 'Meridian Health Network QoE — Dark NOC';
