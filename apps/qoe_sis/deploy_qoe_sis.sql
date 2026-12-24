-- Deploy the Example Organization QoE exec dashboard as a Streamlit-in-Snowflake app (vNext Container Runtime).
-- Run from the repository root (PUT reads local paths), for example:
--   snow sql -f apps/qoe_sis/deploy_qoe_sis.sql
-- NETOPS_ENG_ROLE owns the stage and Streamlit app in NETOPS_DB.TELEMETRY_STG.
-- Non-destructive redeploy preserves the warm SPCS container service and live URL.

USE ROLE NETOPS_ENG_ROLE;
USE WAREHOUSE NETOPS_WH_S;

CREATE STAGE IF NOT EXISTS NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE
  COMMENT = 'Source files for the QOE_EXEC_DASHBOARD Streamlit app (apps/qoe_sis)';

PUT file://apps/qoe_sis/streamlit_app.py @NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/qoe_exec
  AUTO_COMPRESS = FALSE OVERWRITE = TRUE;
PUT file://apps/qoe_sis/live_data.py @NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/qoe_exec
  AUTO_COMPRESS = FALSE OVERWRITE = TRUE;
PUT file://apps/qoe_sis/qoe_exec.html @NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/qoe_exec
  AUTO_COMPRESS = FALSE OVERWRITE = TRUE;
PUT file://apps/qoe_sis/pyproject.toml @NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/qoe_exec
  AUTO_COMPRESS = FALSE OVERWRITE = TRUE;
REMOVE '@NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/qoe_exec/uv.lock';

CREATE STREAMLIT IF NOT EXISTS NETOPS_DB.TELEMETRY_STG.QOE_EXEC_DASHBOARD
  FROM '@NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/qoe_exec'
  MAIN_FILE = 'streamlit_app.py'
  RUNTIME_NAME = 'SYSTEM$ST_CONTAINER_RUNTIME_PY3_11'
  COMPUTE_POOL = SYSTEM_COMPUTE_POOL_CPU
  QUERY_WAREHOUSE = NETOPS_WH_S
  ARTIFACT_REPOSITORIES = (SNOWFLAKE.SNOWPARK.PYPI_SHARED_REPOSITORY)
  COMMENT = 'Live 5-minute full-fleet QoE dashboard (auto-refreshes every 300s from QOE_DASHBOARD_LIVE_*)'
  TITLE = 'Multi-Site Network QoE — Dark NOC';

ALTER STREAMLIT NETOPS_DB.TELEMETRY_STG.QOE_EXEC_DASHBOARD SET IDLE_AUTO_SHUTDOWN_TIME_SECONDS = 86400;

BEGIN
    ALTER STREAMLIT NETOPS_DB.TELEMETRY_STG.QOE_EXEC_DASHBOARD ADD LIVE VERSION FROM LAST;
EXCEPTION
    WHEN OTHER THEN
        IF (SQLCODE <> 99106 AND NOT CONTAINS(LOWER(SQLERRM), 'already a live version')) THEN
            RAISE;
        END IF;
END;

PUT file://apps/qoe_sis/streamlit_app.py 'snow://streamlit/NETOPS_DB.TELEMETRY_STG.QOE_EXEC_DASHBOARD/versions/live/' AUTO_COMPRESS=FALSE OVERWRITE=TRUE;
PUT file://apps/qoe_sis/live_data.py 'snow://streamlit/NETOPS_DB.TELEMETRY_STG.QOE_EXEC_DASHBOARD/versions/live/' AUTO_COMPRESS=FALSE OVERWRITE=TRUE;
PUT file://apps/qoe_sis/qoe_exec.html 'snow://streamlit/NETOPS_DB.TELEMETRY_STG.QOE_EXEC_DASHBOARD/versions/live/' AUTO_COMPRESS=FALSE OVERWRITE=TRUE;
REMOVE 'snow://streamlit/NETOPS_DB.TELEMETRY_STG.QOE_EXEC_DASHBOARD/versions/live/uv.lock';
PUT file://apps/qoe_sis/pyproject.toml 'snow://streamlit/NETOPS_DB.TELEMETRY_STG.QOE_EXEC_DASHBOARD/versions/live/' AUTO_COMPRESS=FALSE OVERWRITE=TRUE;

GRANT USAGE ON STREAMLIT NETOPS_DB.TELEMETRY_STG.QOE_EXEC_DASHBOARD TO ROLE NETOPS_READ_ROLE;
