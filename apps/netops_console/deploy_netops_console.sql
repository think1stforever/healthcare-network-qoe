!source apps/netops_console/sql/upgrade_edge_dim_ha.sql
!source apps/netops_console/sql/netops_ado_sync.sql
!source apps/netops_console/sql/netops_carrier_tickets.sql
!source apps/netops_console/sql/netops_carrier_ticket_automation.sql
!source apps/netops_console/sql/netops_views.sql
!source apps/netops_console/sql/netops_snapshots.sql

USE ROLE NETOPS_ENG_ROLE;
USE WAREHOUSE NETOPS_WH_S;

CREATE STAGE IF NOT EXISTS NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE
    COMMENT = 'Source files for Streamlit-in-Snowflake apps (apps/qoe_sis, apps/netops_console)';

PUT file://apps/netops_console/streamlit_app.py @NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/netops_live AUTO_COMPRESS=FALSE OVERWRITE=TRUE;
PUT file://apps/netops_console/netops_data.py @NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/netops_live AUTO_COMPRESS=FALSE OVERWRITE=TRUE;
PUT file://apps/netops_console/netops_console.html @NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/netops_live AUTO_COMPRESS=FALSE OVERWRITE=TRUE;
PUT file://apps/netops_console/pyproject.toml @NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/netops_live AUTO_COMPRESS=FALSE OVERWRITE=TRUE;
REMOVE '@NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/netops_live/uv.lock';

CREATE STREAMLIT IF NOT EXISTS NETOPS_DB.TELEMETRY_STG.NETOPS_LIVE_DASHBOARD
    FROM '@NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/netops_live'
    MAIN_FILE='streamlit_app.py'
    RUNTIME_NAME='SYSTEM$ST_CONTAINER_RUNTIME_PY3_11'
    COMPUTE_POOL=SYSTEM_COMPUTE_POOL_CPU
    QUERY_WAREHOUSE=NETOPS_WH_S
    ARTIFACT_REPOSITORIES=(SNOWFLAKE.SNOWPARK.PYPI_SHARED_REPOSITORY)
    TITLE='Network Operations · Live Telemetry Dashboard';

ALTER STREAMLIT NETOPS_DB.TELEMETRY_STG.NETOPS_LIVE_DASHBOARD SET IDLE_AUTO_SHUTDOWN_TIME_SECONDS = 86400;

BEGIN
    ALTER STREAMLIT NETOPS_DB.TELEMETRY_STG.NETOPS_LIVE_DASHBOARD ADD LIVE VERSION FROM LAST;
EXCEPTION
    WHEN OTHER THEN
        IF (SQLCODE <> 99106 AND NOT CONTAINS(LOWER(SQLERRM), 'already a live version')) THEN
            RAISE;
        END IF;
END;

REMOVE 'snow://streamlit/NETOPS_DB.TELEMETRY_STG.NETOPS_LIVE_DASHBOARD/versions/live/environment.yml';
REMOVE 'snow://streamlit/NETOPS_DB.TELEMETRY_STG.NETOPS_LIVE_DASHBOARD/versions/live/uv.lock';
PUT file://apps/netops_console/streamlit_app.py 'snow://streamlit/NETOPS_DB.TELEMETRY_STG.NETOPS_LIVE_DASHBOARD/versions/live/' AUTO_COMPRESS=FALSE OVERWRITE=TRUE;
PUT file://apps/netops_console/netops_data.py 'snow://streamlit/NETOPS_DB.TELEMETRY_STG.NETOPS_LIVE_DASHBOARD/versions/live/' AUTO_COMPRESS=FALSE OVERWRITE=TRUE;
PUT file://apps/netops_console/netops_console.html 'snow://streamlit/NETOPS_DB.TELEMETRY_STG.NETOPS_LIVE_DASHBOARD/versions/live/' AUTO_COMPRESS=FALSE OVERWRITE=TRUE;
PUT file://apps/netops_console/pyproject.toml 'snow://streamlit/NETOPS_DB.TELEMETRY_STG.NETOPS_LIVE_DASHBOARD/versions/live/' AUTO_COMPRESS=FALSE OVERWRITE=TRUE;

GRANT USAGE ON STREAMLIT NETOPS_DB.TELEMETRY_STG.NETOPS_LIVE_DASHBOARD TO ROLE NETOPS_READ_ROLE;
