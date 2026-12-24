USE ROLE NETOPS_ENG_ROLE;
USE WAREHOUSE NETOPS_WH_S;
USE DATABASE NETOPS_DB;
USE SCHEMA OBSERVE_SYNC;

CREATE OR REPLACE ALERT NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_FAILURE_ALERT
    WAREHOUSE = NETOPS_WH_S
    SCHEDULE = '15 MINUTE'
    COMMENT = 'Alert when OBS_SYNC_LIVE_PUBLISH_5M fails or OBS_SYNC_LIVE_PUBLISH_LOG records an error/blocked run'
IF (EXISTS (
    SELECT 1
    FROM TABLE(
        NETOPS_DB.INFORMATION_SCHEMA.TASK_HISTORY(
            SCHEDULED_TIME_RANGE_START => DATEADD('minute', -15, CURRENT_TIMESTAMP()),
            SCHEDULED_TIME_RANGE_END => CURRENT_TIMESTAMP(),
            RESULT_LIMIT => 50,
            TASK_NAME => 'OBS_SYNC_LIVE_PUBLISH_5M'
        )
    )
    WHERE UPPER(NAME) = 'OBS_SYNC_LIVE_PUBLISH_5M'
      AND UPPER(SCHEMA_NAME) = 'OBSERVE_SYNC'
      AND STATE = 'FAILED'
    UNION ALL
    SELECT 1
    FROM NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_LOG
    WHERE CREATED_AT_UTC >= DATEADD('minute', -15, CURRENT_TIMESTAMP())
      AND UPPER(STATUS) IN ('ERROR', 'BLOCKED')
))
THEN
    CALL SYSTEM$SEND_EMAIL(
        'OPS_EMAIL_INT',
        'ops-alerts@example.org',
        '[OBS_SYNC ALERT] Snowflake-to-Observe Connector Failure',
        'Automated Snowflake monitoring alert for the Snowflake-to-Observe connector.\n\nEnvironment: (NETOPS_DB.OBSERVE_SYNC)\nTask: OBS_SYNC_LIVE_PUBLISH_5M\nStatus: One or more task or publish-route executions failed in the last 15 minutes. Watermarks were preserved for safe retry.\n\nInspect NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_LOG, OBS_SYNC_PUBLISH_ALERT, and Snowflake TASK_HISTORY.'
    );
