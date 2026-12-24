CREATE TABLE IF NOT EXISTS NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG (
    ROUTE VARCHAR(64) NOT NULL,
    SOURCE_VIEW VARCHAR(256) NOT NULL,
    SOURCE_TABLE VARCHAR(256) NOT NULL,
    TS_COLUMN VARCHAR(128) NOT NULL,
    CURSOR_COLUMN VARCHAR(128),
    CURSOR_ID_COLUMN VARCHAR(128),
    KEY_COLUMNS VARIANT NOT NULL,
    JSON_COLUMNS VARIANT NOT NULL,
    TARGET_DATASTREAM VARCHAR(128) NOT NULL DEFAULT 'Snowflake_NetOps_Sync',
    COLLECTOR_URL VARCHAR(512) NOT NULL DEFAULT 'https://000000000000.collect.observeinc.com/v1/http',
    ENABLED BOOLEAN NOT NULL DEFAULT TRUE,
    OWNER VARCHAR(128) NOT NULL DEFAULT 'ops-alerts@example.org',
    ALERT_EMAIL VARCHAR(256) NOT NULL DEFAULT 'ops-alerts@example.org',
    CLAIM_RUN_ID VARCHAR(64),
    CLAIM_EXPIRES_AT_UTC TIMESTAMP_TZ,
    CREATED_AT_UTC TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    UPDATED_AT_UTC TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (ROUTE)
);

ALTER TABLE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG
    ADD COLUMN IF NOT EXISTS CURSOR_COLUMN VARCHAR(128);

ALTER TABLE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG
    ADD COLUMN IF NOT EXISTS CURSOR_ID_COLUMN VARCHAR(128);

ALTER TABLE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG
    ADD COLUMN IF NOT EXISTS CLAIM_RUN_ID VARCHAR(64);

ALTER TABLE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG
    ADD COLUMN IF NOT EXISTS CLAIM_EXPIRES_AT_UTC TIMESTAMP_TZ;

ALTER TABLE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_WATERMARK
    ADD COLUMN IF NOT EXISTS LAST_SENT_CURSOR_ID VARCHAR(256);

ALTER TABLE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_LOG
    ADD COLUMN IF NOT EXISTS STARTED_AT_UTC TIMESTAMP_TZ;

ALTER TABLE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_LOG
    ADD COLUMN IF NOT EXISTS ENDED_AT_UTC TIMESTAMP_TZ;

MERGE INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG AS T
USING (
    SELECT
        $1 AS ROUTE,
        $2 AS SOURCE_VIEW,
        $3 AS SOURCE_TABLE,
        $4 AS TS_COLUMN,
        $5 AS CURSOR_COLUMN,
        $6 AS CURSOR_ID_COLUMN,
        PARSE_JSON($7) AS KEY_COLUMNS,
        PARSE_JSON($8) AS JSON_COLUMNS
    FROM VALUES
        (
            'live_frame',
            'NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_FRAME',
            'NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_FRAME',
            'source_window_end_utc',
            'published_at_utc',
            'frame_id',
            '["frame_id"]',
            '["coverage_summary","calibration","method_calibration","signals","source_metadata"]'
        ),
        (
            'live_score',
            'NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_SCORE',
            'NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_SCORE',
            'tick_end_utc',
            'published_at_utc',
            'frame_id',
            '["frame_id","entity_kind","entity_id","period","tick_end_utc"]',
            '["metric_coverage","component_coverage","missing_reasons"]'
        ),
        (
            'live_physical_metric',
            'NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_PHYSICAL_METRIC',
            'NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_PHYSICAL_METRIC',
            'tick_end_utc',
            'published_at_utc',
            'frame_id',
            '["frame_id","entity_kind","entity_id","physical_site_code","component","metric","tick_end_utc"]',
            '["source_run_ids","child_run_ids","input_row_set_hashes"]'
        ),
        (
            'live_wireless_current',
            'NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_WIRELESS_CURRENT',
            'NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_WIRELESS_CURRENT',
            'tick_end_utc',
            'published_at_utc',
            'frame_id',
            '["frame_id","entity_kind","entity_id","physical_site_code","source_uuid","tick_end_utc"]',
            '["source_run_ids","child_run_ids","input_row_set_hashes"]'
        ),
        (
            'live_model_signal_5m',
            'NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_MODEL_SIGNAL_5M',
            'NETOPS_DB.TELEMETRY_STG.QOE_LIVE_MODEL_SIGNAL_5M',
            'tick_end_utc',
            'created_at_utc',
            NULL,
            '["tick_end_utc","entity_id","source_id","model_family","signal_name"]',
            '[]'
        ),
        (
            'live_model_async_15m',
            'NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_MODEL_ASYNC_15M',
            'NETOPS_DB.TELEMETRY_STG.QOE_LIVE_MODEL_ASYNC_15M',
            'tick_end_utc',
            'created_at_utc',
            NULL,
            '["tick_end_utc","entity_id","model_family","metric_name"]',
            '[]'
        ),
        (
            'live_entity',
            'NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_ENTITY',
            'NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_ENTITY',
            'mapping_as_of_utc',
            'mapping_as_of_utc',
            'mapping_snapshot_id',
            '["mapping_snapshot_id","entity_kind","entity_id"]',
            '["physical_members","missing_reasons"]'
        ),
        (
            'live_mapping',
            'NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_MAPPING',
            'NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_MAPPING',
            'mapping_as_of_utc',
            'mapping_as_of_utc',
            'mapping_snapshot_id',
            '["mapping_snapshot_id","record_kind","source_code","physical_site_code","source_uuid","source_domain"]',
            '["previous_site_codes"]'
        )
) AS S
ON T.ROUTE = S.ROUTE
WHEN MATCHED AND (
    T.CURSOR_COLUMN IS NULL
    OR (T.ROUTE IN ('live_model_signal_5m', 'live_model_async_15m') AND T.CURSOR_COLUMN = 'tick_end_utc')
) THEN UPDATE SET
    CURSOR_COLUMN = S.CURSOR_COLUMN,
    CURSOR_ID_COLUMN = S.CURSOR_ID_COLUMN,
    UPDATED_AT_UTC = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    ROUTE, SOURCE_VIEW, SOURCE_TABLE, TS_COLUMN, CURSOR_COLUMN, CURSOR_ID_COLUMN, KEY_COLUMNS, JSON_COLUMNS
) VALUES (
    S.ROUTE, S.SOURCE_VIEW, S.SOURCE_TABLE, S.TS_COLUMN, S.CURSOR_COLUMN, S.CURSOR_ID_COLUMN, S.KEY_COLUMNS, S.JSON_COLUMNS
);
