CREATE OR REPLACE SECURE VIEW NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_FRAME COPY GRANTS AS
SELECT
    FRAME_ID AS "frame_id",
    MAPPING_SNAPSHOT_ID AS "mapping_snapshot_id",
    STATUS AS "status",
    CURRENT_SCORE_PERIOD AS "current_score_period",
    BASELINE_PERIOD AS "baseline_period",
    SOURCE_WINDOW_START_UTC AS "source_window_start_utc",
    SOURCE_WINDOW_END_UTC AS "source_window_end_utc",
    SOURCE_AS_OF_UTC AS "source_as_of_utc",
    WAREHOUSE_INGESTED_AT_UTC AS "warehouse_ingested_at_utc",
    MAPPING_AS_OF_UTC AS "mapping_as_of_utc",
    PUBLISHED_AT_UTC AS "published_at_utc",
    PUBLICATION_STATUS AS "publication_status",
    OUTPUT_ROW_COUNT AS "output_row_count",
    OUTPUT_ROW_HASH AS "output_row_hash",
    SCORING_STATUS AS "scoring_status",
    SCORE_MODEL_VERSION AS "score_model_version",
    SCORE_PARAMETER_VERSION AS "score_parameter_version",
    SCORE_SCALE AS "score_scale",
    STALE AS "stale",
    MISSING_REASON AS "missing_reason",
    STALE_REASON AS "stale_reason",
    COVERAGE_STATUS AS "coverage_status",
    COVERAGE_SUMMARY AS "coverage_summary",
    CALIBRATION AS "calibration",
    METHOD_CALIBRATION AS "method_calibration",
    SIGNALS AS "signals",
    SOURCE_METADATA AS "source_metadata",
    BASELINE_SCORE_MODEL_VERSION AS "baseline_score_model_version",
    BASELINE_SCORE_PARAMETER_VERSION AS "baseline_score_parameter_version",
    BASELINE_SCORE_SCALE AS "baseline_score_scale",
    BASELINE_SOURCE_WINDOW_START_UTC AS "baseline_source_window_start_utc",
    BASELINE_SOURCE_WINDOW_END_UTC AS "baseline_source_window_end_utc"
FROM NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_FRAME
WHERE STATUS = 'PUBLISHED';

CREATE OR REPLACE SECURE VIEW NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_SCORE COPY GRANTS AS
SELECT
    s.FRAME_ID AS "frame_id",
    f.PUBLISHED_AT_UTC AS "published_at_utc",
    s.ENTITY_KIND AS "entity_kind",
    s.ENTITY_ID AS "entity_id",
    s.PERIOD AS "period",
    s.TICK_END_UTC AS "tick_end_utc",
    s.CONNECTIVITY_SCORE AS "connectivity_score",
    s.NETWORK_QUALITY_SCORE AS "network_quality_score",
    s.WIRELESS_SCORE AS "wireless_score",
    s.QOE_SCORE AS "qoe_score",
    s.QOE_BAND AS "qoe_band",
    s.GOOD_MIN AS "good_min",
    s.POOR_BELOW AS "poor_below",
    s.N_COMPONENTS AS "n_components",
    s.MEMBERSHIP_COMPLETE AS "membership_complete",
    s.HOME_MISSING AS "home_missing",
    s.EXPECTED_MAPPED_MEMBERS AS "expected_mapped_members",
    s.METADATA_UNSCORED_MEMBER_COUNT AS "metadata_unscored_member_count",
    s.METRIC_COVERAGE AS "metric_coverage",
    s.COMPONENT_COVERAGE AS "component_coverage",
    s.SCORE_PARTIAL AS "score_partial",
    s.SCORE_STATUS AS "score_status",
    s.CALIBRATION_STATUS AS "calibration_status",
    s.MISSING_REASONS AS "missing_reasons",
    s.CREATED_AT_UTC AS "created_at_utc"
FROM NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_SCORE AS s
JOIN NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_FRAME AS f
    ON f.FRAME_ID = s.FRAME_ID
   AND f.STATUS = 'PUBLISHED';

CREATE OR REPLACE SECURE VIEW NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_PHYSICAL_METRIC COPY GRANTS AS
SELECT
    m.FRAME_ID AS "frame_id",
    f.PUBLISHED_AT_UTC AS "published_at_utc",
    m.MAPPING_SNAPSHOT_ID AS "mapping_snapshot_id",
    m.ENTITY_KIND AS "entity_kind",
    m.ENTITY_ID AS "entity_id",
    m.PHYSICAL_SITE_CODE AS "physical_site_code",
    m.COMPONENT AS "component",
    m.METRIC AS "metric",
    m.TICK_END_UTC AS "tick_end_utc",
    m.HOUR_OF_DAY AS "hour_of_day",
    m.LOOKBACK_TICK_COUNT AS "lookback_tick_count",
    m.X AS "x",
    m.RAW_CONTRIBUTORS AS "raw_contributors",
    m.SOURCE_CODE_CONTRIBUTORS AS "source_code_contributors",
    m.RAW_ENTITY_CONTRIBUTORS AS "raw_entity_contributors",
    m.FEATURE_SOURCE_DATASET_ID AS "feature_source_dataset_id",
    m.SOURCE_RUN_IDS AS "source_run_ids",
    m.CHILD_RUN_IDS AS "child_run_ids",
    m.INPUT_ROW_SET_HASHES AS "input_row_set_hashes",
    m.CREATED_AT_UTC AS "created_at_utc"
FROM NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_PHYSICAL_METRIC AS m
JOIN NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_FRAME AS f
    ON f.FRAME_ID = m.FRAME_ID
   AND f.STATUS = 'PUBLISHED';

CREATE OR REPLACE SECURE VIEW NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_WIRELESS_CURRENT COPY GRANTS AS
SELECT
    w.FRAME_ID AS "frame_id",
    f.PUBLISHED_AT_UTC AS "published_at_utc",
    w.MAPPING_SNAPSHOT_ID AS "mapping_snapshot_id",
    w.ENTITY_KIND AS "entity_kind",
    w.ENTITY_ID AS "entity_id",
    w.PHYSICAL_SITE_CODE AS "physical_site_code",
    w.SOURCE_UUID AS "source_uuid",
    w.SOURCE_CODE AS "source_code",
    w.TICK_END_UTC AS "tick_end_utc",
    w.AP_DEVICE_COUNT AS "ap_device_count",
    w.AP_DEVICE_GOOD_HEALTH_COUNT AS "ap_device_good_health_count",
    w.WIRELESS_CLIENT_COUNT AS "wireless_client_count",
    w.WIRELESS_CLIENT_HEALTH_PCT AS "wireless_client_health_pct",
    w.N_SITE_SAMPLES AS "n_site_samples",
    w.SOURCE_RUN_IDS AS "source_run_ids",
    w.CHILD_RUN_IDS AS "child_run_ids",
    w.INPUT_ROW_SET_HASHES AS "input_row_set_hashes",
    w.CREATED_AT_UTC AS "created_at_utc"
FROM NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_WIRELESS_CURRENT AS w
JOIN NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_FRAME AS f
    ON f.FRAME_ID = w.FRAME_ID
   AND f.STATUS = 'PUBLISHED';

CREATE OR REPLACE SECURE VIEW NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_MODEL_SIGNAL_5M COPY GRANTS AS
SELECT
    TICK_END_UTC AS "tick_end_utc",
    ENTITY_ID AS "entity_id",
    PHYSICAL_SITE_CODE AS "physical_site_code",
    SOURCE_ID AS "source_id",
    MODEL_FAMILY AS "model_family",
    SIGNAL_NAME AS "signal_name",
    METRIC_VALUE AS "metric_value",
    BASELINE_MEAN AS "baseline_mean",
    BASELINE_STD AS "baseline_std",
    Z_SCORE AS "z_score",
    CUSUM_STAT AS "cusum_stat",
    EWMA_STAT AS "ewma_stat",
    STATE_LABEL AS "state_label",
    ALERT_ACTIVE AS "alert_active",
    CREATED_AT_UTC AS "created_at_utc"
FROM NETOPS_DB.TELEMETRY_STG.QOE_LIVE_MODEL_SIGNAL_5M;

CREATE OR REPLACE SECURE VIEW NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_MODEL_ASYNC_15M COPY GRANTS AS
SELECT
    TICK_END_UTC AS "tick_end_utc",
    ENTITY_ID AS "entity_id",
    MODEL_FAMILY AS "model_family",
    METRIC_NAME AS "metric_name",
    OBSERVED_VALUE AS "observed_value",
    EXPECTED_VALUE AS "expected_value",
    RESIDUAL AS "residual",
    TREND_SLOPE AS "trend_slope",
    MK_Z_SCORE AS "mk_z_score",
    CHANGEPOINT_PROB AS "changepoint_prob",
    ALERT_ACTIVE AS "alert_active",
    CREATED_AT_UTC AS "created_at_utc"
FROM NETOPS_DB.TELEMETRY_STG.QOE_LIVE_MODEL_ASYNC_15M;

CREATE OR REPLACE SECURE VIEW NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_ENTITY COPY GRANTS AS
SELECT
    MAPPING_SNAPSHOT_ID AS "mapping_snapshot_id",
    MAPPING_AS_OF_UTC AS "mapping_as_of_utc",
    ENTITY_KIND AS "entity_kind",
    ENTITY_ID AS "entity_id",
    CAMPUS_CODE AS "campus_code",
    DISPLAY_NAME AS "display_name",
    PHYSICAL_MEMBERS AS "physical_members",
    MEMBERSHIP_COMPLETE AS "membership_complete",
    METADATA_MEMBERSHIP_COMPLETE AS "metadata_membership_complete",
    HOME_MISSING AS "home_missing",
    EXPECTED_MAPPED_MEMBERS AS "expected_mapped_members",
    METADATA_UNSCORED_MEMBER_COUNT AS "metadata_unscored_member_count",
    MAPPING_STATUS AS "mapping_status",
    BASELINE_COMPATIBLE AS "baseline_compatible",
    SCORE_STATUS AS "score_status",
    MISSING_REASONS AS "missing_reasons",
    CREATED_AT_UTC AS "created_at_utc"
FROM NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_ENTITY;

CREATE OR REPLACE SECURE VIEW NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_LIVE_MAPPING COPY GRANTS AS
SELECT
    MAPPING_SNAPSHOT_ID AS "mapping_snapshot_id",
    MAPPING_AS_OF_UTC AS "mapping_as_of_utc",
    RECORD_KIND AS "record_kind",
    SOURCE_CODE AS "source_code",
    PHYSICAL_SITE_CODE AS "physical_site_code",
    ENTITY_KIND AS "entity_kind",
    ENTITY_ID AS "entity_id",
    CAMPUS_CODE AS "campus_code",
    DISPLAY_NAME AS "display_name",
    SITE_TYPE AS "site_type",
    PREVIOUS_SITE_CODES AS "previous_site_codes",
    CONTEXT_ONLY AS "context_only",
    SITE_STATUS AS "site_status",
    OPERATIONAL_STATUS AS "operational_status",
    MAPPING_STATUS AS "mapping_status",
    SOURCE_UUID AS "source_uuid",
    SOURCE_DOMAIN AS "source_domain",
    SOURCE_CATALOG_PRESENT AS "source_catalog_present",
    SOURCE_REPORTING_PRESENT AS "source_reporting_present",
    CREATED_AT_UTC AS "created_at_utc"
FROM NETOPS_DB.TELEMETRY_STG.QOE_DASHBOARD_LIVE_MAPPING;
