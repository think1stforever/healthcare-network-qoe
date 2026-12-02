CREATE OR REPLACE SECURE VIEW HEALTH_OPS_DB.STG_OBSERVE.V_SF2O_SITE_QOE COPY GRANTS AS
SELECT
    S.RUN_KEY AS "run_key",
    S.TICK_END_UTC AS "tick_end_utc",
    S.SITE_CODE AS "site_code",
    S.INCIDENT_ID AS "incident_id",
    S.DEFINITION_VERSION AS "definition_version",
    S.PARAMETER_VERSION AS "parameter_version",
    S.INPUT_CONTEXT_HASH AS "input_context_hash",
    S.SITE_SCORE AS "site_score",
    S.SITE_STATE AS "site_state",
    S.CONFIDENCE AS "confidence",
    S.MEASURED_COMPONENT_COUNT AS "measured_component_count",
    S.EXPECTED_COMPONENT_COUNT AS "expected_component_count",
    S.WEIGHT_SUM AS "weight_sum",
    S.GATE_CAP AS "gate_cap",
    S.BAND_KEY AS "band_key",
    S.REASON_CODE AS "reason_code",
    S.MEASURED_COMPONENT_SET AS "measured_component_set",
    S.COMPONENT_SCORES AS "component_scores",
    S.COMPONENT_STATES AS "component_states",
    S.COMPONENT_REASONS AS "component_reasons",
    S.COMPONENT_CONFIDENCES AS "component_confidences",
    S.GATED_COMPONENT_SCORES AS "gated_component_scores",
    S.PROFILE_KEY AS "profile_key",
    S.PARAMETER_STATUS AS "parameter_status",
    S.REFERENCE_VERSION AS "reference_version"
FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_SITE_QOE AS S
JOIN HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_REPLAY_TICK AS T
  ON T.RUN_KEY = S.RUN_KEY
 AND T.TICK_END_UTC = S.TICK_END_UTC
 AND T.INPUT_CONTEXT_HASH = S.INPUT_CONTEXT_HASH;

CREATE OR REPLACE SECURE VIEW HEALTH_OPS_DB.STG_OBSERVE.V_SF2O_COMPONENT_SCORE COPY GRANTS AS
SELECT
    S.RUN_KEY AS "run_key",
    S.TICK_END_UTC AS "tick_end_utc",
    S.SITE_CODE AS "site_code",
    S.COMPONENT AS "component",
    S.RECORD_GRAIN AS "record_grain",
    S.SOURCE_SERIES_ID AS "source_series_id",
    S.SOURCE_SERIES_SUB_TYPE AS "source_series_sub_type",
    S.INCIDENT_ID AS "incident_id",
    S.DEFINITION_VERSION AS "definition_version",
    S.PARAMETER_VERSION AS "parameter_version",
    S.INPUT_CONTEXT_HASH AS "input_context_hash",
    S.SCORE_VALUE AS "score_value",
    S.COMPONENT_STATE AS "component_state",
    S.PROVENANCE AS "provenance",
    S.AGE_S AS "age_s",
    S.EXPECTED_INTERVAL_S AS "expected_interval_s",
    S.MAX_AGE_S AS "max_age_s",
    S.CONFIDENCE AS "confidence",
    S.REASON_CODE AS "reason_code",
    S.SOURCE_LAYER AS "source_layer",
    S.FRESHNESS_STATE AS "freshness_state",
    S.FRESHNESS_BASIS AS "freshness_basis",
    S.AGE_IS_UPPER_BOUND AS "age_is_upper_bound",
    S.PARAMETER_STATUS AS "parameter_status",
    S.WEIGHT_PROFILE AS "weight_profile",
    S.JOIN_METHOD AS "join_method",
    S.JOIN_CONFIDENCE AS "join_confidence",
    S.ATTRIBUTION_SCOPE AS "attribution_scope"
FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_COMPONENT_SCORE AS S
JOIN HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_REPLAY_TICK AS T
  ON T.RUN_KEY = S.RUN_KEY
 AND T.TICK_END_UTC = S.TICK_END_UTC
 AND T.INPUT_CONTEXT_HASH = S.INPUT_CONTEXT_HASH;

CREATE OR REPLACE SECURE VIEW HEALTH_OPS_DB.STG_OBSERVE.V_SF2O_EDGE_SCORE COPY GRANTS AS
SELECT
    S.RUN_KEY AS "run_key",
    S.TICK_END_UTC AS "tick_end_utc",
    S.EDGE_ID AS "edge_id",
    S.INPUT_CONTEXT_HASH AS "input_context_hash",
    S.INCIDENT_ID AS "incident_id",
    S.DEFINITION_VERSION AS "definition_version",
    S.PARAMETER_VERSION AS "parameter_version",
    S.SITE_CODE AS "site_code",
    S.HA_GROUP_ID AS "ha_group_id",
    S.HA_ROLE AS "ha_role",
    S.CAMPUS_HOME_ID AS "campus_home_id",
    S.EDGE_SCORE AS "edge_score",
    S.CONNECTIVITY_SCORE AS "connectivity_score",
    S.CONNECTIVITY_REASON_CODE AS "connectivity_reason_code",
    S.AVAILABILITY_STATE AS "availability_state",
    S.DESTINATION_COUNT AS "destination_count",
    S.ACTIVE_PATH_COUNT AS "active_path_count",
    S.STANDBY_PATH_COUNT AS "standby_path_count",
    S.UNRESOLVED_PATH_COUNT AS "unresolved_path_count",
    S.LINK_STATE_MATCH_COUNT AS "link_state_match_count",
    S.LINK_STATE_UNMATCHED_COUNT AS "link_state_unmatched_count",
    S.LOWEST_DESTINATION_ID AS "lowest_destination_id",
    S.LOWEST_PATH_ID AS "lowest_path_id",
    S.LOWEST_DESTINATION_REASON AS "lowest_destination_reason",
    S.LOWEST_PATH_REASON AS "lowest_path_reason",
    S.LOWEST_DESTINATION_CONFIDENCE AS "lowest_destination_confidence",
    S.LOWEST_PATH_CONFIDENCE AS "lowest_path_confidence",
    S.TOPOLOGY_VERSION AS "topology_version",
    S.TOPOLOGY_STATUS AS "topology_status",
    S.ROLLUP_INPUT_HASH AS "rollup_input_hash",
    S.PARAMETER_STATUS AS "parameter_status",
    S.CONFIDENCE AS "confidence",
    S.REASON_CODE AS "reason_code"
FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_EDGE_SCORE AS S
JOIN HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_REPLAY_TICK AS T
  ON T.RUN_KEY = S.RUN_KEY
 AND T.TICK_END_UTC = S.TICK_END_UTC
 AND T.INPUT_CONTEXT_HASH = S.INPUT_CONTEXT_HASH;

CREATE OR REPLACE SECURE VIEW HEALTH_OPS_DB.STG_OBSERVE.V_SF2O_PATH_SCORE COPY GRANTS AS
SELECT
    S.RUN_KEY AS "run_key",
    S.TICK_END_UTC AS "tick_end_utc",
    S.PATH_ID AS "path_id",
    S.INCIDENT_ID AS "incident_id",
    S.DEFINITION_VERSION AS "definition_version",
    S.PARAMETER_VERSION AS "parameter_version",
    S.INPUT_CONTEXT_HASH AS "input_context_hash",
    S.EDGE_ID AS "edge_id",
    S.PATH_SCORE AS "path_score",
    S.VOICE_SCORE AS "voice_score",
    S.VIDEO_SCORE AS "video_score",
    S.TRANSACTIONAL_SCORE AS "transactional_score",
    S.SCORE_COVERAGE AS "score_coverage",
    S.DIRECTION_COVERAGE AS "direction_coverage",
    S.CONFIDENCE AS "confidence",
    S.WORST_METRIC AS "worst_metric",
    S.WORST_DIRECTION AS "worst_direction",
    S.REASON_CODE AS "reason_code",
    S.LEGACY_SCORE_VALUE AS "legacy_score_value",
    S.LEGACY_SCORE_STATUS AS "legacy_score_status",
    S.PARAMETER_STATUS AS "parameter_status",
    S.B9_EDGE_AVG_RX_LATENCY_MS AS "b9_edge_avg_rx_latency_ms",
    S.B9_BASELINE_MEDIAN_MS AS "b9_baseline_median_ms",
    S.B9_LATENCY_RATIO AS "b9_latency_ratio",
    S.B9_CONSECUTIVE_TICKS AS "b9_consecutive_ticks",
    S.B9_STATUS AS "b9_status",
    S.B9_TRIGGERED AS "b9_triggered"
FROM HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_PATH_SCORE AS S
JOIN HEALTH_OPS_DB.STG_OBSERVE.QOE_V2_REPLAY_TICK AS T
  ON T.RUN_KEY = S.RUN_KEY
 AND T.TICK_END_UTC = S.TICK_END_UTC
 AND T.INPUT_CONTEXT_HASH = S.INPUT_CONTEXT_HASH;
