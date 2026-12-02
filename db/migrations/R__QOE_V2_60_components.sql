CREATE TABLE IF NOT EXISTS QOE_V2_COMPONENT_REGISTRY (
    INCIDENT_ID VARCHAR(32) NOT NULL, TICK_END_UTC TIMESTAMP_NTZ, DEFINITION_VERSION VARCHAR(64) NOT NULL,
    PARAMETER_VERSION VARCHAR(64) NOT NULL, INPUT_CONTEXT_HASH VARCHAR(64) NOT NULL, CREATED_AT_UTC TIMESTAMP_NTZ NOT NULL,
    COMPONENT VARCHAR(32) NOT NULL, SOURCE_DATASET_IDS ARRAY NOT NULL, PROVENANCE VARCHAR(24) NOT NULL,
    EVENT_TIME_FIELD VARCHAR(64), HEARTBEAT_GRAIN VARCHAR(32), EXPECTED_INTERVAL_S NUMBER(10,0),
    MAX_AGE_S NUMBER(10,0), ATTRIBUTION_GRAIN VARCHAR(32) NOT NULL, COMPONENT_STATUS VARCHAR(24) NOT NULL,
    SOURCE_REFERENCE VARCHAR(256) NOT NULL, SOURCE_LAYER VARCHAR(32) NOT NULL, SCORE_METHOD VARCHAR(256) NOT NULL,
    SUPPORTED_STATES ARRAY NOT NULL, CONFIDENCE_METHOD VARCHAR(256) NOT NULL, COMPONENT_OWNER VARCHAR(128) NOT NULL,
    READINESS VARCHAR(24) NOT NULL, WEIGHT_PROFILE VARCHAR(64), PARAMETER_STATUS VARCHAR(16) NOT NULL,
    PRIMARY KEY (DEFINITION_VERSION, PARAMETER_VERSION, INPUT_CONTEXT_HASH, COMPONENT)
);

CREATE TABLE IF NOT EXISTS QOE_V2_COMPONENT_SCORE (
    RUN_KEY VARCHAR(64) NOT NULL, INCIDENT_ID VARCHAR(32) NOT NULL, TICK_END_UTC TIMESTAMP_NTZ NOT NULL,
    DEFINITION_VERSION VARCHAR(64) NOT NULL, PARAMETER_VERSION VARCHAR(64) NOT NULL, INPUT_CONTEXT_HASH VARCHAR(64) NOT NULL,
    CREATED_AT_UTC TIMESTAMP_NTZ NOT NULL, SITE_CODE VARCHAR(32), COMPONENT VARCHAR(32) NOT NULL,
    SCORE_VALUE FLOAT, COMPONENT_STATE VARCHAR(32) NOT NULL, PROVENANCE VARCHAR(24) NOT NULL,
    SOURCE_EVENT_TIME_UTC TIMESTAMP_NTZ, AGE_S NUMBER(10,0), EXPECTED_INTERVAL_S NUMBER(10,0),
    MAX_AGE_S NUMBER(10,0), CONFIDENCE FLOAT, REASON_CODE VARCHAR(64) NOT NULL,
    SOURCE_DATASET_ID VARCHAR(32), SOURCE_LAYER VARCHAR(32) NOT NULL, INGEST_RUN_ID VARCHAR(64),
    SOURCE_EVENT_TIME_BOUND_UTC TIMESTAMP_NTZ NOT NULL, FRESHNESS_STATE VARCHAR(24) NOT NULL,
    FRESHNESS_BASIS VARCHAR(32) NOT NULL, AGE_IS_UPPER_BOUND BOOLEAN NOT NULL, PARAMETER_STATUS VARCHAR(16) NOT NULL,
    WEIGHT_PROFILE VARCHAR(64), JOIN_METHOD VARCHAR(64), JOIN_CONFIDENCE NUMBER(5,4),
    ATTRIBUTION_SCOPE VARCHAR(24) NOT NULL, RECORD_GRAIN VARCHAR(16) NOT NULL, SOURCE_SERIES_ID VARCHAR(256) NOT NULL,
    SOURCE_SERIES_SUB_TYPE VARCHAR(64) NOT NULL, SOURCE_DATASET_IDS ARRAY NOT NULL, INGEST_RUN_IDS ARRAY NOT NULL,
    FEATURE_MATERIALIZATION_ID VARCHAR(64), FEATURE_MATERIALIZATION_IDS ARRAY NOT NULL, FEATURE_VERSION VARCHAR(64),
    FEATURE_VERSIONS ARRAY NOT NULL, OPAL_SHA256 VARCHAR(64), REFERENCE_TYPE VARCHAR(128),
    REFERENCE_VERSION VARCHAR(256), REFERENCE_VERSIONS ARRAY NOT NULL, REFERENCE_HASH VARCHAR(64),
    REFERENCE_HASHES ARRAY NOT NULL, INPUT_BINDING_HASHES ARRAY NOT NULL, EVIDENCE VARIANT NOT NULL,
    -- Decision 81: PRIMARY KEY columns are NOT NULL; site-grain rows use '*' for SOURCE_SERIES_ID and SOURCE_SERIES_SUB_TYPE.
    PRIMARY KEY (RUN_KEY, TICK_END_UTC, SITE_CODE, COMPONENT, RECORD_GRAIN, SOURCE_SERIES_ID, SOURCE_SERIES_SUB_TYPE)
);

CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_COMPONENTS(P_RUN_KEY VARCHAR, P_TICK_END_UTC TIMESTAMP_NTZ)
RETURNS VARIANT
LANGUAGE SQL
AS
$$
DECLARE
    v_error_reason VARCHAR;
    v_error_state VARCHAR;
BEGIN
    -- Decision 116: delete this stage's tick first so blocked retries cannot expose stale rows.
    DELETE FROM QOE_V2_COMPONENT_SCORE
    WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC
      AND COMPONENT IN ('NETWORK', 'WIRELESS');

    LET v_run_context VARIANT := (
        SELECT OBJECT_CONSTRUCT_KEEP_NULL(
            'run_count', COUNT(*), 'incident_id', MAX(INCIDENT_ID), 'binding_set', MAX(BINDING_SET),
            'replay_mode', MAX(REPLAY_MODE), 'definition_version', MAX(DEFINITION_VERSION), 'parameter_version', MAX(PARAMETER_VERSION),
            'input_context_hash', MAX(INPUT_CONTEXT_HASH),
            'window_start_utc', MAX(WINDOW_START_UTC), 'window_end_utc', MAX(WINDOW_END_UTC)
        )
        FROM QOE_V2_RUN
        WHERE RUN_KEY = :P_RUN_KEY AND RUN_STATUS = 'VALIDATED'
    );
    LET v_run_count NUMBER := AS_INTEGER(v_run_context:run_count);
    LET v_incident_id VARCHAR := AS_VARCHAR(v_run_context:incident_id);
    LET v_binding_set VARCHAR := AS_VARCHAR(v_run_context:binding_set);
    LET v_replay_mode VARCHAR := AS_VARCHAR(v_run_context:replay_mode);
    LET v_definition_version VARCHAR := AS_VARCHAR(v_run_context:definition_version);
    LET v_parameter_version VARCHAR := AS_VARCHAR(v_run_context:parameter_version);
    LET v_input_context_hash VARCHAR := AS_VARCHAR(v_run_context:input_context_hash);
    LET v_window_start_utc TIMESTAMP_NTZ := TO_TIMESTAMP_NTZ(v_run_context:window_start_utc);
    LET v_window_end_utc TIMESTAMP_NTZ := TO_TIMESTAMP_NTZ(v_run_context:window_end_utc);

    IF (v_run_count <> 1 OR v_binding_set IS NULL) THEN
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'BLOCKED', 'rows_written', 0, 'reason', 'RUN_CONTEXT_MISSING');
    END IF;

    -- Ticks are end-labelled: valid ticks are (WINDOW_START_UTC, WINDOW_END_UTC] on the 5-minute grid (decision 118).
    IF (P_TICK_END_UTC IS NULL OR P_TICK_END_UTC <= v_window_start_utc OR P_TICK_END_UTC > v_window_end_utc
        OR P_TICK_END_UTC <> DATE_TRUNC('MINUTE', P_TICK_END_UTC) OR MOD(DATE_PART('MINUTE', P_TICK_END_UTC), 5) <> 0) THEN
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'BLOCKED', 'rows_written', 0, 'reason', 'TICK_OUTSIDE_RUN_WINDOW');
    END IF;

    -- Effective-dated bindings and parameters resolve at the window start, as context validation does.
    LET v_wireless_binding VARIANT := (
        SELECT OBJECT_CONSTRUCT_KEEP_NULL('row_count', COUNT(*), 'row_hash', MIN(ROW_HASH))
        FROM QOE_V2_INPUT_BINDING
        WHERE BINDING_SET = :v_binding_set AND LOGICAL_INPUT = 'FEAT_WIRELESS_SITE_5M'
          AND EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < EFFECTIVE_TO_UTC)
    );
    IF (AS_INTEGER(v_wireless_binding:row_count) <> 1) THEN
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'BLOCKED', 'rows_written', 0, 'reason', 'WIRELESS_BINDING_MISSING');
    END IF;
    LET v_wireless_table VARCHAR := (
        SELECT PHYSICAL_TABLE
        FROM QOE_V2_INPUT_BINDING
        WHERE BINDING_SET = :v_binding_set AND LOGICAL_INPUT = 'FEAT_WIRELESS_SITE_5M'
          AND EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < EFFECTIVE_TO_UTC)
    );
    LET v_wireless_binding_hash VARCHAR := AS_VARCHAR(v_wireless_binding:row_hash);

    LET v_reference_binding VARIANT := (
        SELECT OBJECT_CONSTRUCT_KEEP_NULL('row_count', COUNT(*), 'row_hash', MIN(ROW_HASH))
        FROM QOE_V2_INPUT_BINDING
        WHERE BINDING_SET = :v_binding_set AND LOGICAL_INPUT = 'REFERENCE_SNAPSHOT'
          AND EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < EFFECTIVE_TO_UTC)
    );
    IF (AS_INTEGER(v_reference_binding:row_count) <> 1) THEN
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'BLOCKED', 'rows_written', 0, 'reason', 'REFERENCE_BINDING_MISSING');
    END IF;
    LET v_reference_table VARCHAR := (
        SELECT PHYSICAL_TABLE
        FROM QOE_V2_INPUT_BINDING
        WHERE BINDING_SET = :v_binding_set AND LOGICAL_INPUT = 'REFERENCE_SNAPSHOT'
          AND EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < EFFECTIVE_TO_UTC)
    );
    LET v_reference_binding_hash VARCHAR := AS_VARCHAR(v_reference_binding:row_hash);

    LET v_lineage_binding VARIANT := (
        SELECT OBJECT_CONSTRUCT_KEEP_NULL('row_count', COUNT(*), 'row_hash', MIN(ROW_HASH))
        FROM QOE_V2_INPUT_BINDING
        WHERE BINDING_SET = :v_binding_set AND LOGICAL_INPUT = 'FEAT_SOURCE_LINEAGE'
          AND EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < EFFECTIVE_TO_UTC)
    );
    IF (AS_INTEGER(v_lineage_binding:row_count) <> 1) THEN
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'BLOCKED', 'rows_written', 0, 'reason', 'LINEAGE_BINDING_MISSING');
    END IF;
    LET v_lineage_table VARCHAR := (
        SELECT PHYSICAL_TABLE
        FROM QOE_V2_INPUT_BINDING
        WHERE BINDING_SET = :v_binding_set AND LOGICAL_INPUT = 'FEAT_SOURCE_LINEAGE'
          AND EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < EFFECTIVE_TO_UTC)
    );
    LET v_lineage_binding_hash VARCHAR := AS_VARCHAR(v_lineage_binding:row_hash);

    LET v_wireless_selector_count NUMBER := (
        SELECT COUNT(*)
        FROM QOE_V2_RUN_FEATURE_SOURCE
        WHERE RUN_KEY = :P_RUN_KEY
          AND FEATURE_TABLE = 'QOE_FEAT_WIRELESS_SITE_5M'
          AND REPLAY_MODE = :v_replay_mode
    );
    LET v_wireless_baseline_pin_count NUMBER := (
        SELECT COUNT(*) FROM QOE_V2_RUN_SOURCE
        WHERE RUN_KEY = :P_RUN_KEY AND SOURCE_INCIDENT_ID = :v_incident_id
          AND SOURCE_DATASET_ID = '41000003' AND ROUTE_ID = 'wireless_ap_baseline_7d'
    );
    LET v_latency_baseline_pin_count NUMBER := (
        SELECT COUNT(*) FROM QOE_V2_RUN_SOURCE
        WHERE RUN_KEY = :P_RUN_KEY AND SOURCE_INCIDENT_ID = :v_incident_id
          AND SOURCE_DATASET_ID = '41000001' AND ROUTE_ID = 'latency_baseline_7d'
    );
    -- Decision 78: a Wireless input problem NULLs only the Wireless rows (with a reason); Network rows are still built.
    LET v_wireless_gate_reason VARCHAR := CASE
        WHEN v_replay_mode = 'as_known' AND v_wireless_selector_count = 0 THEN 'PENDING_ARRIVAL_FIELD'
        WHEN v_wireless_selector_count <> 1 THEN 'WIRELESS_SELECTOR_INVALID'
        WHEN v_wireless_baseline_pin_count = 0 THEN 'BASELINE_NOT_PINNED'
        WHEN v_wireless_baseline_pin_count > 1 THEN 'WIRELESS_BASELINE_PIN_AMBIGUOUS'
        ELSE NULL
    END;

    LET v_wireless_parameters VARIANT := (
        SELECT OBJECT_CONSTRUCT_KEEP_NULL(
            'expected_interval_s', MAX(IFF(PARAMETER_NAME = 'EXPECTED_INTERVAL_S', PARAM_VALUE::NUMBER, NULL)),
            'max_age_s', MAX(IFF(PARAMETER_NAME = 'MAX_AGE_S', PARAM_VALUE::NUMBER, NULL))
        )
        FROM QOE_V2_PARAM_STATE
        WHERE PARAMETER_VERSION = :v_parameter_version
          AND DEFINITION_VERSION = :v_definition_version
          AND PROFILE_KEY = 'poc_default' AND SOURCE_FAMILY = 'WIRELESS' AND GRAIN = 'SITE'
          AND SITE_CODE = '*' AND CLASS_KEY = 'ALL'
          AND APPROVAL_STATUS IN ('APPROVED', 'OWNER_ACCEPTED', 'PROVISIONAL')
          AND EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < EFFECTIVE_TO_UTC)
    );
    LET v_wireless_expected_interval NUMBER := v_wireless_parameters:expected_interval_s::NUMBER;
    LET v_wireless_max_age NUMBER := v_wireless_parameters:max_age_s::NUMBER;

    LET v_wireless_weights VARIANT := (
        -- Each item needs exactly one active, positive weight; otherwise it stays NULL and the score is NULL.
        SELECT OBJECT_CONSTRUCT_KEEP_NULL(
            'client', IFF(COUNT_IF(ITEM_KEY = 'CLIENT') = 1, MAX(IFF(ITEM_KEY = 'CLIENT' AND WEIGHT_VALUE > 0, WEIGHT_VALUE, NULL)), NULL),
            'ap', IFF(COUNT_IF(ITEM_KEY = 'AP') = 1, MAX(IFF(ITEM_KEY = 'AP' AND WEIGHT_VALUE > 0, WEIGHT_VALUE, NULL)), NULL),
            'network_device', IFF(COUNT_IF(ITEM_KEY = 'NETWORK_DEVICE') = 1, MAX(IFF(ITEM_KEY = 'NETWORK_DEVICE' AND WEIGHT_VALUE > 0, WEIGHT_VALUE, NULL)), NULL)
        )
        FROM QOE_V2_PARAM_WEIGHT
        WHERE PARAMETER_VERSION = :v_parameter_version
          AND DEFINITION_VERSION = :v_definition_version
          AND PROFILE_KEY = 'poc_default' AND WEIGHT_LAYER = 'WIRELESS_SUBCOMPONENT'
          AND APPROVAL_STATUS IN ('PROVISIONAL', 'OWNER_ACCEPTED', 'APPROVED')
          AND EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < EFFECTIVE_TO_UTC)
    );
    LET v_wireless_client_weight FLOAT := v_wireless_weights:client::FLOAT;
    LET v_wireless_ap_weight FLOAT := v_wireless_weights:ap::FLOAT;
    LET v_wireless_device_weight FLOAT := v_wireless_weights:network_device::FLOAT;

    LET v_sdwan_parameters VARIANT := (
        SELECT OBJECT_CONSTRUCT_KEEP_NULL(
            'expected_interval_s', MAX(IFF(PARAMETER_NAME = 'EXPECTED_INTERVAL_S', PARAM_VALUE::NUMBER, NULL)),
            'max_age_s', MAX(IFF(PARAMETER_NAME = 'MAX_AGE_S', PARAM_VALUE::NUMBER, NULL))
        )
        FROM QOE_V2_PARAM_STATE
        WHERE PARAMETER_VERSION = :v_parameter_version
          AND DEFINITION_VERSION = :v_definition_version
          AND PROFILE_KEY = 'poc_default' AND SOURCE_FAMILY = 'SDWAN_EDGE' AND GRAIN = 'EDGE'
          AND SITE_CODE = '*' AND CLASS_KEY = 'ALL'
          AND APPROVAL_STATUS IN ('APPROVED', 'OWNER_ACCEPTED', 'PROVISIONAL')
          AND EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < EFFECTIVE_TO_UTC)
    );
    LET v_sdwan_expected_interval NUMBER := v_sdwan_parameters:expected_interval_s::NUMBER;
    LET v_sdwan_max_age NUMBER := v_sdwan_parameters:max_age_s::NUMBER;

    DELETE FROM QOE_V2_COMPONENT_REGISTRY
    WHERE INCIDENT_ID = :v_incident_id
      AND DEFINITION_VERSION = :v_definition_version
      AND PARAMETER_VERSION = :v_parameter_version
      AND INPUT_CONTEXT_HASH = :v_input_context_hash;

    INSERT INTO QOE_V2_COMPONENT_REGISTRY (
        INCIDENT_ID, TICK_END_UTC, DEFINITION_VERSION, PARAMETER_VERSION, INPUT_CONTEXT_HASH, CREATED_AT_UTC,
        COMPONENT, SOURCE_DATASET_IDS, PROVENANCE, EVENT_TIME_FIELD, HEARTBEAT_GRAIN, EXPECTED_INTERVAL_S,
        MAX_AGE_S, ATTRIBUTION_GRAIN, COMPONENT_STATUS, SOURCE_REFERENCE, SOURCE_LAYER, SCORE_METHOD,
        SUPPORTED_STATES, CONFIDENCE_METHOD, COMPONENT_OWNER, READINESS, WEIGHT_PROFILE, PARAMETER_STATUS
    )
    WITH COMPONENT_SEED AS (
        SELECT 'NETWORK'::VARCHAR AS COMPONENT, ARRAY_CONSTRUCT('41000001') AS SOURCE_DATASET_IDS,
               'measured'::VARCHAR AS PROVENANCE, 'TICK_END_UTC'::VARCHAR AS EVENT_TIME_FIELD,
               'SITE'::VARCHAR AS HEARTBEAT_GRAIN, :v_sdwan_expected_interval::NUMBER AS EXPECTED_INTERVAL_S,
               :v_sdwan_max_age::NUMBER AS MAX_AGE_S, 'SITE'::VARCHAR AS ATTRIBUTION_GRAIN, 'ACTIVE'::VARCHAR AS COMPONENT_STATUS,
               'SD-WAN feature measurements; latency baseline joins by approved SITE_CODE/direction/hour'::VARCHAR AS SOURCE_REFERENCE,
               'OBSERVE_FEATURE'::VARCHAR AS SOURCE_LAYER,
               'SITE_NETWORK_SCORE; worst SD-WAN availability and quality state'::VARCHAR AS SCORE_METHOD,
               ARRAY_CONSTRUCT('UNAVAILABLE_SUSPECTED', 'CRITICAL', 'DEGRADED', 'UNKNOWN', 'FLAPPING', 'STALE', 'HEALTHY', 'MEASURED', 'NOT_INSTRUMENTED', 'NO_DATA') AS SUPPORTED_STATES,
               'network confidence from site-network rollup; state is worst availability/quality'::VARCHAR AS CONFIDENCE_METHOD,
               'QoE model owner'::VARCHAR AS COMPONENT_OWNER, 'READY'::VARCHAR AS READINESS, 'poc_default'::VARCHAR AS WEIGHT_PROFILE
        UNION ALL
        SELECT 'WIRELESS', ARRAY_CONSTRUCT('41000003'), 'measured', 'TICK_END_UTC', 'SITE',
               :v_wireless_expected_interval::NUMBER, :v_wireless_max_age::NUMBER, 'SITE', 'ACTIVE',
               'QOE_FEAT_WIRELESS_SITE_5M and wireless_ap_baseline_7d; exclude stale Wireless_v2/Site_Health_Summary 41000029',
               'OBSERVE_FEATURE+REFERENCE', 'AP/client/network-device 0-10 sub-scores; provisional weighted score; B13 state',
               ARRAY_CONSTRUCT('UNAVAILABLE_SUSPECTED', 'DEGRADED', 'UNKNOWN', 'STALE', 'MEASURED', 'NO_DATA', 'PENDING'),
               'measured-subcomponent coverage x bucket-bound freshness', 'QoE model owner', 'PARTIAL', 'poc_default'
        UNION ALL
        SELECT 'IDENTITY', ARRAY_CONSTRUCT('41000020'), 'synthetic_probe', 'TEST_TIME_UTC', 'SCOUT_TEST',
               NULL::NUMBER, NULL::NUMBER, 'SITE', 'DEFERRED',
               'ControlUp Entra_ID 41000020; deferred by owner decision 68; historical lockout remains blocked',
               'OBSERVE_FEATURE+REFERENCE', 'deferred; no synthetic score in incident-only POC',
               ARRAY_CONSTRUCT('PENDING', 'NO_DATA'), 'not measured in current POC', 'QoE model owner', 'DEFERRED', NULL::VARCHAR
        UNION ALL
        SELECT 'APPLICATIONS', ARRAY_CONSTRUCT('41000021'), 'synthetic_probe', 'TEST_TIME_UTC', 'SCOUT_TEST',
               NULL::NUMBER, NULL::NUMBER, 'SITE', 'DEFERRED',
               'ControlUp Net_HTTP 41000021; deferred by owner decision 68; no application score in current POC',
               'OBSERVE_FEATURE+REFERENCE', 'deferred; no Net_HTTP component score in incident-only POC',
               ARRAY_CONSTRUCT('PENDING', 'NO_DATA'), 'not measured in current POC', 'QoE model owner', 'DEFERRED', NULL::VARCHAR
        UNION ALL
        SELECT 'VOICE_TEAMS', ARRAY_CONSTRUCT(), 'derived', NULL::VARCHAR, NULL::VARCHAR,
               NULL::NUMBER, NULL::NUMBER, 'SITE', 'INTERIM',
               'Voice/Teams remains interim/deferred in this static POC',
               'EXTERNAL_CONTEXT', 'deferred; no selected interim source or numeric score',
               ARRAY_CONSTRUCT('PENDING', 'NO_DATA'), 'not applicable while deferred', 'QoE model owner', 'INTERIM', NULL::VARCHAR
    )
    SELECT :v_incident_id, NULL::TIMESTAMP_NTZ, :v_definition_version, :v_parameter_version, :v_input_context_hash,
           CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ,
           S.COMPONENT, S.SOURCE_DATASET_IDS, S.PROVENANCE, S.EVENT_TIME_FIELD, S.HEARTBEAT_GRAIN, S.EXPECTED_INTERVAL_S,
           S.MAX_AGE_S, S.ATTRIBUTION_GRAIN, S.COMPONENT_STATUS, S.SOURCE_REFERENCE, S.SOURCE_LAYER, S.SCORE_METHOD,
           S.SUPPORTED_STATES, S.CONFIDENCE_METHOD, S.COMPONENT_OWNER, S.READINESS, S.WEIGHT_PROFILE, 'PROVISIONAL'
    FROM COMPONENT_SEED S;

    INSERT INTO QOE_V2_COMPONENT_SCORE (
        RUN_KEY, INCIDENT_ID, TICK_END_UTC, DEFINITION_VERSION,
        PARAMETER_VERSION, INPUT_CONTEXT_HASH, CREATED_AT_UTC, SITE_CODE,
        COMPONENT, SCORE_VALUE, COMPONENT_STATE, PROVENANCE,
        SOURCE_EVENT_TIME_UTC, AGE_S, EXPECTED_INTERVAL_S, MAX_AGE_S,
        CONFIDENCE, REASON_CODE, SOURCE_DATASET_ID, SOURCE_LAYER,
        INGEST_RUN_ID, SOURCE_EVENT_TIME_BOUND_UTC, FRESHNESS_STATE, FRESHNESS_BASIS,
        AGE_IS_UPPER_BOUND, PARAMETER_STATUS, WEIGHT_PROFILE, JOIN_METHOD,
        JOIN_CONFIDENCE, ATTRIBUTION_SCOPE, RECORD_GRAIN, SOURCE_SERIES_ID,
        SOURCE_SERIES_SUB_TYPE, SOURCE_DATASET_IDS, INGEST_RUN_IDS, FEATURE_MATERIALIZATION_ID,
        FEATURE_MATERIALIZATION_IDS, FEATURE_VERSION, FEATURE_VERSIONS, OPAL_SHA256,
        REFERENCE_TYPE, REFERENCE_VERSION, REFERENCE_VERSIONS, REFERENCE_HASH,
        REFERENCE_HASHES, INPUT_BINDING_HASHES, EVIDENCE
    )
    WITH NETWORK_SCOPE AS (
        SELECT S.SITE_CODE
        FROM QOE_V2_SITE_NETWORK_SCORE S
        WHERE S.RUN_KEY = :P_RUN_KEY AND S.TICK_END_UTC = :P_TICK_END_UTC AND S.INPUT_CONTEXT_HASH = :v_input_context_hash
        UNION
        SELECT S.SITE_CODE
        FROM QOE_V2_SITE_STATE S
        WHERE S.RUN_KEY = :P_RUN_KEY AND S.TICK_END_UTC = :P_TICK_END_UTC AND S.INPUT_CONTEXT_HASH = :v_input_context_hash
          AND S.DEVICE_FAMILY IN ('SDWAN_EDGE', 'SDWAN_LINK')
    ),
    NETWORK_STATES AS (
        SELECT S.SITE_CODE, S.SITE_FAMILY_STATE AS COMPONENT_STATE
        FROM QOE_V2_SITE_STATE S
        WHERE S.RUN_KEY = :P_RUN_KEY AND S.TICK_END_UTC = :P_TICK_END_UTC AND S.INPUT_CONTEXT_HASH = :v_input_context_hash
          AND S.DEVICE_FAMILY IN ('SDWAN_EDGE', 'SDWAN_LINK') AND S.SITE_FAMILY_STATE IS NOT NULL
        UNION ALL
        -- Quality rows without a resolved SITE_CODE are not attributed to any site.
        SELECT Q.SITE_CODE, Q.QUALITY_STATE
        FROM QOE_V2_QUALITY_STATE Q
        WHERE Q.RUN_KEY = :P_RUN_KEY AND Q.TICK_END_UTC = :P_TICK_END_UTC AND Q.INPUT_CONTEXT_HASH = :v_input_context_hash
          AND Q.ENTITY_GRAIN IN ('EDGE', 'SITE') AND Q.SITE_CODE IS NOT NULL
    ),
    NETWORK_WORST_STATE AS (
        -- Worst state wins; availability precedence follows stage 20, and quality CRITICAL ranks between UNAVAILABLE_SUSPECTED and DEGRADED.
        SELECT SITE_CODE,
               MAX_BY(COMPONENT_STATE, CASE COMPONENT_STATE
                   WHEN 'UNAVAILABLE_SUSPECTED' THEN 9
                   WHEN 'CRITICAL' THEN 8
                   WHEN 'DEGRADED' THEN 7
                   WHEN 'UNKNOWN' THEN 6
                   WHEN 'FLAPPING' THEN 5
                   WHEN 'STALE' THEN 4
                   WHEN 'HEALTHY' THEN 3
                   WHEN 'MEASURED' THEN 2
                   WHEN 'NOT_INSTRUMENTED' THEN 1
                   ELSE 0
               END) AS COMPONENT_STATE
        FROM NETWORK_STATES
        GROUP BY SITE_CODE
    ),
    EDGE_SITES AS (
        -- Campus sites are scored from their home edge by stage 52, so their freshness follows that edge too.
        SELECT T.ENTITY_ID AS EDGE_ID, T.SITE_CODE
        FROM QOE_V2_TOPOLOGY T
        WHERE T.RUN_KEY = :P_RUN_KEY AND T.INPUT_CONTEXT_HASH = :v_input_context_hash
          AND T.TOPOLOGY_GRAIN = 'EDGE' AND T.SITE_CODE IS NOT NULL
        UNION
        SELECT T.CAMPUS_HOME_ID, T.SITE_CODE
        FROM QOE_V2_TOPOLOGY T
        WHERE T.RUN_KEY = :P_RUN_KEY AND T.INPUT_CONTEXT_HASH = :v_input_context_hash
          AND T.TOPOLOGY_GRAIN = 'SITE' AND T.CAMPUS_HOME_ID IS NOT NULL AND T.SITE_CODE IS NOT NULL
    ),
    NETWORK_FRESHNESS AS (
        SELECT E.SITE_CODE, MAX(A.AGE_S) AS AGE_S, MIN(A.LAST_SUCCESS_TS_UTC) AS SOURCE_EVENT_TIME_UTC
        FROM QOE_V2_AVAILABILITY A
        JOIN EDGE_SITES E ON E.EDGE_ID = A.ENTITY_ID
        WHERE A.RUN_KEY = :P_RUN_KEY AND A.TICK_END_UTC = :P_TICK_END_UTC AND A.INPUT_CONTEXT_HASH = :v_input_context_hash
          AND A.ENTITY_GRAIN = 'EDGE'
        GROUP BY E.SITE_CODE
    ),
    -- Set-valued provenance arrays are ordered so identical inputs give identical rows (replay snapshot hashes).
    NETWORK_REFERENCE AS (
        SELECT MAX(REF.REFERENCE_VERSION) AS REFERENCE_VERSION,
               ARRAY_AGG(DISTINCT REF.SOURCE_PAYLOAD_HASH) WITHIN GROUP (ORDER BY REF.SOURCE_PAYLOAD_HASH) AS REFERENCE_HASHES
        FROM IDENTIFIER(:v_reference_table) REF
        JOIN QOE_V2_RUN_SOURCE RS
              ON RS.RUN_KEY = :P_RUN_KEY
             AND RS.SOURCE_INCIDENT_ID = :v_incident_id
             AND RS.SOURCE_DATASET_ID = REF.SOURCE_DATASET_ID
             AND RS.ROUTE_ID = REF.REFERENCE_TYPE
             AND RS.SOURCE_RUN_ID = REF.SOURCE_RUN_ID
             AND RS.MANIFEST_VERSION = REF.MANIFEST_VERSION
             AND RS.SOURCE_INCIDENT_ID = REF.INCIDENT_ID
             AND RS.REQUEST_WINDOW_START = REF.REQUEST_WINDOW_START
             AND RS.REQUEST_WINDOW_END = REF.REQUEST_WINDOW_END
             AND RS.SCOPE_HASH = REF.SCOPE_HASH
             AND RS.SCOPE_VERSION = REF.SCOPE_VERSION
             AND RS.SCOPE_KIND = REF.SCOPE_KIND
             AND RS.CONTEXT_HASH = REF.CONTEXT_HASH
             AND REF._INGEST_TS <= RS.INGEST_CUTOFF_UTC
             AND REF.EFFECTIVE_FROM_UTC = RS.REQUEST_WINDOW_START
             AND REF.EFFECTIVE_TO_UTC = RS.REQUEST_WINDOW_END
        WHERE REF.SOURCE_DATASET_ID = '41000001'
          AND REF.REFERENCE_TYPE = 'latency_baseline_7d'
          AND :v_latency_baseline_pin_count = 1
    ),
    NETWORK_LINEAGE AS (
        SELECT
            (SELECT COALESCE(ARRAY_AGG(DISTINCT RS.SOURCE_RUN_ID) WITHIN GROUP (ORDER BY RS.SOURCE_RUN_ID), ARRAY_CONSTRUCT())
             FROM QOE_V2_RUN_SOURCE RS
             WHERE RS.RUN_KEY = :P_RUN_KEY AND RS.SOURCE_DATASET_ID = '41000001') AS INGEST_RUN_IDS,
            (SELECT COALESCE(ARRAY_AGG(DISTINCT FS.FEATURE_MATERIALIZATION_ID) WITHIN GROUP (ORDER BY FS.FEATURE_MATERIALIZATION_ID), ARRAY_CONSTRUCT())
             FROM QOE_V2_RUN_FEATURE_SOURCE FS
             WHERE FS.RUN_KEY = :P_RUN_KEY
               AND FS.FEATURE_TABLE IN ('QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M', 'QOE_FEAT_SDWAN_LINK_5M', 'QOE_FEAT_SDWAN_PATH_5M')) AS FEATURE_MATERIALIZATION_IDS,
            (SELECT COALESCE(ARRAY_AGG(DISTINCT FS.FEATURE_VERSION) WITHIN GROUP (ORDER BY FS.FEATURE_VERSION), ARRAY_CONSTRUCT())
             FROM QOE_V2_RUN_FEATURE_SOURCE FS
             WHERE FS.RUN_KEY = :P_RUN_KEY
               AND FS.FEATURE_TABLE IN ('QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M', 'QOE_FEAT_SDWAN_LINK_5M', 'QOE_FEAT_SDWAN_PATH_5M')) AS FEATURE_VERSIONS
    )
    SELECT :P_RUN_KEY, :v_incident_id, :P_TICK_END_UTC, :v_definition_version,
           :v_parameter_version, :v_input_context_hash, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ, N.SITE_CODE,
           'NETWORK', S.NETWORK_SCORE, COALESCE(W.COMPONENT_STATE, IFF(S.NETWORK_SCORE IS NULL, 'NO_DATA', 'UNKNOWN')), 'measured',
           F.SOURCE_EVENT_TIME_UTC, F.AGE_S, :v_sdwan_expected_interval, :v_sdwan_max_age,
           S.CONFIDENCE, COALESCE(S.REASON_CODE, 'NETWORK_ROLLUP_MISSING'), '41000001', 'OBSERVE_FEATURE',
           NULL, :P_TICK_END_UTC,
           CASE
               WHEN S.NETWORK_SCORE IS NULL OR F.AGE_S IS NULL THEN 'NO_DATA'
               WHEN F.AGE_S > :v_sdwan_max_age THEN 'STALE'
               ELSE 'MEASURED'
           END,
           'OLDEST_EDGE_HEARTBEAT',
           FALSE, COALESCE(S.PARAMETER_STATUS, 'PROVISIONAL'), 'poc_default', 'SITE_NETWORK_ROLLUP',
           NULL, 'FACILITY', 'SITE', '*',
           '*', ARRAY_CONSTRUCT('41000001'), L.INGEST_RUN_IDS, NULL,
           L.FEATURE_MATERIALIZATION_IDS, NULL, L.FEATURE_VERSIONS, NULL,
           'latency_baseline_7d', R.REFERENCE_VERSION, ARRAY_CONSTRUCT_COMPACT(R.REFERENCE_VERSION), NULL,
           COALESCE(R.REFERENCE_HASHES, ARRAY_CONSTRUCT()), ARRAY_CONSTRUCT(:v_reference_binding_hash, :v_lineage_binding_hash),
           OBJECT_CONSTRUCT_KEEP_NULL(
               'network_score', S.NETWORK_SCORE,
               'network_rollup_reason', S.REASON_CODE,
               'state', W.COMPONENT_STATE,
               'age_s', F.AGE_S,
               'expected_interval_s', :v_sdwan_expected_interval,
               'max_age_s', :v_sdwan_max_age,
               'latency_baseline_pin_count', :v_latency_baseline_pin_count,
               'parameter_status', S.PARAMETER_STATUS
           )
    FROM NETWORK_SCOPE N
    LEFT JOIN QOE_V2_SITE_NETWORK_SCORE S
      ON S.RUN_KEY = :P_RUN_KEY AND S.TICK_END_UTC = :P_TICK_END_UTC
     AND S.INPUT_CONTEXT_HASH = :v_input_context_hash AND S.SITE_CODE = N.SITE_CODE
    LEFT JOIN NETWORK_WORST_STATE W ON W.SITE_CODE = N.SITE_CODE
    LEFT JOIN NETWORK_FRESHNESS F ON F.SITE_CODE = N.SITE_CODE
    CROSS JOIN NETWORK_REFERENCE R
    CROSS JOIN NETWORK_LINEAGE L;

    INSERT INTO QOE_V2_COMPONENT_SCORE (
        RUN_KEY, INCIDENT_ID, TICK_END_UTC, DEFINITION_VERSION,
        PARAMETER_VERSION, INPUT_CONTEXT_HASH, CREATED_AT_UTC, SITE_CODE,
        COMPONENT, SCORE_VALUE, COMPONENT_STATE, PROVENANCE,
        SOURCE_EVENT_TIME_UTC, AGE_S, EXPECTED_INTERVAL_S, MAX_AGE_S,
        CONFIDENCE, REASON_CODE, SOURCE_DATASET_ID, SOURCE_LAYER,
        INGEST_RUN_ID, SOURCE_EVENT_TIME_BOUND_UTC, FRESHNESS_STATE, FRESHNESS_BASIS,
        AGE_IS_UPPER_BOUND, PARAMETER_STATUS, WEIGHT_PROFILE, JOIN_METHOD,
        JOIN_CONFIDENCE, ATTRIBUTION_SCOPE, RECORD_GRAIN, SOURCE_SERIES_ID,
        SOURCE_SERIES_SUB_TYPE, SOURCE_DATASET_IDS, INGEST_RUN_IDS, FEATURE_MATERIALIZATION_ID,
        FEATURE_MATERIALIZATION_IDS, FEATURE_VERSION, FEATURE_VERSIONS, OPAL_SHA256,
        REFERENCE_TYPE, REFERENCE_VERSION, REFERENCE_VERSIONS, REFERENCE_HASH,
        REFERENCE_HASHES, INPUT_BINDING_HASHES, EVIDENCE
    )
    WITH FEATURE_SELECTORS AS (
        SELECT FS.*
        FROM QOE_V2_RUN_FEATURE_SOURCE FS
        WHERE FS.RUN_KEY = :P_RUN_KEY
          AND FS.FEATURE_TABLE = 'QOE_FEAT_WIRELESS_SITE_5M'
          AND FS.REPLAY_MODE = :v_replay_mode
          AND :v_wireless_selector_count = 1
    ),
    BASELINE AS (
        SELECT REF.REFERENCE_VALUE:site_code::VARCHAR AS SITE_CODE,
               REF.REFERENCE_VALUE:median::FLOAT AS BASELINE_MEDIAN,
               REF.REFERENCE_VERSION,
               REF.SOURCE_PAYLOAD_HASH,
               REF.SOURCE_RUN_ID
        FROM IDENTIFIER(:v_reference_table) REF
        JOIN QOE_V2_RUN_SOURCE RS
              ON RS.RUN_KEY = :P_RUN_KEY
             AND RS.SOURCE_INCIDENT_ID = :v_incident_id
             AND RS.SOURCE_DATASET_ID = REF.SOURCE_DATASET_ID
             AND RS.ROUTE_ID = REF.REFERENCE_TYPE
             AND RS.SOURCE_RUN_ID = REF.SOURCE_RUN_ID
             AND RS.MANIFEST_VERSION = REF.MANIFEST_VERSION
             AND RS.SOURCE_INCIDENT_ID = REF.INCIDENT_ID
             AND RS.REQUEST_WINDOW_START = REF.REQUEST_WINDOW_START
             AND RS.REQUEST_WINDOW_END = REF.REQUEST_WINDOW_END
             AND RS.SCOPE_HASH = REF.SCOPE_HASH
             AND RS.SCOPE_VERSION = REF.SCOPE_VERSION
             AND RS.SCOPE_KIND = REF.SCOPE_KIND
             AND RS.CONTEXT_HASH = REF.CONTEXT_HASH
             AND REF._INGEST_TS <= RS.INGEST_CUTOFF_UTC
             AND REF.EFFECTIVE_FROM_UTC = RS.REQUEST_WINDOW_START
             AND REF.EFFECTIVE_TO_UTC = RS.REQUEST_WINDOW_END
        WHERE REF.SOURCE_DATASET_ID = '41000003'
          AND REF.REFERENCE_TYPE = 'wireless_ap_baseline_7d'
          AND :v_wireless_baseline_pin_count = 1
    ),
    FEATURE_LINEAGE AS (
        SELECT L.FEATURE_MATERIALIZATION_ID, MIN(L.INGEST_RUN_ID) AS INGEST_RUN_ID
        FROM IDENTIFIER(:v_lineage_table) L
        JOIN FEATURE_SELECTORS FS
          ON FS.FEATURE_MATERIALIZATION_ID = L.FEATURE_MATERIALIZATION_ID
         AND FS.FEATURE_TABLE = L.FEATURE_TABLE
         AND FS.FEATURE_VERSION = L.FEATURE_VERSION
         AND FS.OPAL_SHA256 = L.OPAL_SHA256
         AND FS.FEATURE_CONTEXT_HASH = L.FEATURE_CONTEXT_HASH
        JOIN QOE_V2_RUN_SOURCE RS
          ON RS.RUN_KEY = FS.RUN_KEY
         AND RS.SOURCE_DATASET_ID = L.SOURCE_DATASET_ID
         AND RS.ROUTE_ID = L.ROUTE
         AND RS.SCOPE_KIND = L.SCOPE_KIND
         AND RS.SCOPE_VERSION = L.SCOPE_VERSION
         AND RS.SCOPE_HASH = L.SCOPE_HASH
         AND RS.CONTEXT_HASH = L.CONTEXT_HASH
         AND RS.SOURCE_RUN_ID = L.INGEST_RUN_ID
        WHERE L.SOURCE_DATASET_ID = '41000003'
        GROUP BY L.FEATURE_MATERIALIZATION_ID
    ),
    FEATURE_INPUT AS (
        -- End-labelled buckets: the selector window holds BUCKET_END_UTC in (start, end] (decision 118).
        SELECT F.SITE_CODE, F.AP_DEVICE_COUNT, F.WIRELESS_CLIENT_COUNT, F.WIRELESS_CLIENT_GOOD_HEALTH_COUNT, F.CLIENT_HEALTH_GOOD_COUNT,
               F.NETWORK_DEVICE_COUNT, F.NETWORK_DEVICE_GOOD_HEALTH_COUNT, F.AP_DEVICE_GOOD_HEALTH_COUNT,
               F.P1_ISSUE_COUNT, F.P2_ISSUE_COUNT, F.CLIENT_COUNT, F.BUCKET_START_UTC, F.TICK_END_UTC AS FEATURE_TICK_END_UTC,
               FS.FEATURE_MATERIALIZATION_ID AS SELECTED_MATERIALIZATION_ID,
               FS.FEATURE_VERSION AS SELECTED_FEATURE_VERSION, FS.OPAL_SHA256 AS SELECTED_OPAL_SHA256,
               FL.INGEST_RUN_ID
        FROM IDENTIFIER(:v_wireless_table) F
        JOIN FEATURE_SELECTORS FS
          ON F.FEATURE_MATERIALIZATION_ID = FS.FEATURE_MATERIALIZATION_ID
         AND F.INCIDENT_ID = FS.INCIDENT_ID
         AND F.REPLAY_MODE = FS.REPLAY_MODE
         AND F.FEATURE_VERSION = FS.FEATURE_VERSION
         AND F.OPAL_SHA256 = FS.OPAL_SHA256
         AND F.CONTEXT_HASH = FS.FEATURE_CONTEXT_HASH
         AND F.SCOPE_HASH = FS.SCOPE_HASH
         AND F.BUCKET_END_UTC > FS.FEATURE_WINDOW_START_UTC
         AND F.BUCKET_END_UTC <= FS.FEATURE_WINDOW_END_UTC
        LEFT JOIN FEATURE_LINEAGE FL
          ON FL.FEATURE_MATERIALIZATION_ID = FS.FEATURE_MATERIALIZATION_ID
        WHERE F.INCIDENT_ID = :v_incident_id
          AND F.TICK_END_UTC = :P_TICK_END_UTC
          AND F.SITE_CODE IS NOT NULL
          -- Empty buckets (no polls) carry timestamps but no measurement; they stay no-data rows.
          AND F.N_SITE_SAMPLES > 0
    ),
    SITE_ROSTER AS (
        SELECT SITE_CODE FROM BASELINE WHERE SITE_CODE IS NOT NULL
        UNION
        SELECT SITE_CODE FROM FEATURE_INPUT
        UNION
        SELECT SITE_CODE FROM QOE_V2_SITE_STATE
        WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC
          AND INPUT_CONTEXT_HASH = :v_input_context_hash AND DEVICE_FAMILY = 'WIRELESS'
    ),
    SCORES AS (
        SELECT R.SITE_CODE, B.BASELINE_MEDIAN, B.REFERENCE_VERSION,
               B.SOURCE_PAYLOAD_HASH AS BASELINE_HASH, B.SOURCE_RUN_ID AS BASELINE_INGEST_RUN_ID,
               F.AP_DEVICE_COUNT, F.AP_DEVICE_GOOD_HEALTH_COUNT, F.WIRELESS_CLIENT_COUNT, F.WIRELESS_CLIENT_GOOD_HEALTH_COUNT, F.CLIENT_HEALTH_GOOD_COUNT,
               F.NETWORK_DEVICE_COUNT, F.NETWORK_DEVICE_GOOD_HEALTH_COUNT, F.P1_ISSUE_COUNT, F.P2_ISSUE_COUNT,
               F.CLIENT_COUNT, F.FEATURE_TICK_END_UTC, F.SELECTED_MATERIALIZATION_ID,
               F.SELECTED_FEATURE_VERSION, F.SELECTED_OPAL_SHA256, F.INGEST_RUN_ID,
               IFF(F.FEATURE_TICK_END_UTC IS NOT NULL, DATEDIFF('SECOND', F.BUCKET_START_UTC, F.FEATURE_TICK_END_UTC), NULL) AS AGE_UPPER_BOUND_S,
               W.SITE_FAMILY_STATE AS WIRELESS_SITE_STATE, W.REASON_CODE AS SITE_STATE_REASON,
               IFF(F.AP_DEVICE_COUNT IS NOT NULL AND B.BASELINE_MEDIAN > 0,
                   LEAST(10.0, 10.0 * F.AP_DEVICE_COUNT / B.BASELINE_MEDIAN), NULL) AS AP_SCORE,
               -- Client health compares wireless clients with healthy wireless clients (same population).
               IFF(F.WIRELESS_CLIENT_COUNT > 0 AND F.WIRELESS_CLIENT_GOOD_HEALTH_COUNT IS NOT NULL,
                   10.0 * F.WIRELESS_CLIENT_GOOD_HEALTH_COUNT / F.WIRELESS_CLIENT_COUNT, NULL) AS CLIENT_SCORE,
               IFF(F.NETWORK_DEVICE_COUNT > 0 AND F.NETWORK_DEVICE_GOOD_HEALTH_COUNT IS NOT NULL,
                   10.0 * F.NETWORK_DEVICE_GOOD_HEALTH_COUNT / F.NETWORK_DEVICE_COUNT, NULL) AS DEVICE_SCORE
        FROM SITE_ROSTER R
        LEFT JOIN BASELINE B ON B.SITE_CODE = R.SITE_CODE
        LEFT JOIN FEATURE_INPUT F ON F.SITE_CODE = R.SITE_CODE
        LEFT JOIN QOE_V2_SITE_STATE W
          ON W.RUN_KEY = :P_RUN_KEY
         AND W.TICK_END_UTC = :P_TICK_END_UTC
         AND W.INPUT_CONTEXT_HASH = :v_input_context_hash
         AND W.SITE_CODE = R.SITE_CODE
         AND W.DEVICE_FAMILY = 'WIRELESS'
    )
    SELECT :P_RUN_KEY, :v_incident_id, :P_TICK_END_UTC, :v_definition_version,
           :v_parameter_version, :v_input_context_hash, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ, S.SITE_CODE,
           'WIRELESS',
           IFF(:v_wireless_gate_reason IS NULL
               AND :v_wireless_client_weight IS NOT NULL AND :v_wireless_ap_weight IS NOT NULL AND :v_wireless_device_weight IS NOT NULL,
               (IFF(S.CLIENT_SCORE IS NOT NULL, S.CLIENT_SCORE * :v_wireless_client_weight, 0)
                + IFF(S.AP_SCORE IS NOT NULL, S.AP_SCORE * :v_wireless_ap_weight, 0)
                + IFF(S.DEVICE_SCORE IS NOT NULL, S.DEVICE_SCORE * :v_wireless_device_weight, 0))
               / NULLIF(IFF(S.CLIENT_SCORE IS NOT NULL, :v_wireless_client_weight, 0)
                        + IFF(S.AP_SCORE IS NOT NULL, :v_wireless_ap_weight, 0)
                        + IFF(S.DEVICE_SCORE IS NOT NULL, :v_wireless_device_weight, 0), 0), NULL),
           CASE
               WHEN :v_wireless_gate_reason = 'PENDING_ARRIVAL_FIELD' THEN 'PENDING'
               WHEN :v_wireless_gate_reason IS NOT NULL THEN 'UNKNOWN'
               WHEN S.FEATURE_TICK_END_UTC IS NULL THEN 'NO_DATA'
               ELSE COALESCE(S.WIRELESS_SITE_STATE, 'UNKNOWN')
           END,
           'measured',
           NULL, S.AGE_UPPER_BOUND_S, :v_wireless_expected_interval, :v_wireless_max_age,
           IFF(S.FEATURE_TICK_END_UTC IS NULL OR :v_wireless_gate_reason IS NOT NULL, NULL,
               ((IFF(S.AP_SCORE IS NOT NULL, 1, 0) + IFF(S.CLIENT_SCORE IS NOT NULL, 1, 0) + IFF(S.DEVICE_SCORE IS NOT NULL, 1, 0)) / 3.0)
               * IFF(S.AGE_UPPER_BOUND_S <= :v_wireless_max_age, 1.0, 0.0)),
           CASE
               WHEN :v_wireless_gate_reason IS NOT NULL THEN :v_wireless_gate_reason
               WHEN S.FEATURE_TICK_END_UTC IS NULL THEN 'NO_WIRELESS_FEATURE_ROW'
               WHEN :v_wireless_client_weight IS NULL OR :v_wireless_ap_weight IS NULL OR :v_wireless_device_weight IS NULL THEN 'WEIGHT_PARAMETERS_INVALID'
               WHEN S.AP_SCORE IS NULL AND S.CLIENT_SCORE IS NULL AND S.DEVICE_SCORE IS NULL THEN 'WIRELESS_SUBSCORES_MISSING'
               WHEN S.BASELINE_MEDIAN IS NULL AND S.AP_DEVICE_COUNT IS NOT NULL THEN 'BASELINE_MISSING'
               WHEN S.WIRELESS_SITE_STATE IS NULL THEN COALESCE(S.SITE_STATE_REASON, 'WIRELESS_STATE_MISSING')
               ELSE 'SOURCE_EVENT_TIME_NOT_EXPOSED'
           END,
           '41000003', 'OBSERVE_FEATURE',
           S.INGEST_RUN_ID, :P_TICK_END_UTC,
           CASE
               WHEN :v_wireless_gate_reason = 'PENDING_ARRIVAL_FIELD' THEN 'PENDING'
               WHEN :v_wireless_gate_reason IS NOT NULL THEN 'UNKNOWN'
               WHEN S.FEATURE_TICK_END_UTC IS NULL THEN 'NO_DATA'
               WHEN S.AGE_UPPER_BOUND_S > :v_wireless_max_age THEN 'STALE'
               ELSE 'MEASURED'
           END,
           CASE
               WHEN S.FEATURE_TICK_END_UTC IS NOT NULL THEN 'BUCKET_BOUND'
               WHEN :v_wireless_gate_reason = 'PENDING_ARRIVAL_FIELD' THEN 'ARRIVAL_PENDING'
               ELSE 'NO_SOURCE_ROW'
           END,
           S.FEATURE_TICK_END_UTC IS NOT NULL, 'PROVISIONAL', 'poc_default', 'DIRECT_SITE_CODE',
           1.0, 'FACILITY', 'SITE', '*',
           '*', ARRAY_CONSTRUCT('41000003'), ARRAY_CONSTRUCT_COMPACT(S.INGEST_RUN_ID, S.BASELINE_INGEST_RUN_ID), S.SELECTED_MATERIALIZATION_ID,
           ARRAY_CONSTRUCT_COMPACT(S.SELECTED_MATERIALIZATION_ID), S.SELECTED_FEATURE_VERSION, ARRAY_CONSTRUCT_COMPACT(S.SELECTED_FEATURE_VERSION), S.SELECTED_OPAL_SHA256,
           'wireless_ap_baseline_7d', S.REFERENCE_VERSION, ARRAY_CONSTRUCT_COMPACT(S.REFERENCE_VERSION), S.BASELINE_HASH,
           ARRAY_CONSTRUCT_COMPACT(S.BASELINE_HASH), ARRAY_CONSTRUCT(:v_wireless_binding_hash, :v_reference_binding_hash, :v_lineage_binding_hash),
           OBJECT_CONSTRUCT_KEEP_NULL(
               'ap_device_count', S.AP_DEVICE_COUNT,
               'ap_device_good_health_count', S.AP_DEVICE_GOOD_HEALTH_COUNT,
               'client_count', S.CLIENT_COUNT,
               'baseline_median', S.BASELINE_MEDIAN,
               'ap_score', S.AP_SCORE,
               'wireless_client_count', S.WIRELESS_CLIENT_COUNT,
               'wireless_client_good_health_count', S.WIRELESS_CLIENT_GOOD_HEALTH_COUNT,
               'client_health_good_count', S.CLIENT_HEALTH_GOOD_COUNT,
               'client_score', S.CLIENT_SCORE,
               'network_device_count', S.NETWORK_DEVICE_COUNT,
               'network_device_good_health_count', S.NETWORK_DEVICE_GOOD_HEALTH_COUNT,
               'network_device_score', S.DEVICE_SCORE,
               'p1_issue_count', S.P1_ISSUE_COUNT,
               'p2_issue_count', S.P2_ISSUE_COUNT,
               'issue_penalty', NULL,
               'issue_penalty_status', 'UNFILLED',
               'source_event_time_limit', 'SOURCE_EVENT_TIME_NOT_EXPOSED',
               'freshness_upper_bound_s', S.AGE_UPPER_BOUND_S,
               'freshness_basis', IFF(S.FEATURE_TICK_END_UTC IS NOT NULL, 'BUCKET_BOUND', 'NO_SOURCE_ROW'),
               'exact_source_event_time_available', FALSE,
               'wireless_v2_excluded', TRUE,
               'wireless_selector_count', :v_wireless_selector_count,
               'wireless_baseline_pin_count', :v_wireless_baseline_pin_count,
               'score_parameter_status', 'PROVISIONAL'
           )
    FROM SCORES S;

    LET v_status_counts VARIANT := (
        WITH TICK_ROWS AS (
            SELECT SCORE_VALUE, REASON_CODE FROM QOE_V2_COMPONENT_SCORE
            WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC AND COMPONENT IN ('NETWORK', 'WIRELESS')
        ), NULL_REASONS AS (
            SELECT REASON_CODE, COUNT(*) AS REASON_ROWS FROM TICK_ROWS WHERE SCORE_VALUE IS NULL GROUP BY REASON_CODE
        )
        SELECT OBJECT_CONSTRUCT_KEEP_NULL(
            'rows_written', (SELECT COUNT(*) FROM TICK_ROWS),
            'scored_rows', (SELECT COUNT(SCORE_VALUE) FROM TICK_ROWS),
            'null_reason_counts', (SELECT OBJECT_AGG(REASON_CODE, REASON_ROWS::VARIANT) FROM NULL_REASONS)
        )
    );
    LET v_rows_written NUMBER := AS_INTEGER(v_status_counts:rows_written);
    LET v_scored_rows NUMBER := AS_INTEGER(v_status_counts:scored_rows);
    -- Decision 78: OK when at least one score is computed; NULL rows keep their reason and are counted per reason.
    RETURN OBJECT_CONSTRUCT_KEEP_NULL(
        'status', IFF(v_scored_rows > 0, 'OK', 'NO_DATA'), 'rows_written', v_rows_written,
        'reason', CASE WHEN v_rows_written = 0 THEN 'COMPONENT_INPUT_NO_DATA' WHEN v_scored_rows = 0 THEN 'COMPONENT_SCORES_ALL_NULL'
                       WHEN v_scored_rows = v_rows_written THEN 'COMPONENTS_COMPLETE' ELSE 'COMPONENTS_PARTIAL' END,
        'scored_rows', v_scored_rows, 'null_reason_counts', v_status_counts:null_reason_counts
    );
EXCEPTION
    WHEN OTHER THEN
        v_error_reason := LEFT(SQLERRM, 500);
        v_error_state := SQLSTATE;
        -- Decision 116: a FAILED call leaves no rows for this tick, including Network rows written earlier in this call.
        DELETE FROM QOE_V2_COMPONENT_SCORE
        WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC
          AND COMPONENT IN ('NETWORK', 'WIRELESS');
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'FAILED', 'rows_written', 0, 'reason', v_error_reason, 'sqlstate', v_error_state);
END;
$$;
