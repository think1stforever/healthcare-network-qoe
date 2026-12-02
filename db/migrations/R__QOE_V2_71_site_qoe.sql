CREATE TABLE IF NOT EXISTS QOE_V2_SITE_QOE (
    RUN_KEY VARCHAR(64) NOT NULL,
    INCIDENT_ID VARCHAR(32) NOT NULL,
    TICK_END_UTC TIMESTAMP_NTZ NOT NULL,
    DEFINITION_VERSION VARCHAR(64) NOT NULL,
    PARAMETER_VERSION VARCHAR(64) NOT NULL,
    INPUT_CONTEXT_HASH VARCHAR(64) NOT NULL,
    CREATED_AT_UTC TIMESTAMP_NTZ NOT NULL,
    SITE_CODE VARCHAR(32) NOT NULL,
    SITE_SCORE FLOAT,
    SITE_STATE VARCHAR(32),
    CONFIDENCE FLOAT,
    MEASURED_COMPONENT_COUNT NUMBER(10,0) NOT NULL,
    EXPECTED_COMPONENT_COUNT NUMBER(10,0) NOT NULL,
    WEIGHT_SUM FLOAT,
    GATE_CAP FLOAT,
    BAND_KEY VARCHAR(32),
    REASON_CODE VARCHAR(64) NOT NULL,
    MEASURED_COMPONENT_SET ARRAY NOT NULL,
    COMPONENT_SCORES VARIANT NOT NULL,
    COMPONENT_STATES VARIANT NOT NULL,
    COMPONENT_REASONS VARIANT NOT NULL,
    COMPONENT_CONFIDENCES VARIANT NOT NULL,
    COMPONENT_DETAILS VARIANT NOT NULL,
    COMPONENT_DELTAS VARIANT NOT NULL,
    APPLIED_WEIGHTS VARIANT NOT NULL,
    GATED_COMPONENT_SCORES VARIANT NOT NULL,
    COMPONENT_SOURCE_DATASET_IDS VARIANT NOT NULL,
    SOURCE_DATASET_IDS ARRAY NOT NULL,
    APPLIED_GATES VARIANT NOT NULL,
    GATE_REASON VARCHAR(256),
    PROFILE_KEY VARCHAR(64) NOT NULL,
    PARAMETER_STATUS VARCHAR(16) NOT NULL,
    REFERENCE_VERSION VARCHAR(64) NOT NULL,
    PRIMARY KEY (RUN_KEY, TICK_END_UTC, SITE_CODE)
);

CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_SITE_QOE(P_RUN_KEY VARCHAR, P_TICK_END_UTC TIMESTAMP_NTZ)
RETURNS VARIANT
LANGUAGE SQL
AS
$$
DECLARE
    v_error_reason VARCHAR;
    v_error_state VARCHAR;
BEGIN
    -- Decision 116: delete this stage's tick first so blocked retries cannot expose stale rows.
    DELETE FROM QOE_V2_SITE_QOE WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC;

    LET v_run_context VARIANT := (
        SELECT OBJECT_CONSTRUCT_KEEP_NULL(
            'run_count', COUNT(*), 'definition_version', MAX(DEFINITION_VERSION), 'parameter_version', MAX(PARAMETER_VERSION),
            'input_context_hash', MAX(INPUT_CONTEXT_HASH),
            'window_start_utc', MAX(WINDOW_START_UTC), 'window_end_utc', MAX(WINDOW_END_UTC)
        )
        FROM QOE_V2_RUN
        WHERE RUN_KEY = :P_RUN_KEY AND RUN_STATUS = 'VALIDATED'
    );
    LET v_run_count NUMBER := AS_INTEGER(v_run_context:run_count);
    LET v_definition_version VARCHAR := AS_VARCHAR(v_run_context:definition_version);
    LET v_parameter_version VARCHAR := AS_VARCHAR(v_run_context:parameter_version);
    LET v_input_context_hash VARCHAR := AS_VARCHAR(v_run_context:input_context_hash);
    LET v_window_start_utc TIMESTAMP_NTZ := TO_TIMESTAMP_NTZ(v_run_context:window_start_utc);
    LET v_window_end_utc TIMESTAMP_NTZ := TO_TIMESTAMP_NTZ(v_run_context:window_end_utc);

    IF (v_run_count <> 1) THEN
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'BLOCKED', 'rows_written', 0, 'reason', 'RUN_CONTEXT_MISSING');
    END IF;

    -- Ticks are end-labelled: valid ticks are (WINDOW_START_UTC, WINDOW_END_UTC] on the 5-minute grid (decision 118).
    IF (P_TICK_END_UTC IS NULL OR P_TICK_END_UTC <= v_window_start_utc OR P_TICK_END_UTC > v_window_end_utc
        OR P_TICK_END_UTC <> DATE_TRUNC('MINUTE', P_TICK_END_UTC) OR MOD(DATE_PART('MINUTE', P_TICK_END_UTC), 5) <> 0) THEN
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'BLOCKED', 'rows_written', 0, 'reason', 'TICK_OUTSIDE_RUN_WINDOW');
    END IF;

    LET v_coverage_count NUMBER := (
        SELECT COUNT(*) FROM QOE_V2_COVERAGE WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC
    );
    IF (v_coverage_count = 0) THEN
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'NO_DATA', 'rows_written', 0, 'reason', 'COVERAGE_NOT_FOUND');
    END IF;

    INSERT INTO QOE_V2_SITE_QOE (
        RUN_KEY, INCIDENT_ID, TICK_END_UTC, DEFINITION_VERSION, PARAMETER_VERSION,
        INPUT_CONTEXT_HASH, CREATED_AT_UTC, SITE_CODE, SITE_SCORE, SITE_STATE,
        CONFIDENCE, MEASURED_COMPONENT_COUNT, EXPECTED_COMPONENT_COUNT, WEIGHT_SUM,
        GATE_CAP, BAND_KEY, REASON_CODE, MEASURED_COMPONENT_SET, COMPONENT_SCORES,
        COMPONENT_STATES, COMPONENT_REASONS, COMPONENT_CONFIDENCES, COMPONENT_DETAILS, COMPONENT_DELTAS,
        APPLIED_WEIGHTS, GATED_COMPONENT_SCORES, COMPONENT_SOURCE_DATASET_IDS,
        SOURCE_DATASET_IDS, APPLIED_GATES, GATE_REASON, PROFILE_KEY,
        PARAMETER_STATUS, REFERENCE_VERSION
    )
    -- Weights, gates and bands resolve at the window start, as context validation does.
    WITH weights AS (
        SELECT UPPER(w.ITEM_KEY) AS COMPONENT, w.WEIGHT_VALUE, w.APPROVAL_STATUS
        FROM QOE_V2_PARAM_WEIGHT AS w
        WHERE w.PARAMETER_VERSION = :v_parameter_version
          AND w.DEFINITION_VERSION = :v_definition_version
          AND w.PROFILE_KEY = 'poc_default'
          AND w.WEIGHT_LAYER = 'COMPONENT'
          AND w.EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (w.EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < w.EFFECTIVE_TO_UTC)
    ),
    -- One row per component; overlapping effective rows give a NULL weight instead of duplicating coverage rows.
    component_weights AS (
        SELECT COMPONENT, IFF(COUNT(*) = 1, MAX(WEIGHT_VALUE), NULL) AS WEIGHT_VALUE
        FROM weights
        GROUP BY COMPONENT
    ),
    gates AS (
        SELECT g.*
        FROM QOE_V2_PARAM_GATE AS g
        WHERE g.PARAMETER_VERSION = :v_parameter_version
          AND g.DEFINITION_VERSION = :v_definition_version
          AND g.PROFILE_KEY = 'poc_default'
          AND g.EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (g.EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < g.EFFECTIVE_TO_UTC)
    ),
    bands AS (
        SELECT b.*
        FROM QOE_V2_PARAM_BAND AS b
        WHERE b.PARAMETER_VERSION = :v_parameter_version
          AND b.DEFINITION_VERSION = :v_definition_version
          AND b.EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (b.EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < b.EFFECTIVE_TO_UTC)
    ),
    weighted AS (
        SELECT
            c.*,
            w.WEIGHT_VALUE,
            -- Coverage decides what is measured: scored, fresh and lineage RESOLVED.
            c.OBSERVED_COUNT = 1 AS IS_MEASURED
        FROM QOE_V2_COVERAGE AS c
        LEFT JOIN component_weights AS w
            ON w.COMPONENT = UPPER(c.COMPONENT)
        WHERE c.RUN_KEY = :P_RUN_KEY
          AND c.TICK_END_UTC = :P_TICK_END_UTC
    ),
    own_edge_availability AS (
        SELECT SITE_CODE, MIN(SITE_FAMILY_STATE) AS CONNECTIVITY_STATE
        FROM QOE_V2_SITE_STATE
        WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC AND DEVICE_FAMILY = 'SDWAN_EDGE'
        GROUP BY SITE_CODE
    ),
    -- A campus satellite has no edge of its own; its connectivity is its run-pinned home edge's availability
    -- (the edge stage 52 and stage 60 already use for its Network score and freshness).
    edge_availability AS (
        SELECT SITE_CODE, CONNECTIVITY_STATE FROM own_edge_availability
        UNION ALL
        SELECT T.SITE_CODE, MIN(A.STATE_ASOF) AS CONNECTIVITY_STATE
        FROM QOE_V2_TOPOLOGY AS T
        INNER JOIN QOE_V2_AVAILABILITY AS A
            ON A.RUN_KEY = T.RUN_KEY
           AND A.TICK_END_UTC = :P_TICK_END_UTC
           AND A.ENTITY_GRAIN = 'EDGE'
           AND A.ENTITY_ID = T.CAMPUS_HOME_ID
        WHERE T.RUN_KEY = :P_RUN_KEY AND T.INPUT_CONTEXT_HASH = :v_input_context_hash
          AND T.TOPOLOGY_GRAIN = 'SITE' AND T.CAMPUS_HOME_ID IS NOT NULL AND T.SITE_CODE IS NOT NULL
          AND T.SITE_CODE NOT IN (SELECT SITE_CODE FROM own_edge_availability)
        GROUP BY T.SITE_CODE
    ),
    site_states AS (
        SELECT SITE_CODE, MIN(SITE_STATE) AS SITE_STATE
        FROM QOE_V2_SITE_STATE
        WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC
        GROUP BY SITE_CODE
    ),
    gate_candidates AS (
        SELECT
            c.RUN_KEY,
            c.TICK_END_UTC,
            c.SITE_CODE,
            c.COMPONENT AS AFFECTED_COMPONENT,
            g.GATING_COMPONENT,
            g.DEPENDENT_COMPONENT,
            UPPER(g.GATE_RULE) AS GATE_RULE,
            g.GATE_CAP,
            UPPER(g.GATE_TRIGGER_STATE) AS GATE_TRIGGER_STATE,
            g.GATE_RESULT_STATE,
            UPPER(g.SCORE_BEHAVIOR) AS SCORE_BEHAVIOR,
            IFF(UPPER(g.SCORE_BEHAVIOR) = 'CAP', g.GATE_CAP, NULL) AS EFFECTIVE_GATE_CAP,
            -- CONNECTIVITY is the site's SD-WAN edge availability (decision 64); other gates read the gating component's state.
            IFF(UPPER(g.GATING_COMPONENT) = 'CONNECTIVITY', a.CONNECTIVITY_STATE, gate_component.COMPONENT_STATE) AS GATING_STATE
        FROM weighted AS c
        INNER JOIN gates AS g
            ON UPPER(g.DEPENDENT_COMPONENT) IN ('ALL', UPPER(c.COMPONENT))
        LEFT JOIN weighted AS gate_component
            ON gate_component.SITE_CODE = c.SITE_CODE
           AND UPPER(gate_component.COMPONENT) = UPPER(g.GATING_COMPONENT)
        LEFT JOIN edge_availability AS a
            ON a.SITE_CODE = c.SITE_CODE
        -- Caps act on measured components; a NULL-score veto (decision 64 CONNECTIVITY) applies to the site even when
        -- nothing is measured, so an outage site is reported as vetoed.
        WHERE c.IS_MEASURED OR (UPPER(g.SCORE_BEHAVIOR) = 'NULL' AND c.COVERAGE_STATUS <> 'DEFERRED')
    ),
    gate_trigger_rows AS (
        SELECT *
        FROM gate_candidates
        WHERE GATING_STATE IS NOT NULL
          AND ARRAY_CONTAINS(TO_VARIANT(UPPER(GATING_STATE)), SPLIT(GATE_TRIGGER_STATE, '|'))
    ),
    gate_caps AS (
        SELECT
            RUN_KEY, TICK_END_UTC, SITE_CODE, AFFECTED_COMPONENT,
            MIN(EFFECTIVE_GATE_CAP) AS COMPONENT_GATE_CAP,
            COUNT_IF(SCORE_BEHAVIOR = 'CAP' AND GATE_CAP IS NULL) AS MISSING_CAP_COUNT,
            COUNT_IF(SCORE_BEHAVIOR = 'NULL') AS NULL_SCORE_GATE_COUNT
        FROM gate_trigger_rows
        GROUP BY RUN_KEY, TICK_END_UTC, SITE_CODE, AFFECTED_COMPONENT
    ),
    gate_summary AS (
        SELECT
            RUN_KEY,
            TICK_END_UTC,
            SITE_CODE,
            MIN(EFFECTIVE_GATE_CAP) AS GATE_CAP,
            LISTAGG(DISTINCT CONCAT(GATING_COMPONENT, ':', GATE_RULE, '->', DEPENDENT_COMPONENT), ';')
                WITHIN GROUP (ORDER BY CONCAT(GATING_COMPONENT, ':', GATE_RULE, '->', DEPENDENT_COMPONENT)) AS GATE_REASON
        FROM gate_trigger_rows
        GROUP BY RUN_KEY, TICK_END_UTC, SITE_CODE
    ),
    parameter_rows AS (
        SELECT APPROVAL_STATUS FROM weights
        UNION ALL
        SELECT APPROVAL_STATUS FROM gates
        UNION ALL
        SELECT APPROVAL_STATUS FROM bands
        UNION ALL
        -- Coverage keeps PROVISIONAL from its inputs; a provisional component input keeps the site score provisional.
        SELECT PARAMETER_STATUS FROM weighted WHERE PARAMETER_STATUS = 'PROVISIONAL'
    ),
    parameter_status AS (
        SELECT CASE
            WHEN (SELECT COUNT(*) FROM weights) = 0 OR (SELECT COUNT(*) FROM bands) = 0 THEN 'UNRESOLVED'
            WHEN COUNT_IF(UPPER(APPROVAL_STATUS) <> 'OWNER_ACCEPTED') > 0 THEN 'PROVISIONAL'
            ELSE 'OWNER_ACCEPTED'
        END AS PARAMETER_STATUS
        FROM parameter_rows
    ),
    parameter_issues AS (
        SELECT COUNT_IF(UPPER(GATE_RULE) NOT IN ('VETO_NULL_SCORE', 'SCORE_CAP')
            OR UPPER(SCORE_BEHAVIOR) NOT IN ('NULL', 'CAP')
            OR UPPER(GATE_RESULT_STATE) NOT IN ('FROM_AVAILABILITY', 'UNCHANGED')) AS UNSUPPORTED_GATE_RULE_COUNT
        FROM gates
    ),
    component_composition AS (
        SELECT
            w.*,
            g.COMPONENT_GATE_CAP,
            COALESCE(g.MISSING_CAP_COUNT, 0) AS MISSING_CAP_COUNT,
            COALESCE(g.NULL_SCORE_GATE_COUNT, 0) AS NULL_SCORE_GATE_COUNT,
            CASE
                WHEN NOT w.IS_MEASURED THEN NULL
                WHEN COALESCE(g.MISSING_CAP_COUNT, 0) > 0 OR COALESCE(g.NULL_SCORE_GATE_COUNT, 0) > 0 THEN NULL
                WHEN g.COMPONENT_GATE_CAP IS NOT NULL THEN LEAST(w.SCORE_VALUE, g.COMPONENT_GATE_CAP)
                ELSE w.SCORE_VALUE
            END AS GATED_SCORE
        FROM weighted AS w
        LEFT JOIN gate_caps AS g
            ON g.RUN_KEY = w.RUN_KEY
           AND g.TICK_END_UTC = w.TICK_END_UTC
           AND g.SITE_CODE = w.SITE_CODE
           AND g.AFFECTED_COMPONENT = w.COMPONENT
    ),
    site_metrics AS (
        SELECT
            c.RUN_KEY,
            c.INCIDENT_ID,
            c.TICK_END_UTC,
            c.DEFINITION_VERSION,
            c.PARAMETER_VERSION,
            c.INPUT_CONTEXT_HASH,
            c.SITE_CODE,
            COUNT(*) AS EXPECTED_COMPONENT_COUNT,
            COUNT_IF(c.IS_MEASURED) AS MEASURED_COMPONENT_COUNT,
            COUNT_IF(c.IS_MEASURED AND (c.WEIGHT_VALUE IS NULL OR c.WEIGHT_VALUE < 0)) AS MISSING_WEIGHT_COUNT,
            SUM(IFF(c.IS_MEASURED AND c.WEIGHT_VALUE >= 0, c.WEIGHT_VALUE, 0)) AS RAW_WEIGHT_SUM,
            SUM(IFF(c.IS_MEASURED AND c.WEIGHT_VALUE >= 0, c.GATED_SCORE * c.WEIGHT_VALUE, 0)) AS WEIGHTED_SCORE_SUM,
            SUM(IFF(c.IS_MEASURED AND c.WEIGHT_VALUE >= 0, c.CONFIDENCE * c.WEIGHT_VALUE, 0)) AS WEIGHTED_CONFIDENCE_SUM,
            COUNT_IF(c.IS_MEASURED AND c.CONFIDENCE IS NULL) AS MISSING_CONFIDENCE_COUNT,
            SUM(IFF(c.IS_MEASURED, c.MISSING_CAP_COUNT, 0)) AS MISSING_CAP_COUNT,
            SUM(c.NULL_SCORE_GATE_COUNT) AS NULL_SCORE_GATE_COUNT,
            MIN(c.COMPONENT_GATE_CAP) AS APPLIED_GATE_CAP
        FROM component_composition AS c
        GROUP BY
            c.RUN_KEY, c.INCIDENT_ID, c.TICK_END_UTC, c.DEFINITION_VERSION,
            c.PARAMETER_VERSION, c.INPUT_CONTEXT_HASH, c.SITE_CODE
    ),
    site_results AS (
        SELECT
            m.*,
            CASE
                WHEN m.MEASURED_COMPONENT_COUNT = 0
                  OR m.MISSING_WEIGHT_COUNT > 0
                  OR m.RAW_WEIGHT_SUM <= 0
                  OR m.MISSING_CAP_COUNT > 0
                  OR m.NULL_SCORE_GATE_COUNT > 0
                  OR p.PARAMETER_STATUS = 'UNRESOLVED'
                  OR i.UNSUPPORTED_GATE_RULE_COUNT > 0 THEN NULL
                ELSE m.WEIGHTED_SCORE_SUM / NULLIFZERO(m.RAW_WEIGHT_SUM)
            END AS SITE_SCORE,
            CASE
                WHEN m.MEASURED_COMPONENT_COUNT = 0
                  OR m.MISSING_WEIGHT_COUNT > 0
                  OR m.RAW_WEIGHT_SUM <= 0
                  OR m.MISSING_CONFIDENCE_COUNT > 0 THEN NULL
                ELSE (m.WEIGHTED_CONFIDENCE_SUM / NULLIFZERO(m.RAW_WEIGHT_SUM))
                     * (m.MEASURED_COMPONENT_COUNT / NULLIFZERO(m.EXPECTED_COMPONENT_COUNT))
            END AS SITE_CONFIDENCE,
            p.PARAMETER_STATUS,
            i.UNSUPPORTED_GATE_RULE_COUNT
        FROM site_metrics AS m
        CROSS JOIN parameter_status AS p
        CROSS JOIN parameter_issues AS i
    ),
    component_arrays AS (
        SELECT
            c.RUN_KEY,
            c.TICK_END_UTC,
            c.SITE_CODE,
            ARRAY_AGG(c.COMPONENT) WITHIN GROUP (ORDER BY c.COMPONENT) AS MEASURED_COMPONENT_SET
        FROM component_composition AS c
        WHERE c.IS_MEASURED
        GROUP BY c.RUN_KEY, c.TICK_END_UTC, c.SITE_CODE
    ),
    component_maps AS (
        SELECT
            c.RUN_KEY,
            c.TICK_END_UTC,
            c.SITE_CODE,
            OBJECT_AGG(c.COMPONENT, TO_VARIANT(c.SCORE_VALUE)) AS COMPONENT_SCORES,
            OBJECT_AGG(c.COMPONENT, TO_VARIANT(COALESCE(c.COMPONENT_STATE, 'NO_DATA'))) AS COMPONENT_STATES,
            OBJECT_AGG(c.COMPONENT, TO_VARIANT(COALESCE(c.COMPONENT_REASON_CODE, 'NO_COMPONENT_SCORE'))) AS COMPONENT_REASONS,
            OBJECT_AGG(c.COMPONENT, TO_VARIANT(c.CONFIDENCE)) AS COMPONENT_CONFIDENCES,
            OBJECT_AGG(c.COMPONENT, TO_VARIANT(c.GATED_SCORE)) AS GATED_COMPONENT_SCORES,
            OBJECT_AGG(c.COMPONENT, TO_VARIANT(COALESCE(c.SOURCE_DATASET_IDS, ARRAY_CONSTRUCT()))) AS COMPONENT_SOURCE_DATASET_IDS,
            ARRAY_AGG(OBJECT_CONSTRUCT_KEEP_NULL(
                'COMPONENT', c.COMPONENT,
                'SCORE', c.SCORE_VALUE,
                'STATE', COALESCE(c.COMPONENT_STATE, 'NO_DATA'),
                'REASON_CODE', COALESCE(c.COMPONENT_REASON_CODE, 'NO_COMPONENT_SCORE'),
                'CONFIDENCE', c.CONFIDENCE,
                'FRESHNESS_STATE', c.FRESHNESS_STATE,
                'SOURCE_DATASET_IDS', COALESCE(c.SOURCE_DATASET_IDS, ARRAY_CONSTRUCT()),
                'LOGICAL_INPUTS', c.LOGICAL_INPUTS,
                'EXPECTED_LOGICAL_INPUTS', c.EXPECTED_LOGICAL_INPUTS,
                'SOURCE_LINEAGE_STATUS', c.SOURCE_LINEAGE_STATUS,
                'WEIGHT_VALUE', c.WEIGHT_VALUE,
                'GATED_SCORE', c.GATED_SCORE,
                'DELTA_7D', NULL::FLOAT,
                'DELTA_REASON', 'NO_COMPONENT_BASELINE'
            )) WITHIN GROUP (ORDER BY c.COMPONENT) AS COMPONENT_DETAILS,
            ARRAY_AGG(OBJECT_CONSTRUCT_KEEP_NULL(
                'COMPONENT', c.COMPONENT,
                'DELTA_7D', NULL::FLOAT,
                'REASON_CODE', 'NO_COMPONENT_BASELINE'
            )) WITHIN GROUP (ORDER BY c.COMPONENT) AS COMPONENT_DELTAS
        FROM component_composition AS c
        GROUP BY c.RUN_KEY, c.TICK_END_UTC, c.SITE_CODE
    ),
    applied_weights AS (
        SELECT
            c.RUN_KEY,
            c.TICK_END_UTC,
            c.SITE_CODE,
            OBJECT_AGG(c.COMPONENT, TO_VARIANT(c.WEIGHT_VALUE / NULLIFZERO(m.RAW_WEIGHT_SUM))) AS APPLIED_WEIGHTS
        FROM component_composition AS c
        INNER JOIN site_metrics AS m
            ON m.RUN_KEY = c.RUN_KEY
           AND m.TICK_END_UTC = c.TICK_END_UTC
           AND m.SITE_CODE = c.SITE_CODE
        WHERE c.IS_MEASURED
          AND c.WEIGHT_VALUE IS NOT NULL
          AND c.WEIGHT_VALUE >= 0
        GROUP BY c.RUN_KEY, c.TICK_END_UTC, c.SITE_CODE
    ),
    -- All datasets behind each consumed component (coverage SOURCE_DATASET_IDS, incl. collector-guard sources).
    source_ids AS (
        SELECT
            c.RUN_KEY,
            c.TICK_END_UTC,
            c.SITE_CODE,
            ARRAY_AGG(DISTINCT d.VALUE::VARCHAR) WITHIN GROUP (ORDER BY d.VALUE::VARCHAR) AS SOURCE_DATASET_IDS
        FROM component_composition AS c
        INNER JOIN LATERAL FLATTEN(INPUT => c.SOURCE_DATASET_IDS) AS d
        WHERE c.COVERAGE_STATUS <> 'DEFERRED'
        GROUP BY c.RUN_KEY, c.TICK_END_UTC, c.SITE_CODE
    ),
    gate_arrays AS (
        SELECT
            RUN_KEY,
            TICK_END_UTC,
            SITE_CODE,
            ARRAY_AGG(OBJECT_CONSTRUCT_KEEP_NULL(
                'GATING_COMPONENT', GATING_COMPONENT,
                'DEPENDENT_COMPONENT', DEPENDENT_COMPONENT,
                'AFFECTED_COMPONENT', AFFECTED_COMPONENT,
                'GATE_RULE', GATE_RULE,
                'GATE_CAP', EFFECTIVE_GATE_CAP,
                'GATE_TRIGGER_STATE', GATE_TRIGGER_STATE,
                'GATE_RESULT_STATE', GATE_RESULT_STATE,
                'SCORE_BEHAVIOR', SCORE_BEHAVIOR,
                'GATING_STATE', GATING_STATE
            )) WITHIN GROUP (ORDER BY GATING_COMPONENT, AFFECTED_COMPONENT, GATE_RULE, DEPENDENT_COMPONENT, GATE_TRIGGER_STATE) AS APPLIED_GATES,
            LISTAGG(DISTINCT CONCAT(GATING_COMPONENT, ':', GATE_RULE, '->', DEPENDENT_COMPONENT), ';')
                WITHIN GROUP (ORDER BY CONCAT(GATING_COMPONENT, ':', GATE_RULE, '->', DEPENDENT_COMPONENT)) AS GATE_REASON
        FROM gate_trigger_rows
        GROUP BY RUN_KEY, TICK_END_UTC, SITE_CODE
    ),
    band_matches AS (
        SELECT
            s.RUN_KEY,
            s.TICK_END_UTC,
            s.SITE_CODE,
            COUNT(b.BAND_KEY) AS BAND_MATCH_COUNT,
            MIN(b.BAND_KEY) AS MATCHED_BAND_KEY
        FROM site_results AS s
        LEFT JOIN bands AS b
            ON b.PARAMETER_VERSION = s.PARAMETER_VERSION
           AND b.DEFINITION_VERSION = s.DEFINITION_VERSION
           AND (b.LOWER_SCORE IS NULL OR s.SITE_SCORE >= b.LOWER_SCORE)
           AND (s.SITE_SCORE < b.UPPER_SCORE OR b.UPPER_SCORE IS NULL)
        GROUP BY s.RUN_KEY, s.TICK_END_UTC, s.SITE_CODE
    )
    SELECT
        s.RUN_KEY,
        s.INCIDENT_ID,
        s.TICK_END_UTC,
        s.DEFINITION_VERSION,
        s.PARAMETER_VERSION,
        s.INPUT_CONTEXT_HASH,
        CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ,
        s.SITE_CODE,
        s.SITE_SCORE,
        -- A vetoed site reports the connectivity (availability) state that vetoed it (decision 64).
        IFF(s.NULL_SCORE_GATE_COUNT > 0, COALESCE(ea.CONNECTIVITY_STATE, ss.SITE_STATE, 'UNKNOWN'), COALESCE(ss.SITE_STATE, 'UNKNOWN')),
        s.SITE_CONFIDENCE,
        s.MEASURED_COMPONENT_COUNT,
        s.EXPECTED_COMPONENT_COUNT,
        IFF(s.MEASURED_COMPONENT_COUNT > 0 AND s.MISSING_WEIGHT_COUNT = 0 AND s.RAW_WEIGHT_SUM > 0, 1.0, NULL),
        COALESCE(gs.GATE_CAP, s.APPLIED_GATE_CAP),
        IFF(b.BAND_MATCH_COUNT = 1, b.MATCHED_BAND_KEY, NULL),
        CASE
            WHEN s.NULL_SCORE_GATE_COUNT > 0 THEN 'DEPENDENCY_VETO_NULL_SCORE'
            WHEN s.MEASURED_COMPONENT_COUNT = 0 THEN 'NO_MEASURED_COMPONENTS'
            WHEN s.MISSING_WEIGHT_COUNT > 0 THEN 'MISSING_COMPONENT_WEIGHT'
            WHEN s.RAW_WEIGHT_SUM <= 0 THEN 'ZERO_WEIGHT_SUM'
            WHEN s.MISSING_CAP_COUNT > 0 THEN 'MISSING_GATE_CAP'
            WHEN s.PARAMETER_STATUS = 'UNRESOLVED' THEN 'PARAMETERS_UNRESOLVED'
            WHEN s.UNSUPPORTED_GATE_RULE_COUNT > 0 THEN 'UNSUPPORTED_GATE_RULE'
            WHEN COALESCE(b.BAND_MATCH_COUNT, 0) = 0 THEN 'NO_BAND_REFERENCE'
            WHEN b.BAND_MATCH_COUNT > 1 THEN 'AMBIGUOUS_BAND_LOOKUP'
            WHEN gs.GATE_REASON IS NOT NULL THEN 'DEPENDENCY_GATE_APPLIED'
            WHEN s.PARAMETER_STATUS = 'PROVISIONAL' THEN 'PROVISIONAL_PARAMETERS'
            ELSE 'COMPOSED'
        END,
        COALESCE(a.MEASURED_COMPONENT_SET, ARRAY_CONSTRUCT()),
        COALESCE(m.COMPONENT_SCORES, OBJECT_CONSTRUCT()),
        COALESCE(m.COMPONENT_STATES, OBJECT_CONSTRUCT()),
        COALESCE(m.COMPONENT_REASONS, OBJECT_CONSTRUCT()),
        COALESCE(m.COMPONENT_CONFIDENCES, OBJECT_CONSTRUCT()),
        COALESCE(m.COMPONENT_DETAILS, ARRAY_CONSTRUCT()),
        COALESCE(m.COMPONENT_DELTAS, ARRAY_CONSTRUCT()),
        COALESCE(w.APPLIED_WEIGHTS, OBJECT_CONSTRUCT()),
        COALESCE(m.GATED_COMPONENT_SCORES, OBJECT_CONSTRUCT()),
        COALESCE(m.COMPONENT_SOURCE_DATASET_IDS, OBJECT_CONSTRUCT()),
        COALESCE(si.SOURCE_DATASET_IDS, ARRAY_CONSTRUCT()),
        COALESCE(ga.APPLIED_GATES, ARRAY_CONSTRUCT()),
        gs.GATE_REASON,
        'poc_default',
        s.PARAMETER_STATUS,
        s.PARAMETER_VERSION
    FROM site_results AS s
    LEFT JOIN site_states AS ss
        ON ss.SITE_CODE = s.SITE_CODE
    LEFT JOIN edge_availability AS ea
        ON ea.SITE_CODE = s.SITE_CODE
    LEFT JOIN component_arrays AS a
        ON a.RUN_KEY = s.RUN_KEY
       AND a.TICK_END_UTC = s.TICK_END_UTC
       AND a.SITE_CODE = s.SITE_CODE
    LEFT JOIN component_maps AS m
        ON m.RUN_KEY = s.RUN_KEY
       AND m.TICK_END_UTC = s.TICK_END_UTC
       AND m.SITE_CODE = s.SITE_CODE
    LEFT JOIN applied_weights AS w
        ON w.RUN_KEY = s.RUN_KEY
       AND w.TICK_END_UTC = s.TICK_END_UTC
       AND w.SITE_CODE = s.SITE_CODE
    LEFT JOIN source_ids AS si
        ON si.RUN_KEY = s.RUN_KEY
       AND si.TICK_END_UTC = s.TICK_END_UTC
       AND si.SITE_CODE = s.SITE_CODE
    LEFT JOIN gate_summary AS gs
        ON gs.RUN_KEY = s.RUN_KEY
       AND gs.TICK_END_UTC = s.TICK_END_UTC
       AND gs.SITE_CODE = s.SITE_CODE
    LEFT JOIN gate_arrays AS ga
        ON ga.RUN_KEY = s.RUN_KEY
       AND ga.TICK_END_UTC = s.TICK_END_UTC
       AND ga.SITE_CODE = s.SITE_CODE
    LEFT JOIN band_matches AS b
        ON b.RUN_KEY = s.RUN_KEY
       AND b.TICK_END_UTC = s.TICK_END_UTC
       AND b.SITE_CODE = s.SITE_CODE;

    LET v_status_counts VARIANT := (
        WITH TICK_ROWS AS (
            SELECT SITE_SCORE, REASON_CODE FROM QOE_V2_SITE_QOE
            WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC
        ), NULL_REASONS AS (
            SELECT REASON_CODE, COUNT(*) AS REASON_ROWS FROM TICK_ROWS WHERE SITE_SCORE IS NULL GROUP BY REASON_CODE
        )
        SELECT OBJECT_CONSTRUCT_KEEP_NULL(
            'rows_written', (SELECT COUNT(*) FROM TICK_ROWS),
            'scored_rows', (SELECT COUNT(SITE_SCORE) FROM TICK_ROWS),
            'vetoed_rows', (SELECT COUNT_IF(REASON_CODE = 'DEPENDENCY_VETO_NULL_SCORE') FROM TICK_ROWS),
            'null_reason_counts', (SELECT OBJECT_AGG(REASON_CODE, REASON_ROWS::VARIANT) FROM NULL_REASONS)
        )
    );
    LET v_rows_written NUMBER := AS_INTEGER(v_status_counts:rows_written);
    LET v_scored_rows NUMBER := AS_INTEGER(v_status_counts:scored_rows);
    LET v_vetoed_rows NUMBER := AS_INTEGER(v_status_counts:vetoed_rows);

    -- Decision 78: a dependency veto is a computed result (NULL score, state from availability); BLOCKED only when
    -- no site is scored or vetoed, and a BLOCKED call keeps no rows (decision 116).
    IF (v_scored_rows + v_vetoed_rows = 0) THEN
        DELETE FROM QOE_V2_SITE_QOE WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC;
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'BLOCKED', 'rows_written', 0, 'reason', 'SITE_SCORES_ALL_NULL',
            'null_reason_counts', v_status_counts:null_reason_counts);
    END IF;
    RETURN OBJECT_CONSTRUCT_KEEP_NULL(
        'status', 'OK', 'rows_written', v_rows_written,
        'reason', IFF(v_scored_rows = v_rows_written, 'SITE_QOE_COMPLETE', 'SITE_QOE_PARTIAL'),
        'scored_rows', v_scored_rows, 'null_reason_counts', v_status_counts:null_reason_counts
    );
EXCEPTION
    WHEN OTHER THEN
        v_error_reason := LEFT(SQLERRM, 500);
        v_error_state := SQLSTATE;
        -- Decision 116: a FAILED call leaves no rows for this tick.
        DELETE FROM QOE_V2_SITE_QOE WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC;
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'FAILED', 'rows_written', 0, 'reason', v_error_reason, 'sqlstate', v_error_state);
END;
$$;
