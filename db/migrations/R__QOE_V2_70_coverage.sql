CREATE TABLE IF NOT EXISTS QOE_V2_COVERAGE (
    RUN_KEY VARCHAR(64) NOT NULL,
    INCIDENT_ID VARCHAR(32) NOT NULL,
    TICK_END_UTC TIMESTAMP_NTZ NOT NULL,
    DEFINITION_VERSION VARCHAR(64) NOT NULL,
    PARAMETER_VERSION VARCHAR(64) NOT NULL,
    INPUT_CONTEXT_HASH VARCHAR(64) NOT NULL,
    CREATED_AT_UTC TIMESTAMP_NTZ NOT NULL,
    SITE_CODE VARCHAR(32) NOT NULL,
    COMPONENT VARCHAR(32) NOT NULL,
    PROVENANCE VARCHAR(24),
    COVERAGE_STATUS VARCHAR(24) NOT NULL,
    ELIGIBLE_COUNT NUMBER(18,0) NOT NULL,
    OBSERVED_COUNT NUMBER(18,0) NOT NULL,
    EXCLUDED_COUNT NUMBER(18,0) NOT NULL,
    UNRESOLVED_COUNT NUMBER(18,0) NOT NULL,
    JOIN_METHOD VARCHAR(64) NOT NULL,
    SOURCE_DATASET_IDS ARRAY NOT NULL,
    LOGICAL_INPUTS ARRAY NOT NULL,
    EXPECTED_LOGICAL_INPUTS ARRAY NOT NULL,
    FEATURE_TABLES ARRAY NOT NULL,
    FEATURE_MATERIALIZATION_IDS ARRAY NOT NULL,
    SOURCE_LINEAGE_STATUS VARCHAR(24) NOT NULL,
    SOURCE_LINEAGE_HASH VARCHAR(64),
    SOURCE_HASH VARCHAR(64) NOT NULL,
    REFERENCE_VERSION VARCHAR(64) NOT NULL,
    PARAMETER_STATUS VARCHAR(16) NOT NULL,
    FRESHNESS_STATE VARCHAR(24) NOT NULL,
    COMPONENT_STATE VARCHAR(32) NOT NULL,
    CONFIDENCE FLOAT,
    AGE_S NUMBER(10,0),
    MAX_AGE_S NUMBER(10,0),
    FRESHNESS_REASON VARCHAR(64),
    SCORE_VALUE FLOAT,
    COMPONENT_REASON_CODE VARCHAR(64),
    SOURCE_DATASET_ID VARCHAR(32),
    PRIMARY KEY (RUN_KEY, TICK_END_UTC, SITE_CODE, COMPONENT)
);

CREATE OR REPLACE PROCEDURE QOE_V2_BUILD_COVERAGE(P_RUN_KEY VARCHAR, P_TICK_END_UTC TIMESTAMP_NTZ)
RETURNS VARIANT
LANGUAGE SQL
AS
$$
DECLARE
    v_error_reason VARCHAR;
    v_error_state VARCHAR;
BEGIN
    -- Decision 116: delete this stage's tick first so blocked retries cannot expose stale rows.
    DELETE FROM QOE_V2_COVERAGE WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC;

    LET v_run_context VARIANT := (
        SELECT OBJECT_CONSTRUCT_KEEP_NULL(
            'run_count', COUNT(*), 'binding_set', MAX(BINDING_SET), 'replay_mode', MAX(REPLAY_MODE),
            'definition_version', MAX(DEFINITION_VERSION), 'parameter_version', MAX(PARAMETER_VERSION),
            'input_context_hash', MAX(INPUT_CONTEXT_HASH),
            'window_start_utc', MAX(WINDOW_START_UTC), 'window_end_utc', MAX(WINDOW_END_UTC)
        )
        FROM QOE_V2_RUN
        WHERE RUN_KEY = :P_RUN_KEY AND RUN_STATUS = 'VALIDATED'
    );
    LET v_run_count NUMBER := AS_INTEGER(v_run_context:run_count);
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

    -- Effective-dated bindings resolve at the window start, as context validation does.
    LET v_lineage_binding_count NUMBER := (
        SELECT COUNT(*)
        FROM QOE_V2_INPUT_BINDING
        WHERE BINDING_SET = :v_binding_set AND LOGICAL_INPUT = 'FEAT_SOURCE_LINEAGE'
          AND EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < EFFECTIVE_TO_UTC)
    );
    IF (v_lineage_binding_count <> 1) THEN
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'BLOCKED', 'rows_written', 0, 'reason', 'LINEAGE_BINDING_MISSING');
    END IF;
    LET v_lineage_table VARCHAR := (
        SELECT PHYSICAL_TABLE
        FROM QOE_V2_INPUT_BINDING
        WHERE BINDING_SET = :v_binding_set AND LOGICAL_INPUT = 'FEAT_SOURCE_LINEAGE'
          AND EFFECTIVE_FROM_UTC <= :v_window_start_utc
          AND (EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < EFFECTIVE_TO_UTC)
    );

    LET v_registry_count NUMBER := (
        SELECT COUNT(*)
        FROM QOE_V2_COMPONENT_REGISTRY
        WHERE DEFINITION_VERSION = :v_definition_version
          AND PARAMETER_VERSION = :v_parameter_version
          AND INPUT_CONTEXT_HASH = :v_input_context_hash
    );
    IF (v_registry_count = 0) THEN
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'BLOCKED', 'rows_written', 0, 'reason', 'COMPONENT_REGISTRY_MISSING');
    END IF;

    -- Deferred/interim components are not consumed (decisions 68, 115): their retained SITE rows neither count as input
    -- nor add sites.
    LET v_component_row_count NUMBER := (
        SELECT COUNT(*)
        FROM QOE_V2_COMPONENT_SCORE AS c
        WHERE c.RUN_KEY = :P_RUN_KEY AND c.TICK_END_UTC = :P_TICK_END_UTC
          AND c.RECORD_GRAIN = 'SITE' AND c.SITE_CODE IS NOT NULL
          AND UPPER(c.COMPONENT) IN (
              SELECT UPPER(r.COMPONENT) FROM QOE_V2_COMPONENT_REGISTRY AS r
              WHERE r.DEFINITION_VERSION = :v_definition_version AND r.PARAMETER_VERSION = :v_parameter_version
                AND r.INPUT_CONTEXT_HASH = :v_input_context_hash AND UPPER(r.COMPONENT_STATUS) NOT IN ('DEFERRED', 'INTERIM')
          )
    );
    IF (v_component_row_count = 0) THEN
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'NO_DATA', 'rows_written', 0, 'reason', 'NO_SITE_COMPONENT_ROWS');
    END IF;

    INSERT INTO QOE_V2_COVERAGE (
        RUN_KEY, INCIDENT_ID, TICK_END_UTC, DEFINITION_VERSION, PARAMETER_VERSION,
        INPUT_CONTEXT_HASH, CREATED_AT_UTC, SITE_CODE, COMPONENT,
        PROVENANCE, COVERAGE_STATUS, ELIGIBLE_COUNT, OBSERVED_COUNT, EXCLUDED_COUNT,
        UNRESOLVED_COUNT, JOIN_METHOD, SOURCE_DATASET_IDS, LOGICAL_INPUTS, EXPECTED_LOGICAL_INPUTS,
        FEATURE_TABLES, FEATURE_MATERIALIZATION_IDS, SOURCE_LINEAGE_STATUS,
        SOURCE_LINEAGE_HASH, SOURCE_HASH, REFERENCE_VERSION, FRESHNESS_STATE,
        COMPONENT_STATE, CONFIDENCE, AGE_S, MAX_AGE_S, FRESHNESS_REASON,
        SCORE_VALUE, COMPONENT_REASON_CODE, SOURCE_DATASET_ID, PARAMETER_STATUS
    )
    WITH run_context AS (
        SELECT RUN_KEY, INCIDENT_ID, DEFINITION_VERSION, PARAMETER_VERSION, INPUT_CONTEXT_HASH, PARAMETER_STATUS
        FROM QOE_V2_RUN
        WHERE RUN_KEY = :P_RUN_KEY AND RUN_STATUS = 'VALIDATED'
    ),
    sites AS (
        SELECT DISTINCT e.SITE_CODE
        FROM QOE_V2_EDGE_DIM AS e
        WHERE e.INPUT_CONTEXT_HASH = :v_input_context_hash
          AND e.ELIGIBLE = TRUE
          AND e.SITE_CODE IS NOT NULL
        UNION
        SELECT DISTINCT c.SITE_CODE
        FROM QOE_V2_COMPONENT_SCORE AS c
        WHERE c.RUN_KEY = :P_RUN_KEY AND c.TICK_END_UTC = :P_TICK_END_UTC
          AND c.RECORD_GRAIN = 'SITE' AND c.SITE_CODE IS NOT NULL
          AND UPPER(c.COMPONENT) IN (
              SELECT UPPER(r.COMPONENT) FROM QOE_V2_COMPONENT_REGISTRY AS r
              WHERE r.DEFINITION_VERSION = :v_definition_version AND r.PARAMETER_VERSION = :v_parameter_version
                AND r.INPUT_CONTEXT_HASH = :v_input_context_hash AND UPPER(r.COMPONENT_STATUS) NOT IN ('DEFERRED', 'INTERIM')
          )
    ),
    registry AS (
        SELECT
            UPPER(r.COMPONENT) AS COMPONENT,
            r.SOURCE_DATASET_IDS,
            r.PROVENANCE,
            r.MAX_AGE_S,
            r.PARAMETER_STATUS,
            UPPER(r.COMPONENT_STATUS) IN ('DEFERRED', 'INTERIM') AS IS_DEFERRED
        FROM QOE_V2_COMPONENT_REGISTRY AS r
        WHERE r.DEFINITION_VERSION = :v_definition_version
          AND r.PARAMETER_VERSION = :v_parameter_version
          AND r.INPUT_CONTEXT_HASH = :v_input_context_hash
    ),
    -- ControlUp is not a required input while Identity/Applications are deferred (decisions 68, 115).
    expected_inputs AS (
        SELECT column1 AS COMPONENT, column2 AS LOGICAL_INPUT, column3 AS FEATURE_TABLE
        FROM VALUES
            ('NETWORK', 'FEAT_SDWAN_EDGE_HEARTBEAT_5M', 'QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M'),
            ('NETWORK', 'FEAT_SDWAN_LINK_5M', 'QOE_FEAT_SDWAN_LINK_5M'),
            ('NETWORK', 'FEAT_SDWAN_PATH_5M', 'QOE_FEAT_SDWAN_PATH_5M'),
            ('NETWORK', 'FEAT_COLLECTOR_GUARD_5M', 'QOE_FEAT_COLLECTOR_GUARD_5M'),
            ('WIRELESS', 'FEAT_WIRELESS_SITE_5M', 'QOE_FEAT_WIRELESS_SITE_5M'),
            ('WIRELESS', 'FEAT_COLLECTOR_GUARD_5M', 'QOE_FEAT_COLLECTOR_GUARD_5M')
    ),
    -- A selector counts only when its logical input is bound for the run's binding set at the window start.
    selected_features AS (
        SELECT DISTINCT
            f.FEATURE_TABLE, f.FEATURE_MATERIALIZATION_ID, f.FEATURE_VERSION, f.OPAL_SHA256, f.FEATURE_CONTEXT_HASH,
            f.SOURCE_LINEAGE_ROW_COUNT, f.SOURCE_LINEAGE_HASH, e.LOGICAL_INPUT
        FROM QOE_V2_RUN_FEATURE_SOURCE AS f
        INNER JOIN expected_inputs AS e
            ON e.FEATURE_TABLE = f.FEATURE_TABLE
        INNER JOIN QOE_V2_INPUT_BINDING AS b
            ON b.BINDING_SET = :v_binding_set
           AND b.LOGICAL_INPUT = e.LOGICAL_INPUT
           AND b.EFFECTIVE_FROM_UTC <= :v_window_start_utc
           AND (b.EFFECTIVE_TO_UTC IS NULL OR :v_window_start_utc < b.EFFECTIVE_TO_UTC)
        WHERE f.RUN_KEY = :P_RUN_KEY AND f.REPLAY_MODE = :v_replay_mode
    ),
    selector_summary AS (
        SELECT
            e.COMPONENT,
            COUNT(DISTINCT e.LOGICAL_INPUT) AS EXPECTED_INPUT_COUNT,
            COUNT(DISTINCT f.LOGICAL_INPUT) AS SELECTED_INPUT_COUNT,
            COUNT(f.FEATURE_MATERIALIZATION_ID) AS SELECTOR_ROW_COUNT,
            ARRAY_AGG(DISTINCT f.FEATURE_TABLE) WITHIN GROUP (ORDER BY f.FEATURE_TABLE) AS FEATURE_TABLES,
            ARRAY_AGG(DISTINCT f.FEATURE_MATERIALIZATION_ID) WITHIN GROUP (ORDER BY f.FEATURE_MATERIALIZATION_ID) AS FEATURE_MATERIALIZATION_IDS,
            ARRAY_AGG(DISTINCT f.LOGICAL_INPUT) WITHIN GROUP (ORDER BY f.LOGICAL_INPUT) AS LOGICAL_INPUTS,
            ARRAY_AGG(DISTINCT e.LOGICAL_INPUT) WITHIN GROUP (ORDER BY e.LOGICAL_INPUT) AS EXPECTED_LOGICAL_INPUTS,
            IFF(COUNT(f.SOURCE_LINEAGE_HASH) = 0, NULL,
                SHA2(LISTAGG(DISTINCT f.SOURCE_LINEAGE_HASH, '|') WITHIN GROUP (ORDER BY f.SOURCE_LINEAGE_HASH), 256)) AS SOURCE_LINEAGE_HASH
        FROM expected_inputs AS e
        LEFT JOIN selected_features AS f
            ON f.LOGICAL_INPUT = e.LOGICAL_INPUT
        GROUP BY e.COMPONENT
    ),
    -- Each pinned materialization is checked on its own: actual lineage rows and the canonical lineage hash (as R__10
    -- computes it) must match the run selector, so offsetting count errors or a same-count identity change cannot resolve.
    -- Lineage identity fields are normalized exactly as QOE_V2_VALIDATE_CONTEXT does before hashing (R__10 LIN CTE).
    lineage_rows AS (
        SELECT
            l.FEATURE_MATERIALIZATION_ID, l.FEATURE_TABLE, l.FEATURE_VERSION, l.OPAL_SHA256, l.FEATURE_CONTEXT_HASH,
            TRIM(l.SOURCE_DATASET_ID) AS SOURCE_DATASET_ID, TRIM(l.ROUTE) AS ROUTE, l.SOURCE_ORDINAL,
            TRIM(l.SCOPE_KIND) AS SCOPE_KIND, TRIM(l.SCOPE_VERSION) AS SCOPE_VERSION,
            LOWER(TRIM(COALESCE(l.SCOPE_HASH, ''))) AS SCOPE_HASH, LOWER(TRIM(l.CONTEXT_HASH)) AS CONTEXT_HASH, l.INGEST_RUN_ID
        FROM IDENTIFIER(:v_lineage_table) AS l
        INNER JOIN selected_features AS f
            ON l.FEATURE_MATERIALIZATION_ID = f.FEATURE_MATERIALIZATION_ID
           AND l.FEATURE_TABLE = f.FEATURE_TABLE
           AND l.FEATURE_VERSION = f.FEATURE_VERSION
           AND l.OPAL_SHA256 = f.OPAL_SHA256
           AND l.FEATURE_CONTEXT_HASH = f.FEATURE_CONTEXT_HASH
    ),
    -- Each pinned materialization is checked on its own: actual lineage rows and the canonical lineage hash (as R__10
    -- computes it) must match the run selector, so offsetting count errors or a same-count identity change cannot resolve.
    materialization_lineage AS (
        SELECT
            f.FEATURE_MATERIALIZATION_ID,
            f.FEATURE_TABLE,
            f.SOURCE_LINEAGE_ROW_COUNT,
            f.SOURCE_LINEAGE_HASH,
            COUNT(l.FEATURE_MATERIALIZATION_ID) AS ACTUAL_ROW_COUNT,
            SHA2(LISTAGG(CONCAT(l.FEATURE_TABLE, '|', l.FEATURE_VERSION, '|', l.OPAL_SHA256, '|', l.FEATURE_CONTEXT_HASH, '|',
                    l.SOURCE_DATASET_ID, '|', l.ROUTE, '|', TO_VARCHAR(l.SOURCE_ORDINAL), '|', l.SCOPE_KIND, '|', l.SCOPE_VERSION, '|',
                    l.SCOPE_HASH, '|', l.CONTEXT_HASH, '|', l.INGEST_RUN_ID), '|')
                WITHIN GROUP (ORDER BY l.SOURCE_ORDINAL, l.SOURCE_DATASET_ID, l.ROUTE, l.SCOPE_KIND, l.SCOPE_VERSION, l.SCOPE_HASH,
                    l.CONTEXT_HASH, l.INGEST_RUN_ID), 256) AS ACTUAL_LINEAGE_HASH
        FROM selected_features AS f
        LEFT JOIN lineage_rows AS l
            ON l.FEATURE_MATERIALIZATION_ID = f.FEATURE_MATERIALIZATION_ID
           AND l.FEATURE_TABLE = f.FEATURE_TABLE
        GROUP BY f.FEATURE_MATERIALIZATION_ID, f.FEATURE_TABLE, f.SOURCE_LINEAGE_ROW_COUNT, f.SOURCE_LINEAGE_HASH
    ),
    lineage_summary AS (
        SELECT
            e.COMPONENT,
            COUNT_IF(m.ACTUAL_ROW_COUNT = 0) AS UNRESOLVED_MATERIALIZATIONS,
            COUNT_IF(m.ACTUAL_ROW_COUNT > 0 AND m.ACTUAL_ROW_COUNT <> m.SOURCE_LINEAGE_ROW_COUNT) AS COUNT_MISMATCHES,
            COUNT_IF(m.ACTUAL_ROW_COUNT > 0 AND m.ACTUAL_LINEAGE_HASH <> m.SOURCE_LINEAGE_HASH) AS HASH_MISMATCHES
        FROM expected_inputs AS e
        LEFT JOIN selected_features AS f
            ON f.LOGICAL_INPUT = e.LOGICAL_INPUT
        LEFT JOIN materialization_lineage AS m
            ON m.FEATURE_MATERIALIZATION_ID = f.FEATURE_MATERIALIZATION_ID
           AND m.FEATURE_TABLE = f.FEATURE_TABLE
        GROUP BY e.COMPONENT
    ),
    component_datasets AS (
        SELECT e.COMPONENT, ARRAY_AGG(DISTINCT l.SOURCE_DATASET_ID) WITHIN GROUP (ORDER BY l.SOURCE_DATASET_ID) AS SOURCE_DATASET_IDS
        FROM expected_inputs AS e
        LEFT JOIN selected_features AS f
            ON f.LOGICAL_INPUT = e.LOGICAL_INPUT
        LEFT JOIN lineage_rows AS l
            ON l.FEATURE_MATERIALIZATION_ID = f.FEATURE_MATERIALIZATION_ID
           AND l.FEATURE_TABLE = f.FEATURE_TABLE
        GROUP BY e.COMPONENT
    ),
    source_summary AS (
        SELECT
            s.COMPONENT, s.FEATURE_TABLES, s.FEATURE_MATERIALIZATION_IDS, s.LOGICAL_INPUTS,
            s.EXPECTED_LOGICAL_INPUTS, d.SOURCE_DATASET_IDS, s.SOURCE_LINEAGE_HASH,
            CASE
                WHEN s.SELECTOR_ROW_COUNT = 0 THEN 'UNRESOLVED_SELECTOR'
                WHEN s.SELECTOR_ROW_COUNT > s.SELECTED_INPUT_COUNT THEN 'AMBIGUOUS_SELECTOR'
                WHEN s.SELECTED_INPUT_COUNT < s.EXPECTED_INPUT_COUNT THEN 'PARTIAL_SELECTOR'
                WHEN l.UNRESOLVED_MATERIALIZATIONS > 0 THEN 'UNRESOLVED_LINEAGE'
                WHEN l.COUNT_MISMATCHES > 0 THEN 'LINEAGE_COUNT_MISMATCH'
                WHEN l.HASH_MISMATCHES > 0 THEN 'LINEAGE_HASH_MISMATCH'
                ELSE 'RESOLVED'
            END AS SOURCE_LINEAGE_STATUS
        FROM selector_summary AS s
        INNER JOIN lineage_summary AS l
            ON l.COMPONENT = s.COMPONENT
        INNER JOIN component_datasets AS d
            ON d.COMPONENT = s.COMPONENT
    ),
    cells AS (
        SELECT
            s.SITE_CODE, g.COMPONENT, g.IS_DEFERRED, g.PARAMETER_STATUS AS REGISTRY_PARAMETER_STATUS,
            g.SOURCE_DATASET_IDS AS REGISTRY_DATASET_IDS, g.PROVENANCE AS REGISTRY_PROVENANCE, g.MAX_AGE_S AS REGISTRY_MAX_AGE_S,
            c.COMPONENT IS NOT NULL AS HAS_COMPONENT_ROW,
            c.SCORE_VALUE, c.COMPONENT_STATE, c.PROVENANCE, c.FRESHNESS_STATE AS COMPONENT_FRESHNESS_STATE,
            c.AGE_S, c.MAX_AGE_S, c.CONFIDENCE, c.REASON_CODE, c.SOURCE_DATASET_ID, c.JOIN_METHOD AS COMPONENT_JOIN_METHOD,
            c.PARAMETER_STATUS AS COMPONENT_PARAMETER_STATUS,
            p.SOURCE_DATASET_IDS, p.LOGICAL_INPUTS, p.EXPECTED_LOGICAL_INPUTS, p.FEATURE_TABLES,
            p.FEATURE_MATERIALIZATION_IDS, p.SOURCE_LINEAGE_HASH,
            CASE
                WHEN g.IS_DEFERRED THEN 'NOT_APPLICABLE'
                WHEN p.COMPONENT IS NULL THEN 'UNRESOLVED_INPUT_MAPPING'
                ELSE p.SOURCE_LINEAGE_STATUS
            END AS SOURCE_LINEAGE_STATUS
        FROM sites AS s
        CROSS JOIN registry AS g
        LEFT JOIN QOE_V2_COMPONENT_SCORE AS c
            ON c.RUN_KEY = :P_RUN_KEY
           AND c.TICK_END_UTC = :P_TICK_END_UTC
           AND c.RECORD_GRAIN = 'SITE'
           AND c.SITE_CODE = s.SITE_CODE
           AND UPPER(c.COMPONENT) = g.COMPONENT
           AND NOT g.IS_DEFERRED
        LEFT JOIN source_summary AS p
            ON p.COMPONENT = g.COMPONENT
    ),
    coverage_rows AS (
        SELECT
            x.*,
            -- OBSERVED, EXCLUDED and UNRESOLVED partition ELIGIBLE: UNRESOLVED (no score or unresolved lineage) wins over
            -- EXCLUDED (scored but not fresh), which wins over OBSERVED. Deferred cells count in none of them.
            NOT x.IS_DEFERRED AND (x.SCORE_VALUE IS NULL OR x.SOURCE_LINEAGE_STATUS <> 'RESOLVED') AS IS_UNRESOLVED,
            CASE
                WHEN x.HAS_COMPONENT_ROW THEN x.COMPONENT_FRESHNESS_STATE
                WHEN x.IS_DEFERRED THEN 'PENDING'
                ELSE 'NO_DATA'
            END AS FRESHNESS_STATE,
            CASE
                WHEN NOT x.HAS_COMPONENT_ROW AND x.IS_DEFERRED THEN 'DEFERRED'
                WHEN x.SCORE_VALUE IS NULL THEN 'EMPTY'
                WHEN x.COMPONENT_FRESHNESS_STATE <> 'MEASURED' THEN x.COMPONENT_FRESHNESS_STATE
                ELSE UPPER(COALESCE(x.PROVENANCE, x.REGISTRY_PROVENANCE))
            END AS COVERAGE_STATUS,
            CASE
                WHEN NOT x.HAS_COMPONENT_ROW AND x.IS_DEFERRED THEN 'DEFERRED_BY_POC_SCOPE'
                WHEN NOT x.HAS_COMPONENT_ROW THEN 'NO_COMPONENT_OUTPUT'
                ELSE COALESCE(x.COMPONENT_JOIN_METHOD, 'SITE_CODE_EXACT')
            END AS COVERAGE_JOIN_METHOD,
            CASE
                WHEN NOT x.HAS_COMPONENT_ROW AND x.IS_DEFERRED THEN 'DEFERRED_BY_POC_SCOPE'
                WHEN NOT x.HAS_COMPONENT_ROW THEN 'NO_COMPONENT_SCORE_ROW'
                WHEN x.COMPONENT_FRESHNESS_STATE = 'STALE' THEN 'EXCEEDS_MAX_AGE'
                WHEN x.COMPONENT_FRESHNESS_STATE <> 'MEASURED' THEN x.COMPONENT_FRESHNESS_STATE
            END AS FRESHNESS_REASON
        FROM cells AS x
    )
    SELECT
        r.RUN_KEY, r.INCIDENT_ID, :P_TICK_END_UTC, r.DEFINITION_VERSION, r.PARAMETER_VERSION, r.INPUT_CONTEXT_HASH,
        CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ,
        c.SITE_CODE, c.COMPONENT,
        COALESCE(c.PROVENANCE, c.REGISTRY_PROVENANCE),
        c.COVERAGE_STATUS,
        1,
        IFF(NOT c.IS_UNRESOLVED AND c.SCORE_VALUE IS NOT NULL AND c.FRESHNESS_STATE = 'MEASURED', 1, 0),
        IFF(NOT c.IS_UNRESOLVED AND c.SCORE_VALUE IS NOT NULL AND c.FRESHNESS_STATE <> 'MEASURED', 1, 0),
        IFF(c.IS_UNRESOLVED, 1, 0),
        c.COVERAGE_JOIN_METHOD,
        IFF(c.IS_DEFERRED, c.REGISTRY_DATASET_IDS, COALESCE(c.SOURCE_DATASET_IDS, ARRAY_CONSTRUCT())),
        COALESCE(c.LOGICAL_INPUTS, ARRAY_CONSTRUCT()),
        COALESCE(c.EXPECTED_LOGICAL_INPUTS, ARRAY_CONSTRUCT()),
        COALESCE(c.FEATURE_TABLES, ARRAY_CONSTRUCT()),
        COALESCE(c.FEATURE_MATERIALIZATION_IDS, ARRAY_CONSTRUCT()),
        c.SOURCE_LINEAGE_STATUS,
        c.SOURCE_LINEAGE_HASH,
        SHA2(CONCAT(r.INPUT_CONTEXT_HASH, '|', c.COMPONENT, '|', TO_CHAR(:P_TICK_END_UTC, 'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"'), '|', COALESCE(c.SOURCE_LINEAGE_HASH, 'NO_LINEAGE')), 256),
        r.PARAMETER_VERSION,
        c.FRESHNESS_STATE,
        COALESCE(c.COMPONENT_STATE, IFF(c.IS_DEFERRED, 'PENDING', 'NO_DATA')),
        c.CONFIDENCE,
        c.AGE_S,
        COALESCE(c.MAX_AGE_S, c.REGISTRY_MAX_AGE_S),
        c.FRESHNESS_REASON,
        c.SCORE_VALUE,
        c.REASON_CODE,
        c.SOURCE_DATASET_ID,
        -- PROVISIONAL from the run, registry or component row is kept, so provisional scores are never republished as approved.
        IFF('PROVISIONAL' IN (r.PARAMETER_STATUS, c.REGISTRY_PARAMETER_STATUS, COALESCE(c.COMPONENT_PARAMETER_STATUS, '')), 'PROVISIONAL', r.PARAMETER_STATUS)
    FROM coverage_rows AS c
    CROSS JOIN run_context AS r;

    LET v_status_counts VARIANT := (
        WITH TICK_ROWS AS (
            SELECT COMPONENT, SCORE_VALUE, SOURCE_LINEAGE_STATUS,
                   COALESCE(COMPONENT_REASON_CODE, FRESHNESS_REASON) AS NULL_REASON
            FROM QOE_V2_COVERAGE
            WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC
        ), NULL_REASONS AS (
            SELECT NULL_REASON, COUNT(*) AS REASON_ROWS FROM TICK_ROWS WHERE SCORE_VALUE IS NULL GROUP BY NULL_REASON
        )
        SELECT OBJECT_CONSTRUCT_KEEP_NULL(
            'rows_written', (SELECT COUNT(*) FROM TICK_ROWS),
            'measured_rows', (SELECT COUNT(SCORE_VALUE) FROM TICK_ROWS),
            'lineage_rows', (SELECT COUNT_IF(SOURCE_LINEAGE_STATUS <> 'NOT_APPLICABLE') FROM TICK_ROWS),
            'resolved_rows', (SELECT COUNT_IF(SOURCE_LINEAGE_STATUS = 'RESOLVED') FROM TICK_ROWS),
            'null_reason_counts', (SELECT OBJECT_AGG(NULL_REASON, REASON_ROWS::VARIANT) FROM NULL_REASONS)
        )
    );
    LET v_rows_written NUMBER := AS_INTEGER(v_status_counts:rows_written);
    LET v_measured_rows NUMBER := AS_INTEGER(v_status_counts:measured_rows);
    LET v_lineage_rows NUMBER := AS_INTEGER(v_status_counts:lineage_rows);
    LET v_resolved_rows NUMBER := AS_INTEGER(v_status_counts:resolved_rows);

    -- Decision 78: BLOCKED only when no active component's source lineage resolves; a BLOCKED call keeps no rows (decision 116).
    IF (v_lineage_rows > 0 AND v_resolved_rows = 0) THEN
        DELETE FROM QOE_V2_COVERAGE WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC;
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'BLOCKED', 'rows_written', 0, 'reason', 'SOURCE_LINEAGE_UNRESOLVED',
            'unresolved_rows', v_lineage_rows);
    END IF;
    -- Decision 78: OK when coverage is computed; NULL-score cells keep their reason and are counted per reason.
    RETURN OBJECT_CONSTRUCT_KEEP_NULL(
        'status', 'OK', 'rows_written', v_rows_written,
        'reason', IFF(v_measured_rows = v_rows_written AND v_resolved_rows = v_lineage_rows, 'COVERAGE_COMPLETE', 'COVERAGE_PARTIAL'),
        'measured_rows', v_measured_rows, 'unresolved_rows', v_lineage_rows - v_resolved_rows,
        'null_reason_counts', v_status_counts:null_reason_counts
    );
EXCEPTION
    WHEN OTHER THEN
        v_error_reason := LEFT(SQLERRM, 500);
        v_error_state := SQLSTATE;
        -- Decision 116: a FAILED call leaves no rows for this tick.
        DELETE FROM QOE_V2_COVERAGE WHERE RUN_KEY = :P_RUN_KEY AND TICK_END_UTC = :P_TICK_END_UTC;
        RETURN OBJECT_CONSTRUCT_KEEP_NULL('status', 'FAILED', 'rows_written', 0, 'reason', v_error_reason, 'sqlstate', v_error_state);
END;
$$;
