import json
import os
from datetime import datetime, timezone
from decimal import Decimal

SRC = os.environ.get("QOE_SNOWFLAKE_SCHEMA_FQN", "HEALTH_OPS_DB.STG_OBSERVE")

QUERIES = {
    "latest_frame": f"""SELECT FRAME_ID, MAPPING_SNAPSHOT_ID, STATUS, CURRENT_SCORE_PERIOD, BASELINE_PERIOD,
        SOURCE_WINDOW_START_UTC, SOURCE_WINDOW_END_UTC, SOURCE_AS_OF_UTC, WAREHOUSE_INGESTED_AT_UTC,
        MAPPING_AS_OF_UTC, PUBLISHED_AT_UTC, PUBLICATION_STATUS, OUTPUT_ROW_COUNT, OUTPUT_ROW_HASH,
        SCORING_STATUS, SCORE_MODEL_VERSION,
        SCORE_PARAMETER_VERSION, SCORE_SCALE, STALE, MISSING_REASON, STALE_REASON, COVERAGE_STATUS,
        COVERAGE_SUMMARY, CALIBRATION, METHOD_CALIBRATION, SIGNALS, SOURCE_METADATA,
        BASELINE_SCORE_MODEL_VERSION, BASELINE_SCORE_PARAMETER_VERSION, BASELINE_SCORE_SCALE,
        BASELINE_SOURCE_WINDOW_START_UTC, BASELINE_SOURCE_WINDOW_END_UTC
        FROM {SRC}.QOE_DASHBOARD_LIVE_FRAME WHERE STATUS='PUBLISHED'
        ORDER BY SOURCE_AS_OF_UTC DESC, PUBLISHED_AT_UTC DESC, FRAME_ID DESC LIMIT 1""",
    "latest_mapping_snapshot": f"""SELECT MAPPING_SNAPSHOT_ID, MAPPING_AS_OF_UTC
        FROM {SRC}.QOE_DASHBOARD_LIVE_ENTITY
        QUALIFY ROW_NUMBER() OVER (ORDER BY MAPPING_AS_OF_UTC DESC, CREATED_AT_UTC DESC)=1""",
    "entities": f"""SELECT ENTITY_KIND, ENTITY_ID, CAMPUS_CODE, DISPLAY_NAME, PHYSICAL_MEMBERS,
        MEMBERSHIP_COMPLETE, METADATA_MEMBERSHIP_COMPLETE, HOME_MISSING, EXPECTED_MAPPED_MEMBERS,
        METADATA_UNSCORED_MEMBER_COUNT, MAPPING_STATUS, BASELINE_COMPATIBLE, SCORE_STATUS, MISSING_REASONS
        FROM {SRC}.QOE_DASHBOARD_LIVE_ENTITY WHERE MAPPING_SNAPSHOT_ID=?
        ORDER BY ENTITY_KIND, ENTITY_ID""",
    "mappings": f"""SELECT RECORD_KIND, SOURCE_CODE, PHYSICAL_SITE_CODE, ENTITY_KIND, ENTITY_ID,
        CAMPUS_CODE, DISPLAY_NAME, SITE_TYPE, PREVIOUS_SITE_CODES, CONTEXT_ONLY, SITE_STATUS, OPERATIONAL_STATUS,
        MAPPING_STATUS, MAPPING_AS_OF_UTC, SOURCE_UUID, SOURCE_DOMAIN,
        SOURCE_CATALOG_PRESENT, SOURCE_REPORTING_PRESENT
        FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING WHERE MAPPING_SNAPSHOT_ID=?
        ORDER BY RECORD_KIND, ENTITY_KIND, ENTITY_ID, PHYSICAL_SITE_CODE, SOURCE_CODE""",
    "scores": f"""WITH latest_frame AS (
            SELECT SOURCE_AS_OF_UTC AS MAX_TICK_END_UTC, SCORE_MODEL_VERSION, SCORE_PARAMETER_VERSION
            FROM {SRC}.QOE_DASHBOARD_LIVE_FRAME
            WHERE STATUS='PUBLISHED'
            ORDER BY SOURCE_AS_OF_UTC DESC, PUBLISHED_AT_UTC DESC, FRAME_ID DESC
            LIMIT 1
        ), recent_ticks AS (
            SELECT DISTINCT s.TICK_END_UTC
            FROM {SRC}.QOE_DASHBOARD_LIVE_SCORE s
            JOIN {SRC}.QOE_DASHBOARD_LIVE_FRAME f ON f.FRAME_ID=s.FRAME_ID
            CROSS JOIN latest_frame lf
            WHERE s.PERIOD='LIVE' AND f.STATUS='PUBLISHED'
              AND COALESCE(f.SCORE_SCALE, '0-10') = '0-10'
              AND s.TICK_END_UTC <= lf.MAX_TICK_END_UTC
            ORDER BY s.TICK_END_UTC DESC
            LIMIT 288
        )
        SELECT s.ENTITY_KIND, s.ENTITY_ID, s.PERIOD, s.TICK_END_UTC,
            ROUND(s.CONNECTIVITY_SCORE, 2) AS CONNECTIVITY_SCORE,
            ROUND(s.NETWORK_QUALITY_SCORE, 2) AS NETWORK_QUALITY_SCORE,
            ROUND(s.WIRELESS_SCORE, 2) AS WIRELESS_SCORE,
            ROUND(s.QOE_SCORE, 2) AS QOE_SCORE,
            s.QOE_BAND,
            s.GOOD_MIN, s.POOR_BELOW, s.N_COMPONENTS, s.MEMBERSHIP_COMPLETE, s.HOME_MISSING,
            s.EXPECTED_MAPPED_MEMBERS, s.METADATA_UNSCORED_MEMBER_COUNT,
            IFF(s.TICK_END_UTC = lf.MAX_TICK_END_UTC, s.METRIC_COVERAGE, NULL) AS METRIC_COVERAGE,
            IFF(s.TICK_END_UTC = lf.MAX_TICK_END_UTC, s.COMPONENT_COVERAGE, NULL) AS COMPONENT_COVERAGE,
            s.SCORE_PARTIAL, s.SCORE_STATUS, s.CALIBRATION_STATUS,
            IFF(s.TICK_END_UTC = lf.MAX_TICK_END_UTC, s.MISSING_REASONS, NULL) AS MISSING_REASONS,
            s.CREATED_AT_UTC
        FROM {SRC}.QOE_DASHBOARD_LIVE_SCORE s
        JOIN {SRC}.QOE_DASHBOARD_LIVE_FRAME f ON f.FRAME_ID=s.FRAME_ID
        JOIN recent_ticks rt ON rt.TICK_END_UTC=s.TICK_END_UTC
        JOIN {SRC}.QOE_DASHBOARD_LIVE_ENTITY cur_e
          ON cur_e.MAPPING_SNAPSHOT_ID=? AND cur_e.ENTITY_ID=s.ENTITY_ID
        CROSS JOIN latest_frame lf
        WHERE s.PERIOD='LIVE' AND f.STATUS='PUBLISHED'
          AND COALESCE(f.SCORE_SCALE, '0-10') = '0-10'
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY s.ENTITY_ID, s.TICK_END_UTC
            ORDER BY IFF(f.SCORE_MODEL_VERSION = lf.SCORE_MODEL_VERSION
                         AND f.SCORE_PARAMETER_VERSION IS NOT DISTINCT FROM lf.SCORE_PARAMETER_VERSION, 0, 1),
                     f.PUBLISHED_AT_UTC DESC, s.CREATED_AT_UTC DESC
        ) = 1
        ORDER BY s.TICK_END_UTC, s.ENTITY_ID""",
    "baseline_scores": f"""SELECT s.ENTITY_KIND, s.ENTITY_ID, s.PERIOD, s.TICK_END_UTC,
        s.CONNECTIVITY_SCORE, s.NETWORK_QUALITY_SCORE, s.WIRELESS_SCORE, s.QOE_SCORE, s.QOE_BAND,
        s.GOOD_MIN, s.POOR_BELOW, s.N_COMPONENTS, s.MEMBERSHIP_COMPLETE, s.HOME_MISSING,
        s.EXPECTED_MAPPED_MEMBERS, s.METADATA_UNSCORED_MEMBER_COUNT, s.METRIC_COVERAGE,
        s.COMPONENT_COVERAGE, s.SCORE_PARTIAL, s.CREATED_AT_UTC
        FROM {SRC}.QOE_DASHBOARD_LIVE_SCORE s JOIN {SRC}.QOE_DASHBOARD_LIVE_ENTITY e
          ON e.ENTITY_ID=s.ENTITY_ID AND e.MAPPING_SNAPSHOT_ID=? AND e.BASELINE_COMPATIBLE=TRUE
        WHERE s.PERIOD IN ('BAU', 'BAU_REFERENCE') ORDER BY s.TICK_END_UTC, s.ENTITY_ID""",
    "entity_signals": f"""SELECT ENTITY_ID, MODEL_FAMILY, SIGNAL_NAME, STATE_LABEL, ALERT_ACTIVE,
        ROUND(Z_SCORE, 2) AS Z_SCORE, ROUND(CUSUM_STAT, 2) AS CUSUM_STAT, TICK_END_UTC
        FROM {SRC}.QOE_LIVE_MODEL_SIGNAL_5M
        WHERE TICK_END_UTC = (SELECT MAX(TICK_END_UTC) FROM {SRC}.QOE_LIVE_MODEL_SIGNAL_5M)
          AND ALERT_ACTIVE = TRUE
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY ENTITY_ID, MODEL_FAMILY
            ORDER BY COALESCE(Z_SCORE, 0) DESC, COALESCE(CUSUM_STAT, 0) DESC
        ) = 1""",
    "site_edges": f"""WITH latest_hb AS (
            SELECT EDGE_ID, TICK_END_UTC, N_SUCCESS_POLLS, AGE_S, LATEST_POLL_OUTCOME
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M
            WHERE REPLAY_MODE = 'as_of_event'
              AND TICK_END_UTC >= DATEADD(
                  'hour', -2,
                  (
                      SELECT MAX(TICK_END_UTC)
                      FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M
                      WHERE REPLAY_MODE = 'as_of_event'
                  )
              )
            QUALIFY ROW_NUMBER() OVER (PARTITION BY EDGE_ID ORDER BY TICK_END_UTC DESC) = 1
        )
        SELECT m.ENTITY_ID, m.PHYSICAL_SITE_CODE, m.SOURCE_UUID AS EDGE_ID,
               d.EDGE_NAME, d.EDGE_STATE,
               h.TICK_END_UTC, h.N_SUCCESS_POLLS, h.AGE_S, h.LATEST_POLL_OUTCOME
        FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING m
        LEFT JOIN {SRC}.QOE_DIM_SDWAN_EDGE_CURRENT d ON d.LOGICAL_ID = m.SOURCE_UUID
        LEFT JOIN latest_hb h ON h.EDGE_ID = m.SOURCE_UUID
        WHERE m.MAPPING_SNAPSHOT_ID = ? AND m.RECORD_KIND = 'SOURCE'
          AND m.SOURCE_DOMAIN = 'sdwan' AND m.MAPPING_STATUS = 'MAPPED'
        ORDER BY m.ENTITY_ID, d.EDGE_NAME, m.SOURCE_UUID""",
    "site_links": f"""WITH max_t AS (
            SELECT MAX(TICK_END_UTC) AS MT FROM {SRC}.QOE_LIVE_FEAT_SDWAN_LINK_5M WHERE REPLAY_MODE='as_of_event'
        ), recent_24h AS (
            SELECT l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' ') AS LINK_ID,
                   COUNT(DISTINCT l.TICK_END_UTC) AS TICKS_24H,
                   COUNT(DISTINCT IFF(COALESCE(l.LINK_UP, l.N_LINK_SUCCESS_POLLS > 0), l.TICK_END_UTC, NULL)) AS UP_24H,
                   ROUND(AVG(IFF(l.LATENCY_P95_MS > 0, l.LATENCY_P95_MS, NULL)), 2) AS AVG_LAT_24H,
                   MAX(l.TICK_END_UTC) AS LAST_SEEN_UTC,
                   DATEDIFF('minute', MAX(l.TICK_END_UTC), max_t.MT) AS MINS_STALE,
                   MAX_BY(l.LINK_STATE, l.TICK_END_UTC) AS LAST_STATE_24H
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_LINK_5M l CROSS JOIN max_t
            WHERE l.REPLAY_MODE = 'as_of_event' AND l.TICK_END_UTC > DATEADD('hour', -24, max_t.MT)
            GROUP BY 1, 2, max_t.MT
        ), latest_lk AS (
            SELECT l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' ') AS LINK_ID, l.TICK_END_UTC,
                   l.LINK_UP,
                   l.LINK_STATE,
                   ROUND(l.LATENCY_P95_MS, 2) AS LAT_P95,
                   ROUND(l.JITTER_P95_MS, 2) AS JIT_P95,
                   ROUND(l.LOSS_PKTS_P95, 2) AS LOSS_P95
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_LINK_5M l CROSS JOIN max_t
            WHERE l.REPLAY_MODE = 'as_of_event' AND l.TICK_END_UTC >= DATEADD('hour', -2, max_t.MT)
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' ')
                ORDER BY l.TICK_END_UTC DESC, IFF(l.LINK_STATE = 'stable', 0, 1)
            ) = 1
        ), latest_velo AS (
            SELECT EDGE_ID, REGEXP_REPLACE(TRIM(LINK_ID), '\\\\s+', ' ') AS LINK_ID,
                   ROUND(VELO_SCORE, 2) AS VELO_SCORE,
                   ROUND(VOICE_SCORE, 2) AS VOICE_SCORE,
                   ROUND(VIDEO_SCORE, 2) AS VIDEO_SCORE,
                   ROUND(TX_SCORE, 2) AS TX_SCORE
            FROM {SRC}.QOE_LIVE_VELO_LINK_SCORE_5M
            WHERE BUCKET_END_UTC >= DATEADD(
                'hour', -2, (SELECT MAX(BUCKET_END_UTC) FROM {SRC}.QOE_LIVE_VELO_LINK_SCORE_5M)
            )
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY EDGE_ID, REGEXP_REPLACE(TRIM(LINK_ID), '\\\\s+', ' ')
                ORDER BY BUCKET_END_UTC DESC
            ) = 1
        )
        SELECT m.ENTITY_ID, r.EDGE_ID, r.LINK_ID,
               lk.LINK_UP,
               lk.LINK_STATE,
               lk.LAT_P95, lk.JIT_P95, lk.LOSS_P95,
               r.UP_24H, r.TICKS_24H, r.AVG_LAT_24H, r.MINS_STALE, r.LAST_STATE_24H, lk.TICK_END_UTC,
               vl.VELO_SCORE, vl.VOICE_SCORE, vl.VIDEO_SCORE, vl.TX_SCORE,
               CASE WHEN d.VCO_LINK_NAMES IS NULL OR ARRAY_SIZE(d.VCO_LINK_NAMES) = 0 THEN TRUE
                    ELSE ARRAY_CONTAINS(r.LINK_ID::VARIANT, d.VCO_LINK_NAMES) END AS IN_VCO
        FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING m
        JOIN recent_24h r ON r.EDGE_ID = m.SOURCE_UUID
        LEFT JOIN {SRC}.QOE_DIM_SDWAN_EDGE_CURRENT d ON d.LOGICAL_ID = r.EDGE_ID
        LEFT JOIN latest_lk lk ON lk.EDGE_ID = r.EDGE_ID AND lk.LINK_ID = r.LINK_ID
        LEFT JOIN latest_velo vl ON vl.EDGE_ID = r.EDGE_ID AND vl.LINK_ID = r.LINK_ID
        WHERE m.MAPPING_SNAPSHOT_ID = ? AND m.RECORD_KIND = 'SOURCE'
          AND m.SOURCE_DOMAIN = 'sdwan' AND m.MAPPING_STATUS = 'MAPPED'
        ORDER BY m.ENTITY_ID, r.EDGE_ID, r.LINK_ID""",
    "site_hubs": f"""WITH max_h AS (
            SELECT MAX(BUCKET_END_UTC) AS MT FROM {SRC}.QOE_LIVE_VELO_HUB_SCORE_5M
        ), latest_h AS (
            SELECT h.EDGE_ID, h.PEER_NAME, h.IS_HUB_CLUSTER,
                   ROUND(h.VELO_SCORE, 2) AS VELO_SCORE,
                   ROUND(h.VOICE_SCORE, 2) AS VOICE_SCORE,
                   ROUND(h.VIDEO_SCORE, 2) AS VIDEO_SCORE,
                   ROUND(h.TX_SCORE, 2) AS TX_SCORE,
                   h.BUCKET_END_UTC
            FROM {SRC}.QOE_LIVE_VELO_HUB_SCORE_5M h CROSS JOIN max_h
            WHERE h.BUCKET_END_UTC >= DATEADD('minute', -20, max_h.MT)
            QUALIFY ROW_NUMBER() OVER (PARTITION BY h.EDGE_ID, h.PEER_NAME ORDER BY h.BUCKET_END_UTC DESC) = 1
        )
        SELECT m.ENTITY_ID, h.EDGE_ID, h.PEER_NAME, h.IS_HUB_CLUSTER,
               h.VELO_SCORE, h.VOICE_SCORE, h.VIDEO_SCORE, h.TX_SCORE, h.BUCKET_END_UTC
        FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING m
        JOIN latest_h h ON h.EDGE_ID = m.SOURCE_UUID
        WHERE m.MAPPING_SNAPSHOT_ID = ? AND m.RECORD_KIND = 'SOURCE'
          AND m.SOURCE_DOMAIN = 'sdwan' AND m.MAPPING_STATUS = 'MAPPED'
          AND h.IS_HUB_CLUSTER = TRUE
        ORDER BY m.ENTITY_ID, h.EDGE_ID, h.VELO_SCORE ASC NULLS LAST, h.PEER_NAME""",
    "hub_clusters": f"""WITH max_h AS (
            SELECT MAX(BUCKET_END_UTC) AS MT FROM {SRC}.QOE_LIVE_VELO_HUB_SCORE_5M
        ), latest_h AS (
            SELECT EDGE_ID, PEER_NAME, VELO_SCORE, VOICE_SCORE, VIDEO_SCORE, TX_SCORE, BUCKET_END_UTC
            FROM {SRC}.QOE_LIVE_VELO_HUB_SCORE_5M, max_h
            WHERE IS_HUB_CLUSTER = TRUE AND BUCKET_END_UTC >= DATEADD('minute', -15, max_h.MT)
            QUALIFY ROW_NUMBER() OVER (PARTITION BY EDGE_ID, PEER_NAME ORDER BY BUCKET_END_UTC DESC) = 1
        ), mapped AS (
            SELECT SOURCE_UUID AS EDGE_ID, ENTITY_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'sdwan' AND MAPPING_STATUS = 'MAPPED'
        )
        SELECT h.PEER_NAME,
               COUNT(DISTINCT h.EDGE_ID) AS CONNECTED_EDGES,
               ROUND(AVG(h.VELO_SCORE), 2) AS VELO_SCORE,
               ROUND(AVG(h.VOICE_SCORE), 2) AS VOICE_SCORE,
               ROUND(AVG(h.VIDEO_SCORE), 2) AS VIDEO_SCORE,
               ROUND(AVG(h.TX_SCORE), 2) AS TX_SCORE,
               ROUND(AVG(sc.QOE_SCORE), 2) AS AVG_QRC3C_QOE,
               ROUND(AVG(sc.NETWORK_QUALITY_SCORE), 2) AS AVG_QRC3C_NQ,
               ROUND(AVG(h.VELO_SCORE) - AVG(sc.QOE_SCORE), 2) AS DELTA_VELO_VS_QOE,
               MAX(h.BUCKET_END_UTC) AS AS_OF_UTC
        FROM latest_h h
        LEFT JOIN mapped m ON m.EDGE_ID = h.EDGE_ID
        LEFT JOIN {SRC}.QOE_DASHBOARD_LIVE_SCORE sc ON sc.FRAME_ID = ? AND sc.ENTITY_ID = m.ENTITY_ID
        GROUP BY h.PEER_NAME
        HAVING COUNT(DISTINCT h.EDGE_ID) >= 10
        ORDER BY CONNECTED_EDGES DESC, VELO_SCORE ASC""",
    "site_paths": f"""WITH max_t AS (
            SELECT MAX(TICK_END_UTC) AS MT
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_QUALITY_5M
            WHERE REPLAY_MODE = 'as_of_event'
        ), latest_p AS (
            SELECT q.EDGE_ID, q.DIRECTION, q.TICK_END_UTC,
                   ROUND(q.AVG_LATENCY_MS, 2) AS LAT,
                   ROUND(q.AVG_JITTER_MS, 2) AS JIT,
                   ROUND(q.LOST_PKTS_SUM, 1) AS LOSS,
                   q.N_LATENCY_SAMPLES AS SAMPLES
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_QUALITY_5M q CROSS JOIN max_t
            WHERE q.REPLAY_MODE = 'as_of_event' AND q.TICK_END_UTC >= DATEADD('hour', -2, max_t.MT)
            QUALIFY ROW_NUMBER() OVER (PARTITION BY q.EDGE_ID, q.DIRECTION ORDER BY q.TICK_END_UTC DESC) = 1
        )
        SELECT m.ENTITY_ID, p.EDGE_ID, p.DIRECTION, p.LAT, p.JIT, p.LOSS, p.SAMPLES, p.TICK_END_UTC
        FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING m
        JOIN latest_p p ON p.EDGE_ID = m.SOURCE_UUID
        WHERE m.MAPPING_SNAPSHOT_ID = ? AND m.RECORD_KIND = 'SOURCE'
          AND m.SOURCE_DOMAIN = 'sdwan' AND m.MAPPING_STATUS = 'MAPPED'
        ORDER BY m.ENTITY_ID, p.EDGE_ID, p.DIRECTION""",
    "site_wireless": f"""SELECT ENTITY_ID, PHYSICAL_SITE_CODE, SOURCE_UUID AS SITE_ID, SOURCE_CODE,
        AP_DEVICE_COUNT, AP_DEVICE_GOOD_HEALTH_COUNT,
        WIRELESS_CLIENT_COUNT, ROUND(WIRELESS_CLIENT_HEALTH_PCT, 1) AS WIRELESS_CLIENT_HEALTH_PCT
        FROM {SRC}.QOE_DASHBOARD_LIVE_WIRELESS_CURRENT
        WHERE FRAME_ID = ?
        ORDER BY ENTITY_ID, SOURCE_CODE""",
    "scrape_health": f"""WITH max_t AS (
            SELECT MAX(TICK_END_UTC) AS MT
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M
            WHERE REPLAY_MODE = 'as_of_event'
        ), per_edge AS (
            SELECT m.ENTITY_ID, h.EDGE_ID,
                   MAX(UPPER(COALESCE(d.EDGE_STATE, ''))) AS EDGE_STATE,
                   COUNT(*) AS TICKS_60M,
                   COUNT_IF(h.N_SUCCESS_POLLS = 0) AS NULL_60M,
                   COUNT_IF(h.TICK_END_UTC > DATEADD('minute', -30, max_t.MT)) AS TICKS_30M,
                   COUNT_IF(h.TICK_END_UTC > DATEADD('minute', -30, max_t.MT) AND h.N_SUCCESS_POLLS = 0) AS NULL_30M
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M h
            CROSS JOIN max_t
            JOIN {SRC}.QOE_DASHBOARD_LIVE_MAPPING m
              ON m.MAPPING_SNAPSHOT_ID = ? AND m.RECORD_KIND = 'SOURCE'
             AND m.SOURCE_DOMAIN = 'sdwan' AND m.MAPPING_STATUS = 'MAPPED'
             AND m.SOURCE_UUID = h.EDGE_ID
            LEFT JOIN {SRC}.QOE_DIM_SDWAN_EDGE_CURRENT d ON d.LOGICAL_ID = h.EDGE_ID
            WHERE h.REPLAY_MODE = 'as_of_event' AND h.TICK_END_UTC > DATEADD('minute', -60, max_t.MT)
            GROUP BY m.ENTITY_ID, h.EDGE_ID
        )
        SELECT ENTITY_ID,
               SUM(NULL_60M) AS NULL_60M,
               SUM(TICKS_60M) AS TICKS_60M,
               SUM(NULL_30M) AS NULL_30M,
               SUM(TICKS_30M) AS TICKS_30M,
               ROUND(100.0 * DIV0(SUM(NULL_60M), NULLIF(SUM(TICKS_60M), 0)), 1) AS NULL_PCT_60M,
               BOOLOR_AGG(
                   EDGE_STATE <> 'OFFLINE'
                   AND ((NULL_60M >= 6 AND DIV0(NULL_60M, NULLIF(TICKS_60M, 0)) >= 0.50)
                     OR (NULL_30M >= 4 AND DIV0(NULL_30M, NULLIF(TICKS_30M, 0)) > 0.50))
               ) AS PERSISTENT_NULL
        FROM per_edge
        GROUP BY ENTITY_ID
        HAVING SUM(NULL_60M) > 0""",
    "hist_hb": f"""WITH mapped AS (
            SELECT DISTINCT SOURCE_UUID AS EDGE_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'sdwan' AND MAPPING_STATUS = 'MAPPED'
        ), rows_5m AS (
            SELECT h.EDGE_ID,
                   DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), h.TICK_END_UTC) AS M_OFF,
                   CASE UPPER(COALESCE(h.LATEST_POLL_OUTCOME, ''))
                        WHEN 'SUCCESS' THEN 'S'
                        WHEN 'MIXED' THEN 'M'
                        WHEN 'FAILED_WITH_PLACEHOLDER' THEN 'F'
                        ELSE 'N'
                   END AS HB_CH,
                   CASE WHEN h.N_SUCCESS_POLLS IS NULL THEN '.'
                        WHEN h.N_SUCCESS_POLLS >= 10 THEN '+'
                        ELSE TO_VARCHAR(GREATEST(0, h.N_SUCCESS_POLLS))
                   END AS P_CH,
                   ROUND(h.AGE_S) AS AGE_S
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M h
            JOIN mapped m ON m.EDGE_ID = h.EDGE_ID
            WHERE h.REPLAY_MODE = 'as_of_event'
              AND h.TICK_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND h.TICK_END_UTC <= TO_TIMESTAMP_NTZ(?)
            QUALIFY ROW_NUMBER() OVER (PARTITION BY h.EDGE_ID, h.TICK_END_UTC ORDER BY h.TICK_END_UTC DESC) = 1
        )
        SELECT EDGE_ID,
               LISTAGG(M_OFF || ':' || HB_CH || P_CH || ':' || COALESCE(TO_VARCHAR(AGE_S), ''), ',')
                   WITHIN GROUP (ORDER BY M_OFF) AS PACKED
        FROM rows_5m
        GROUP BY EDGE_ID""",
    "hist_links_st": f"""WITH mapped AS (
            SELECT DISTINCT SOURCE_UUID AS EDGE_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'sdwan' AND MAPPING_STATUS = 'MAPPED'
        ), rows_5m AS (
            SELECT l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' ') AS LINK_ID,
                   DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), l.TICK_END_UTC) AS M_OFF,
                   CASE
                       WHEN LOWER(COALESCE(l.LINK_STATE, '')) = 'standby' THEN 'b'
                       WHEN LOWER(COALESCE(l.LINK_STATE, '')) = 'initial' THEN 'i'
                       WHEN l.LINK_UP = FALSE THEN 'd'
                       WHEN l.LINK_UP IS NULL THEN 'n'
                       WHEN LOWER(COALESCE(l.LINK_STATE, '')) IN ('unstable', 'quiet') THEN 'q'
                       ELSE 's'
                   END AS ST_CH
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_LINK_5M l
            JOIN mapped m ON m.EDGE_ID = l.EDGE_ID
            WHERE l.REPLAY_MODE = 'as_of_event'
              AND l.TICK_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND l.TICK_END_UTC <= TO_TIMESTAMP_NTZ(?)
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' '), l.TICK_END_UTC
                ORDER BY IFF(l.LINK_STATE = 'stable', 0, 1)
            ) = 1
        )
        SELECT EDGE_ID, LINK_ID,
               LISTAGG(M_OFF || ':' || ST_CH, ',') WITHIN GROUP (ORDER BY M_OFF) AS PACKED
        FROM rows_5m
        GROUP BY EDGE_ID, LINK_ID""",
    "hist_links_15m": f"""WITH mapped AS (
            SELECT DISTINCT SOURCE_UUID AS EDGE_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'sdwan' AND MAPPING_STATUS = 'MAPPED'
        ), lk_15 AS (
            SELECT l.EDGE_ID, REGEXP_REPLACE(TRIM(l.LINK_ID), '\\\\s+', ' ') AS LINK_ID,
                   FLOOR(DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), l.TICK_END_UTC) / 15) AS B_IDX,
                   ROUND(MAX(IFF(l.LATENCY_P95_MS > 0, l.LATENCY_P95_MS, NULL)), 1) AS LAT,
                   ROUND(MAX(IFF(l.JITTER_P95_MS > 0, l.JITTER_P95_MS, NULL)), 1) AS JIT,
                   ROUND(MAX(l.LOSS_PKTS_P95), 1) AS LOSS
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_LINK_5M l
            JOIN mapped m ON m.EDGE_ID = l.EDGE_ID
            WHERE l.REPLAY_MODE = 'as_of_event'
              AND l.TICK_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND l.TICK_END_UTC <= TO_TIMESTAMP_NTZ(?)
            GROUP BY 1, 2, 3
        ), vl_15 AS (
            SELECT v.EDGE_ID, REGEXP_REPLACE(TRIM(v.LINK_ID), '\\\\s+', ' ') AS LINK_ID,
                   FLOOR(DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), v.BUCKET_END_UTC) / 15) AS B_IDX,
                   ROUND(MIN(v.VELO_SCORE), 1) AS VELO
            FROM {SRC}.QOE_LIVE_VELO_LINK_SCORE_5M v
            JOIN mapped m ON m.EDGE_ID = v.EDGE_ID
            WHERE v.BUCKET_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND v.BUCKET_END_UTC <= TO_TIMESTAMP_NTZ(?)
            GROUP BY 1, 2, 3
        ), joined AS (
            SELECT COALESCE(k.EDGE_ID, v.EDGE_ID) AS EDGE_ID,
                   COALESCE(k.LINK_ID, v.LINK_ID) AS LINK_ID,
                   COALESCE(k.B_IDX, v.B_IDX) AS B_IDX,
                   k.LAT, k.JIT, k.LOSS, v.VELO
            FROM lk_15 k
            FULL OUTER JOIN vl_15 v
              ON v.EDGE_ID = k.EDGE_ID AND v.LINK_ID = k.LINK_ID AND v.B_IDX = k.B_IDX
            WHERE COALESCE(k.B_IDX, v.B_IDX) >= 0
        )
        SELECT EDGE_ID, LINK_ID,
               LISTAGG(
                   B_IDX || ':' || COALESCE(TO_VARCHAR(LAT), '') || '/'
                   || COALESCE(TO_VARCHAR(JIT), '') || '/'
                   || COALESCE(TO_VARCHAR(LOSS), '') || '/'
                   || COALESCE(TO_VARCHAR(VELO), ''),
                   ';'
               )
                   WITHIN GROUP (ORDER BY B_IDX) AS PACKED
        FROM joined
        GROUP BY EDGE_ID, LINK_ID""",
    "hist_paths_15m": f"""WITH mapped AS (
            SELECT DISTINCT SOURCE_UUID AS EDGE_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'sdwan' AND MAPPING_STATUS = 'MAPPED'
        ), agg AS (
            SELECT q.EDGE_ID,
                   FLOOR(DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), q.TICK_END_UTC) / 15) AS B_IDX,
                   ROUND(AVG(IFF(UPPER(q.DIRECTION) = 'RX', q.AVG_LATENCY_MS, NULL)), 1) AS RX_LAT,
                   ROUND(AVG(IFF(UPPER(q.DIRECTION) = 'TX', q.AVG_LATENCY_MS, NULL)), 1) AS TX_LAT,
                   ROUND(AVG(IFF(UPPER(q.DIRECTION) = 'RX', q.AVG_JITTER_MS, NULL)), 1) AS RX_JIT,
                   ROUND(AVG(IFF(UPPER(q.DIRECTION) = 'TX', q.AVG_JITTER_MS, NULL)), 1) AS TX_JIT,
                   ROUND(SUM(COALESCE(q.LOST_PKTS_SUM, 0)), 1) AS LOSS
            FROM {SRC}.QOE_LIVE_FEAT_SDWAN_EDGE_QUALITY_5M q
            JOIN mapped m ON m.EDGE_ID = q.EDGE_ID
            WHERE q.REPLAY_MODE = 'as_of_event'
              AND q.TICK_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND q.TICK_END_UTC <= TO_TIMESTAMP_NTZ(?)
            GROUP BY 1, 2
            HAVING B_IDX >= 0
        )
        SELECT EDGE_ID,
               LISTAGG(
                   B_IDX || ':' || COALESCE(TO_VARCHAR(RX_LAT), '') || '/'
                   || COALESCE(TO_VARCHAR(TX_LAT), '') || '/'
                   || COALESCE(TO_VARCHAR(RX_JIT), '') || '/'
                   || COALESCE(TO_VARCHAR(TX_JIT), '') || '/'
                   || COALESCE(TO_VARCHAR(LOSS), ''),
                   ';'
               )
                   WITHIN GROUP (ORDER BY B_IDX) AS PACKED
        FROM agg
        GROUP BY EDGE_ID""",
    "hist_hubs_15m": f"""WITH mapped AS (
            SELECT DISTINCT SOURCE_UUID AS EDGE_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'sdwan' AND MAPPING_STATUS = 'MAPPED'
        ), agg AS (
            SELECT h.EDGE_ID,
                   FLOOR(DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), h.BUCKET_END_UTC) / 15) AS B_IDX,
                   ROUND(AVG(h.VELO_SCORE), 1) AS HUB_VELO,
                   ROUND(MIN(h.VELO_SCORE), 1) AS HUB_MIN
            FROM {SRC}.QOE_LIVE_VELO_HUB_SCORE_5M h
            JOIN mapped m ON m.EDGE_ID = h.EDGE_ID
            WHERE h.IS_HUB_CLUSTER = TRUE
              AND h.BUCKET_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND h.BUCKET_END_UTC <= TO_TIMESTAMP_NTZ(?)
            GROUP BY 1, 2
            HAVING B_IDX >= 0
        )
        SELECT EDGE_ID,
               LISTAGG(
                   B_IDX || ':' || COALESCE(TO_VARCHAR(HUB_VELO), '') || '/'
                   || COALESCE(TO_VARCHAR(HUB_MIN), ''),
                   ';'
               )
                   WITHIN GROUP (ORDER BY B_IDX) AS PACKED
        FROM agg
        GROUP BY EDGE_ID""",
    "hist_wireless_15m": f"""WITH mapped AS (
            SELECT DISTINCT SOURCE_UUID AS SITE_ID
            FROM {SRC}.QOE_DASHBOARD_LIVE_MAPPING
            WHERE MAPPING_SNAPSHOT_ID = ? AND RECORD_KIND = 'SOURCE'
              AND SOURCE_DOMAIN = 'wireless' AND MAPPING_STATUS = 'MAPPED'
        ), agg AS (
            SELECT w.SITE_ID,
                   FLOOR(DATEDIFF('minute', TO_TIMESTAMP_NTZ(?), w.BUCKET_END_UTC) / 15) AS B_IDX,
                   ROUND(AVG(w.AP_DEVICE_GOOD_HEALTH_COUNT)) AS AP_G,
                   ROUND(AVG(w.AP_DEVICE_COUNT)) AS AP_T,
                   ROUND(AVG(w.WIRELESS_CLIENT_COUNT)) AS CL,
                   ROUND(AVG(w.WIRELESS_CLIENT_HEALTH_PCT), 1) AS CL_PCT
            FROM {SRC}.QOE_LIVE_RAW_WIRELESS_5M w
            JOIN mapped m ON m.SITE_ID = w.SITE_ID
            WHERE w.BUCKET_END_UTC >= TO_TIMESTAMP_NTZ(?)
              AND w.BUCKET_END_UTC <= TO_TIMESTAMP_NTZ(?)
            GROUP BY 1, 2
            HAVING B_IDX >= 0
        )
        SELECT SITE_ID,
               LISTAGG(
                   B_IDX || ':' || COALESCE(TO_VARCHAR(AP_G), '') || '/'
                   || COALESCE(TO_VARCHAR(AP_T), '') || '/'
                   || COALESCE(TO_VARCHAR(CL), '') || '/'
                   || COALESCE(TO_VARCHAR(CL_PCT), ''),
                   ';'
               )
                   WITHIN GROUP (ORDER BY B_IDX) AS PACKED
        FROM agg
        GROUP BY SITE_ID""",
}

_TS_FIELDS = (
    "CONNECTIVITY_SCORE", "NETWORK_QUALITY_SCORE", "WIRELESS_SCORE", "QOE_SCORE", "QOE_BAND",
)
_LATEST_META_FIELDS = (
    "GOOD_MIN", "POOR_BELOW", "N_COMPONENTS", "MEMBERSHIP_COMPLETE", "HOME_MISSING",
    "EXPECTED_MAPPED_MEMBERS", "METADATA_UNSCORED_MEMBER_COUNT", "SCORE_PARTIAL", "SCORE_STATUS",
    "CALIBRATION_STATUS", "MISSING_REASONS", "METRIC_COVERAGE_REF", "COMPONENT_COVERAGE_REF",
)
_VARIANT_FIELDS = {
    "PHYSICAL_MEMBERS", "MISSING_REASONS", "COVERAGE_SUMMARY", "CALIBRATION", "METHOD_CALIBRATION",
    "SIGNALS", "SOURCE_METADATA", "METRIC_COVERAGE", "COMPONENT_COVERAGE",
}
_ENTITY_FIELDS = (
    "ENTITY_ID", "ENTITY_KIND", "DISPLAY_NAME", "CAMPUS_CODE", "PHYSICAL_MEMBERS",
    "MEMBERSHIP_COMPLETE", "METADATA_MEMBERSHIP_COMPLETE", "HOME_MISSING",
    "EXPECTED_MAPPED_MEMBERS", "METADATA_UNSCORED_MEMBER_COUNT", "MAPPING_STATUS",
    "BASELINE_COMPATIBLE",
)

def _timestamp(value):
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    precision = "microseconds" if value.microsecond else "seconds"
    return value.isoformat(timespec=precision).replace("+00:00", "Z")

def _normalize(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return _timestamp(value)
    if isinstance(value, dict):
        return {key: _normalize(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_normalize(item) for item in value]
    return value

def _parse_variant(value):
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return value
    return value

def _row_dict(row):
    source = row.as_dict() if hasattr(row, "as_dict") else dict(row)
    result = {}
    for key, value in source.items():
        name = str(key).upper()
        if name in _VARIANT_FIELDS:
            value = _parse_variant(value)
        result[name] = _normalize(value)
    return result

def _fetch(session, name, params=None):
    if params is None:
        frame = session.sql(QUERIES[name])
    else:
        frame = session.sql(QUERIES[name], params=params)
    return [_row_dict(row) for row in frame.collect()]

def _intern(value, pool, positions):
    if value is None:
        return None
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    if encoded not in positions:
        positions[encoded] = len(pool)
        pool.append(value)
    return positions[encoded]

def _pack_period(rows, entity_ids, source_period, metric_pool, metric_positions,
                 component_pool, component_positions):
    period_rows = [row for row in rows if row.get("PERIOD") == source_period]
    ticks = sorted({row["TICK_END_UTC"] for row in period_rows if row.get("TICK_END_UTC") is not None})
    tick_index = {tick: index for index, tick in enumerate(ticks)}
    last_pos = len(ticks) - 1
    period_entities = {
        entity_id: {field: [None] * len(ticks) for field in _TS_FIELDS}
        for entity_id in entity_ids
    }
    seen = set()
    by_entity_tick = {}
    for row in period_rows:
        entity_id = row.get("ENTITY_ID")
        tick = row.get("TICK_END_UTC")
        if entity_id is None or tick not in tick_index:
            continue
        if entity_id not in period_entities:
            raise ValueError("score row entity is absent from the published catalog")
        key = (entity_id, tick)
        if key in seen:
            raise ValueError("duplicate entity/tick score row")
        seen.add(key)
        by_entity_tick[key] = row
        position = tick_index[tick]
        target = period_entities[entity_id]
        for field in _TS_FIELDS:
            target[field][position] = row.get(field)
        if position == last_pos:
            meta = {}
            for field in _LATEST_META_FIELDS:
                if field == "METRIC_COVERAGE_REF":
                    v = _intern(row.get("METRIC_COVERAGE"), metric_pool, metric_positions)
                elif field == "COMPONENT_COVERAGE_REF":
                    v = _intern(row.get("COMPONENT_COVERAGE"), component_pool, component_positions)
                else:
                    v = row.get(field)
                if v is not None:
                    meta[field] = v
            target["_L"] = meta
    # Drop all-None time-series arrays (e.g., entities with no telemetry) to keep payload compact
    for eid, target in period_entities.items():
        for field in _TS_FIELDS:
            if not any(v is not None for v in target[field]):
                del target[field]
    return {"ticks": ticks, "entities": period_entities}, by_entity_tick

def _fnum(text):
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None

def _inum(text):
    if not text:
        return None
    try:
        return int(round(float(text)))
    except ValueError:
        return None

def _compact_hist(d, drop_zero_keys=()):
    out = {}
    for k, v in d.items():
        if isinstance(v, str):
            if any(ch != "." for ch in v):
                out[k] = v
        elif isinstance(v, list):
            if k in drop_zero_keys:
                if any(x is not None and x != 0 and x != 0.0 for x in v):
                    out[k] = v
            elif any(x is not None for x in v):
                out[k] = v
    return out or None

def _unscored_entities(entities, live_rows, live_ticks, current_period):
    latest_tick = live_ticks[-1] if current_period == "LIVE" and live_ticks else None
    result = []
    for entity in entities:
        entity_id = entity.get("ENTITY_ID")
        score = live_rows.get((entity_id, latest_tick)) if latest_tick is not None else None
        if score is None or score.get("QOE_SCORE") is None:
            item = {key: entity.get(key) for key in _ENTITY_FIELDS}
            item["SCORE_STATUS"] = score.get("SCORE_STATUS") if score else entity.get("SCORE_STATUS")
            item["CALIBRATION_STATUS"] = score.get("CALIBRATION_STATUS") if score else entity.get("CALIBRATION_STATUS")
            item["MISSING_REASONS"] = score.get("MISSING_REASONS") if score else entity.get("MISSING_REASONS")
            item["TICK_END_UTC"] = latest_tick
            result.append(item)
    return result

def build_dashboard_data(session):
    frame_rows = _fetch(session, "latest_frame")
    frame = frame_rows[0] if frame_rows else None
    if frame is not None and frame.get("MAPPING_SNAPSHOT_ID"):
        mapping_snapshot_id = frame["MAPPING_SNAPSHOT_ID"]
        mapping_as_of = frame.get("MAPPING_AS_OF_UTC")
    else:
        mapping_rows = _fetch(session, "latest_mapping_snapshot")
        mapping = mapping_rows[0] if mapping_rows else None
        mapping_snapshot_id = mapping.get("MAPPING_SNAPSHOT_ID") if mapping else None
        mapping_as_of = mapping.get("MAPPING_AS_OF_UTC") if mapping else None

    entities = _fetch(session, "entities", [mapping_snapshot_id]) if mapping_snapshot_id else []
    mappings = _fetch(session, "mappings", [mapping_snapshot_id]) if mapping_snapshot_id else []
    current_period = frame.get("CURRENT_SCORE_PERIOD") if frame else None
    live_rows = (
        _fetch(session, "scores", [mapping_snapshot_id])
        if frame and current_period == "LIVE" and mapping_snapshot_id else []
    )
    try:
        baseline_rows = (
            _fetch(session, "baseline_scores", [mapping_snapshot_id])
            if frame and frame.get("BASELINE_PERIOD") == "BAU_REFERENCE" and mapping_snapshot_id else []
        )
    except Exception:
        baseline_rows = []
    compatible_ids = {entity["ENTITY_ID"] for entity in entities if entity.get("BASELINE_COMPATIBLE") is True}
    baseline_rows = [row for row in baseline_rows if row.get("ENTITY_ID") in compatible_ids]
    entity_ids = [entity["ENTITY_ID"] for entity in entities if entity.get("ENTITY_ID") is not None]
    metric_pool, component_pool = [], []
    metric_positions, component_positions = {}, {}
    live_scores, live_rows_by_key = _pack_period(
        live_rows, entity_ids, "LIVE", metric_pool, metric_positions, component_pool, component_positions,
    )
    baseline_scores, _ = _pack_period(
        baseline_rows, entity_ids, "BAU", metric_pool, metric_positions, component_pool, component_positions,
    )
    current_score_period = current_period if current_period == "LIVE" and live_scores["ticks"] else None
    baseline_period = None
    if frame and frame.get("BASELINE_PERIOD") == "BAU_REFERENCE" and baseline_scores["ticks"]:
        baseline_period = "BAU_REFERENCE"
    live = {
        "status": frame.get("STATUS") if frame else None,
        "source_as_of_utc": frame.get("SOURCE_AS_OF_UTC") if frame and current_score_period else None,
        "warehouse_ingested_at_utc": frame.get("WAREHOUSE_INGESTED_AT_UTC") if frame and current_score_period else None,
        "stale": frame.get("STALE") if frame else None,
        "coverage_summary": frame.get("COVERAGE_SUMMARY") if frame else None,
        "mapping_as_of_utc": mapping_as_of,
        "source_window_start_utc": frame.get("SOURCE_WINDOW_START_UTC") if frame and current_score_period else None,
        "source_window_end_utc": frame.get("SOURCE_WINDOW_END_UTC") if frame and current_score_period else None,
        "publication_status": frame.get("PUBLICATION_STATUS") if frame else None,
        "score_output_row_count": frame.get("OUTPUT_ROW_COUNT") if frame and current_score_period else None,
        "score_output_row_hash": frame.get("OUTPUT_ROW_HASH") if frame and current_score_period else None,
        "scoring_status": frame.get("SCORING_STATUS") if frame else None,
        "score_model_version": frame.get("SCORE_MODEL_VERSION") if frame and current_score_period else None,
        "score_parameter_version": frame.get("SCORE_PARAMETER_VERSION") if frame and current_score_period else None,
        "score_scale": frame.get("SCORE_SCALE") if frame and current_score_period else None,
        "missing_reason": frame.get("MISSING_REASON") if frame else None,
        "stale_reason": frame.get("STALE_REASON") if frame else None,
        "coverage_status": frame.get("COVERAGE_STATUS") if frame else None,
        "current_score_period": current_score_period,
        "baseline_period": baseline_period,
        "baseline_score_model_version": (
            frame.get("BASELINE_SCORE_MODEL_VERSION") if frame and baseline_period else None
        ),
        "baseline_score_parameter_version": (
            frame.get("BASELINE_SCORE_PARAMETER_VERSION") if frame and baseline_period else None
        ),
        "baseline_score_scale": frame.get("BASELINE_SCORE_SCALE") if frame and baseline_period else None,
    }
    source_mapping = []
    physical_mapping = []
    domains_by_entity = {}
    for row in mappings:
        item = {key: value for key, value in row.items() if key != "RECORD_KIND"}
        if row.get("RECORD_KIND") == "SOURCE":
            source_mapping.append(item)
            eid = row.get("ENTITY_ID")
            dom = str(row.get("SOURCE_DOMAIN") or "").lower()
            if eid and row.get("MAPPING_STATUS") == "MAPPED" and dom in ("sdwan", "wireless"):
                domains_by_entity.setdefault(eid, set()).add(dom)
        elif row.get("RECORD_KIND") == "PHYSICAL":
            physical_mapping.append(item)
    for ent in entities:
        doms = domains_by_entity.get(ent.get("ENTITY_ID"), set())
        has_sd = "sdwan" in doms
        has_wl = "wireless" in doms
        ent["HAS_SDWAN"] = has_sd
        ent["HAS_WIRELESS"] = has_wl
        ent["DOMAIN_CLASS"] = (
            "BOTH" if (has_sd and has_wl) else
            "SDWAN_ONLY" if has_sd else
            "WIRELESS_ONLY" if has_wl else
            "NONE"
        )
    historical_reference = None
    if baseline_period:
        historical_reference = {
            "status": "HISTORICAL_REFERENCE_ONLY",
            "source_window_start_utc": frame.get("BASELINE_SOURCE_WINDOW_START_UTC"),
            "source_window_end_utc": frame.get("BASELINE_SOURCE_WINDOW_END_UTC"),
            "score_model_version": live["baseline_score_model_version"],
            "score_parameter_version": live["baseline_score_parameter_version"],
            "score_scale": live["baseline_score_scale"],
        }
    entity_signals = {}
    try:
        for srow in _fetch(session, "entity_signals"):
            eid = srow.get("ENTITY_ID")
            if eid:
                entity_signals.setdefault(eid, []).append({
                    "MODEL_FAMILY": srow.get("MODEL_FAMILY"),
                    "SIGNAL_NAME": srow.get("SIGNAL_NAME"),
                    "STATE_LABEL": srow.get("STATE_LABEL"),
                    "Z_SCORE": srow.get("Z_SCORE"),
                    "CUSUM_STAT": srow.get("CUSUM_STAT"),
                    "TICK_END_UTC": srow.get("TICK_END_UTC"),
                })
    except Exception:
        entity_signals = {}
    site_telemetry = {}
    tick_hist = None
    if mapping_snapshot_id:
        try:
            links_by_edge = {}
            link_in_vco = {}
            for lrow in _fetch(session, "site_links", [mapping_snapshot_id]):
                l_id = str(lrow.get("LINK_ID") or "")
                l_up = lrow.get("LINK_UP")
                l_st = lrow.get("LINK_STATE")
                v_sc = lrow.get("VELO_SCORE")
                in_vco = lrow.get("IN_VCO")
                mins_stale = lrow.get("MINS_STALE")
                last_st_24h = str(lrow.get("LAST_STATE_24H") or "").lower()
                up_24h = lrow.get("UP_24H") or 0
                link_in_vco[(lrow.get("EDGE_ID"), l_id)] = in_vco
                if l_id.lower().endswith("_auto"):
                    l_st = "auto_stub"
                    c_sc = None
                elif l_st == "initial" and in_vco is False:
                    l_st = "unprovisioned"
                    c_sc = None
                elif l_st == "standby":
                    c_sc = None
                elif (
                    l_up is None
                    and mins_stale is not None
                    and mins_stale >= 15
                    and up_24h > 0
                    and last_st_24h != "standby"
                    and in_vco is not False
                ):
                    l_st = "missing"
                    l_up = False
                    c_sc = 0.0
                elif l_up is False:
                    c_sc = 0.0
                elif l_up is None:
                    c_sc = None
                else:
                    c_sc = v_sc if v_sc is not None else 10.0
                links_by_edge.setdefault(lrow.get("EDGE_ID"), []).append({
                    "link_id": lrow.get("LINK_ID"),
                    "link_up": l_up,
                    "link_state": l_st,
                    "circuit_score": c_sc,
                    "mins_stale": mins_stale if (mins_stale is not None and mins_stale >= 15) else None,
                    "velo_score": v_sc,
                    "voice_score": lrow.get("VOICE_SCORE"),
                    "video_score": lrow.get("VIDEO_SCORE"),
                    "tx_score": lrow.get("TX_SCORE"),
                    "lat_p95": lrow.get("LAT_P95"),
                    "jit_p95": lrow.get("JIT_P95"),
                    "loss_p95": lrow.get("LOSS_P95"),
                    "up_24h": lrow.get("UP_24H"),
                    "ticks_24h": lrow.get("TICKS_24H"),
                    "avg_lat_24h": lrow.get("AVG_LAT_24H"),
                })
            hubs_by_edge = {}
            try:
                for hrow in _fetch(session, "site_hubs", [mapping_snapshot_id]):
                    hubs_by_edge.setdefault(hrow.get("EDGE_ID"), []).append({
                        "peer": hrow.get("PEER_NAME"),
                        "velo": hrow.get("VELO_SCORE"),
                        "voice": hrow.get("VOICE_SCORE"),
                        "video": hrow.get("VIDEO_SCORE"),
                        "tx": hrow.get("TX_SCORE"),
                    })
            except Exception:
                hubs_by_edge = {}
            paths_by_edge = {}
            for prow in _fetch(session, "site_paths", [mapping_snapshot_id]):
                paths_by_edge.setdefault(prow.get("EDGE_ID"), []).append({
                    "dir": prow.get("DIRECTION"),
                    "lat": prow.get("LAT"),
                    "jit": prow.get("JIT"),
                    "loss": prow.get("LOSS"),
                    "samples": prow.get("SAMPLES"),
                })
            # Compact 24h per-tick history for interactive Tick Inspector sampling
            live_ticks = live_scores["ticks"]
            edge_hist = {}
            link_hist = {}
            wl_hist = {}
            if live_ticks:
                n_ticks = len(live_ticks)
                t0_dt = datetime.fromisoformat(live_ticks[0].replace("Z", "+00:00"))
                t0_sql = live_ticks[0].replace("T", " ").rstrip("Z")
                t1_sql = live_ticks[-1].replace("T", " ").rstrip("Z")
                min_to_idx = {}
                b_idx_map = []
                max_b = 0
                for idx, ts in enumerate(live_ticks):
                    ts_dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                    m_off = int(round((ts_dt - t0_dt).total_seconds() / 60.0))
                    min_to_idx[m_off] = idx
                    bi = max(0, m_off // 15)
                    b_idx_map.append(bi)
                    if bi > max_b:
                        max_b = bi
                n_b = max_b + 1
                tick_hist = {"step_min": 15, "n_buckets": n_b, "b_idx": b_idx_map}
                try:
                    for r in _fetch(session, "hist_hb", [mapping_snapshot_id, t0_sql, t0_sql, t1_sql]):
                        eid_k = r.get("EDGE_ID")
                        packed = r.get("PACKED") or ""
                        if not eid_k or not packed:
                            continue
                        hb_arr = ["."] * n_ticks
                        hp_arr = ["."] * n_ticks
                        age_arr = [None] * n_b
                        for tok in packed.split(","):
                            parts = tok.split(":")
                            if len(parts) < 2:
                                continue
                            m_off = _inum(parts[0])
                            idx = min_to_idx.get(m_off)
                            if idx is None:
                                continue
                            flags = parts[1]
                            if len(flags) >= 1:
                                hb_arr[idx] = flags[0]
                            if len(flags) >= 2:
                                hp_arr[idx] = flags[1]
                            if len(parts) >= 3 and parts[2]:
                                age_v = _inum(parts[2])
                                if age_v is not None:
                                    age_arr[b_idx_map[idx]] = age_v
                        edge_hist.setdefault(eid_k, {}).update({
                            "hb": "".join(hb_arr),
                            "hp": "".join(hp_arr),
                            "age": age_arr,
                        })
                except Exception:
                    pass
                try:
                    for r in _fetch(session, "hist_links_st", [mapping_snapshot_id, t0_sql, t0_sql, t1_sql]):
                        eid_k = r.get("EDGE_ID")
                        lid_k = str(r.get("LINK_ID") or "")
                        packed = r.get("PACKED") or ""
                        if not eid_k or not lid_k or not packed:
                            continue
                        st_arr = ["."] * n_ticks
                        is_auto = lid_k.lower().endswith("_auto")
                        in_vco_flag = link_in_vco.get((eid_k, lid_k))
                        for tok in packed.split(","):
                            parts = tok.split(":")
                            if len(parts) != 2:
                                continue
                            m_off = _inum(parts[0])
                            idx = min_to_idx.get(m_off)
                            if idx is None:
                                continue
                            ch = parts[1][:1] or "."
                            if is_auto and ch != ".":
                                ch = "a"
                            elif ch == "i" and in_vco_flag is False:
                                ch = "u"
                            st_arr[idx] = ch
                        link_hist.setdefault((eid_k, lid_k), {})["st"] = "".join(st_arr)
                except Exception:
                    pass
                try:
                    params_15m = [mapping_snapshot_id, t0_sql, t0_sql, t1_sql, t0_sql, t0_sql, t1_sql]
                    for r in _fetch(session, "hist_links_15m", params_15m):
                        eid_k = r.get("EDGE_ID")
                        lid_k = str(r.get("LINK_ID") or "")
                        packed = r.get("PACKED") or ""
                        if not eid_k or not lid_k or not packed:
                            continue
                        lat_a = [None] * n_b
                        jit_a = [None] * n_b
                        loss_a = [None] * n_b
                        velo_a = [None] * n_b
                        for tok in packed.split(";"):
                            if ":" not in tok:
                                continue
                            b_s, rest = tok.split(":", 1)
                            bi = _inum(b_s)
                            if bi is None or bi < 0 or bi >= n_b:
                                continue
                            vals = rest.split("/")
                            if len(vals) >= 4:
                                lat_a[bi] = _fnum(vals[0])
                                jit_a[bi] = _fnum(vals[1])
                                loss_a[bi] = _fnum(vals[2])
                                velo_a[bi] = _fnum(vals[3])
                        link_hist.setdefault((eid_k, lid_k), {}).update({
                            "lat": lat_a,
                            "jit": jit_a,
                            "loss": loss_a,
                            "velo": velo_a,
                        })
                except Exception:
                    pass
                try:
                    for r in _fetch(session, "hist_paths_15m", [mapping_snapshot_id, t0_sql, t0_sql, t1_sql]):
                        eid_k = r.get("EDGE_ID")
                        packed = r.get("PACKED") or ""
                        if not eid_k or not packed:
                            continue
                        rxl = [None] * n_b
                        txl = [None] * n_b
                        rxj = [None] * n_b
                        txj = [None] * n_b
                        pls = [None] * n_b
                        for tok in packed.split(";"):
                            if ":" not in tok:
                                continue
                            b_s, rest = tok.split(":", 1)
                            bi = _inum(b_s)
                            if bi is None or bi < 0 or bi >= n_b:
                                continue
                            vals = rest.split("/")
                            if len(vals) >= 5:
                                rxl[bi] = _fnum(vals[0])
                                txl[bi] = _fnum(vals[1])
                                rxj[bi] = _fnum(vals[2])
                                txj[bi] = _fnum(vals[3])
                                pls[bi] = _fnum(vals[4])
                        edge_hist.setdefault(eid_k, {}).update({
                            "rx_l": rxl,
                            "tx_l": txl,
                            "rx_j": rxj,
                            "tx_j": txj,
                            "p_loss": pls,
                        })
                except Exception:
                    pass
                try:
                    for r in _fetch(session, "hist_hubs_15m", [mapping_snapshot_id, t0_sql, t0_sql, t1_sql]):
                        eid_k = r.get("EDGE_ID")
                        packed = r.get("PACKED") or ""
                        if not eid_k or not packed:
                            continue
                        hv = [None] * n_b
                        hm = [None] * n_b
                        for tok in packed.split(";"):
                            if ":" not in tok:
                                continue
                            b_s, rest = tok.split(":", 1)
                            bi = _inum(b_s)
                            if bi is None or bi < 0 or bi >= n_b:
                                continue
                            vals = rest.split("/")
                            if len(vals) >= 2:
                                hv[bi] = _fnum(vals[0])
                                hm[bi] = _fnum(vals[1])
                        edge_hist.setdefault(eid_k, {}).update({"hub_v": hv, "hub_m": hm})
                except Exception:
                    pass
                try:
                    for r in _fetch(session, "hist_wireless_15m", [mapping_snapshot_id, t0_sql, t0_sql, t1_sql]):
                        sid_k = r.get("SITE_ID")
                        packed = r.get("PACKED") or ""
                        if not sid_k or not packed:
                            continue
                        apg = [None] * n_b
                        apt = [None] * n_b
                        cl = [None] * n_b
                        clp = [None] * n_b
                        for tok in packed.split(";"):
                            if ":" not in tok:
                                continue
                            b_s, rest = tok.split(":", 1)
                            bi = _inum(b_s)
                            if bi is None or bi < 0 or bi >= n_b:
                                continue
                            vals = rest.split("/")
                            if len(vals) >= 4:
                                apg[bi] = _inum(vals[0])
                                apt[bi] = _inum(vals[1])
                                cl[bi] = _inum(vals[2])
                                clp[bi] = _fnum(vals[3])
                        wl_hist[sid_k] = {"ap_g": apg, "ap_t": apt, "cl": cl, "cl_p": clp}
                except Exception:
                    pass
                # Attach compacted _h to each link
                for eid_k, lks in links_by_edge.items():
                    for lk in lks:
                        lh = link_hist.get((eid_k, str(lk.get("link_id") or "")))
                        if lh:
                            comp = _compact_hist(lh, drop_zero_keys=("loss",))
                            if comp:
                                lk["_h"] = comp
            for erow in _fetch(session, "site_edges", [mapping_snapshot_id]):
                eid = erow.get("ENTITY_ID")
                edge_id = erow.get("EDGE_ID")
                if not eid:
                    continue
                ed_obj = {
                    "edge_id": edge_id,
                    "edge_name": erow.get("EDGE_NAME"),
                    "edge_state": erow.get("EDGE_STATE"),
                    "site_code": erow.get("PHYSICAL_SITE_CODE"),
                    "poll_outcome": erow.get("LATEST_POLL_OUTCOME"),
                    "success_polls": erow.get("N_SUCCESS_POLLS"),
                    "age_s": erow.get("AGE_S"),
                    "tick_utc": erow.get("TICK_END_UTC"),
                    "links": links_by_edge.get(edge_id, []),
                    "hubs": hubs_by_edge.get(edge_id, []),
                    "paths": paths_by_edge.get(edge_id, []),
                }
                eh = edge_hist.get(edge_id)
                if eh:
                    comp = _compact_hist(eh, drop_zero_keys=("p_loss",))
                    if comp:
                        ed_obj["_h"] = comp
                site_telemetry.setdefault(eid, {"edges": [], "wireless": []})["edges"].append(ed_obj)
            if frame and frame.get("FRAME_ID"):
                for wrow in _fetch(session, "site_wireless", [frame["FRAME_ID"]]):
                    eid = wrow.get("ENTITY_ID")
                    if not eid:
                        continue
                    w_obj = {
                        "site_id": wrow.get("SITE_ID"),
                        "site_code": wrow.get("SOURCE_CODE"),
                        "ap_total": wrow.get("AP_DEVICE_COUNT"),
                        "ap_good": wrow.get("AP_DEVICE_GOOD_HEALTH_COUNT"),
                        "clients": wrow.get("WIRELESS_CLIENT_COUNT"),
                        "client_health_pct": wrow.get("WIRELESS_CLIENT_HEALTH_PCT"),
                    }
                    wh = wl_hist.get(wrow.get("SITE_ID"))
                    if wh:
                        comp = _compact_hist(wh)
                        if comp:
                            w_obj["_h"] = comp
                    site_telemetry.setdefault(eid, {"edges": [], "wireless": []})["wireless"].append(w_obj)
        except Exception:
            site_telemetry = {}
    hub_clusters = []
    if mapping_snapshot_id and frame and frame.get("FRAME_ID"):
        try:
            hub_clusters = _fetch(session, "hub_clusters", [mapping_snapshot_id, frame["FRAME_ID"]])
        except Exception:
            hub_clusters = []
    scrape_health = {}
    if mapping_snapshot_id:
        try:
            for sh in _fetch(session, "scrape_health", [mapping_snapshot_id]):
                eid = sh.get("ENTITY_ID")
                if eid:
                    scrape_health[eid] = {
                        "null_60m": sh.get("NULL_60M"),
                        "ticks_60m": sh.get("TICKS_60M"),
                        "null_30m": sh.get("NULL_30M"),
                        "ticks_30m": sh.get("TICKS_30M"),
                        "null_pct_60m": sh.get("NULL_PCT_60M"),
                        "persistent": bool(sh.get("PERSISTENT_NULL")),
                    }
        except Exception:
            scrape_health = {}
    return {
        "schema": "qrc3c-campus-dashboard-v1",
        "status": live["status"],
        "entities": entities,
        "scores": {"LIVE": live_scores, "BAU_REFERENCE": baseline_scores},
        "coverage": {"metrics": metric_pool, "components": component_pool},
        "calibration": (frame.get("CALIBRATION") if frame else None) or [],
        "method_calibration": (frame.get("METHOD_CALIBRATION") if frame else None) or [],
        "signals": (frame.get("SIGNALS") if frame else None) or {},
        "entity_signals": entity_signals,
        "site_telemetry": site_telemetry,
        "tick_hist": tick_hist,
        "hub_clusters": hub_clusters,
        "scrape_health": scrape_health,
        "source_mapping": source_mapping,
        "physical_mapping": physical_mapping,
        "source_metadata": (frame.get("SOURCE_METADATA") if frame else None) or {},
        "raw": None,
        "live": live,
        "historical_reference": historical_reference,
        "unscored_entities": _unscored_entities(entities, live_rows_by_key, live_scores["ticks"], current_score_period),
    }
