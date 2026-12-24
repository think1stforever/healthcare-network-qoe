USE ROLE NETOPS_ENG_ROLE;
USE WAREHOUSE NETOPS_WH_S;
USE DATABASE NETOPS_DB;
USE SCHEMA TELEMETRY_STG;

CREATE TABLE IF NOT EXISTS QOE_POWER_OUTAGE_INGEST_CONFIG (
    CONFIG_KEY VARCHAR(64) NOT NULL,
    ENABLE_POWER_OUTAGE_INGEST BOOLEAN NOT NULL DEFAULT TRUE,
    OBSERVE_DATASET_ID VARCHAR(32) NOT NULL DEFAULT '41000108',
    OBSERVE_ENDPOINT VARCHAR(64) NOT NULL DEFAULT 'counties',
    INCLUDE_UTILITY_BREAKDOWN BOOLEAN NOT NULL DEFAULT FALSE,
    TRACKED_STATES_CSV VARCHAR(128) NOT NULL DEFAULT 'CA,NY,TX,WA',
    BUCKET_MINUTES NUMBER(6,0) NOT NULL DEFAULT 5,
    RETENTION_DAYS NUMBER(6,0) NOT NULL DEFAULT 90,
    UPDATED_AT_UTC TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
    UPDATED_BY VARCHAR(128) NOT NULL DEFAULT CURRENT_USER(),
    PRIMARY KEY (CONFIG_KEY)
);

MERGE INTO QOE_POWER_OUTAGE_INGEST_CONFIG AS t
USING (
    SELECT
        'DEFAULT' AS CONFIG_KEY,
        TRUE AS ENABLE_POWER_OUTAGE_INGEST,
        '41000108' AS OBSERVE_DATASET_ID,
        'counties' AS OBSERVE_ENDPOINT,
        FALSE AS INCLUDE_UTILITY_BREAKDOWN,
        'CA,NY,TX,WA' AS TRACKED_STATES_CSV,
        5 AS BUCKET_MINUTES,
        90 AS RETENTION_DAYS
) AS s
ON t.CONFIG_KEY = s.CONFIG_KEY
WHEN MATCHED THEN UPDATE SET
    ENABLE_POWER_OUTAGE_INGEST = TRUE,
    UPDATED_AT_UTC = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
    UPDATED_BY = CURRENT_USER()
WHEN NOT MATCHED THEN INSERT (
    CONFIG_KEY,
    ENABLE_POWER_OUTAGE_INGEST,
    OBSERVE_DATASET_ID,
    OBSERVE_ENDPOINT,
    INCLUDE_UTILITY_BREAKDOWN,
    TRACKED_STATES_CSV,
    BUCKET_MINUTES,
    RETENTION_DAYS
) VALUES (
    s.CONFIG_KEY,
    s.ENABLE_POWER_OUTAGE_INGEST,
    s.OBSERVE_DATASET_ID,
    s.OBSERVE_ENDPOINT,
    s.INCLUDE_UTILITY_BREAKDOWN,
    s.TRACKED_STATES_CSV,
    s.BUCKET_MINUTES,
    s.RETENTION_DAYS
);

CREATE OR REPLACE VIEW V_QOE_FACILITY_LOCATIONS AS
WITH latest_facility AS (
    SELECT
        UPPER(TRIM(SITE_CODE)) AS SITE_CODE,
        SITE_NAME,
        SITE_TYPE,
        SITE_STATUS,
        OPERATIONAL_STATUS,
        SITE_IS_DELETED,
        TIER,
        REGION_NAME,
        DIVISION_NAME,
        UPPER(TRIM(COUNTRY)) AS COUNTRY_NORM,
        UPPER(TRIM(STATE)) AS STATE_ABBR,
        TRIM(COUNTY) AS COUNTY_NAME_RAW,
        UPPER(
            TRIM(
                REGEXP_REPLACE(
                    TRIM(COALESCE(COUNTY, '')),
                    '[[:space:]]+(COUNTY|BOROUGH|MUNICIPALITY|PARISH|CENSUS AREA|CITY AND BOROUGH)$',
                    '',
                    1,
                    0,
                    'i'
                )
            )
        ) AS COUNTY_NAME_NORM,
        UPPER(TRIM(CITY)) AS CITY_NORM,
        NULLIF(LEFT(REGEXP_REPLACE(COALESCE(ZIP_CODE, ''), '[^0-9]', ''), 5), '') AS ZIP5,
        LATITUDE,
        LONGITUDE,
        UPDATED_AT
    FROM NETOPS_DB.TOPOLOGY.FACILITY_MASTER
    WHERE NULLIF(TRIM(SITE_CODE), '') IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY UPPER(TRIM(SITE_CODE))
        ORDER BY UPDATED_AT DESC NULLS LAST, PUBLISHED_AT DESC NULLS LAST, MASTER_LOADED_AT DESC NULLS LAST
    ) = 1
),
active_facility AS (
    SELECT
        SITE_CODE,
        SITE_NAME,
        SITE_TYPE,
        SITE_STATUS,
        OPERATIONAL_STATUS,
        TIER,
        REGION_NAME,
        DIVISION_NAME,
        COUNTRY_NORM,
        STATE_ABBR,
        COUNTY_NAME_RAW,
        COUNTY_NAME_NORM,
        CITY_NORM,
        ZIP5,
        LATITUDE,
        LONGITUDE,
        UPDATED_AT
    FROM latest_facility
    WHERE COALESCE(SITE_IS_DELETED, FALSE) = FALSE
      AND UPPER(TRIM(COALESCE(SITE_STATUS, ''))) = 'ACTIVE'
      AND COALESCE(UPPER(TRIM(OPERATIONAL_STATUS)), '') NOT IN ('INACTIVE', 'CLOSED', 'DECOMMISSIONED', 'RETIRED', 'REMOVED')
      AND COUNTRY_NORM IN ('US', 'USA', 'UNITED STATES')
),
sdwan_sites AS (
    SELECT
        UPPER(TRIM(COALESCE(EXTRACTED_SITE_CODE, RAW_SITE_CODE))) AS SITE_CODE,
        COUNT(DISTINCT LOGICAL_ID) AS SDWAN_EDGE_COUNT,
        MAX(CASE WHEN UPPER(COALESCE(EDGE_STATE, '')) = 'CONNECTED' THEN 1 ELSE 0 END) AS HAS_CONNECTED_EDGE
    FROM NETOPS_DB.TELEMETRY_STG.QOE_DIM_SDWAN_EDGE_CURRENT
    WHERE (VALID_TO_UTC IS NULL OR VALID_TO_UTC > CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
      AND COALESCE(EXCLUDED_PREFIX, FALSE) = FALSE
      AND COALESCE(IS_NON_PRODUCTION, FALSE) = FALSE
      AND NULLIF(TRIM(COALESCE(EXTRACTED_SITE_CODE, RAW_SITE_CODE)), '') IS NOT NULL
    GROUP BY 1
),
po_state_map AS (
    SELECT DISTINCT
        STATE_ID AS POWER_OUTAGE_STATE_ID,
        UPPER(TRIM(STATE_ABBREVIATION)) AS STATE_ABBR,
        STATE_FIPS
    FROM NETOPS_DB.STG_POWER_OUTAGES.RAW_OUTAGES_BY_STATE
),
po_county_map AS (
    SELECT
        c.COUNTY_ID AS POWER_OUTAGE_COUNTY_ID,
        c.STATE_ID AS POWER_OUTAGE_STATE_ID,
        s.STATE_ABBR,
        c.FULL_FIPS AS COUNTY_FIPS,
        UPPER(
            TRIM(
                REGEXP_REPLACE(
                    TRIM(COALESCE(c.COUNTY_NAME, '')),
                    '[[:space:]]+(COUNTY|BOROUGH|MUNICIPALITY|PARISH|CENSUS AREA|CITY AND BOROUGH)$',
                    '',
                    1,
                    0,
                    'i'
                )
            )
        ) AS COUNTY_NAME_NORM
    FROM NETOPS_DB.STG_POWER_OUTAGES.RAW_OUTAGES_BY_COUNTY c
    JOIN po_state_map s
      ON c.STATE_ID = s.POWER_OUTAGE_STATE_ID
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY
            s.STATE_ABBR,
            UPPER(
                TRIM(
                    REGEXP_REPLACE(
                        TRIM(COALESCE(c.COUNTY_NAME, '')),
                        '[[:space:]]+(COUNTY|BOROUGH|MUNICIPALITY|PARISH|CENSUS AREA|CITY AND BOROUGH)$',
                        '',
                        1,
                        0,
                        'i'
                    )
                )
            )
        ORDER BY c.COUNTY_ID ASC
    ) = 1
)
SELECT
    g.SITE_CODE,
    g.SITE_NAME,
    g.SITE_TYPE,
    g.SITE_STATUS,
    g.OPERATIONAL_STATUS,
    g.TIER,
    g.REGION_NAME,
    g.DIVISION_NAME,
    g.STATE_ABBR,
    g.COUNTY_NAME_RAW,
    g.COUNTY_NAME_NORM,
    pc.COUNTY_FIPS,
    pc.POWER_OUTAGE_STATE_ID,
    pc.POWER_OUTAGE_COUNTY_ID,
    g.CITY_NORM,
    g.ZIP5,
    g.LATITUDE,
    g.LONGITUDE,
    COALESCE(e.SDWAN_EDGE_COUNT, 0) AS SDWAN_EDGE_COUNT,
    CASE WHEN COALESCE(e.SDWAN_EDGE_COUNT, 0) > 0 THEN TRUE ELSE FALSE END AS HAS_SDWAN_EDGE,
    CASE WHEN COALESCE(e.HAS_CONNECTED_EDGE, 0) = 1 THEN TRUE ELSE FALSE END AS HAS_CONNECTED_EDGE,
    g.UPDATED_AT AS FACILITY_UPDATED_AT
FROM active_facility g
LEFT JOIN sdwan_sites e
  ON g.SITE_CODE = e.SITE_CODE
LEFT JOIN po_county_map pc
  ON g.STATE_ABBR = pc.STATE_ABBR
 AND g.COUNTY_NAME_NORM = pc.COUNTY_NAME_NORM;

CREATE OR REPLACE VIEW V_QOE_FACILITY_FOOTPRINT_FILTER AS
WITH cfg AS (
    SELECT TRACKED_STATES_CSV
    FROM QOE_POWER_OUTAGE_INGEST_CONFIG
    WHERE CONFIG_KEY = 'DEFAULT'
    LIMIT 1
)
SELECT
    s.STATE_ABBR,
    s.POWER_OUTAGE_STATE_ID,
    s.COUNTY_NAME_NORM,
    s.COUNTY_FIPS,
    s.POWER_OUTAGE_COUNTY_ID,
    COUNT(DISTINCT s.SITE_CODE) AS SITE_COUNT,
    COUNT(DISTINCT CASE WHEN s.HAS_SDWAN_EDGE THEN s.SITE_CODE END) AS SDWAN_SITE_COUNT,
    ARRAY_AGG(DISTINCT s.CITY_NORM) WITHIN GROUP (ORDER BY s.CITY_NORM) AS CITIES,
    ARRAY_AGG(DISTINCT s.ZIP5) WITHIN GROUP (ORDER BY s.ZIP5) AS ZIP5_LIST,
    MIN(s.LATITUDE) AS MIN_LATITUDE,
    MAX(s.LATITUDE) AS MAX_LATITUDE,
    MIN(s.LONGITUDE) AS MIN_LONGITUDE,
    MAX(s.LONGITUDE) AS MAX_LONGITUDE
FROM V_QOE_FACILITY_LOCATIONS s
JOIN cfg
  ON ARRAY_CONTAINS(
      s.STATE_ABBR::VARIANT,
      SPLIT(UPPER(REPLACE(cfg.TRACKED_STATES_CSV, ' ', '')), ',')
  )
WHERE s.HAS_SDWAN_EDGE = TRUE
  AND NULLIF(s.COUNTY_NAME_NORM, '') IS NOT NULL
GROUP BY
    s.STATE_ABBR,
    s.POWER_OUTAGE_STATE_ID,
    s.COUNTY_NAME_NORM,
    s.COUNTY_FIPS,
    s.POWER_OUTAGE_COUNTY_ID;

CREATE TABLE IF NOT EXISTS QOE_LIVE_RAW_POWER_OUTAGE_5M (
    BUCKET_START_UTC TIMESTAMP_NTZ NOT NULL,
    BUCKET_END_UTC TIMESTAMP_NTZ NOT NULL,
    ENDPOINT_NAME VARCHAR(64) NOT NULL,
    STATE_ID NUMBER(10,0) NOT NULL,
    STATE_ABBR VARCHAR(8),
    STATE_NAME VARCHAR(64),
    COUNTY_ID NUMBER(18,0) NOT NULL,
    COUNTY_NAME VARCHAR(128),
    COUNTY_NAME_NORM VARCHAR(128),
    COUNTY_FIPS VARCHAR(16),
    UTILITY_ID NUMBER(18,0) NOT NULL DEFAULT 0,
    UTILITY_NAME VARCHAR(256) NOT NULL DEFAULT 'ALL_UTILITIES',
    MAX_CUSTOMERS_OUT NUMBER(18,0),
    MAX_CUSTOMERS_TRACKED NUMBER(18,0),
    MAX_PERCENT_OUT FLOAT,
    SEVERITY VARCHAR(32),
    LAST_UPDATED_AT_UTC TIMESTAMP_NTZ,
    OBS_COUNT NUMBER(18,0) DEFAULT 0,
    INGESTED_AT_UTC TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
);

CREATE OR REPLACE VIEW V_QOE_SITE_POWER_OUTAGE_CURRENT AS
WITH fresh_county_outages AS (
    SELECT
        r.BUCKET_START_UTC,
        r.BUCKET_END_UTC,
        r.STATE_ID,
        r.STATE_ABBR,
        r.STATE_NAME,
        r.COUNTY_ID,
        r.COUNTY_NAME,
        r.COUNTY_NAME_NORM,
        r.COUNTY_FIPS,
        r.MAX_CUSTOMERS_OUT,
        r.MAX_CUSTOMERS_TRACKED,
        r.MAX_PERCENT_OUT,
        r.SEVERITY,
        r.LAST_UPDATED_AT_UTC,
        r.OBS_COUNT,
        r.INGESTED_AT_UTC
    FROM QOE_LIVE_RAW_POWER_OUTAGE_5M r
    WHERE r.ENDPOINT_NAME = 'counties'
      AND r.UTILITY_ID = 0
      AND r.BUCKET_END_UTC >= DATEADD(
          'minute',
          -30,
          CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ
      )
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY r.STATE_ABBR, r.COUNTY_ID
        ORDER BY r.BUCKET_END_UTC DESC, r.INGESTED_AT_UTC DESC
    ) = 1
),
fresh_impacted_utilities AS (
    SELECT
        u.STATE_ID,
        u.COUNTY_ID,
        u.BUCKET_END_UTC,
        ARRAY_AGG(DISTINCT u.UTILITY_NAME) WITHIN GROUP (ORDER BY u.UTILITY_NAME) AS IMPACTED_UTILITIES
    FROM QOE_LIVE_RAW_POWER_OUTAGE_5M u
    JOIN fresh_county_outages o
      ON u.STATE_ID = o.STATE_ID
     AND u.COUNTY_ID = o.COUNTY_ID
     AND u.BUCKET_END_UTC = o.BUCKET_END_UTC
    WHERE u.ENDPOINT_NAME = 'by-utility-counties'
      AND u.UTILITY_ID > 0
      AND COALESCE(u.MAX_CUSTOMERS_OUT, 0) > 0
      AND NULLIF(TRIM(u.UTILITY_NAME), '') IS NOT NULL
    GROUP BY u.STATE_ID, u.COUNTY_ID, u.BUCKET_END_UTC
)
SELECT
    s.SITE_CODE,
    s.SITE_NAME,
    s.TIER,
    s.REGION_NAME,
    s.STATE_ABBR,
    s.COUNTY_NAME_NORM,
    COALESCE(o.COUNTY_FIPS, s.COUNTY_FIPS) AS COUNTY_FIPS,
    s.CITY_NORM,
    s.ZIP5,
    s.LATITUDE,
    s.LONGITUDE,
    s.HAS_SDWAN_EDGE,
    o.BUCKET_START_UTC,
    o.BUCKET_END_UTC,
    CASE
        WHEN o.COUNTY_ID IS NOT NULL
         AND (o.MAX_CUSTOMERS_OUT IS NOT NULL OR o.MAX_PERCENT_OUT IS NOT NULL)
        THEN TRUE
        ELSE FALSE
    END AS HAS_FRESH_TELEMETRY,
    o.MAX_CUSTOMERS_OUT AS CUSTOMERS_OUT,
    o.MAX_CUSTOMERS_TRACKED AS CUSTOMERS_TRACKED,
    o.MAX_PERCENT_OUT AS OUTAGE_PCT,
    CASE
        WHEN COALESCE(o.MAX_CUSTOMERS_OUT, 0) > 0 THEN COALESCE(u.IMPACTED_UTILITIES, ARRAY_CONSTRUCT())
        ELSE ARRAY_CONSTRUCT()
    END AS IMPACTED_UTILITIES,
    CASE
        WHEN o.COUNTY_ID IS NULL OR (o.MAX_CUSTOMERS_OUT IS NULL AND o.MAX_PERCENT_OUT IS NULL) THEN 'NO_DATA'
        WHEN COALESCE(o.MAX_CUSTOMERS_OUT, 0) >= 1000 OR COALESCE(o.MAX_PERCENT_OUT, 0) >= 0.05 THEN 'HIGH'
        WHEN (COALESCE(o.MAX_CUSTOMERS_OUT, 0) >= 500 AND COALESCE(o.MAX_PERCENT_OUT, 0) >= 0.002)
          OR COALESCE(o.MAX_PERCENT_OUT, 0) >= 0.01 THEN 'MEDIUM'
        WHEN COALESCE(o.MAX_CUSTOMERS_OUT, 0) > 0 THEN 'LOW'
        ELSE 'NONE'
    END AS POWER_OUTAGE_SEVERITY,
    o.LAST_UPDATED_AT_UTC,
    o.INGESTED_AT_UTC
FROM V_QOE_FACILITY_LOCATIONS s
LEFT JOIN fresh_county_outages o
  ON s.POWER_OUTAGE_COUNTY_ID = o.COUNTY_ID
 AND s.STATE_ABBR = o.STATE_ABBR
LEFT JOIN fresh_impacted_utilities u
  ON o.STATE_ID = u.STATE_ID
 AND o.COUNTY_ID = u.COUNTY_ID
 AND o.BUCKET_END_UTC = u.BUCKET_END_UTC;

CREATE OR REPLACE VIEW V_QOE_SITE_ECOSTRUXURE_POWER_CURRENT AS
WITH eco_sync AS (
    SELECT
        (SELECT MAX(ADFTIMESTAMP) FROM ESI_AERO_PROD_DB.SOURCE.ECOSTRUXURE_IT_ALARMS) AS ECO_ALARMS_SYNC_UTC,
        (SELECT MAX(ADFTIMESTAMP) FROM ESI_AERO_PROD_DB.SOURCE.ECOSTRUXURE_IT_INVENTORY) AS ECO_INVENTORY_SYNC_UTC
),
eco_inv_site AS (
    SELECT
        UPPER(TRIM(SITE_CODE))::VARCHAR AS SITE_CODE,
        COUNT(*) AS ECO_DEVICE_COUNT,
        COUNT(CASE WHEN UPPER(TRIM(TYPE)) = 'UPS' THEN 1 END) AS ECO_UPS_COUNT,
        COUNT(CASE WHEN UPPER(TRIM(TYPE)) IN ('ATS', 'RACK PDU', 'RACK PDU POWER BANK', 'POWER MODULE') THEN 1 END) AS ECO_ATS_PDU_COUNT
    FROM ESI_AERO_PROD_DB.TRANSFORM.ECOSTRUXURE_INVENTORY_SITECODE
    WHERE NULLIF(TRIM(SITE_CODE), '') IS NOT NULL
    GROUP BY UPPER(TRIM(SITE_CODE))
),
inv_by_serial AS (
    SELECT
        UPPER(TRIM(SERIALNUMBER))::VARCHAR AS SERIAL_KEY,
        MIN(UPPER(TRIM(SITE_CODE)))::VARCHAR AS SITE_CODE
    FROM ESI_AERO_PROD_DB.TRANSFORM.ECOSTRUXURE_INVENTORY_SITECODE
    WHERE NULLIF(TRIM(SERIALNUMBER), '') IS NOT NULL
      AND NULLIF(TRIM(SITE_CODE), '') IS NOT NULL
    GROUP BY UPPER(TRIM(SERIALNUMBER))
    HAVING COUNT(DISTINCT UPPER(TRIM(SITE_CODE))) = 1
),
inv_by_unique_label AS (
    SELECT
        UPPER(TRIM(LABEL))::VARCHAR AS LABEL_KEY,
        MIN(UPPER(TRIM(SITE_CODE)))::VARCHAR AS SITE_CODE
    FROM ESI_AERO_PROD_DB.TRANSFORM.ECOSTRUXURE_INVENTORY_SITECODE
    WHERE NULLIF(TRIM(LABEL), '') IS NOT NULL
      AND NULLIF(TRIM(SITE_CODE), '') IS NOT NULL
    GROUP BY UPPER(TRIM(LABEL))
    HAVING COUNT(DISTINCT UPPER(TRIM(SITE_CODE))) = 1
),
eco_open_alarms AS (
    SELECT
        COALESCE(s1.SITE_CODE, s2.SITE_CODE) AS SITE_CODE,
        a.ALARMID::VARCHAR AS ALARM_ID,
        COALESCE(NULLIF(TRIM(a.ID)::VARCHAR, ''), NULLIF(TRIM(a.SERIALNUMBER)::VARCHAR, ''), TRIM(a.LABEL)::VARCHAR) AS DEVICE_KEY,
        LEFT(NETOPS_DB.TELEMETRY_STG.FN_MC_SCRUB_SNAPSHOT_TEXT(TRIM(a.LABEL)::VARCHAR), 120) AS DEVICE_LABEL,
        LEFT(NETOPS_DB.TELEMETRY_STG.FN_MC_SCRUB_SNAPSHOT_TEXT(TRIM(a.TYPE)::VARCHAR), 64) AS DEVICE_TYPE,
        UPPER(TRIM(a.ALARMSEVERITY))::VARCHAR AS ALARM_SEVERITY,
        LEFT(NETOPS_DB.TELEMETRY_STG.FN_MC_SCRUB_SNAPSHOT_TEXT(TRIM(a.ALARMLABEL)::VARCHAR), 160) AS ALARM_LABEL,
        a.ALARMACTIVATEDTIME AS ACTIVATED_UTC,
        CASE
            WHEN UPPER(TRIM(COALESCE(a.TYPE, ''))) IN (
                'UPS',
                'ATS',
                'RACK PDU',
                'RACK PDU POWER BANK',
                'OUTLET GROUP',
                'NETWORK MANAGEMENT CARD'
            )
             AND REGEXP_LIKE(
                TRIM(COALESCE(a.ALARMLABEL, '')),
                '.*(Discharged Battery|On Battery|Bypass|Input Voltage|Redundancy Lost|Outlet Group is Off|Power Failure|Site Wiring Fault|Low Battery).*',
                'i'
             )
             AND NOT REGEXP_LIKE(TRIM(COALESCE(a.ALARMLABEL, '')), '.*(Cleared|Can Now Support).*', 'i')
             AND a.ALARMACTIVATEDTIME BETWEEN DATEADD('hour', -48, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
                                          AND CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ
            THEN TRUE
            ELSE FALSE
        END AS IS_RECENT_POWER_ALARM,
        CASE
            WHEN UPPER(TRIM(COALESCE(a.TYPE, ''))) IN (
                'UPS',
                'ATS',
                'RACK PDU',
                'RACK PDU POWER BANK',
                'OUTLET GROUP',
                'NETWORK MANAGEMENT CARD'
            )
             AND REGEXP_LIKE(TRIM(COALESCE(a.ALARMLABEL, '')), '.*(not responding|Communication).*', 'i')
             AND a.ALARMACTIVATEDTIME BETWEEN DATEADD('hour', -48, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
                                          AND CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ
            THEN TRUE
            ELSE FALSE
        END AS IS_RECENT_COMM_LOSS
    FROM ESI_AERO_PROD_DB.REPORTING.VW_ECOSTRUXURE_IT_INVENTORY_WITH_ALARMS a
    LEFT JOIN inv_by_serial s1
      ON NULLIF(TRIM(a.SERIALNUMBER), '') IS NOT NULL
     AND UPPER(TRIM(a.SERIALNUMBER))::VARCHAR = s1.SERIAL_KEY
    LEFT JOIN inv_by_unique_label s2
      ON NULLIF(TRIM(a.SERIALNUMBER), '') IS NULL
     AND UPPER(TRIM(a.LABEL))::VARCHAR = s2.LABEL_KEY
    WHERE a.ALARMID IS NOT NULL
      AND a.CLEAREDTIME IS NULL
      AND COALESCE(UPPER(a.DEVICEMUTEDWHENALARMPROCESSED), 'FALSE') <> 'TRUE'
      AND COALESCE(s1.SITE_CODE, s2.SITE_CODE) IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY COALESCE(s1.SITE_CODE, s2.SITE_CODE), a.ALARMID
        ORDER BY a.ALARMACTIVATEDTIME DESC NULLS LAST
    ) = 1
),
eco_alarm_agg AS (
    SELECT
        SITE_CODE,
        COUNT(CASE WHEN ALARM_SEVERITY = 'CRITICAL' THEN 1 END) AS ECO_OPEN_CRITICAL_ALARMS,
        COUNT(CASE WHEN ALARM_SEVERITY = 'WARNING' THEN 1 END) AS ECO_OPEN_WARNING_ALARMS,
        COUNT(CASE WHEN IS_RECENT_POWER_ALARM THEN 1 END) AS ECO_BATTERY_OR_POWER_ALARMS,
        COUNT(DISTINCT CASE WHEN IS_RECENT_COMM_LOSS THEN DEVICE_KEY END) AS ECO_COMM_LOST_DEVICES
    FROM eco_open_alarms
    GROUP BY SITE_CODE
),
eco_top_alarms AS (
    SELECT
        SITE_CODE,
        ARRAY_AGG(
            OBJECT_CONSTRUCT(
                'label', DEVICE_LABEL,
                'type', DEVICE_TYPE,
                'severity', ALARM_SEVERITY,
                'alarm', ALARM_LABEL,
                'activated_utc', TO_VARCHAR(ACTIVATED_UTC, 'YYYY-MM-DD HH24:MI:SS')
            )
        ) WITHIN GROUP (
            ORDER BY
                CASE WHEN IS_RECENT_POWER_ALARM THEN 0 ELSE 1 END,
                CASE ALARM_SEVERITY WHEN 'CRITICAL' THEN 1 WHEN 'WARNING' THEN 2 ELSE 3 END,
                ACTIVATED_UTC DESC NULLS LAST
        ) AS ECO_TOP_ALARMS
    FROM (
        SELECT
            SITE_CODE,
            DEVICE_LABEL,
            DEVICE_TYPE,
            ALARM_SEVERITY,
            ALARM_LABEL,
            ACTIVATED_UTC,
            IS_RECENT_POWER_ALARM
        FROM eco_open_alarms
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY SITE_CODE
            ORDER BY
                CASE WHEN IS_RECENT_POWER_ALARM THEN 0 ELSE 1 END,
                CASE ALARM_SEVERITY WHEN 'CRITICAL' THEN 1 WHEN 'WARNING' THEN 2 ELSE 3 END,
                ACTIVATED_UTC DESC NULLS LAST
        ) <= 5
    )
    GROUP BY SITE_CODE
),
eco_recent_alarms AS (
    SELECT
        SITE_CODE,
        ARRAY_AGG(
            OBJECT_CONSTRUCT(
                'device_key', DEVICE_KEY,
                'label', DEVICE_LABEL,
                'type', DEVICE_TYPE,
                'severity', ALARM_SEVERITY,
                'alarm', ALARM_LABEL,
                'activated_utc', TO_VARCHAR(ACTIVATED_UTC, 'YYYY-MM-DD HH24:MI:SS'),
                'is_power_alarm', IS_RECENT_POWER_ALARM,
                'is_comm_loss', IS_RECENT_COMM_LOSS
            )
        ) WITHIN GROUP (
            ORDER BY
                CASE WHEN IS_RECENT_POWER_ALARM THEN 0 ELSE 1 END,
                CASE ALARM_SEVERITY WHEN 'CRITICAL' THEN 1 WHEN 'WARNING' THEN 2 ELSE 3 END,
                ACTIVATED_UTC DESC NULLS LAST
        ) AS ECO_RECENT_ALARMS
    FROM eco_open_alarms
    WHERE ACTIVATED_UTC BETWEEN DATEADD('hour', -48, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
                            AND CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ
    GROUP BY SITE_CODE
)
SELECT
    p.SITE_CODE,
    p.SITE_NAME,
    p.TIER,
    p.REGION_NAME,
    p.STATE_ABBR,
    p.COUNTY_NAME_NORM,
    p.COUNTY_FIPS,
    p.CITY_NORM,
    p.ZIP5,
    p.HAS_SDWAN_EDGE,
    p.BUCKET_START_UTC,
    p.BUCKET_END_UTC,
    p.HAS_FRESH_TELEMETRY,
    p.CUSTOMERS_OUT,
    p.CUSTOMERS_TRACKED,
    p.OUTAGE_PCT,
    p.IMPACTED_UTILITIES,
    p.POWER_OUTAGE_SEVERITY,
    p.LAST_UPDATED_AT_UTC,
    COALESCE(i.ECO_DEVICE_COUNT, 0) AS ECO_DEVICE_COUNT,
    COALESCE(i.ECO_UPS_COUNT, 0) AS ECO_UPS_COUNT,
    COALESCE(i.ECO_ATS_PDU_COUNT, 0) AS ECO_ATS_PDU_COUNT,
    COALESCE(a.ECO_OPEN_CRITICAL_ALARMS, 0) AS ECO_OPEN_CRITICAL_ALARMS,
    COALESCE(a.ECO_OPEN_WARNING_ALARMS, 0) AS ECO_OPEN_WARNING_ALARMS,
    COALESCE(a.ECO_BATTERY_OR_POWER_ALARMS, 0) AS ECO_BATTERY_OR_POWER_ALARMS,
    COALESCE(a.ECO_COMM_LOST_DEVICES, 0) AS ECO_COMM_LOST_DEVICES,
    COALESCE(t.ECO_TOP_ALARMS, ARRAY_CONSTRUCT()) AS ECO_TOP_ALARMS,
    COALESCE(ra.ECO_RECENT_ALARMS, ARRAY_CONSTRUCT()) AS ECO_RECENT_ALARMS,
    sync.ECO_ALARMS_SYNC_UTC,
    sync.ECO_INVENTORY_SYNC_UTC,
    CASE
        WHEN sync.ECO_ALARMS_SYNC_UTC >= DATEADD('hour', -36, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
         AND p.POWER_OUTAGE_SEVERITY IN ('HIGH', 'MEDIUM')
         AND COALESCE(a.ECO_BATTERY_OR_POWER_ALARMS, 0) > 0
        THEN 'CONFIRMED_UTILITY_AND_UPS'
        WHEN sync.ECO_ALARMS_SYNC_UTC >= DATEADD('hour', -36, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
         AND p.POWER_OUTAGE_SEVERITY IN ('HIGH', 'MEDIUM')
         AND COALESCE(a.ECO_COMM_LOST_DEVICES, 0) >= 2
        THEN 'ECO_COMM_LOSS_DURING_OUTAGE'
        WHEN p.POWER_OUTAGE_SEVERITY IN ('HIGH', 'MEDIUM')
        THEN 'UTILITY_OUTAGE_NEARBY'
        WHEN sync.ECO_ALARMS_SYNC_UTC >= DATEADD('hour', -36, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
         AND COALESCE(a.ECO_BATTERY_OR_POWER_ALARMS, 0) > 0
        THEN 'ONSITE_UPS_CRITICAL'
        WHEN p.POWER_OUTAGE_SEVERITY = 'LOW'
        THEN 'UTILITY_OUTAGE_LOW'
        ELSE 'NORMAL'
    END AS POWER_CORRELATION_STATE
FROM V_QOE_SITE_POWER_OUTAGE_CURRENT p
LEFT JOIN eco_inv_site i
  ON UPPER(TRIM(p.SITE_CODE)) = i.SITE_CODE
LEFT JOIN eco_alarm_agg a
  ON UPPER(TRIM(p.SITE_CODE)) = a.SITE_CODE
LEFT JOIN eco_top_alarms t
  ON UPPER(TRIM(p.SITE_CODE)) = t.SITE_CODE
LEFT JOIN eco_recent_alarms ra
  ON UPPER(TRIM(p.SITE_CODE)) = ra.SITE_CODE
CROSS JOIN eco_sync sync;

CREATE OR REPLACE PROCEDURE SP_QOE_ACQ_POWER_OUTAGE_5M(
    P_END_UTC VARCHAR DEFAULT NULL,
    P_FORCE_ENABLE BOOLEAN DEFAULT FALSE
)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python==1.59.0', 'requests==2.34.2', 'pandas==2.3.3', 'pyarrow==24.0.0')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (QOE_OBSERVE_EAI)
SECRETS = ('cred' = NETOPS_DB.TELEMETRY_STG.QOE_OBSERVE_API_SECRET)
EXECUTE AS OWNER
AS
$$
import json
import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
import _snowflake
import pandas as pd
import requests

DEFAULT_PLATFORM_CONFIG = {
    "OBSERVE_CUSTOMER_ID": "000000000000",
    "DS_SDWAN_PROMETHEUS": "41000001",
    "DS_SDWAN_EDGES": "41000002",
    "DS_WIRELESS_HEALTH": "41000003",
    "DS_VELO_LINK_SCORE": "41000004",
    "DS_VELO_PATH_SCORE": "41000005",
    "DS_AI_SRE_EVENTS": "41000101",
    "DS_MONITOR_ALARMS": "41000102",
    "DS_SOLARWINDS_LOGS": "41000103",
    "DS_SOLARWINDS_METRICS": "41000104",
    "DS_SYSLOG_ALL_LOGS": "41000105",
    "DS_OBS_SYNC_DATASTREAM": "41000106",
    "DS_OBS_SYNC_DATASET": "41000107",
    "DS_POWER_OUTAGE": "41000108",
    "DS_CITRIX_SESSIONS_5M": "41000109",
    "DS_CITRIX_ATTEMPTS_5M": "41000110",
    "DS_SITE_HEALTH_30M": "41000111",
    "DS_MASS_OUTAGE": "41000112",
    "ENTERPRISE_SITE_DEFAULT": "Enterprise",
}


def _load_platform_config(session) -> dict:
    cfg = dict(DEFAULT_PLATFORM_CONFIG)
    try:
        rows = session.sql(
            "SELECT CONFIG_KEY, CONFIG_VALUE FROM NETOPS_DB.TELEMETRY_STG.QOE_PLATFORM_CONFIG"
        ).collect()
        for r in rows:
            k = str(r["CONFIG_KEY"] or "").strip().upper()
            v = str(r["CONFIG_VALUE"] or "").strip()
            if k and v:
                cfg[k] = v
    except Exception:
        pass
    return cfg

CUSTOMER_ID = DEFAULT_PLATFORM_CONFIG["OBSERVE_CUSTOMER_ID"]
EXPORT_URL = f"https://{CUSTOMER_ID}.observeinc.com/v1/meta/export/query"
SUPPORTED_OBSERVE_ENDPOINT = "counties"
REQUIRED_BUCKET_MINUTES = 5
MAX_EXPORT_ROW_COUNT = 10000
SUFFIX_RE = re.compile(
    r"\s+(COUNTY|BOROUGH|MUNICIPALITY|PARISH|CENSUS AREA|CITY AND BOROUGH)$",
    re.IGNORECASE,
)

# Populated dynamically from V_QOE_FACILITY_FOOTPRINT_FILTER at runtime;
# operators may optionally seed static PowerOutage numeric state-ID overrides here.
STATE_ID_TO_ABBR: dict[int, str] = {}


def _auth_header() -> str:
    raw = _snowflake.get_generic_secret_string("cred")
    token = raw
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict) and "token" in parsed:
            token = parsed["token"]
    except Exception:
        pass
    token = str(token).strip()
    cred = token if " " in token else f"{CUSTOMER_ID} {token}"
    return f"Bearer {cred}"


def _clean_str(val):
    if val is None:
        return None
    s = str(val).strip()
    return s if s else None


def _norm_county(val):
    s = _clean_str(val)
    if s is None:
        return None
    out = SUFFIX_RE.sub("", s).strip().upper()
    return out or None


def _ts_dt(val):
    s = _clean_str(val)
    if s is None:
        return None
    if s.lstrip("-").isdigit():
        return datetime.fromtimestamp(int(s) / 1e9, tz=timezone.utc)
    dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _ts_str(val):
    dt = _ts_dt(val)
    if dt is None:
        return None
    return dt.replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S.%f")


def _int(val, default=0):
    if val is None or val == "":
        return default
    try:
        return int(float(val))
    except Exception:
        return default


def _float(val, default=0.0):
    if val is None or val == "":
        return default
    try:
        return float(val)
    except Exception:
        return default


def _build_counties_opal(county_ids, bucket_minutes: int) -> str:
    id_csv = ",".join(str(int(cid)) for cid in sorted(set(county_ids)))
    return f"""
filter string(FIELDS.source_api_endpoint) = "counties"
make_col
  state_id:int64(FIELDS.source_region.stateId),
  state_name:string(FIELDS.source_region.state),
  county_id:int64(FIELDS.source_region.countyId),
  county_name:string(FIELDS.source_region.county),
  county_fips:string(FIELDS.source_region.fips),
  customers_out:int64(FIELDS.outage_data.customersOut),
  customers_tracked:int64(FIELDS.outage_data.customersTracked),
  percent_out:float64(FIELDS.outage_data.percentOut),
  severity:string(FIELDS.outage_data.severity),
  last_updated_at:string(FIELDS.outage_data.lastUpdatedAt)
filter in(county_id, {id_csv})
timechart {int(bucket_minutes)}m,
  state_name:any_not_null(state_name),
  county_name:any_not_null(county_name),
  county_fips:any_not_null(county_fips),
  max_customers_out:max(customers_out),
  max_customers_tracked:max(customers_tracked),
  max_percent_out:max(percent_out),
  severity:last_not_null(severity),
  last_updated_at:max(last_updated_at),
  obs_count:count(),
  group_by(state_id, county_id)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
"""


def _build_utility_counties_opal(county_ids, bucket_minutes: int) -> str:
    id_csv = ",".join(str(int(cid)) for cid in sorted(set(county_ids)))
    return f"""
filter string(FIELDS.source_api_endpoint) = "by-utility-counties"
make_col
  state_id:int64(FIELDS.source_region.stateId),
  state_name:string(FIELDS.source_region.state),
  county_id:int64(FIELDS.source_region.countyId),
  county_name:string(FIELDS.source_region.county),
  county_fips:string(FIELDS.source_region.fips),
  utility_id:int64(FIELDS.source_region.utilityId),
  utility_name:string(FIELDS.source_region.utility),
  customers_out:int64(FIELDS.outage_data.customersOut),
  customers_tracked:int64(FIELDS.outage_data.customersTracked),
  percent_out:float64(FIELDS.outage_data.percentOut),
  severity:string(FIELDS.outage_data.severity),
  last_updated_at:string(FIELDS.outage_data.lastUpdatedAt)
filter in(county_id, {id_csv}) and not is_null(utility_id)
timechart {int(bucket_minutes)}m,
  state_name:any_not_null(state_name),
  county_name:any_not_null(county_name),
  county_fips:any_not_null(county_fips),
  utility_name:any_not_null(utility_name),
  max_customers_out:max(customers_out),
  max_customers_tracked:max(customers_tracked),
  max_percent_out:max(percent_out),
  severity:last_not_null(severity),
  last_updated_at:max(last_updated_at),
  obs_count:count(),
  group_by(state_id, county_id, utility_id)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
"""


def _export_ndjson(
    dataset_id: str,
    opal: str,
    start_iso: str,
    end_iso: str,
    headers: dict,
    max_row_count: int = MAX_EXPORT_ROW_COUNT,
):
    payload = {
        "query": {
            "stages": [
                {
                    "input": [{"inputName": "main", "datasetId": str(dataset_id)}],
                    "stageID": "s1",
                    "pipeline": opal,
                }
            ]
        },
        "rowCount": str(int(max_row_count)),
    }
    resp = requests.post(
        EXPORT_URL,
        params={"startTime": start_iso, "endTime": end_iso},
        headers=headers,
        json=payload,
        timeout=60,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"Observe export returned non-200 status {resp.status_code}")
    rows = []
    for line in resp.text.splitlines():
        s = line.strip()
        if s:
            rows.append(json.loads(s))
    if len(rows) >= int(max_row_count):
        raise RuntimeError(
            f"Observe export reached row_count cap ({int(max_row_count)}); refusing partial merge"
        )
    return rows


def _parse_rows(
    raw_rows,
    endpoint_name: str,
    ingested_str: str,
    include_utility: bool,
    state_id_to_abbr=None,
    window_start_dt=None,
    window_end_dt=None,
    bucket_minutes: int = REQUIRED_BUCKET_MINUTES,
):
    state_map = dict(STATE_ID_TO_ABBR)
    if state_id_to_abbr:
        state_map.update(state_id_to_abbr)
    expected_span = timedelta(minutes=int(bucket_minutes))
    parsed = []
    for r in raw_rows:
        state_id = _int(r.get("state_id"))
        county_id = _int(r.get("county_id"))
        b_start_dt = _ts_dt(r.get("bucket_start_utc") or r.get("valid_from") or r.get("_c_valid_from"))
        b_end_dt = _ts_dt(r.get("bucket_end_utc") or r.get("valid_to") or r.get("_c_valid_to"))
        if b_start_dt is None or b_end_dt is None or county_id <= 0:
            continue
        if (
            b_start_dt.minute % int(bucket_minutes) != 0
            or b_start_dt.second != 0
            or b_start_dt.microsecond != 0
            or (b_end_dt - b_start_dt) != expected_span
        ):
            raise ValueError(
                f"Unaligned {bucket_minutes}m bucket interval: "
                f"{b_start_dt.isoformat()} -> {b_end_dt.isoformat()}"
            )
        if window_start_dt is not None and window_end_dt is not None:
            if b_start_dt < window_start_dt or b_end_dt > window_end_dt:
                raise ValueError(
                    f"Bucket interval {b_start_dt.isoformat()} -> {b_end_dt.isoformat()} "
                    f"outside requested window [{window_start_dt.isoformat()}, {window_end_dt.isoformat()}]"
                )
        b_start = b_start_dt.replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S.%f")
        b_end = b_end_dt.replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S.%f")
        if include_utility:
            utility_id = _int(r.get("utility_id"))
            if utility_id <= 0:
                continue
            utility_name = _clean_str(r.get("utility_name")) or f"UTILITY_{utility_id}"
        else:
            utility_id = 0
            utility_name = "ALL_UTILITIES"
        parsed.append({
            "BUCKET_START_UTC": b_start,
            "BUCKET_END_UTC": b_end,
            "ENDPOINT_NAME": endpoint_name,
            "STATE_ID": state_id,
            "STATE_ABBR": _clean_str(state_map.get(state_id)),
            "STATE_NAME": _clean_str(r.get("state_name")),
            "COUNTY_ID": county_id,
            "COUNTY_NAME": _clean_str(r.get("county_name")),
            "COUNTY_NAME_NORM": _norm_county(r.get("county_name")),
            "COUNTY_FIPS": _clean_str(r.get("county_fips")),
            "UTILITY_ID": utility_id,
            "UTILITY_NAME": utility_name,
            "MAX_CUSTOMERS_OUT": _int(r.get("max_customers_out"), default=None),
            "MAX_CUSTOMERS_TRACKED": _int(r.get("max_customers_tracked"), default=None),
            "MAX_PERCENT_OUT": _float(r.get("max_percent_out"), default=None),
            "SEVERITY": _clean_str(r.get("severity")),
            "LAST_UPDATED_AT_UTC": _ts_str(r.get("last_updated_at")),
            "OBS_COUNT": _int(r.get("obs_count")),
            "INGESTED_AT_UTC": ingested_str,
        })
    return parsed


def run(session, p_end_utc=None, p_force_enable=False):
    global CUSTOMER_ID, EXPORT_URL
    _pcfg = _load_platform_config(session)
    CUSTOMER_ID = _pcfg["OBSERVE_CUSTOMER_ID"]
    EXPORT_URL = f"https://{CUSTOMER_ID}.observeinc.com/v1/meta/export/query"
    t0 = time.time()
    cfg_rows = session.sql("""
        SELECT
            ENABLE_POWER_OUTAGE_INGEST,
            OBSERVE_DATASET_ID,
            OBSERVE_ENDPOINT,
            INCLUDE_UTILITY_BREAKDOWN,
            BUCKET_MINUTES,
            RETENTION_DAYS
        FROM NETOPS_DB.TELEMETRY_STG.QOE_POWER_OUTAGE_INGEST_CONFIG
        WHERE CONFIG_KEY = 'DEFAULT'
        LIMIT 1
    """).collect()

    enabled = bool(cfg_rows[0]["ENABLE_POWER_OUTAGE_INGEST"]) if cfg_rows else False
    dataset_id = str(cfg_rows[0]["OBSERVE_DATASET_ID"]) if cfg_rows else _pcfg["DS_POWER_OUTAGE"]
    endpoint_cfg = str(cfg_rows[0]["OBSERVE_ENDPOINT"]).strip() if cfg_rows else SUPPORTED_OBSERVE_ENDPOINT
    include_utility_breakdown = bool(cfg_rows[0]["INCLUDE_UTILITY_BREAKDOWN"]) if cfg_rows else False
    bucket_minutes = int(cfg_rows[0]["BUCKET_MINUTES"]) if cfg_rows else REQUIRED_BUCKET_MINUTES
    retention_days = int(cfg_rows[0]["RETENTION_DAYS"]) if cfg_rows and cfg_rows[0]["RETENTION_DAYS"] is not None else 90

    if not enabled and not bool(p_force_enable):
        return {
            "status": "SKIPPED_DISABLED",
            "enable_power_outage_ingest": False,
            "message": "Power outage ingestion is disabled in QOE_POWER_OUTAGE_INGEST_CONFIG.",
            "duration_s": round(time.time() - t0, 3),
        }

    if endpoint_cfg != SUPPORTED_OBSERVE_ENDPOINT:
        raise ValueError(
            f"Unsupported OBSERVE_ENDPOINT={endpoint_cfg!r}; expected {SUPPORTED_OBSERVE_ENDPOINT!r}"
        )
    if bucket_minutes != REQUIRED_BUCKET_MINUTES:
        raise ValueError(
            f"Unsupported BUCKET_MINUTES={bucket_minutes}; expected {REQUIRED_BUCKET_MINUTES}"
        )
    retention_days = max(1, retention_days)

    footprint_rows = session.sql("""
        SELECT DISTINCT
            POWER_OUTAGE_STATE_ID,
            STATE_ABBR,
            POWER_OUTAGE_COUNTY_ID
        FROM NETOPS_DB.TELEMETRY_STG.V_QOE_FACILITY_FOOTPRINT_FILTER
        WHERE POWER_OUTAGE_COUNTY_ID IS NOT NULL
    """).collect()
    county_ids = sorted({int(r["POWER_OUTAGE_COUNTY_ID"]) for r in footprint_rows})
    state_id_to_abbr = {}
    for r in footprint_rows:
        if r["POWER_OUTAGE_STATE_ID"] is not None and _clean_str(r["STATE_ABBR"]):
            state_id_to_abbr[int(r["POWER_OUTAGE_STATE_ID"])] = _clean_str(r["STATE_ABBR"])
    if not county_ids:
        return {
            "status": "SKIPPED_EMPTY_FOOTPRINT",
            "county_count": 0,
            "duration_s": round(time.time() - t0, 3),
        }

    if p_end_utc:
        end_dt = datetime.fromisoformat(str(p_end_utc).replace("Z", "+00:00"))
        if end_dt.tzinfo is None:
            end_dt = end_dt.replace(tzinfo=timezone.utc)
        else:
            end_dt = end_dt.astimezone(timezone.utc)
        if end_dt.minute % bucket_minutes != 0 or end_dt.second != 0 or end_dt.microsecond != 0:
            raise ValueError("P_END_UTC must align to a 5-minute UTC boundary")
    else:
        now_dt = datetime.now(timezone.utc)
        minute_floor = (now_dt.minute // bucket_minutes) * bucket_minutes
        end_dt = now_dt.replace(minute=minute_floor, second=0, microsecond=0)

    start_dt = end_dt - timedelta(minutes=bucket_minutes * 2)
    start_iso = start_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    end_iso = end_dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    headers = {
        "Authorization": _auth_header(),
        "Content-Type": "application/json",
        "Accept": "application/x-ndjson",
    }
    export_started_utc = datetime.now(timezone.utc).replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S.%f")

    counties_opal = _build_counties_opal(county_ids, bucket_minutes)
    county_raw = _export_ndjson(dataset_id, counties_opal, start_iso, end_iso, headers)
    county_records = _parse_rows(
        county_raw,
        "counties",
        export_started_utc,
        include_utility=False,
        state_id_to_abbr=state_id_to_abbr,
        window_start_dt=start_dt,
        window_end_dt=end_dt,
        bucket_minutes=bucket_minutes,
    )

    utility_records = []
    if include_utility_breakdown:
        utility_opal = _build_utility_counties_opal(county_ids, bucket_minutes)
        utility_raw = _export_ndjson(dataset_id, utility_opal, start_iso, end_iso, headers)
        utility_records = _parse_rows(
            utility_raw,
            "by-utility-counties",
            export_started_utc,
            include_utility=True,
            state_id_to_abbr=state_id_to_abbr,
            window_start_dt=start_dt,
            window_end_dt=end_dt,
            bucket_minutes=bucket_minutes,
        )

    records = county_records + utility_records
    if not records:
        return {
            "status": "OK_NO_ROWS",
            "window_start_utc": start_iso,
            "window_end_utc": end_iso,
            "county_filter_count": len(county_ids),
            "include_utility_breakdown": include_utility_breakdown,
            "county_rows_loaded": 0,
            "utility_rows_loaded": 0,
            "rows_loaded": 0,
            "retention_days": retention_days,
            "duration_s": round(time.time() - t0, 3),
        }

    run_tok = uuid.uuid4().hex[:12]
    local_pq = f"/tmp/po_5m_{run_tok}.parquet"
    stage_prefix = f"po_5m_{run_tok}"
    stg_tbl = f"NETOPS_DB.TELEMETRY_STG.TMP_PO_5M_{run_tok}"
    df = pd.DataFrame(records).drop_duplicates(
        subset=["BUCKET_END_UTC", "ENDPOINT_NAME", "STATE_ID", "COUNTY_ID", "UTILITY_ID"],
        keep="last",
    )
    df.to_parquet(local_pq, index=False)

    try:
        session.file.put(
            local_pq,
            f"@NETOPS_DB.TELEMETRY_STG.QOE_VNEXT_INGEST_STAGE/{stage_prefix}/",
            auto_compress=False,
            overwrite=True,
        )
        session.sql(f"""
            CREATE TRANSIENT TABLE {stg_tbl} (
                BUCKET_START_UTC VARCHAR(64),
                BUCKET_END_UTC VARCHAR(64),
                ENDPOINT_NAME VARCHAR(64),
                STATE_ID NUMBER(10,0),
                STATE_ABBR VARCHAR(8),
                STATE_NAME VARCHAR(64),
                COUNTY_ID NUMBER(18,0),
                COUNTY_NAME VARCHAR(128),
                COUNTY_NAME_NORM VARCHAR(128),
                COUNTY_FIPS VARCHAR(16),
                UTILITY_ID NUMBER(18,0),
                UTILITY_NAME VARCHAR(256),
                MAX_CUSTOMERS_OUT NUMBER(18,0),
                MAX_CUSTOMERS_TRACKED NUMBER(18,0),
                MAX_PERCENT_OUT FLOAT,
                SEVERITY VARCHAR(32),
                LAST_UPDATED_AT_UTC VARCHAR(64),
                OBS_COUNT NUMBER(18,0),
                INGESTED_AT_UTC VARCHAR(64)
            )
        """).collect()
        session.sql(f"""
            COPY INTO {stg_tbl}
            FROM @NETOPS_DB.TELEMETRY_STG.QOE_VNEXT_INGEST_STAGE/{stage_prefix}/
            FILE_FORMAT = (TYPE = PARQUET)
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        """).collect()
        session.sql(f"""
            MERGE INTO NETOPS_DB.TELEMETRY_STG.QOE_LIVE_RAW_POWER_OUTAGE_5M AS t
            USING (
                SELECT
                    TRY_TO_TIMESTAMP_NTZ(BUCKET_START_UTC) AS BUCKET_START_UTC,
                    TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC) AS BUCKET_END_UTC,
                    ENDPOINT_NAME,
                    STATE_ID,
                    STATE_ABBR,
                    STATE_NAME,
                    COUNTY_ID,
                    COUNTY_NAME,
                    COUNTY_NAME_NORM,
                    COUNTY_FIPS,
                    UTILITY_ID,
                    COALESCE(UTILITY_NAME, '') AS UTILITY_NAME,
                    MAX_CUSTOMERS_OUT,
                    MAX_CUSTOMERS_TRACKED,
                    MAX_PERCENT_OUT,
                    SEVERITY,
                    TRY_TO_TIMESTAMP_NTZ(LAST_UPDATED_AT_UTC) AS LAST_UPDATED_AT_UTC,
                    OBS_COUNT,
                    TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) AS INGESTED_AT_UTC
                FROM {stg_tbl}
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY
                        TRY_TO_TIMESTAMP_NTZ(BUCKET_END_UTC),
                        ENDPOINT_NAME,
                        STATE_ID,
                        COUNTY_ID,
                        UTILITY_ID
                    ORDER BY TRY_TO_TIMESTAMP_NTZ(INGESTED_AT_UTC) DESC
                ) = 1
            ) AS s
            ON t.BUCKET_END_UTC = s.BUCKET_END_UTC
           AND t.ENDPOINT_NAME = s.ENDPOINT_NAME
           AND t.STATE_ID = s.STATE_ID
           AND t.COUNTY_ID = s.COUNTY_ID
           AND t.UTILITY_ID = s.UTILITY_ID
            WHEN MATCHED AND (t.INGESTED_AT_UTC IS NULL OR s.INGESTED_AT_UTC >= t.INGESTED_AT_UTC) THEN UPDATE SET
                BUCKET_START_UTC = s.BUCKET_START_UTC,
                STATE_ABBR = s.STATE_ABBR,
                STATE_NAME = s.STATE_NAME,
                COUNTY_NAME = s.COUNTY_NAME,
                COUNTY_NAME_NORM = s.COUNTY_NAME_NORM,
                COUNTY_FIPS = s.COUNTY_FIPS,
                UTILITY_NAME = s.UTILITY_NAME,
                MAX_CUSTOMERS_OUT = s.MAX_CUSTOMERS_OUT,
                MAX_CUSTOMERS_TRACKED = s.MAX_CUSTOMERS_TRACKED,
                MAX_PERCENT_OUT = s.MAX_PERCENT_OUT,
                SEVERITY = s.SEVERITY,
                LAST_UPDATED_AT_UTC = s.LAST_UPDATED_AT_UTC,
                OBS_COUNT = s.OBS_COUNT,
                INGESTED_AT_UTC = s.INGESTED_AT_UTC
            WHEN NOT MATCHED THEN INSERT (
                BUCKET_START_UTC,
                BUCKET_END_UTC,
                ENDPOINT_NAME,
                STATE_ID,
                STATE_ABBR,
                STATE_NAME,
                COUNTY_ID,
                COUNTY_NAME,
                COUNTY_NAME_NORM,
                COUNTY_FIPS,
                UTILITY_ID,
                UTILITY_NAME,
                MAX_CUSTOMERS_OUT,
                MAX_CUSTOMERS_TRACKED,
                MAX_PERCENT_OUT,
                SEVERITY,
                LAST_UPDATED_AT_UTC,
                OBS_COUNT,
                INGESTED_AT_UTC
            ) VALUES (
                s.BUCKET_START_UTC,
                s.BUCKET_END_UTC,
                s.ENDPOINT_NAME,
                s.STATE_ID,
                s.STATE_ABBR,
                s.STATE_NAME,
                s.COUNTY_ID,
                s.COUNTY_NAME,
                s.COUNTY_NAME_NORM,
                s.COUNTY_FIPS,
                s.UTILITY_ID,
                s.UTILITY_NAME,
                s.MAX_CUSTOMERS_OUT,
                s.MAX_CUSTOMERS_TRACKED,
                s.MAX_PERCENT_OUT,
                s.SEVERITY,
                s.LAST_UPDATED_AT_UTC,
                s.OBS_COUNT,
                s.INGESTED_AT_UTC
            )
        """).collect()
        session.sql(
            f"""
            DELETE FROM NETOPS_DB.TELEMETRY_STG.QOE_LIVE_RAW_POWER_OUTAGE_5M
            WHERE BUCKET_END_UTC < DATEADD(
                'day',
                -{int(retention_days)},
                CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ
            )
            """
        ).collect()
    finally:
        try:
            session.sql(f"DROP TABLE IF EXISTS {stg_tbl}").collect()
        except Exception:
            pass
        try:
            session.sql(
                f"REMOVE @NETOPS_DB.TELEMETRY_STG.QOE_VNEXT_INGEST_STAGE/{stage_prefix}/"
            ).collect()
        except Exception:
            pass
        if os.path.exists(local_pq):
            os.remove(local_pq)

    return {
        "status": "OK",
        "window_start_utc": start_iso,
        "window_end_utc": end_iso,
        "county_filter_count": len(county_ids),
        "include_utility_breakdown": include_utility_breakdown,
        "county_rows_loaded": len(county_records),
        "utility_rows_loaded": len(utility_records),
        "rows_loaded": len(df),
        "retention_days": retention_days,
        "duration_s": round(time.time() - t0, 3),
    }
$$;

CREATE TASK IF NOT EXISTS TASK_QOE_ACQ_POWER_OUTAGE_5M
    WAREHOUSE = NETOPS_WH_S
    SCHEDULE = 'USING CRON */5 * * * * UTC'
AS
    CALL NETOPS_DB.TELEMETRY_STG.SP_QOE_ACQ_POWER_OUTAGE_5M();
