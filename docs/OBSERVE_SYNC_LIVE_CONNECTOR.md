# Snowflake-to-Observe Sync (`OBS_SYNC`) Live Connector — How-To & Connectivity Guide

This guide describes the live, config-driven **Snowflake-to-Observe Sync (`OBS_SYNC`)** connector running natively inside Snowflake (`NETOPS_DB.OBSERVE_SYNC`), its ownership model, its egress connectivity path, how to onboard a new Snowflake table by configuration alone, and how failures are alerted and remediated.

## 1. Overview & Ownership

- **Owner:** Platform & Data Engineering (`owner@example.org`).
- **Runtime Role:** `NETOPS_ENG_ROLE` (warehouse `NETOPS_WH_S`).
- **Source Schema:** `NETOPS_DB.TELEMETRY_STG` (exposed strictly via `SECURE VIEW`s named `V_OBS_EXPORT_*`).
- **Control, Watermark & Audit Schema:** `NETOPS_DB.OBSERVE_SYNC`
  - `OBS_SYNC_LIVE_ROUTE_CONFIG` — config table driving every published route (zero code change to onboard new tables).
  - `OBS_SYNC_LIVE_WATERMARK` — per-route last-published timestamp watermark (advances only after HTTP `2xx`).
  - `OBS_SYNC_LIVE_PUBLISH_LOG` — per-run audit log (`RUN_ID`, `ROUTE`, `STARTED_AT_UTC`, `ENDED_AT_UTC`, `WATERMARK_TS_UTC`, `ROW_COUNT`, `CHUNK_COUNT`, `RAW_BYTES`, `GZIP_BYTES`, `HTTP_STATUS`, `STATUS`, `ERROR_SUMMARY`, `ELAPSED_MS`).
  - `OBS_SYNC_PUBLISH_ALERT` — structured failure alert records.
- **Prerequisites Template:** [`db/observe_sync/live_sp/00_prereqs_template.sql`](../db/observe_sync/live_sp/00_prereqs_template.sql) creates `OBSERVE_OBS_SYNC_COLLECTOR_RULE`, `OBS_SYNC_OBSERVE_INGEST_TOKEN`, `QOE_OBSERVE_OBS_SYNC_EAI`, and `OPS_EMAIL_INT` with grants to `NETOPS_ENG_ROLE`. Before deploying, replace `<YOUR_OBSERVE_CUSTOMER_ID>`, `<OBSERVE_DATASTREAM_BEARER_TOKEN>`, and `ops-alerts@example.org`, then update `ALLOWED_COLLECTOR_URL`, `DEFAULT_ALERT_EMAIL`, and `VALID_EMAIL_RE` in `db/observe_sync/live_sp/01_create_sp_obs_sync_publish_live.sql` (plus `COLLECTOR_URL` / `ALERT_EMAIL` in `OBS_SYNC_LIVE_ROUTE_CONFIG` and the recipient in `03_create_alert_obs_sync_live_failure.sql`) to match your tenant and email domain.
- **Stored Procedure:** `NETOPS_DB.OBSERVE_SYNC.SP_OBS_SYNC_PUBLISH_LIVE(DRY_RUN BOOLEAN, MAX_TICKS_PER_ROUTE NUMBER, ROUTE_FILTER VARCHAR)`.
- **Scheduled Task:** `NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_5M` (`USING CRON 3-59/5 * * * * UTC`, `ALLOW_OVERLAPPING_EXECUTION = FALSE`).
- **Failure Alert:** `NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_FAILURE_ALERT` (`15 MINUTE` schedule via `OPS_EMAIL_INT`).

## 2. Egress Connectivity Path

```mermaid
flowchart LR
  SRC["Snowflake TELEMETRY_STG<br/>V_OBS_EXPORT_LIVE_* SECURE VIEWs"] --> SP["OBSERVE_SYNC.SP_OBS_SYNC_PUBLISH_LIVE<br/>(5m Task: OBS_SYNC_LIVE_PUBLISH_5M)"]
  CFG["OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG<br/>+ OBS_SYNC_LIVE_WATERMARK"] --> SP
  SEC["Snowflake Secret<br/>OBS_SYNC_OBSERVE_INGEST_TOKEN"] --> SP
  SP --> EAI["External Access Integration<br/>QOE_OBSERVE_OBS_SYNC_EAI<br/>Rule: OBSERVE_OBS_SYNC_COLLECTOR_RULE"]
  EAI -->|"HTTPS POST gzip NDJSON<br/>000000000000.collect.observeinc.com:443"| DS["Observe Datastream<br/>Snowflake_NetOps_Sync<br/>(ID: 41000106 / Dataset: 41000107)"]
  SP -->|"On failure: preserve watermark"| LOG["OBS_SYNC_LIVE_PUBLISH_LOG<br/>+ OBS_SYNC_PUBLISH_ALERT"]
  LOG --> ALERT["Snowflake ALERT (15m)<br/>OBS_SYNC_LIVE_PUBLISH_FAILURE_ALERT<br/>(OPS_EMAIL_INT)"]
```

- **Allowed Egress Host:** `000000000000.collect.observeinc.com:443` only (enforced by `NETOPS_DB.OBSERVE_SYNC.OBSERVE_OBS_SYNC_COLLECTOR_RULE` and validated in `SP_OBS_SYNC_PUBLISH_LIVE`).
- **Target Observe Destination:** Customer `000000000000`, datastream `Snowflake_NetOps_Sync` (Datastream ID `41000106`, Backing Dataset ID `41000107`, non-secret Token ID `ds000000000000000001`).
- **Credential Boundary:** The write-only Observe datastream bearer token is stored strictly in Snowflake Secret `NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_OBSERVE_INGEST_TOKEN` (owned by `NETOPS_ADMIN_ROLE`, `READ` granted to `NETOPS_ENG_ROLE`) and is never written to Git, Terraform state, logs, or return payloads.

## 3. Currently Configured Routes (8 Live QoE Dashboard & Model Tables)

| Route | Source `SECURE VIEW` | Source Table | Timestamp Column | Cadence |
| :--- | :--- | :--- | :--- | :--- |
| `live_frame` | `V_OBS_EXPORT_LIVE_FRAME` | `QOE_DASHBOARD_LIVE_FRAME` (`STATUS='PUBLISHED'`) | `source_window_end_utc` | 5m |
| `live_score` | `V_OBS_EXPORT_LIVE_SCORE` | `QOE_DASHBOARD_LIVE_SCORE` | `tick_end_utc` | 5m |
| `live_physical_metric` | `V_OBS_EXPORT_LIVE_PHYSICAL_METRIC` | `QOE_DASHBOARD_LIVE_PHYSICAL_METRIC` | `tick_end_utc` | 5m |
| `live_wireless_current` | `V_OBS_EXPORT_LIVE_WIRELESS_CURRENT` | `QOE_DASHBOARD_LIVE_WIRELESS_CURRENT` | `tick_end_utc` | 5m |
| `live_model_signal_5m` | `V_OBS_EXPORT_LIVE_MODEL_SIGNAL_5M` | `QOE_LIVE_MODEL_SIGNAL_5M` | `tick_end_utc` | 5m |
| `live_model_async_15m` | `V_OBS_EXPORT_LIVE_MODEL_ASYNC_15M` | `QOE_LIVE_MODEL_ASYNC_15M` | `tick_end_utc` | 15m |
| `live_entity` | `V_OBS_EXPORT_LIVE_ENTITY` | `QOE_DASHBOARD_LIVE_ENTITY` | `mapping_as_of_utc` | Snapshot |
| `live_mapping` | `V_OBS_EXPORT_LIVE_MAPPING` | `QOE_DASHBOARD_LIVE_MAPPING` | `mapping_as_of_utc` | Snapshot |

## 4. How to Onboard a New Table (Config Only — Zero Code Change)

1. **Create a `SECURE VIEW` in `NETOPS_DB.TELEMETRY_STG`** named `V_OBS_EXPORT_<NAME>` with lowercase quoted column aliases and a monotonic `TIMESTAMP_NTZ` watermark column:
   ```sql
   CREATE OR REPLACE SECURE VIEW NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_MY_NEW_TABLE COPY GRANTS AS
   SELECT
       TICK_END_UTC AS "tick_end_utc",
       ENTITY_ID AS "entity_id",
       METRIC_VALUE AS "metric_value"
   FROM NETOPS_DB.TELEMETRY_STG.MY_NEW_TABLE;
   ```
   *(Optional: grant `SELECT` on the view to `DATABASE ROLE NETOPS_DB.OBS_SYNC_PUBLISHER_DR` for least-privilege audits.)*
2. **Insert one row into `NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG`** (no stored procedure edit or redeployment required):
   ```sql
   INSERT INTO NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG
       (ROUTE, SOURCE_VIEW, SOURCE_TABLE, TS_COLUMN, KEY_COLUMNS, JSON_COLUMNS, ENABLED, OWNER, ALERT_EMAIL)
   SELECT
       'my_new_route',
       'NETOPS_DB.TELEMETRY_STG.V_OBS_EXPORT_MY_NEW_TABLE',
       'NETOPS_DB.TELEMETRY_STG.MY_NEW_TABLE',
       'tick_end_utc',
       PARSE_JSON('["tick_end_utc","entity_id"]'),
       PARSE_JSON('[]'),
       TRUE,
       'owner@example.org',
       'ops-alerts@example.org';
   ```
3. **Dry-run and verify the new route in isolation:**
   ```sql
   CALL NETOPS_DB.OBSERVE_SYNC.SP_OBS_SYNC_PUBLISH_LIVE(TRUE, 1, 'my_new_route');
   ```
4. **Publish live (or wait for the next 5-minute task run):**
   ```sql
   CALL NETOPS_DB.OBSERVE_SYNC.SP_OBS_SYNC_PUBLISH_LIVE(FALSE, 1, 'my_new_route');
   ```
   On its first live run, the connector starts at the **latest completed tick only** so historical backfills do not flood Observe.

## 5. Querying Events in Observe (`41000107`)

Observe's `/v1/http` collector places JSON body attributes under **`FIELDS`** (not `EXTRA`):

```opal
filter DATASTREAM_TOKEN_ID = "ds000000000000000001"
make_col
  route:string(FIELDS.route),
  event_ts:parse_isotime(string(FIELDS.event_ts_utc)),
  event_id:string(FIELDS.event_id)
statsby row_count:count(), unique_events:count_distinct(event_id), latest_ts:max(event_ts), group_by(route)
sort asc(route)
```

- **Idempotency & Deduplication:** Rerunning `SP_OBS_SYNC_PUBLISH_LIVE` for an already-published window is a no-op (`status: "idle"`) because `OBS_SYNC_LIVE_WATERMARK` advances only after HTTP `2xx`. Every event also carries a deterministic SHA-256 `FIELDS.event_id` and `FIELDS.payload_hash` so downstream Observe datasets can apply `dedup event_id, payload_hash`.

## 6. Monitoring, Failure Handling & Rollback

- **Audit logs:** Inspect `NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_LOG` for `STARTED_AT_UTC`, `ENDED_AT_UTC`, `WATERMARK_TS_UTC`, `ROW_COUNT`, `HTTP_STATUS`, `STATUS`, and `ERROR_SUMMARY`.
- **Failure behavior:** On any Snowflake error, HTTP `4xx`/`5xx`, or invalid token, `SP_OBS_SYNC_PUBLISH_LIVE` leaves `OBS_SYNC_LIVE_WATERMARK` **unchanged**, writes an error row to `OBS_SYNC_LIVE_PUBLISH_LOG`, inserts a record into `OBS_SYNC_PUBLISH_ALERT`, and invokes `SYSTEM$SEND_EMAIL('OPS_EMAIL_INT', ...)` (also checked every 15 minutes by `OBS_SYNC_LIVE_PUBLISH_FAILURE_ALERT`).
  - *Email prerequisite:* Recipient addresses used with `OPS_EMAIL_INT` must be verified once in Snowsight (**User Profile → Email → Verify Email**).
- **Disable a single route:** `UPDATE NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG SET ENABLED = FALSE WHERE ROUTE = '<route>';`
- **Pause the entire connector:** `ALTER TASK NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_PUBLISH_5M SUSPEND;`

See also: [`OBSERVE_SYNC_DEPLOYMENT.md`](./OBSERVE_SYNC_DEPLOYMENT.md) for the external Python runner deployment path and [`OBS_SYNC_QOE_ROUTES.md`](../infra/docs/OBS_SYNC_QOE_ROUTES.md) for QoE v2 route dataset schemas.
