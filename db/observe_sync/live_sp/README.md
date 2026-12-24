# Native In-Snowflake Live QoE Connector (Config-Driven)

Publishes all configured views from `NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG` directly to Observe datastream **`Snowflake_NetOps_Sync`** (`Datastream ID: 41000106`, `Backing Dataset ID: 41000107`, nonsecret Token ID `ds000000000000000001`).

Configure source views, cursors, and endpoints in `NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_LIVE_ROUTE_CONFIG` (see `V1.2.0__obs_sync_live_route_config_and_log_times.sql`).

## Customization Before Deployment
- Run `00_prereqs_template.sql` as `ACCOUNTADMIN` after replacing `<YOUR_OBSERVE_CUSTOMER_ID>`, `<OBSERVE_DATASTREAM_BEARER_TOKEN>`, and `ops-alerts@example.org`.
- Update `ALLOWED_COLLECTOR_URL`, `DEFAULT_ALERT_EMAIL`, and `VALID_EMAIL_RE` in `01_create_sp_obs_sync_publish_live.sql` (plus `COLLECTOR_URL` / `ALERT_EMAIL` in `OBS_SYNC_LIVE_ROUTE_CONFIG` and the recipient in `03_create_alert_obs_sync_live_failure.sql`) to match your Observe customer ID and email domain.

## Files
- `00_prereqs_template.sql`: Prerequisite template creating `OBSERVE_OBS_SYNC_COLLECTOR_RULE`, `OBS_SYNC_OBSERVE_INGEST_TOKEN`, `QOE_OBSERVE_OBS_SYNC_EAI`, and `OPS_EMAIL_INT` with required grants to `NETOPS_ENG_ROLE`.
- `01_create_sp_obs_sync_publish_live.sql`: Config-driven Python Stored Procedure (`SP_OBS_SYNC_PUBLISH_LIVE`) reading `OBS_SYNC_LIVE_ROUTE_CONFIG`, posting gzipped NDJSON via `QOE_OBSERVE_OBS_SYNC_EAI` + `OBS_SYNC_OBSERVE_INGEST_TOKEN`, recording `STARTED_AT_UTC`/`ENDED_AT_UTC` in `OBS_SYNC_LIVE_PUBLISH_LOG`, preserving watermarks on failure, and firing `OBS_SYNC_PUBLISH_ALERT` + `OPS_EMAIL_INT`.
- `02_create_task_obs_sync_live_publish_5m.sql`: 5-minute Snowflake Task (`OBS_SYNC_LIVE_PUBLISH_5M`, `USING CRON 3-59/5 * * * * UTC`, `ALLOW_OVERLAPPING_EXECUTION = FALSE`).
- `03_create_alert_obs_sync_live_failure.sql`: 15-minute native Snowflake `ALERT` (`OBS_SYNC_LIVE_PUBLISH_FAILURE_ALERT`) monitoring task and route failures via `OPS_EMAIL_INT`.

See [`docs/OBSERVE_SYNC_LIVE_CONNECTOR.md`](../../../docs/OBSERVE_SYNC_LIVE_CONNECTOR.md) for architecture, onboarding, and operations.
