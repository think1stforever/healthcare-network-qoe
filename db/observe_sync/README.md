# OBS_SYNC Ledger Deployment & External Publisher

**Status: Zero-`ACCOUNTADMIN` / Zero-`USERADMIN` external-runner architecture (DEV).**

## Architecture

- **No Snowflake EAI, no Snowflake Network Rule, no Snowflake Secret, no Snowflake Tasks, no new Account Role.**
- The Observe write-only ingest bearer token lives **only** outside Snowflake (Azure Key Vault `<KEY_VAULT_DEV>` or reviewer-protected GitHub Environment `snowflake-obs_sync-send`).
- The external Python runner (`python -m observe_publish.runner`) connects via `snowflake-connector-python` with `paramstyle="qmark"`, `autocommit=True`, `session_parameters={"TIMEZONE": "UTC", "LOCK_TIMEOUT": 30, "STATEMENT_TIMEOUT_IN_SECONDS": 60}`, and immediately executes `USE SECONDARY ROLES NONE`.
- `observe_publish/contracts.py` remains the sole canonical envelope, `revision_digest`, `event_id`, and `payload_hash` authority.

## Files and ownership

- `db/migrations/V1.7.0__obs_sync_config_and_allowlist.sql` and `db/migrations/R__OBS_SYNC_10_export_views.sql`: producer-owned control tables and four `SECURE VIEW ... COPY GRANTS` projections in `NETOPS_DB.TELEMETRY_STG`.
- `db/observe_sync/V1.0.0__obs_sync_usage_and_chunk_ledger.sql`: `OBS_SYNC_ROUTE_USAGE`, `OBS_SYNC_CHUNK_LEDGER`, and `OBS_SYNC_PUBLISH_ALERT` in `NETOPS_DB.OBSERVE_SYNC`, deployed via `.github/workflows/deploy_obs_sync.yml` using `NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_SCHEMACHANGE_HISTORY`.
- `db/bootstrap/observe_sync/01_admin_health_ops_setup.sql` through `04_read_only_grant_audit.sql`: executed using **only** `NETOPS_ADMIN_ROLE` (zero `ACCOUNTADMIN`, zero `USERADMIN`, zero `SYSADMIN`), scoping grants through `DATABASE ROLE NETOPS_DB.OBS_SYNC_PUBLISHER_DR`.
- `.github/workflows/obs_sync_publish_run.yml`: manual `workflow_dispatch` (defaults to `preflight_only: true`) for T4.2 smoke testing; for continuous 5-minute runs (T4.3+), run `python -m observe_publish.runner --loop-seconds 300` as a 1-replica AKS `Deployment` on `aks-healthops-prod` (avoiding Linkerd CronJob sidecar hangs).

## Optional Native In-Snowflake Live Connector (`live_sp/`)

- `db/migrations/R__OBS_SYNC_20_live_export_views.sql`: eight live `SECURE VIEW ... COPY GRANTS` projections (`V_OBS_EXPORT_LIVE_*`) in `NETOPS_DB.TELEMETRY_STG`.
- `db/observe_sync/V1.1.0__obs_sync_live_watermark_and_log.sql` and `V1.2.0__obs_sync_live_route_config_and_log_times.sql`: watermark, publish log, and config-driven route metadata tables (`OBS_SYNC_LIVE_WATERMARK`, `OBS_SYNC_LIVE_PUBLISH_LOG`, `OBS_SYNC_LIVE_ROUTE_CONFIG`).
- `db/observe_sync/live_sp/`: config-driven in-Snowflake publisher (`SP_OBS_SYNC_PUBLISH_LIVE`), 5-minute task (`OBS_SYNC_LIVE_PUBLISH_5M`), and 15-minute failure alert (`OBS_SYNC_LIVE_PUBLISH_FAILURE_ALERT`) — see [`live_sp/README.md`](live_sp/README.md).
