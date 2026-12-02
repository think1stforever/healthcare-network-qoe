# SF2O Ledger Deployment & External Publisher

**Status: Zero-`ACCOUNTADMIN` / Zero-`USERADMIN` external-runner architecture (DEV).**

## Architecture

- **No Snowflake EAI, no Snowflake Network Rule, no Snowflake Secret, no Snowflake Tasks, no new Account Role.**
- The Observe write-only ingest bearer token lives **only** outside Snowflake (Azure Key Vault `kv-healthops-dev` or reviewer-protected GitHub Environment `snowflake-sf2o-send`).
- The external Python runner (`python -m observe_publish.runner`) connects via `snowflake-connector-python` with `paramstyle="qmark"`, `autocommit=True`, `session_parameters={"TIMEZONE": "UTC", "LOCK_TIMEOUT": 30, "STATEMENT_TIMEOUT_IN_SECONDS": 60}`, and immediately executes `USE SECONDARY ROLES NONE`.
- `observe_publish/contracts.py` remains the sole canonical envelope, `revision_digest`, `event_id`, and `payload_hash` authority.

## Files and ownership

- `db/migrations/V1.7.0__sf2o_config_and_allowlist.sql` and `db/migrations/R__SF2O_10_export_views.sql`: producer-owned control tables and four `SECURE VIEW ... COPY GRANTS` projections in `HEALTH_OPS_DB.STG_OBSERVE`.
- `db/sf2o/V1.0.0__sf2o_usage_and_chunk_ledger.sql`: `SF2O_ROUTE_USAGE`, `SF2O_CHUNK_LEDGER`, and `SF2O_PUBLISH_ALERT` in `HEALTH_OPS_DB.SF2O_SEND`, deployed via `.github/workflows/deploy_sf2o_send.yml` using `HEALTH_OPS_DB.SF2O_SEND.SF2O_SCHEMACHANGE_HISTORY`.
- `db/bootstrap/sf2o/01_admin_health_ops_setup.sql` through `04_read_only_grant_audit.sql`: executed using **only** `HEALTH_OPS_ADMIN_ROLE` and `HEALTH_OPS_ADMIN_ROLE` (zero `ACCOUNTADMIN`, zero `USERADMIN`, zero `SYSADMIN`), scoping grants through `DATABASE ROLE HEALTH_OPS_DB.SF2O_PUBLISHER_DR`.
- `.github/workflows/sf2o_publish_run.yml`: manual `workflow_dispatch` (defaults to `preflight_only: true`) for T4.2 smoke testing; for continuous 5-minute runs (T4.3+), run `python -m observe_publish.runner --loop-seconds 300` as a 1-replica AKS `Deployment` on `aks-healthops-prod` (avoiding Linkerd CronJob sidecar hangs).
