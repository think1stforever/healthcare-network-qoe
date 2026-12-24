# OBS_SYNC Bootstrap & Zero-Admin Grants

This directory contains the least-privilege Snowflake bootstrap, post-object grant, rollback, and audit scripts for the **Snowflake → Observe QoE v2** external Python publisher (`observe_publish.runner`).

## Architecture & Privilege Model

- **Zero `ACCOUNTADMIN`, zero `USERADMIN`, zero `SYSADMIN`**: All database objects, database roles, and grants execute under existing project admin role (`NETOPS_ADMIN_ROLE` for `NETOPS_DB` and warehouse `NETOPS_WH_S` if needed).
- **Scoped Database Role**: `DATABASE ROLE NETOPS_DB.OBS_SYNC_PUBLISHER_DR` holds only the finite privileges required by `observe_publish.runner`:
  - `USAGE` on `NETOPS_DB.TELEMETRY_STG` and `NETOPS_DB.OBSERVE_SYNC`
  - `SELECT` on the four `SECURE VIEW` exports (`V_OBS_EXPORT_SITE_QOE`, `V_OBS_EXPORT_COMPONENT_SCORE`, `V_OBS_EXPORT_EDGE_SCORE`, `V_OBS_EXPORT_PATH_SCORE`) and the two control tables (`OBS_SYNC_ROUTE_CONFIG`, `OBS_SYNC_COLUMN_ALLOWLIST`)
  - `SELECT, INSERT, UPDATE` on the three ledger/alert tables in `NETOPS_DB.OBSERVE_SYNC` (`OBS_SYNC_ROUTE_USAGE`, `OBS_SYNC_PUBLISH_LEDGER`, `OBS_SYNC_ALERT_STATE`)
- **No base-table grants, no wildcards, no EAI/Secret objects in Snowflake**: Observe HTTPS egress and bearer token handling happen in the external Python worker (`observe_publish.runner`), with the ingest token supplied from Azure Key Vault / GitHub Environment secrets (`OBS_SYNC_OBSERVE_INGEST_TOKEN_DEV`).

## Scripts

1. `01_admin_health_ops_setup.sql`: Creates `SCHEMA NETOPS_DB.OBSERVE_SYNC WITH MANAGED ACCESS` and `DATABASE ROLE NETOPS_DB.OBS_SYNC_PUBLISHER_DR` as `NETOPS_ADMIN_ROLE`.
2. `02_post_object_grants_admin.sql`: Grants the finite `SELECT` and ledger DML privileges to `OBS_SYNC_PUBLISHER_DR` and binds it to an explicitly audited least-privilege runtime account role (`{{OBS_SYNC_PUBLISHER_ROLE}}`, e.g., `HEALTH_OPS_TASK_ADMIN_ROLE`; avoid overprivileged migration/inbound-EAI roles such as `NETOPS_ENG_ROLE`). Run after deploying `V1.7.0`, `R__OBS_SYNC_10_export_views.sql`, and `V1.0.0`.
3. `03_rollback_admin.sql`: Revokes `OBS_SYNC_PUBLISHER_DR` grants cleanly without touching any source tables or existing inbound Observe integrations.
4. `04_read_only_grant_audit.sql`: Read-only `SHOW GRANTS` verification for `OBS_SYNC_PUBLISHER_DR` and the `OBSERVE_SYNC` / `TELEMETRY_STG` objects.
5. `template-manifest.json`: Machine-readable contract of the fixed scope, object names, and finite grant lists validated by `tests/test_obs_sync_sql_contracts.py`.
