# SF2O Bootstrap & Zero-Admin Grants

This directory contains the least-privilege Snowflake bootstrap, post-object grant, rollback, and audit scripts for the **Snowflake → Observe QoE v2** external Python publisher (`observe_publish.runner`).

## Architecture & Privilege Model

- **Zero `ACCOUNTADMIN`, zero `USERADMIN`, zero `SYSADMIN`**: All database objects, database roles, and grants execute under existing project admin role (`HEALTH_OPS_ADMIN_ROLE` for `HEALTH_OPS_DB` and warehouse `HEALTH_OPS_WH_S` if needed).
- **Scoped Database Role**: `DATABASE ROLE HEALTH_OPS_DB.SF2O_PUBLISHER_DR` holds only the finite privileges required by `observe_publish.runner`:
  - `USAGE` on `HEALTH_OPS_DB.STG_OBSERVE` and `HEALTH_OPS_DB.SF2O_SEND`
  - `SELECT` on the four `SECURE VIEW` exports (`V_SF2O_SITE_QOE`, `V_SF2O_COMPONENT_SCORE`, `V_SF2O_EDGE_SCORE`, `V_SF2O_PATH_SCORE`) and the two control tables (`SF2O_ROUTE_CONFIG`, `SF2O_COLUMN_ALLOWLIST`)
  - `SELECT, INSERT, UPDATE` on the three ledger/alert tables in `HEALTH_OPS_DB.SF2O_SEND` (`SF2O_ROUTE_USAGE`, `SF2O_PUBLISH_LEDGER`, `SF2O_ALERT_STATE`)
- **No base-table grants, no wildcards, no EAI/Secret objects in Snowflake**: Observe HTTPS egress and bearer token handling happen in the external Python worker (`observe_publish.runner`), with the ingest token supplied from Azure Key Vault / GitHub Environment secrets (`SF2O_OBSERVE_INGEST_TOKEN_DEV`).

## Scripts

1. `01_admin_health_ops_setup.sql`: Creates `SCHEMA HEALTH_OPS_DB.SF2O_SEND WITH MANAGED ACCESS` and `DATABASE ROLE HEALTH_OPS_DB.SF2O_PUBLISHER_DR` as `HEALTH_OPS_ADMIN_ROLE`.
2. `02_post_object_grants_admin.sql`: Grants the finite `SELECT` and ledger DML privileges to `SF2O_PUBLISHER_DR` and binds it to an explicitly audited least-privilege runtime account role (`{{SF2O_PUBLISHER_ROLE}}`, e.g., `HEALTH_OPS_TASK_ADMIN_ROLE`; avoid overprivileged migration/inbound-EAI roles such as `HEALTH_OPS_ENG_ROLE`). Run after deploying `V1.7.0`, `R__SF2O_10_export_views.sql`, and `V1.0.0`.
3. `03_rollback_admin.sql`: Revokes `SF2O_PUBLISHER_DR` grants cleanly without touching any source tables or existing inbound Observe integrations.
4. `04_read_only_grant_audit.sql`: Read-only `SHOW GRANTS` verification for `SF2O_PUBLISHER_DR` and the `SF2O_SEND` / `STG_OBSERVE` objects.
5. `template-manifest.json`: Machine-readable contract of the fixed scope, object names, and finite grant lists validated by `tests/test_sf2o_sql_contracts.py`.
