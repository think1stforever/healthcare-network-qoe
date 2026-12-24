# Snowflake-to-Observe Sync (`OBS_SYNC`) Deployment Guide — External Python Worker

This guide documents the external **Snowflake-to-Observe Sync (`OBS_SYNC`)** QoE v2 publisher (`observe_publish.runner`). It supersedes the earlier in-Snowflake stored-procedure/EAI draft so zero `ACCOUNTADMIN`, zero `USERADMIN`, and zero `SYSADMIN` grants are required.

## Fixed scope

- **Observe tenant**: `000000000000`, environment `dev`, datastream `Snowflake_QoE_Publish`.
- **Collector endpoint**: `https://000000000000.collect.observeinc.com/v1/http` (HTTPS egress from the external worker only; no Snowflake External Access Integration, network rule, or Snowflake-hosted Observe secret).
- **Snowflake source**: `NETOPS_DB.TELEMETRY_STG.{QOE_V2_SITE_QOE, QOE_V2_COMPONENT_SCORE, QOE_V2_EDGE_SCORE, QOE_V2_PATH_SCORE}` exposed strictly through four `SECURE VIEW`s (`V_OBS_EXPORT_*`).
- **Canonical route names**: `site_qoe`, `component_score`, `edge_score`, `path_score`.
- **Cadence**: five-minute ticks.

## Ownership & Privilege Boundary

```text
NETOPS_ADMIN_ROLE (database & managed-schema owner)
  ├─ NETOPS_DB.TELEMETRY_STG (producer/control schema)
  │    ├─ V_OBS_EXPORT_SITE_QOE / V_OBS_EXPORT_COMPONENT_SCORE
  │    ├─ V_OBS_EXPORT_EDGE_SCORE / V_OBS_EXPORT_PATH_SCORE
  │    └─ OBS_SYNC_ROUTE_CONFIG / OBS_SYNC_RUN_ALLOWLIST
  ├─ NETOPS_DB.OBSERVE_SYNC (managed ledger schema)
  │    ├─ OBS_SYNC_ROUTE_USAGE / OBS_SYNC_CHUNK_LEDGER / OBS_SYNC_PUBLISH_ALERT
  │    └─ OBS_SYNC_SCHEMACHANGE_HISTORY
  └─ DATABASE ROLE NETOPS_DB.OBS_SYNC_PUBLISHER_DR
       └─ Bound to an explicitly audited least-privilege runtime Account Role ({{OBS_SYNC_PUBLISHER_ROLE}}, e.g., HEALTH_OPS_TASK_ADMIN_ROLE; never NETOPS_ENG_ROLE)

External Python Worker (observe_publish.runner)
  ├─ Snowflake auth: PAT (local dev) or RSA key-pair (CI / AKS) with USE SECONDARY ROLES NONE & TIMEZONE=UTC
  └─ Observe auth: write-only datastream ingest token from Azure Key Vault / GitHub Environment (snowflake-obs_sync-send)
```

- The publisher database role receives **no** raw `SELECT` on any `QOE_V2_*` base table, **no** `QOE_V2_REPLAY_TICK` grant, **no** `DELETE` privilege, **no** `NETOPS_DB_PROD` access, and **no** access to the existing inbound `QOE_OBSERVE_EAI`.
- Current allowlist gating is applied in `observe_publish.sf_ledger` outside the `AT(TIMESTAMP => ?)` view read so historical score snapshots never hide approvals committed after `AS_OF_TIMESTAMP`.

## Deployment Order

See [`db/bootstrap/observe_sync/README.md`](../db/bootstrap/observe_sync/README.md), [`db/observe_sync/README.md`](../db/observe_sync/README.md), and [`infra/docs/OBS_SYNC_QOE_ROUTES.md`](../infra/docs/OBS_SYNC_QOE_ROUTES.md) for detailed references.

1. **Snowflake bootstrap (`NETOPS_ADMIN_ROLE`)**: Run `db/bootstrap/observe_sync/01_admin_health_ops_setup.sql` to create `NETOPS_DB.OBSERVE_SYNC` and `DATABASE ROLE NETOPS_DB.OBS_SYNC_PUBLISHER_DR`.
2. **Producer & ledger migrations**:
   - `db/migrations/V1.7.0__obs_sync_config_and_allowlist.sql` and `db/migrations/R__OBS_SYNC_10_export_views.sql` (`deploy_snowflake_schema.yml`).
   - `db/observe_sync/V1.0.0__obs_sync_usage_and_chunk_ledger.sql` via manual workflow `.github/workflows/deploy_obs_sync.yml` (isolated history table `NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_SCHEMACHANGE_HISTORY`).
3. **Post-object least-privilege grants**: Record pre-bootstrap `SHOW GRANTS TO ROLE {{OBS_SYNC_PUBLISHER_ROLE}}`, then run `db/bootstrap/observe_sync/02_post_object_grants_admin.sql` (`NETOPS_ADMIN_ROLE`, plus `NETOPS_ADMIN_ROLE` for warehouse `USAGE` if not already held). Verify with `04_read_only_grant_audit.sql`.
4. **Observe Terraform & external token provisioning**:
   - Deploy through the approved root Terraform workflow (`.github/workflows/terraform_observe_apply.yml`, targeting root `infra/prod/`, where `infra/prod/teams.tf` manages `module.snowflake_publish`) to create the `Snowflake_QoE_Publish` datastream while preserving shared remote state and freshness-baseline wiring. Do not run `terraform apply` directly inside the child module directory `infra/prod/teams/snowflake_publish/`.
   - Mint a write-only datastream ingest token in Observe and store it **externally only** (Azure Key Vault / GitHub Environment `snowflake-obs_sync-send` secret `OBS_SYNC_OBSERVE_INGEST_TOKEN_DEV`). Never store the Observe token inside Snowflake or Git.
   - Record only the nonsecret `ds...` token ID prefix in `obs_sync_observe_dev_token_id` and set `obs_sync_qoe_v2_routes_enabled = true` via root `infra/prod/` PR/apply to create the four DEV route datasets (`SDWAN/QoE/V2_{Site,Component,Edge,Path}_Score/Dev`).
5. **Preflight & run**:
   - Configure repository/environment variable `OBS_SYNC_PUBLISHER_ROLE` to the audited least-privilege runtime role bound to `NETOPS_DB.OBS_SYNC_PUBLISHER_DR` (`.github/workflows/obs_sync_publish_run.yml` fails closed if unset or set to an overprivileged role such as `NETOPS_ENG_ROLE`).
   - Run `.github/workflows/obs_sync_publish_run.yml` with `preflight_only: true` first (`python -m observe_publish.runner --preflight-only`), then `preflight_only: false` for a live send pass.

## Rollback

Use `db/bootstrap/observe_sync/03_rollback_admin.sql` to revoke `OBS_SYNC_PUBLISHER_DR` membership and its object grants; only revoke direct account-role database/warehouse `USAGE` grants if they were newly introduced by OBS_SYNC (verified against the pre-bootstrap `SHOW GRANTS` snapshot). Existing inbound Observe→Snowflake objects are never rollback targets.

## Local Validation

```bash
uv run --extra dev pytest -q -o addopts="" tests/test_obs_sync_*.py
```
