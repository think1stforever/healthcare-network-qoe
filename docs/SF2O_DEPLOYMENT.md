# SF2O Deployment Guide — External Python Worker

This guide documents the **Snowflake → Observe QoE v2** publisher (`observe_publish.runner`). It supersedes the earlier in-Snowflake stored-procedure/EAI draft so zero `ACCOUNTADMIN`, zero `USERADMIN`, and zero `SYSADMIN` grants are required.

## Fixed scope

- **Observe tenant**: `000000000000`, environment `dev`, datastream `Snowflake_QoE_Publish`.
- **Collector endpoint**: `https://000000000000.collect.observeinc.com/v1/http` (HTTPS egress from the external worker only; no Snowflake External Access Integration, network rule, or Snowflake-hosted Observe secret).
- **Snowflake source**: `HEALTH_OPS_DB.STG_OBSERVE.{QOE_V2_SITE_QOE, QOE_V2_COMPONENT_SCORE, QOE_V2_EDGE_SCORE, QOE_V2_PATH_SCORE}` exposed strictly through four `SECURE VIEW`s (`V_SF2O_*`).
- **Canonical route names**: `site_qoe`, `component_score`, `edge_score`, `path_score`.
- **Cadence**: five-minute ticks.

## Ownership & Privilege Boundary

```text
HEALTH_OPS_ADMIN_ROLE (database & managed-schema owner)
  ├─ HEALTH_OPS_DB.STG_OBSERVE (producer/control schema)
  │    ├─ V_SF2O_SITE_QOE / V_SF2O_COMPONENT_SCORE
  │    ├─ V_SF2O_EDGE_SCORE / V_SF2O_PATH_SCORE
  │    └─ SF2O_ROUTE_CONFIG / SF2O_RUN_ALLOWLIST
  ├─ HEALTH_OPS_DB.SF2O_SEND (managed ledger schema)
  │    ├─ SF2O_ROUTE_USAGE / SF2O_CHUNK_LEDGER / SF2O_PUBLISH_ALERT
  │    └─ SF2O_SCHEMACHANGE_HISTORY
  └─ DATABASE ROLE HEALTH_OPS_DB.SF2O_PUBLISHER_DR
       └─ Bound to an explicitly audited least-privilege runtime Account Role ({{SF2O_PUBLISHER_ROLE}}, e.g., HEALTH_OPS_TASK_ADMIN_ROLE; never HEALTH_OPS_ENG_ROLE)

External Python Worker (observe_publish.runner)
  ├─ Snowflake auth: PAT (local dev) or RSA key-pair (CI / AKS) with USE SECONDARY ROLES NONE & TIMEZONE=UTC
  └─ Observe auth: write-only datastream ingest token from Azure Key Vault / GitHub Environment (snowflake-sf2o-send)
```

- The publisher database role receives **no** raw `SELECT` on any `QOE_V2_*` base table, **no** `QOE_V2_REPLAY_TICK` grant, **no** `DELETE` privilege, **no** `HEALTH_OPS_DB_PROD` access, and **no** access to the existing inbound `QOE_OBSERVE_EAI`.
- Current allowlist gating is applied in `observe_publish.sf_ledger` outside the `AT(TIMESTAMP => ?)` view read so historical score snapshots never hide approvals committed after `AS_OF_TIMESTAMP`.

## Deployment Order

See [`db/bootstrap/sf2o/README.md`](../db/bootstrap/sf2o/README.md), [`db/sf2o/README.md`](../db/sf2o/README.md), and [`infra/docs/SF2O_QOE_V2_ROUTES.md`](../infra/docs/SF2O_QOE_V2_ROUTES.md) for detailed references.

1. **Snowflake bootstrap (`HEALTH_OPS_ADMIN_ROLE`)**: Run `db/bootstrap/sf2o/01_admin_health_ops_setup.sql` to create `HEALTH_OPS_DB.SF2O_SEND` and `DATABASE ROLE HEALTH_OPS_DB.SF2O_PUBLISHER_DR`.
2. **Producer & ledger migrations**:
   - `db/migrations/V1.7.0__sf2o_config_and_allowlist.sql` and `db/migrations/R__SF2O_10_export_views.sql` (`deploy_snowflake_schema.yml`).
   - `db/sf2o/V1.0.0__sf2o_usage_and_chunk_ledger.sql` via manual workflow `.github/workflows/deploy_sf2o_send.yml` (isolated history table `HEALTH_OPS_DB.SF2O_SEND.SF2O_SCHEMACHANGE_HISTORY`).
3. **Post-object least-privilege grants**: Record pre-bootstrap `SHOW GRANTS TO ROLE {{SF2O_PUBLISHER_ROLE}}`, then run `db/bootstrap/sf2o/02_post_object_grants_admin.sql` (`HEALTH_OPS_ADMIN_ROLE`, plus `HEALTH_OPS_ADMIN_ROLE` for warehouse `USAGE` if not already held). Verify with `04_read_only_grant_audit.sql`.
4. **Observe Terraform & external token provisioning**:
   - Deploy through the approved root Terraform workflow (`.github/workflows/terraform_observe_apply.yml`, targeting root `infra/prod/`, where `infra/prod/teams.tf` manages `module.snowflake_publish`) to create the `Snowflake_QoE_Publish` datastream while preserving shared remote state and freshness-baseline wiring. Do not run `terraform apply` directly inside the child module directory `infra/prod/teams/snowflake_publish/`.
   - Mint a write-only datastream ingest token in Observe and store it **externally only** (Azure Key Vault / GitHub Environment `snowflake-sf2o-send` secret `SF2O_OBSERVE_INGEST_TOKEN_DEV`). Never store the Observe token inside Snowflake or Git.
   - Record only the nonsecret `ds...` token ID prefix in `sf2o_observe_dev_token_id` and set `sf2o_qoe_v2_routes_enabled = true` via root `infra/prod/` PR/apply to create the four DEV route datasets (`SDWAN/QoE/V2_{Site,Component,Edge,Path}_Score/Dev`).
5. **Preflight & run**:
   - Configure repository/environment variable `SF2O_PUBLISHER_ROLE` to the audited least-privilege runtime role bound to `HEALTH_OPS_DB.SF2O_PUBLISHER_DR` (`.github/workflows/sf2o_publish_run.yml` fails closed if unset or set to an overprivileged role such as `HEALTH_OPS_ENG_ROLE`).
   - Run `.github/workflows/sf2o_publish_run.yml` with `preflight_only: true` first (`python -m observe_publish.runner --preflight-only`), then `preflight_only: false` for a live send pass.

## Rollback

Use `db/bootstrap/sf2o/03_rollback_admin.sql` to revoke `SF2O_PUBLISHER_DR` membership and its object grants; only revoke direct account-role database/warehouse `USAGE` grants if they were newly introduced by SF2O (verified against the pre-bootstrap `SHOW GRANTS` snapshot). Existing inbound Observe→Snowflake objects are never rollback targets.

## Local Validation

```bash
uv run --extra dev pytest -q -o addopts="" tests/test_sf2o_*.py
```
