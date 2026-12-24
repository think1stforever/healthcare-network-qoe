# Snowflake ingest (QoE Observe -> Snowflake)

Versioned Snowflake DDL for the QoE Observe -> Snowflake ingest pipeline. Deployed with
[schemachange](https://github.com/Snowflake-Labs/schemachange) via
`.github/workflows/deploy_snowflake_schema.yml`, mirroring the proven
enterprise schemachange deploy pattern.

## Layout

```
db/
├── schemachange-config.yml          schemachange config (root-folder: migrations)
├── requirements.txt                 schemachange pin
├── migrations/
│   ├── V1.0.0__observe_ingest_schema_and_tables.sql   OBSERVE_RAW_LANDING + OBSERVE_INGEST_RUN
│   ├── V1.1.0__qoe_v1_target_tables_and_raw_landing_contract.sql   typed targets + corrected landing
│   └── V1.2.0__immutable_landing_context_and_projections.sql   scope/context lineage + typed projection fixes
├── environments/dev/_trigger        bump timestamp to force a dev plan+apply
└── bootstrap/observe_schema_bootstrap.sql   ADMIN one-time: schema + grants + Observe egress (NOT run by schemachange)
```

## Target and identity

- **Account:** `orgname-accountname`, warehouse `NETOPS_WH_S`.
- **Database / schema:** `NETOPS_DB.TELEMETRY_STG` (STG_* bronze-ingest convention).
- **DDL identity:** the existing service account `svc-snowflake-ddl@example.org`
  + its RSA key (key vault `<KEY_VAULT_DEV>`, `SNOWFLAKE-DDL-PKEY`), added to this repo
  as GitHub secrets `SNOWFLAKE_DDL_USERNAME_NONPROD` / `SNOWFLAKE_DDL_PKEY_NONPROD`.
  No new QoE service account is provisioned.
- **Deploy role:** repo variable `OBSERVE_DDL_ROLE` (default reuse `NETOPS_ENG_ROLE`);
  schemachange connects with this role, which also owns and read/writes the tables it
  creates. Setting this variable also activates the CI (both jobs are guarded on it).

## Division of labor

- **schemachange (this repo):** landing/run tables, V1.1.0 typed/reference targets, the corrected raw-landing contract, and V1.2.0 scope/context lineage. `NETOPS_DB` is
  managed-access and admin-owned, so a functional role cannot create the schema or
  issue grants -- those are handled once by an admin.
- **Admin, one-time (`bootstrap/observe_schema_bootstrap.sql`):** creates the
  `TELEMETRY_STG` schema, grants `USAGE`+`CREATE TABLE` to the deploy role, grants that
  role to the service account (Part A), and stands up the Observe external access
  integration + network rule + secret (Part B). No ServiceNow request is needed.

## Local dry-run

```
pip install -r db/requirements.txt
cd db
export SNOWFLAKE_PRIVATE_KEY_PATH=/path/to/key.pem
schemachange deploy --config-folder . \
  --snowflake-account orgname-accountname \
  --snowflake-user <ddl-user> \
  --snowflake-database NETOPS_DB --snowflake-schema TELEMETRY_STG \
  --snowflake-warehouse NETOPS_WH_S --snowflake-role NETOPS_ENG_ROLE \
  --vars '{"database":"NETOPS_DB","schema":"TELEMETRY_STG"}' \
  --dry-run --verbose
```


## One-time admin bootstrap

`bootstrap/observe_schema_bootstrap.sql` is run once by a Snowflake admin, in order,
and is **not** executed by schemachange. Roles used: `NETOPS_ADMIN_ROLE` (schema),
`HEALTH_OPS_USERADMIN_ROLE` (grant the deploy role to the service account), and `ACCOUNTADMIN`
(egress objects).

- **Part A -- schema + deploy access:** create `TELEMETRY_STG` (managed access), grant
  `USAGE`+`CREATE TABLE` to `NETOPS_ENG_ROLE`, and grant that role to the service
  account `svc-snowflake-ddl@example.org`. No new QoE role or account is created.
- **Part B -- Observe egress:** create the network rule, secret, and external access
  integration `QOE_OBSERVE_EAI`, then grant `USAGE` on the integration and secret
  to the deploy role. The secret value is the Observe bearer token from Key Vault
  (`<KEY_VAULT_PROD>` / `observe-api-token`) -- do not commit it.

Re-run: the Part B `CREATE` statements error if the objects already exist; drop them
first or switch to `CREATE OR REPLACE` deliberately.

Least-privilege option: if the notebook runs as a different runtime role, also grant
that role `USAGE` on the schema, `SELECT, INSERT, UPDATE` on future tables in the
schema, and `USAGE` on the integration and secret.

## DEV migration deployment

V1.1.0 and V1.2.0 target `NETOPS_DB.TELEMETRY_STG` (applied via CI on push to `main`). V1.1.0 converts only the exact 1970 event-time sentinel to `NULL` with `legacy_unknown`; it does not delete landing rows. V1.2.0 backfills context fields from the first-seen run and adds the scope/context lineage required for retry-safe projections.

The existing workflow dry-runs on pull requests and applies pending migration files on push to `main` after a successful plan. Do not rerun bootstrap or change grants/egress objects when deploying incremental migrations. `OBSERVE_INGEST_QOE` is registered with the reviewed source and package; route-specific raw-data approval and the live E2E remain separate gates. See [00_DEPLOY_GUIDE.md](./qoe_live_vnext/00_DEPLOY_GUIDE.md) and [LIVE_FEATURE_INGESTION.md](../docs/LIVE_FEATURE_INGESTION.md).

## QoE v2 SQL dev loop

Dispatch `.github/workflows/qoe_v2_sql_check.yml` from the default branch and set `source_ref` to a worker branch or full commit SHA. The workflow checks out that ref's `R__QOE_V2_*.sql` files and optional `db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql` files; the workflow and Python helper always come from the default branch. Use an isolated lowercase suffix. The helper rewrites `QOE_V2_` objects into that suffix's `QOE_V2_T_<suffix>_` namespace, executes source `CREATE OR REPLACE` and `CREATE TABLE IF NOT EXISTS` statements as collision-safe `CREATE`, and runs fixture scripts after repeatable scripts. Fixture tables and test procedures use `QOE_V2_FX_` and `QOE_V2_TEST_` names. Writes or calls are allowed only to objects created by selected scripts. Reads are limited to Core Scope or selected scratch tables, plus `IDENTIFIER(:var)` as a bound `FROM`/`JOIN` read source and a short allowlist of table functions. Literal `PHYSICAL_TABLE` bindings are checked against the SELECT allowlist or this run's scratch tables. It uses the existing DEV service credentials and publishes a redacted summary of table counts, procedure return value, timings, and source SHA. On Snowflake errors it also records the exception class, errno, SQLSTATE, and the failing statement index/kind; it never records error text or a query ID. Cleanup defaults to on and drops only confirmed-created objects. If cleanup is disabled or fails, the artifact preserves the exact cleanup manifest for review or retry.

Keep repeatable scripts safe for every main-branch deploy: they may recreate definitions only for disposable QoE v2 objects, never objects whose rows must preserve history. Core Scope objects are read-only inputs and may appear only in `SELECT` statements. Do not use this check to apply versioned migrations or to test local Snowflake credentials.
