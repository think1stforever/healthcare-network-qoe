# Healthcare Network QoE & Observability Platform

End-to-end **Quality of Experience (QoE)** scoring, **Observe** Terraform Infrastructure-as-Code, **Snowflake** Live vNext feature/scoring pipelines, **ML anomaly detection** (`EWMA + CUSUM`, 3-state **HMM**, Student-t **BOCPD**), and **Streamlit in Snowflake (SiS)** executive visualization designed for multi-site healthcare systems (**Meridian Health System** reference architecture).

> [!NOTE]
> All tenant IDs, Observe dataset IDs (`41000001`–`41000099`), hospital/clinic site codes (`MHOSP1`, `MHCLIN2`, `WSMED01`, `HARMED1`, `MHCAMP1`, etc.), Snowflake namespaces (`HEALTH_OPS_DB.STG_OBSERVE`), warehouses (`HEALTH_OPS_WH_S` for 5-minute scoring/queries and `HEALTH_OPS_WH_M` for calibration/lifecycle), and credentials in this repository are **sanitized placeholder defaults** ready for plug-and-play deployment.

---

## Architecture

```
┌────────────────────────────────────────────────────────────────────────────┐
│ 1. Clinical Network & Endpoint Telemetry                                   │
│    • SD-WAN Edge/Link/Path Prometheus Metrics       (DS 41000001 / 41000002) │
│    • Wireless Campus & Hospital AP/Client Health   (DS 41000003)           │
│    • SD-WAN Vendor Link/Hub Scores                 (DS 41000004 / 41000005) │
│    • Microsoft Teams Call Records & ControlUp Scouts                       │
└───────────────────────────────┬────────────────────────────────────────────┘
                                │ Terraform-Managed OPAL Pipelines (infra/)
                                ▼
┌────────────────────────────────────────────────────────────────────────────┐
│ 2. Observe Platform (infra/prod & infra/modules)                           │
│    • Curated OPAL Datasets + Correlation Tags (site_code, controlup.*)     │
│    • RBAC Team Isolation + Service Accounts + Freshness Baselines          │
└───────────┬───────────────────────────────────────────────────▲────────────┘
            │ Read-Only Export API (/v1/meta/export/query)      │
            │ Snowflake External Access Integration             │ SF2O Publisher
            ▼                                                   │ (observe_publish)
┌───────────────────────────────────────────────────────────────┴────────────┐
│ 3. Snowflake Analytics & Scoring Engine (HEALTH_OPS_DB.STG_OBSERVE)        │
│    • Live vNext SQL + Snowpark Python Acquisition (db/qoe_live_vnext/)     │
│    • QRC3C Empirical Quantile Calibration (7-day rolling baseline)         │
│    • Connectivity-Gated Composite QoE Score (0–10; GOOD / FAIR / POOR)     │
│    • M1 EWMA+CUSUM Drift + M2 HMM State & Student-t BOCPD Changepoints     │
│    • Facility Topology Master (HEALTH_OPS_DB.TOPOLOGY.FACILITY_MASTER)     │
└───────────────────────────────┬────────────────────────────────────────────┘
                                │ Direct Snowpark Read
                                ▼
┌────────────────────────────────────────────────────────────────────────────┐
│ 4. Clinical IT Executive Dashboard (apps/qoe_sis/)                         │
│    • Interactive Streamlit in Snowflake + Embedded HTML/Canvas UI          │
│    • Hospital/Campus Rollups, Carrier Heatmaps, Hub Path Diagnostics       │
└────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Capabilities

1. **Deterministic & Auditable Ingestion (`observe_ingest/`, `notebooks/`)**
   - Fail-closed OPAL manifest verification (SHA-256 pinning on OPAL queries and site scope predicates).
   - Bounded cursor pagination, sub-window recursive splitting on row caps, native proof digests, and PII/secret redaction (`observe_ingest.redact`).
   - Built-in collector silence guard (`QOE_LIVE_FEAT_COLLECTOR_GUARD_5M`) distinguishing telemetry outages from healthy links.

2. **Empirical Healthcare QoE Scoring (`db/qoe_live_vnext/`, `db/migrations/`)**
   - **Three-Component Model:** Connectivity (20%–35%), Network Quality (35%–45%), and Wireless Health (30%–35%), normalized to a **0–10 QoE scale**.
   - **Connectivity Gate:** Sites with broken WAN connectivity never inflate their overall QoE score via local Wi-Fi alone.
   - **QRC3C Quantile Calibration:** Empirical 7-day rolling calibration across raw SNMP metrics (`vceLinkRx/TxLatencyGauge`, `vceLinkRx/TxJitterGauge`, `vceLinkRx/TxLostPktGauge`) and wireless health indicators (`client_health_pct`, `ap_device_health`).
   - **Entity & Campus Topology:** Supports Campus Home, Campus Satellite, Mobile Clinical Units, Standalone Clinics, and Regional Medical Centers via `HEALTH_OPS_DB.TOPOLOGY.FACILITY_MASTER`.

3. **Unsupervised ML Anomaly & Drift Detection (`db/qoe_live_vnext/03_sp_qoe_score_and_calib.sql`)**
   - **M1:** EWMA + two-sided CUSUM drift monitors across Edge Quality (`latency`/`jitter`/`loss`), Edge Heartbeat silence, and Wireless AP drops.
   - **M2:** 3-state Gaussian Hidden Markov Model (HMM) edge quality regime classifier and Bayesian Online Changepoint Detection (Student-t BOCPD).

4. **Bidirectional Snowflake -> Observe Publishing (`observe_publish/`, `db/sf2o/`)**
   - Least-privilege, external-runner publisher streaming scored QoE views (`V_SF2O_*`) to Observe HTTP ingest endpoints with chunk-level transactional ledgers (`SF2O_CHUNK_LEDGER`), byte/request rate budgets, and automatic bisection on 413/timeout.

5. **Modular Observe Terraform IaC (`infra/`)**
   - Reusable Terraform modules (`observe_custom_dataset`, `observe_datastream_freshness_baselines`, `observe_qoe_object_access`, `observe_rbac_team`, `observe_team_service_account`) and multi-domain configurations (`sdwan`, `sdwan_qoe`, `wireless`, `ms_teams`, `controlup`, `snowflake_publish`).

---

## Quickstart

### 1. Local Development & Verification

Requires **Python 3.10+** and [`uv`](https://docs.astral.sh/uv/) (plus Terraform `>= 1.9.0` for formatting checks):

```bash
cp .env.example .env

# Run Ruff lint checks
uv run --extra dev ruff check .

# Run full pytest suite with 80% coverage gate
uv run --extra dev pytest

# Check Terraform HCL formatting
terraform fmt -recursive -check infra
```

### 2. Deploy Observe Infrastructure (`infra/prod/`)

1. Configure Azure Key Vault / OIDC variables or copy `infra/prod/terraform.tfvars.example` to `infra/prod/terraform.tfvars`.
2. Set `observe_customer_id`, `controlup_prod_token_id`, and `ms_teams_prod_token_id` (non-secret `ds...` token IDs).
3. Run:

```bash
cd infra/prod
terraform init
terraform plan
terraform apply
```

### 3. Deploy Snowflake Live vNext & Seed Facility Topology (`db/qoe_live_vnext/`)

Follow the step-by-step instructions in [00_DEPLOY_GUIDE.md](db/qoe_live_vnext/00_DEPLOY_GUIDE.md):

1. Bootstrap External Access Integration & Secret via `db/bootstrap/observe_schema_bootstrap.sql`.
2. Deploy live feature tables (`db/ddl/qoe_live_features.sql`), then Live vNext DDL, `HEALTH_OPS_DB.TOPOLOGY.FACILITY_MASTER`, and `HEALTH_OPS_DB.STG_OBSERVE.QOE_PLATFORM_CONFIG` via `db/qoe_live_vnext/01_ddl_tables.sql`.
3. Update `QOE_PLATFORM_CONFIG` with your Observe Customer ID and dataset IDs, and seed sample hospital/clinic facilities in `FACILITY_MASTER`.
4. Deploy stored procedures (`02_sp_qoe_acq_5m.sql`, `03_sp_qoe_score_and_calib.sql`), run initial backfill/calibration on `HEALTH_OPS_WH_M`, and enable the 5-minute Task DAG (`04_tasks_dag.sql` using `HEALTH_OPS_WH_S` / `HEALTH_OPS_WH_M`) + daily lifecycle management (`05_lifecycle_and_baseline.sql`).

### 4. Deploy Executive Streamlit Dashboard (`apps/qoe_sis/`)

Run `apps/qoe_sis/deploy_qoe_sis.sql` in Snowflake (uploads `streamlit_app.py`, `live_data.py`, and `qoe_exec.html` to `@HEALTH_OPS_DB.STG_OBSERVE.QOE_APP_STAGE` and creates `QOE_EXEC_DASHBOARD`).

---

## Repository Layout

| Directory | Purpose |
|---|---|
| `observe_ingest/` | Deterministic OPAL route/feature manifests, paginated export client, Snowpark feature writers, redaction |
| `observe_publish/` | Snowflake -> Observe (SF2O) transactional publisher (`observe_publish.runner`), chunk ledger, contracts |
| `notebooks/` | Snowflake Notebook orchestrator (`observe_ingest.py`) & verified stage deployer (`deploy_notebook.py`) |
| `apps/qoe_sis/` | Streamlit in Snowflake executive QoE dashboard (`live_data.py`, `streamlit_app.py`, `qoe_exec.html`) |
| `db/qoe_live_vnext/` | Plug-and-play Live vNext DDL, runtime-configurable SPs, ML drift models, Task DAG, lifecycle SPs |
| `db/migrations/` | Schemachange DDL/SQL migrations (`V1.*`) & QoE v2 composable SQL components (`R__QOE_V2_*`) |
| `db/sf2o/`, `db/bootstrap/` | SF2O publisher ledger tables and zero-admin least-privilege grant scripts |
| `infra/modules/`, `infra/prod/` | Reusable Observe Terraform modules and multi-domain production IaC |
| `scripts/` | Pipeline SQL/audit verification CLI tools (`qoe_v2_sql_check.py`, `qoe_live_run.py`, etc.) |
| `docs/` | Architecture deep dive, Observe dataset catalog, SF2O deployment, and design decision records |
| `tests/` | Unit, SQL contract, OPAL, Terraform config, and SIS dashboard tests (`pytest` + coverage) |

---

## Deep Dive Documentation

- [Architecture & Scoring Deep Dive](docs/ARCHITECTURE_AND_SCORING.md)
- [Observe Dataset Catalog](docs/OBSERVE_DATASET_CATALOG.md)
- [QoE Live vNext Deployment Guide](db/qoe_live_vnext/00_DEPLOY_GUIDE.md)
- [Live Feature Ingestion](docs/LIVE_FEATURE_INGESTION.md)
- [Live Notebook Ingestion](docs/LIVE_NOTEBOOK_INGESTION.md)
- [QoE v2 Snowflake Design](docs/QOE_V2_SNOWFLAKE_DESIGN.md)
- [SF2O Deployment Guide](docs/SF2O_DEPLOYMENT.md)
- [SD-WAN Dynamic Threshold Decision](docs/SDWAN_DYNAMIC_THRESHOLD_DECISION.md)

## License

Released under the [MIT License](LICENSE).
