# Architecture & Scoring Methodology

This document details the end-to-end **Meridian Health System** Clinical Network Quality of Experience (QoE) architecture, data contracts, QRC3C quantile calibration, ML drift detectors (`M1`/`M2`), and Snowflake Live vNext pipeline.

## 1. Platform Objectives & Design Principles

Clinical workflows across hospitals (`MEHOSP1`, `MEMED01`), outpatient clinics (`MECLIN1`, `MECLIN2`), and regional campuses (`MECAMP1`) rely continuously on EHR sessions, VDI/Citrix thin clients, telehealth video, and wireless workstations-on-wheels (WOWs). Traditional device-up/down SNMP alerts fail to distinguish partial circuit brownouts from benign standby interfaces or collector dropouts.

Our platform solves this using five architectural principles:

1. **Collector Guard First (`QOE_LIVE_FEAT_COLLECTOR_GUARD_5M`)**: Measure Prometheus/Wireless ingestion health continuously over a trailing 24-hour active reporter baseline so collector brownouts cannot masquerade as hospital outages.
2. **Standby Circuit Exclusion**: Backup LTE/standby SD-WAN links reporting `vceLinkState = 'standby'` are explicitly excluded from the connectivity denominator so standby failsafe links do not pull down healthy facilities.
3. **Connectivity-Gated Composite QoE (0–10 scale)**: When WAN connectivity fails (`CONNECTIVITY_SCORE IS NULL` or gated), local Wi-Fi health is still computed and displayed independently, but composite `QOE_SCORE` is gated (`NULL`, status `PARTIAL`/`UNSCORED`) to avoid false green scores during WAN blackouts.
4. **Empirical QRC3C Quantile Calibration**: Link latency, jitter, packet loss deltas, and wireless health metrics are scored against 7-day fleet empirical quantiles rather than arbitrary static vendor thresholds.
5. **Dual Telemetry Modes**: Supports both **Snowflake Live vNext** continuous 5-minute materialized views/SPs (`db/qoe_live_vnext/`) and **QoE v2 Deterministic Replay** (`db/migrations/R__QOE_V2_*`) for reproducible incident post-mortems.

---

## 2. Telemetry Sources & Observe Dataset Bindings

Runtime bindings are configured dynamically in `HEALTH_OPS_DB.STG_OBSERVE.QOE_PLATFORM_CONFIG`:

| Config Key | Default Synthetic ID | Observe Dataset | Purpose |
|---|---|---|---|
| `OBSERVE_CUSTOMER_ID` | `000000000000` | Tenant Host | Target Observe tenant (`https://<id>.observeinc.com`) |
| `DS_SDWAN_PROMETHEUS` | `41000001` | `SDWAN/Prometheus Metrics` | Raw `vceLink*` and `vcePath*` counters/gauges |
| `DS_SDWAN_EDGES` | `41000002` | `SDWAN/SDWAN Edge Devices` | Logical edge ID, hostname, state, VCO link inventory |
| `DS_WIRELESS_HEALTH` | `41000003` | `Wireless/site_health_5m_curated` | AP counts, client counts, RF/wireless health percentages |
| `DS_VELO_LINK_SCORE` | `41000004` | `SDWAN/QoE/VeloLinkScore` | Optional vendor-side per-link QoE indicators |
| `DS_VELO_PATH_SCORE` | `41000005` | `SDWAN/QoE/VeloPathScore` | Optional vendor hub cluster path QoE telemetry |

---

## 3. Data Pipeline Stages (`db/qoe_live_vnext/`)

### Stage A — Acquisition (`SP_QOE_REFRESH_EDGE_DIM` & `SP_QOE_ACQ_5M`)

1. **Edge Dimension (`SP_QOE_REFRESH_EDGE_DIM`)**: Hourly query of dataset `41000002` extracts active production SD-WAN edges, excludes lab/staging prefixes (`STAGED-`, `LAB-`), normalizes enterprise-default `siteCode` values (`ENTERPRISE_SITE_DEFAULT`, default `'Enterprise'`) to `NULL`, and extracts facility `SITE_CODE` prefixes from edge hostnames.
2. **Parallel 5-Minute Pulls (`SP_QOE_ACQ_5M`)**: Concurrently pulls 5-minute sliding windows via Observe's export API through Snowflake External Access Integration (`QOE_OBSERVE_EAI`):
   - **Raw Link Telemetry (`QOE_LIVE_RAW_LINK_7M`)**: Exact Prometheus points with a trailing lookback buffer to enable precise `LAG()` differencing on cumulative packet-loss counters (`900s` max gap guard, clamped at `>= 0` on counter resets).
   - **Edge Quality (`QOE_LIVE_FEAT_SDWAN_EDGE_QUALITY_5M`)**: Directional RX/TX latency, jitter, and lost packet sums per edge.
   - **Edge Heartbeat (`QOE_LIVE_FEAT_SDWAN_EDGE_HEARTBEAT_5M`)**: Poll freshness (`age_s`) and success counts.
   - **Wireless (`QOE_LIVE_RAW_WIRELESS_1H`)**: Site-level AP/client metrics with trailing 60-minute repair lookback.
   - **Collector Guard (`QOE_LIVE_FEAT_COLLECTOR_GUARD_5M`)**: Active reporter shares across SD-WAN and Wireless fleets.

### Stage B — Feature Materialization & Facility Mapping (`SP_QOE_MATERIALIZE_FEATURES` / `SP_QOE_SCORE_HOT_5M`)

1. Maps edges and wireless sites to authoritative clinical facilities in `HEALTH_OPS_DB.TOPOLOGY.FACILITY_MASTER` (supporting `Campus Home`, `Campus Satellite`, `Campus Mobile`, `Business Partner`, `Standalone`, and previous-site-code aliases).
2. Computes exact SQL `PERCENTILE_CONT(0.50)` and `PERCENTILE_CONT(0.95)` across link latency, jitter, and loss increase in `QOE_LIVE_FEAT_SDWAN_LINK_5M`.

### Stage C — QRC3C Empirical Calibration (`SP_QOE_FIT_VNEXT_CALIBRATION`)

Fits smooth monotonic score curves (0–10) from 7-day rolling fleet distributions (`QRC3C_VNEXT_COMPONENT_DIST`, `QRC3C_VNEXT_PHYSICAL_BAU_SUPPORT`, `QRC3C_VNEXT_WIRELESS_BAU_AP`, `QRC3C_VNEXT_BANDS`):
- **Good band**: Composite QoE `>= GOOD_MIN`
- **Fair band**: `POOR_BELOW <= QoE < GOOD_MIN`
- **Poor band**: `QoE < POOR_BELOW`

### Stage D — Component Rollup & Connectivity Gate

Each facility's component scores roll up by configured clinical site profile:
1. **Connectivity Score**: Weighted availability & heartbeat health across non-standby circuits.
2. **Network Quality Score**: Weighted percentile scores of WAN link latency, jitter, and packet loss.
3. **Wireless Score**: Weighted AP device availability and wireless client health percentage.
4. **Connectivity Gate**: If `CONNECTIVITY_SCORE IS NULL` (e.g., all WAN links down or unmeasured), `QOE_SCORE` is held `NULL` (`SCORE_STATUS = 'PARTIAL'` / `SCORE_PARTIAL = TRUE`) with reason `CONNECTIVITY_MISSING_QOE_GATED`, while `WIRELESS_SCORE` remains independently visible for campus troubleshooting.

### Stage E — Statistical & ML Drift Detection (`SP_QOE_MODELS_ASYNC_15M` & Hot Signals)

Signals populate `QOE_LIVE_MODEL_SIGNAL_5M` and feed real-time triage in the Streamlit dashboard:
- **M1 (Drift / Degradation Monitors)**: Two-sided EWMA + CUSUM detectors on per-edge latency/loss residuals, edge heartbeat age spikes, and facility wireless AP drops.
- **M2 (Regime & Changepoint Models)**: 3-state Gaussian HMM over multi-metric edge state transitions and online Student-t Bayesian Changepoint Detection (BOCPD) to catch subtle brownouts before hard threshold breaches.

### Stage F — Lifecycle Retention & Baseline Refresh (`05_lifecycle_and_baseline.sql`)

Three-tier Snowflake retention prevents unbounded warehouse growth:
- **Hot (7–14 days)**: Raw 5-minute gauges (`QOE_LIVE_RAW_*`) and frame details.
- **Warm (30–90 days)**: 5-minute feature projections (`QOE_LIVE_FEAT_*`) and entity scores.
- **Cold / Archive**: Daily summary rollups and QRC3C calibration snapshots.

---

## 4. Bidirectional Snowflake -> Observe (SF2O) Delivery

When pushing scored QoE outputs back into Observe dashboards (`infra/prod/teams/sdwan_qoe/datasets_qoe_v2_sf2o.dev.tf`), `observe_publish/runner.py` reads the four `SECURE VIEW ... COPY GRANTS` exports (`V_SF2O_SITE_QOE`, `V_SF2O_COMPONENT_SCORE`, `V_SF2O_EDGE_SCORE`, `V_SF2O_PATH_SCORE`) gated by `SF2O_ROUTE_CONFIG` and `SF2O_RUN_ALLOWLIST`, and streams gzip-compressed NDJSON chunks tracked in `SF2O_SEND.SF2O_CHUNK_LEDGER` with strict budget leases and idempotency keys.
