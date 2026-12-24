# Multi-Site Network QoE — Campus and Standalone Dashboard

The deployed Streamlit-in-Snowflake application is `NETOPS_DB.TELEMETRY_STG.QOE_EXEC_DASHBOARD`. Its main file is `streamlit_app.py` (with helper `live_data.py`, HTML shell `qoe_exec.html`, and `pyproject.toml`), and its stage root is `@NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/qoe_exec`. Owner role `NETOPS_ENG_ROLE` and warehouse `NETOPS_WH_S` are configured in `deploy_qoe_sis.sql`. This local source update does not upload files or modify the live app until you run `deploy_qoe_sis.sql`.

`qoe_exec.html` preserves the supplied campus/Standalone NOC dashboard layout, theme, gauges, timeline, heatmap, sidebar, filters, drawer, baseline/component/model sections, and FAQ. It contains one `__QOE_DATA_INCLUDE__` marker; no embedded reference dataset is shipped. `streamlit_app.py` calls `live_data.build_dashboard_data(session)` and injects its JSON response into the HTML.

## Live data behavior

- The Streamlit fragment queries the warehouse every 300 seconds while the app session is active. This UI refresh interval is not a data-freshness guarantee and does not change the ingestion schedule.
- The page shows source as-of, warehouse ingested-at, last UI fetch, mapping-as-of, source window, coverage summary, and backend-reported missing/stale reasons separately. Unknown metadata remains “not reported”; a five-minute UI poll does not create a stale threshold.
- `live.source_as_of_utc` is the published score-frame end; raw acquisition is separate under `live.coverage_summary.raw_ingestion` for exact route/scope/manifest/mode identities. Per-route frontier, latest completed-attempt bucket, attempt counts, out-of-order state, raw receipt/member verification status, and any supplied hole/backlog fields remain separate as returned. A complete attempt is not labeled receipt-proved unless the backend verifies member receipts; the UI does not gate current scores on older frontiers or infer a stale threshold/ETA.
- The current timeline, gauges, heatmap, and KPIs use only `scores.LIVE` when `live.current_score_period` is `LIVE`. There is no `INC` or `BAU` fallback. Until a current frame is published, the current view shows unavailable values rather than historical `QCALIB_V2` scores or demo values. (`QCALIB_V2` is the quantile-calibration table and scoring contract identifier; all scoring thresholds, weights, and caps are illustrative defaults — tune against your own historical baseline data.)
- A historical baseline is shown only when `live.baseline_period` explicitly selects `scores.BAU_REFERENCE`; the section is labeled historical. Historical values never feed live KPIs or freshness.
- The reference dial is 0–100. Numeric scores and threshold coloring are shown only when the backend reports `live.score_scale` as `0-100`; the UI does not convert other scales, compute scores, or supply threshold defaults. Missing values remain NULL/UNKNOWN, and partial coverage is not whole-entity assurance.
- Campus/Standalone type comes from the backend’s authoritative mapping. Unscored Campus/Standalone entities remain in the main entity list with NULL values; unassigned or unclassified physical/source mappings remain in a separate collapsed inventory. The UI does not infer a class from names, prefixes, FACILITY_MASTER rows, or missing labels. The dashboard does not present floors.
- **Optional Network Operations enrichment (`NETOPS_SNAP_*` / `V_NETOPS_*`):** When the companion views and snapshot tables from `apps/netops_console/sql/` are deployed and fresh (within 12 minutes of current time and the active QoE frame), `live_data.py` opportunistically enriches cache watermarks, timelines, and operational context from `NETOPS_SNAP_GENERATIONS`, `NETOPS_SNAP_SITE_TICK_5M`, `NETOPS_SNAP_SITE_ROLLUP_CURRENT`, `V_NETOPS_ADO_WORKITEMS_LIVE`, `V_NETOPS_SERVICENOW_CHANGES_WINDOW`, `V_NETOPS_SERVICENOW_INCIDENTS_14D`, and `V_NETOPS_CTS_DISMISSALS`. These reads are guarded by `try/except` and marked `optional: True`, so the dashboard continues serving core QoE frames cleanly when Network Operations objects are absent or stale.

## Validation

Run the focused UI tests in the repository environment:

```text
.venv/bin/python -m pytest tests/test_qoe_dashboard_ui.py tests/test_qoe_sis_app.py -q --no-cov
```

The local UI tests do not require Snowflake access. Live app queries require the Snowflake Streamlit runtime and its active session.

## Deployment (vNext Container Runtime)

`deploy_qoe_sis.sql` deploys `NETOPS_DB.TELEMETRY_STG.QOE_EXEC_DASHBOARD` on Snowflake vNext Container Runtime (`SYSTEM$ST_CONTAINER_RUNTIME_PY3_11`, `COMPUTE_POOL = SYSTEM_COMPUTE_POOL_CPU`, `QUERY_WAREHOUSE = NETOPS_WH_S`):

- Uploads `streamlit_app.py`, `live_data.py`, `qoe_exec.html`, and `pyproject.toml` (`pyproject.toml` to reuse pre-installed container base packages with zero wheel downgrades) to `@NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/qoe_exec` and live version stage `snow://streamlit/NETOPS_DB.TELEMETRY_STG.QOE_EXEC_DASHBOARD/versions/live/`.
- Uses non-destructive `CREATE STREAMLIT IF NOT EXISTS ... FROM '@NETOPS_DB.TELEMETRY_STG.QOE_APP_STAGE/qoe_exec'` syntax (never legacy `ROOT_LOCATION` and never tearing down the warm SPCS service) followed by `ALTER STREAMLIT ... ADD LIVE VERSION FROM LAST` and `GRANT USAGE ... TO ROLE NETOPS_READ_ROLE`.
- `streamlit_app.py` acquires a thread-safe Snowpark session via `st.connection('snowflake').session()` (falling back to `get_active_session()` outside SPCS containers), `live_data.py` executes independent warehouse queries concurrently via a bounded per-connection synchronous `DictCursor` worker pool, and payloads `>= 64 KiB` are gzip+base64 compressed losslessly (`window.QOE_DATA_GZ`) and inflated in the browser with `DecompressionStream('gzip')`.
