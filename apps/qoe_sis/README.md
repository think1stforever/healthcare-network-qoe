# QoE campus and Standalone dashboard

The deployed Streamlit-in-Snowflake application is `HEALTH_OPS_DB.STG_OBSERVE.QOE_EXEC_DASHBOARD`. Its main file is `streamlit_app.py` (with helper `live_data.py` and HTML shell `qoe_exec.html`), and its stage root is `@HEALTH_OPS_DB.STG_OBSERVE.QOE_APP_STAGE/qoe_exec`. Owner role `HEALTH_OPS_ENG_ROLE` and warehouse `HEALTH_OPS_WH_S` are configured in `deploy_qoe_sis.sql`. This local source update does not upload files or modify the live app until you run `deploy_qoe_sis.sql`.

`qoe_exec.html` preserves the supplied campus/Standalone NOC dashboard layout, theme, gauges, timeline, heatmap, sidebar, filters, drawer, baseline/component/model sections, and FAQ. It contains one `__QOE_DATA_INCLUDE__` marker; no embedded reference dataset is shipped. `streamlit_app.py` calls `live_data.build_dashboard_data(session)` and injects its JSON response into the HTML.

## Live data behavior

- The Streamlit fragment queries the warehouse every 300 seconds while the app session is active. This UI refresh interval is not a data-freshness guarantee and does not change the ingestion schedule.
- The page shows source as-of, warehouse ingested-at, last UI fetch, mapping-as-of, source window, coverage summary, and backend-reported missing/stale reasons separately. Unknown metadata remains “not reported”; a five-minute UI poll does not create a stale threshold.
- `live.source_as_of_utc` is the published score-frame end; raw acquisition is separate under `live.coverage_summary.raw_ingestion` for exact route/scope/manifest/mode identities. Per-route frontier, latest completed-attempt bucket, attempt counts, out-of-order state, raw receipt/member verification status, and any supplied hole/backlog fields remain separate as returned. A complete attempt is not labeled receipt-proved unless the backend verifies member receipts; the UI does not gate current scores on older frontiers or infer a stale threshold/ETA.
- The current timeline, gauges, heatmap, and KPIs use only `scores.LIVE` when `live.current_score_period` is `LIVE`. There is no `INC` or `BAU` fallback. Until a current frame is published, the current view shows unavailable values rather than September QRC3C scores or demo values.
- A historical baseline is shown only when `live.baseline_period` explicitly selects `scores.BAU_REFERENCE`; the section is labeled historical. Historical values never feed live KPIs or freshness.
- The reference dial is 0–100. Numeric scores and threshold coloring are shown only when the backend reports `live.score_scale` as `0-100`; the UI does not convert other scales, compute scores, or supply threshold defaults. Missing values remain NULL/UNKNOWN, and partial coverage is not whole-entity assurance.
- Campus/Standalone type comes from the backend’s authoritative mapping. Unscored Campus/Standalone entities remain in the main entity list with NULL values; unassigned or unclassified physical/source mappings remain in a separate collapsed inventory. The UI does not infer a class from names, prefixes, GeoHub rows, or missing labels. The dashboard does not present floors.

## Validation

Run the focused UI tests in the repository environment:

```text
.venv/bin/python -m pytest tests/test_qoe_dashboard_ui.py tests/test_qoe_sis_app.py -q --no-cov
```

The local UI tests do not require Snowflake access. Live app queries require the Snowflake Streamlit runtime and its active session.

## Deployment boundary

`deploy_qoe_sis.sql` targets `HEALTH_OPS_DB.STG_OBSERVE.QOE_EXEC_DASHBOARD` and stages `streamlit_app.py`, `live_data.py`, and `qoe_exec.html` under `@HEALTH_OPS_DB.STG_OBSERVE.QOE_APP_STAGE/qoe_exec`. Ensure the `HEALTH_OPS_DB.STG_OBSERVE` schema, live dashboard views/tables, and scheduled tasks (`QOE_ACQ_5M`, `QOE_SCORE_HOT_5M`) are deployed before opening the app. Local UI tests do not modify roles, grants, warehouses, raw tables, or running Snowflake tasks.
