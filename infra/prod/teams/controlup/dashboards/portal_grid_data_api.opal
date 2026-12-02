filter starts_with(scout_name, "Vendor Portal - Grid Data API - ") and (hive_id = 1001 or hive_id = 1002 or hive_id = 1003) and status = "success"
timechart 15m,
  p50_s:percentile(latency_ms, 0.5) / 1000.0,
  p95_s:percentile(latency_ms, 0.95) / 1000.0,
  group_by()
pick_col _c_valid_from, _c_valid_to, "p50 (s)":p50_s, "p95 (s)":p95_s
