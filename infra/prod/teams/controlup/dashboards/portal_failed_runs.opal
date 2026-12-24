@web <- @"Web_Transactions" {
  filter starts_with(scout_name, "Vendor Portal - Grid Load - ") and (hive_id = 1001 or hive_id = 1002 or hive_id = 1003) and status = "failure"
  pick_col test_time, scout_name, hive_id, status, latency_ms, fail_reason, fail_reason_details, test_id
}
@site <- @"Site_Load" {
  filter starts_with(scout_name, "Vendor Portal - Site Load - ") and (hive_id = 1001 or hive_id = 1002 or hive_id = 1003) and status = "failure"
  pick_col test_time, scout_name, hive_id, status, latency_ms, fail_reason, fail_reason_details, test_id
}
@api <- @"Net_HTTP" {
  filter starts_with(scout_name, "Vendor Portal - Grid Data API - ") and (hive_id = 1001 or hive_id = 1002 or hive_id = 1003) and status = "failure"
  pick_col test_time, scout_name, hive_id, status, latency_ms, fail_reason, fail_reason_details, test_id
}
<- @web {
  union @site, @api
  pick_col test_time, scout_name, hive_id, status, "Run time (s)":latency_ms / 1000.0, fail_reason, fail_reason_details, test_id
  sort desc(test_time)
  limit 200
}
