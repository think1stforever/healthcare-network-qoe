@snapshots <- @"Sessions" {
  timechart 30m, tenant_snapshots:count_distinct(interval_end)
  make_col bucket:_c_valid_from
}
make_col site_code:if(coalesce(site_code, "") = "", "unmapped", site_code)
timechart 30m, session_samples:sum(sessions_connected), group_by(site_code)
make_col bucket:_c_valid_from
leftjoin on(bucket = @snapshots.bucket), tenant_snapshots:@snapshots.tenant_snapshots
make_col sub_type:"citrix_sessions", tests:int64(ceil(float64(session_samples) / float64(tenant_snapshots))), failures:0
pick_col _c_valid_from, _c_valid_to, sub_type, site_code, tests, failures, tenant_snapshots
