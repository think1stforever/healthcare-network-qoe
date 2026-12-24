filter starts_with(scout_name, "Vendor Portal - Grid Load - ") and (hive_id = 1001 or hive_id = 1002 or hive_id = 1003)
timechart 1h,
  runs:count(),
  passed:sum(if(status = "success", 1, 0)),
  group_by()
make_col pass_pct:100.0 * float64(passed) / float64(runs)
pick_col _c_valid_from, _c_valid_to, "Grid shown (%)":pass_pct
