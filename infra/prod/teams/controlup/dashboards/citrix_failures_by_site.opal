make_col newest_end: window(max(interval_end))
make_col hour_end: from_nanoseconds(int64(floor(float64(int64(newest_end)) / 3600000000000.0)) * 3600000000000)
filter interval_end > hour_end - 1h and interval_end <= hour_end
make_col cats: parse_json(failure_categories)
statsby
  failed:sum(attempts_failed),
  timed_out_or_canceled:sum(attempts_timed_out_or_canceled),
  aborted:sum(attempts_aborted),
  attempts:sum(attempts_total),
  c1:sum(if_null(int64(cats."1"), int64(0))), c2:sum(if_null(int64(cats."2"), int64(0))), c3:sum(if_null(int64(cats."3"), int64(0))),
  c4:sum(if_null(int64(cats."4"), int64(0))), c5:sum(if_null(int64(cats."5"), int64(0))), c7:sum(if_null(int64(cats."7"), int64(0))),
  c8:sum(if_null(int64(cats."8"), int64(0))),
  data_from:min(interval_start), data_to:max(interval_end),
  group_by(site_code)
make_col all_failed: failed + timed_out_or_canceled + aborted
filter all_failed > 0
make_col top:max(c1, c2, c3, c4, c5, c7, c8)
make_col reason:if(top = 0, "", if(top = c1, "Client Connection Failure", if(top = c7, "Unclassified", if(top = c2, "Machine Failure", if(top = c3, "No Capacity Available", if(top = c4, "No Licenses Available", if(top = c5, "Configuration Issue", "ControlUp Correlated")))))))
lookup site_code=@Sites.site_code, sdwan_site_name:@Sites.site_name
make_col site:if(site_code = "unmapped", "Unmapped (home, public and VPN)", if_null(sdwan_site_name, site_code))
make_col rate:if(attempts > 0, round(100.0 * float64(all_failed) / float64(attempts), 2), float64(0))
pick_col "Site":site, "Site code":site_code, "User connection failures":all_failed, "Failed":failed, "Timed out or canceled":timed_out_or_canceled, "Aborted":aborted, "Attempts":attempts, "Failure rate (%)":rate, "Top reason":reason, "Data from (PT)":format_time(data_from, "YYYY-MM-DD HH24:MI", "America/Los_Angeles"), "Data to (PT)":format_time(data_to, "YYYY-MM-DD HH24:MI", "America/Los_Angeles")
sort desc(@."User connection failures")
