make_col all_failed: attempts_failed + attempts_timed_out_or_canceled + attempts_aborted
make_col newest_end: window(max(interval_end))
make_col hour_end: from_nanoseconds(int64(floor(float64(int64(newest_end)) / 3600000000000.0)) * 3600000000000)
filter interval_end <= hour_end and interval_start >= hour_end - 24h
timechart 1h, failures:sum(all_failed)
make_col normal_top:int64(300), incident:int64(1000)
pick_col _c_valid_from, _c_valid_to, "User connection failures per hour":failures, "Normal top (300)":normal_top, "Incident (1,000)":incident
