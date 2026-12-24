make_col newest_end: window(max(interval_end))
make_col hour_end: from_nanoseconds(int64(floor(float64(int64(newest_end)) / 3600000000000.0)) * 3600000000000)
filter interval_end > hour_end - 1h and interval_end <= hour_end
statsby failed:sum(attempts_failed), timed_out_or_canceled:sum(attempts_timed_out_or_canceled), aborted:sum(attempts_aborted), attempts:sum(attempts_total), data_from:min(interval_start), data_to:max(interval_end)
make_col all_failed: failed + timed_out_or_canceled + aborted
pick_col "User connection failures":all_failed, "Failed":failed, "Timed out or canceled":timed_out_or_canceled, "Aborted":aborted, "Attempts":attempts, "Data from (PT)":format_time(data_from, "YYYY-MM-DD HH24:MI", "America/Los_Angeles"), "Data to (PT)":format_time(data_to, "YYYY-MM-DD HH24:MI", "America/Los_Angeles")
