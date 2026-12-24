make_col newest: window(max(interval_start))
filter interval_start > newest - 1h
statsby logons:sum(logons_measured), logon_ms:sum(logon_duration_ms_sum), data_from:min(interval_start), data_to:max(interval_end)
pick_col "Average logon duration (s)":if(logons > 0, round(float64(logon_ms) / float64(logons) / 1000.0, 1), float64_null()), "Logons":logons, "Data from (PT)":format_time(data_from, "YYYY-MM-DD HH24:MI", "America/Los_Angeles"), "Data to (PT)":format_time(data_to, "YYYY-MM-DD HH24:MI", "America/Los_Angeles")
