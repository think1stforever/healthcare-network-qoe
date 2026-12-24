statsby total:sum(sessions_connected), group_by(interval_end)
make_col age_minutes:to_minutes(query_end_time() - interval_end), hour_key:format_time(interval_end, "HH24")
make_col history_total:if(age_minutes > 120, total, null)
make_col baseline_sessions:window(avg(history_total), group_by(hour_key)), baseline_rows:window(count(history_total), group_by(hour_key))
filter age_minutes <= 20
sort desc(interval_end)
limit 1
filter baseline_rows >= 36
make_col drop_percent:round(100.0 * (baseline_sessions - total) / baseline_sessions, 1)
make_col summary:strcat("Connected sessions ", string(total), " at ", format_time(interval_end, "HH24:MI"), "Z, ", string(drop_percent), "% below the ", string(round(baseline_sessions)), " average of the same hour on other days")