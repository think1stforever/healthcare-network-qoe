statsby last_collected:max(collected_at), group_by()
make_col minutes_since_last_row:if(is_null(last_collected), 9999.0, round(to_minutes(query_end_time() - last_collected), 1))
make_col summary:if(is_null(last_collected), "No ControlUp Citrix sessions rows in the last 2 hours", strcat("The newest ControlUp Citrix sessions row is ", string(minutes_since_last_row), " minutes old"))