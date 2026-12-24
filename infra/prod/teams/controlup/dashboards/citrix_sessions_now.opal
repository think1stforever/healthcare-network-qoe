make_col newest: window(max(interval_end))
filter interval_end = newest
statsby sessions:sum(sessions_connected), newest:max(interval_end)
make_col fresh: not is_null(newest) and newest >= query_end_time() - 15m
pick_col "Sessions Connected":if(fresh, sessions, int64(0)), "Data time (UTC)":newest
