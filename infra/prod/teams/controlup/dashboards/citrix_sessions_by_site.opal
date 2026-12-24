make_col site_peak: window(max(sessions_connected), group_by(site_code))
filter site_peak >= 500 or site_code = "unmapped"
timechart 5m, sessions:sum(sessions_connected), group_by(site_code)
pick_col _c_valid_from, _c_valid_to, site_code, "Sessions Connected":sessions
