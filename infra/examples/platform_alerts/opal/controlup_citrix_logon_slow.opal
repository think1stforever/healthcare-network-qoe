timechart 30m, logons:sum(logons_measured), logon_ms:sum(logon_duration_ms_sum)
filter _c_valid_to <= query_end_time() - 60m and _c_valid_to > query_end_time() - 90m and logons >= 50
make_col avg_logon_s:logon_ms / logons / 1000.0
make_col summary:strcat("Citrix average logon duration ", string(round(avg_logon_s, 1)), " s in the 30 minutes ", format_time(_c_valid_from, "HH24:MI"), "-", format_time(_c_valid_to, "HH24:MI"), "Z (", string(logons), " logons)")
