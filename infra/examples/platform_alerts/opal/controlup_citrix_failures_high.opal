make_col all_failed: attempts_failed + attempts_timed_out_or_canceled + attempts_aborted
timechart 30m, failures:sum(all_failed), failed:sum(attempts_failed), timed_out_or_canceled:sum(attempts_timed_out_or_canceled), aborted:sum(attempts_aborted), attempts:sum(attempts_total)
filter _c_valid_to <= query_end_time() - 60m and _c_valid_to > query_end_time() - 90m
make_col summary:strcat("Citrix connection failures ", string(failures), " in the 30 minutes ", format_time(_c_valid_from, "HH24:MI"), "-", format_time(_c_valid_to, "HH24:MI"), "Z (", string(failed), " failed, ", string(timed_out_or_canceled), " timed out or canceled, ", string(aborted), " aborted, of ", string(attempts), " attempts)")
