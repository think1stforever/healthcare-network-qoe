make_col unmapped_failed: if(measure = "attempts", attempts_failed + attempts_timed_out_or_canceled + attempts_aborted, int64(0))
union @Connection_Attempts
make_col fleet_failed: if(is_null(client_ip), attempts_failed + attempts_timed_out_or_canceled + attempts_aborted, int64(0))
timechart 30m, unmapped:sum(unmapped_failed), fleet:sum(fleet_failed), seen:sum(if(measure = "attempts", 1, 0))
filter seen > 0 and fleet > 0
make_col share:round(100.0 * float64(unmapped) / float64(fleet), 2)
pick_col _c_valid_from, _c_valid_to, "Unmapped share of failures (%)":share
