make_col attempts_end: window(max(if(measure = "attempts", interval_end, from_nanoseconds(int64(0)))))
make_col newest_end: if(attempts_end > from_nanoseconds(int64(0)), attempts_end, window(max(interval_end)))
make_col hour_end: from_nanoseconds(int64(floor(float64(int64(newest_end)) / 3600000000000.0)) * 3600000000000)
filter interval_end > hour_end - 1h and interval_end <= hour_end
make_col peak: if(measure = "sessions", sessions_connected, int64(0)), tries: if(measure = "attempts", attempts_total, int64(0)), failed: if(measure = "attempts", attempts_failed, int64(0)), timed_out: if(measure = "attempts", attempts_timed_out_or_canceled, int64(0)), aborted: if(measure = "attempts", attempts_aborted, int64(0))
statsby sessions:max(peak), attempts:sum(tries), failed:sum(failed), timed_out:sum(timed_out), aborted:sum(aborted), data_from:min(interval_start), data_to:max(interval_end), group_by(client_ip, ip_class)
make_col all_failed: failed + timed_out + aborted
make_col rate:if(attempts > 0, round(100.0 * float64(all_failed) / float64(attempts), 2), float64(0))
pick_col "Client IP":client_ip, "IP class":ip_class, "Peak sessions":sessions, "Attempts":attempts, "User connection failures":all_failed, "Failed":failed, "Timed out or canceled":timed_out, "Aborted":aborted, "Failure rate (%)":rate, "Data from (PT)":format_time(data_from, "YYYY-MM-DD HH24:MI", "America/Los_Angeles"), "Data to (PT)":format_time(data_to, "YYYY-MM-DD HH24:MI", "America/Los_Angeles")
sort desc(@."User connection failures"), desc(@."Peak sessions")
limit 200
