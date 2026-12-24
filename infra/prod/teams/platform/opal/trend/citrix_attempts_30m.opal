timechart 30m, tests:sum(attempts_total), failures:sum(attempts_failed + attempts_timed_out_or_canceled + attempts_aborted), group_by(site_code)
make_col sub_type:"citrix_connect"
