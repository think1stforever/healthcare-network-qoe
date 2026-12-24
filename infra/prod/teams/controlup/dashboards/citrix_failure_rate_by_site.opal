timechart 1h,
  attempts:sum(attempts_total),
  failures:sum(attempts_failed + attempts_timed_out_or_canceled + attempts_aborted),
  group_by(site_code)
filter attempts >= 30
make_col rate:100.0 * float64(failures) / float64(attempts)
pick_col _c_valid_from, _c_valid_to, site_code, "Failure rate (%)":rate
