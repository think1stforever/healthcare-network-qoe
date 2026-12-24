set_valid_from options(max_time_diff:24h), event_time
make_resource options(expiry:90d),
  event_time:event_time,
  monitor_id:monitor_id,
  monitor_name:monitor_name,
  verdict:verdict,
  user_name:user_name,
  primary_key(user_oid, alarm_id)
