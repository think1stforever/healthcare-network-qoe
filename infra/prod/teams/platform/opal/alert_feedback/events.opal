make_col
  event_time:parse_isotime(string(FIELDS.event_time)),
  alarm_id:string(FIELDS.alarm_id),
  monitor_id:string(FIELDS.monitor_id),
  monitor_name:string(FIELDS.monitor_name),
  verdict:string(FIELDS.verdict),
  user_oid:string(FIELDS.user_oid),
  user_name:string(FIELDS.user_name)

filter not is_null(event_time) and not is_null(alarm_id) and not is_null(user_oid)
filter verdict = "useful" or verdict = "not_needed"

pick_col
  BUNDLE_TIMESTAMP,
  event_time,
  alarm_id,
  monitor_id,
  monitor_name,
  verdict,
  user_oid,
  user_name
