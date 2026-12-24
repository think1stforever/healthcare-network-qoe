@feedback <- @Feedback {
  filter event_time >= query_start_time()
  statsby feedback:count(), not_needed:sum(if(verdict = "not_needed", 1, 0)), group_by(monitor_name)
}

filter event_type = "NewAlarm"
statsby alarms:count_distinct(alarm_id), group_by(monitor_name)
lookup on(monitor_name = @feedback.monitor_name), feedback:@feedback.feedback, not_needed:@feedback.not_needed
make_col feedback:coalesce(feedback, 0), not_needed:coalesce(not_needed, 0)
make_col not_needed_pct:case(feedback > 0, round(100.0 * float64(not_needed) / float64(feedback), 1), true, null)
pick_col monitor_name, alarms, feedback, not_needed_pct
sort desc(feedback), desc(alarms)
