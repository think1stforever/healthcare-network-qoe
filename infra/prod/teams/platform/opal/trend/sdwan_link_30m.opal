@state <- @"Link_State" {
  filter metric = "vceLinkState" and value = 1
  make_col edge_name:string(labels.edge_name), link:string(labels.vceLinkName), link_state:string(labels.vceLinkState)
  filter not starts_with(edge_name, "LAB")
  timechart 30m, state_samples:count(), standby_samples:sum(if(link_state = "standby", 1, 0)),
    down_samples:sum(if(link_state = "initial" or link_state = "dead" or link_state = "disconnected", 1, 0)), group_by(edge_name, link)
}
<- @"Link_Score" {
  make_col edge_name:string(labels.edge_name), link:string(labels.vceLinkName)
  filter not starts_with(edge_name, "LAB")
  make_col worst:if(VoiceScore < VideoScore, VoiceScore, VideoScore)
  make_col worst:if(worst < TransactionalScore, worst, TransactionalScore), row_qoe:float64(VoiceScore + VideoScore + TransactionalScore) / 3.0
  statsby latency_critical:max(if(metric_type = "Latency" and worst = 0, 1, 0)),
    jitter_critical:max(if(metric_type = "Jitter" and worst = 0, 1, 0)),
    loss_critical:max(if(metric_type = "Loss" and worst = 0, 1, 0)),
    link_qoe:avg(row_qoe),
    latency_ms:max(if(metric_type = "Latency", value, float64_null())),
    jitter_ms:max(if(metric_type = "Jitter", value, float64_null())),
    loss_pct:max(if(metric_type = "Loss", value, float64_null())),
    group_by(timestamp, edge_name, link)
  timechart 30m, samples:count(), latency_failures:sum(latency_critical), jitter_failures:sum(jitter_critical), loss_failures:sum(loss_critical), qoe_failures:sum(if(link_qoe < 8.5, 1, 0)),
    latency_p95_ms:percentile(latency_ms, 0.95), jitter_avg_ms:avg(jitter_ms), loss_max_pct:max(loss_pct), link_qoe_avg:avg(link_qoe),
    group_by(edge_name, link)
  leftjoin on(edge_name = @state.edge_name and link = @state.link), state_samples:@state.state_samples, standby_samples:@state.standby_samples, down_samples:@state.down_samples
  make_col site_code:substring(replace_regex(edge_name, /^staged_([0-9]+_)?/i, ""), 0, 7),
    link_kind:case(contains(lower(link), "cellular"), "Cellular", contains(lower(link), "starlink") or contains(lower(link), "satellite"), "Satellite", contains(lower(link), "mpls"), "MPLS", true, "Broadband")
  make_col link_role:case(coalesce(state_samples, 0) > 0 and standby_samples = state_samples, "standby", coalesce(state_samples, 0) = 0 and link_kind = "Cellular", "cellular_no_state", true, "active")
  make_col counted:link_role = "active"
  make_col parts:make_array(make_object(sub_type:"latency", tests:samples, failures:latency_failures), make_object(sub_type:"jitter", tests:samples, failures:jitter_failures),
    make_object(sub_type:"loss", tests:samples, failures:loss_failures), make_object(sub_type:"qoe", tests:samples, failures:qoe_failures),
    make_object(sub_type:"down", tests:coalesce(state_samples, 0), failures:coalesce(down_samples, 0)))
  flatten_single parts
  make_col sub_type:string(_c_parts_value.sub_type), failures:int64(_c_parts_value.failures), tests:int64(_c_parts_value.tests)
  pick_col _c_valid_from, _c_valid_to, sub_type, edge_name, site_code, link, link_kind, link_role, counted, tests, failures,
    latency_p95_ms, jitter_avg_ms, loss_max_pct, link_qoe_avg
}
