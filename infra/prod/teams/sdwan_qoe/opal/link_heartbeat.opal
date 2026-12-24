filter starts_with(metric, "vceLink")
make_col logical_id:string(labels.logical_id), link_name:string(labels.vceLinkName), poll_ns:int64(timestamp)
make_col success_flag:int64(if(not is_null(value), 1, 0))
leftjoin on(logical_id = @"ActiveEdges".logical_id), edge_active:@"ActiveEdges".logical_id, scope_site:@"ActiveEdges".scope_site
filter not is_null(edge_active) and not is_null(link_name)
timechart 5m, poll_rows:count(), success_rows:sum(success_flag),
          last_success_ns:max(if(success_flag = 1, poll_ns, int64_null())),
          last_poll_ns:max(poll_ns), group_by(logical_id, link_name, scope_site)
fill frame(ahead:24h, back:24h), poll_rows:0, success_rows:0,
     last_success_ns:int64_null(), last_poll_ns:int64_null()
make_col tick_end_ts:row_end_time()
