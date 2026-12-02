@sdwan_raw <- @raw {
filter starts_with(string(metric), "vcePath") or starts_with(string(metric), "vceLink")
dedup
make_col source_event_time_utc:row_start_time(), event_bucket_index:int_div(int64(row_start_time()),300000000000), logical_id:string(labels.logical_id), edge_name:string(labels.edge_name)
filter not is_null(logical_id)
make_col edge_key_material:logical_id, success_row:if(not is_null(value),1,0), null_placeholder_row:if(is_null(value),1,0)
drop_col logical_id, edge_name
}
@sdwan_as_of_event <- @sdwan_raw {
timechart options(empty_bins:true), 5m, min_event_bucket_index:min(event_bucket_index), max_event_bucket_index:max(event_bucket_index), n_success_polls:count_distinct_exact(if(success_row=1 and source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), n_null_placeholder_rows:sum(if(null_placeholder_row=1 and source_event_time_utc < bin_end_time(),1,0)), bucket_last_success_ts_utc:max(if(success_row=1 and source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), bucket_last_poll_ts_utc:max(if(source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), group_by(edge_key_material)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col bucket_index:int_div(int64(bucket_start_utc),300000000000)
filter is_null(min_event_bucket_index) or (min_event_bucket_index=bucket_index and max_event_bucket_index=bucket_index)
drop_col min_event_bucket_index, max_event_bucket_index
fill n_success_polls:0, n_null_placeholder_rows:0
make_col replay_mode:string("as_of_event"), arrival_cutoff_utc:timestamp_null()
make_col last_success_cumulative:window(max(bucket_last_success_ts_utc),group_by(edge_key_material),order_by(bucket_end_utc),frame(start:query_start_time())), last_poll_cumulative:window(max(bucket_last_poll_ts_utc),group_by(edge_key_material),order_by(bucket_end_utc),frame(start:query_start_time()))
make_col age_all_s:if(not is_null(last_success_cumulative),int64((bucket_end_utc-last_success_cumulative)/1s),int64_null())
make_col reporter_eligible:if(not is_null(last_success_cumulative) and age_all_s<=86400,1,0), stale_reporter:if(not is_null(last_success_cumulative) and age_all_s<=86400 and (age_all_s>450 or last_poll_cumulative>last_success_cumulative),1,0), tick_index:bucket_index
statsby reporters_24h:sum(reporter_eligible), stale_count:sum(stale_reporter), group_by(tick_index,replay_mode)
make_col bucket_start_utc:from_nanoseconds(tick_index*300000000000), bucket_end_utc:from_nanoseconds((tick_index+1)*300000000000), tick_end_utc:from_nanoseconds((tick_index+1)*300000000000), source_family:string("SDWAN_EDGE"), arrival_cutoff_utc:if(replay_mode="as_known",from_nanoseconds((tick_index+1)*300000000000),timestamp_null()), stale_share:if(reporters_24h>0,float64(stale_count)/float64(reporters_24h),float64_null())
drop_col tick_index
}
@sdwan_as_known_polls <- @sdwan_raw {
make_col arrival_ns:int64(meta.ingestion_timestamp)
filter not is_null(arrival_ns)
statsby first_success_arrival_ns:min(if(success_row=1,arrival_ns,int64_null())), first_poll_arrival_ns:min(arrival_ns), group_by(edge_key_material,source_event_time_utc)
}
@sdwan_as_known_observations <- @sdwan_as_known_polls {
make_col arrival_bucket_index:int_div(first_poll_arrival_ns-1,300000000000)
make_col arrival_bucket_time:from_nanoseconds(arrival_bucket_index*300000000000)
make_col n_success_polls:int64(0), n_null_placeholder_rows:int64(0), bucket_last_success_ts_utc:timestamp_null(), bucket_last_poll_ts_utc:source_event_time_utc
drop_col first_success_arrival_ns, first_poll_arrival_ns
make_event arrival_bucket_time
}
@sdwan_as_known_successes <- @sdwan_as_known_polls {
filter not is_null(first_success_arrival_ns)
make_col arrival_bucket_index:int_div(first_success_arrival_ns-1,300000000000)
make_col arrival_bucket_time:from_nanoseconds(arrival_bucket_index*300000000000)
make_col n_success_polls:int64(1), n_null_placeholder_rows:int64(0), bucket_last_success_ts_utc:source_event_time_utc, bucket_last_poll_ts_utc:source_event_time_utc
drop_col first_success_arrival_ns, first_poll_arrival_ns
make_event arrival_bucket_time
}
@sdwan_as_known_placeholders <- @sdwan_raw {
make_col arrival_ns:int64(meta.ingestion_timestamp)
filter null_placeholder_row=1 and not is_null(arrival_ns)
make_col arrival_bucket_index:int_div(arrival_ns-1,300000000000)
make_col arrival_bucket_time:from_nanoseconds(arrival_bucket_index*300000000000)
make_col n_success_polls:int64(0), n_null_placeholder_rows:int64(1), bucket_last_success_ts_utc:timestamp_null(), bucket_last_poll_ts_utc:source_event_time_utc
drop_col arrival_ns, event_bucket_index, success_row, null_placeholder_row
set_timestamp options(max_time_diff:24h), arrival_bucket_time
}
@sdwan_as_known_events <- @sdwan_as_known_observations {
union @sdwan_as_known_successes, @sdwan_as_known_placeholders
}
@sdwan_as_known <- @sdwan_as_known_events {
timechart options(empty_bins:true), 5m, min_arrival_bucket_index:min(arrival_bucket_index), max_arrival_bucket_index:max(arrival_bucket_index), n_success_polls:sum(if(source_event_time_utc < bin_end_time(),n_success_polls,0)), n_null_placeholder_rows:sum(if(source_event_time_utc < bin_end_time(),n_null_placeholder_rows,0)), bucket_last_success_ts_utc:max(if(n_success_polls>0 and source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), bucket_last_poll_ts_utc:max(if(source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), group_by(edge_key_material)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col bucket_index:int_div(int64(bucket_start_utc),300000000000)
filter is_null(min_arrival_bucket_index) or (min_arrival_bucket_index=bucket_index and max_arrival_bucket_index=bucket_index)
drop_col min_arrival_bucket_index, max_arrival_bucket_index
fill n_success_polls:0, n_null_placeholder_rows:0
make_col replay_mode:string("as_known"), arrival_cutoff_utc:bucket_end_utc
make_col last_success_cumulative:window(max(bucket_last_success_ts_utc),group_by(edge_key_material),order_by(bucket_end_utc),frame(start:query_start_time())), last_poll_cumulative:window(max(bucket_last_poll_ts_utc),group_by(edge_key_material),order_by(bucket_end_utc),frame(start:query_start_time()))
make_col age_all_s:if(not is_null(last_success_cumulative),int64((bucket_end_utc-last_success_cumulative)/1s),int64_null())
make_col reporter_eligible:if(not is_null(last_success_cumulative) and age_all_s<=86400,1,0), stale_reporter:if(not is_null(last_success_cumulative) and age_all_s<=86400 and (age_all_s>450 or last_poll_cumulative>last_success_cumulative),1,0), tick_index:bucket_index
statsby reporters_24h:sum(reporter_eligible), stale_count:sum(stale_reporter), group_by(tick_index,replay_mode)
make_col bucket_start_utc:from_nanoseconds(tick_index*300000000000), bucket_end_utc:from_nanoseconds((tick_index+1)*300000000000), tick_end_utc:from_nanoseconds((tick_index+1)*300000000000), source_family:string("SDWAN_EDGE"), arrival_cutoff_utc:if(replay_mode="as_known",from_nanoseconds((tick_index+1)*300000000000),timestamp_null()), stale_share:if(reporters_24h>0,float64(stale_count)/float64(reporters_24h),float64_null())
drop_col tick_index
}
@wireless_as_of_event <- @wireless {
make_col sample_time_utc:poll_time, event_bucket_index:int_div(int64(poll_time),300000000000), site_key:string(site_code), value_present:if(not is_null(ap_device_count) or not is_null(client_count) or not is_null(wireless_device_count),1,0)
timechart options(empty_bins:true), 5m, min_event_bucket_index:min(event_bucket_index), max_event_bucket_index:max(event_bucket_index), bucket_last_sample_ts_utc:max(if(value_present>0,sample_time_utc,timestamp_null())), group_by(site_key)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col bucket_index:int_div(int64(bucket_start_utc),300000000000)
filter is_null(min_event_bucket_index) or (min_event_bucket_index=bucket_index and max_event_bucket_index=bucket_index)
drop_col min_event_bucket_index, max_event_bucket_index
make_col replay_mode:string("as_of_event"), arrival_cutoff_utc:timestamp_null()
make_col last_sample_cumulative:window(max(bucket_last_sample_ts_utc),group_by(site_key),order_by(bucket_end_utc),frame(start:query_start_time()))
make_col age_all_s:if(not is_null(last_sample_cumulative),int64((bucket_end_utc-last_sample_cumulative)/1s),int64_null())
make_col reporter_eligible:if(not is_null(last_sample_cumulative) and age_all_s<=86400,1,0), stale_reporter:if(not is_null(last_sample_cumulative) and age_all_s<=86400 and age_all_s>450,1,0), tick_index:bucket_index
statsby reporters_24h:sum(reporter_eligible), stale_count:sum(stale_reporter), group_by(tick_index,replay_mode)
make_col bucket_start_utc:from_nanoseconds(tick_index*300000000000), bucket_end_utc:from_nanoseconds((tick_index+1)*300000000000), tick_end_utc:from_nanoseconds((tick_index+1)*300000000000), source_family:string("WIRELESS_SITE"), arrival_cutoff_utc:timestamp_null(), stale_share:if(reporters_24h>0,float64(stale_count)/float64(reporters_24h),float64_null())
drop_col tick_index
}
<- @sdwan_as_of_event {
union @sdwan_as_known, @wireless_as_of_event
make_col largest_prefix_stale_share:float64_null(), stale_prefix_count:int64_null(), prefix_counts:string_null(), unresolved_prefix_stale_count:int64_null()
}
