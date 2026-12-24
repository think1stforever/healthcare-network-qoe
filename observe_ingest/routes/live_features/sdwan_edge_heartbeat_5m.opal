@raw_scoped <- @src {
{{SCOPE_FILTER}}
filter starts_with(string(metric), "vcePath") or starts_with(string(metric), "vceLink")
pick_col exact_sample_event_time_utc:row_start_time(), metric, labels, value
dedup
make_col source_event_time_utc:exact_sample_event_time_utc, event_ns:int64(exact_sample_event_time_utc), event_bucket_index:int_div(int64(exact_sample_event_time_utc),300000000000), logical_id:string(labels.logical_id), edge_name:string(labels.edge_name)
filter not is_null(logical_id)
make_col edge_key_material:string(labels.logical_id), site_code:string_null(), state_prefix:string("UNK")
make_col success_row:if(not is_null(value),1,0), null_placeholder_row:if(is_null(value),1,0)
drop_col logical_id, edge_name
}
@as_of_event <- @raw_scoped {
timechart options(empty_bins:true), 5m, min_event_bucket_index:min(event_bucket_index), max_event_bucket_index:max(event_bucket_index), n_success_polls:count_distinct_exact(if(success_row=1 and source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), n_null_placeholder_rows:sum(if(null_placeholder_row=1 and source_event_time_utc < bin_end_time(),1,0)), bucket_last_success_ts_utc:max(if(success_row=1 and source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), bucket_last_poll_ts_utc:max(if(source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), group_by(edge_key_material,site_code,state_prefix)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col bucket_index:int_div(int64(bucket_start_utc),300000000000)
filter is_null(min_event_bucket_index) or (min_event_bucket_index=bucket_index and max_event_bucket_index=bucket_index)
drop_col min_event_bucket_index, max_event_bucket_index, bucket_index
fill n_success_polls:0, n_null_placeholder_rows:0
make_col replay_mode:string("as_of_event"), arrival_cutoff_utc:timestamp_null()
make_col latest_poll_outcome:case(is_null(bucket_last_poll_ts_utc),"NO_ROW",not is_null(bucket_last_success_ts_utc) and bucket_last_poll_ts_utc=bucket_last_success_ts_utc,"SUCCESS",not is_null(bucket_last_success_ts_utc),"MIXED",true,"FAILED_WITH_PLACEHOLDER")
make_col last_success_cumulative:window(max(bucket_last_success_ts_utc),group_by(edge_key_material),order_by(bucket_end_utc),frame(start:query_start_time()))
make_col age_all_s:if(not is_null(last_success_cumulative),int64((bucket_end_utc-last_success_cumulative)/1s),int64_null())
make_col last_success_ts_utc:if(not is_null(last_success_cumulative) and age_all_s<=86400,last_success_cumulative,timestamp_null()), age_s:if(not is_null(age_all_s) and age_all_s<=86400,age_all_s,int64_null()), tick_end_utc:bucket_end_utc
}
<- @as_of_event {}
