@raw_links <- @src {
{{SCOPE_FILTER}}
filter starts_with(string(metric), "vceLink")
pick_col exact_sample_event_time_utc:row_start_time(), metric, labels, value
dedup
make_col source_event_time_utc:exact_sample_event_time_utc, event_bucket_index:int_div(int64(exact_sample_event_time_utc),300000000000), logical_id:string(labels.logical_id), edge_name:string(labels.edge_name), link_name:string(labels.vceLinkName)
make_col series_labels:string(labels)
make_col previous_value:window(lag(value,1),group_by(metric,series_labels),order_by(source_event_time_utc)), previous_event_time_utc:window(lag(source_event_time_utc,1),group_by(metric,series_labels),order_by(source_event_time_utc))
make_col interval_s:if(is_null(previous_event_time_utc),float64_null(),float64((source_event_time_utc-previous_event_time_utc)/1s))
make_col loss_increase:if(is_null(value) or is_null(previous_value) or is_null(interval_s) or interval_s<=0 or interval_s>900,float64_null(),if(float64(value)>=float64(previous_value),float64(value)-float64(previous_value),0.0))
filter not is_null(logical_id)
filter not is_null(link_name)
make_col edge_key_material:string(labels.logical_id), site_code:string_null(), state_prefix:string("UNK")
make_col link_name_material:link_name
drop_col logical_id, edge_name
}
<- @raw_links {
filter metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge"
filter source_event_time_utc>=query_start_time()+24h and source_event_time_utc<query_end_time()
statsby counter_source_points:count(), accepted_counter_intervals:sum(if(not is_null(loss_increase),1,0)), rejected_nonpositive_intervals:sum(if(not is_null(interval_s) and interval_s<=0,1,0)), rejected_long_intervals:sum(if(not is_null(interval_s) and interval_s>900,1,0)), missing_previous_timestamp:sum(if(is_null(previous_event_time_utc),1,0)), null_counter_pairs:sum(if(is_null(value) or is_null(previous_value),1,0)), observed_counter_resets:sum(if(not is_null(value) and not is_null(previous_value) and float64(value)<float64(previous_value),1,0)), accepted_counter_resets:sum(if(not is_null(loss_increase) and float64(value)<float64(previous_value),1,0)), min_interval_s:min(interval_s), max_interval_s:max(interval_s)
}
