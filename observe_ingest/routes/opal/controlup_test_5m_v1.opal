@hive_norm <- @hive {
make_col hive_id_norm:int64(hive_id), hive_type_norm:lower(string(hive_type)), site_code_norm:upper(trim(string(site_code)))
}
@scout_site_norm <- @scout_site {
make_col site_code_norm:upper(trim(string(site_code)))
}
@as_of_event <- @src {
leftjoin on(hive_id=@hive_norm.hive_id_norm and hive_type=@hive_norm.hive_type_norm), hive_site_code_norm:@hive_norm.site_code_norm
leftjoin on(hive_site_code_norm=@scout_site_norm.site_code_norm), site_code:@scout_site_norm.site_code_norm
dedup
make_col test_event_time_utc:test_time, event_bucket_index:int_div(int64(test_time),300000000000), scout_key_material:string(scout_id)
make_col metrics_object:parse_json(string(metrics))
timechart options(empty_bins:true), 5m, min_event_bucket_index:min(event_bucket_index), max_event_bucket_index:max(event_bucket_index), bucket_last_test_time_utc:max(if(test_time < bin_end_time(),test_time,timestamp_null())), bucket_last_collected_at_utc:last_not_null(if(test_time < bin_end_time(),collected_at,timestamp_null()),order_by(test_time)), n_success:sum(if((status = "success" or status = "succeeded") and test_time < bin_end_time(),1,0)), n_fail:sum(if((status = "failure" or status = "failed" or status = "error" or status = "timeout") and test_time < bin_end_time(),1,0)), n_other:sum(if((is_null(status) or (not (status = "success" or status = "succeeded") and not (status = "failure" or status = "failed" or status = "error" or status = "timeout"))) and test_time < bin_end_time(),1,0)), n_duration_samples:sum(if(test_time < bin_end_time() and not is_null(latency_ms),1,0)), duration_p50_ms:percentile(if(test_time < bin_end_time(),float64(latency_ms),float64_null()),0.5), duration_p95_ms:percentile(if(test_time < bin_end_time(),float64(latency_ms),float64_null()),0.95), login_duration_p50_ms:percentile(if(test_time < bin_end_time(),float64(metrics_object.loginDuration),float64_null()),0.5), login_duration_p95_ms:percentile(if(test_time < bin_end_time(),float64(metrics_object.loginDuration),float64_null()),0.95), query_duration_p50_ms:percentile(if(test_time < bin_end_time(),float64(metrics_object.queryDuration),float64_null()),0.5), query_duration_p95_ms:percentile(if(test_time < bin_end_time(),float64(metrics_object.queryDuration),float64_null()),0.95), group_by(scout_key_material,sub_type,site_code)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col bucket_index:int_div(int64(bucket_start_utc),300000000000)
filter is_null(min_event_bucket_index) or (min_event_bucket_index=bucket_index and max_event_bucket_index=bucket_index)
drop_col min_event_bucket_index, max_event_bucket_index, bucket_index
fill n_success:0, n_fail:0, n_other:0, n_duration_samples:0
make_col replay_mode:string("as_of_event"), arrival_cutoff_utc:timestamp_null()
make_col last_test_time_utc:window(max(bucket_last_test_time_utc),group_by(scout_key_material,sub_type,site_code),order_by(bucket_end_utc),frame(start:query_start_time()))
make_col last_collected_at_utc:window(max(if(bucket_last_test_time_utc=last_test_time_utc,bucket_last_collected_at_utc,timestamp_null())),group_by(scout_key_material,sub_type,site_code,last_test_time_utc),order_by(bucket_end_utc),frame(start:query_start_time()))
filter bucket_end_utc > query_start_time()+30m
make_col tick_end_utc:bucket_end_utc
}
@as_known <- @src {
leftjoin on(hive_id=@hive_norm.hive_id_norm and hive_type=@hive_norm.hive_type_norm), hive_site_code_norm:@hive_norm.site_code_norm
leftjoin on(hive_site_code_norm=@scout_site_norm.site_code_norm), site_code:@scout_site_norm.site_code_norm
dedup
make_col test_event_time_utc:test_time, event_bucket_index:int_div(int64(test_time),300000000000), scout_key_material:string(scout_id)
make_col metrics_object:parse_json(string(metrics))
make_col arrival_ns:int64(collected_at)
make_col arrival_bucket_index:int_div(arrival_ns-1,300000000000)
make_col arrival_bucket_time:from_nanoseconds(arrival_bucket_index*300000000000)
filter not is_null(arrival_ns)
set_timestamp options(max_time_diff:7d), arrival_bucket_time
timechart options(empty_bins:true), 5m, min_arrival_bucket_index:min(arrival_bucket_index), max_arrival_bucket_index:max(arrival_bucket_index), bucket_last_test_time_utc:max(if(test_time < bin_end_time() and collected_at <= bin_end_time(),test_time,timestamp_null())), bucket_last_collected_at_utc:last_not_null(if(test_time < bin_end_time() and collected_at <= bin_end_time(),collected_at,timestamp_null()),order_by(test_time)), n_success:sum(if((status = "success" or status = "succeeded") and test_time < bin_end_time() and collected_at <= bin_end_time(),1,0)), n_fail:sum(if((status = "failure" or status = "failed" or status = "error" or status = "timeout") and test_time < bin_end_time() and collected_at <= bin_end_time(),1,0)), n_other:sum(if((is_null(status) or (not (status = "success" or status = "succeeded") and not (status = "failure" or status = "failed" or status = "error" or status = "timeout"))) and test_time < bin_end_time() and collected_at <= bin_end_time(),1,0)), n_duration_samples:sum(if(test_time < bin_end_time() and collected_at <= bin_end_time() and not is_null(latency_ms),1,0)), duration_p50_ms:percentile(if(test_time < bin_end_time() and collected_at <= bin_end_time(),float64(latency_ms),float64_null()),0.5), duration_p95_ms:percentile(if(test_time < bin_end_time() and collected_at <= bin_end_time(),float64(latency_ms),float64_null()),0.95), login_duration_p50_ms:percentile(if(test_time < bin_end_time() and collected_at <= bin_end_time(),float64(metrics_object.loginDuration),float64_null()),0.5), login_duration_p95_ms:percentile(if(test_time < bin_end_time() and collected_at <= bin_end_time(),float64(metrics_object.loginDuration),float64_null()),0.95), query_duration_p50_ms:percentile(if(test_time < bin_end_time() and collected_at <= bin_end_time(),float64(metrics_object.queryDuration),float64_null()),0.5), query_duration_p95_ms:percentile(if(test_time < bin_end_time() and collected_at <= bin_end_time(),float64(metrics_object.queryDuration),float64_null()),0.95), group_by(scout_key_material,sub_type,site_code)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col bucket_index:int_div(int64(bucket_start_utc),300000000000)
filter is_null(min_arrival_bucket_index) or (min_arrival_bucket_index=bucket_index and max_arrival_bucket_index=bucket_index)
drop_col min_arrival_bucket_index, max_arrival_bucket_index, bucket_index
fill n_success:0, n_fail:0, n_other:0, n_duration_samples:0
make_col replay_mode:string("as_known"), arrival_cutoff_utc:bucket_end_utc
make_col last_test_time_utc:window(max(bucket_last_test_time_utc),group_by(scout_key_material,sub_type,site_code),order_by(bucket_end_utc),frame(start:query_start_time()))
make_col last_collected_at_utc:window(max(if(bucket_last_test_time_utc=last_test_time_utc,bucket_last_collected_at_utc,timestamp_null())),group_by(scout_key_material,sub_type,site_code,last_test_time_utc),order_by(bucket_end_utc),frame(start:query_start_time()))
filter bucket_end_utc > query_start_time()+30m
make_col tick_end_utc:bucket_end_utc
}
<- @as_of_event {
union @as_known
}
