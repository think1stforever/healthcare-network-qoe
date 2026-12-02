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
@as_of_event <- @raw_links {
timechart options(empty_bins:true), 5m, min_event_bucket_index:min(event_bucket_index), max_event_bucket_index:max(event_bucket_index), n_link_success_polls:count_distinct_exact(if(not is_null(value) and source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), n_loss_samples:sum(if((metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and source_event_time_utc < bin_end_time() and not is_null(loss_increase),1,0)), n_latency_samples:sum(if((metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge") and source_event_time_utc < bin_end_time() and not is_null(value),1,0)), n_jitter_samples:sum(if((metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge") and source_event_time_utc < bin_end_time() and not is_null(value),1,0)), latency_p50_ms:percentile(if((metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge") and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),float64_null()),0.5), latency_p95_ms:percentile(if((metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge") and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),float64_null()),0.95), latency_max_ms:max(if((metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge") and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),float64_null())), jitter_p50_ms:percentile(if((metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge") and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),float64_null()),0.5), jitter_p95_ms:percentile(if((metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge") and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),float64_null()),0.95), jitter_max_ms:max(if((metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge") and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),float64_null())), loss_pkts_p50:percentile(if((metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and source_event_time_utc < bin_end_time() and not is_null(loss_increase),loss_increase,float64_null()),0.5), loss_pkts_p95:percentile(if((metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and source_event_time_utc < bin_end_time() and not is_null(loss_increase),loss_increase,float64_null()),0.95), loss_pkts_max:max(if((metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and source_event_time_utc < bin_end_time() and not is_null(loss_increase),loss_increase,float64_null())), group_by(edge_key_material,link_name_material,site_code)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col bucket_index:int_div(int64(bucket_start_utc),300000000000)
filter is_null(min_event_bucket_index) or (min_event_bucket_index=bucket_index and max_event_bucket_index=bucket_index)
drop_col min_event_bucket_index, max_event_bucket_index, bucket_index
fill n_link_success_polls:0, n_loss_samples:0, n_latency_samples:0, n_jitter_samples:0
make_col loss_p50_pct:float64_null(), loss_p95_pct:float64_null(), loss_max_pct:float64_null()
make_col replay_mode:string("as_of_event"), arrival_cutoff_utc:timestamp_null()
make_col link_up:if(n_link_success_polls>0,true,false), link_silent:if(n_link_success_polls>0,false,true)
make_col link_roster_seen:window(max(if(n_link_success_polls>0,1,0)),group_by(edge_key_material,link_name_material),order_by(bucket_end_utc),frame(start:query_start_time()))
filter link_roster_seen>0
make_col tick_end_utc:bucket_end_utc
}
<- @as_of_event {}
