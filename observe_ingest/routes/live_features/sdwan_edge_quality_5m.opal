@raw_paths <- @src {
{{SCOPE_FILTER}}
filter metric = "vcePathRxAveLatency" or metric = "vcePathTxAveLatency" or metric = "vcePathRxLostPktGauge" or metric = "vcePathTxLostPktGauge" or metric = "vcePathRxJitterGauge" or metric = "vcePathTxJitterGauge"
pick_col exact_sample_event_time_utc:row_start_time(), metric, labels, value
dedup
make_col source_event_time_utc:exact_sample_event_time_utc, event_bucket_index:int_div(int64(exact_sample_event_time_utc),300000000000), logical_id:string(labels.logical_id), edge_name:string(labels.edge_name), path_peer:string(labels.vcePathPeerName)
make_col series_if_id:string(labels.vcePathIfIntId), series_ip:string(labels.vcePathIp), series_gw:string(labels.vcePathGwAddr)
make_col series_labels:string(labels)
make_col previous_value:window(lag(value,1),group_by(metric,series_labels),order_by(source_event_time_utc)), previous_event_time_utc:window(lag(source_event_time_utc,1),group_by(metric,series_labels),order_by(source_event_time_utc))
make_col interval_s:if(is_null(previous_event_time_utc),float64_null(),float64((source_event_time_utc-previous_event_time_utc)/1s))
make_col loss_increase:if(is_null(value) or is_null(previous_value) or is_null(interval_s) or interval_s<=0 or interval_s>900,float64_null(),if(float64(value)>=float64(previous_value),float64(value)-float64(previous_value),0.0))
filter not is_null(logical_id)
filter not is_null(path_peer)
make_col edge_key_material:string(labels.logical_id), site_code:string_null(), state_prefix:string("UNK")
make_col path_peer_material:trim(replace_regex(trim(path_peer),/^(Staged_[[:space:]]*)+/, ""))
filter path_peer_material != ""
drop_col logical_id, edge_name
}
@samples <- @raw_paths {
make_col direction:if(metric = "vcePathRxAveLatency" or metric = "vcePathRxLostPktGauge" or metric = "vcePathRxJitterGauge", "RX", "TX"), metric_kind:if(metric = "vcePathRxAveLatency" or metric = "vcePathTxAveLatency", "latency", if(metric = "vcePathRxJitterGauge" or metric = "vcePathTxJitterGauge", "jitter", "loss"))
}
@as_of_event <- @samples {
timechart options(empty_bins:true), 5m, min_event_bucket_index:min(event_bucket_index), max_event_bucket_index:max(event_bucket_index), n_latency_samples:sum(if(metric_kind = "latency" and source_event_time_utc < bin_end_time() and not is_null(value),1,0)), latency_sum_ms:sum(if(metric_kind = "latency" and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),0.0)), n_jitter_samples:sum(if(metric_kind = "jitter" and source_event_time_utc < bin_end_time() and not is_null(value),1,0)), jitter_sum_ms:sum(if(metric_kind = "jitter" and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),0.0)), n_loss_samples:sum(if(metric_kind = "loss" and source_event_time_utc < bin_end_time() and not is_null(loss_increase),1,0)), lost_pkts_total:sum(if(metric_kind = "loss" and source_event_time_utc < bin_end_time() and not is_null(loss_increase),loss_increase,0.0)), group_by(edge_key_material,direction,site_code)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col bucket_index:int_div(int64(bucket_start_utc),300000000000)
filter is_null(min_event_bucket_index) or (min_event_bucket_index=bucket_index and max_event_bucket_index=bucket_index)
drop_col min_event_bucket_index, max_event_bucket_index, bucket_index
fill n_latency_samples:0, n_jitter_samples:0, n_loss_samples:0
make_col avg_latency_ms:if(n_latency_samples > 0, latency_sum_ms/float64(n_latency_samples), float64_null()), avg_jitter_ms:if(n_jitter_samples > 0, jitter_sum_ms/float64(n_jitter_samples), float64_null()), lost_pkts_sum:if(n_loss_samples > 0, lost_pkts_total, float64_null())
drop_col latency_sum_ms, jitter_sum_ms, lost_pkts_total
make_col replay_mode:string("as_of_event"), arrival_cutoff_utc:timestamp_null(), tick_end_utc:bucket_end_utc
}
<- @as_of_event {}
