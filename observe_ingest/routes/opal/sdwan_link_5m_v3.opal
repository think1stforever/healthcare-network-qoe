@reg_asof <- @reg {
pick_col valid_from:row_start_time(), valid_to:row_end_time(), logicalId, Name, siteCode, edgeState, is_non_production, is_business_partner
make_col valid_from_ns:int64(valid_from), valid_to_ns:int64(valid_to), logical_id:string(logicalId), edge_name:string(Name), raw_site_code:upper(trim(string(siteCode))), d7_asof_ns:int64(parse_isotime("2026-09-14T21:15:00Z"))
filter valid_from_ns <= d7_asof_ns
make_table
make_col latest_valid_from_ns:window(max(valid_from_ns),group_by(logical_id))
filter valid_from_ns=latest_valid_from_ns
filter is_null(valid_to_ns) or valid_to_ns>d7_asof_ns
filter edgeState = "CONNECTED" and is_non_production = false and is_business_partner = false
filter not starts_with(lower(trim(string(edge_name))), "staged_")
}
@scout_sites_asof <- @scout_sites {
pick_col valid_from:row_start_time(), valid_to:row_end_time(), site_code
make_col valid_from_ns:int64(valid_from), valid_to_ns:int64(valid_to), site_code_norm:upper(trim(string(site_code))), d7_asof_ns:int64(parse_isotime("2026-09-14T21:15:00Z"))
filter not is_null(site_code_norm) and valid_from_ns <= d7_asof_ns
make_table
make_col latest_valid_from_ns:window(max(valid_from_ns),group_by(site_code_norm))
filter valid_from_ns=latest_valid_from_ns
filter is_null(valid_to_ns) or valid_to_ns>d7_asof_ns
}
@scout_sites_candidate1 <- @scout_sites_asof {}
@scout_sites_candidate2 <- @scout_sites_asof {}
@edge_map <- @reg_asof {
make_col normalized_edge_name:upper(trim(string(edge_name)))
extract_regex normalized_edge_name, /^(?P<first>[^-]+)(-(?P<second>[^-]+))?/
make_col first_clean:trim(first), second_clean:trim(second)
extract_regex first_clean, /(?P<last_suffix>[^_]+)$/
make_col candidate1:if(contains(first_clean, "_"), last_suffix, if(strlen(first_clean) <= 4 and not is_null(second_clean), second_clean, first_clean)), candidate2:if(contains(first_clean, "_") or strlen(first_clean) <= 4, first_clean, "")
leftjoin on(candidate1 = @scout_sites_candidate1.site_code_norm), scout_candidate1_match:@scout_sites_candidate1.site_code_norm, scout_candidate1_valid_from:@scout_sites_candidate1.valid_from
leftjoin on(candidate2 = @scout_sites_candidate2.site_code_norm), scout_candidate2_match:@scout_sites_candidate2.site_code_norm, scout_candidate2_valid_from:@scout_sites_candidate2.valid_from
make_col scout_name_match:if(not is_null(scout_candidate1_match), scout_candidate1_match, scout_candidate2_match), scout_name_valid_from:if(not is_null(scout_candidate1_match), scout_candidate1_valid_from, scout_candidate2_valid_from)
make_col state_prefix:string("UNK"), edge_eligible:int64(1)
pick_col logical_id, edge_name, raw_site_code, valid_from, valid_to, candidate1, candidate2, scout_name_match, scout_name_valid_from, state_prefix, edge_eligible
}
@raw_links <- @src {
filter starts_with(string(labels.edge_name), "MEHOSP1") or starts_with(string(labels.edge_name), "MECLIN1") or starts_with(string(labels.edge_name), "MEHOSP2") or starts_with(string(labels.edge_name), "MEHOSP3") or starts_with(string(labels.edge_name), "MECLIN2") or starts_with(string(labels.edge_name), "MEOFFC1") or starts_with(string(labels.edge_name), "MECLIN3") or starts_with(string(labels.edge_name), "MECLIN4") or starts_with(string(labels.edge_name), "MECLIN5") or starts_with(string(labels.edge_name), "MECLIN6") or starts_with(string(labels.edge_name), "MECLIN7")
filter starts_with(string(metric), "vceLink")
dedup
make_col source_event_time_utc:row_start_time(), event_bucket_index:int_div(int64(row_start_time()),300000000000), logical_id:string(labels.logical_id), edge_name:string(labels.edge_name), link_name:string(labels.vceLinkName)
make_col sample_arrival_ns:int64(meta.ingestion_timestamp)
make_col previous_value:window(lag(value,1),group_by(metric,logical_id,link_name),order_by(source_event_time_utc)), previous_arrival_ns:window(lag(sample_arrival_ns,1),group_by(metric,logical_id,link_name),order_by(source_event_time_utc))
make_col loss_increase:if(is_null(value) or is_null(previous_value),float64_null(),if(float64(value)>=float64(previous_value),float64(value)-float64(previous_value),0.0))
make_col loss_known_ts:if(is_null(loss_increase) or is_null(sample_arrival_ns) or is_null(previous_arrival_ns),timestamp_null(),from_nanoseconds(if(sample_arrival_ns>=previous_arrival_ns,sample_arrival_ns,previous_arrival_ns)))
filter not is_null(logical_id)
filter not is_null(link_name)
leftjoin on(logical_id=@edge_map.logical_id), edge_eligible:@edge_map.edge_eligible, edge_site_candidate1:@edge_map.candidate1, edge_site_candidate2:@edge_map.candidate2, edge_scout_site_match:@edge_map.scout_name_match, edge_scout_site_valid_from:@edge_map.scout_name_valid_from, edge_raw_site_code:@edge_map.raw_site_code, edge_registry_name:@edge_map.edge_name, edge_valid_from:@edge_map.valid_from, edge_valid_to:@edge_map.valid_to
filter edge_eligible=1
make_col edge_key_material:logical_id, link_name_material:link_name, site_code:string_null(), state_prefix:string("UNK")
drop_col logical_id, edge_name, edge_eligible
}
@as_of_event <- @raw_links {
timechart options(empty_bins:true), 5m, min_event_bucket_index:min(event_bucket_index), max_event_bucket_index:max(event_bucket_index), n_link_success_polls:count_distinct_exact(if(not is_null(value) and source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), n_loss_samples:sum(if((metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and source_event_time_utc < bin_end_time() and not is_null(loss_increase),1,0)), n_latency_samples:sum(if((metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge") and source_event_time_utc < bin_end_time() and not is_null(value),1,0)), n_jitter_samples:sum(if((metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge") and source_event_time_utc < bin_end_time() and not is_null(value),1,0)), latency_p50_ms:percentile(if((metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge") and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),float64_null()),0.5), latency_p95_ms:percentile(if((metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge") and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),float64_null()),0.95), latency_max_ms:max(if((metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge") and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),float64_null())), jitter_p50_ms:percentile(if((metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge") and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),float64_null()),0.5), jitter_p95_ms:percentile(if((metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge") and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),float64_null()),0.95), jitter_max_ms:max(if((metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge") and source_event_time_utc < bin_end_time() and not is_null(value),float64(value),float64_null())), loss_pkts_p50:percentile(if((metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and source_event_time_utc < bin_end_time() and not is_null(loss_increase),loss_increase,float64_null()),0.5), loss_pkts_p95:percentile(if((metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and source_event_time_utc < bin_end_time() and not is_null(loss_increase),loss_increase,float64_null()),0.95), loss_pkts_max:max(if((metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and source_event_time_utc < bin_end_time() and not is_null(loss_increase),loss_increase,float64_null())), group_by(edge_key_material,link_name_material,site_code,edge_site_candidate1,edge_site_candidate2,edge_scout_site_match,edge_scout_site_valid_from,edge_raw_site_code,edge_registry_name,edge_valid_from,edge_valid_to)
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
@as_known_link_polls <- @raw_links {
make_col arrival_ns:int64(meta.ingestion_timestamp)
filter not is_null(arrival_ns)
statsby first_success_arrival_ns:min(if(not is_null(value),arrival_ns,int64_null())), group_by(edge_key_material,link_name_material,site_code,source_event_time_utc,edge_site_candidate1,edge_site_candidate2,edge_scout_site_match,edge_scout_site_valid_from,edge_raw_site_code,edge_registry_name,edge_valid_from,edge_valid_to)
}
@as_known_link_successes <- @as_known_link_polls {
filter not is_null(first_success_arrival_ns)
make_col arrival_bucket_index:int_div(first_success_arrival_ns-1,300000000000)
make_col arrival_bucket_time:from_nanoseconds(arrival_bucket_index*300000000000)
make_col arrival_ts:from_nanoseconds(first_success_arrival_ns)
make_col n_link_success_polls:int64(1), link_roster_seed:int64(0), metric:string_null(), value:float64_null(), loss_increase:float64_null(), loss_known_ts:timestamp_null()
drop_col first_success_arrival_ns
make_event arrival_bucket_time
}
@as_known_link_metrics <- @raw_links {
make_col arrival_ns:int64(meta.ingestion_timestamp), arrival_ts:from_nanoseconds(int64(meta.ingestion_timestamp))
filter not is_null(arrival_ns)
make_col arrival_bucket_index:int_div(arrival_ns-1,300000000000)
make_col arrival_bucket_time:from_nanoseconds(arrival_bucket_index*300000000000)
make_col n_link_success_polls:int64(0), link_roster_seed:int64(0)
set_timestamp options(max_time_diff:24h), arrival_bucket_time
}
@link_roster_seeds <- @raw_links {
filter not is_null(value) and source_event_time_utc < query_start_time()+24h
make_col link_roster_seed:int64(1)
statsby link_roster_seed:max(link_roster_seed), group_by(edge_key_material,link_name_material,site_code,edge_site_candidate1,edge_site_candidate2,edge_scout_site_match,edge_scout_site_valid_from,edge_raw_site_code,edge_registry_name,edge_valid_from,edge_valid_to)
make_col n_link_success_polls:int64(0), arrival_ns:int64_null(), arrival_ts:timestamp_null(), arrival_bucket_index:int64_null(), metric:string_null(), value:float64_null(), loss_increase:float64_null(), loss_known_ts:timestamp_null(), source_event_time_utc:timestamp_null(), roster_seed_time:query_start_time()
make_event roster_seed_time
set_timestamp options(max_time_diff:24h), roster_seed_time
}
@as_known_link_events <- @as_known_link_metrics {
union @as_known_link_successes, @link_roster_seeds
}
@as_known <- @as_known_link_events {
timechart options(empty_bins:true), 5m, min_arrival_bucket_index:min(arrival_bucket_index), max_arrival_bucket_index:max(arrival_bucket_index), link_roster_seed:max(link_roster_seed), n_link_success_polls:sum(if(source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time(),n_link_success_polls,0)), n_loss_samples:sum(if((metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time() and not is_null(loss_increase) and loss_known_ts <= bin_end_time(),1,0)), n_latency_samples:sum(if((metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge") and source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time() and not is_null(value),1,0)), n_jitter_samples:sum(if((metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge") and source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time() and not is_null(value),1,0)), latency_p50_ms:percentile(if((metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge") and source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time() and not is_null(value),float64(value),float64_null()),0.5), latency_p95_ms:percentile(if((metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge") and source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time() and not is_null(value),float64(value),float64_null()),0.95), latency_max_ms:max(if((metric = "vceLinkRxLatencyGauge" or metric = "vceLinkTxLatencyGauge") and source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time() and not is_null(value),float64(value),float64_null())), jitter_p50_ms:percentile(if((metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge") and source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time() and not is_null(value),float64(value),float64_null()),0.5), jitter_p95_ms:percentile(if((metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge") and source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time() and not is_null(value),float64(value),float64_null()),0.95), jitter_max_ms:max(if((metric = "vceLinkRxJitterGauge" or metric = "vceLinkTxJitterGauge") and source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time() and not is_null(value),float64(value),float64_null())), loss_pkts_p50:percentile(if((metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time() and not is_null(loss_increase) and loss_known_ts <= bin_end_time(),loss_increase,float64_null()),0.5), loss_pkts_p95:percentile(if((metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time() and not is_null(loss_increase) and loss_known_ts <= bin_end_time(),loss_increase,float64_null()),0.95), loss_pkts_max:max(if((metric = "vceLinkRxLostPktGauge" or metric = "vceLinkTxLostPktGauge") and source_event_time_utc < bin_end_time() and arrival_ts <= bin_end_time() and not is_null(loss_increase) and loss_known_ts <= bin_end_time(),loss_increase,float64_null())), group_by(edge_key_material,link_name_material,site_code,edge_site_candidate1,edge_site_candidate2,edge_scout_site_match,edge_scout_site_valid_from,edge_raw_site_code,edge_registry_name,edge_valid_from,edge_valid_to)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col bucket_index:int_div(int64(bucket_start_utc),300000000000)
filter is_null(min_arrival_bucket_index) or (min_arrival_bucket_index=bucket_index and max_arrival_bucket_index=bucket_index)
drop_col min_arrival_bucket_index, max_arrival_bucket_index, bucket_index
fill n_link_success_polls:0, n_loss_samples:0, n_latency_samples:0, n_jitter_samples:0
make_col loss_p50_pct:float64_null(), loss_p95_pct:float64_null(), loss_max_pct:float64_null()
make_col replay_mode:string("as_known"), arrival_cutoff_utc:bucket_end_utc
make_col link_up:if(n_link_success_polls>0,true,false), link_silent:if(n_link_success_polls>0,false,true)
make_col link_roster_seen:window(max(if(n_link_success_polls>0 or link_roster_seed>0,1,0)),group_by(edge_key_material,link_name_material),order_by(bucket_end_utc),frame(start:query_start_time()))
filter link_roster_seen>0
make_col tick_end_utc:bucket_end_utc
}
<- @as_of_event {
union @as_known
}
