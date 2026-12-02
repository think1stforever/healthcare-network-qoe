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
make_col site_code:scout_name_match, resolution_method:if(not is_null(scout_name_match),"scout_site_code","unresolved")
make_col state_prefix_candidate:upper(substring(string(site_code),0,2))
make_col state_prefix:if(not is_null(state_prefix_candidate) and match_regex(state_prefix_candidate,/^(AL|AK|AZ|AR|CA|CO|CT|DE|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|MO|MT|NE|NV|NH|NJ|NM|NY|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|DC)$/),state_prefix_candidate,"UNK"), edge_eligible:int64(1)
pick_col logical_id, edge_name, raw_site_code, valid_from, valid_to, candidate1, candidate2, scout_name_match, scout_name_valid_from, site_code, state_prefix, resolution_method, edge_eligible
}

@raw_scoped <- @src {
filter starts_with(string(labels.edge_name), "MEHOSP1") or starts_with(string(labels.edge_name), "MECLIN1") or starts_with(string(labels.edge_name), "MEHOSP2") or starts_with(string(labels.edge_name), "MEHOSP3") or starts_with(string(labels.edge_name), "MECLIN2") or starts_with(string(labels.edge_name), "MEOFFC1") or starts_with(string(labels.edge_name), "MECLIN3") or starts_with(string(labels.edge_name), "MECLIN4") or starts_with(string(labels.edge_name), "MECLIN5") or starts_with(string(labels.edge_name), "MECLIN6") or starts_with(string(labels.edge_name), "MECLIN7")
filter starts_with(string(metric), "vcePath") or starts_with(string(metric), "vceLink")
dedup
make_col source_event_time_utc:row_start_time(), event_ns:int64(row_start_time()), event_bucket_index:int_div(int64(row_start_time()),300000000000), logical_id:string(labels.logical_id), edge_name:string(labels.edge_name)
filter not is_null(logical_id)
leftjoin on(logical_id=@edge_map.logical_id), edge_site_code:@edge_map.site_code, edge_state_prefix:@edge_map.state_prefix, edge_eligible:@edge_map.edge_eligible, edge_site_candidate1:@edge_map.candidate1, edge_site_candidate2:@edge_map.candidate2, edge_scout_site_match:@edge_map.scout_name_match, edge_scout_site_valid_from:@edge_map.scout_name_valid_from, edge_raw_site_code:@edge_map.raw_site_code, edge_registry_name:@edge_map.edge_name, edge_valid_from:@edge_map.valid_from, edge_valid_to:@edge_map.valid_to
filter edge_eligible=1
make_col edge_key_material:logical_id, site_code:edge_site_code, state_prefix:edge_state_prefix, success_row:if(not is_null(value),1,0), null_placeholder_row:if(is_null(value),1,0)
drop_col logical_id, edge_name, edge_site_code, edge_state_prefix, edge_eligible
}
@as_of_event <- @raw_scoped {
timechart options(empty_bins:true), 5m, min_event_bucket_index:min(event_bucket_index), max_event_bucket_index:max(event_bucket_index), n_success_polls:count_distinct_exact(if(success_row=1 and source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), n_null_placeholder_rows:sum(if(null_placeholder_row=1 and source_event_time_utc < bin_end_time(),1,0)), bucket_last_success_ts_utc:max(if(success_row=1 and source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), bucket_last_poll_ts_utc:max(if(source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), group_by(edge_key_material,site_code,state_prefix,edge_site_candidate1,edge_site_candidate2,edge_scout_site_match,edge_scout_site_valid_from,edge_raw_site_code,edge_registry_name,edge_valid_from,edge_valid_to)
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
@as_known_polls <- @raw_scoped {
make_col arrival_ns:int64(meta.ingestion_timestamp)
filter not is_null(arrival_ns)
statsby first_success_arrival_ns:min(if(success_row=1,arrival_ns,int64_null())), first_poll_arrival_ns:min(arrival_ns), group_by(edge_key_material,site_code,state_prefix,source_event_time_utc,edge_site_candidate1,edge_site_candidate2,edge_scout_site_match,edge_scout_site_valid_from,edge_raw_site_code,edge_registry_name,edge_valid_from,edge_valid_to)
}
@as_known_observations <- @as_known_polls {
make_col arrival_bucket_index:int_div(first_poll_arrival_ns-1,300000000000)
make_col arrival_bucket_time:from_nanoseconds(arrival_bucket_index*300000000000)
make_col n_success_polls:int64(0), n_null_placeholder_rows:int64(0), bucket_last_success_ts_utc:timestamp_null(), bucket_last_poll_ts_utc:source_event_time_utc
drop_col first_success_arrival_ns, first_poll_arrival_ns
make_event arrival_bucket_time
}
@as_known_successes <- @as_known_polls {
filter not is_null(first_success_arrival_ns)
make_col arrival_bucket_index:int_div(first_success_arrival_ns-1,300000000000)
make_col arrival_bucket_time:from_nanoseconds(arrival_bucket_index*300000000000)
make_col n_success_polls:int64(1), n_null_placeholder_rows:int64(0), bucket_last_success_ts_utc:source_event_time_utc, bucket_last_poll_ts_utc:source_event_time_utc
drop_col first_success_arrival_ns, first_poll_arrival_ns
make_event arrival_bucket_time
}
@as_known_placeholders <- @raw_scoped {
make_col arrival_ns:int64(meta.ingestion_timestamp)
filter null_placeholder_row=1 and not is_null(arrival_ns)
make_col arrival_bucket_index:int_div(arrival_ns-1,300000000000)
make_col arrival_bucket_time:from_nanoseconds(arrival_bucket_index*300000000000)
make_col n_success_polls:int64(0), n_null_placeholder_rows:int64(1), bucket_last_success_ts_utc:timestamp_null(), bucket_last_poll_ts_utc:source_event_time_utc
drop_col arrival_ns, event_ns, event_bucket_index, success_row, null_placeholder_row
set_timestamp options(max_time_diff:24h), arrival_bucket_time
}
@as_known_events <- @as_known_observations {
union @as_known_successes, @as_known_placeholders
}
@as_known <- @as_known_events {
timechart options(empty_bins:true), 5m, min_arrival_bucket_index:min(arrival_bucket_index), max_arrival_bucket_index:max(arrival_bucket_index), n_success_polls:sum(if(source_event_time_utc < bin_end_time(),n_success_polls,0)), n_null_placeholder_rows:sum(if(source_event_time_utc < bin_end_time(),n_null_placeholder_rows,0)), bucket_last_success_ts_utc:max(if(n_success_polls>0 and source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), bucket_last_poll_ts_utc:max(if(source_event_time_utc < bin_end_time(),source_event_time_utc,timestamp_null())), group_by(edge_key_material,site_code,state_prefix,edge_site_candidate1,edge_site_candidate2,edge_scout_site_match,edge_scout_site_valid_from,edge_raw_site_code,edge_registry_name,edge_valid_from,edge_valid_to)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col bucket_index:int_div(int64(bucket_start_utc),300000000000)
filter is_null(min_arrival_bucket_index) or (min_arrival_bucket_index=bucket_index and max_arrival_bucket_index=bucket_index)
drop_col min_arrival_bucket_index, max_arrival_bucket_index, bucket_index
fill n_success_polls:0, n_null_placeholder_rows:0
make_col replay_mode:string("as_known"), arrival_cutoff_utc:bucket_end_utc
make_col last_success_cumulative:window(max(bucket_last_success_ts_utc),group_by(edge_key_material),order_by(bucket_end_utc),frame(start:query_start_time()))
make_col last_poll_cumulative:window(max(bucket_last_poll_ts_utc),group_by(edge_key_material),order_by(bucket_end_utc),frame(start:query_start_time()))
make_col latest_poll_outcome:case(is_null(bucket_last_poll_ts_utc),"NO_ROW",not is_null(last_success_cumulative) and last_poll_cumulative<=last_success_cumulative,"SUCCESS",not is_null(last_success_cumulative),"MIXED",true,"FAILED_WITH_PLACEHOLDER")
make_col age_all_s:if(not is_null(last_success_cumulative),int64((bucket_end_utc-last_success_cumulative)/1s),int64_null())
make_col last_success_ts_utc:if(not is_null(last_success_cumulative) and age_all_s<=86400,last_success_cumulative,timestamp_null()), age_s:if(not is_null(age_all_s) and age_all_s<=86400,age_all_s,int64_null()), tick_end_utc:bucket_end_utc
drop_col last_poll_cumulative
}
<- @as_of_event {
union @as_known
}
