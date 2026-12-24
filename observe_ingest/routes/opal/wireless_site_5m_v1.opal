@as_of_event <- @src {
filter site_code = "MECLIN8" or site_code = "MECLIN9" or site_code = "MECLN10" or site_code = "MECLN11" or site_code = "MECLN12" or site_code = "MECLN13" or site_code = "MEHOSP1" or site_code = "MECLIN1" or site_code = "MEDIAG1" or site_code = "MEDIAG2" or site_code = "MECLN14" or site_code = "MEHOSP2" or site_code = "MECLN15" or site_code = "MEHOSP3" or site_code = "MECLIN2" or site_code = "MEOFFC1" or site_code = "MECLIN3" or site_code = "MECLIN4" or site_code = "MECLIN5" or site_code = "MECLIN6" or site_code = "MECLIN7"
make_col event_bucket_index:int_div(int64(row_start_time()),300000000000)
timechart options(empty_bins:true), 5m, min_event_bucket_index:min(event_bucket_index), max_event_bucket_index:max(event_bucket_index), n_site_samples:count(), ap_device_count:last(ap_device_count), ap_device_good_health_count:last(ap_device_good_health_count), client_count:last(client_count), client_health_good_count:last(client_good_health_count), client_health_pct:last(client_health_pct), wireless_client_count:last(wireless_client_count), wireless_client_good_health_count:last(wireless_client_good_health_count), wireless_client_health_pct:last(wireless_client_health_pct), client_data_usage_bytes:last(client_data_usage_bytes), network_device_count:last(network_device_count), network_device_good_health_count:last(network_device_good_health_count), issue_count:last(issue_count), p1_issue_count:last(p1_issue_count), p2_issue_count:last(p2_issue_count), group_by(site_code)
make_col bucket_start_utc:row_start_time(), bucket_end_utc:row_end_time()
make_col bucket_index:int_div(int64(bucket_start_utc),300000000000)
filter is_null(min_event_bucket_index) or (min_event_bucket_index=bucket_index and max_event_bucket_index=bucket_index)
drop_col min_event_bucket_index, max_event_bucket_index, bucket_index
fill n_site_samples:0
make_col tick_end_utc:bucket_end_utc, replay_mode:string("as_of_event"), arrival_cutoff_utc:timestamp_null()
}
<- @as_of_event {}
