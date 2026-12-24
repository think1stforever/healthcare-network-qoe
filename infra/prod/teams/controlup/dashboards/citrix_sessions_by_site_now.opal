make_col newest: window(max(interval_end))
filter interval_end = newest
make_col total: window(sum(sessions_connected))
lookup site_code=@Sites.site_code, sdwan_site_name:@Sites.site_name, region:@Sites.region
make_col site:if(site_code = "unmapped", "Unmapped (home, public and VPN)", if_null(sdwan_site_name, site_code))
make_col share:round(100.0 * float64(sessions_connected) / float64(total), 2)
statsby sessions:sum(sessions_connected), share:sum(share), without_client_ip:sum(sessions_without_client_ip), data_time:max(interval_end), group_by(site, site_code, region)
pick_col "Site":site, "Site code":site_code, "Region":region, "Sessions Connected":sessions, "Share of all sessions (%)":share, "Sessions without client IP":without_client_ip, "Data time (PT)":format_time(data_time, "YYYY-MM-DD HH24:MI", "America/Los_Angeles")
sort desc(@."Sessions Connected")
