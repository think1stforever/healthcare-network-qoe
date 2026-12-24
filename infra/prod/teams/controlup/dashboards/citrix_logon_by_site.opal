make_col newest: window(max(interval_start))
filter interval_start > newest - 1h
filter not is_null(logons_measured)
statsby logons:sum(logons_measured), logon_ms:sum(logon_duration_ms_sum), data_from:min(interval_start), data_to:max(interval_end), group_by(site_code)
filter logons > 0
lookup site_code=@Sites.site_code, sdwan_site_name:@Sites.site_name, region:@Sites.region
make_col site:if(site_code = "unmapped", "Unmapped (home, public and VPN)", if_null(sdwan_site_name, site_code))
make_col average:round(float64(logon_ms) / float64(logons) / 1000.0, 1)
pick_col "Site":site, "Site code":site_code, "Region":region, "Average logon duration (s)":average, "Logons":logons, "Data from (PT)":format_time(data_from, "YYYY-MM-DD HH24:MI", "America/Los_Angeles"), "Data to (PT)":format_time(data_to, "YYYY-MM-DD HH24:MI", "America/Los_Angeles")
sort desc(@."Average logon duration (s)")
