@gateway <- @"Citrix_Gateway" { pick_col valid_from:row_start_time(), scout_id, parent_scout_id, test_type:"Citrix_Gateway" }
@storefront <- @"Citrix_Storefront" { pick_col valid_from:row_start_time(), scout_id, parent_scout_id, test_type:"Citrix_Storefront" }
@entra <- @"Entra_ID" { pick_col valid_from:row_start_time(), scout_id, parent_scout_id, test_type:"Entra_ID" }
@teams <- @"MS_Teams" { pick_col valid_from:row_start_time(), scout_id, parent_scout_id, test_type:"MS_Teams" }
@mail <- @"Mail" { pick_col valid_from:row_start_time(), scout_id, parent_scout_id, test_type:"Mail" }
@dns <- @"Net_DNS" { pick_col valid_from:row_start_time(), scout_id, parent_scout_id, test_type:"Net_DNS" }
@http <- @"Net_HTTP" { pick_col valid_from:row_start_time(), scout_id, parent_scout_id, test_type:"Net_HTTP" }
@ping <- @"Net_Ping" { pick_col valid_from:row_start_time(), scout_id, parent_scout_id, test_type:"Net_Ping" }
@traceroute <- @"Net_Traceroute" { pick_col valid_from:row_start_time(), scout_id, parent_scout_id, test_type:"Net_Traceroute" }
@shell <- @"Shell" { pick_col valid_from:row_start_time(), scout_id, parent_scout_id, test_type:"Shell" }
@siteload <- @"Site_Load" { pick_col valid_from:row_start_time(), scout_id, parent_scout_id, test_type:"Site_Load" }
@web <- @"Web_Transactions" { pick_col valid_from:row_start_time(), scout_id, parent_scout_id, test_type:"Web_Transactions" }
@all <- @http {
  union @gateway, @storefront, @entra, @teams, @mail, @dns, @ping, @traceroute, @shell, @siteload, @web
}

<- @all {
  timechart options(empty_bins:true), 1h, results:count(), group_by()
  pick_col _c_valid_from, _c_valid_to, "Results per hour":coalesce(results, 0)
}