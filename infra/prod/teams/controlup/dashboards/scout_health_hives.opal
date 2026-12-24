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
@active <- @http {
  union @gateway, @storefront, @entra, @teams, @mail, @dns, @ping, @traceroute, @shell, @siteload, @web
  make_col scout_key:if(strlen(coalesce(parent_scout_id, "")) > 0, parent_scout_id, scout_id)
  make_col age:query_end_time() - valid_from
  statsby results_3h:sum(if(age <= 3h, 1, 0)), window_results:count(), last_result:max(valid_from), group_by(scout_key)
}

@hive <- @"Hive" {
  filter_last true
  statsby hive_name:any_not_null(name), group_by(hive_id, hive_type)
}

@scouts <- @"Scouts" {
  filter_last approved = true and enabled = true and status = "online"
  statsby scout_name:any_not_null(scout_name), sub_type:any_not_null(sub_type), hives:any_not_null(hives), group_by(scout_id)
}

@scout_hive <- @scouts {
  flatten_single hives
  make_col hive_id:int64(_c_hives_value.id), hive_type:lower(string(_c_hives_value.kind))
  leftjoin on(hive_id = @hive.hive_id and hive_type = @hive.hive_type), hive_name:@hive.hive_name
  make_col hive_name:coalesce(hive_name, string(hive_id))
  leftjoin on(scout_id = @active.scout_key), results_3h:@active.results_3h, last_result:@active.last_result
  make_col results_3h:coalesce(results_3h, 0)
}
<- @scout_hive {
  statsby scouts:count(), silent:sum(if(results_3h = 0, 1, 0)), last_result:max(last_result), hive_name:any_not_null(hive_name), group_by(hive_type, hive_id)
  make_col last_result_utc:if(is_null(last_result), "none in the time range", format_time(last_result, "YYYY-MM-DD HH24:MI:SS"))
  sort desc(silent), asc(hive_name), asc(hive_type), asc(hive_id)
  pick_col "Hive":hive_name, "Hive type":hive_type, "Hive ID":hive_id, "Scouts":scouts, "Silent Scouts":silent, "Newest result (UTC)":last_result_utc
}