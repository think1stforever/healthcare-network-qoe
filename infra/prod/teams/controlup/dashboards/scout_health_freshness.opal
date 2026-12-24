@gateway <- @"Citrix_Gateway" {
  pick_col valid_from:row_start_time()
  statsby newest:max(valid_from)
  make_col test_type:"Citrix_Gateway"
}
@storefront <- @"Citrix_Storefront" {
  pick_col valid_from:row_start_time()
  statsby newest:max(valid_from)
  make_col test_type:"Citrix_Storefront"
}
@entra <- @"Entra_ID" {
  pick_col valid_from:row_start_time()
  statsby newest:max(valid_from)
  make_col test_type:"Entra_ID"
}
@teams <- @"MS_Teams" {
  pick_col valid_from:row_start_time()
  statsby newest:max(valid_from)
  make_col test_type:"MS_Teams"
}
@mail <- @"Mail" {
  pick_col valid_from:row_start_time()
  statsby newest:max(valid_from)
  make_col test_type:"Mail"
}
@dns <- @"Net_DNS" {
  pick_col valid_from:row_start_time()
  statsby newest:max(valid_from)
  make_col test_type:"Net_DNS"
}
@http <- @"Net_HTTP" {
  pick_col valid_from:row_start_time()
  statsby newest:max(valid_from)
  make_col test_type:"Net_HTTP"
}
@ping <- @"Net_Ping" {
  pick_col valid_from:row_start_time()
  statsby newest:max(valid_from)
  make_col test_type:"Net_Ping"
}
@traceroute <- @"Net_Traceroute" {
  pick_col valid_from:row_start_time()
  statsby newest:max(valid_from)
  make_col test_type:"Net_Traceroute"
}
@shell <- @"Shell" {
  pick_col valid_from:row_start_time()
  statsby newest:max(valid_from)
  make_col test_type:"Shell"
}
@siteload <- @"Site_Load" {
  pick_col valid_from:row_start_time()
  statsby newest:max(valid_from)
  make_col test_type:"Site_Load"
}
@web <- @"Web_Transactions" {
  pick_col valid_from:row_start_time()
  statsby newest:max(valid_from)
  make_col test_type:"Web_Transactions"
}
@all <- @gateway {
  union @storefront, @entra, @teams, @mail, @dns, @http, @ping, @traceroute, @shell, @siteload, @web
}

<- @all {
  make_col age_min:float64(query_end_time() - newest) / 60000000000.0
  make_col newest_utc:if(is_null(newest), "none in the time range", format_time(newest, "YYYY-MM-DD HH24:MI:SS"))
  make_col sort_age:coalesce(age_min, 1000000000.0)
  sort desc(sort_age), asc(test_type)
  pick_col "Test type":test_type, "Newest result (UTC)":newest_utc, "Age (min)":round(age_min, 1)
}
