make_event
timechart 30m, caller_site:any_not_null(caller_site_coded), callee_site:any_not_null(callee_site_coded), grade:any_not_null(qoe_grade), call_score:avg(avg_qoe_score), group_by(call_id)
make_col sites:if(is_null(callee_site) or callee_site = caller_site, make_array(caller_site), if(is_null(caller_site), make_array(callee_site), make_array(caller_site, callee_site)))
flatten_single sites
make_col site_code:string(_c_sites_value)
filter not is_null(site_code) and site_code != ""
make_col is_poor:grade = "Poor" or grade = "Critical", is_unknown:grade = "Unknown", is_caller:site_code = caller_site
timechart 30m, calls:count(), caller_calls:sum(if(is_caller, 1, 0)), poor_calls:sum(if(is_poor, 1, 0)), unknown_calls:sum(if(is_unknown, 1, 0)), avg_qoe_score:avg(call_score), group_by(site_code)
make_col poor_call_pct:100.0 * float64(poor_calls) / float64(calls), unknown_pct:100.0 * float64(unknown_calls) / float64(calls)
lookup on(site_code = @"Sites".site_code), site_region:@"Sites".region, site_type:@"Sites".site_type
