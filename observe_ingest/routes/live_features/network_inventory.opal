@rows <- @src {
{{SCOPE_FILTER}}
pick_col valid_from_utc:row_start_time(), valid_to_utc:row_end_time(), logicalId, Name, siteCode, edgeState, is_non_production, is_business_partner
make_table
make_col logical_id:string(logicalId), edge_name:string(Name), site_code:string(siteCode), edge_state:string(edgeState)
}
<- @rows {}
