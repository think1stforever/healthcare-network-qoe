@history <- @reg_history {
pick_col valid_from:row_start_time(), valid_to:row_end_time(), logicalId, Name
make_col logical_id:string(logicalId), edge_name:string(Name)
make_table
pick_col logical_id, edge_name, valid_from, valid_to
}
<- @history {}
