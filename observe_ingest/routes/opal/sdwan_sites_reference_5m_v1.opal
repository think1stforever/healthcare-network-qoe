@site_history <- @sites {
pick_col valid_from:row_start_time(), valid_to:row_end_time(), site_code
make_col site_code_norm:upper(trim(string(site_code)))
filter not is_null(site_code_norm)
make_table
pick_col site_code_norm, valid_from, valid_to
}
<- @site_history {}
