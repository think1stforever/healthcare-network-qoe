filter not is_null(failure_categories)
make_col category_pairs: parse_json(failure_categories)
flatten_leaves category_pairs
make_col code: replace_regex(string(_c_category_pairs_path), /[\[\]'"]/, ""), category_count: int64(_c_category_pairs_value)
make_col total: window(sum(category_count))
statsby failures:sum(category_count), total:max(total), group_by(code)
make_col reason:if(code = "1", "Client Connection Failure", if(code = "2", "Machine Failure", if(code = "3", "No Capacity Available", if(code = "4", "No Licenses Available", if(code = "5", "Configuration Issue", if(code = "7", "Unclassified", if(code = "8", "ControlUp Correlated", concat_strings("Code ", code))))))))
pick_col "Failure reason":reason, "Failures":failures, "Share (%)":round(100.0 * float64(failures) / float64(total), 1)
sort desc(@."Failures")
