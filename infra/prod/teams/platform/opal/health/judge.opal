make_col slot_index:if(starts_with(slot, "we"), 24, 0) + int64(substring(slot, 2, 2))
make_col baseline_value:if(is_null(history_text), float64_null(), coalesce(slot_value, 0.0)),
  slot_history:if(is_null(history_text), int64_null(), int64(substring(history_text, slot_index * 3, 3)))
make_col baseline_ready:not is_null(baseline_value) and coalesce(slot_history, 0) >= min_history_buckets
make_col normal_limit:if(baseline_ready, if(lower_is_bad, baseline_value * baseline_factor - delta_pct, baseline_value * baseline_factor + delta_pct), float64_null())
make_col threshold:if(lower_is_bad, normal_limit, if(baseline_ready and normal_limit > floor, normal_limit, floor))
make_col state:case(tests < min_samples, "no_data", lower_is_bad and monitored and baseline_ready and baseline_value >= floor and value <= normal_limit, "bad", lower_is_bad and baseline_ready and normal_limit > 0 and value <= normal_limit, "degraded", lower_is_bad, "ok", monitored and baseline_ready and value >= threshold, "bad", baseline_ready and normal_limit > 0 and value >= normal_limit, "degraded", true, "ok")
