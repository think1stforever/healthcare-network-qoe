@rows <- @src {
{{SCOPE_FILTER}}
filter starts_with(string(metric), "vcePath") or starts_with(string(metric), "vceLink")
pick_col exact_sample_event_time_utc:row_start_time(), metric, labels, value
dedup
make_col source_event_time_utc:exact_sample_event_time_utc, logical_id:string(labels.logical_id), series_labels:string(labels)
statsby multiplicity:count(), distinct_values:count_distinct_exact(string(value)), null_samples:sum(if(is_null(value),1,0)), group_by(logical_id,metric,series_labels,source_event_time_utc)
}
<- @rows {
statsby source_series_times:count(), repeated_series_times:sum(if(multiplicity>1,1,0)), conflicting_series_times:sum(if(distinct_values>1 or (null_samples>0 and null_samples<multiplicity),1,0)), mixed_null_nonnull_series_times:sum(if(null_samples>0 and null_samples<multiplicity,1,0)), max_multiplicity:max(multiplicity), group_by(logical_id)
}
