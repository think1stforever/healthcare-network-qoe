filter int64(DATASTREAM_ID) = ${datastream_id}
// dev, stage and prod send to this datastream, each with its own ingest token;
// only the prod token's rows feed the curated datasets.
filter DATASTREAM_TOKEN_ID = "${prod_token_id}"

make_col records_array: FIELDS."records"
flatten_single records_array
filter string(_c_records_array_value.record_type) = "controlup_citrix_connection_attempts"

make_col
  collected_at:                   parse_isotime(string(_c_records_array_value.collected_at)),
  interval_start:                 parse_isotime(string(_c_records_array_value.interval_start)),
  interval_end:                   parse_isotime(string(_c_records_array_value.interval_end)),
  site_code:                      string(_c_records_array_value.site_code),
  attempts_total:                 int64(_c_records_array_value.attempts_total),
  attempts_succeeded:             int64(_c_records_array_value.attempts_succeeded),
  attempts_failed:                int64(_c_records_array_value.attempts_failed),
  attempts_timed_out_or_canceled: int64(_c_records_array_value.attempts_timed_out_or_canceled),
  attempts_aborted:               int64(_c_records_array_value.attempts_aborted),
  attempts_other:                 int64(_c_records_array_value.attempts_other),
  failure_stages:                 string(_c_records_array_value.failure_stages),
  failure_categories:             string(_c_records_array_value.failure_categories),
  logons_measured:                int64(_c_records_array_value.logons_measured),
  logon_duration_ms_sum:          int64(_c_records_array_value.logon_duration_ms_sum)

filter site_code != ""

// The collector re-sends each 5-minute bucket for 2 hours: late rows grow it and rolled-out rows shrink it.
// Rows of one bucket share the valid_from of the bucket start; keep the one with the largest attempts_total.
set_valid_from options(max_time_diff:4h), interval_start
make_col largest_total: window(max(attempts_total), group_by(site_code, interval_start), frame(back:1m, ahead:1m))
filter attempts_total = largest_total
make_col most_logons: window(max(if_null(logons_measured, int64(-1))), group_by(site_code, interval_start), frame(back:1m, ahead:1m))
filter if_null(logons_measured, int64(-1)) = most_logons
make_col first_collected: window(min(collected_at), group_by(site_code, interval_start), frame(back:1m, ahead:1m))
filter collected_at = first_collected
make_col _arrived: int64(BUNDLE_TIMESTAMP),
  _position: OBSERVATION_INDEX * 1000000 + int64(replace(replace(_c_records_array_path, "[", ""), "]", ""))
make_col _first_arrival: window(min(_arrived), group_by(site_code, interval_start), frame(back:1m, ahead:1m))
filter _arrived = _first_arrival
make_col _first_position: window(min(_position), group_by(site_code, interval_start), frame(back:1m, ahead:1m))
filter _position = _first_position

pick_col
  interval_start,
  interval_end,
  collected_at,
  site_code,
  attempts_total,
  attempts_succeeded,
  attempts_failed,
  attempts_timed_out_or_canceled,
  attempts_aborted,
  attempts_other,
  failure_stages,
  failure_categories,
  logons_measured,
  logon_duration_ms_sum
