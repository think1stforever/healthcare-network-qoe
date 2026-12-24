filter int64(DATASTREAM_ID) = ${datastream_id}
// dev, stage and prod send to this datastream, each with its own ingest token;
// only the prod token's rows feed the curated datasets.
filter DATASTREAM_TOKEN_ID = "${prod_token_id}"

make_col records_array: FIELDS."records"
flatten_single records_array
filter string(_c_records_array_value.record_type) = "controlup_citrix_unmapped_clients"

make_col
  collected_at:                   parse_isotime(string(_c_records_array_value.collected_at)),
  interval_start:                 parse_isotime(string(_c_records_array_value.interval_start)),
  interval_end:                   parse_isotime(string(_c_records_array_value.interval_end)),
  measure:                        string(_c_records_array_value.measure),
  client_ip:                      string(_c_records_array_value.client_ip),
  ip_class:                       string(_c_records_array_value.ip_class),
  sessions_connected:             int64(_c_records_array_value.sessions_connected),
  attempts_total:                 int64(_c_records_array_value.attempts_total),
  attempts_failed:                int64(_c_records_array_value.attempts_failed),
  attempts_timed_out_or_canceled: int64(_c_records_array_value.attempts_timed_out_or_canceled),
  attempts_aborted:               int64(_c_records_array_value.attempts_aborted),
  logons_measured:                int64(_c_records_array_value.logons_measured),
  logon_duration_ms_sum:          int64(_c_records_array_value.logon_duration_ms_sum)

filter client_ip != ""

set_valid_from options(max_time_diff:4h), interval_start
make_col _arrived: int64(BUNDLE_TIMESTAMP),
  _position: OBSERVATION_INDEX * 1000000 + int64(replace(replace(_c_records_array_path, "[", ""), "]", ""))
make_col _first_arrival: window(min(_arrived), group_by(measure, client_ip, interval_start, collected_at), frame(back:1m, ahead:1m))
filter _arrived = _first_arrival
make_col _first_position: window(min(_position), group_by(measure, client_ip, interval_start, collected_at), frame(back:1m, ahead:1m))
filter _position = _first_position

make_col row_size: if(measure = "sessions", if_null(sessions_connected, int64(0)), if_null(attempts_total, int64(0)))
make_col snapshot_size: window(sum(row_size), group_by(measure, interval_start, collected_at), frame(back:1m, ahead:1m))
make_col largest_snapshot: window(max(snapshot_size), group_by(measure, interval_start), frame(back:1m, ahead:1m))
filter snapshot_size = largest_snapshot
make_col first_snapshot: window(min(collected_at), group_by(measure, interval_start), frame(back:1m, ahead:1m))
filter collected_at = first_snapshot
pick_col
  interval_start,
  interval_end,
  collected_at,
  measure,
  client_ip,
  ip_class,
  sessions_connected,
  attempts_total,
  attempts_failed,
  attempts_timed_out_or_canceled,
  attempts_aborted,
  logons_measured,
  logon_duration_ms_sum
