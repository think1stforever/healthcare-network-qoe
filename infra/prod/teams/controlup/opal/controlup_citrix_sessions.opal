filter int64(DATASTREAM_ID) = ${datastream_id}
// dev, stage and prod send to this datastream, each with its own ingest token;
// only the prod token's rows feed the curated datasets.
filter DATASTREAM_TOKEN_ID = "${prod_token_id}"

make_col records_array: FIELDS."records"
flatten_single records_array
filter string(_c_records_array_value.record_type) = "controlup_citrix_sessions"

make_col
  collected_at:               parse_isotime(string(_c_records_array_value.collected_at)),
  interval_start:             parse_isotime(string(_c_records_array_value.interval_start)),
  interval_end:               parse_isotime(string(_c_records_array_value.interval_end)),
  site_code:                  string(_c_records_array_value.site_code),
  sessions_connected:         int64(_c_records_array_value.sessions_connected),
  sessions_without_client_ip: int64(_c_records_array_value.sessions_without_client_ip)

filter site_code != ""
set_valid_from options(max_time_diff:4h), interval_end
make_col first_collected: window(min(collected_at), group_by(site_code, interval_end), frame(back:1m, ahead:1m))
filter collected_at = first_collected
make_col _arrived: int64(BUNDLE_TIMESTAMP),
  _position: OBSERVATION_INDEX * 1000000 + int64(replace(replace(_c_records_array_path, "[", ""), "]", ""))
make_col _first_arrival: window(min(_arrived), group_by(site_code, interval_end), frame(back:1m, ahead:1m))
filter _arrived = _first_arrival
make_col _first_position: window(min(_position), group_by(site_code, interval_end), frame(back:1m, ahead:1m))
filter _position = _first_position

pick_col
  interval_end,
  interval_start,
  collected_at,
  site_code,
  sessions_connected,
  sessions_without_client_ip
