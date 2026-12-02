filter response !~ <NOERROR> and response !~ <"NXDOMAIN">
extract_regex query, /^(?P<DNS_Record>[^ ]+) (?P<IN>IN) /
make_col response:split_part(response," ",0)
timechart 1m, record_count:count(), group_by(DNS_Record, response)
make_metric record_count, tags(DNS_Record, response)