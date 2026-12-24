make_col records_array: FIELDS."records"

flatten_single records_array

make_col
  call_id:            string(_c_records_array_value."id"),
  call_type:          string(_c_records_array_value."type"),
  call_version:       int64(_c_records_array_value."version"),
  call_start:         parse_timestamp(_c_records_array_value."startDateTime", "YYYY-MM-DD\"T\"HH24:MI:SS.FF7\"Z\""),
  call_end:           parse_timestamp(_c_records_array_value."endDateTime", "YYYY-MM-DD\"T\"HH24:MI:SS.FF7\"Z\""),
  call_last_modified: string(_c_records_array_value."lastModifiedDateTime"),
  call_modalities:    string(_c_records_array_value."modalities"),
  sessions_raw:       _c_records_array_value."sessions"

make_col
  call_duration:      duration(call_start, call_end)

drop_col _c_records_array_path, _c_records_array_value, _c_records_array_flattenid, FIELDS

flatten_single sessions_raw

make_col
  session_id:             string(_c_sessions_raw_value."id"),
  session_start:          string(_c_sessions_raw_value."startDateTime"),
  session_end:            string(_c_sessions_raw_value."endDateTime"),
  caller_name:            string(_c_sessions_raw_value."caller"."name"),
  caller_platform:        string(_c_sessions_raw_value."caller"."userAgent"."platform"),
  caller_product_family:  string(_c_sessions_raw_value."caller"."userAgent"."productFamily"),
  caller_cpu_name:        string(_c_sessions_raw_value."caller"."cpuName"),
  caller_cpu_cores:       int64(_c_sessions_raw_value."caller"."cpuCoresCount"),
  caller_cpu_speed_mhz:   int64(_c_sessions_raw_value."caller"."cpuProcessorSpeedInMhz"),
  callee_name:            string(_c_sessions_raw_value."callee"."name"),
  callee_platform:        string(_c_sessions_raw_value."callee"."userAgent"."platform"),
  callee_product_family:  string(_c_sessions_raw_value."callee"."userAgent"."productFamily"),
  segments_raw:           _c_sessions_raw_value."segments"

drop_col _c_sessions_raw_path, _c_sessions_raw_value, _c_sessions_raw_flattenid

flatten_single segments_raw

make_col
  segment_id:    string(_c_segments_raw_value."id"),
  segment_start: string(_c_segments_raw_value."startDateTime"),
  segment_end:   string(_c_segments_raw_value."endDateTime"),
  media_raw:     _c_segments_raw_value."media"

drop_col _c_segments_raw_path, _c_segments_raw_value, _c_segments_raw_flattenid

flatten_single media_raw

make_col
  media_label:                  string(_c_media_raw_value."label"),
  streams_raw:                  _c_media_raw_value."streams",

  caller_ip_raw:                string(_c_media_raw_value."callerNetwork"."ipAddress"),
  caller_reflexive_ip:          string(_c_media_raw_value."callerNetwork"."reflexiveIPAddress"),
  caller_relay_ip:              string(_c_media_raw_value."callerNetwork"."relayIPAddress"),
  caller_subnet:                string(_c_media_raw_value."callerNetwork"."subnet"),
  caller_connection_type:       string(_c_media_raw_value."callerNetwork"."connectionType"),
  caller_transport:             string(_c_media_raw_value."callerNetwork"."networkTransportProtocol"),
  caller_link_speed_bps:        int64(_c_media_raw_value."callerNetwork"."linkSpeed"),
  caller_mac:                   string(_c_media_raw_value."callerNetwork"."macAddress"),

  callee_ip_raw:                string(_c_media_raw_value."calleeNetwork"."ipAddress"),
  callee_reflexive_ip:          string(_c_media_raw_value."calleeNetwork"."reflexiveIPAddress"),
  callee_relay_ip:              string(_c_media_raw_value."calleeNetwork"."relayIPAddress"),
  callee_subnet:                string(_c_media_raw_value."calleeNetwork"."subnet"),
  callee_connection_type:       string(_c_media_raw_value."calleeNetwork"."connectionType"),
  callee_transport:             string(_c_media_raw_value."calleeNetwork"."networkTransportProtocol"),
  callee_link_speed_bps:        int64(_c_media_raw_value."calleeNetwork"."linkSpeed"),
  callee_mac:                   string(_c_media_raw_value."calleeNetwork"."macAddress"),

  caller_capture_device:        string(_c_media_raw_value."callerDevice"."captureDeviceName"),
  caller_render_device:         string(_c_media_raw_value."callerDevice"."renderDeviceName"),
  caller_sent_signal_level:     int64(_c_media_raw_value."callerDevice"."sentSignalLevel"),
  caller_recv_signal_level:     int64(_c_media_raw_value."callerDevice"."receivedSignalLevel"),
  caller_sent_noise_level:      int64(_c_media_raw_value."callerDevice"."sentNoiseLevel"),
  caller_recv_noise_level:      int64(_c_media_raw_value."callerDevice"."receivedNoiseLevel"),

  callee_capture_device:        string(_c_media_raw_value."calleeDevice"."captureDeviceName"),
  callee_render_device:         string(_c_media_raw_value."calleeDevice"."renderDeviceName"),
  callee_sent_signal_level:     int64(_c_media_raw_value."calleeDevice"."sentSignalLevel"),
  callee_recv_signal_level:     int64(_c_media_raw_value."calleeDevice"."receivedSignalLevel"),
  callee_sent_noise_level:      int64(_c_media_raw_value."calleeDevice"."sentNoiseLevel"),
  callee_recv_noise_level:      int64(_c_media_raw_value."calleeDevice"."receivedNoiseLevel")


leftjoin on(
    ipv4_address_in_network(ipv4(caller_ip_raw), string(@"CIDRs".cidr))
    and string(@"CIDRs".cidr) != "0.0.0.0/0"
  ),
  caller_site_coded: @"CIDRs".site_code

leftjoin on(
    ipv4_address_in_network(ipv4(callee_ip_raw), string(@"CIDRs".cidr))
    and string(@"CIDRs".cidr) != "0.0.0.0/0"
  ),
  callee_site_coded: @"CIDRs".site_code

make_col
  same_site: case(
    is_null(caller_site_coded) or is_null(callee_site_coded), false,
    caller_site_coded = callee_site_coded,                    true,
    true,                                                     false
  )

drop_col _c_media_raw_path, _c_media_raw_value, _c_media_raw_flattenid

make_col
  _caller_ip_norm: case(
    not is_null(caller_reflexive_ip) and caller_reflexive_ip != "", caller_reflexive_ip,
    not is_null(caller_relay_ip)     and caller_relay_ip != "",     caller_relay_ip,
    not is_null(caller_ip_raw)       and caller_ip_raw != "",       caller_ip_raw,
    true, string_null()
  ),
  _callee_ip_norm: case(
    not is_null(callee_reflexive_ip) and callee_reflexive_ip != "", callee_reflexive_ip,
    not is_null(callee_relay_ip)     and callee_relay_ip != "",     callee_relay_ip,
    not is_null(callee_ip_raw)       and callee_ip_raw != "",       callee_ip_raw,
    true, string_null()
  )

make_col
  caller_network_type: case(
    starts_with(_caller_ip_norm, "192.168."),        "Home – Direct",

    starts_with(_caller_ip_norm, "203.0.113.32."),   "Enterprise – Data Center",
    starts_with(_caller_ip_norm, "203.0.113.33."),   "Enterprise – Data Center",
    starts_with(_caller_ip_norm, "203.0.113.34."),   "Enterprise – Data Center",
    starts_with(_caller_ip_norm, "203.0.113.128."),  "Enterprise – Data Center",

    starts_with(_caller_ip_norm, "198.51.100.71."),     "Enterprise – Data Center",
    starts_with(_caller_ip_norm, "198.51.100.72."),     "Enterprise – Data Center",
    starts_with(_caller_ip_norm, "198.51.100.73."),     "Enterprise – Data Center",
    starts_with(_caller_ip_norm, "198.51.100.74."),     "Enterprise – Data Center",
    starts_with(_caller_ip_norm, "198.51.100.75."),     "Enterprise – Data Center",
    starts_with(_caller_ip_norm, "198.51.100.76."),     "Enterprise – Data Center",
    starts_with(_caller_ip_norm, "198.51.100.77."),     "Enterprise – Data Center",
    starts_with(_caller_ip_norm, "198.51.100.78."),     "Enterprise – Data Center",
    starts_with(_caller_ip_norm, "198.51.100.79."),     "Enterprise – Data Center",

    starts_with(_caller_ip_norm, "10."),             "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.16."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.17."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.18."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.19."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.20."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.21."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.22."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.23."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.24."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.25."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.26."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.27."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.28."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.29."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.30."),         "Enterprise – VPN",
    starts_with(_caller_ip_norm, "172.31."),         "Enterprise – VPN",

    starts_with(_caller_ip_norm, "52."),             "Microsoft Relay",
    starts_with(_caller_ip_norm, "2603:"),           "Microsoft Relay",

    is_null(_caller_ip_norm),                        "External / Unknown",
    true,                                            "External / Unknown"
  ),

  callee_network_type: case(
    starts_with(_callee_ip_norm, "192.168."),        "Home – Direct",

    starts_with(_callee_ip_norm, "203.0.113.32."),   "Enterprise – Data Center",
    starts_with(_callee_ip_norm, "203.0.113.33."),   "Enterprise – Data Center",
    starts_with(_callee_ip_norm, "203.0.113.34."),   "Enterprise – Data Center",
    starts_with(_callee_ip_norm, "203.0.113.128."),  "Enterprise – Data Center",

    starts_with(_callee_ip_norm, "198.51.100.71."),     "Enterprise – Data Center",
    starts_with(_callee_ip_norm, "198.51.100.72."),     "Enterprise – Data Center",
    starts_with(_callee_ip_norm, "198.51.100.73."),     "Enterprise – Data Center",
    starts_with(_callee_ip_norm, "198.51.100.74."),     "Enterprise – Data Center",
    starts_with(_callee_ip_norm, "198.51.100.75."),     "Enterprise – Data Center",
    starts_with(_callee_ip_norm, "198.51.100.76."),     "Enterprise – Data Center",
    starts_with(_callee_ip_norm, "198.51.100.77."),     "Enterprise – Data Center",
    starts_with(_callee_ip_norm, "198.51.100.78."),     "Enterprise – Data Center",
    starts_with(_callee_ip_norm, "198.51.100.79."),     "Enterprise – Data Center",

    starts_with(_callee_ip_norm, "10."),             "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.16."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.17."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.18."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.19."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.20."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.21."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.22."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.23."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.24."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.25."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.26."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.27."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.28."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.29."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.30."),         "Enterprise – VPN",
    starts_with(_callee_ip_norm, "172.31."),         "Enterprise – VPN",

    starts_with(_callee_ip_norm, "52."),             "Microsoft Relay",
    starts_with(_callee_ip_norm, "2603:"),           "Microsoft Relay",

    is_null(_callee_ip_norm),                        "External / Unknown",
    true,                                            "External / Unknown"
  )

drop_col _caller_ip_norm, _callee_ip_norm

make_col
  call_side_classification: case(
    caller_network_type = "Enterprise – VPN"
      and callee_network_type = "Enterprise – VPN",         "Enterprise to Enterprise",
    caller_network_type = "Enterprise – VPN"
      and callee_network_type = "Home – Direct",            "Enterprise to Home",
    caller_network_type = "Home – Direct"
      and callee_network_type = "Enterprise – VPN",         "Home to Enterprise",
    caller_network_type = "Home – Direct"
      and callee_network_type = "Home – Direct",            "Home to Home",
    caller_network_type = "Enterprise – Data Center"
      or  callee_network_type = "Enterprise – Data Center", "Data Center Involved",
    caller_network_type = "Microsoft Relay"
      or  callee_network_type = "Microsoft Relay",          "Microsoft Relay Involved",
    true,                                                   "External / Mixed"
  )

flatten_single streams_raw

make_col
  stream_id:                  string(_c_streams_raw_value."streamId"),
  stream_direction:           string(_c_streams_raw_value."streamDirection"),
  audio_codec:                string(_c_streams_raw_value."audioCodec"),
  video_codec:                string(_c_streams_raw_value."videoCodec"),
  packet_utilization:         int64(_c_streams_raw_value."packetUtilization"),
  avg_jitter:                 string(_c_streams_raw_value."averageJitter"),
  max_jitter:                 string(_c_streams_raw_value."maxJitter"),
  avg_rtt:                    string(_c_streams_raw_value."averageRoundTripTime"),
  max_rtt:                    string(_c_streams_raw_value."maxRoundTripTime"),
  avg_audio_network_jitter:   string(_c_streams_raw_value."averageAudioNetworkJitter"),
  avg_bandwidth_estimate_bps: int64(_c_streams_raw_value."averageBandwidthEstimate"),
  avg_packet_loss_rate:       float64(_c_streams_raw_value."averagePacketLossRate")

drop_col _c_streams_raw_path, _c_streams_raw_value, _c_streams_raw_flattenid

make_col
  rtt_ms:          float64(replace(replace(avg_rtt,    "PT", ""), "S", "")) * 1000,
  max_rtt_ms:      float64(replace(replace(max_rtt,    "PT", ""), "S", "")) * 1000,
  jitter_ms:       float64(replace(replace(avg_jitter, "PT", ""), "S", "")) * 1000,
  max_jitter_ms:   float64(replace(replace(max_jitter, "PT", ""), "S", "")) * 1000,
  packet_loss_pct: avg_packet_loss_rate * 100

make_col
  rtt_score: case(
    is_null(rtt_ms),  numeric_null(),
    rtt_ms < 60,      10.0,
    rtt_ms > 500,     0.0,
    true,             10.0 - ((rtt_ms - 60.0) / (500.0 - 60.0) * 10.0)
  ),
  max_rtt_score: case(
    is_null(max_rtt_ms),  numeric_null(),
    max_rtt_ms < 60,      10.0,
    max_rtt_ms > 500,     0.0,
    true,                 10.0 - ((max_rtt_ms - 60.0) / (500.0 - 60.0) * 10.0)
  ),
  packet_loss_score: case(
    is_null(packet_loss_pct),  numeric_null(),
    packet_loss_pct < 0.5,     10.0,
    packet_loss_pct > 10.0,    0.0,
    true,                      10.0 - ((packet_loss_pct - 0.5) / (10.0 - 0.5) * 10.0)
  ),
  jitter_score: case(
    is_null(jitter_ms),  numeric_null(),
    jitter_ms < 3.0,     10.0,
    jitter_ms > 30.0,    0.0,
    true,                10.0 - ((jitter_ms - 3.0) / (30.0 - 3.0) * 10.0)
  )

make_col
  metrics_available: if(not is_null(rtt_score),        1, 0)
                   + if(not is_null(packet_loss_score), 1, 0)
                   + if(not is_null(jitter_score),      1, 0)

make_col
  qoe_score: case(
    metrics_available = 3,
      round((rtt_score * 0.30) + (packet_loss_score * 0.40) + (jitter_score * 0.30), 1),
    metrics_available = 2 and not is_null(rtt_score) and not is_null(jitter_score),
      round((rtt_score * 0.50) + (jitter_score * 0.50), 1),
    metrics_available = 2 and not is_null(rtt_score) and not is_null(packet_loss_score),
      round((rtt_score * 0.43) + (packet_loss_score * 0.57), 1),
    metrics_available = 2 and not is_null(jitter_score) and not is_null(packet_loss_score),
      round((jitter_score * 0.43) + (packet_loss_score * 0.57), 1),
    metrics_available = 1 and not is_null(rtt_score),         round(rtt_score, 1),
    metrics_available = 1 and not is_null(jitter_score),      round(jitter_score, 1),
    metrics_available = 1 and not is_null(packet_loss_score), round(packet_loss_score, 1),
    true, numeric_null()
  ),
  data_completeness: case(
    metrics_available = 3, "Full",
    metrics_available = 2, "Partial",
    metrics_available = 1, "Minimal",
    true,                  "None"
  )

make_col
  qoe_grade: case(
    is_null(qoe_score),            "Unknown",
    data_completeness = "Minimal", "Unknown",
    data_completeness = "None",    "Unknown",
    qoe_score >= 9.0,              "Excellent",
    qoe_score >= 7.5,              "Good",
    qoe_score >= 5.0,              "Fair",
    qoe_score >= 2.5,              "Poor",
    true,                          "Critical"
  )

make_col
  rtt_breach:         if(not is_null(rtt_ms),          rtt_ms > 500,           false),
  packet_loss_breach: if(not is_null(packet_loss_pct), packet_loss_pct > 10.0, false),
  jitter_breach:      if(not is_null(jitter_ms),       jitter_ms > 30.0,       false),
  any_breach:         if(not is_null(rtt_ms),          rtt_ms > 500,           false)
                   or if(not is_null(packet_loss_pct), packet_loss_pct > 10.0, false)
                   or if(not is_null(jitter_ms),       jitter_ms > 30.0,       false)
timechart 30m,
  call_type:                  any_not_null(call_type),
  call_start:                 any_not_null(call_start),
  call_end:                   any_not_null(call_end),
  call_duration:              any_not_null(call_duration),
  call_modalities:            any_not_null(call_modalities),
  caller_name:                any_not_null(caller_name),
  callee_name:                any_not_null(callee_name),
  caller_platform:            any_not_null(caller_platform),
  callee_platform:            any_not_null(callee_platform),
  caller_ip_raw:              any_not_null(caller_ip_raw),
  caller_reflexive_ip:        any_not_null(caller_reflexive_ip),
  caller_relay_ip:            any_not_null(caller_relay_ip),
  callee_ip_raw:              any_not_null(callee_ip_raw),
  callee_reflexive_ip:        any_not_null(callee_reflexive_ip),
  callee_relay_ip:            any_not_null(callee_relay_ip),
  caller_network_type:        any_not_null(caller_network_type),
  callee_network_type:        any_not_null(callee_network_type),
  call_side_classification:   any_not_null(call_side_classification),
  caller_connection:          any_not_null(caller_connection_type),
  callee_connection:          any_not_null(callee_connection_type),
  caller_transport:           any_not_null(caller_transport),
  callee_transport:           any_not_null(callee_transport),
  caller_capture_device:      any_not_null(caller_capture_device),
  callee_capture_device:      any_not_null(callee_capture_device),
  audio_codec:                any_not_null(audio_codec),
  video_codec:                any_not_null(video_codec),
  avg_rtt_ms:                 avg(rtt_ms),
  avg_jitter_ms:              avg(jitter_ms),
  avg_packet_loss_pct:        avg(packet_loss_pct),
  avg_qoe_score:              avg(qoe_score),
  qoe_grade:                  any_not_null(qoe_grade),
  data_completeness:          any_not_null(data_completeness),
  rtt_breaches:               sum(if(rtt_breach, 1, 0)),
  packet_loss_breaches:       sum(if(packet_loss_breach, 1, 0)),
  jitter_breaches:            sum(if(jitter_breach, 1, 0)),
  total_streams:              count(),
  caller_site_coded:          any(caller_site_coded),
  callee_site_coded:          any(callee_site_coded),
  same_site:                  any(same_site),
  group_by(call_id)

set_valid_from call_start
set_valid_to call_end
drop_col _c_valid_from, _c_valid_to
